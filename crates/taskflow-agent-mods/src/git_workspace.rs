use crate::{
    messages::{WorkspaceGcMsg, WorkspacePrefetchMsg, reply_result},
    metrics::{is_path_writable, probe_path_disk_mb},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use chrono::Utc;
use futures_util::future::join_all;
use globset::{Glob, GlobSet, GlobSetBuilder};
use modorch::{prelude::*, *};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    io::{Read, Seek, SeekFrom},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use taskflow_proto::{
    ActivateWorkspaceRequest, ActiveExecutionContext, AgentUploadChatAttachmentsRequest,
    AgentWorkspaceGitDiffFileRequest, AgentWorkspaceGitDiffFilesRequest,
    AgentWorkspaceGitStatusRequest, CleanWorkspaceTmpResponse, CommitReason, ConflictFileDetail,
    DataRepoAnchor, DataRepoConfig, DataRepoOpResult, DataRepoRole, DataRepoRuntimeState,
    DataRepoSyncPolicy, DataRootConfig, DataRootInfo, GcWorkspaceResponse, GitDiffCompareMode,
    GitDiffFileStatus, GitDiffFileSummary, GitDirtyFileEntry, GitRemoteSyncState, GitRepoScope,
    GitStatusSource, MigrationMode, NamedRepoGitStatus, PrefetchWorkspaceRequest,
    PrefetchWorkspaceResponse, ProcessDataAnchor, ProcessDataStoreConfig, PushDataRepoRequest,
    PushDataRepoResponse, RefreshDataRepoRequest, RefreshDataRepoResponse, RepoGitStatus,
    SealedDataRepoRef, SessionUpdateRecord, SyncDataRepoConfigRequest, SyncWorkspaceFilesRequest,
    SyncWorkspaceFilesResponse, TaskFlowError, TaskFlowResult, TurnAttachmentRef,
    UploadChatAttachmentsResponse, WorkspaceContextFile, WorkspaceFileContentResponse,
    WorkspaceFileEntry, WorkspaceFileScope, WorkspaceFileSearchResponse, WorkspaceFileSource,
    WorkspaceFileZone, WorkspaceGitDiffFileResponse, WorkspaceGitDiffFilesResponse,
    WorkspaceGitStatusResponse, WorkspaceRetentionPolicy, WorkspaceTmpStatsResponse,
    build_content_disposition_attachment, classify_workspace_file_zone,
    compact_session_update_payload, decode_bounded_utf8_preview, detect_is_binary, guess_mime_type,
    normalize_and_validate_dir_path, normalize_and_validate_repo_mount_path,
    normalize_and_validate_work_dir, normalize_and_validate_workspace_file_path,
    resolve_preview_mode_and_limit, sanitize_attachment_filename, sanitize_git_url_for_display,
    topics::{AGENT_WORKSPACE_GC, AGENT_WORKSPACE_PREFETCH},
    validate_process_data_store_config, validate_workspace_id_segment,
};
use tokio::{
    io::AsyncReadExt,
    process::Command,
    sync::{Mutex, RwLock, Semaphore},
};

const MULTI_REPO_CHECKOUT_CONCURRENCY: usize = 4;
const GIT_EMPTY_TREE_SHA: &str = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
const MAX_GIT_DIFF_FILES: usize = 300;
const DEFAULT_GIT_DIFF_CONTEXT_LINES: u32 = 3;
const DEFAULT_GIT_DIFF_MAX_BYTES: usize = 256 * 1024;
const MAX_GIT_DIFF_MAX_BYTES: usize = 512 * 1024;
const MAX_GIT_NO_INDEX_BLOB_BYTES: u64 = 4 * 1024 * 1024;
const GIT_DIFF_TIMEOUT: Duration = Duration::from_secs(5);
const GIT_CLONE_TIMEOUT: Duration = Duration::from_secs(900);
const GIT_CLONE_STALL_TIMEOUT: Duration = Duration::from_secs(60);
const AUTO_REPACK_LOOSE_BYTES_THRESHOLD: u64 = 128 * 1024 * 1024;
const AUTO_REPACK_LOOSE_COUNT_THRESHOLD: usize = 2000;
const AUTO_REPACK_PACK_COUNT_THRESHOLD: usize = 8;
const AUTO_REPACK_COOLDOWN: Duration = Duration::from_secs(300);
const AUTO_REPACK_MAX_COOLDOWN: Duration = Duration::from_secs(3600);
const AUTO_REPACK_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GitObjectsHealth {
    pub loose_count: usize,
    pub loose_bytes: u64,
    pub pack_count: usize,
    pub pack_bytes: u64,
}

impl GitObjectsHealth {
    pub fn needs_repack(&self, thresholds: GitRepackThresholds) -> bool {
        (thresholds.max_loose_bytes > 0 && self.loose_bytes >= thresholds.max_loose_bytes)
            || (thresholds.max_loose_count > 0 && self.loose_count >= thresholds.max_loose_count)
            || (thresholds.max_pack_count > 0 && self.pack_count >= thresholds.max_pack_count)
    }

    pub fn should_consolidate_packs(&self, thresholds: GitRepackThresholds) -> bool {
        thresholds.max_pack_count > 0 && self.pack_count >= thresholds.max_pack_count
    }
}

#[derive(Debug, Clone, Copy)]
struct RepackCooldownState {
    last_attempt: Instant,
    cooldown: Duration,
}

fn record_repack_cooldown(
    state_map: &Arc<std::sync::Mutex<HashMap<String, RepackCooldownState>>>,
    key: &str,
    productive: bool,
    force_max: bool,
) {
    if let Ok(mut state) = state_map.lock() {
        let next_cooldown = if force_max {
            AUTO_REPACK_MAX_COOLDOWN
        } else if productive {
            AUTO_REPACK_COOLDOWN
        } else {
            state
                .get(key)
                .map(|prev| {
                    prev.cooldown
                        .saturating_mul(2)
                        .min(AUTO_REPACK_MAX_COOLDOWN)
                })
                .unwrap_or_else(|| {
                    AUTO_REPACK_COOLDOWN
                        .saturating_mul(2)
                        .min(AUTO_REPACK_MAX_COOLDOWN)
                })
        };
        state.insert(
            key.to_string(),
            RepackCooldownState {
                last_attempt: Instant::now(),
                cooldown: next_cooldown,
            },
        );
    }
}

fn is_temp_pack_entry_name(name: &str) -> bool {
    name.starts_with('.') || name.starts_with("tmp_") || name.ends_with(".tmp")
}

fn cleanup_orphan_repack_temps(git_dir: &Path) {
    let pack_dir = git_dir.join("objects").join("pack");
    let Ok(entries) = fs::read_dir(&pack_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name_os = entry.file_name();
        let Some(name) = name_os.to_str() else {
            continue;
        };
        if name.starts_with(".tmp-")
            || name.starts_with("tmp_pack_")
            || name.starts_with("tmp_idx_")
        {
            let _ = fs::remove_file(entry.path());
        }
    }
}

struct RepackCancelGuard {
    key: String,
    cancels: Arc<std::sync::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>>,
}

impl Drop for RepackCancelGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = self.cancels.lock() {
            map.remove(&self.key);
        }
    }
}

enum WorkspaceRepackExecOutcome {
    Completed,
    Cancelled,
}

async fn run_workspace_repack_process_tree(
    mut cmd: Command,
    timeout: Duration,
    mut cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
) -> TaskFlowResult<WorkspaceRepackExecOutcome> {
    const MAX_REPACK_STDERR_BYTES: usize = 16 * 1024;
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| TaskFlowError::GitSyncFailed(format!("spawn git repack failed: {e}")))?;
    let pid_opt = child.id();
    #[cfg(windows)]
    let mut job_guard = pid_opt.and_then(crate::pty_driver::JobObjectGuard::attach_pid);
    let stderr_task = child.stderr.take().map(|mut reader| {
        tokio::spawn(async move {
            let mut captured = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if captured.len() < MAX_REPACK_STDERR_BYTES {
                            let take = n.min(MAX_REPACK_STDERR_BYTES - captured.len());
                            captured.extend_from_slice(&buf[..take]);
                        }
                    }
                }
            }
            captured
        })
    });

    enum WaitOutcome {
        Completed(std::io::Result<std::process::ExitStatus>),
        TimedOut,
        Cancelled,
    }

    let wait_outcome = tokio::select! {
        biased;
        _ = async {
            match cancel_rx.as_mut() {
                Some(rx) => {
                    if !*rx.borrow() {
                        let _ = rx.changed().await;
                    }
                }
                None => std::future::pending::<()>().await,
            }
        } => WaitOutcome::Cancelled,
        res = tokio::time::timeout(timeout, child.wait()) => match res {
            Ok(wait_res) => WaitOutcome::Completed(wait_res),
            Err(_) => WaitOutcome::TimedOut,
        }
    };

    let collect_stderr = |task_opt: Option<tokio::task::JoinHandle<Vec<u8>>>| async move {
        let Some(mut task) = task_opt else {
            return Vec::new();
        };
        match tokio::time::timeout(Duration::from_secs(2), &mut task).await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(_)) => Vec::new(),
            Err(_) => {
                task.abort();
                Vec::new()
            }
        }
    };

    match wait_outcome {
        WaitOutcome::Completed(Ok(status)) => {
            let stderr = collect_stderr(stderr_task).await;
            #[cfg(windows)]
            drop(job_guard.take());
            if status.success() {
                Ok(WorkspaceRepackExecOutcome::Completed)
            } else {
                Err(TaskFlowError::GitSyncFailed(format!(
                    "git repack failed: {}",
                    String::from_utf8_lossy(&stderr).trim()
                )))
            }
        }
        WaitOutcome::Completed(Err(err)) => {
            #[cfg(windows)]
            drop(job_guard.take());
            let _ = collect_stderr(stderr_task).await;
            Err(TaskFlowError::GitSyncFailed(format!(
                "wait git repack failed: {err}"
            )))
        }
        WaitOutcome::TimedOut => {
            #[cfg(windows)]
            drop(job_guard.take());
            if let Some(pid) = pid_opt {
                crate::pty_driver::send_sigkill_group(pid).await;
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
            let _ = collect_stderr(stderr_task).await;
            Err(TaskFlowError::GitSyncFailed(
                "git repack timed out".to_string(),
            ))
        }
        WaitOutcome::Cancelled => {
            #[cfg(windows)]
            drop(job_guard.take());
            if let Some(pid) = pid_opt {
                crate::pty_driver::send_sigkill_group(pid).await;
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
            let _ = collect_stderr(stderr_task).await;
            Ok(WorkspaceRepackExecOutcome::Cancelled)
        }
    }
}

enum CloneCmdError {
    SpawnNotFound(std::io::Error),
    Failed(TaskFlowError),
}

fn extract_last_progress_line(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    text.split(['\r', '\n'])
        .map(str::trim)
        .rfind(|s| !s.is_empty())
        .map(|s| sanitize_git_error_summary(s, 180))
        .unwrap_or_default()
}

fn effective_git_clone_timeouts() -> (Duration, Duration) {
    let stall_secs = std::env::var("TASKFLOW_GIT_CLONE_STALL_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(GIT_CLONE_STALL_TIMEOUT.as_secs())
        .clamp(15, 600);
    let total_secs = std::env::var("TASKFLOW_GIT_CLONE_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(GIT_CLONE_TIMEOUT.as_secs())
        .clamp(60, 3600)
        .max(stall_secs);
    (
        Duration::from_secs(total_secs),
        Duration::from_secs(stall_secs),
    )
}

fn format_clone_failure_hint(repo_url: &str, err_text: &str) -> String {
    let is_stall_or_timeout =
        err_text.contains("timed out after") || err_text.contains("stalled with no progress");
    if !is_stall_or_timeout {
        return err_text.to_string();
    }
    let trimmed = repo_url.trim();
    if GitWorkspaceService::is_ssh_git_url(trimmed) {
        format!(
            "{err_text} (提示：SSH URL 不使用页面 HTTP 凭据；若宿主已配置 HTTP(S)/SOCKS5 代理且 ~/.ssh/config 未自定义 ProxyCommand/ProxyJump，Agent 会自动尝试经代理 CONNECT 隧道并回退直连；如代理拒绝目标端口或仍较慢，请改用 https:// URL（注意排查宿主 ~/.gitconfig 是否存在 url.*.insteadOf 改写）、在 ~/.ssh/config 配置 ProxyCommand，或按需设置 clone_depth)"
        )
    } else if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        format!(
            "{err_text} (提示：若网络较慢或处于代理环境，请检查代理连通性与 ~/.gitconfig 配置，并可按需设置 clone_depth)"
        )
    } else {
        err_text.to_string()
    }
}

fn format_clone_timeout_duration(d: Duration) -> String {
    if d.as_secs() > 0 {
        format!("{}s", d.as_secs())
    } else {
        format!("{}ms", d.as_millis())
    }
}

async fn run_git_clone_cmd_inner(
    mut cmd: Command,
    display_args: &[String],
    total_timeout: Duration,
    stall_timeout: Duration,
) -> Result<String, CloneCmdError> {
    const MAX_CLONE_STREAM_BYTES: usize = 16 * 1024;
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(CloneCmdError::SpawnNotFound(e));
        }
        Err(e) => {
            return Err(CloneCmdError::Failed(TaskFlowError::GitSyncFailed(
                format!("failed spawning git {display_args:?}: {e}"),
            )));
        }
    };
    let pid_opt = child.id();
    #[cfg(windows)]
    let mut job_guard = pid_opt.and_then(crate::pty_driver::JobObjectGuard::attach_pid);

    let (progress_tx, mut progress_rx) = tokio::sync::watch::channel(tokio::time::Instant::now());

    let stdout_task = child.stdout.take().map(|mut reader| {
        tokio::spawn(async move {
            let mut captured = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if captured.len() < MAX_CLONE_STREAM_BYTES {
                            let take = n.min(MAX_CLONE_STREAM_BYTES - captured.len());
                            captured.extend_from_slice(&buf[..take]);
                        }
                    }
                }
            }
            captured
        })
    });

    let stderr_task = child.stderr.take().map(|mut reader| {
        tokio::spawn(async move {
            let mut tail = std::collections::VecDeque::<u8>::new();
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let _ = progress_tx.send(tokio::time::Instant::now());
                        let chunk = if n >= MAX_CLONE_STREAM_BYTES {
                            tail.clear();
                            &buf[n - MAX_CLONE_STREAM_BYTES..n]
                        } else {
                            let overflow = (tail.len() + n).saturating_sub(MAX_CLONE_STREAM_BYTES);
                            if overflow > 0 {
                                tail.drain(..overflow);
                            }
                            &buf[..n]
                        };
                        tail.extend(chunk);
                    }
                }
            }
            tail.into_iter().collect::<Vec<u8>>()
        })
    });

    enum CloneWaitOutcome {
        Completed(std::io::Result<std::process::ExitStatus>),
        TotalTimedOut,
        Stalled,
    }

    let total_deadline = tokio::time::Instant::now() + total_timeout;
    let mut stderr_closed = stderr_task.is_none();
    let wait_outcome = loop {
        let last_progress = *progress_rx.borrow_and_update();
        let stall_deadline = last_progress + stall_timeout;
        tokio::select! {
            biased;
            res = child.wait() => break CloneWaitOutcome::Completed(res),
            _ = tokio::time::sleep_until(total_deadline) => break CloneWaitOutcome::TotalTimedOut,
            changed = async {
                if stderr_closed {
                    std::future::pending::<Result<(), tokio::sync::watch::error::RecvError>>().await
                } else {
                    progress_rx.changed().await
                }
            } => {
                if changed.is_err() {
                    stderr_closed = true;
                }
            }
            _ = async {
                if stderr_closed {
                    std::future::pending::<()>().await;
                } else {
                    tokio::time::sleep_until(stall_deadline).await;
                }
            } => break CloneWaitOutcome::Stalled,
        }
    };

    let collect_stream = |task_opt: Option<tokio::task::JoinHandle<Vec<u8>>>| async move {
        let Some(mut task) = task_opt else {
            return Vec::new();
        };
        match tokio::time::timeout(Duration::from_secs(2), &mut task).await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(_)) => Vec::new(),
            Err(_) => {
                task.abort();
                Vec::new()
            }
        }
    };

    match wait_outcome {
        CloneWaitOutcome::Completed(Ok(status)) => {
            let stdout_bytes = collect_stream(stdout_task).await;
            let stderr_bytes = collect_stream(stderr_task).await;
            #[cfg(windows)]
            drop(job_guard.take());
            if status.success() {
                Ok(String::from_utf8_lossy(&stdout_bytes).trim().to_string())
            } else {
                let stderr =
                    sanitize_git_error_summary(String::from_utf8_lossy(&stderr_bytes).trim(), 400);
                let stdout =
                    sanitize_git_error_summary(String::from_utf8_lossy(&stdout_bytes).trim(), 400);
                Err(CloneCmdError::Failed(TaskFlowError::GitSyncFailed(
                    format!("git {display_args:?} failed ({status}): {stderr} {stdout}"),
                )))
            }
        }
        CloneWaitOutcome::Completed(Err(err)) => {
            #[cfg(windows)]
            drop(job_guard.take());
            let _ = collect_stream(stdout_task).await;
            let _ = collect_stream(stderr_task).await;
            Err(CloneCmdError::Failed(TaskFlowError::GitSyncFailed(
                format!("git {display_args:?} wait failed: {err}"),
            )))
        }
        CloneWaitOutcome::Stalled | CloneWaitOutcome::TotalTimedOut => {
            #[cfg(windows)]
            drop(job_guard.take());
            if let Some(pid) = pid_opt {
                crate::pty_driver::send_sigkill_group(pid).await;
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
            let _ = collect_stream(stdout_task).await;
            let stderr_bytes = collect_stream(stderr_task).await;
            let last_line = extract_last_progress_line(&stderr_bytes);
            let progress_suffix = if last_line.is_empty() {
                String::new()
            } else {
                format!("; last progress: {last_line}")
            };
            let msg = match wait_outcome {
                CloneWaitOutcome::Stalled => format!(
                    "git {display_args:?} stalled with no progress for {}{progress_suffix}",
                    format_clone_timeout_duration(stall_timeout)
                ),
                _ => format!(
                    "git {display_args:?} timed out after {}{progress_suffix}",
                    format_clone_timeout_duration(total_timeout)
                ),
            };
            Err(CloneCmdError::Failed(TaskFlowError::GitSyncFailed(msg)))
        }
    }
}

#[cfg(test)]
async fn run_git_clone_cmd_with_stall_timeout(
    cmd: Command,
    display_args: Vec<String>,
    total_timeout: Duration,
    stall_timeout: Duration,
) -> TaskFlowResult<String> {
    match run_git_clone_cmd_inner(cmd, &display_args, total_timeout, stall_timeout).await {
        Ok(out) => Ok(out),
        Err(CloneCmdError::SpawnNotFound(e)) => Err(TaskFlowError::GitSyncFailed(format!(
            "failed spawning git {display_args:?}: {e}"
        ))),
        Err(CloneCmdError::Failed(err)) => Err(err),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SshHostEffectiveConfig {
    hostname: String,
    has_custom_proxy: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct GitRepackThresholds {
    pub max_loose_bytes: u64,
    pub max_loose_count: usize,
    pub max_pack_count: usize,
}

impl Default for GitRepackThresholds {
    fn default() -> Self {
        Self {
            max_loose_bytes: AUTO_REPACK_LOOSE_BYTES_THRESHOLD,
            max_loose_count: AUTO_REPACK_LOOSE_COUNT_THRESHOLD,
            max_pack_count: AUTO_REPACK_PACK_COUNT_THRESHOLD,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct GitRepackReport {
    pub before: GitObjectsHealth,
    pub after: GitObjectsHealth,
}

fn inspect_git_objects_health(git_dir: &Path) -> GitObjectsHealth {
    let mut health = GitObjectsHealth::default();
    let objects_dir = git_dir.join("objects");
    let Ok(entries) = fs::read_dir(&objects_dir) else {
        return health;
    };
    for entry in entries.flatten() {
        let name_os = entry.file_name();
        let Some(name) = name_os.to_str() else {
            continue;
        };
        let path = entry.path();
        if name == "pack" {
            if let Ok(pack_entries) = fs::read_dir(&path) {
                for pe in pack_entries.flatten() {
                    let pname_os = pe.file_name();
                    let Some(pname) = pname_os.to_str() else {
                        continue;
                    };
                    if is_temp_pack_entry_name(pname) || !pname.ends_with(".pack") {
                        continue;
                    }
                    if let Ok(meta) = pe.metadata()
                        && meta.is_file()
                    {
                        health.pack_count += 1;
                        health.pack_bytes = health.pack_bytes.saturating_add(meta.len());
                    }
                }
            }
        } else if name.len() == 2 && name.bytes().all(|b| b.is_ascii_hexdigit()) {
            if let Ok(shard_entries) = fs::read_dir(&path) {
                for se in shard_entries.flatten() {
                    let sname_os = se.file_name();
                    let Some(sname) = sname_os.to_str() else {
                        continue;
                    };
                    if sname.starts_with("tmp_")
                        || sname.ends_with(".tmp")
                        || sname.len() != 38
                        || !sname.bytes().all(|b| b.is_ascii_hexdigit())
                    {
                        continue;
                    }
                    if let Ok(meta) = se.metadata()
                        && meta.is_file()
                    {
                        health.loose_count += 1;
                        health.loose_bytes = health.loose_bytes.saturating_add(meta.len());
                    }
                }
            }
        }
    }
    health
}

struct RepackInflightGuard {
    key: String,
    inflight: Arc<std::sync::Mutex<HashSet<String>>>,
}

impl Drop for RepackInflightGuard {
    fn drop(&mut self) {
        if let Ok(mut set) = self.inflight.lock() {
            set.remove(&self.key);
        }
    }
}

struct WorkspaceRepackHandle {
    workspace_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    workspace_gc_locks: Arc<Mutex<HashMap<String, Arc<RwLock<()>>>>>,
    repack_state: Arc<std::sync::Mutex<HashMap<String, RepackCooldownState>>>,
    repack_inflight: Arc<std::sync::Mutex<HashSet<String>>>,
    repack_cancels: Arc<std::sync::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>>,
}

impl WorkspaceRepackHandle {
    async fn maybe_repack_workspace_repo_with_thresholds(
        &self,
        workspace_id: &str,
        workspace_dir: &Path,
        thresholds: GitRepackThresholds,
    ) -> TaskFlowResult<Option<GitRepackReport>> {
        let gc_lock = {
            let mut map = self.workspace_gc_locks.lock().await;
            Arc::clone(
                map.entry(workspace_id.to_string())
                    .or_insert_with(|| Arc::new(RwLock::new(()))),
            )
        };
        let Ok(_gc_guard) = gc_lock.try_write_owned() else {
            tracing::debug!(
                workspace_id = %workspace_id,
                "skipping workspace auto-repack because workspace gc lock is busy"
            );
            return Ok(None);
        };
        // Register cancellation handle before probing workspace_locks so gc/fresh_clone never misses it.
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        if let Ok(mut cancels) = self.repack_cancels.lock() {
            cancels.insert(workspace_id.to_string(), cancel_tx);
        }
        let _cancel_guard = RepackCancelGuard {
            key: workspace_id.to_string(),
            cancels: Arc::clone(&self.repack_cancels),
        };
        // Briefly probe workspace_locks to avoid starting repack while active foreground ops run,
        // then release immediately so repack never blocks status probes or data-repo operations.
        {
            let ws_lock = {
                let mut map = self.workspace_locks.lock().await;
                Arc::clone(
                    map.entry(workspace_id.to_string())
                        .or_insert_with(|| Arc::new(Mutex::new(()))),
                )
            };
            if ws_lock.try_lock_owned().is_err() {
                tracing::debug!(
                    workspace_id = %workspace_id,
                    "skipping workspace auto-repack because workspace lock is busy"
                );
                return Ok(None);
            }
        }
        let git_dir = workspace_dir.join(".git");
        if !git_dir.is_dir() {
            return Ok(None);
        }
        let scan_dir = git_dir.clone();
        let before = tokio::task::spawn_blocking(move || inspect_git_objects_health(&scan_dir))
            .await
            .map_err(|e| TaskFlowError::Internal(format!("inspect git objects failed: {e}")))?;
        if !before.needs_repack(thresholds) {
            return Ok(None);
        }
        let consolidate_all_packs = before.should_consolidate_packs(thresholds);
        let mut repack_cmd = build_tokio_git_command(workspace_dir).await;
        repack_cmd.args([
            "-c",
            "safe.directory=*",
            "-c",
            "gc.auto=0",
            "-c",
            "pack.threads=1",
            "-c",
            "pack.windowMemory=256m",
            "repack",
        ]);
        if consolidate_all_packs {
            repack_cmd.arg("-A");
        }
        repack_cmd
            .args(["-d", "-l", "--window=10", "--depth=50"])
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GCM_INTERACTIVE", "never")
            .env("GIT_ASKPASS", "");
        let run_res =
            run_workspace_repack_process_tree(repack_cmd, AUTO_REPACK_TIMEOUT, Some(cancel_rx))
                .await;
        match run_res {
            Ok(WorkspaceRepackExecOutcome::Completed) => {
                let after =
                    tokio::task::spawn_blocking(move || inspect_git_objects_health(&git_dir))
                        .await
                        .map_err(|e| {
                            TaskFlowError::Internal(format!("inspect git objects failed: {e}"))
                        })?;
                record_repack_cooldown(
                    &self.repack_state,
                    workspace_id,
                    !after.needs_repack(thresholds),
                    false,
                );
                tracing::info!(
                    workspace_id = %workspace_id,
                    consolidate_all_packs,
                    before_loose_count = before.loose_count,
                    before_loose_bytes = before.loose_bytes,
                    before_pack_count = before.pack_count,
                    before_pack_bytes = before.pack_bytes,
                    after_loose_count = after.loose_count,
                    after_loose_bytes = after.loose_bytes,
                    after_pack_count = after.pack_count,
                    after_pack_bytes = after.pack_bytes,
                    "completed workspace auto-repack"
                );
                Ok(Some(GitRepackReport { before, after }))
            }
            Ok(WorkspaceRepackExecOutcome::Cancelled) => {
                cleanup_orphan_repack_temps(&git_dir);
                tracing::debug!(
                    workspace_id = %workspace_id,
                    "workspace auto-repack cancelled for workspace lifecycle operation"
                );
                Ok(None)
            }
            Err(err) => {
                cleanup_orphan_repack_temps(&git_dir);
                record_repack_cooldown(&self.repack_state, workspace_id, false, false);
                tracing::warn!(
                    workspace_id = %workspace_id,
                    consolidate_all_packs,
                    error = %err,
                    "workspace auto-repack failed"
                );
                Err(err)
            }
        }
    }
}

struct RepoDiffMeta {
    branch: Option<String>,
    head_sha: Option<String>,
    parent_sha: Option<String>,
    remote_ref: Option<String>,
    remote_sha: Option<String>,
}

struct PorcelainDiffEntry {
    code: String,
    staged: bool,
    unstaged: bool,
    conflicted: bool,
    untracked: bool,
}

pub(crate) fn is_git_diff_hidden_path(scope: GitRepoScope, rel_path: &str) -> bool {
    let norm = rel_path.trim().replace('\\', "/");
    let lower = norm
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    if lower.is_empty() || lower.split('/').any(|seg| seg == ".git") {
        return true;
    }
    if scope == GitRepoScope::Workspace {
        if lower == ".taskflow"
            || lower.starts_with(".taskflow/")
            || lower == "tmp"
            || is_internal_taskflow_runtime_path(&lower)
        {
            return true;
        }
        for base in [".taskflow/runtime", "tmp/.taskflow-runtime"] {
            if lower == base
                || lower.starts_with(&format!("{base}/"))
                || lower == format!("{base}.staging")
                || lower.starts_with(&format!("{base}.staging/"))
                || lower == format!("{base}.old")
                || lower.starts_with(&format!("{base}.old/"))
            {
                return true;
            }
        }
    }
    false
}

fn parse_porcelain_diff_entries(
    raw_porcelain: &str,
    scope: GitRepoScope,
) -> BTreeMap<String, PorcelainDiffEntry> {
    let mut map = BTreeMap::new();
    let mut iter = raw_porcelain.split('\0');
    while let Some(rec) = iter.next() {
        if rec.len() < 4
            || !rec.is_char_boundary(2)
            || !rec.is_char_boundary(3)
            || rec.as_bytes()[2] != b' '
        {
            continue;
        }
        let status_xy = &rec[..2];
        let raw_path = &rec[3..];
        let orig_path = if status_xy.starts_with('R') || status_xy.starts_with('C') {
            iter.next()
                .map(|p| p.trim_end_matches('/').replace('\\', "/"))
                .filter(|p| !p.is_empty())
        } else {
            None
        };
        let normalized = raw_path.trim_end_matches('/').replace('\\', "/");
        if normalized.is_empty()
            || is_git_diff_hidden_path(scope, &normalized)
            || orig_path
                .as_deref()
                .is_some_and(|op| is_git_diff_hidden_path(scope, op))
        {
            continue;
        }
        let bytes = status_xy.as_bytes();
        let x = bytes[0] as char;
        let y = bytes[1] as char;
        let conflicted = x == 'U' || y == 'U' || (x == 'A' && y == 'A') || (x == 'D' && y == 'D');
        let untracked = x == '?' && y == '?';
        let staged = !conflicted && !untracked && x != ' ' && x != '?';
        let unstaged = !conflicted && !untracked && y != ' ' && y != '?';
        map.entry(normalized).or_insert_with(|| PorcelainDiffEntry {
            code: status_xy.to_string(),
            staged,
            unstaged,
            conflicted,
            untracked,
        });
    }
    map
}

fn parse_git_numstat_z(raw: &str) -> Vec<(Option<String>, String, u32, u32, bool)> {
    let mut out = Vec::new();
    let mut iter = raw.split('\0');
    while let Some(rec) = iter.next() {
        if rec.is_empty() {
            continue;
        }
        let mut parts = rec.splitn(3, '\t');
        let Some(add_s) = parts.next() else {
            continue;
        };
        let Some(del_s) = parts.next() else {
            continue;
        };
        let Some(path_part) = parts.next() else {
            continue;
        };
        let is_binary = add_s == "-" || del_s == "-";
        let adds = if is_binary {
            0
        } else {
            add_s.parse::<u32>().unwrap_or(0)
        };
        let dels = if is_binary {
            0
        } else {
            del_s.parse::<u32>().unwrap_or(0)
        };
        if path_part.is_empty() {
            let Some(old_p) = iter.next() else {
                break;
            };
            let Some(new_p) = iter.next() else {
                break;
            };
            let old_norm = old_p.trim_end_matches('/').replace('\\', "/");
            let new_norm = new_p.trim_end_matches('/').replace('\\', "/");
            if !new_norm.is_empty() {
                out.push((
                    (!old_norm.is_empty()).then_some(old_norm),
                    new_norm,
                    adds,
                    dels,
                    is_binary,
                ));
            }
        } else {
            let norm = path_part.trim_end_matches('/').replace('\\', "/");
            if !norm.is_empty() {
                out.push((None, norm, adds, dels, is_binary));
            }
        }
    }
    out
}

fn parse_git_name_status_z(raw: &str) -> Vec<(GitDiffFileStatus, Option<String>, String)> {
    let mut out = Vec::new();
    let mut iter = raw.split('\0');
    while let Some(st_tok) = iter.next() {
        if st_tok.is_empty() {
            continue;
        }
        let code = st_tok.chars().next().unwrap_or('M');
        if code == 'R' || code == 'C' {
            let Some(old_p) = iter.next() else {
                break;
            };
            let Some(new_p) = iter.next() else {
                break;
            };
            let old_norm = old_p.trim_end_matches('/').replace('\\', "/");
            let new_norm = new_p.trim_end_matches('/').replace('\\', "/");
            if !new_norm.is_empty() {
                let status = if code == 'R' {
                    GitDiffFileStatus::Renamed
                } else {
                    GitDiffFileStatus::Copied
                };
                out.push((status, (!old_norm.is_empty()).then_some(old_norm), new_norm));
            }
        } else {
            let Some(p) = iter.next() else {
                break;
            };
            let norm = p.trim_end_matches('/').replace('\\', "/");
            if norm.is_empty() {
                continue;
            }
            let status = match code {
                'A' => GitDiffFileStatus::Added,
                'D' => GitDiffFileStatus::Deleted,
                'T' => GitDiffFileStatus::TypeChanged,
                'U' => GitDiffFileStatus::Conflicted,
                _ => GitDiffFileStatus::Modified,
            };
            out.push((status, None, norm));
        }
    }
    out
}

fn sniff_untracked_file_diff_stats(path: &Path) -> (bool, u32) {
    const MAX_STAT_BYTES: u64 = 512 * 1024;
    let Ok(mut file) = fs::File::open(path) else {
        return (false, 0);
    };
    let Ok(meta) = file.metadata() else {
        return (false, 0);
    };
    if !meta.is_file() {
        return (false, 0);
    }
    let rel_name = path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let mut sniff = Vec::with_capacity((meta.len() as usize).min(8192));
    if file.by_ref().take(8192).read_to_end(&mut sniff).is_err() {
        return (false, 0);
    }
    if detect_is_binary(&rel_name, &sniff) {
        return (true, 0);
    }
    let mut lines = 0u32;
    let mut last_byte: Option<u8> = None;
    let mut counted = 0u64;
    for &b in &sniff {
        if b == b'\n' {
            lines = lines.saturating_add(1);
        }
        last_byte = Some(b);
        counted += 1;
    }
    let mut buf = [0u8; 16 * 1024];
    while counted < MAX_STAT_BYTES {
        let to_read = ((MAX_STAT_BYTES - counted) as usize).min(buf.len());
        match file.read(&mut buf[..to_read]) {
            Ok(0) => break,
            Ok(n) => {
                for &b in &buf[..n] {
                    if b == b'\n' {
                        lines = lines.saturating_add(1);
                    }
                    last_byte = Some(b);
                }
                counted += n as u64;
            }
            Err(_) => break,
        }
    }
    if let Some(b) = last_byte
        && b != b'\n'
    {
        lines = lines.saturating_add(1);
    }
    (false, lines)
}

fn build_untracked_file_unified_diff(
    safe_path: &Path,
    display_path: &str,
    max_bytes: usize,
) -> TaskFlowResult<(bool, String, u32, bool)> {
    let mut file = fs::File::open(safe_path)
        .map_err(|e| TaskFlowError::Internal(format!("open '{display_path}' failed: {e}")))?;
    let meta = file
        .metadata()
        .map_err(|e| TaskFlowError::Internal(format!("metadata '{display_path}' failed: {e}")))?;
    let mut sniff = Vec::with_capacity((meta.len() as usize).min(8192));
    file.by_ref()
        .take(8192)
        .read_to_end(&mut sniff)
        .map_err(|e| TaskFlowError::Internal(format!("sniff '{display_path}' failed: {e}")))?;
    if detect_is_binary(display_path, &sniff) {
        return Ok((true, String::new(), 0, false));
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|e| TaskFlowError::Internal(format!("seek '{display_path}' failed: {e}")))?;
    let read_cap = max_bytes.saturating_add(1) as u64;
    let mut raw_buf = Vec::with_capacity((meta.len().min(read_cap)) as usize);
    file.by_ref()
        .take(read_cap)
        .read_to_end(&mut raw_buf)
        .map_err(|e| TaskFlowError::Internal(format!("read '{display_path}' failed: {e}")))?;
    let truncated = raw_buf.len() > max_bytes;
    if truncated {
        raw_buf.truncate(max_bytes);
    }
    let content = decode_bounded_utf8_preview(&raw_buf, false, truncated);
    let mut lines: Vec<&str> = content.split('\n').collect();
    if content.is_empty() {
        lines.clear();
    } else if content.ends_with('\n') {
        lines.pop();
    }
    let count = lines.len() as u32;
    let mut patch = String::new();
    patch.push_str(&format!("diff --git a/{display_path} b/{display_path}\n"));
    patch.push_str("new file mode 100644\n");
    patch.push_str("--- /dev/null\n");
    patch.push_str(&format!("+++ b/{display_path}\n"));
    if count > 0 {
        patch.push_str(&format!("@@ -0,0 +1,{count} @@\n"));
        for line in lines {
            patch.push('+');
            patch.push_str(line);
            patch.push('\n');
        }
    }
    Ok((
        false,
        patch.trim_end_matches(['\r', '\n']).to_string(),
        count,
        truncated,
    ))
}

fn rewrite_no_index_diff_headers(raw_diff: &str, clean_path: &str) -> String {
    let mut out = String::with_capacity(raw_diff.len());
    let mut in_hunk = false;
    for line in raw_diff.split_inclusive('\n') {
        let stripped = line.trim_end_matches(['\r', '\n']);
        let eol = &line[stripped.len()..];
        if !in_hunk {
            if stripped.starts_with("@@ ") {
                in_hunk = true;
                out.push_str(line);
            } else if stripped.starts_with("diff --git ") {
                out.push_str(&format!("diff --git a/{clean_path} b/{clean_path}{eol}"));
            } else if stripped.starts_with("--- ") {
                out.push_str(&format!("--- a/{clean_path}{eol}"));
            } else if stripped.starts_with("+++ ") {
                out.push_str(&format!("+++ b/{clean_path}{eol}"));
            } else {
                out.push_str(line);
            }
        } else {
            out.push_str(line);
        }
    }
    out
}

fn count_unified_diff_adds_dels(patch: &str) -> (u32, u32) {
    let mut adds = 0u32;
    let mut dels = 0u32;
    let mut in_hunk = false;
    for line in patch.lines() {
        if line.starts_with("diff --git ") {
            in_hunk = false;
        } else if line.starts_with("@@ ") {
            in_hunk = true;
        } else if in_hunk {
            if line.starts_with('+') {
                adds = adds.saturating_add(1);
            } else if line.starts_with('-') {
                dels = dels.saturating_add(1);
            }
        }
    }
    (adds, dels)
}

#[derive(Debug, Clone, Deserialize)]
pub struct GitWorkspaceConfig {
    #[serde(default = "default_workspace_root")]
    pub workspace_root: String,
    #[serde(default)]
    pub scratch_root: Option<String>,
    #[serde(default)]
    pub data_roots: Vec<DataRootConfig>,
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
            data_roots: Vec::new(),
            git_user_name: default_git_user_name(),
            git_user_email: default_git_user_email(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct InspectRepoGitStatusOpts {
    pub workspace_id: String,
    pub scope: GitRepoScope,
    pub refresh_remote: bool,
    pub force_refresh: bool,
    pub expected_branch: Option<String>,
    pub fallback_base_ref: Option<String>,
    pub git_repo_url_for_auth: Option<String>,
    pub scoped_git_token: Option<String>,
    pub include_diff_stat: bool,
    pub include_diff_patch: bool,
    pub base_sha: Option<String>,
}

#[derive(Debug, Clone)]
struct RemoteProbeCacheEntry {
    probed_at: Instant,
    checked_at_rfc3339: String,
    remote_ref_missing: bool,
    error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DataBindingMeta {
    data_dir: String,
    root_path: String,
}

#[derive(Debug, Clone)]
pub struct DataRepoCheckoutOutput {
    pub active_data_dir: PathBuf,
    pub data_repo_branch: String,
    pub head_sha: Option<String>,
    pub dirty_count: u32,
    pub disk_used_mb: u64,
    pub data_repos_state: Vec<DataRepoRuntimeState>,
}

#[derive(Debug, Clone)]
pub struct DataRepoPushOutput {
    pub data_repo_branch: String,
    pub head_commit_sha: Option<String>,
    pub auto_committed: bool,
    pub dirty_count: u32,
    pub sealed_data_repos: Vec<SealedDataRepoRef>,
}

#[derive(Debug, Clone)]
pub struct ScopedDirListing {
    pub root_display_path: PathBuf,
    pub dir: String,
    pub entries: Vec<WorkspaceFileEntry>,
    pub total_in_dir: usize,
    pub has_more: bool,
    pub next_offset: Option<usize>,
    pub truncated: bool,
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
    pub purged_ephemeral_paths: Vec<String>,
    pub workspace_stats: Value,
}

#[derive(Debug, Clone)]
pub struct DataRepoArchiveResult {
    pub anchor: ProcessDataAnchor,
    pub auto_committed: bool,
    pub pushed: bool,
    pub dirty_count: u32,
    pub warning: Option<String>,
    pub repo_anchors: Vec<DataRepoAnchor>,
    pub repo_states: Vec<DataRepoRuntimeState>,
}

#[derive(Debug, Clone, Default)]
pub struct SanitizeStats {
    pub purged_ephemeral_count: u64,
    pub purged_paths: Vec<String>,
    pub retained_files_hashes: BTreeMap<String, String>,
    pub retained_total_bytes: u64,
}

const MAX_PURGED_PATHS_RECORDED: usize = 50;

pub(crate) fn merge_purged_paths_capped(dst: &mut Vec<String>, extra: &[String]) {
    if dst.len() >= MAX_PURGED_PATHS_RECORDED {
        return;
    }
    for p in extra {
        if !dst.iter().any(|existing| existing == p) {
            dst.push(p.clone());
            if dst.len() >= MAX_PURGED_PATHS_RECORDED {
                break;
            }
        }
    }
}

fn merge_purged_stats(prev: &SanitizeStats, next: &mut SanitizeStats) {
    if prev.purged_ephemeral_count == 0 && prev.purged_paths.is_empty() {
        return;
    }
    next.purged_ephemeral_count = next
        .purged_ephemeral_count
        .saturating_add(prev.purged_ephemeral_count);
    let mut combined = Vec::with_capacity(
        (prev.purged_paths.len() + next.purged_paths.len()).min(MAX_PURGED_PATHS_RECORDED),
    );
    merge_purged_paths_capped(&mut combined, &prev.purged_paths);
    merge_purged_paths_capped(&mut combined, &next.purged_paths);
    next.purged_paths = combined;
}

#[derive(Debug, Clone)]
pub struct PreparedCheckpointCommit {
    pub workspace_id: String,
    pub epoch: i64,
    pub branch: String,
    pub sha: String,
    pub context_digest_sha256: String,
    pub context_file: WorkspaceContextFile,
    pub sanitize_stats: SanitizeStats,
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
        let entries = match fs::read_dir(curr) {
            Ok(rd) => rd,
            Err(e) if curr != root && e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "read dir {:?}: {e}",
                    curr
                )));
            }
        };

        for entry in entries {
            let entry = match entry {
                Ok(ent) => ent,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(TaskFlowError::GitSyncFailed(e.to_string())),
            };
            let path = entry.path();
            let rel = path
                .strip_prefix(root)
                .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?
                .to_string_lossy()
                .replace('\\', "/");

            if rel == ".git"
                || rel.starts_with(".git/")
                || is_transient_taskflow_tmp(&rel)
                || is_taskflow_runtime_dir_path(&rel)
            {
                continue;
            }

            let meta = match fs::symlink_metadata(&path) {
                Ok(m) => m,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "stat {:?}: {e}",
                        path
                    )));
                }
            };

            // Never permit symlinks inside Workspace (security boundary against host leakage).
            if meta.file_type().is_symlink() {
                remove_symlink_or_entry(&path)?;
                stats.purged_ephemeral_count += 1;
                if stats.purged_paths.len() < 50 {
                    stats.purged_paths.push(rel);
                }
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
                    && rel != "drafts"
                    && rel != "subsessions"
                    && rel != "docs"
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
                // Legacy Agent-local temporary dir: untouched during sanitization, cleaned by tmp clean.
                continue;
            }
            if rel.starts_with(".taskflow/") {
                // Unknown stray file under .taskflow/ gets purged.
                let _ = fs::remove_file(&path);
                stats.purged_ephemeral_count += 1;
                if stats.purged_paths.len() < 50 {
                    stats.purged_paths.push(rel);
                }
                continue;
            }

            let is_default_retained = is_default_retained_workspace_path(&rel);
            let keep = if deny_set.is_match(&rel) {
                false
            } else if is_default_retained {
                true
            } else {
                allow_set.is_some_and(|allow| allow.is_match(&rel))
            };
            if !keep {
                fs::remove_file(&path).map_err(|e| {
                    TaskFlowError::GitSyncFailed(format!("purge ephemeral file '{rel}': {e}"))
                })?;
                stats.purged_ephemeral_count += 1;
                if stats.purged_paths.len() < 50 {
                    stats.purged_paths.push(rel);
                }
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

fn is_transient_taskflow_tmp(rel: &str) -> bool {
    rel.starts_with(".taskflow/") && rel.ends_with(".tmp")
}

const SESSION_JSONL_COMPACT_TRIGGER_BYTES: u64 = 12 * 1024 * 1024;
const SESSION_JSONL_TARGET_MAX_BYTES: usize = 6 * 1024 * 1024;
const SESSION_JSONL_ARCHIVE_CHUNK_MAX_BYTES: usize = 8 * 1024 * 1024;
const SESSION_JSONL_MAX_ARCHIVE_SEGMENTS: usize = 8;
const SESSION_JSONL_MAX_RAW_LINE_BYTES: usize = 64 * 1024;

struct RemoveFileOnDrop(Option<PathBuf>);

impl RemoveFileOnDrop {
    fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for RemoveFileOnDrop {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = fs::remove_file(p);
        }
    }
}

struct RemoveFilesOnDrop(Vec<PathBuf>);

impl RemoveFilesOnDrop {
    fn new() -> Self {
        Self(Vec::new())
    }

    fn push(&mut self, path: PathBuf) {
        self.0.push(path);
    }

    fn disarm(&mut self) {
        self.0.clear();
    }
}

impl Drop for RemoveFilesOnDrop {
    fn drop(&mut self) {
        for p in self.0.drain(..) {
            let _ = fs::remove_file(p);
        }
    }
}

fn next_compact_tmp_path(target: &Path, tag: &str) -> PathBuf {
    static COMPACT_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = COMPACT_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let fname = target
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("session.jsonl");
    target.with_file_name(format!("{fname}.{}.{seq}.{tag}.tmp", std::process::id()))
}

fn compact_and_write_jsonl_line<W: std::io::Write>(
    writer: &mut W,
    raw_line: &[u8],
) -> std::io::Result<()> {
    let mut trimmed = raw_line;
    while trimmed.last().is_some_and(|b| matches!(b, b'\n' | b'\r')) {
        trimmed = &trimmed[..trimmed.len() - 1];
    }
    if trimmed.is_empty() {
        return Ok(());
    }
    if let Ok(mut rec) = serde_json::from_slice::<SessionUpdateRecord>(trimmed) {
        compact_session_update_payload(rec.kind, &mut rec.payload);
        if let Ok(encoded) = serde_json::to_vec(&rec) {
            writer.write_all(&encoded)?;
            writer.write_all(b"\n")?;
            return Ok(());
        }
    }
    if trimmed.len() <= SESSION_JSONL_MAX_RAW_LINE_BYTES {
        writer.write_all(trimmed)?;
        writer.write_all(b"\n")?;
    }
    Ok(())
}

fn replace_file_sync(tmp_path: &Path, dst_path: &Path) -> std::io::Result<()> {
    const BACKOFFS_MS: [u64; 4] = [15, 30, 60, 120];
    let mut attempt = 0usize;
    loop {
        match fs::rename(tmp_path, dst_path) {
            Ok(()) => return Ok(()),
            Err(err) if is_transient_fs_sharing_error(&err) && attempt < BACKOFFS_MS.len() => {
                std::thread::sleep(Duration::from_millis(BACKOFFS_MS[attempt]));
                attempt += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

/// Compacts an oversized `.taskflow/sessions/*.jsonl` file in two passes:
/// 1) Re-applies `compact_session_update_payload` to every line so historical bloated tool diffs
///    shrink losslessly.
/// 2) If still over `trigger_bytes`, rotates the older prefix into immutable
///    `<safe_key>.archive-<NNNN>.jsonl` chunks (when `allow_archive` is enabled and the session is
///    not a `review-*` subsession), keeps the newest `active_target_bytes` aligned on a newline
///    boundary, and preserves any lines appended while compaction ran.
fn compact_and_rotate_session_jsonl_file_sync(
    path: &Path,
    trigger_bytes: u64,
    active_target_bytes: usize,
    max_archive_chunk_bytes: usize,
    max_archive_segments: usize,
    allow_archive: bool,
) -> std::io::Result<Option<(u64, u64, bool)>> {
    compact_and_rotate_session_jsonl_file_sync_with_active_replace(
        path,
        trigger_bytes,
        active_target_bytes,
        max_archive_chunk_bytes,
        max_archive_segments,
        allow_archive,
        replace_file_sync,
    )
}

fn compact_and_rotate_session_jsonl_file_sync_with_active_replace<F>(
    path: &Path,
    trigger_bytes: u64,
    active_target_bytes: usize,
    max_archive_chunk_bytes: usize,
    max_archive_segments: usize,
    allow_archive: bool,
    replace_active: F,
) -> std::io::Result<Option<(u64, u64, bool)>>
where
    F: FnOnce(&Path, &Path) -> std::io::Result<()>,
{
    use std::io::{BufRead, BufReader, BufWriter, Write};

    let start_len = fs::metadata(path)?.len();
    if start_len <= trigger_bytes {
        return Ok(None);
    }

    let tmp1_path = next_compact_tmp_path(path, "compact");
    let mut active_guard = RemoveFileOnDrop::new(tmp1_path.clone());
    {
        let src = fs::File::open(path)?;
        let mut reader = BufReader::with_capacity(64 * 1024, src.take(start_len));
        let dst = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp1_path)?;
        let mut writer = BufWriter::with_capacity(64 * 1024, dst);
        let mut line_buf = Vec::with_capacity(4096);
        let mut pending_chunk: Option<taskflow_proto::SessionUpdateRecord> = None;
        let flush_pending_chunk = |w: &mut BufWriter<fs::File>,
                                   pending: &mut Option<taskflow_proto::SessionUpdateRecord>|
         -> std::io::Result<()> {
            if let Some(rec) = pending.take()
                && let Ok(raw_json) = serde_json::to_vec(&rec)
            {
                w.write_all(&raw_json)?;
                w.write_all(b"\n")?;
            }
            Ok(())
        };
        loop {
            line_buf.clear();
            let n = reader.read_until(b'\n', &mut line_buf)?;
            if n == 0 {
                break;
            }
            if let Ok(mut rec) =
                serde_json::from_slice::<taskflow_proto::SessionUpdateRecord>(line_buf.trim_ascii())
                && matches!(
                    rec.kind,
                    taskflow_proto::SessionUpdateKind::AgentMessageChunk
                        | taskflow_proto::SessionUpdateKind::AgentThoughtChunk
                )
            {
                taskflow_proto::compact_session_update_payload(rec.kind, &mut rec.payload);
                let cur_text = rec
                    .payload
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(|v| v.as_str())
                    .or_else(|| rec.payload.get("text").and_then(|v| v.as_str()))
                    .map(str::to_string);
                if let Some(cur_t) = cur_text {
                    if let Some(ref mut prev) = pending_chunk
                        && prev.kind == rec.kind
                        && prev.turn_index == rec.turn_index
                        && prev.item_id == rec.item_id
                    {
                        let prev_t = prev
                            .payload
                            .get("content")
                            .and_then(|c| c.get("text"))
                            .and_then(|v| v.as_str())
                            .or_else(|| prev.payload.get("text").and_then(|v| v.as_str()))
                            .unwrap_or("");
                        let merged = format!("{prev_t}{cur_t}");
                        if let Some(c) = prev
                            .payload
                            .get_mut("content")
                            .and_then(|c| c.as_object_mut())
                        {
                            c.insert("text".to_string(), serde_json::Value::String(merged));
                        } else if let Some(obj) = prev.payload.as_object_mut() {
                            obj.insert("text".to_string(), serde_json::Value::String(merged));
                        }
                        prev.seq = rec.seq.max(prev.seq);
                        if !rec.timestamp.is_empty() {
                            prev.timestamp = rec.timestamp;
                        }
                        continue;
                    }
                    flush_pending_chunk(&mut writer, &mut pending_chunk)?;
                    pending_chunk = Some(rec);
                    continue;
                }
            }
            flush_pending_chunk(&mut writer, &mut pending_chunk)?;
            compact_and_write_jsonl_line(&mut writer, &line_buf)?;
        }
        flush_pending_chunk(&mut writer, &mut pending_chunk)?;
        writer.flush()?;
    }

    let pass1_len = fs::metadata(&tmp1_path)?.len();
    let mut active_tmp = tmp1_path;
    let mut trimmed_head = false;
    let mut created_archives: Vec<(u32, PathBuf)> = Vec::new();
    let mut created_archives_guard = RemoveFilesOnDrop::new();
    let mut existing_archives: Vec<(u32, PathBuf)> = Vec::new();
    let mut do_prune = false;

    if pass1_len > trigger_bytes {
        let keep_bytes = (active_target_bytes as u64).min(pass1_len);
        let skip_approx = pass1_len.saturating_sub(keep_bytes);
        let mut split_offset = {
            let mut src = fs::File::open(&active_tmp)?;
            src.seek(SeekFrom::Start(skip_approx))?;
            let mut reader = BufReader::with_capacity(64 * 1024, src);
            let mut pos = skip_approx;
            if skip_approx > 0 {
                let mut discard = Vec::new();
                let n = reader.read_until(b'\n', &mut discard)? as u64;
                pos = pos.saturating_add(n);
            }
            pos
        };
        if split_offset >= pass1_len {
            // Single final line exceeds `active_target_bytes`: preserve the last complete line.
            let mut src = fs::File::open(&active_tmp)?;
            let mut reader = BufReader::with_capacity(64 * 1024, &mut src);
            let mut line_buf = Vec::with_capacity(4096);
            let mut cur_offset = 0u64;
            let mut last_line_start = 0u64;
            loop {
                line_buf.clear();
                let n = reader.read_until(b'\n', &mut line_buf)? as u64;
                if n == 0 {
                    break;
                }
                last_line_start = cur_offset;
                cur_offset = cur_offset.saturating_add(n);
            }
            split_offset = last_line_start;
        }

        let session_key_opt = path
            .file_name()
            .and_then(|s| s.to_str())
            .and_then(|name| name.strip_suffix(".jsonl"))
            .filter(|sk| !sk.is_empty() && !sk.contains(".archive-"));
        let should_archive = allow_archive
            && split_offset > 0
            && session_key_opt.is_some_and(|sk| !taskflow_proto::is_review_subsession_key(sk));

        if should_archive
            && let Some(safe_key) = session_key_opt
            && let Some(parent_dir) = path.parent()
        {
            if let Ok(entries) = fs::read_dir(parent_dir) {
                for entry in entries.flatten() {
                    if let Some(fname) = entry.file_name().to_str()
                        && let Some((base, seq)) =
                            taskflow_proto::parse_session_archive_filename(fname)
                        && base == safe_key
                    {
                        existing_archives.push((seq, entry.path()));
                    }
                }
            }
            existing_archives.sort_by_key(|(seq, _)| *seq);
            let mut next_seq = existing_archives
                .last()
                .map(|(seq, _)| seq.saturating_add(1))
                .unwrap_or(1);
            let chunk_cap = max_archive_chunk_bytes.max(1) as u64;
            let mut archived_bytes_total: u64 = 0;
            let mut cur_chunk_cap: u64 = chunk_cap;

            let src = fs::File::open(&active_tmp)?;
            let mut reader = BufReader::with_capacity(64 * 1024, src.take(split_offset));
            let mut line_buf = Vec::with_capacity(4096);
            let mut cur_writer: Option<(
                u32,
                PathBuf,
                PathBuf,
                RemoveFileOnDrop,
                BufWriter<fs::File>,
                u64,
            )> = None;
            let mut arch_failed = false;

            loop {
                line_buf.clear();
                let n = reader.read_until(b'\n', &mut line_buf)?;
                if n == 0 {
                    break;
                }
                let line_len = n as u64;
                let rotate_chunk = cur_writer.as_ref().is_some_and(|(_, _, _, _, _, bytes)| {
                    *bytes > 0 && bytes.saturating_add(line_len) > cur_chunk_cap
                });
                if rotate_chunk
                    && let Some((seq, chunk_path, tmp_path, mut guard, mut w, _)) =
                        cur_writer.take()
                {
                    if w.flush().is_ok() && replace_file_sync(&tmp_path, &chunk_path).is_ok() {
                        guard.disarm();
                        created_archives_guard.push(chunk_path.clone());
                        created_archives.push((seq, chunk_path));
                    } else {
                        arch_failed = true;
                        break;
                    }
                }
                if cur_writer.is_none() {
                    let remaining = split_offset.saturating_sub(archived_bytes_total);
                    cur_chunk_cap = if remaining <= chunk_cap {
                        chunk_cap
                    } else {
                        let rem_chunks = remaining.div_ceil(chunk_cap);
                        remaining.div_ceil(rem_chunks).min(chunk_cap).max(1)
                    };
                    let seq = next_seq;
                    next_seq = next_seq.saturating_add(1);
                    let chunk_name = taskflow_proto::format_session_archive_filename(safe_key, seq);
                    let chunk_path = parent_dir.join(chunk_name);
                    let tmp_path = next_compact_tmp_path(&chunk_path, "arch");
                    let guard = RemoveFileOnDrop::new(tmp_path.clone());
                    let file = match fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&tmp_path)
                    {
                        Ok(f) => f,
                        Err(_) => {
                            arch_failed = true;
                            break;
                        }
                    };
                    cur_writer = Some((
                        seq,
                        chunk_path,
                        tmp_path,
                        guard,
                        BufWriter::with_capacity(64 * 1024, file),
                        0,
                    ));
                }
                if let Some((_, _, _, _, ref mut w, ref mut bytes)) = cur_writer {
                    if w.write_all(&line_buf).is_err() {
                        arch_failed = true;
                        break;
                    }
                    *bytes = bytes.saturating_add(line_len);
                    archived_bytes_total = archived_bytes_total.saturating_add(line_len);
                }
            }
            if !arch_failed
                && let Some((seq, chunk_path, tmp_path, mut guard, mut w, bytes)) =
                    cur_writer.take()
                && bytes > 0
            {
                if w.flush().is_ok() && replace_file_sync(&tmp_path, &chunk_path).is_ok() {
                    guard.disarm();
                    created_archives_guard.push(chunk_path.clone());
                    created_archives.push((seq, chunk_path));
                } else {
                    arch_failed = true;
                }
            }
            if !arch_failed {
                do_prune = true;
            } else {
                return Err(std::io::Error::other(
                    "failed rotating session jsonl archive chunk",
                ));
            }
        }

        let tmp2_path = next_compact_tmp_path(path, "tail");
        let tmp2_guard = RemoveFileOnDrop::new(tmp2_path.clone());
        {
            let mut src = fs::File::open(&active_tmp)?;
            src.seek(SeekFrom::Start(split_offset))?;
            let mut reader = BufReader::with_capacity(64 * 1024, src);
            let dst = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp2_path)?;
            let mut writer = BufWriter::with_capacity(64 * 1024, dst);
            std::io::copy(&mut reader, &mut writer)?;
            writer.flush()?;
        }
        drop(active_guard);
        active_guard = tmp2_guard;
        active_tmp = tmp2_path;
        trimmed_head = true;
    }

    let end_len = fs::metadata(path)?.len();
    if end_len > start_len {
        let mut src = fs::File::open(path)?;
        src.seek(SeekFrom::Start(start_len))?;
        let mut reader = BufReader::with_capacity(64 * 1024, src.take(end_len - start_len));
        let dst = fs::OpenOptions::new().append(true).open(&active_tmp)?;
        let mut writer = BufWriter::with_capacity(64 * 1024, dst);
        let mut line_buf = Vec::with_capacity(4096);
        let mut pending_chunk: Option<taskflow_proto::SessionUpdateRecord> = None;
        let flush_pending_chunk = |w: &mut BufWriter<fs::File>,
                                   pending: &mut Option<taskflow_proto::SessionUpdateRecord>|
         -> std::io::Result<()> {
            if let Some(rec) = pending.take()
                && let Ok(raw_json) = serde_json::to_vec(&rec)
            {
                w.write_all(&raw_json)?;
                w.write_all(b"\n")?;
            }
            Ok(())
        };
        loop {
            line_buf.clear();
            let n = reader.read_until(b'\n', &mut line_buf)?;
            if n == 0 {
                break;
            }
            if let Ok(mut rec) =
                serde_json::from_slice::<taskflow_proto::SessionUpdateRecord>(line_buf.trim_ascii())
                && matches!(
                    rec.kind,
                    taskflow_proto::SessionUpdateKind::AgentMessageChunk
                        | taskflow_proto::SessionUpdateKind::AgentThoughtChunk
                )
            {
                taskflow_proto::compact_session_update_payload(rec.kind, &mut rec.payload);
                let cur_text = rec
                    .payload
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(|v| v.as_str())
                    .or_else(|| rec.payload.get("text").and_then(|v| v.as_str()))
                    .map(str::to_string);
                if let Some(cur_t) = cur_text {
                    if let Some(ref mut prev) = pending_chunk
                        && prev.kind == rec.kind
                        && prev.turn_index == rec.turn_index
                        && prev.item_id == rec.item_id
                    {
                        let prev_t = prev
                            .payload
                            .get("content")
                            .and_then(|c| c.get("text"))
                            .and_then(|v| v.as_str())
                            .or_else(|| prev.payload.get("text").and_then(|v| v.as_str()))
                            .unwrap_or("");
                        let merged = format!("{prev_t}{cur_t}");
                        if let Some(c) = prev
                            .payload
                            .get_mut("content")
                            .and_then(|c| c.as_object_mut())
                        {
                            c.insert("text".to_string(), serde_json::Value::String(merged));
                        } else if let Some(obj) = prev.payload.as_object_mut() {
                            obj.insert("text".to_string(), serde_json::Value::String(merged));
                        }
                        prev.seq = rec.seq.max(prev.seq);
                        if !rec.timestamp.is_empty() {
                            prev.timestamp = rec.timestamp;
                        }
                        continue;
                    }
                    flush_pending_chunk(&mut writer, &mut pending_chunk)?;
                    pending_chunk = Some(rec);
                    continue;
                }
            }
            flush_pending_chunk(&mut writer, &mut pending_chunk)?;
            compact_and_write_jsonl_line(&mut writer, &line_buf)?;
        }
        flush_pending_chunk(&mut writer, &mut pending_chunk)?;
        writer.flush()?;
    }

    replace_active(&active_tmp, path)?;
    active_guard.disarm();
    created_archives_guard.disarm();

    if do_prune {
        let mut all_archives = existing_archives;
        all_archives.extend(created_archives);
        all_archives.sort_by_key(|(seq, _)| *seq);
        if all_archives.len() > max_archive_segments {
            let remove_count = all_archives.len() - max_archive_segments;
            for (_, old_path) in all_archives.into_iter().take(remove_count) {
                let _ = fs::remove_file(old_path);
            }
        }
    }

    let final_len = fs::metadata(path)?.len();
    Ok(Some((start_len, final_len, trimmed_head)))
}

#[cfg(test)]
fn compact_session_jsonl_file_sync(
    path: &Path,
    trigger_bytes: u64,
    target_max_bytes: usize,
) -> std::io::Result<Option<(u64, u64, bool)>> {
    compact_and_rotate_session_jsonl_file_sync(
        path,
        trigger_bytes,
        target_max_bytes,
        SESSION_JSONL_ARCHIVE_CHUNK_MAX_BYTES,
        SESSION_JSONL_MAX_ARCHIVE_SEGMENTS,
        false,
    )
}

async fn compact_oversized_session_jsonls_async(ws_dir: PathBuf, workspace_id: String) {
    let sessions_dir = ws_dir.join(".taskflow").join("sessions");
    let results = tokio::task::spawn_blocking(move || {
        let mut reports = Vec::new();
        let Ok(entries) = fs::read_dir(&sessions_dir) else {
            return reports;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            let is_active_jsonl = p.file_name().and_then(|s| s.to_str()).is_some_and(|name| {
                name.ends_with(".jsonl")
                    && !name.ends_with(".tmp")
                    && taskflow_proto::parse_session_archive_filename(name).is_none()
            });
            if !is_active_jsonl {
                continue;
            }
            let res = compact_and_rotate_session_jsonl_file_sync(
                &p,
                SESSION_JSONL_COMPACT_TRIGGER_BYTES,
                SESSION_JSONL_TARGET_MAX_BYTES,
                SESSION_JSONL_ARCHIVE_CHUNK_MAX_BYTES,
                SESSION_JSONL_MAX_ARCHIVE_SEGMENTS,
                true,
            );
            reports.push((p, res));
        }
        reports
    })
    .await
    .unwrap_or_default();

    for (path, res) in results {
        match res {
            Ok(Some((before_bytes, after_bytes, trimmed_head))) => {
                tracing::info!(
                    workspace_id = %workspace_id,
                    file = %path.display(),
                    before_bytes,
                    after_bytes,
                    trimmed_head,
                    "compacted oversized session jsonl before checkpoint"
                );
            }
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    file = %path.display(),
                    error = %err,
                    "failed to compact oversized session jsonl"
                );
            }
        }
    }
}

fn is_taskflow_runtime_dir_path(rel: &str) -> bool {
    rel == ".taskflow/runtime"
        || rel.starts_with(".taskflow/runtime/")
        || rel == ".taskflow/runtime.staging"
        || rel.starts_with(".taskflow/runtime.staging/")
        || rel == ".taskflow/runtime.old"
        || rel.starts_with(".taskflow/runtime.old/")
}

pub(crate) fn is_internal_taskflow_runtime_path(rel: &str) -> bool {
    rel == ".taskflow/context.json"
        || rel == ".taskflow/runtime_state.json"
        || rel == ".taskflow/data_repos.json"
        || rel == ".taskflow/runtime_epoch"
        || is_transient_taskflow_tmp(rel)
        || is_taskflow_runtime_dir_path(rel)
        || rel.starts_with(".taskflow/sessions/")
        || rel.starts_with(".taskflow/outcomes/")
}

pub(crate) fn is_transient_fs_sharing_error(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::PermissionDenied
        || matches!(err.raw_os_error(), Some(32) | Some(5))
}

pub(crate) fn is_transient_git_stage_or_commit_race(err: &TaskFlowError) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("index.lock")
        || msg.contains("permission denied")
        || msg.contains("sharing violation")
        || msg.contains("being used by another process")
        || msg.contains("resource temporarily unavailable")
        || (msg.contains("no such file or directory")
            && (msg.contains("unable to index file") || msg.contains(".tmp")))
}

pub(crate) async fn atomic_write_bytes(final_path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    static ATOMIC_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    if let Some(parent) = final_path.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent).await?;
    }
    let seq = ATOMIC_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let fname = final_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let tmp_path = final_path.with_file_name(format!("{fname}.{}.{seq}.tmp", std::process::id()));
    if let Err(err) = tokio::fs::write(&tmp_path, bytes).await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(err);
    }

    const BACKOFFS_MS: [u64; 4] = [15, 30, 60, 120];
    let mut attempt = 0usize;
    loop {
        match tokio::fs::rename(&tmp_path, final_path).await {
            Ok(()) => return Ok(()),
            Err(err) if is_transient_fs_sharing_error(&err) && attempt < BACKOFFS_MS.len() => {
                tokio::time::sleep(Duration::from_millis(BACKOFFS_MS[attempt])).await;
                attempt += 1;
            }
            Err(err) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(err);
            }
        }
    }
}

fn resolved_pds_git_token(cfg: &ProcessDataStoreConfig) -> Option<&str> {
    cfg.credential_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with("cred:"))
}

fn redact_url_query_secrets(url: &str) -> String {
    let Some(q_idx) = url.find('?') else {
        return url.to_string();
    };
    let (base, query_and_frag) = url.split_at(q_idx + 1);
    let (query, frag) = match query_and_frag.find('#') {
        Some(f_idx) => query_and_frag.split_at(f_idx),
        None => (query_and_frag, ""),
    };
    let mut changed = false;
    let parts: Vec<String> = query
        .split('&')
        .map(|pair| {
            if let Some((k, _)) = pair.split_once('=') {
                let kl = k.to_ascii_lowercase();
                if kl.contains("token")
                    || kl.contains("secret")
                    || kl.contains("password")
                    || kl.contains("passwd")
                    || kl.contains("apikey")
                    || kl.contains("api_key")
                    || kl == "auth"
                    || kl == "key"
                {
                    changed = true;
                    return format!("{k}=***");
                }
            }
            pair.to_string()
        })
        .collect();
    if changed {
        format!("{base}{}{frag}", parts.join("&"))
    } else {
        url.to_string()
    }
}

fn extract_http_origin(raw: &str) -> Option<(String, String)> {
    let trimmed = raw.trim();
    let scheme_end = trimmed.find("://")?;
    let scheme = trimmed[..scheme_end].to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let after = &trimmed[scheme_end + 3..];
    let authority = match after.find(['/', '?', '#']) {
        Some(idx) => &after[..idx],
        None => after,
    };
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority)
        .to_ascii_lowercase();
    if host_port.is_empty() {
        return None;
    }
    Some((scheme, host_port))
}

pub(crate) fn should_attach_scoped_token(
    chosen_remote: &str,
    raw_remote_url: Option<&str>,
    expected_auth_url: Option<&str>,
) -> bool {
    if chosen_remote != "origin" {
        return false;
    }
    match (
        raw_remote_url.map(str::trim).filter(|s| !s.is_empty()),
        expected_auth_url.map(str::trim).filter(|s| !s.is_empty()),
    ) {
        (Some(actual), Some(expected)) => {
            match (extract_http_origin(actual), extract_http_origin(expected)) {
                (Some(a), Some(e)) => a == e,
                _ => false,
            }
        }
        (Some(actual), None) => extract_http_origin(actual).is_some(),
        _ => false,
    }
}

pub(crate) fn sanitize_git_error_summary(raw: &str, max_chars: usize) -> String {
    sanitize_git_error_summary_with_secrets(raw, max_chars, &[])
}

pub(crate) fn sanitize_git_error_summary_with_secrets(
    raw: &str,
    max_chars: usize,
    secrets: &[&str],
) -> String {
    let mut pre_redacted = raw.to_string();
    for secret in secrets {
        let trimmed = secret.trim();
        if trimmed.len() >= 4 {
            pre_redacted = pre_redacted.replace(trimmed, "***");
        }
        if let Some(hdr) = trimmed.strip_prefix("__HDR__:") {
            let hdr_trimmed = hdr.trim();
            if hdr_trimmed.len() >= 4 {
                pre_redacted = pre_redacted.replace(hdr_trimmed, "***");
            }
            for seg in hdr_trimmed.split_whitespace() {
                let low = seg.to_ascii_lowercase();
                if seg.len() >= 4
                    && !matches!(
                        low.as_str(),
                        "authorization:" | "bearer" | "basic" | "token"
                    )
                {
                    pre_redacted = pre_redacted.replace(seg, "***");
                }
            }
        }
    }

    let mut cleaned_tokens: Vec<String> = Vec::new();
    let mut redact_next = false;
    for tok in pre_redacted.split_whitespace() {
        let lower = tok.to_ascii_lowercase();
        let trimmed_lower = lower.trim_matches(['\'', '"', ',', ';', ')', ']', '(', '[']);
        if redact_next {
            if matches!(trimmed_lower, "bearer" | "basic" | "token" | "digest") {
                cleaned_tokens.push(tok.to_string());
                // Keep `redact_next = true` so the actual credential following the scheme is redacted.
                continue;
            }
            cleaned_tokens.push("***".to_string());
            redact_next = false;
            continue;
        }
        if matches!(trimmed_lower, "bearer" | "basic") {
            cleaned_tokens.push(tok.to_string());
            redact_next = true;
            continue;
        }
        if let Some(colon_idx) = lower.find("authorization:") {
            let value_part = &tok[colon_idx + "authorization:".len()..];
            let val_lower = value_part
                .trim_matches(['\'', '"', ',', ';', ')', ']'])
                .to_ascii_lowercase();
            if val_lower.is_empty() || matches!(val_lower.as_str(), "bearer" | "basic" | "token") {
                cleaned_tokens.push(tok.to_string());
                redact_next = true;
            } else {
                let header_prefix = &tok[..colon_idx + "authorization:".len()];
                cleaned_tokens.push(format!("{header_prefix}***"));
            }
            continue;
        }
        if tok.contains("://") {
            let trimmed_prefix = tok.trim_start_matches(['\'', '"', '(', '[']);
            let prefix_len = tok.len() - trimmed_prefix.len();
            let trimmed_core =
                trimmed_prefix.trim_end_matches(['\'', '"', ')', ']', ',', ';', '.']);
            let suffix_start = prefix_len + trimmed_core.len();
            let prefix = &tok[..prefix_len];
            let suffix = &tok[suffix_start..];
            let sanitized = redact_url_query_secrets(&sanitize_git_url_for_display(trimmed_core));
            cleaned_tokens.push(format!("{prefix}{sanitized}{suffix}"));
        } else if let Some((k, v)) = tok.split_once('=')
            && !v.is_empty()
            && {
                let kl = k.to_ascii_lowercase();
                kl.contains("token")
                    || kl.contains("password")
                    || kl.contains("passwd")
                    || kl.contains("secret")
                    || kl.contains("apikey")
                    || kl.contains("api_key")
            }
        {
            cleaned_tokens.push(format!("{k}=***"));
        } else {
            cleaned_tokens.push(tok.to_string());
        }
    }
    let joined = cleaned_tokens.join(" ");
    if joined.chars().count() <= max_chars {
        joined
    } else {
        let mut truncated: String = joined.chars().take(max_chars.saturating_sub(3)).collect();
        truncated.push_str("...");
        truncated
    }
}

fn is_default_retained_workspace_path(rel: &str) -> bool {
    rel.starts_with("artifacts/")
        || rel.starts_with("drafts/")
        || rel.starts_with("subsessions/")
        || rel.starts_with("docs/")
        || Path::new(rel)
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("md"))
}

fn is_allowed_taskflow_file(rel: &str) -> bool {
    rel == ".taskflow/context.json"
        || rel == ".taskflow/runtime_state.json"
        || rel == ".taskflow/data_repos.json"
        || rel == ".taskflow/runtime_epoch"
        || is_transient_taskflow_tmp(rel)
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

fn strip_windows_verbatim_for_git(p: &Path) -> PathBuf {
    let raw = p.to_string_lossy();
    if let Some(rest) = raw.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{rest}"))
    } else if let Some(rest) = raw.strip_prefix(r"\\?\") {
        PathBuf::from(rest)
    } else {
        p.to_path_buf()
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
    let mut small_buf: Vec<u8> = Vec::new();
    let mut stream_buf = [0u8; 64 * 1024];
    for (rel, path) in entries {
        let base_hasher = hasher.clone();
        const MAX_HASH_ATTEMPTS: usize = 3;
        let mut hashed_file = false;
        for attempt in 0..MAX_HASH_ATTEMPTS {
            let mut file = match fs::File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    hashed_file = true;
                    break;
                }
                Err(e) => {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "hash file '{rel}': {e}"
                    )));
                }
            };
            let meta_len = match file.metadata() {
                Ok(m) => m.len(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    hashed_file = true;
                    break;
                }
                Err(e) => {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "hash file '{rel}': {e}"
                    )));
                }
            };
            if meta_len <= 8 * 1024 * 1024 {
                small_buf.clear();
                if let Err(e) = std::io::Read::read_to_end(&mut file, &mut small_buf) {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        hashed_file = true;
                        break;
                    }
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "hash file '{rel}': {e}"
                    )));
                }
                hasher.update(rel.as_bytes());
                hasher.update([0u8]);
                hasher.update((small_buf.len() as u64).to_be_bytes());
                hasher.update([0u8]);
                hasher.update(&small_buf);
                hashed_file = true;
                break;
            }
            let mut file_hasher = base_hasher.clone();
            file_hasher.update(rel.as_bytes());
            file_hasher.update([0u8]);
            file_hasher.update(meta_len.to_be_bytes());
            file_hasher.update([0u8]);
            let mut read_total: u64 = 0;
            loop {
                match std::io::Read::read(&mut file, &mut stream_buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        read_total = read_total.saturating_add(n as u64);
                        file_hasher.update(&stream_buf[..n]);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        return Err(TaskFlowError::GitSyncFailed(format!(
                            "hash file '{rel}': {e}"
                        )));
                    }
                }
            }
            let post_len = match file.metadata() {
                Ok(m) => m.len(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    hashed_file = true;
                    break;
                }
                Err(_) => meta_len,
            };
            if read_total == meta_len && post_len == meta_len {
                hasher = file_hasher;
                hashed_file = true;
                break;
            }
            if attempt + 1 >= MAX_HASH_ATTEMPTS {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "hash file '{rel}': concurrent modification changed file size during streaming digest ({meta_len} -> {read_total}/{post_len})"
                )));
            }
        }
        if !hashed_file {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "hash file '{rel}': failed to obtain consistent digest"
            )));
        }
    }
    Ok(hex_encode_bytes(&hasher.finalize()))
}

async fn compute_context_digest_async(dir: PathBuf) -> TaskFlowResult<String> {
    tokio::task::spawn_blocking(move || compute_context_digest(&dir))
        .await
        .map_err(|e| TaskFlowError::Internal(format!("compute_context_digest task error: {e}")))?
}

async fn enforce_workspace_sanitizer_async(
    dir: PathBuf,
    policy: WorkspaceRetentionPolicy,
) -> TaskFlowResult<SanitizeStats> {
    tokio::task::spawn_blocking(move || WorkspaceSanitizer::enforce(&dir, &policy))
        .await
        .map_err(|e| TaskFlowError::Internal(format!("WorkspaceSanitizer task error: {e}")))?
}

fn is_review_session_file_path(rel: &str) -> bool {
    let norm = rel.replace('\\', "/");
    let Some(fname) = norm.strip_prefix(".taskflow/sessions/") else {
        return false;
    };
    if fname.contains('/') {
        return false;
    }
    taskflow_proto::session_key_from_session_filename(fname)
        .is_some_and(taskflow_proto::is_review_subsession_key)
}

fn is_context_digest_excluded_path(rel: &str) -> bool {
    rel == ".git"
        || rel.starts_with(".git/")
        || rel == ".taskflow/runtime_state.json"
        || rel == ".taskflow/data_repos.json"
        || rel == ".taskflow/runtime_epoch"
        || is_transient_taskflow_tmp(rel)
        || is_taskflow_runtime_dir_path(rel)
        || is_review_session_file_path(rel)
        || rel == "tmp"
        || rel.starts_with("tmp/")
}

fn collect_digest_files(
    root: &Path,
    curr: &Path,
    out: &mut Vec<(String, PathBuf)>,
) -> TaskFlowResult<()> {
    let rd = match fs::read_dir(curr) {
        Ok(r) => r,
        Err(e) if curr != root && e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "read dir {:?}: {e}",
                curr
            )));
        }
    };
    for entry in rd {
        let entry = match entry {
            Ok(ent) => ent,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(TaskFlowError::GitSyncFailed(e.to_string())),
        };
        let path = entry.path();
        let rel = path
            .strip_prefix(root)
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?
            .to_string_lossy()
            .replace('\\', "/");
        if is_context_digest_excluded_path(&rel) {
            continue;
        }
        let meta = match fs::symlink_metadata(&path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "stat {:?}: {e}",
                    path
                )));
            }
        };
        if meta.file_type().is_symlink() {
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

type WorkspaceRedactorMap =
    Arc<std::sync::RwLock<HashMap<String, (i64, Arc<crate::runtime_resources::SecretRedactor>)>>>;

type RemoteProbeCacheKey = (String, GitRepoScope, Option<String>);
type RemoteProbeCacheMap = Mutex<HashMap<RemoteProbeCacheKey, RemoteProbeCacheEntry>>;

type DataRepoLockKey = (String, String);

pub struct GitWorkspaceService {
    workspace_root: PathBuf,
    scratch_root: PathBuf,
    data_roots: Vec<DataRootConfig>,
    git_user_name: String,
    git_user_email: String,
    remote_status_cooldown: Duration,
    workspace_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    workspace_gc_locks: Arc<Mutex<HashMap<String, Arc<RwLock<()>>>>>,
    data_repo_locks: Mutex<HashMap<DataRepoLockKey, Arc<Mutex<()>>>>,
    writability_cache: Mutex<HashMap<String, (bool, Instant)>>,
    remote_probe_cache: RemoteProbeCacheMap,
    workspace_redactors: WorkspaceRedactorMap,
    dir_size_cache: Arc<std::sync::Mutex<HashMap<PathBuf, (Instant, u64)>>>,
    dir_size_inflight:
        Arc<std::sync::Mutex<HashMap<PathBuf, tokio::sync::watch::Receiver<Option<u64>>>>>,
    repack_state: Arc<std::sync::Mutex<HashMap<String, RepackCooldownState>>>,
    repack_inflight: Arc<std::sync::Mutex<HashSet<String>>>,
    repack_cancels: Arc<std::sync::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>>,
    activating_workspaces: Arc<std::sync::Mutex<HashMap<String, usize>>>,
    #[cfg(test)]
    test_fail_git_raw_args: std::sync::Mutex<Option<Vec<String>>>,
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

fn apply_host_snapshot_to_tokio_git_cmd(
    cmd: &mut Command,
    snap: &crate::host_env::HostEnvSnapshot,
) {
    for (k, v) in &snap.inherited_vars {
        cmd.env(k, v);
    }
    if !snap.path.trim().is_empty() {
        cmd.env("PATH", &snap.path);
    }
}

fn build_tokio_git_command_with_snap(
    cwd: &Path,
    snap: &crate::host_env::HostEnvSnapshot,
) -> Command {
    let git_bin = snap
        .resolve_executable("git", Some(cwd))
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_else(|| "git".to_string());
    let mut cmd = Command::new(git_bin);
    cmd.current_dir(cwd);
    apply_host_snapshot_to_tokio_git_cmd(&mut cmd, snap);
    cmd
}

async fn build_tokio_git_command(cwd: &Path) -> Command {
    let snap = crate::host_env::global_host_env().snapshot().await;
    build_tokio_git_command_with_snap(cwd, &snap)
}

fn build_std_git_command(cwd: &Path) -> std::process::Command {
    if let Some(snap) = crate::host_env::global_host_env().cached_snapshot_sync() {
        let git_bin = snap
            .resolve_executable("git", Some(cwd))
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_else(|| "git".to_string());
        let mut cmd = std::process::Command::new(git_bin);
        cmd.current_dir(cwd);
        for (k, v) in &snap.inherited_vars {
            cmd.env(k, v);
        }
        if !snap.path.trim().is_empty() {
            cmd.env("PATH", &snap.path);
        }
        cmd
    } else {
        let mut cmd = std::process::Command::new("git");
        cmd.current_dir(cwd);
        cmd
    }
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
            data_roots: cfg.data_roots.clone(),
            git_user_name: cfg.git_user_name.clone(),
            git_user_email: cfg.git_user_email.clone(),
            remote_status_cooldown: Duration::from_secs(15),
            workspace_locks: Arc::new(Mutex::new(HashMap::new())),
            workspace_gc_locks: Arc::new(Mutex::new(HashMap::new())),
            data_repo_locks: Mutex::new(HashMap::new()),
            writability_cache: Mutex::new(HashMap::new()),
            remote_probe_cache: Mutex::new(HashMap::new()),
            workspace_redactors: Arc::new(std::sync::RwLock::new(HashMap::new())),
            dir_size_cache: Arc::new(std::sync::Mutex::new(HashMap::new())),
            dir_size_inflight: Arc::new(std::sync::Mutex::new(HashMap::new())),
            repack_state: Arc::new(std::sync::Mutex::new(HashMap::new())),
            repack_inflight: Arc::new(std::sync::Mutex::new(HashSet::new())),
            repack_cancels: Arc::new(std::sync::Mutex::new(HashMap::new())),
            activating_workspaces: Arc::new(std::sync::Mutex::new(HashMap::new())),
            #[cfg(test)]
            test_fail_git_raw_args: std::sync::Mutex::new(None),
        }
    }

    pub(crate) fn activating_workspaces(&self) -> Arc<std::sync::Mutex<HashMap<String, usize>>> {
        self.activating_workspaces.clone()
    }

    pub(crate) fn is_workspace_activating(&self, workspace_id: &str) -> bool {
        self.activating_workspaces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(workspace_id)
            .copied()
            .unwrap_or(0)
            > 0
    }

    pub(crate) async fn guard_data_repo_op_under_lock(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        epoch: i64,
    ) -> TaskFlowResult<()> {
        if self.is_workspace_activating(workspace_id) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace {workspace_id} is initializing on node; please retry once activation completes"
            )));
        }
        if epoch > 0 {
            let ws_dir = self
                .resolve_existing_workspace_dir(workspace_id, work_dir)
                .unwrap_or_else(|_| self.workspace_dir(workspace_id, work_dir));
            if let Some(disk_epoch) = Self::read_local_epoch_marker(&ws_dir).await
                && disk_epoch != epoch
            {
                return Err(TaskFlowError::EpochFenced(format!(
                    "workspace {workspace_id} is at disk epoch {disk_epoch}, expected {epoch}"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn list_activating_workspace_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .activating_workspaces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(_, count)| **count > 0)
            .map(|(ws_id, _)| ws_id.clone())
            .collect();
        ids.sort();
        ids
    }

    #[cfg(test)]
    fn set_test_fail_git_raw_args(&self, fail_args: Option<Vec<&str>>) {
        *self.test_fail_git_raw_args.lock().unwrap() =
            fail_args.map(|v| v.into_iter().map(String::from).collect());
    }

    pub fn with_remote_status_cooldown(mut self, cooldown: Duration) -> Self {
        self.remote_status_cooldown = cooldown;
        self
    }

    pub fn set_workspace_redactor(
        &self,
        workspace_id: &str,
        epoch: i64,
        redactor: Arc<crate::runtime_resources::SecretRedactor>,
    ) {
        if let Ok(mut map) = self.workspace_redactors.write() {
            if let Some((cur_epoch, _)) = map.get(workspace_id)
                && epoch > 0
                && *cur_epoch > epoch
            {
                return;
            }
            map.insert(workspace_id.to_string(), (epoch, redactor));
        }
    }

    pub fn remove_workspace_redactor(&self, workspace_id: &str, expected_epoch: Option<i64>) {
        if let Ok(mut map) = self.workspace_redactors.write() {
            let should_remove = match (map.get(workspace_id), expected_epoch) {
                (Some((cur_epoch, _)), Some(exp)) => exp >= *cur_epoch,
                (Some(_), None) => true,
                (None, _) => false,
            };
            if should_remove {
                map.remove(workspace_id);
            }
        }
    }

    pub fn workspace_redactor(
        &self,
        workspace_id: &str,
    ) -> Arc<crate::runtime_resources::SecretRedactor> {
        self.workspace_redactors
            .read()
            .ok()
            .and_then(|map| map.get(workspace_id).map(|(_, r)| r.clone()))
            .unwrap_or_else(|| Arc::new(crate::runtime_resources::SecretRedactor::empty()))
    }

    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }

    pub fn scratch_root(&self) -> &Path {
        &self.scratch_root
    }

    fn folder_segments(workspace_id: &str, work_dir: Option<&str>) -> TaskFlowResult<Vec<String>> {
        let safe_ws_id = validate_workspace_id_segment(workspace_id)?;
        let candidate = work_dir.map(str::trim).filter(|s| !s.is_empty());
        let rel = match candidate {
            Some(raw) => normalize_and_validate_work_dir(raw).unwrap_or(safe_ws_id),
            None => safe_ws_id,
        };
        Ok(rel.split('/').map(ToString::to_string).collect())
    }

    pub fn workspace_dir(&self, workspace_id: &str, work_dir: Option<&str>) -> PathBuf {
        let mut out = self.workspace_root.join("workspaces");
        let segs = Self::folder_segments(workspace_id, work_dir)
            .unwrap_or_else(|_| vec!["_invalid".to_string()]);
        for seg in segs {
            out.push(seg);
        }
        out
    }

    fn data_dir_in_root(
        root: &Path,
        workspace_id: &str,
        work_dir: Option<&str>,
    ) -> TaskFlowResult<PathBuf> {
        let mut out = root.to_path_buf();
        for seg in Self::folder_segments(workspace_id, work_dir)? {
            out.push(seg);
        }
        Ok(out)
    }

    fn resolve_root_path(&self, raw: &str) -> PathBuf {
        let p = PathBuf::from(raw.trim());
        if p.is_absolute() {
            normalize_workspace_path(p)
        } else {
            normalize_workspace_path(self.workspace_root.join(p))
        }
    }

    /// Returns configured data storage roots, or a single sibling `<workspace_root>/../process-data` fallback.
    pub fn effective_data_roots(&self) -> Vec<DataRootConfig> {
        if !self.data_roots.is_empty() {
            return self
                .data_roots
                .iter()
                .filter(|r| !r.path.trim().is_empty())
                .map(|r| {
                    let mut cloned = r.clone();
                    cloned.path = self
                        .resolve_root_path(&r.path)
                        .to_string_lossy()
                        .to_string();
                    cloned
                })
                .collect();
        }
        let default_root = self.workspace_root.join(".workdata");
        vec![DataRootConfig {
            path: normalize_workspace_path(default_root)
                .to_string_lossy()
                .to_string(),
            priority: 100,
            tags: Vec::new(),
            min_free_mb: 2048,
        }]
    }

    fn data_binding_meta_path(&self, workspace_id: &str) -> TaskFlowResult<PathBuf> {
        let safe_ws_id = validate_workspace_id_segment(workspace_id)?;
        Ok(self
            .workspace_root
            .join(".meta")
            .join(format!("{safe_ws_id}.data_binding.json")))
    }

    async fn cached_is_path_writable(&self, path: &Path, bypass_cache: bool) -> bool {
        let key = path.to_string_lossy().to_string();
        if !bypass_cache {
            let guard = self.writability_cache.lock().await;
            if let Some((val, checked_at)) = guard.get(&key)
                && checked_at.elapsed() < Duration::from_secs(60)
            {
                return *val;
            }
        }
        let writable = is_path_writable(path).await;
        let mut guard = self.writability_cache.lock().await;
        guard.insert(key, (writable, Instant::now()));
        writable
    }

    /// Probes every configured `data_root` for capacity, writability, and active workspace count.
    pub async fn collect_data_roots_info(&self, active_data_dirs: &[String]) -> Vec<DataRootInfo> {
        let roots = self.effective_data_roots();
        let mut infos = Vec::with_capacity(roots.len());
        for root in roots {
            let root_path = PathBuf::from(&root.path);
            let writable = self.cached_is_path_writable(&root_path, false).await;
            let (total_mb, available_mb, mount_point) = probe_path_disk_mb(&root_path)
                .await
                .unwrap_or((0, 0, root.path.clone()));
            let active_workspace_count = active_data_dirs
                .iter()
                .filter(|dir| {
                    let d = Path::new(dir.as_str());
                    d == root_path || d.starts_with(&root_path)
                })
                .count() as u32;
            infos.push(DataRootInfo {
                path: root.path,
                mount_point,
                total_mb,
                available_mb,
                writable,
                priority: root.priority,
                tags: root.tags,
                active_workspace_count,
            });
        }
        infos.sort_by(|a, b| {
            a.priority
                .cmp(&b.priority)
                .then_with(|| a.path.cmp(&b.path))
        });
        infos
    }

    /// Resolves an existing local data binding or selects the highest-priority eligible storage root.
    pub async fn resolve_or_select_data_dir(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        cfg: &ProcessDataStoreConfig,
        active_data_dirs: &[String],
    ) -> TaskFlowResult<(PathBuf, String)> {
        let safe_ws_id = validate_workspace_id_segment(workspace_id)?;
        let meta_path = self.data_binding_meta_path(&safe_ws_id)?;
        let roots = self.effective_data_roots();
        if let Ok(raw) = tokio::fs::read_to_string(&meta_path).await
            && let Ok(meta) = serde_json::from_str::<DataBindingMeta>(&raw)
        {
            let root_still_configured = roots.iter().any(|r| r.path == meta.root_path);
            let expected_dir =
                Self::data_dir_in_root(Path::new(&meta.root_path), &safe_ws_id, work_dir)?;
            let existing = PathBuf::from(&meta.data_dir);
            if root_still_configured
                && normalize_workspace_path(existing.clone())
                    == normalize_workspace_path(expected_dir.clone())
                && self
                    .cached_is_path_writable(Path::new(&meta.root_path), true)
                    .await
                && (!existing.exists() || self.cached_is_path_writable(&existing, true).await)
            {
                let _ = tokio::fs::create_dir_all(&existing).await;
                return Ok((existing, meta.root_path));
            }
        }

        let infos = self.collect_data_roots_info(active_data_dirs).await;
        let info_by_path: HashMap<&str, &DataRootInfo> =
            infos.iter().map(|i| (i.path.as_str(), i)).collect();

        let mut candidates: Vec<(&DataRootConfig, i64)> = Vec::new();
        for root in &roots {
            let root_path = PathBuf::from(&root.path);
            let writable = self.cached_is_path_writable(&root_path, true).await;
            if !writable {
                continue;
            }
            let Some(info) = info_by_path.get(root.path.as_str()) else {
                continue;
            };
            let min_required = root.min_free_mb.max(cfg.required_disk_mb);
            if min_required > 0 && (info.total_mb == 0 || (info.available_mb as u64) < min_required)
            {
                continue;
            }
            if !cfg.storage_tags.is_empty()
                && !cfg
                    .storage_tags
                    .iter()
                    .all(|tag| root.tags.iter().any(|rt| rt.eq_ignore_ascii_case(tag)))
            {
                continue;
            }
            candidates.push((root, info.available_mb));
        }

        candidates.sort_by(|(ra, avail_a), (rb, avail_b)| {
            ra.priority
                .cmp(&rb.priority)
                .then_with(|| Reverse(*avail_a).cmp(&Reverse(*avail_b)))
                .then_with(|| ra.path.cmp(&rb.path))
        });

        let Some((selected, _)) = candidates.first() else {
            return Err(TaskFlowError::InvalidRequest(format!(
                "no writable data_root on node satisfies min_free_mb / storage_tags for workspace '{safe_ws_id}'"
            )));
        };

        let data_dir = Self::data_dir_in_root(Path::new(&selected.path), &safe_ws_id, work_dir)?;
        tokio::fs::create_dir_all(&data_dir).await.map_err(|e| {
            TaskFlowError::GitSyncFailed(format!("create data_dir {:?} failed: {e}", data_dir))
        })?;
        if let Some(meta_parent) = meta_path.parent() {
            let _ = tokio::fs::create_dir_all(meta_parent).await;
        }
        let binding = DataBindingMeta {
            data_dir: data_dir.to_string_lossy().to_string(),
            root_path: selected.path.clone(),
        };
        if let Ok(bytes) = serde_json::to_vec_pretty(&binding) {
            let _ = tokio::fs::write(&meta_path, bytes).await;
        }
        Ok((normalize_workspace_path(data_dir), selected.path.clone()))
    }

    pub fn resolve_existing_data_dir(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
    ) -> TaskFlowResult<PathBuf> {
        let safe_ws_id = validate_workspace_id_segment(workspace_id)?;
        let meta_path = self.data_binding_meta_path(&safe_ws_id)?;
        let roots = self.effective_data_roots();
        if let Ok(raw) = fs::read_to_string(&meta_path)
            && let Ok(meta) = serde_json::from_str::<DataBindingMeta>(&raw)
            && roots.iter().any(|r| r.path == meta.root_path)
        {
            let p = PathBuf::from(&meta.data_dir);
            if p.is_dir() {
                return Ok(normalize_workspace_path(p));
            }
        }
        for root in roots {
            let candidate = Self::data_dir_in_root(Path::new(&root.path), &safe_ws_id, work_dir)?;
            if candidate.is_dir() {
                return Ok(normalize_workspace_path(candidate));
            }
        }
        Err(TaskFlowError::NotFound(format!(
            "process data directory for '{safe_ws_id}' does not exist on node"
        )))
    }

    pub async fn compute_dir_size_mb_bounded(
        &self,
        dir: &Path,
        ttl: Duration,
        max_wait: Duration,
    ) -> u64 {
        let key = normalize_workspace_path(dir.to_path_buf());
        let stale_mb = if let Ok(guard) = self.dir_size_cache.lock()
            && let Some((measured_at, cached_mb)) = guard.get(&key)
        {
            if !ttl.is_zero() && measured_at.elapsed() < ttl {
                return *cached_mb;
            }
            Some(*cached_mb)
        } else {
            None
        };

        let (mut rx, spawn_tx) = {
            let Ok(mut inflight) = self.dir_size_inflight.lock() else {
                if max_wait.is_zero() {
                    return stale_mb.unwrap_or(0);
                }
                return Self::compute_dir_size_mb(&key).await;
            };
            if let Some(existing_rx) = inflight.get(&key) {
                (existing_rx.clone(), None)
            } else {
                let (tx, rx) = tokio::sync::watch::channel(None);
                inflight.insert(key.clone(), rx.clone());
                (rx, Some(tx))
            }
        };

        if let Some(tx) = spawn_tx {
            let key_bg = key.clone();
            let cache = self.dir_size_cache.clone();
            let inflight = self.dir_size_inflight.clone();
            tokio::spawn(async move {
                let measured_mb = Self::compute_dir_size_mb(&key_bg).await;
                if let Ok(mut guard) = cache.lock() {
                    guard.insert(key_bg.clone(), (Instant::now(), measured_mb));
                }
                if let Ok(mut guard) = inflight.lock() {
                    guard.remove(&key_bg);
                }
                let _ = tx.send(Some(measured_mb));
            });
        }

        if let Some(mb) = *rx.borrow() {
            return mb;
        }
        if max_wait.is_zero() {
            return stale_mb.unwrap_or(0);
        }
        match tokio::time::timeout(max_wait, rx.wait_for(|v| v.is_some())).await {
            Ok(Ok(val)) => (*val).unwrap_or_else(|| stale_mb.unwrap_or(0)),
            _ => stale_mb.unwrap_or(0),
        }
    }

    pub async fn compute_dir_size_mb_cached(&self, dir: &Path, ttl: Duration) -> u64 {
        self.compute_dir_size_mb_bounded(dir, ttl, Duration::from_secs(30))
            .await
    }

    pub async fn compute_dir_size_mb(dir: &Path) -> u64 {
        let path = dir.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let mut total_bytes: u64 = 0;
            let mut stack = vec![path];
            while let Some(cur) = stack.pop() {
                let Ok(rd) = fs::read_dir(&cur) else {
                    continue;
                };
                for item in rd.flatten() {
                    let Ok(ft) = item.file_type() else {
                        continue;
                    };
                    if ft.is_symlink() {
                        continue;
                    }
                    if ft.is_dir() {
                        stack.push(item.path());
                    } else if let Ok(meta) = item.metadata() {
                        total_bytes = total_bytes.saturating_add(meta.len());
                    }
                }
            }
            if total_bytes == 0 {
                0
            } else {
                total_bytes.div_ceil(1024 * 1024)
            }
        })
        .await
        .unwrap_or(0)
    }

    pub fn active_dir(&self, workspace_id: &str) -> PathBuf {
        self.workspace_dir(workspace_id, None)
    }

    pub fn cache_dir(&self, workspace_id: &str) -> PathBuf {
        self.workspace_root.join(".cache").join(workspace_id)
    }

    /// Physical node-local workspace temp dir (`$TASKFLOW_TMP_DIR`) outside `workspaces/<ws>/`.
    pub fn workspace_tmp_dir(&self, workspace_id: &str) -> PathBuf {
        let safe_ws =
            validate_workspace_id_segment(workspace_id).unwrap_or_else(|_| "_invalid".to_string());
        self.scratch_root.join("workspaces").join(safe_ws)
    }

    pub fn workspace_runtime_dir(&self, workspace_id: &str) -> PathBuf {
        self.workspace_tmp_dir(workspace_id)
            .join(crate::runtime_resources::RUNTIME_DIR_REL)
    }

    pub fn workspace_chat_attachments_dir(&self, workspace_id: &str) -> PathBuf {
        self.workspace_tmp_dir(workspace_id)
            .join("chat-attachments")
    }

    pub fn scratch_attempt_dir(&self, workspace_id: &str, item_id: &str, attempt: u32) -> PathBuf {
        self.workspace_tmp_dir(workspace_id)
            .join("runs")
            .join(item_id)
            .join(format!("attempt-{attempt}"))
    }

    pub(crate) async fn lock_for_workspace(&self, workspace_id: &str) -> Arc<Mutex<()>> {
        let mut map = self.workspace_locks.lock().await;
        map.entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    pub(crate) async fn gc_lock_for_workspace(&self, workspace_id: &str) -> Arc<RwLock<()>> {
        let mut map = self.workspace_gc_locks.lock().await;
        map.entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(RwLock::new(())))
            .clone()
    }

    fn cancel_inflight_workspace_repack(&self, workspace_id: &str) {
        if let Ok(map) = self.repack_cancels.lock()
            && let Some(tx) = map.get(workspace_id)
        {
            let _ = tx.send(true);
        }
    }

    pub(crate) async fn lock_for_data_repo(
        &self,
        workspace_id: &str,
        repo_id: &str,
    ) -> Arc<Mutex<()>> {
        let mut map = self.data_repo_locks.lock().await;
        map.entry((workspace_id.to_string(), repo_id.to_ascii_lowercase()))
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn is_ssh_git_url(url: &str) -> bool {
        let u = url.trim();
        if u.starts_with("ssh://") {
            return true;
        }
        if u.contains("://") || u.starts_with('/') {
            return false;
        }
        // Exclude Windows drive-letter paths like C:\repo or C:/repo.
        let bytes = u.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            return false;
        }
        u.contains(':')
    }

    fn is_loopback_git_url(git_repo_url: &str) -> bool {
        git_repo_url.contains("://127.0.0.1")
            || git_repo_url.contains("://localhost")
            || git_repo_url.contains("://[::1]")
    }

    fn git_config_instead_of_self_maps(git_repo_url: &str) -> Vec<(String, String)> {
        if git_repo_url.chars().any(char::is_control) {
            return Vec::new();
        }
        let u = git_repo_url.trim();
        if !(u.starts_with("http://") || u.starts_with("https://")) {
            return Vec::new();
        }
        let Some((_, rest)) = u.split_once("://") else {
            return Vec::new();
        };
        let Some((authority, path_after_slash)) = rest.split_once('/') else {
            return Vec::new();
        };
        if authority.is_empty()
            || authority.contains('@')
            || path_after_slash.trim_matches('/').is_empty()
        {
            return Vec::new();
        }
        let mut cfgs = vec![
            (format!("url.{u}.insteadOf"), u.to_string()),
            (format!("url.{u}.pushInsteadOf"), u.to_string()),
        ];
        if let Some(without_git) = u.strip_suffix(".git")
            && without_git
                .split_once("://")
                .and_then(|(_, r)| r.split_once('/'))
                .is_some_and(|(_, p)| !p.trim_matches('/').is_empty())
        {
            cfgs.push((
                format!("url.{without_git}.insteadOf"),
                without_git.to_string(),
            ));
            cfgs.push((
                format!("url.{without_git}.pushInsteadOf"),
                without_git.to_string(),
            ));
        }
        cfgs
    }

    fn git_auth_env(git_repo_url: &str, token: Option<&str>) -> Vec<(String, String)> {
        let mut envs = Vec::new();
        let trimmed = git_repo_url.trim();
        let is_http = trimmed.starts_with("http://") || trimmed.starts_with("https://");
        let is_loopback = Self::is_loopback_git_url(trimmed);
        let mut git_configs: Vec<(String, String)> = Vec::new();
        if is_http {
            if let Some(tok) = token
                && !tok.is_empty()
                && !tok.chars().any(|c| matches!(c, '\r' | '\n' | '\0'))
            {
                let hdr_val = if let Some(raw_hdr) = tok.strip_prefix("__HDR__:") {
                    raw_hdr.to_string()
                } else {
                    format!("Authorization: Bearer {tok}")
                };
                git_configs.push(("http.extraheader".to_string(), hdr_val));
            }
            git_configs.extend(Self::git_config_instead_of_self_maps(git_repo_url));
        }
        if !git_configs.is_empty() {
            envs.push((
                "GIT_CONFIG_COUNT".to_string(),
                git_configs.len().to_string(),
            ));
            for (idx, (k, v)) in git_configs.into_iter().enumerate() {
                envs.push((format!("GIT_CONFIG_KEY_{idx}"), k));
                envs.push((format!("GIT_CONFIG_VALUE_{idx}"), v));
            }
        }
        if is_loopback {
            envs.push(("NO_PROXY".to_string(), "*".to_string()));
            envs.push(("no_proxy".to_string(), "*".to_string()));
        }
        if !is_http
            && Self::is_ssh_git_url(trimmed)
            && std::env::var_os("GIT_SSH_COMMAND").is_none()
        {
            envs.push((
                "GIT_SSH_COMMAND".to_string(),
                "ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=30 -o ServerAliveCountMax=3".to_string(),
            ));
        }
        envs
    }

    fn git_remote_probe_auth_env(git_repo_url: &str, token: Option<&str>) -> Vec<(String, String)> {
        let mut envs = Self::git_auth_env(git_repo_url, token);
        if std::env::var_os("GIT_SSH_COMMAND").is_none() {
            envs.retain(|(k, _)| k != "GIT_SSH_COMMAND");
            envs.push((
                "GIT_SSH_COMMAND".to_string(),
                "ssh -o BatchMode=yes -o ConnectTimeout=5".to_string(),
            ));
        }
        envs
    }

    fn apply_resolved_git_proxy_env(
        envs: &mut Vec<(String, String)>,
        proxy_url: &str,
        has_process_proxy: bool,
        has_process_no_proxy: bool,
    ) {
        let has_env_proxy = ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"]
            .iter()
            .any(|key| {
                envs.iter()
                    .any(|(k, v)| k.eq_ignore_ascii_case(key) && !v.trim().is_empty())
            });
        let clean = proxy_url.trim();
        if has_env_proxy || has_process_proxy || clean.is_empty() {
            return;
        }
        for key in ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"] {
            envs.push((key.to_string(), clean.to_string()));
        }
        let has_env_no_proxy = ["NO_PROXY", "no_proxy"].iter().any(|key| {
            envs.iter()
                .any(|(k, v)| k.eq_ignore_ascii_case(key) && !v.trim().is_empty())
        });
        if !has_env_no_proxy && !has_process_no_proxy {
            envs.push((
                "NO_PROXY".to_string(),
                "127.0.0.1,localhost,::1".to_string(),
            ));
            envs.push((
                "no_proxy".to_string(),
                "127.0.0.1,localhost,::1".to_string(),
            ));
        }
    }

    async fn append_outbound_proxy_env(envs: &mut Vec<(String, String)>, git_repo_url: &str) {
        let trimmed = git_repo_url.trim();
        let is_http = trimmed.starts_with("http://") || trimmed.starts_with("https://");
        if !is_http || Self::is_loopback_git_url(trimmed) {
            return;
        }
        let has_proc_proxy = ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"]
            .iter()
            .any(|k| std::env::var(k).is_ok_and(|v| !v.trim().is_empty()));
        if has_proc_proxy {
            return;
        }
        let has_proc_no_proxy = ["NO_PROXY", "no_proxy"]
            .iter()
            .any(|k| std::env::var(k).is_ok_and(|v| !v.trim().is_empty()));
        let target_url = trimmed.to_string();
        if let Ok(Ok(Some(resolved))) = tokio::time::timeout(
            Duration::from_secs(3),
            tokio::task::spawn_blocking(move || {
                taskflow_updater::resolve_outbound_proxy(None, &target_url)
            }),
        )
        .await
        {
            Self::apply_resolved_git_proxy_env(envs, &resolved, false, has_proc_no_proxy);
            tracing::debug!(
                proxy = %taskflow_updater::redact_proxy_url(&resolved),
                repo = %sanitize_git_url_for_display(trimmed),
                "injected resolved outbound proxy env for git command"
            );
        }
    }

    async fn resolve_git_auth_env(
        git_repo_url: &str,
        token: Option<&str>,
    ) -> Vec<(String, String)> {
        let mut envs = Self::git_auth_env(git_repo_url, token);
        Self::append_outbound_proxy_env(&mut envs, git_repo_url).await;
        Self::append_ssh_outbound_proxy_env(&mut envs, git_repo_url, false).await;
        envs
    }

    async fn resolve_git_remote_probe_auth_env(
        git_repo_url: &str,
        token: Option<&str>,
    ) -> Vec<(String, String)> {
        let mut envs = Self::git_remote_probe_auth_env(git_repo_url, token);
        Self::append_outbound_proxy_env(&mut envs, git_repo_url).await;
        Self::append_ssh_outbound_proxy_env(&mut envs, git_repo_url, true).await;
        envs
    }

    fn extract_ssh_git_host(url: &str) -> Option<String> {
        let u = url.trim();
        if !Self::is_ssh_git_url(u) {
            return None;
        }
        let host_raw = if let Some(rest) = u.strip_prefix("ssh://") {
            let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
            let authority = &rest[..auth_end];
            let host_port = authority
                .rsplit_once('@')
                .map(|(_, hp)| hp)
                .unwrap_or(authority);
            if let Some(bracketed) = host_port.strip_prefix('[') {
                bracketed.split_once(']')?.0
            } else if let Some((h, p)) = host_port.rsplit_once(':') {
                if !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()) {
                    h
                } else {
                    return None;
                }
            } else {
                host_port
            }
        } else {
            let (before_colon, _) = u.split_once(':')?;
            before_colon
                .rsplit_once('@')
                .map(|(_, h)| h)
                .unwrap_or(before_colon)
        };
        let host = host_raw.trim();
        if host.is_empty()
            || host.len() > 255
            || host.starts_with('-')
            || !host
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ':'))
        {
            return None;
        }
        Some(host.to_string())
    }

    fn parse_ssh_effective_config(stdout: &str) -> Option<SshHostEffectiveConfig> {
        let mut hostname: Option<String> = None;
        let mut has_custom_proxy = false;
        for line in stdout.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some((key, val)) = trimmed.split_once(char::is_whitespace) else {
                continue;
            };
            let val = val.trim();
            match key.to_ascii_lowercase().as_str() {
                "hostname" if hostname.is_none() && !val.is_empty() => {
                    hostname = Some(val.to_ascii_lowercase());
                }
                "proxycommand" | "proxyjump"
                    if !val.is_empty() && !val.eq_ignore_ascii_case("none") =>
                {
                    has_custom_proxy = true;
                }
                _ => {}
            }
        }
        hostname.map(|hostname| SshHostEffectiveConfig {
            hostname,
            has_custom_proxy,
        })
    }

    async fn run_ssh_probe_g(
        ssh_host: &str,
        config_file: Option<&Path>,
    ) -> Option<SshHostEffectiveConfig> {
        let snap = crate::host_env::global_host_env().snapshot().await;
        #[cfg_attr(not(windows), allow(unused_mut))]
        let mut ssh_bin = snap
            .resolve_executable("ssh", None)
            .map(|p| p.to_string_lossy().to_string());
        #[cfg(windows)]
        if ssh_bin.is_none()
            && let Some(git_path) = snap.resolve_executable("git", None)
            && let Some(candidate) = git_path
                .parent()
                .and_then(|p| p.parent())
                .map(|p| p.join("usr").join("bin").join("ssh.exe"))
            && candidate.is_file()
        {
            ssh_bin = Some(candidate.to_string_lossy().to_string());
        }
        let ssh_exe = ssh_bin.unwrap_or_else(|| "ssh".to_string());
        let mut cmd = Command::new(ssh_exe);
        apply_host_snapshot_to_tokio_git_cmd(&mut cmd, &snap);
        cmd.arg("-G");
        if let Some(cfg) = config_file {
            cmd.arg("-F").arg(cfg);
        }
        cmd.args(["--", ssh_host])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }

        match tokio::time::timeout(Duration::from_secs(2), cmd.output()).await {
            Ok(Ok(out)) if out.status.success() => {
                Self::parse_ssh_effective_config(&String::from_utf8_lossy(&out.stdout))
            }
            _ => None,
        }
    }

    async fn probe_ssh_host_config(ssh_host: &str) -> Option<SshHostEffectiveConfig> {
        const CACHE_TTL: Duration = Duration::from_secs(30);
        const CACHE_MAX: usize = 64;
        type SshHostConfigCache = HashMap<String, (Instant, Option<SshHostEffectiveConfig>)>;
        static CACHE: std::sync::OnceLock<std::sync::Mutex<SshHostConfigCache>> =
            std::sync::OnceLock::new();

        let key = ssh_host.to_string();
        let cache = CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
        if let Ok(guard) = cache.lock()
            && let Some((ts, cached)) = guard.get(&key)
            && ts.elapsed() < CACHE_TTL
        {
            return cached.clone();
        }

        let parsed = Self::run_ssh_probe_g(ssh_host, None).await;
        if let Ok(mut guard) = cache.lock() {
            if guard.len() >= CACHE_MAX {
                guard.clear();
            }
            guard.insert(key, (Instant::now(), parsed.clone()));
        }
        parsed
    }

    fn resolve_socks5_env_proxy(target_host: &str) -> Option<String> {
        for np_key in ["NO_PROXY", "no_proxy"] {
            if let Ok(bypass) = std::env::var(np_key)
                && taskflow_updater::proxy::host_matches_bypass_list(target_host, &bypass)
            {
                return None;
            }
        }
        for key in ["ALL_PROXY", "all_proxy"] {
            if let Ok(raw) = std::env::var(key) {
                let val = raw.trim();
                let lower = val.to_ascii_lowercase();
                if (lower.starts_with("socks5://") || lower.starts_with("socks5h://"))
                    && crate::ssh_proxy::parse_ssh_proxy_url(val).is_ok()
                {
                    return Some(val.to_string());
                }
            }
        }
        None
    }

    fn resolve_ssh_outbound_proxy_url(ssh_host: &str, resolved_hostname: &str) -> Option<String> {
        if taskflow_updater::proxy::is_loopback_host(resolved_hostname)
            || taskflow_updater::proxy::is_local_or_private_host(resolved_hostname)
        {
            return None;
        }
        let host_for_url = |h: &str| -> String {
            if h.contains(':') && !h.starts_with('[') {
                format!("https://[{h}]/")
            } else {
                format!("https://{h}/")
            }
        };
        let check_orig_host =
            ssh_host.contains('.') && !ssh_host.eq_ignore_ascii_case(resolved_hostname);
        if check_orig_host {
            for np_key in ["NO_PROXY", "no_proxy"] {
                if let Ok(bypass) = std::env::var(np_key)
                    && taskflow_updater::proxy::host_matches_bypass_list(ssh_host, &bypass)
                {
                    return None;
                }
            }
        }
        let probe_url_resolved = host_for_url(resolved_hostname);
        if let Some(proxy_url) = taskflow_updater::resolve_outbound_proxy(None, &probe_url_resolved)
        {
            if check_orig_host {
                let probe_url_orig = host_for_url(ssh_host);
                taskflow_updater::resolve_outbound_proxy(None, &probe_url_orig)?;
            }
            if proxy_url.to_ascii_lowercase().starts_with("http://") {
                return Some(proxy_url);
            }
        }
        Self::resolve_socks5_env_proxy(resolved_hostname)
    }

    fn normalize_ssh_proxy_helper_exe_str(raw: &str, convert_backslashes: bool) -> Option<String> {
        let stripped = if let Some(s) = raw.strip_prefix(r"\\?\") {
            if s.len() >= 4 && s[..4].eq_ignore_ascii_case(r"UNC\") {
                return None;
            }
            s
        } else {
            raw
        };
        let normalized = if convert_backslashes {
            stripped.replace('\\', "/")
        } else {
            stripped.to_string()
        };
        if normalized.is_empty()
            || normalized.chars().any(|c| {
                matches!(
                    c,
                    '\'' | '"'
                        | '\\'
                        | '\n'
                        | '\r'
                        | '\0'
                        | '\t'
                        | '`'
                        | '$'
                        | ';'
                        | '|'
                        | '&'
                        | '<'
                        | '>'
                        | '('
                        | ')'
                        | '%'
                        | '!'
                        | '*'
                        | '?'
                        | '{'
                        | '}'
                        | '['
                        | ']'
                )
            })
        {
            return None;
        }
        let file_name = normalized.rsplit('/').next()?;
        let stem = match file_name.rsplit_once('.') {
            Some((base, ext)) if ext.eq_ignore_ascii_case("exe") => base,
            _ => file_name,
        };
        if !stem.eq_ignore_ascii_case("taskflow-agent") {
            return None;
        }
        Some(normalized)
    }

    fn normalize_ssh_proxy_helper_exe_path(path: &Path) -> Option<String> {
        Self::normalize_ssh_proxy_helper_exe_str(path.to_str()?, cfg!(windows))
    }

    fn resolve_ssh_proxy_helper_exe() -> Option<String> {
        let exe = std::env::current_exe().ok()?;
        Self::normalize_ssh_proxy_helper_exe_path(&exe)
    }

    fn apply_ssh_outbound_proxy_env(
        envs: &mut Vec<(String, String)>,
        proxy_url: &str,
        helper_exe: &str,
        probe_mode: bool,
    ) -> bool {
        if crate::ssh_proxy::parse_ssh_proxy_url(proxy_url).is_err() {
            return false;
        }
        let Some((_, ssh_cmd)) = envs.iter_mut().find(|(k, _)| k == "GIT_SSH_COMMAND") else {
            return false;
        };
        if ssh_cmd.to_ascii_lowercase().contains("proxycommand") {
            return false;
        }
        ssh_cmd.push_str(&format!(
            " -o 'ProxyCommand=\"{helper_exe}\" --ssh-proxy-connect %h %p'"
        ));
        envs.push(("TASKFLOW_SSH_PROXY_URL".to_string(), proxy_url.to_string()));
        if probe_mode {
            envs.push((
                "TASKFLOW_SSH_PROXY_CONNECT_TIMEOUT_SECS".to_string(),
                "4".to_string(),
            ));
        }
        true
    }

    async fn append_ssh_outbound_proxy_env(
        envs: &mut Vec<(String, String)>,
        git_repo_url: &str,
        probe_mode: bool,
    ) {
        let trimmed = git_repo_url.trim();
        let is_http = trimmed.starts_with("http://") || trimmed.starts_with("https://");
        if is_http
            || !Self::is_ssh_git_url(trimmed)
            || std::env::var_os("GIT_SSH_COMMAND").is_some()
        {
            return;
        }
        let Some(helper_exe) = Self::resolve_ssh_proxy_helper_exe() else {
            return;
        };
        let Some(ssh_host) = Self::extract_ssh_git_host(trimmed) else {
            return;
        };
        let Some(cfg) = Self::probe_ssh_host_config(&ssh_host).await else {
            return;
        };
        if cfg.has_custom_proxy {
            return;
        }
        let ssh_host_bg = ssh_host.clone();
        let resolved_hostname_bg = cfg.hostname.clone();
        let resolved = tokio::time::timeout(
            Duration::from_secs(3),
            tokio::task::spawn_blocking(move || {
                Self::resolve_ssh_outbound_proxy_url(&ssh_host_bg, &resolved_hostname_bg)
            }),
        )
        .await;
        if let Ok(Ok(Some(proxy_url))) = resolved
            && Self::apply_ssh_outbound_proxy_env(envs, &proxy_url, &helper_exe, probe_mode)
        {
            tracing::debug!(
                proxy = %taskflow_updater::redact_proxy_url(&proxy_url),
                repo = %sanitize_git_url_for_display(trimmed),
                probe_mode,
                "injected SSH ProxyCommand helper for git command"
            );
        }
    }

    pub async fn invalidate_remote_probe_cache(
        &self,
        workspace_id: &str,
        scope: Option<GitRepoScope>,
    ) {
        let mut cache = self.remote_probe_cache.lock().await;
        cache.retain(|(ws, sc, _), _| {
            ws != workspace_id || scope.is_some_and(|target| *sc != target)
        });
    }

    pub async fn invalidate_repo_remote_probe_cache(
        &self,
        workspace_id: &str,
        scope: GitRepoScope,
        repo_id: Option<&str>,
    ) {
        let mut cache = self.remote_probe_cache.lock().await;
        if let Some(rid) = repo_id.map(str::trim).filter(|s| !s.is_empty()) {
            cache.remove(&(
                workspace_id.to_string(),
                scope,
                Some(rid.to_ascii_lowercase()),
            ));
        } else {
            cache.retain(|(ws, sc, _), _| ws != workspace_id || *sc != scope);
        }
    }

    pub fn is_git_auth_error(err: &TaskFlowError) -> bool {
        is_git_auth_error(err)
    }

    async fn run_git_raw_with_timeout(
        &self,
        cwd: &Path,
        extra_env: &[(String, String)],
        args: &[&str],
        timeout: Duration,
    ) -> TaskFlowResult<String> {
        #[cfg(test)]
        {
            if let Some(target) = self.test_fail_git_raw_args.lock().unwrap().as_ref()
                && target.len() == args.len()
                && target.iter().zip(args.iter()).all(|(a, b)| a == b)
            {
                return Err(TaskFlowError::Internal(format!(
                    "injected test failure for git {args:?}"
                )));
            }
        }
        let prepare_cmd = |snap: &crate::host_env::HostEnvSnapshot| -> Command {
            let mut c = build_tokio_git_command_with_snap(cwd, snap);
            c.kill_on_drop(true)
                .stdin(std::process::Stdio::null())
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GIT_ASKPASS", "")
                .env("GCM_INTERACTIVE", "never");
            for (k, v) in extra_env {
                c.env(k, v);
            }
            for a in args {
                c.arg(a);
            }
            c
        };
        let redacted_args = || -> Vec<String> {
            args.iter()
                .map(|a| sanitize_git_url_for_display(a))
                .collect()
        };
        let initial_snap = crate::host_env::global_host_env().snapshot().await;
        let mut cmd = prepare_cmd(&initial_snap);
        let out = match tokio::time::timeout(timeout, cmd.output()).await {
            Ok(Ok(o)) => o,
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                if !cwd.exists() {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "failed spawning git {:?} in missing cwd '{}': {e}",
                        redacted_args(),
                        cwd.display()
                    )));
                }
                let (refreshed_snap, did_refresh) = crate::host_env::global_host_env()
                    .refresh_if_allowed(false, Some(initial_snap.captured_at))
                    .await;
                if refreshed_snap
                    .resolve_executable("git", Some(cwd))
                    .is_some()
                {
                    let mut retry_cmd = prepare_cmd(&refreshed_snap);
                    match tokio::time::timeout(timeout, retry_cmd.output()).await {
                        Ok(Ok(o)) => o,
                        Ok(Err(e2)) => {
                            let suffix = if e2.kind() == std::io::ErrorKind::NotFound {
                                format!(
                                    "\n{}",
                                    crate::host_env::format_preflight_missing_banner(
                                        "Git 仓库同步",
                                        &["git".to_string()],
                                        &refreshed_snap,
                                        did_refresh,
                                    )
                                )
                            } else {
                                String::new()
                            };
                            return Err(TaskFlowError::GitSyncFailed(format!(
                                "failed spawning git {:?}: {e2}{suffix}",
                                redacted_args()
                            )));
                        }
                        Err(_) => {
                            return Err(TaskFlowError::GitSyncFailed(format!(
                                "git {:?} timed out after {}s",
                                redacted_args(),
                                timeout.as_secs()
                            )));
                        }
                    }
                } else {
                    let banner = crate::host_env::format_preflight_missing_banner(
                        "Git 仓库同步",
                        &["git".to_string()],
                        &refreshed_snap,
                        did_refresh,
                    );
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "failed spawning git {:?}: {e}\n{banner}",
                        redacted_args()
                    )));
                }
            }
            Ok(Err(e)) => {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "failed spawning git {:?}: {e}",
                    redacted_args()
                )));
            }
            Err(_) => {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "git {:?} timed out after {}s",
                    redacted_args(),
                    timeout.as_secs()
                )));
            }
        };
        if !out.status.success() {
            let stderr =
                sanitize_git_error_summary(String::from_utf8_lossy(&out.stderr).trim(), 400);
            let stdout =
                sanitize_git_error_summary(String::from_utf8_lossy(&out.stdout).trim(), 400);
            return Err(TaskFlowError::GitSyncFailed(format!(
                "git {:?} failed ({}): {} {}",
                redacted_args(),
                out.status,
                stderr,
                stdout
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    }

    async fn run_git_clone_with_stall_timeout(
        &self,
        cwd: &Path,
        extra_env: &[(String, String)],
        args: &[&str],
        total_timeout: Duration,
        stall_timeout: Duration,
    ) -> TaskFlowResult<String> {
        let mut effective_args: Vec<&str> = Vec::with_capacity(args.len() + 1);
        let has_progress_flag = args
            .iter()
            .any(|a| matches!(*a, "--progress" | "--quiet" | "-q"));
        if matches!(args.first(), Some(&"clone") | Some(&"fetch")) && !has_progress_flag {
            effective_args.push(args[0]);
            effective_args.push("--progress");
            effective_args.extend_from_slice(&args[1..]);
        } else {
            effective_args.extend_from_slice(args);
        }
        let prepare_cmd = |snap: &crate::host_env::HostEnvSnapshot| -> Command {
            let mut c = build_tokio_git_command_with_snap(cwd, snap);
            c.env("GIT_TERMINAL_PROMPT", "0")
                .env("GIT_ASKPASS", "")
                .env("GCM_INTERACTIVE", "never");
            for (k, v) in extra_env {
                c.env(k, v);
            }
            for a in &effective_args {
                c.arg(a);
            }
            c
        };
        let display_args: Vec<String> = effective_args
            .iter()
            .map(|a| sanitize_git_url_for_display(a))
            .collect();
        let initial_snap = crate::host_env::global_host_env().snapshot().await;
        match run_git_clone_cmd_inner(
            prepare_cmd(&initial_snap),
            &display_args,
            total_timeout,
            stall_timeout,
        )
        .await
        {
            Ok(out) => Ok(out),
            Err(CloneCmdError::Failed(err)) => Err(err),
            Err(CloneCmdError::SpawnNotFound(e)) => {
                if !cwd.exists() {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "failed spawning git {display_args:?} in missing cwd '{}': {e}",
                        cwd.display()
                    )));
                }
                let (refreshed_snap, did_refresh) = crate::host_env::global_host_env()
                    .refresh_if_allowed(false, Some(initial_snap.captured_at))
                    .await;
                if refreshed_snap
                    .resolve_executable("git", Some(cwd))
                    .is_some()
                {
                    match run_git_clone_cmd_inner(
                        prepare_cmd(&refreshed_snap),
                        &display_args,
                        total_timeout,
                        stall_timeout,
                    )
                    .await
                    {
                        Ok(out) => Ok(out),
                        Err(CloneCmdError::Failed(err)) => Err(err),
                        Err(CloneCmdError::SpawnNotFound(e2)) => {
                            let banner = crate::host_env::format_preflight_missing_banner(
                                "Git 仓库同步",
                                &["git".to_string()],
                                &refreshed_snap,
                                did_refresh,
                            );
                            Err(TaskFlowError::GitSyncFailed(format!(
                                "failed spawning git {display_args:?}: {e2}\n{banner}"
                            )))
                        }
                    }
                } else {
                    let banner = crate::host_env::format_preflight_missing_banner(
                        "Git 仓库同步",
                        &["git".to_string()],
                        &refreshed_snap,
                        did_refresh,
                    );
                    Err(TaskFlowError::GitSyncFailed(format!(
                        "failed spawning git {display_args:?}: {e}\n{banner}"
                    )))
                }
            }
        }
    }

    async fn run_git_with_timeout(
        &self,
        cwd: &Path,
        extra_env: &[(String, String)],
        args: &[&str],
        timeout: Duration,
    ) -> TaskFlowResult<String> {
        Ok(self
            .run_git_raw_with_timeout(cwd, extra_env, args, timeout)
            .await?
            .trim()
            .to_string())
    }

    async fn run_git_raw(
        &self,
        cwd: &Path,
        extra_env: &[(String, String)],
        args: &[&str],
    ) -> TaskFlowResult<String> {
        self.run_git_raw_with_timeout(cwd, extra_env, args, Duration::from_secs(180))
            .await
    }

    async fn run_git(
        &self,
        cwd: &Path,
        extra_env: &[(String, String)],
        args: &[&str],
    ) -> TaskFlowResult<String> {
        self.run_git_with_timeout(cwd, extra_env, args, Duration::from_secs(180))
            .await
    }

    async fn fetch_with_partial_fallback(
        &self,
        dir: &Path,
        auth: &[(String, String)],
        repo_url: &str,
        refspec: &str,
        total_timeout: Duration,
        stall_timeout: Duration,
    ) -> TaskFlowResult<()> {
        if let Err(err) = self
            .run_git_clone_with_stall_timeout(
                dir,
                auth,
                &["fetch", "--filter=blob:none", "origin", refspec],
                total_timeout,
                stall_timeout,
            )
            .await
        {
            let hinted =
                TaskFlowError::GitSyncFailed(format_clone_failure_hint(repo_url, &err.to_string()));
            if Self::is_transient_git_remote_error(&hinted) {
                return Err(hinted);
            }
            self.run_git_clone_with_stall_timeout(
                dir,
                auth,
                &["fetch", "origin", refspec],
                total_timeout,
                stall_timeout,
            )
            .await
            .map_err(|fallback_err| {
                TaskFlowError::GitSyncFailed(format_clone_failure_hint(
                    repo_url,
                    &fallback_err.to_string(),
                ))
            })?;
        }
        Ok(())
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
        self.run_git(
            &cache,
            &[],
            &["remote", "add", "origin", "--", &req.git_repo_url],
        )
        .await?;

        let auth =
            Self::resolve_git_auth_env(&req.git_repo_url, req.scoped_git_token.as_deref()).await;
        let refspec = format!(
            "refs/heads/{}:refs/heads/{}",
            req.source_branch, req.source_branch
        );
        let (clone_timeout, stall_timeout) = effective_git_clone_timeouts();
        self.fetch_with_partial_fallback(
            &cache,
            &auth,
            &req.git_repo_url,
            &refspec,
            clone_timeout,
            stall_timeout,
        )
        .await?;
        let sha = self
            .run_git(&cache, &[], &["rev-parse", &req.target_sha])
            .await
            .unwrap_or_else(|_| req.target_sha.clone());

        let (selected_data_root, fetched_data_sha, fetched_data_shas) = if let Some(ref pds) =
            req.process_data_store
            && pds.enabled
            && (!pds.git_repo_url.trim().is_empty() || pds.is_multi_repo())
        {
            match self
                .prefetch_data_repo_inner(
                    &req.workspace_id,
                    req.work_dir.as_deref(),
                    pds,
                    req.target_data_branch.as_deref(),
                    req.target_data_sha.as_deref(),
                    &req.target_data_repos,
                )
                .await
            {
                Ok(res) => res,
                Err(e) => {
                    tracing::warn!(
                        workspace_id = %req.workspace_id,
                        error = %e,
                        "prefetch process_data_store failed cleanly; will retry on activate"
                    );
                    (None, None, BTreeMap::new())
                }
            }
        } else {
            (None, None, BTreeMap::new())
        };

        Ok(PrefetchWorkspaceResponse {
            workspace_id: req.workspace_id.clone(),
            fetched_sha: sha,
            duration_ms: started.elapsed().as_millis() as u64,
            selected_data_root,
            fetched_data_sha,
            fetched_data_shas,
        })
    }

    fn effective_data_branch(
        cfg: &ProcessDataStoreConfig,
        override_branch: Option<&str>,
    ) -> String {
        cfg.configured_branch()
            .or_else(|| override_branch.map(str::trim).filter(|s| !s.is_empty()))
            .unwrap_or("main")
            .to_string()
    }

    async fn is_git_ancestor(&self, dir: &Path, ancestor: &str, descendant: &str) -> bool {
        self.run_git(
            dir,
            &[],
            &["merge-base", "--is-ancestor", ancestor, descendant],
        )
        .await
        .is_ok()
    }

    async fn configure_git_repo_identity(&self, dir: &Path) -> TaskFlowResult<()> {
        self.run_git(dir, &[], &["config", "core.autocrlf", "false"])
            .await?;
        self.run_git(dir, &[], &["config", "core.quotepath", "false"])
            .await?;
        self.run_git(dir, &[], &["config", "user.name", &self.git_user_name])
            .await?;
        self.run_git(dir, &[], &["config", "user.email", &self.git_user_email])
            .await?;
        Ok(())
    }

    async fn read_raw_remote_url(
        &self,
        dir: &Path,
        remote_name: &str,
        timeout: Duration,
    ) -> Option<String> {
        if remote_name.chars().any(char::is_control) {
            return None;
        }
        let clean_remote = remote_name.trim();
        if clean_remote.is_empty() {
            return None;
        }
        let cfg_key = format!("remote.{clean_remote}.url");
        if let Ok(raw) = self
            .run_git_with_timeout(dir, &[], &["config", "--get-all", "--", &cfg_key], timeout)
            .await
            && let Some(first) = raw.lines().map(str::trim).find(|s| !s.is_empty())
        {
            return Some(first.to_string());
        }
        self.run_git_with_timeout(
            dir,
            &[],
            &["remote", "get-url", "--", clean_remote],
            timeout,
        )
        .await
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    }

    async fn ensure_git_origin(&self, dir: &Path, url: &str) -> TaskFlowResult<()> {
        if let Some(existing) = self
            .read_raw_remote_url(dir, "origin", Duration::from_secs(180))
            .await
        {
            if existing.trim() != url.trim() {
                self.run_git(dir, &[], &["remote", "set-url", "origin", "--", url])
                    .await?;
            }
        } else {
            self.run_git(dir, &[], &["remote", "add", "origin", "--", url])
                .await?;
        }
        Ok(())
    }

    async fn is_remote_repo_empty(
        &self,
        cwd: &Path,
        auth: &[(String, String)],
        url: &str,
    ) -> TaskFlowResult<bool> {
        let out = self
            .run_git(cwd, auth, &["ls-remote", "--heads", "--", url])
            .await?;
        Ok(out.trim().is_empty())
    }

    /// Resolves and validates a relative `mount_path` inside a `MULTI_SUBDIR` container directory.
    pub fn resolve_safe_subrepo_dir(
        container_dir: &Path,
        mount_path: &str,
        field_prefix: &str,
    ) -> TaskFlowResult<(String, PathBuf)> {
        if container_dir.join(".git").exists() {
            return Err(TaskFlowError::Conflict(
                "CONTAINED_REPO_CONFLICT: MULTI_SUBDIR container root cannot contain .git"
                    .to_string(),
            ));
        }
        let clean_mount = normalize_and_validate_repo_mount_path(mount_path, field_prefix)?;
        let canon_container = fs::canonicalize(container_dir)
            .map(normalize_workspace_path)
            .unwrap_or_else(|_| normalize_workspace_path(container_dir.to_path_buf()));
        let mut candidate = container_dir.to_path_buf();
        for seg in clean_mount.split('/') {
            candidate.push(seg);
            if let Ok(meta) = fs::symlink_metadata(&candidate)
                && meta.file_type().is_symlink()
            {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "{field_prefix}.mount_path '{clean_mount}' traverses symlink component '{seg}'"
                )));
            }
        }
        if candidate.exists() {
            let canon_sub = fs::canonicalize(&candidate)
                .map(normalize_workspace_path)
                .map_err(|e| TaskFlowError::GitSyncFailed(format!("canonicalize subrepo: {e}")))?;
            if !canon_sub.starts_with(&canon_container) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "{field_prefix}.mount_path '{clean_mount}' escapes container directory"
                )));
            }
        }
        Ok((clean_mount, candidate))
    }

    pub(crate) fn build_data_repos_manifest_bytes(
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        states: &[DataRepoRuntimeState],
    ) -> TaskFlowResult<Vec<u8>> {
        let mut clean_cfg = cfg.clone();
        clean_cfg.strip_credentials_for_storage();
        let repos_json: Vec<Value> = clean_cfg
            .effective_repos()
            .into_iter()
            .map(|r| {
                let st = states
                    .iter()
                    .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id));
                let mount = r.effective_mount_path();
                let full_path = normalize_workspace_path(data_dir.join(&mount))
                    .to_string_lossy()
                    .to_string();
                json!({
                    "repo_id": r.repo_id,
                    "display_name": r.display_name,
                    "mount_path": mount,
                    "full_path": full_path,
                    "git_repo_url": sanitize_git_url_for_display(&r.git_repo_url),
                    "base_ref": r.base_ref,
                    "branch": st.and_then(|s| s.branch.clone()).or_else(|| r.effective_branch()),
                    "sync_policy": r.sync_policy,
                    "role": r.role,
                    "head_sha": st.and_then(|s| s.head_sha.clone()),
                    "dirty_count": st.map(|s| s.dirty_count).unwrap_or(0),
                })
            })
            .collect();
        let manifest = json!({
            "schema_version": "2.6",
            "layout_mode": "MULTI_SUBDIR",
            "data_dir": normalize_workspace_path(data_dir.to_path_buf()).to_string_lossy().to_string(),
            "repos": repos_json,
            "updated_at": Utc::now().to_rfc3339(),
        });
        serde_json::to_vec_pretty(&manifest).map_err(|e| TaskFlowError::Internal(e.to_string()))
    }

    pub(crate) async fn write_data_repos_manifest_at(
        ws_dir: &Path,
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        states: &[DataRepoRuntimeState],
    ) -> TaskFlowResult<()> {
        if !cfg.enabled || !cfg.is_multi_repo() {
            return Ok(());
        }
        let tf_dir = ws_dir.join(".taskflow");
        tokio::fs::create_dir_all(&tf_dir)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        let bytes = Self::build_data_repos_manifest_bytes(data_dir, cfg, states)?;
        atomic_write_bytes(&tf_dir.join("data_repos.json"), &bytes)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        let legacy_path = data_dir.join(".taskflow-data-repos.json");
        if legacy_path.exists() {
            let _ = tokio::fs::remove_file(&legacy_path).await;
        }
        Ok(())
    }

    async fn write_data_repos_manifest(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        states: &[DataRepoRuntimeState],
    ) -> TaskFlowResult<()> {
        if !cfg.enabled || !cfg.is_multi_repo() {
            return Ok(());
        }
        let ws_dir = self
            .resolve_existing_workspace_dir(workspace_id, work_dir)
            .unwrap_or_else(|_| self.workspace_dir(workspace_id, work_dir));
        Self::write_data_repos_manifest_at(&ws_dir, data_dir, cfg, states).await
    }

    async fn read_existing_manifest_states(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
    ) -> Vec<DataRepoRuntimeState> {
        let ws_dir = self
            .resolve_existing_workspace_dir(workspace_id, work_dir)
            .unwrap_or_else(|_| self.workspace_dir(workspace_id, work_dir));
        let path = ws_dir.join(".taskflow/data_repos.json");
        let Ok(bytes) = tokio::fs::read(&path).await else {
            return Vec::new();
        };
        let Ok(val) = serde_json::from_slice::<Value>(&bytes) else {
            return Vec::new();
        };
        val.get("repos")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        let repo_id = item.get("repo_id")?.as_str()?.to_string();
                        let mount_path = item
                            .get("mount_path")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string();
                        let branch = item
                            .get("branch")
                            .and_then(|v| v.as_str())
                            .map(str::to_string);
                        let head_sha = item
                            .get("head_sha")
                            .and_then(|v| v.as_str())
                            .map(str::to_string);
                        let dirty_count = item
                            .get("dirty_count")
                            .and_then(|v| v.as_u64())
                            .and_then(|n| u32::try_from(n).ok())
                            .unwrap_or(0);
                        Some(DataRepoRuntimeState {
                            repo_id,
                            mount_path,
                            branch,
                            head_sha,
                            dirty_count,
                            disk_used_mb: 0,
                            archive_warning: None,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    async fn is_healthy_git_repo(&self, dir: &Path) -> bool {
        dir.join(".git").exists()
            && !dir.join(".git/index.lock").exists()
            && self
                .run_git(dir, &[], &["rev-parse", "--git-dir"])
                .await
                .is_ok()
    }

    async fn clone_into_staging_and_promote(
        &self,
        target_dir: &Path,
        auth: &[(String, String)],
        clone_args_prefix: &[&str],
        repo_url: &str,
    ) -> TaskFlowResult<()> {
        static CLONE_STAGE_SEQ: AtomicU64 = AtomicU64::new(1);
        let parent = target_dir.parent().unwrap_or(target_dir);
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("create clone parent dir: {e}")))?;
        let seq = CLONE_STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
        let leaf = target_dir
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("repo");
        let stage_dir = parent.join(format!(
            ".taskflow-clone-{leaf}-{}-{seq}",
            std::process::id()
        ));
        if stage_dir.exists() {
            let _ = tokio::fs::remove_dir_all(&stage_dir).await;
        }
        let stage_str = stage_dir.to_string_lossy().to_string();
        let mut clone_args: Vec<&str> = Vec::with_capacity(clone_args_prefix.len() + 3);
        clone_args.extend_from_slice(clone_args_prefix);
        clone_args.push("--");
        clone_args.push(repo_url);
        clone_args.push(&stage_str);
        let (clone_timeout, stall_timeout) = effective_git_clone_timeouts();
        if let Err(err) = self
            .run_git_clone_with_stall_timeout(
                parent,
                auth,
                &clone_args,
                clone_timeout,
                stall_timeout,
            )
            .await
        {
            let _ = tokio::fs::remove_dir_all(&stage_dir).await;
            return Err(TaskFlowError::GitSyncFailed(format_clone_failure_hint(
                repo_url,
                &err.to_string(),
            )));
        }
        if target_dir.exists() {
            if let Err(err) = tokio::fs::remove_dir_all(target_dir).await {
                let _ = tokio::fs::remove_dir_all(&stage_dir).await;
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "clear empty target dir before promote: {err}"
                )));
            }
        }
        const BACKOFFS_MS: [u64; 4] = [15, 30, 60, 120];
        let mut attempt = 0usize;
        loop {
            match tokio::fs::rename(&stage_dir, target_dir).await {
                Ok(()) => return Ok(()),
                Err(err) if is_transient_fs_sharing_error(&err) && attempt < BACKOFFS_MS.len() => {
                    tokio::time::sleep(Duration::from_millis(BACKOFFS_MS[attempt])).await;
                    attempt += 1;
                }
                Err(err) => {
                    let _ = tokio::fs::remove_dir_all(&stage_dir).await;
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "promote cloned repo dir: {err}"
                    )));
                }
            }
        }
    }

    async fn prepare_multi_repo_targets(
        &self,
        data_dir: &Path,
        repos: &[DataRepoConfig],
    ) -> TaskFlowResult<Vec<(String, PathBuf)>> {
        let mut prepared = Vec::with_capacity(repos.len());
        for (idx, repo) in repos.iter().enumerate() {
            let (clean_mount, sub_dir) = Self::resolve_safe_subrepo_dir(
                data_dir,
                &repo.effective_mount_path(),
                &format!("process_data_store.repos[{idx}]"),
            )?;
            if let Some(parent) = sub_dir.parent() {
                tokio::fs::create_dir_all(parent).await.map_err(|e| {
                    TaskFlowError::GitSyncFailed(format!("create subrepo parent dir: {e}"))
                })?;
            }
            prepared.push((clean_mount, sub_dir));
        }
        Ok(prepared)
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_multi_repo_progress(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        progress_states: &Mutex<Vec<Option<DataRepoRuntimeState>>>,
        idx: usize,
        state: DataRepoRuntimeState,
    ) {
        let mut guard = progress_states.lock().await;
        if let Some(slot) = guard.get_mut(idx) {
            *slot = Some(state);
        }
        let snapshot: Vec<DataRepoRuntimeState> = guard.iter().flatten().cloned().collect();
        let _ = self
            .write_data_repos_manifest(workspace_id, work_dir, data_dir, cfg, &snapshot)
            .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_multi_repo_checkout_output(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        data_dir: PathBuf,
        cfg: &ProcessDataStoreConfig,
        repos: &[DataRepoConfig],
        ordered_states: Vec<DataRepoRuntimeState>,
    ) -> TaskFlowResult<DataRepoCheckoutOutput> {
        let mut total_dirty: u32 = 0;
        let mut total_disk: u64 = 0;
        let mut primary_branch: Option<String> = None;
        let mut primary_head: Option<String> = None;

        for (repo, state) in repos.iter().zip(ordered_states.iter()) {
            total_dirty = total_dirty.saturating_add(state.dirty_count);
            total_disk = total_disk.saturating_add(state.disk_used_mb);
            if repo.role == DataRepoRole::Primary || primary_branch.is_none() {
                primary_branch = state.branch.clone();
                primary_head = state.head_sha.clone();
            }
        }

        self.write_data_repos_manifest(workspace_id, work_dir, &data_dir, cfg, &ordered_states)
            .await?;
        let container_disk_mb = self
            .compute_dir_size_mb_bounded(&data_dir, Duration::from_secs(60), Duration::from_secs(2))
            .await
            .max(total_disk);

        Ok(DataRepoCheckoutOutput {
            active_data_dir: normalize_workspace_path(data_dir),
            data_repo_branch: primary_branch.unwrap_or_else(|| "main".to_string()),
            head_sha: primary_head,
            dirty_count: total_dirty,
            disk_used_mb: container_disk_mb,
            data_repos_state: ordered_states,
        })
    }

    async fn prefetch_single_data_dir(
        &self,
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        target_branch: Option<&str>,
        target_sha: Option<&str>,
    ) -> TaskFlowResult<Option<String>> {
        let auth = Self::resolve_git_auth_env(&cfg.git_repo_url, resolved_pds_git_token(cfg)).await;
        let branch = Self::effective_data_branch(cfg, target_branch);
        if !self.is_healthy_git_repo(data_dir).await {
            if data_dir.join(".git").exists() {
                let _ = tokio::fs::remove_dir_all(data_dir).await;
            }
            let parent = data_dir.parent().unwrap_or(data_dir);
            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("create prefetch parent: {e}"))
            })?;
            let is_empty_remote = self
                .is_remote_repo_empty(parent, &auth, &cfg.git_repo_url)
                .await?;
            if is_empty_remote {
                tokio::fs::create_dir_all(data_dir).await.map_err(|e| {
                    TaskFlowError::GitSyncFailed(format!("create empty repo dir: {e}"))
                })?;
                self.run_git(data_dir, &[], &["init"]).await?;
                self.ensure_git_origin(data_dir, &cfg.git_repo_url).await?;
                self.run_git(
                    data_dir,
                    &[],
                    &["symbolic-ref", "HEAD", &format!("refs/heads/{branch}")],
                )
                .await?;
            } else {
                let mut clone_args = vec!["clone", "-c", "core.autocrlf=false"];
                let depth_str;
                if target_sha.is_none()
                    && let Some(d) = cfg.clone_depth.filter(|&v| v > 0)
                {
                    depth_str = d.to_string();
                    clone_args.push("--depth");
                    clone_args.push(&depth_str);
                    clone_args.push("--no-single-branch");
                }
                self.clone_into_staging_and_promote(
                    data_dir,
                    &auth,
                    &clone_args,
                    &cfg.git_repo_url,
                )
                .await?;
            }
        }
        if data_dir.join(".git").exists() {
            self.configure_git_repo_identity(data_dir).await?;
            self.ensure_git_origin(data_dir, &cfg.git_repo_url).await?;
            let is_empty_remote = self
                .is_remote_repo_empty(data_dir, &auth, &cfg.git_repo_url)
                .await?;
            if !is_empty_remote {
                let target_refspec = format!("+refs/heads/{branch}:refs/remotes/origin/{branch}");
                let base_clean = cfg.base_ref.trim();
                let base_refspec =
                    format!("+refs/heads/{base_clean}:refs/remotes/origin/{base_clean}");
                let mut fetch_args = vec!["fetch", "origin"];
                let depth_str;
                if target_sha.is_none()
                    && let Some(d) = cfg.clone_depth.filter(|&v| v > 0)
                {
                    depth_str = d.to_string();
                    fetch_args.push("--depth");
                    fetch_args.push(&depth_str);
                }
                let (clone_timeout, stall_timeout) = effective_git_clone_timeouts();
                if target_sha.is_some() {
                    fetch_args.push("+refs/heads/*:refs/remotes/origin/*");
                } else {
                    let _ = self
                        .run_git_clone_with_stall_timeout(
                            data_dir,
                            &auth,
                            &["fetch", "origin", &target_refspec],
                            clone_timeout,
                            stall_timeout,
                        )
                        .await;
                    if !base_clean.is_empty() && base_clean != branch {
                        fetch_args.push(&base_refspec);
                    } else {
                        fetch_args.push("+refs/heads/*:refs/remotes/origin/*");
                    }
                }
                let _ = self
                    .run_git_clone_with_stall_timeout(
                        data_dir,
                        &auth,
                        &fetch_args,
                        clone_timeout,
                        stall_timeout,
                    )
                    .await;
            }
            let sha = if let Some(s) = target_sha.filter(|s| !s.is_empty()) {
                self.run_git(data_dir, &[], &["rev-parse", s]).await.ok()
            } else {
                self.run_git(
                    data_dir,
                    &[],
                    &["rev-parse", &format!("refs/remotes/origin/{branch}")],
                )
                .await
                .ok()
            };
            let sha = match sha {
                Some(s) => Some(s),
                None => self.read_head_sha(data_dir).await,
            };
            return Ok(sha);
        }
        Ok(None)
    }

    async fn prefetch_data_repo_inner(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        cfg: &ProcessDataStoreConfig,
        target_branch: Option<&str>,
        target_sha: Option<&str>,
        target_data_repos: &BTreeMap<String, (String, Option<String>)>,
    ) -> TaskFlowResult<(
        Option<String>,
        Option<String>,
        BTreeMap<String, Option<String>>,
    )> {
        validate_process_data_store_config(cfg)?;
        let (data_dir, root_path) = self
            .resolve_or_select_data_dir(workspace_id, work_dir, cfg, &[])
            .await?;
        if !cfg.is_multi_repo() {
            let sha = self
                .prefetch_single_data_dir(&data_dir, cfg, target_branch, target_sha)
                .await?;
            return Ok((Some(root_path), sha, BTreeMap::new()));
        }

        let repos = cfg.effective_repos();
        let targets = self.prepare_multi_repo_targets(&data_dir, &repos).await?;
        let sem = Semaphore::new(MULTI_REPO_CHECKOUT_CONCURRENCY);
        let aborted = AtomicBool::new(false);
        let aborted_ref = &aborted;
        let futs = repos
            .iter()
            .zip(targets)
            .map(|(repo, (_clean_mount, sub_dir))| {
                let sem = &sem;
                async move {
                    if aborted_ref.load(Ordering::Acquire) {
                        return Err(None);
                    }
                    let _permit = sem.acquire().await.map_err(|_| {
                        Some(TaskFlowError::Internal("prefetch semaphore closed".into()))
                    })?;
                    if aborted_ref.load(Ordering::Acquire) {
                        return Err(None);
                    }
                    let (br_override, sha_override) = target_data_repos
                        .get(&repo.repo_id)
                        .map(|(b, s)| (Some(b.as_str()), s.as_deref()))
                        .unwrap_or((None, None));
                    let single_cfg = repo.to_single_root_view_with_defaults(
                        cfg.required_disk_mb,
                        &cfg.storage_tags,
                        cfg.clone_depth,
                    );
                    match self
                        .prefetch_single_data_dir(&sub_dir, &single_cfg, br_override, sha_override)
                        .await
                    {
                        Ok(sha) => Ok((repo.role, repo.repo_id.clone(), sha)),
                        Err(err) => {
                            aborted_ref.store(true, Ordering::Release);
                            Err(Some(err))
                        }
                    }
                }
            });
        let raw_results = join_all(futs).await;
        let mut results = Vec::with_capacity(raw_results.len());
        let mut first_err = None;
        let mut had_abort = false;
        for item in raw_results {
            match item {
                Ok(val) => results.push(val),
                Err(Some(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
                Err(None) => had_abort = true,
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        if had_abort {
            return Err(TaskFlowError::GitSyncFailed(
                "multi-repo prefetch aborted".into(),
            ));
        }

        let mut fetched_shas = BTreeMap::new();
        let mut primary_sha = None;
        for (role, repo_id, sha) in results {
            if role == DataRepoRole::Primary || primary_sha.is_none() {
                primary_sha = sha.clone();
            }
            fetched_shas.insert(repo_id, sha);
        }
        Ok((Some(root_path), primary_sha, fetched_shas))
    }

    pub async fn checkout_data_repo(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        cfg: &ProcessDataStoreConfig,
        expected_branch: Option<&str>,
        expected_sha: Option<&str>,
        active_data_dirs: &[String],
    ) -> TaskFlowResult<DataRepoCheckoutOutput> {
        self.checkout_data_repo_with_sealed(
            workspace_id,
            work_dir,
            cfg,
            expected_branch,
            expected_sha,
            &[],
            active_data_dirs,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn checkout_single_with_ro_fallback(
        &self,
        workspace_id: &str,
        target_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        expected_branch: Option<&str>,
        expected_sha: Option<&str>,
        repo_label: &str,
    ) -> TaskFlowResult<(String, Option<String>, u32, u64)> {
        if cfg.sync_policy == DataRepoSyncPolicy::ReadOnlyPull
            && let Some(sha) = expected_sha.filter(|s| !s.trim().is_empty())
        {
            match self
                .checkout_single_data_dir(
                    workspace_id,
                    target_dir,
                    cfg,
                    expected_branch,
                    Some(sha),
                    true,
                )
                .await
            {
                Ok(res) => return Ok(res),
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %workspace_id,
                        repo = %repo_label,
                        sealed_sha = %sha,
                        error = %err,
                        "READ_ONLY_PULL best-effort sealed SHA checkout fell back to configured branch"
                    );
                    return self
                        .checkout_single_data_dir(
                            workspace_id,
                            target_dir,
                            cfg,
                            expected_branch,
                            None,
                            true,
                        )
                        .await;
                }
            }
        }
        self.checkout_single_data_dir(
            workspace_id,
            target_dir,
            cfg,
            expected_branch,
            expected_sha,
            true,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn checkout_data_repo_with_sealed(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        cfg: &ProcessDataStoreConfig,
        expected_branch: Option<&str>,
        expected_sha: Option<&str>,
        expected_repos: &[SealedDataRepoRef],
        active_data_dirs: &[String],
    ) -> TaskFlowResult<DataRepoCheckoutOutput> {
        validate_process_data_store_config(cfg)?;
        let lock = self.lock_for_workspace(workspace_id).await;
        let _guard = lock.lock().await;

        let (data_dir, _) = self
            .resolve_or_select_data_dir(workspace_id, work_dir, cfg, active_data_dirs)
            .await?;

        if !cfg.is_multi_repo() {
            let (resolved_branch, head_sha, dirty_count, disk_used_mb) = self
                .checkout_single_with_ro_fallback(
                    workspace_id,
                    &data_dir,
                    cfg,
                    expected_branch,
                    expected_sha,
                    "default",
                )
                .await?;
            return Ok(DataRepoCheckoutOutput {
                active_data_dir: normalize_workspace_path(data_dir),
                data_repo_branch: resolved_branch,
                head_sha,
                dirty_count,
                disk_used_mb,
                data_repos_state: Vec::new(),
            });
        }

        let repos = cfg.effective_repos();
        let targets = self.prepare_multi_repo_targets(&data_dir, &repos).await?;
        let existing_states = self
            .read_existing_manifest_states(workspace_id, work_dir)
            .await;
        let initial_slots: Vec<Option<DataRepoRuntimeState>> = repos
            .iter()
            .map(|repo| {
                existing_states
                    .iter()
                    .find(|s| s.repo_id.eq_ignore_ascii_case(&repo.repo_id))
                    .cloned()
            })
            .collect();
        let initial_manifest_states: Vec<DataRepoRuntimeState> =
            initial_slots.iter().flatten().cloned().collect();
        // Write initial manifest BEFORE cloning starts so /files/* can map repo_id immediately,
        // while preserving any prior checked-out repo metadata.
        self.write_data_repos_manifest(
            workspace_id,
            work_dir,
            &data_dir,
            cfg,
            &initial_manifest_states,
        )
        .await?;

        let sem = Semaphore::new(MULTI_REPO_CHECKOUT_CONCURRENCY);
        let aborted = AtomicBool::new(false);
        let aborted_ref = &aborted;
        let progress_states: Mutex<Vec<Option<DataRepoRuntimeState>>> = Mutex::new(initial_slots);
        let data_dir_ref = &data_dir;
        let progress_ref = &progress_states;

        let futs =
            repos
                .iter()
                .zip(targets)
                .enumerate()
                .map(|(idx, (repo, (clean_mount, sub_dir)))| {
                    let sem = &sem;
                    async move {
                        if aborted_ref.load(Ordering::Acquire) {
                            return Err(None);
                        }
                        let _permit = sem.acquire().await.map_err(|_| {
                            Some(TaskFlowError::Internal("checkout semaphore closed".into()))
                        })?;
                        if aborted_ref.load(Ordering::Acquire) {
                            return Err(None);
                        }
                        let sealed = expected_repos
                            .iter()
                            .find(|s| s.repo_id.eq_ignore_ascii_case(&repo.repo_id));
                        let repo_expected_branch = sealed.and_then(|s| s.branch.as_deref());
                        let repo_expected_sha = sealed.and_then(|s| s.commit_sha.as_deref());
                        let single_cfg = repo.to_single_root_view_with_defaults(
                            cfg.required_disk_mb,
                            &cfg.storage_tags,
                            cfg.clone_depth,
                        );
                        let res = self
                            .checkout_single_with_ro_fallback(
                                workspace_id,
                                &sub_dir,
                                &single_cfg,
                                repo_expected_branch,
                                repo_expected_sha,
                                &repo.repo_id,
                            )
                            .await;
                        match res {
                            Ok((resolved_branch, head_sha, dirty_count, disk_used_mb)) => {
                                let state = DataRepoRuntimeState {
                                    repo_id: repo.repo_id.clone(),
                                    mount_path: clean_mount,
                                    branch: Some(resolved_branch),
                                    head_sha,
                                    dirty_count,
                                    disk_used_mb,
                                    archive_warning: None,
                                };
                                self.record_multi_repo_progress(
                                    workspace_id,
                                    work_dir,
                                    data_dir_ref,
                                    cfg,
                                    progress_ref,
                                    idx,
                                    state.clone(),
                                )
                                .await;
                                Ok(state)
                            }
                            Err(err) => {
                                aborted_ref.store(true, Ordering::Release);
                                Err(Some(err))
                            }
                        }
                    }
                });

        let raw_results = join_all(futs).await;
        let mut states = Vec::with_capacity(raw_results.len());
        let mut first_err = None;
        let mut had_abort = false;
        for item in raw_results {
            match item {
                Ok(state) => states.push(state),
                Err(Some(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
                Err(None) => had_abort = true,
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        if had_abort {
            return Err(TaskFlowError::GitSyncFailed(
                "multi-repo checkout aborted".into(),
            ));
        }
        self.finalize_multi_repo_checkout_output(
            workspace_id,
            work_dir,
            data_dir,
            cfg,
            &repos,
            states,
        )
        .await
    }

    async fn checkout_single_data_dir(
        &self,
        workspace_id: &str,
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        expected_branch: Option<&str>,
        expected_sha: Option<&str>,
        include_disk_size: bool,
    ) -> TaskFlowResult<(String, Option<String>, u32, u64)> {
        let auth = Self::resolve_git_auth_env(&cfg.git_repo_url, resolved_pds_git_token(cfg)).await;
        let branch = Self::effective_data_branch(cfg, expected_branch);

        let parent = data_dir.parent().unwrap_or(data_dir);
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("create data parent dir: {e}")))?;
        let is_empty_remote = self
            .is_remote_repo_empty(parent, &auth, &cfg.git_repo_url)
            .await?;

        let mut freshly_cloned_full = false;
        if !self.is_healthy_git_repo(data_dir).await {
            if data_dir.join(".git").exists() {
                let _ = tokio::fs::remove_dir_all(data_dir).await;
            }
            let dir_non_empty = data_dir.exists()
                && fs::read_dir(data_dir)
                    .map(|mut r| r.next().is_some())
                    .unwrap_or(false);
            if !dir_non_empty && !is_empty_remote {
                let mut clone_args = vec!["clone", "-c", "core.autocrlf=false"];
                let depth_str;
                let has_depth =
                    expected_sha.is_none() && cfg.clone_depth.filter(|&v| v > 0).is_some();
                if expected_sha.is_none()
                    && let Some(d) = cfg.clone_depth.filter(|&v| v > 0)
                {
                    depth_str = d.to_string();
                    clone_args.push("--depth");
                    clone_args.push(&depth_str);
                }
                self.clone_into_staging_and_promote(
                    data_dir,
                    &auth,
                    &clone_args,
                    &cfg.git_repo_url,
                )
                .await?;
                freshly_cloned_full = !has_depth;
            } else {
                tokio::fs::create_dir_all(data_dir).await.map_err(|e| {
                    TaskFlowError::GitSyncFailed(format!("create data repo dir: {e}"))
                })?;
                self.run_git(data_dir, &[], &["init"]).await?;
            }
        }

        self.configure_git_repo_identity(data_dir).await?;
        self.ensure_git_origin(data_dir, &cfg.git_repo_url).await?;

        if !is_empty_remote && !freshly_cloned_full {
            let (clone_timeout, stall_timeout) = effective_git_clone_timeouts();
            let mut fetch_done = false;
            if expected_sha.is_none()
                && let Some(d) = cfg.clone_depth.filter(|&v| v > 0)
            {
                let depth_str = d.to_string();
                let target_refspec = format!("+refs/heads/{branch}:refs/remotes/origin/{branch}");
                if self
                    .run_git_clone_with_stall_timeout(
                        data_dir,
                        &auth,
                        &["fetch", "--depth", &depth_str, "origin", &target_refspec],
                        clone_timeout,
                        stall_timeout,
                    )
                    .await
                    .is_ok()
                {
                    fetch_done = true;
                }
                let base_clean = cfg.base_ref.trim();
                if !base_clean.is_empty() && base_clean != branch {
                    let base_refspec =
                        format!("+refs/heads/{base_clean}:refs/remotes/origin/{base_clean}");
                    let _ = self
                        .run_git_clone_with_stall_timeout(
                            data_dir,
                            &auth,
                            &["fetch", "--depth", &depth_str, "origin", &base_refspec],
                            clone_timeout,
                            stall_timeout,
                        )
                        .await;
                }
            }
            if !fetch_done {
                self.run_git_clone_with_stall_timeout(
                    data_dir,
                    &auth,
                    &["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"],
                    clone_timeout,
                    stall_timeout,
                )
                .await
                .map_err(|err| {
                    TaskFlowError::GitSyncFailed(format_clone_failure_hint(
                        &cfg.git_repo_url,
                        &err.to_string(),
                    ))
                })?;
            }
        }

        let local_branch = self
            .run_git(
                data_dir,
                &[],
                &["symbolic-ref", "--quiet", "--short", "HEAD"],
            )
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let local_head = self.read_head_sha(data_dir).await;
        let local_dirty = self
            .run_git(
                data_dir,
                &[],
                &["--no-optional-locks", "status", "--porcelain"],
            )
            .await
            .map(|out| out.lines().filter(|l| !l.trim().is_empty()).count() as u32)
            .unwrap_or(0);
        let origin_branch_ref = format!("refs/remotes/origin/{branch}");
        let origin_branch_sha = self
            .run_git(
                data_dir,
                &[],
                &["rev-parse", "--verify", &origin_branch_ref],
            )
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let local_branch_ref = format!("refs/heads/{branch}");
        let local_branch_ref_sha = self
            .run_git(data_dir, &[], &["rev-parse", "--verify", &local_branch_ref])
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let origin_base = format!("origin/{}", cfg.base_ref.trim());

        if let Some(sha) = expected_sha.filter(|s| !s.is_empty()) {
            if self
                .run_git(data_dir, &[], &["cat-file", "-e", sha])
                .await
                .is_err()
            {
                let (clone_timeout, stall_timeout) = effective_git_clone_timeouts();
                if let Err(unshallow_err) = self
                    .run_git_clone_with_stall_timeout(
                        data_dir,
                        &auth,
                        &["fetch", "--unshallow", "origin"],
                        clone_timeout,
                        stall_timeout,
                    )
                    .await
                {
                    let hinted = TaskFlowError::GitSyncFailed(format_clone_failure_hint(
                        &cfg.git_repo_url,
                        &unshallow_err.to_string(),
                    ));
                    if Self::is_transient_git_remote_error(&hinted) {
                        return Err(hinted);
                    }
                }
                if self
                    .run_git(data_dir, &[], &["cat-file", "-e", sha])
                    .await
                    .is_err()
                {
                    self.run_git_clone_with_stall_timeout(
                        data_dir,
                        &auth,
                        &["fetch", "origin", sha],
                        clone_timeout,
                        stall_timeout,
                    )
                    .await
                    .map_err(|err| {
                        TaskFlowError::GitSyncFailed(format_clone_failure_hint(
                            &cfg.git_repo_url,
                            &err.to_string(),
                        ))
                    })?;
                }
            }
            let already_on_branch_and_ahead = local_branch.as_deref() == Some(branch.as_str())
                && match local_head.as_deref() {
                    Some(head) if !head.is_empty() => {
                        if cfg.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                            head == sha
                        } else {
                            self.is_git_ancestor(data_dir, sha, head).await
                        }
                    }
                    _ => false,
                };
            if !already_on_branch_and_ahead {
                if local_head.is_some() {
                    let _ = self
                        .run_git(data_dir, &[], &["reset", "--hard", "HEAD"])
                        .await;
                    let _ = self.run_git(data_dir, &[], &["clean", "-fd"]).await;
                }
                self.run_git(data_dir, &[], &["checkout", "-B", &branch, sha])
                    .await?;
            }
        } else if local_branch.as_deref() == Some(branch.as_str())
            && let Some(ref head) = local_head
        {
            if let Some(ref remote_sha) = origin_branch_sha
                && head != remote_sha
                && local_dirty == 0
                && self.is_git_ancestor(data_dir, head, remote_sha).await
            {
                self.run_git(data_dir, &[], &["merge", "--ff-only", &origin_branch_ref])
                    .await?;
            }
        } else if local_head.is_some() {
            if local_dirty == 0 {
                let local_strictly_behind_remote = match (
                    local_branch_ref_sha.as_deref(),
                    origin_branch_sha.as_deref(),
                ) {
                    (Some(lb), Some(r)) => lb != r && self.is_git_ancestor(data_dir, lb, r).await,
                    _ => false,
                };
                if local_branch_ref_sha.is_some() && !local_strictly_behind_remote {
                    self.run_git(data_dir, &[], &["checkout", &branch]).await?;
                } else if origin_branch_sha.is_some() {
                    self.run_git(
                        data_dir,
                        &[],
                        &["checkout", "-B", &branch, &origin_branch_ref],
                    )
                    .await?;
                } else if !cfg.base_ref.trim().is_empty()
                    && self
                        .run_git(data_dir, &[], &["rev-parse", "--verify", &origin_base])
                        .await
                        .is_ok()
                {
                    self.run_git(data_dir, &[], &["checkout", "-B", &branch, &origin_base])
                        .await?;
                }
            }
        } else if origin_branch_sha.is_some() {
            self.run_git(
                data_dir,
                &[],
                &["checkout", "-B", &branch, &origin_branch_ref],
            )
            .await?;
        } else if !cfg.base_ref.trim().is_empty()
            && self
                .run_git(data_dir, &[], &["rev-parse", "--verify", &origin_base])
                .await
                .is_ok()
        {
            self.run_git(data_dir, &[], &["checkout", "-B", &branch, &origin_base])
                .await?;
        } else {
            self.run_git(
                data_dir,
                &[],
                &["symbolic-ref", "HEAD", &format!("refs/heads/{branch}")],
            )
            .await?;
        }

        self.cleanup_merged_legacy_taskflow_branch(data_dir, workspace_id, &branch)
            .await;

        Ok(self
            .inspect_data_repo_status_opts(data_dir, Some(&branch), include_disk_size)
            .await)
    }

    async fn cleanup_merged_legacy_taskflow_branch(
        &self,
        data_dir: &Path,
        workspace_id: &str,
        target_branch: &str,
    ) {
        let legacy_branch = format!("taskflow/{workspace_id}");
        if target_branch.trim() == legacy_branch {
            return;
        }
        let legacy_ref = format!("refs/heads/{legacy_branch}");
        if self
            .run_git(data_dir, &[], &["rev-parse", "--verify", &legacy_ref])
            .await
            .is_err()
        {
            return;
        }
        let checked_out = self
            .run_git(
                data_dir,
                &[],
                &["symbolic-ref", "--quiet", "--short", "HEAD"],
            )
            .await
            .ok()
            .map(|s| s.trim().to_string());
        if checked_out.as_deref() == Some(legacy_branch.as_str()) {
            return;
        }
        match self
            .run_git(data_dir, &[], &["branch", "-d", &legacy_branch])
            .await
        {
            Ok(_) => {
                tracing::info!(
                    workspace_id = %workspace_id,
                    legacy_branch = %legacy_branch,
                    target_branch = %target_branch,
                    "deleted merged legacy per-workspace data branch"
                );
            }
            Err(err) => {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    legacy_branch = %legacy_branch,
                    target_branch = %target_branch,
                    error = %err,
                    "preserving legacy data branch with unmerged commits; merge manually before deleting"
                );
            }
        }
    }

    async fn sync_single_repo_branch_and_cleanup(
        &self,
        workspace_id: &str,
        repo_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        include_disk_size: bool,
    ) -> (String, Option<String>, u32, u64) {
        let target_branch = Self::effective_data_branch(cfg, None);
        let dirty_count = self
            .run_git(
                repo_dir,
                &[],
                &["--no-optional-locks", "status", "--porcelain"],
            )
            .await
            .map(|out| out.lines().filter(|l| !l.trim().is_empty()).count() as u32)
            .unwrap_or(0);
        let live_branch = self
            .run_git(
                repo_dir,
                &[],
                &["symbolic-ref", "--quiet", "--short", "HEAD"],
            )
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if dirty_count == 0 && live_branch.as_deref() != Some(target_branch.as_str()) {
            let target_ref = format!("refs/heads/{target_branch}");
            let origin_ref = format!("refs/remotes/origin/{target_branch}");
            if self
                .run_git(repo_dir, &[], &["rev-parse", "--verify", &target_ref])
                .await
                .is_ok()
            {
                let _ = self
                    .run_git(repo_dir, &[], &["checkout", &target_branch])
                    .await;
            } else if self
                .run_git(repo_dir, &[], &["rev-parse", "--verify", &origin_ref])
                .await
                .is_ok()
            {
                let _ = self
                    .run_git(
                        repo_dir,
                        &[],
                        &["checkout", "-B", &target_branch, &origin_ref],
                    )
                    .await;
            } else if !cfg.git_repo_url.trim().is_empty() {
                let auth =
                    Self::resolve_git_auth_env(&cfg.git_repo_url, resolved_pds_git_token(cfg))
                        .await;
                let refspec =
                    format!("+refs/heads/{target_branch}:refs/remotes/origin/{target_branch}");
                if self
                    .run_git(repo_dir, &auth, &["fetch", "origin", &refspec])
                    .await
                    .is_ok()
                {
                    let _ = self
                        .run_git(
                            repo_dir,
                            &[],
                            &["checkout", "-B", &target_branch, &origin_ref],
                        )
                        .await;
                }
            }
        }
        self.cleanup_merged_legacy_taskflow_branch(repo_dir, workspace_id, &target_branch)
            .await;
        self.inspect_data_repo_status_opts(repo_dir, Some(&target_branch), include_disk_size)
            .await
    }

    pub async fn sync_data_repo_branch_and_cleanup(
        &self,
        workspace_id: &str,
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
    ) -> (String, Option<String>, u32, u64) {
        let lock = self.lock_for_workspace(workspace_id).await;
        let _guard = lock.lock().await;
        if !cfg.is_multi_repo() {
            return self
                .sync_single_repo_branch_and_cleanup(workspace_id, data_dir, cfg, true)
                .await;
        }
        let mut primary_branch = None;
        let mut primary_head = None;
        let mut total_dirty = 0u32;
        for (idx, repo) in cfg.effective_repos().iter().enumerate() {
            let Ok((_, sub_dir)) = Self::resolve_safe_subrepo_dir(
                data_dir,
                &repo.effective_mount_path(),
                &format!("process_data_store.repos[{idx}]"),
            ) else {
                continue;
            };
            if !sub_dir.is_dir() {
                continue;
            }
            let single_cfg = repo.to_single_root_view_with_defaults(
                cfg.required_disk_mb,
                &cfg.storage_tags,
                cfg.clone_depth,
            );
            let (br, sha, dirty, _) = self
                .sync_single_repo_branch_and_cleanup(workspace_id, &sub_dir, &single_cfg, false)
                .await;
            total_dirty = total_dirty.saturating_add(dirty);
            if repo.role == DataRepoRole::Primary || primary_branch.is_none() {
                primary_branch = Some(br);
                primary_head = sha;
            }
        }
        let disk_mb = self
            .compute_dir_size_mb_bounded(data_dir, Duration::from_secs(60), Duration::from_secs(2))
            .await;
        (
            primary_branch.unwrap_or_else(|| "main".to_string()),
            primary_head,
            total_dirty,
            disk_mb,
        )
    }

    /// Synchronizes a workspace's `MULTI_SUBDIR` topology (or `SingleRoot` branch) on config patch.
    pub async fn sync_data_repos_config(
        &self,
        req: &SyncDataRepoConfigRequest,
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
    ) -> TaskFlowResult<DataRepoCheckoutOutput> {
        validate_process_data_store_config(cfg)?;
        let lock = self.lock_for_workspace(&req.workspace_id).await;
        let _guard = lock.lock().await;
        self.guard_data_repo_op_under_lock(&req.workspace_id, req.work_dir.as_deref(), req.epoch)
            .await?;

        if !cfg.is_multi_repo() {
            let (branch, head_sha, dirty_count, disk_used_mb) = self
                .sync_single_repo_branch_and_cleanup(&req.workspace_id, data_dir, cfg, true)
                .await;
            self.invalidate_remote_probe_cache(&req.workspace_id, Some(GitRepoScope::Data))
                .await;
            return Ok(DataRepoCheckoutOutput {
                active_data_dir: normalize_workspace_path(data_dir.to_path_buf()),
                data_repo_branch: branch,
                head_sha,
                dirty_count,
                disk_used_mb,
                data_repos_state: Vec::new(),
            });
        }

        let active_mounts: HashSet<String> = cfg
            .effective_repos()
            .into_iter()
            .map(|r| r.effective_mount_path().to_ascii_lowercase())
            .collect();
        let mut dirs_to_remove: Vec<(String, PathBuf)> = Vec::new();
        for (idx, (rm_id, rm_mount)) in req.removed_repo_mounts.iter().enumerate() {
            let (clean_mount, sub_dir) = Self::resolve_safe_subrepo_dir(
                data_dir,
                rm_mount,
                &format!("removed_repo_mounts[{idx}]"),
            )?;
            if active_mounts.contains(&clean_mount.to_ascii_lowercase()) || !sub_dir.exists() {
                continue;
            }
            if !req.force_remove_dirty && sub_dir.join(".git").exists() {
                let (cur_br, head_sha, dirty, _) = self
                    .inspect_data_repo_status_opts(&sub_dir, None, false)
                    .await;
                let mut unpushed = self
                    .run_git_with_timeout(
                        &sub_dir,
                        &[],
                        &["rev-list", "--count", "@{u}..HEAD"],
                        Duration::from_secs(5),
                    )
                    .await
                    .ok()
                    .and_then(|s| s.trim().parse::<u32>().ok());
                if unpushed.is_none() && head_sha.is_some() {
                    let origin_ref = format!("refs/remotes/origin/{cur_br}");
                    unpushed = if self
                        .run_git_with_timeout(
                            &sub_dir,
                            &[],
                            &["rev-parse", "--verify", &origin_ref],
                            Duration::from_secs(3),
                        )
                        .await
                        .is_ok()
                    {
                        self.run_git_with_timeout(
                            &sub_dir,
                            &[],
                            &["rev-list", "--count", &format!("{origin_ref}..HEAD")],
                            Duration::from_secs(5),
                        )
                        .await
                        .ok()
                        .and_then(|s| s.trim().parse::<u32>().ok())
                    } else {
                        self.run_git_with_timeout(
                            &sub_dir,
                            &[],
                            &["rev-list", "--count", "HEAD"],
                            Duration::from_secs(5),
                        )
                        .await
                        .ok()
                        .and_then(|s| s.trim().parse::<u32>().ok())
                    };
                }
                let unpushed = unpushed.unwrap_or(0);
                if dirty > 0 || unpushed > 0 {
                    return Err(TaskFlowError::Conflict(format!(
                        "DIRTY_REPO_REMOVAL_GUARD: sub-repo '{rm_id}' at '{clean_mount}' has dirty={dirty}, ahead={unpushed}; pass force_remove_dirty=true to confirm"
                    )));
                }
            }
            dirs_to_remove.push((clean_mount, sub_dir));
        }

        let canon_data_dir = fs::canonicalize(data_dir).ok();
        for (clean_mount, sub_dir) in dirs_to_remove {
            if sub_dir.is_dir() {
                tokio::fs::remove_dir_all(&sub_dir).await.map_err(|e| {
                    TaskFlowError::GitSyncFailed(format!(
                        "remove sub-repo directory '{clean_mount}': {e}"
                    ))
                })?;
            }
            if let Some(ref c_root) = canon_data_dir {
                let mut cur_parent = sub_dir.parent().map(Path::to_path_buf);
                while let Some(parent_dir) = cur_parent {
                    let Ok(c_parent) = fs::canonicalize(&parent_dir) else {
                        break;
                    };
                    if c_parent == *c_root || !c_parent.starts_with(c_root) {
                        break;
                    }
                    let is_empty = fs::read_dir(&c_parent)
                        .map(|mut it| it.next().is_none())
                        .unwrap_or(false);
                    if !is_empty {
                        break;
                    }
                    if fs::remove_dir(&c_parent).is_err() {
                        break;
                    }
                    cur_parent = parent_dir.parent().map(Path::to_path_buf);
                }
            }
        }

        let repos = cfg.effective_repos();
        let targets = self.prepare_multi_repo_targets(data_dir, &repos).await?;
        let sem = Semaphore::new(MULTI_REPO_CHECKOUT_CONCURRENCY);
        let aborted = AtomicBool::new(false);
        let aborted_ref = &aborted;

        let futs = repos
            .iter()
            .zip(targets)
            .map(|(repo, (clean_mount, sub_dir))| {
                let sem = &sem;
                async move {
                    if aborted_ref.load(Ordering::Acquire) {
                        return Err(None);
                    }
                    let _permit = sem.acquire().await.map_err(|_| {
                        Some(TaskFlowError::Internal(
                            "sync config semaphore closed".into(),
                        ))
                    })?;
                    if aborted_ref.load(Ordering::Acquire) {
                        return Err(None);
                    }
                    let single_cfg = repo.to_single_root_view_with_defaults(
                        cfg.required_disk_mb,
                        &cfg.storage_tags,
                        cfg.clone_depth,
                    );
                    let res = if !self.is_healthy_git_repo(&sub_dir).await {
                        self.checkout_single_data_dir(
                            &req.workspace_id,
                            &sub_dir,
                            &single_cfg,
                            None,
                            None,
                            true,
                        )
                        .await
                    } else {
                        Ok(self
                            .sync_single_repo_branch_and_cleanup(
                                &req.workspace_id,
                                &sub_dir,
                                &single_cfg,
                                true,
                            )
                            .await)
                    };
                    match res {
                        Ok((br, sha, dirty, disk)) => Ok(DataRepoRuntimeState {
                            repo_id: repo.repo_id.clone(),
                            mount_path: clean_mount,
                            branch: Some(br),
                            head_sha: sha,
                            dirty_count: dirty,
                            disk_used_mb: disk,
                            archive_warning: None,
                        }),
                        Err(err) => {
                            aborted_ref.store(true, Ordering::Release);
                            Err(Some(err))
                        }
                    }
                }
            });

        let raw_results = join_all(futs).await;
        let mut states = Vec::with_capacity(raw_results.len());
        let mut first_err = None;
        let mut had_abort = false;
        for item in raw_results {
            match item {
                Ok(state) => states.push(state),
                Err(Some(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
                Err(None) => had_abort = true,
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        if had_abort {
            return Err(TaskFlowError::GitSyncFailed(
                "multi-repo config sync aborted".into(),
            ));
        }
        let out = self
            .finalize_multi_repo_checkout_output(
                &req.workspace_id,
                req.work_dir.as_deref(),
                data_dir.to_path_buf(),
                cfg,
                &repos,
                states,
            )
            .await?;
        self.invalidate_remote_probe_cache(&req.workspace_id, Some(GitRepoScope::Data))
            .await;

        Ok(out)
    }

    pub async fn inspect_data_repo_status(
        &self,
        dir: &Path,
        fallback_branch: Option<&str>,
    ) -> (String, Option<String>, u32, u64) {
        self.inspect_data_repo_status_opts(dir, fallback_branch, false)
            .await
    }

    async fn inspect_data_repo_status_opts(
        &self,
        dir: &Path,
        fallback_branch: Option<&str>,
        include_disk_size: bool,
    ) -> (String, Option<String>, u32, u64) {
        let branch = self
            .run_git(dir, &[], &["symbolic-ref", "--short", "HEAD"])
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| fallback_branch.unwrap_or("main").to_string());
        let head_sha = self.read_head_sha(dir).await;
        let dirty_count = self
            .run_git(dir, &[], &["--no-optional-locks", "status", "--porcelain"])
            .await
            .map(|out| out.lines().filter(|l| !l.trim().is_empty()).count() as u32)
            .unwrap_or(0);
        let disk_used_mb = if include_disk_size {
            self.compute_dir_size_mb_bounded(dir, Duration::from_secs(60), Duration::from_secs(2))
                .await
        } else {
            0
        };
        (branch, head_sha, dirty_count, disk_used_mb)
    }

    async fn commit_and_push_data_dir(
        &self,
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        commit_msg: &str,
        is_quiesce: bool,
    ) -> TaskFlowResult<(DataRepoPushOutput, bool)> {
        validate_process_data_store_config(cfg)?;
        self.configure_git_repo_identity(data_dir).await?;
        self.ensure_git_origin(data_dir, &cfg.git_repo_url).await?;
        let target_branch = Self::effective_data_branch(cfg, None);
        let (_, initial_head, dirty_count, _) = self
            .inspect_data_repo_status_opts(data_dir, Some(&target_branch), false)
            .await;

        if !(is_quiesce
            && matches!(
                cfg.sync_policy,
                DataRepoSyncPolicy::ManualPushOnly | DataRepoSyncPolicy::ReadOnlyPull
            ))
        {
            let live_symbolic_branch = self
                .run_git(
                    data_dir,
                    &[],
                    &["symbolic-ref", "--quiet", "--short", "HEAD"],
                )
                .await
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            match live_symbolic_branch.as_deref() {
                None if initial_head.is_some() => {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "process data repo is in detached HEAD state; switch back to configured branch '{target_branch}' before pushing"
                    )));
                }
                Some(b) if b != target_branch => {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "checked-out branch '{b}' differs from configured branch '{target_branch}'; switch back to '{target_branch}' and clean up temporary branches before pushing"
                    )));
                }
                _ => {}
            }
        }

        let auth = Self::resolve_git_auth_env(&cfg.git_repo_url, resolved_pds_git_token(cfg)).await;
        match cfg.sync_policy {
            DataRepoSyncPolicy::AutoCommitPush => {
                let mut auto_committed = false;
                if dirty_count > 0 {
                    self.run_git(data_dir, &[], &["add", "-A"]).await?;
                    let has_staged = build_tokio_git_command(data_dir)
                        .await
                        .args(["diff", "--cached", "--quiet"])
                        .stdin(std::process::Stdio::null())
                        .status()
                        .await
                        .is_ok_and(|st| st.code() == Some(1));
                    if has_staged {
                        self.run_git(data_dir, &[], &["commit", "-m", commit_msg])
                            .await?;
                        auto_committed = true;
                    }
                }
                let head_sha = self.read_head_sha(data_dir).await;
                let mut pushed = false;
                if head_sha.is_some() {
                    let refspec = format!("HEAD:refs/heads/{target_branch}");
                    self.run_git(data_dir, &auth, &["push", "origin", &refspec])
                        .await?;
                    pushed = true;
                }
                let (_, final_sha, final_dirty, _) = self
                    .inspect_data_repo_status_opts(data_dir, Some(&target_branch), false)
                    .await;
                Ok((
                    DataRepoPushOutput {
                        data_repo_branch: target_branch,
                        head_commit_sha: final_sha,
                        auto_committed,
                        dirty_count: final_dirty,
                        sealed_data_repos: Vec::new(),
                    },
                    pushed,
                ))
            }
            DataRepoSyncPolicy::RequireCleanAndPush => {
                if dirty_count > 0 {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "process data repo has {dirty_count} uncommitted changes (policy=REQUIRE_CLEAN_AND_PUSH)"
                    )));
                }
                let mut pushed = false;
                if initial_head.is_some() {
                    let refspec = format!("HEAD:refs/heads/{target_branch}");
                    self.run_git(data_dir, &auth, &["push", "origin", &refspec])
                        .await?;
                    pushed = true;
                }
                Ok((
                    DataRepoPushOutput {
                        data_repo_branch: target_branch,
                        head_commit_sha: initial_head,
                        auto_committed: false,
                        dirty_count: 0,
                        sealed_data_repos: Vec::new(),
                    },
                    pushed,
                ))
            }
            DataRepoSyncPolicy::ManualPushOnly => {
                if !is_quiesce {
                    if let Some(ref _sha) = initial_head {
                        let refspec = format!("HEAD:refs/heads/{target_branch}");
                        self.run_git(data_dir, &auth, &["push", "origin", &refspec])
                            .await?;
                        return Ok((
                            DataRepoPushOutput {
                                data_repo_branch: target_branch,
                                head_commit_sha: initial_head,
                                auto_committed: false,
                                dirty_count,
                                sealed_data_repos: Vec::new(),
                            },
                            true,
                        ));
                    } else {
                        return Err(TaskFlowError::InvalidRequest(
                            "process data repo has no commits to push (commit inside workspace data dir first)"
                                .to_string(),
                        ));
                    }
                }
                // Quiesce under ManualPushOnly does not push unpushed local commits; report the
                // last remote-tracked SHA (or None) so target activation recovers from remote HEAD.
                let remote_tracked_sha = self
                    .run_git(
                        data_dir,
                        &[],
                        &["rev-parse", &format!("refs/remotes/origin/{target_branch}")],
                    )
                    .await
                    .ok()
                    .filter(|s| !s.is_empty());
                Ok((
                    DataRepoPushOutput {
                        data_repo_branch: target_branch,
                        head_commit_sha: remote_tracked_sha,
                        auto_committed: false,
                        dirty_count,
                        sealed_data_repos: Vec::new(),
                    },
                    false,
                ))
            }
            DataRepoSyncPolicy::ReadOnlyPull => {
                if !is_quiesce {
                    return Err(TaskFlowError::InvalidRequest(
                        "READ_ONLY_REPO_PUSH_FORBIDDEN: cannot commit or push a READ_ONLY_PULL repository"
                            .to_string(),
                    ));
                }
                Ok((
                    DataRepoPushOutput {
                        data_repo_branch: target_branch,
                        head_commit_sha: initial_head,
                        auto_committed: false,
                        dirty_count,
                        sealed_data_repos: Vec::new(),
                    },
                    false,
                ))
            }
        }
    }

    pub async fn quiesce_push_data_repo(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        cfg: &ProcessDataStoreConfig,
        reason: &str,
    ) -> TaskFlowResult<DataRepoPushOutput> {
        validate_process_data_store_config(cfg)?;
        let lock = self.lock_for_workspace(workspace_id).await;
        let _guard = lock.lock().await;
        let data_dir = self.resolve_existing_data_dir(workspace_id, work_dir)?;
        let msg = format!("taskflow(quiesce): ws={workspace_id} reason={reason}");
        if !cfg.is_multi_repo() {
            let (out, _) = self
                .commit_and_push_data_dir(&data_dir, cfg, &msg, true)
                .await?;
            return Ok(out);
        }

        let mut sealed = Vec::new();
        let mut sealed_ids = Vec::new();
        let mut any_auto_committed = false;
        let mut total_dirty = 0u32;
        let mut primary_branch = None;
        let mut primary_sha = None;
        let mut repos = cfg.effective_repos();
        repos.sort_by(|a, b| a.repo_id.cmp(&b.repo_id));
        for (idx, repo) in repos.iter().enumerate() {
            let (clean_mount, sub_dir) = Self::resolve_safe_subrepo_dir(
                &data_dir,
                &repo.effective_mount_path(),
                &format!("process_data_store.repos[{idx}]"),
            )?;
            let single_cfg = repo.to_single_root_view_with_defaults(
                cfg.required_disk_mb,
                &cfg.storage_tags,
                cfg.clone_depth,
            );
            if repo.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                let (br, sha, dirty, _) = self
                    .inspect_data_repo_status_opts(
                        &sub_dir,
                        repo.effective_branch().as_deref(),
                        false,
                    )
                    .await;
                total_dirty = total_dirty.saturating_add(dirty);
                if primary_branch.is_none() {
                    primary_branch = Some(br.clone());
                    primary_sha = sha.clone();
                }
                sealed_ids.push(format!("{}(READ_ONLY_SKIPPED)", repo.repo_id));
                sealed.push(SealedDataRepoRef {
                    repo_id: repo.repo_id.clone(),
                    mount_path: clean_mount,
                    branch: Some(br),
                    commit_sha: sha,
                    sync_policy: repo.sync_policy,
                    auto_committed: false,
                    skipped_read_only: true,
                    dirty_count: dirty,
                });
                continue;
            }
            let (out, _) = match self
                .commit_and_push_data_dir(&sub_dir, &single_cfg, &msg, true)
                .await
            {
                Ok(res) => res,
                Err(err) => {
                    let sealed_summary = if sealed_ids.is_empty() {
                        "none".to_string()
                    } else {
                        sealed_ids.join(", ")
                    };
                    let detail = format!(
                        "quiesce failed on repo '{}' ({clean_mount}): {err} [already_sealed: {sealed_summary}]",
                        repo.repo_id
                    );
                    return Err(match err {
                        TaskFlowError::InvalidRequest(_) => TaskFlowError::InvalidRequest(detail),
                        TaskFlowError::Conflict(_) => TaskFlowError::Conflict(detail),
                        _ => TaskFlowError::GitSyncFailed(detail),
                    });
                }
            };
            any_auto_committed |= out.auto_committed;
            total_dirty = total_dirty.saturating_add(out.dirty_count);
            if repo.role == DataRepoRole::Primary || primary_branch.is_none() {
                primary_branch = Some(out.data_repo_branch.clone());
                primary_sha = out.head_commit_sha.clone();
            }
            sealed_ids.push(repo.repo_id.clone());
            sealed.push(SealedDataRepoRef {
                repo_id: repo.repo_id.clone(),
                mount_path: clean_mount,
                branch: Some(out.data_repo_branch),
                commit_sha: out.head_commit_sha,
                sync_policy: repo.sync_policy,
                auto_committed: out.auto_committed,
                skipped_read_only: false,
                dirty_count: out.dirty_count,
            });
        }
        Ok(DataRepoPushOutput {
            data_repo_branch: primary_branch.unwrap_or_else(|| "main".to_string()),
            head_commit_sha: primary_sha,
            auto_committed: any_auto_committed,
            dirty_count: total_dirty,
            sealed_data_repos: sealed,
        })
    }

    /// Auto-archives the workspace's `process_data_store` after task completion according to
    /// `cfg.sync_policy` (for both `SINGLE_ROOT` and `MULTI_SUBDIR`).
    pub async fn archive_data_repo_on_task_complete(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        cfg: &ProcessDataStoreConfig,
        commit_msg: &str,
    ) -> TaskFlowResult<DataRepoArchiveResult> {
        validate_process_data_store_config(cfg)?;
        let lock = self.lock_for_workspace(workspace_id).await;
        let _guard = lock.lock().await;
        let data_dir = self.resolve_existing_data_dir(workspace_id, work_dir)?;

        if !cfg.is_multi_repo() {
            let target_branch = Self::effective_data_branch(cfg, None);
            if matches!(
                cfg.sync_policy,
                DataRepoSyncPolicy::ManualPushOnly | DataRepoSyncPolicy::ReadOnlyPull
            ) {
                let (branch, head_sha, dirty_count, _) = self
                    .inspect_data_repo_status_opts(&data_dir, Some(&target_branch), false)
                    .await;
                return Ok(DataRepoArchiveResult {
                    anchor: ProcessDataAnchor {
                        git_repo_url: sanitize_git_url_for_display(&cfg.git_repo_url),
                        data_repo_branch: branch,
                        data_repo_head_sha: head_sha,
                    },
                    auto_committed: false,
                    pushed: false,
                    dirty_count,
                    warning: None,
                    repo_anchors: Vec::new(),
                    repo_states: Vec::new(),
                });
            }

            return match self
                .commit_and_push_data_dir(&data_dir, cfg, commit_msg, false)
                .await
            {
                Ok((out, pushed)) => {
                    self.invalidate_remote_probe_cache(workspace_id, Some(GitRepoScope::Data))
                        .await;
                    Ok(DataRepoArchiveResult {
                        anchor: ProcessDataAnchor {
                            git_repo_url: sanitize_git_url_for_display(&cfg.git_repo_url),
                            data_repo_branch: out.data_repo_branch,
                            data_repo_head_sha: out.head_commit_sha,
                        },
                        auto_committed: out.auto_committed,
                        pushed,
                        dirty_count: out.dirty_count,
                        warning: None,
                        repo_anchors: Vec::new(),
                        repo_states: Vec::new(),
                    })
                }
                Err(err) => {
                    let (branch, head_sha, dirty_count, _) = self
                        .inspect_data_repo_status_opts(&data_dir, Some(&target_branch), false)
                        .await;
                    Ok(DataRepoArchiveResult {
                        anchor: ProcessDataAnchor {
                            git_repo_url: sanitize_git_url_for_display(&cfg.git_repo_url),
                            data_repo_branch: branch,
                            data_repo_head_sha: head_sha,
                        },
                        auto_committed: false,
                        pushed: false,
                        dirty_count,
                        warning: Some(err.to_string()),
                        repo_anchors: Vec::new(),
                        repo_states: Vec::new(),
                    })
                }
            };
        }

        let mut anchors = Vec::new();
        let mut states = Vec::new();
        let mut warnings = Vec::new();
        let mut any_auto_committed = false;
        let mut any_pushed = false;
        let mut total_dirty = 0u32;
        let mut primary_anchor: Option<ProcessDataAnchor> = None;

        for (idx, repo) in cfg.effective_repos().iter().enumerate() {
            let (clean_mount, sub_dir) = Self::resolve_safe_subrepo_dir(
                &data_dir,
                &repo.effective_mount_path(),
                &format!("process_data_store.repos[{idx}]"),
            )?;
            let single_cfg = repo.to_single_root_view_with_defaults(
                cfg.required_disk_mb,
                &cfg.storage_tags,
                cfg.clone_depth,
            );
            let target_branch = Self::effective_data_branch(&single_cfg, None);
            let clean_url = sanitize_git_url_for_display(&repo.git_repo_url);
            let (br, sha, dirty, repo_warn) = if !sub_dir.is_dir() {
                (
                    target_branch,
                    None,
                    0,
                    Some(format!("{}: sub-repo directory missing", repo.repo_id)),
                )
            } else if matches!(
                repo.sync_policy,
                DataRepoSyncPolicy::ManualPushOnly | DataRepoSyncPolicy::ReadOnlyPull
            ) {
                let (b, s, d, _) = self
                    .inspect_data_repo_status_opts(&sub_dir, Some(&target_branch), false)
                    .await;
                (b, s, d, None)
            } else {
                match self
                    .commit_and_push_data_dir(&sub_dir, &single_cfg, commit_msg, false)
                    .await
                {
                    Ok((out, pushed)) => {
                        any_auto_committed |= out.auto_committed;
                        any_pushed |= pushed;
                        (
                            out.data_repo_branch,
                            out.head_commit_sha,
                            out.dirty_count,
                            None,
                        )
                    }
                    Err(err) => {
                        let (b, s, d, _) = self
                            .inspect_data_repo_status_opts(&sub_dir, Some(&target_branch), false)
                            .await;
                        (b, s, d, Some(format!("{}: {err}", repo.repo_id)))
                    }
                }
            };
            if let Some(ref w) = repo_warn {
                warnings.push(w.clone());
            }
            total_dirty = total_dirty.saturating_add(dirty);
            if repo.role == DataRepoRole::Primary || primary_anchor.is_none() {
                primary_anchor = Some(ProcessDataAnchor {
                    git_repo_url: clean_url.clone(),
                    data_repo_branch: br.clone(),
                    data_repo_head_sha: sha.clone(),
                });
            }
            anchors.push(DataRepoAnchor {
                repo_id: repo.repo_id.clone(),
                mount_path: clean_mount.clone(),
                git_repo_url: clean_url,
                branch: br.clone(),
                head_sha: sha.clone(),
            });
            states.push(DataRepoRuntimeState {
                repo_id: repo.repo_id.clone(),
                mount_path: clean_mount,
                branch: Some(br),
                head_sha: sha,
                dirty_count: dirty,
                disk_used_mb: 0,
                archive_warning: repo_warn,
            });
        }
        let _ = self
            .write_data_repos_manifest(workspace_id, work_dir, &data_dir, cfg, &states)
            .await;
        self.invalidate_remote_probe_cache(workspace_id, Some(GitRepoScope::Data))
            .await;
        Ok(DataRepoArchiveResult {
            anchor: primary_anchor.unwrap_or_default(),
            auto_committed: any_auto_committed,
            pushed: any_pushed,
            dirty_count: total_dirty,
            warning: (!warnings.is_empty()).then(|| warnings.join("; ")),
            repo_anchors: anchors,
            repo_states: states,
        })
    }

    async fn local_ahead_behind_vs_origin(&self, dir: &Path, target_branch: &str) -> (u32, u32) {
        let head_sha = self.read_head_sha(dir).await;
        let remote_ref = format!("refs/remotes/origin/{target_branch}");
        let remote_exists = self
            .run_git(dir, &[], &["rev-parse", "--verify", &remote_ref])
            .await
            .is_ok();
        match (head_sha.is_some(), remote_exists) {
            (true, true) => {
                let counts = self
                    .run_git(
                        dir,
                        &[],
                        &[
                            "rev-list",
                            "--left-right",
                            "--count",
                            &format!("HEAD...{remote_ref}"),
                        ],
                    )
                    .await
                    .unwrap_or_default();
                let mut parts = counts.split_whitespace();
                let ahead = parts
                    .next()
                    .and_then(|v| v.parse::<u32>().ok())
                    .unwrap_or(0);
                let behind = parts
                    .next()
                    .and_then(|v| v.parse::<u32>().ok())
                    .unwrap_or(0);
                (ahead, behind)
            }
            (true, false) => {
                let ahead = self
                    .run_git(dir, &[], &["rev-list", "--count", "HEAD"])
                    .await
                    .ok()
                    .and_then(|s| s.trim().parse::<u32>().ok())
                    .unwrap_or(0);
                (ahead, 0)
            }
            (false, true) => {
                let behind = self
                    .run_git(dir, &[], &["rev-list", "--count", &remote_ref])
                    .await
                    .ok()
                    .and_then(|s| s.trim().parse::<u32>().ok())
                    .unwrap_or(0);
                (0, behind.max(1))
            }
            (false, false) => (0, 0),
        }
    }

    pub async fn push_data_repo_now(
        &self,
        req: &PushDataRepoRequest,
    ) -> TaskFlowResult<PushDataRepoResponse> {
        validate_workspace_id_segment(&req.workspace_id)?;
        if !req.process_data_store.enabled {
            return Err(TaskFlowError::InvalidRequest(
                "process_data_store is not enabled on this workspace".to_string(),
            ));
        }
        validate_process_data_store_config(&req.process_data_store)?;
        let target_filter = req
            .repo_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
        let lock = if req.process_data_store.is_multi_repo()
            && let Some(tid) = target_filter
        {
            self.lock_for_data_repo(&req.workspace_id, tid).await
        } else {
            self.lock_for_workspace(&req.workspace_id).await
        };
        let _guard = lock.lock().await;
        self.guard_data_repo_op_under_lock(&req.workspace_id, req.work_dir.as_deref(), req.epoch)
            .await?;
        let data_dir =
            self.resolve_existing_data_dir(&req.workspace_id, req.work_dir.as_deref())?;
        let msg = req
            .message
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("taskflow(manual-push): ws={}", req.workspace_id));

        if !req.process_data_store.is_multi_repo() {
            if req.enforce_sync_policy
                && req.process_data_store.sync_policy == DataRepoSyncPolicy::ReadOnlyPull
            {
                let target_branch = Self::effective_data_branch(&req.process_data_store, None);
                let (br, sha, dirty, _) = self
                    .inspect_data_repo_status_opts(&data_dir, Some(&target_branch), false)
                    .await;
                let (ahead_count, behind_count) = self
                    .local_ahead_behind_vs_origin(&data_dir, &target_branch)
                    .await;
                return Ok(PushDataRepoResponse {
                    workspace_id: req.workspace_id.clone(),
                    data_repo_branch: br,
                    head_commit_sha: sha.unwrap_or_default(),
                    pushed_changes: false,
                    dirty_count: dirty,
                    results: vec![DataRepoOpResult {
                        repo_id: "default".to_string(),
                        mount_path: ".".to_string(),
                        branch: target_branch,
                        head_commit_sha: String::new(),
                        status: "SKIPPED_READ_ONLY".to_string(),
                        updated: false,
                        pushed_changes: false,
                        dirty_count: dirty,
                        ahead_count,
                        behind_count,
                        message: Some("READ_ONLY_PULL: skipped push".to_string()),
                    }],
                    succeeded_count: 0,
                    skipped_count: 1,
                    failed_count: 0,
                });
            }
            let (out, pushed_changes) = self
                .commit_and_push_data_dir(
                    &data_dir,
                    &req.process_data_store,
                    &msg,
                    req.enforce_sync_policy,
                )
                .await?;
            if req.enforce_sync_policy
                && req.process_data_store.sync_policy == DataRepoSyncPolicy::ManualPushOnly
                && !pushed_changes
            {
                let (ahead_count, behind_count) = self
                    .local_ahead_behind_vs_origin(&data_dir, &out.data_repo_branch)
                    .await;
                return Ok(PushDataRepoResponse {
                    workspace_id: req.workspace_id.clone(),
                    data_repo_branch: out.data_repo_branch.clone(),
                    head_commit_sha: out.head_commit_sha.clone().unwrap_or_default(),
                    pushed_changes: false,
                    dirty_count: out.dirty_count,
                    results: vec![DataRepoOpResult {
                        repo_id: "default".to_string(),
                        mount_path: ".".to_string(),
                        branch: out.data_repo_branch,
                        head_commit_sha: out.head_commit_sha.unwrap_or_default(),
                        status: "SKIPPED_MANUAL_PUSH_ONLY".to_string(),
                        updated: false,
                        pushed_changes: false,
                        dirty_count: out.dirty_count,
                        ahead_count,
                        behind_count,
                        message: Some("MANUAL_PUSH_ONLY: skipped push".to_string()),
                    }],
                    succeeded_count: 0,
                    skipped_count: 1,
                    failed_count: 0,
                });
            }
            self.invalidate_remote_probe_cache(&req.workspace_id, Some(GitRepoScope::Data))
                .await;
            return Ok(PushDataRepoResponse {
                workspace_id: req.workspace_id.clone(),
                data_repo_branch: out.data_repo_branch,
                head_commit_sha: out.head_commit_sha.unwrap_or_default(),
                pushed_changes,
                dirty_count: out.dirty_count,
                results: Vec::new(),
                succeeded_count: 1,
                skipped_count: 0,
                failed_count: 0,
            });
        }

        let mut all_repos = req.process_data_store.effective_repos();
        all_repos.sort_by(|a, b| a.repo_id.cmp(&b.repo_id));
        let selected: Vec<&DataRepoConfig> = if let Some(tid) = target_filter {
            let found = all_repos
                .iter()
                .find(|r| r.repo_id.eq_ignore_ascii_case(tid))
                .ok_or_else(|| {
                    TaskFlowError::NotFound(format!(
                        "repository '{tid}' not found in process_data_store"
                    ))
                })?;
            if found.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                return Err(TaskFlowError::Conflict(format!(
                    "READ_ONLY_REPO_PUSH_FORBIDDEN: repository '{}' has sync_policy READ_ONLY_PULL",
                    found.repo_id
                )));
            }
            vec![found]
        } else {
            all_repos.iter().collect()
        };

        let mut results = Vec::with_capacity(selected.len());
        let mut any_pushed = false;
        let mut total_dirty = 0u32;
        let mut agg_branch = None;
        let mut agg_head = None;
        let mut succeeded_count = 0usize;
        let mut skipped_count = 0usize;
        let mut failed_count = 0usize;

        for (idx, repo) in selected.iter().enumerate() {
            let (clean_mount, sub_dir) = Self::resolve_safe_subrepo_dir(
                &data_dir,
                &repo.effective_mount_path(),
                &format!("process_data_store.repos[{idx}]"),
            )?;
            let single_cfg = repo.to_single_root_view_with_defaults(
                req.process_data_store.required_disk_mb,
                &req.process_data_store.storage_tags,
                req.process_data_store.clone_depth,
            );
            let target_branch = Self::effective_data_branch(&single_cfg, None);
            if repo.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                let (br, sha, dirty, _) = self
                    .inspect_data_repo_status_opts(&sub_dir, Some(&target_branch), false)
                    .await;
                let (ahead_count, behind_count) = self
                    .local_ahead_behind_vs_origin(&sub_dir, &target_branch)
                    .await;
                total_dirty = total_dirty.saturating_add(dirty);
                skipped_count += 1;
                results.push(DataRepoOpResult {
                    repo_id: repo.repo_id.clone(),
                    mount_path: clean_mount,
                    branch: br,
                    head_commit_sha: sha.unwrap_or_default(),
                    status: "SKIPPED_READ_ONLY".to_string(),
                    updated: false,
                    pushed_changes: false,
                    dirty_count: dirty,
                    ahead_count,
                    behind_count,
                    message: Some("READ_ONLY_PULL: skipped push".to_string()),
                });
                continue;
            }
            match self
                .commit_and_push_data_dir(&sub_dir, &single_cfg, &msg, req.enforce_sync_policy)
                .await
            {
                Ok((out, pushed_changes)) => {
                    self.invalidate_repo_remote_probe_cache(
                        &req.workspace_id,
                        GitRepoScope::Data,
                        Some(&repo.repo_id),
                    )
                    .await;
                    any_pushed |= pushed_changes;
                    total_dirty = total_dirty.saturating_add(out.dirty_count);
                    if repo.role == DataRepoRole::Primary || agg_branch.is_none() {
                        agg_branch = Some(out.data_repo_branch.clone());
                        agg_head = out.head_commit_sha.clone();
                    }
                    if req.enforce_sync_policy
                        && repo.sync_policy == DataRepoSyncPolicy::ManualPushOnly
                        && !pushed_changes
                    {
                        skipped_count += 1;
                        let (ahead_count, behind_count) = self
                            .local_ahead_behind_vs_origin(&sub_dir, &target_branch)
                            .await;
                        results.push(DataRepoOpResult {
                            repo_id: repo.repo_id.clone(),
                            mount_path: clean_mount,
                            branch: out.data_repo_branch,
                            head_commit_sha: out.head_commit_sha.unwrap_or_default(),
                            status: "SKIPPED_MANUAL_PUSH_ONLY".to_string(),
                            updated: false,
                            pushed_changes: false,
                            dirty_count: out.dirty_count,
                            ahead_count,
                            behind_count,
                            message: Some("MANUAL_PUSH_ONLY: skipped push".to_string()),
                        });
                    } else {
                        succeeded_count += 1;
                        let (ahead_count, behind_count) = if pushed_changes {
                            (0, 0)
                        } else {
                            self.local_ahead_behind_vs_origin(&sub_dir, &target_branch)
                                .await
                        };
                        results.push(DataRepoOpResult {
                            repo_id: repo.repo_id.clone(),
                            mount_path: clean_mount,
                            branch: out.data_repo_branch,
                            head_commit_sha: out.head_commit_sha.unwrap_or_default(),
                            status: if pushed_changes {
                                "PUSHED".to_string()
                            } else {
                                "NO_CHANGES".to_string()
                            },
                            updated: pushed_changes,
                            pushed_changes,
                            dirty_count: out.dirty_count,
                            ahead_count,
                            behind_count,
                            message: None,
                        });
                    }
                }
                Err(err) if target_filter.is_some() => return Err(err),
                Err(err) => {
                    let (br, sha, dirty, _) = self
                        .inspect_data_repo_status_opts(&sub_dir, Some(&target_branch), false)
                        .await;
                    total_dirty = total_dirty.saturating_add(dirty);
                    failed_count += 1;
                    results.push(DataRepoOpResult {
                        repo_id: repo.repo_id.clone(),
                        mount_path: clean_mount,
                        branch: br,
                        head_commit_sha: sha.unwrap_or_default(),
                        status: "FAILED".to_string(),
                        updated: false,
                        pushed_changes: false,
                        dirty_count: dirty,
                        ahead_count: 0,
                        behind_count: 0,
                        message: Some(err.to_string()),
                    });
                }
            }
        }

        Ok(PushDataRepoResponse {
            workspace_id: req.workspace_id.clone(),
            data_repo_branch: agg_branch.unwrap_or_else(|| "main".to_string()),
            head_commit_sha: agg_head.unwrap_or_default(),
            pushed_changes: any_pushed,
            dirty_count: total_dirty,
            results,
            succeeded_count,
            skipped_count,
            failed_count,
        })
    }

    async fn refresh_single_data_dir(
        &self,
        workspace_id: &str,
        data_dir: &Path,
        cfg: &ProcessDataStoreConfig,
        repo_id: Option<&str>,
    ) -> TaskFlowResult<RefreshDataRepoResponse> {
        self.ensure_git_origin(data_dir, &cfg.git_repo_url).await?;
        let target_branch = Self::effective_data_branch(cfg, None);
        let auth = Self::resolve_git_auth_env(&cfg.git_repo_url, resolved_pds_git_token(cfg)).await;

        let (clone_timeout, stall_timeout) = effective_git_clone_timeouts();
        let fetch_refspec =
            format!("+refs/heads/{target_branch}:refs/remotes/origin/{target_branch}");
        if let Err(err) = self
            .run_git_clone_with_stall_timeout(
                data_dir,
                &auth,
                &["fetch", "--prune", "origin", &fetch_refspec],
                clone_timeout,
                stall_timeout,
            )
            .await
        {
            let hinted = TaskFlowError::GitSyncFailed(format_clone_failure_hint(
                &cfg.git_repo_url,
                &err.to_string(),
            ));
            if Self::is_transient_git_remote_error(&hinted) {
                return Err(hinted);
            }
            self.run_git_clone_with_stall_timeout(
                data_dir,
                &auth,
                &["fetch", "--prune", "origin"],
                clone_timeout,
                stall_timeout,
            )
            .await
            .map_err(|fallback_err| {
                TaskFlowError::GitSyncFailed(format_clone_failure_hint(
                    &cfg.git_repo_url,
                    &fallback_err.to_string(),
                ))
            })?;
        }

        let live_symbolic_branch = self
            .run_git(
                data_dir,
                &[],
                &["symbolic-ref", "--quiet", "--short", "HEAD"],
            )
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let (curr_branch, initial_head, dirty_count, _) = self
            .inspect_data_repo_status_opts(data_dir, Some(&target_branch), false)
            .await;

        if initial_head.is_some() {
            match live_symbolic_branch.as_deref() {
                None => {
                    self.invalidate_repo_remote_probe_cache(
                        workspace_id,
                        GitRepoScope::Data,
                        repo_id,
                    )
                    .await;
                    return Ok(RefreshDataRepoResponse {
                        workspace_id: workspace_id.to_string(),
                        data_repo_branch: "HEAD".to_string(),
                        head_commit_sha: initial_head.unwrap_or_default(),
                        updated: false,
                        status: "DETACHED_HEAD_SKIPPED".to_string(),
                        message: Some(format!(
                            "data repo is in detached HEAD state; checkout '{target_branch}' before pulling"
                        )),
                        dirty_count,
                        ahead_count: 0,
                        behind_count: 0,
                        results: Vec::new(),
                    });
                }
                Some(b) if b != target_branch => {
                    self.invalidate_repo_remote_probe_cache(
                        workspace_id,
                        GitRepoScope::Data,
                        repo_id,
                    )
                    .await;
                    return Ok(RefreshDataRepoResponse {
                        workspace_id: workspace_id.to_string(),
                        data_repo_branch: b.to_string(),
                        head_commit_sha: initial_head.unwrap_or_default(),
                        updated: false,
                        status: "BRANCH_MISMATCH_SKIPPED".to_string(),
                        message: Some(format!(
                            "checked-out branch '{b}' differs from configured branch '{target_branch}'; skipped pull"
                        )),
                        dirty_count,
                        ahead_count: 0,
                        behind_count: 0,
                        results: Vec::new(),
                    });
                }
                Some(_) => {}
            }
        }
        let remote_ref = format!("refs/remotes/origin/{target_branch}");
        let remote_exists = self
            .run_git(data_dir, &[], &["rev-parse", "--verify", &remote_ref])
            .await
            .is_ok();
        if !remote_exists {
            self.invalidate_repo_remote_probe_cache(workspace_id, GitRepoScope::Data, repo_id)
                .await;
            return Ok(RefreshDataRepoResponse {
                workspace_id: workspace_id.to_string(),
                data_repo_branch: curr_branch,
                head_commit_sha: initial_head.unwrap_or_default(),
                updated: false,
                status: "REMOTE_BRANCH_MISSING".to_string(),
                message: Some(format!(
                    "remote branch origin/{target_branch} does not exist yet"
                )),
                dirty_count,
                ahead_count: 0,
                behind_count: 0,
                results: Vec::new(),
            });
        }

        let (ahead_count, behind_count) = if initial_head.is_some() {
            let counts = self
                .run_git(
                    data_dir,
                    &[],
                    &[
                        "rev-list",
                        "--left-right",
                        "--count",
                        &format!("HEAD...{remote_ref}"),
                    ],
                )
                .await
                .unwrap_or_default();
            let mut parts = counts.split_whitespace();
            let ahead = parts
                .next()
                .and_then(|v| v.parse::<u32>().ok())
                .unwrap_or(0);
            let behind = parts
                .next()
                .and_then(|v| v.parse::<u32>().ok())
                .unwrap_or(0);
            (ahead, behind)
        } else {
            (0, 1)
        };

        if dirty_count > 0 {
            self.invalidate_repo_remote_probe_cache(workspace_id, GitRepoScope::Data, repo_id)
                .await;
            return Ok(RefreshDataRepoResponse {
                workspace_id: workspace_id.to_string(),
                data_repo_branch: curr_branch,
                head_commit_sha: initial_head.unwrap_or_default(),
                updated: false,
                status: "DIRTY_SKIPPED".to_string(),
                message: Some(format!(
                    "working tree has {dirty_count} uncommitted change(s); skipped fast-forward pull"
                )),
                dirty_count,
                ahead_count,
                behind_count,
                results: Vec::new(),
            });
        }

        if behind_count == 0 {
            self.invalidate_repo_remote_probe_cache(workspace_id, GitRepoScope::Data, repo_id)
                .await;
            return Ok(RefreshDataRepoResponse {
                workspace_id: workspace_id.to_string(),
                data_repo_branch: curr_branch,
                head_commit_sha: initial_head.unwrap_or_default(),
                updated: false,
                status: "ALREADY_UP_TO_DATE".to_string(),
                message: Some("data repo is already up to date with remote".to_string()),
                dirty_count: 0,
                ahead_count,
                behind_count: 0,
                results: Vec::new(),
            });
        }

        if ahead_count > 0 {
            self.invalidate_repo_remote_probe_cache(workspace_id, GitRepoScope::Data, repo_id)
                .await;
            return Ok(RefreshDataRepoResponse {
                workspace_id: workspace_id.to_string(),
                data_repo_branch: curr_branch,
                head_commit_sha: initial_head.unwrap_or_default(),
                updated: false,
                status: "DIVERGED_SKIPPED".to_string(),
                message: Some(format!(
                    "local branch diverged from origin/{target_branch} (ahead {ahead_count}, behind {behind_count}); manual merge/rebase required"
                )),
                dirty_count: 0,
                ahead_count,
                behind_count,
                results: Vec::new(),
            });
        }

        if initial_head.is_some() {
            self.run_git(data_dir, &[], &["merge", "--ff-only", &remote_ref])
                .await?;
        } else {
            self.run_git(
                data_dir,
                &[],
                &["checkout", "-B", &target_branch, &remote_ref],
            )
            .await?;
        }

        let (final_branch, final_head, final_dirty, _) = self
            .inspect_data_repo_status_opts(data_dir, Some(&target_branch), false)
            .await;
        self.invalidate_repo_remote_probe_cache(workspace_id, GitRepoScope::Data, repo_id)
            .await;
        Ok(RefreshDataRepoResponse {
            workspace_id: workspace_id.to_string(),
            data_repo_branch: final_branch,
            head_commit_sha: final_head.unwrap_or_default(),
            updated: true,
            status: "FAST_FORWARDED".to_string(),
            message: Some(format!(
                "fast-forwarded {behind_count} commit(s) from origin/{target_branch}"
            )),
            dirty_count: final_dirty,
            ahead_count: 0,
            behind_count: 0,
            results: Vec::new(),
        })
    }

    pub async fn refresh_data_repo_now(
        &self,
        req: &RefreshDataRepoRequest,
    ) -> TaskFlowResult<RefreshDataRepoResponse> {
        validate_workspace_id_segment(&req.workspace_id)?;
        if !req.process_data_store.enabled {
            return Err(TaskFlowError::InvalidRequest(
                "process_data_store is not enabled on this workspace".to_string(),
            ));
        }
        validate_process_data_store_config(&req.process_data_store)?;
        let target_filter = req
            .repo_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
        let lock = if req.process_data_store.is_multi_repo()
            && let Some(tid) = target_filter
        {
            self.lock_for_data_repo(&req.workspace_id, tid).await
        } else {
            self.lock_for_workspace(&req.workspace_id).await
        };
        let _guard = lock.lock().await;
        self.guard_data_repo_op_under_lock(&req.workspace_id, req.work_dir.as_deref(), req.epoch)
            .await?;
        let data_dir =
            self.resolve_existing_data_dir(&req.workspace_id, req.work_dir.as_deref())?;

        if !req.process_data_store.is_multi_repo() {
            return self
                .refresh_single_data_dir(
                    &req.workspace_id,
                    &data_dir,
                    &req.process_data_store,
                    None,
                )
                .await;
        }

        let all_repos = req.process_data_store.effective_repos();
        let selected: Vec<&DataRepoConfig> = if let Some(tid) = target_filter {
            let found = all_repos
                .iter()
                .find(|r| r.repo_id.eq_ignore_ascii_case(tid))
                .ok_or_else(|| {
                    TaskFlowError::NotFound(format!(
                        "repository '{tid}' not found in process_data_store"
                    ))
                })?;
            vec![found]
        } else {
            all_repos.iter().collect()
        };

        let mut results = Vec::with_capacity(selected.len());
        let mut any_updated = false;
        let mut total_dirty = 0u32;
        let mut sum_ahead = 0u32;
        let mut sum_behind = 0u32;
        let mut agg_branch = None;
        let mut agg_head = None;
        let mut agg_status = None;
        let mut msgs = Vec::new();

        for (idx, repo) in selected.iter().enumerate() {
            let (clean_mount, sub_dir) = Self::resolve_safe_subrepo_dir(
                &data_dir,
                &repo.effective_mount_path(),
                &format!("process_data_store.repos[{idx}]"),
            )?;
            let single_cfg = repo.to_single_root_view_with_defaults(
                req.process_data_store.required_disk_mb,
                &req.process_data_store.storage_tags,
                req.process_data_store.clone_depth,
            );
            match self
                .refresh_single_data_dir(
                    &req.workspace_id,
                    &sub_dir,
                    &single_cfg,
                    Some(&repo.repo_id),
                )
                .await
            {
                Ok(resp) => {
                    any_updated |= resp.updated;
                    total_dirty = total_dirty.saturating_add(resp.dirty_count);
                    sum_ahead = sum_ahead.saturating_add(resp.ahead_count);
                    sum_behind = sum_behind.saturating_add(resp.behind_count);
                    if repo.role == DataRepoRole::Primary || agg_branch.is_none() {
                        agg_branch = Some(resp.data_repo_branch.clone());
                        agg_head = Some(resp.head_commit_sha.clone());
                        agg_status = Some(resp.status.clone());
                    }
                    if let Some(ref m) = resp.message {
                        msgs.push(format!("{}: {m}", repo.repo_id));
                    }
                    results.push(DataRepoOpResult {
                        repo_id: repo.repo_id.clone(),
                        mount_path: clean_mount,
                        branch: resp.data_repo_branch,
                        head_commit_sha: resp.head_commit_sha,
                        status: resp.status,
                        updated: resp.updated,
                        pushed_changes: false,
                        dirty_count: resp.dirty_count,
                        ahead_count: resp.ahead_count,
                        behind_count: resp.behind_count,
                        message: resp.message,
                    });
                }
                Err(err) if target_filter.is_some() => return Err(err),
                Err(err) => {
                    let target_branch = Self::effective_data_branch(&single_cfg, None);
                    let (br, sha, dirty, _) = self
                        .inspect_data_repo_status_opts(&sub_dir, Some(&target_branch), false)
                        .await;
                    total_dirty = total_dirty.saturating_add(dirty);
                    msgs.push(format!("{}: {err}", repo.repo_id));
                    results.push(DataRepoOpResult {
                        repo_id: repo.repo_id.clone(),
                        mount_path: clean_mount,
                        branch: br,
                        head_commit_sha: sha.unwrap_or_default(),
                        status: "FAILED".to_string(),
                        updated: false,
                        pushed_changes: false,
                        dirty_count: dirty,
                        ahead_count: 0,
                        behind_count: 0,
                        message: Some(err.to_string()),
                    });
                }
            }
        }

        let summary_status = if results.len() == 1 {
            results[0].status.clone()
        } else if any_updated {
            "FAST_FORWARDED".to_string()
        } else if results.iter().any(|r| r.status == "FAILED") {
            "PARTIAL_FAILED".to_string()
        } else {
            agg_status.unwrap_or_else(|| "ALREADY_UP_TO_DATE".to_string())
        };

        Ok(RefreshDataRepoResponse {
            workspace_id: req.workspace_id.clone(),
            data_repo_branch: agg_branch.unwrap_or_else(|| "main".to_string()),
            head_commit_sha: agg_head.unwrap_or_default(),
            updated: any_updated,
            status: summary_status,
            message: (!msgs.is_empty()).then(|| msgs.join("; ")),
            dirty_count: total_dirty,
            ahead_count: sum_ahead,
            behind_count: sum_behind,
            results,
        })
    }

    fn is_protected_tmp_runtime_child(name: &std::ffi::OsStr) -> bool {
        matches!(
            name.to_str(),
            Some("runtime" | "runtime.staging" | "runtime.old" | "chat-attachments")
        )
    }

    fn is_managed_tmp_cache_child(name: &std::ffi::OsStr) -> bool {
        matches!(
            name.to_str(),
            Some(
                "node-compile-cache"
                    | "gh-cli-cache"
                    | "go-build-cache"
                    | "npm-cache"
                    | "pnpm-store"
                    | "pip-cache"
            )
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_tmp_stats_excluding_runtime(
        dir: &Path,
        skip_runtime_root_children: bool,
        files: &mut u64,
        dirs: &mut u64,
        bytes: &mut u64,
        cache_files: &mut u64,
        cache_dirs: &mut u64,
        cache_bytes: &mut u64,
    ) {
        let Ok(rd) = fs::read_dir(dir) else {
            return;
        };
        for ent in rd.flatten() {
            let fname = ent.file_name();
            if skip_runtime_root_children && Self::is_protected_tmp_runtime_child(&fname) {
                continue;
            }
            let into_cache = skip_runtime_root_children && Self::is_managed_tmp_cache_child(&fname);
            let p = ent.path();
            let Ok(m) = fs::symlink_metadata(&p) else {
                continue;
            };
            if into_cache {
                if m.file_type().is_symlink() {
                    *cache_files += 1;
                } else if m.is_dir() {
                    *cache_dirs += 1;
                    Self::walk_tmp_stats_raw(&p, cache_files, cache_dirs, cache_bytes);
                } else {
                    *cache_files += 1;
                    *cache_bytes = cache_bytes.saturating_add(m.len());
                }
            } else if m.file_type().is_symlink() {
                *files += 1;
            } else if m.is_dir() {
                *dirs += 1;
                Self::walk_tmp_stats_raw(&p, files, dirs, bytes);
            } else {
                *files += 1;
                *bytes = bytes.saturating_add(m.len());
            }
        }
    }

    fn walk_tmp_stats_raw(dir: &Path, files: &mut u64, dirs: &mut u64, bytes: &mut u64) {
        let Ok(rd) = fs::read_dir(dir) else {
            return;
        };
        for ent in rd.flatten() {
            let p = ent.path();
            let Ok(m) = fs::symlink_metadata(&p) else {
                continue;
            };
            if m.file_type().is_symlink() {
                *files += 1;
            } else if m.is_dir() {
                *dirs += 1;
                Self::walk_tmp_stats_raw(&p, files, dirs, bytes);
            } else {
                *files += 1;
                *bytes = bytes.saturating_add(m.len());
            }
        }
    }

    fn purge_tmp_children_excluding_runtime(
        dir: &Path,
        skip_runtime_root_children: bool,
        include_caches: bool,
        files: &mut u64,
        dirs: &mut u64,
        bytes: &mut u64,
    ) {
        let Ok(rd) = fs::read_dir(dir) else {
            return;
        };
        for ent in rd.flatten() {
            let fname = ent.file_name();
            if skip_runtime_root_children
                && (Self::is_protected_tmp_runtime_child(&fname)
                    || (!include_caches && Self::is_managed_tmp_cache_child(&fname)))
            {
                continue;
            }
            let p = ent.path();
            let Ok(m) = fs::symlink_metadata(&p) else {
                continue;
            };
            if m.file_type().is_symlink() {
                if remove_symlink_or_entry(&p).is_ok() {
                    *files += 1;
                }
            } else if m.is_dir() {
                Self::purge_tmp_children_excluding_runtime(&p, false, true, files, dirs, bytes);
                if fs::remove_dir(&p).is_ok() {
                    *dirs += 1;
                }
            } else {
                let sz = m.len();
                if fs::remove_file(&p).is_ok() {
                    *files += 1;
                    *bytes = bytes.saturating_add(sz);
                }
            }
        }
    }

    pub fn inspect_workspace_tmp_stats(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
    ) -> TaskFlowResult<WorkspaceTmpStatsResponse> {
        validate_workspace_id_segment(workspace_id)?;
        let isolated_tmp = self.workspace_tmp_dir(workspace_id);
        let legacy_tmp = self.workspace_dir(workspace_id, work_dir).join("tmp");
        let mut file_count = 0u64;
        let mut dir_count = 0u64;
        let mut total_bytes = 0u64;
        let mut cache_file_count = 0u64;
        let mut cache_dir_count = 0u64;
        let mut cache_bytes = 0u64;
        if let Ok(meta) = fs::symlink_metadata(&isolated_tmp)
            && !meta.file_type().is_symlink()
            && meta.is_dir()
        {
            Self::walk_tmp_stats_excluding_runtime(
                &isolated_tmp,
                true,
                &mut file_count,
                &mut dir_count,
                &mut total_bytes,
                &mut cache_file_count,
                &mut cache_dir_count,
                &mut cache_bytes,
            );
        }
        if let Ok(meta) = fs::symlink_metadata(&legacy_tmp)
            && !meta.file_type().is_symlink()
            && meta.is_dir()
        {
            Self::walk_tmp_stats_excluding_runtime(
                &legacy_tmp,
                false,
                &mut file_count,
                &mut dir_count,
                &mut total_bytes,
                &mut cache_file_count,
                &mut cache_dir_count,
                &mut cache_bytes,
            );
        }
        Ok(WorkspaceTmpStatsResponse {
            workspace_id: workspace_id.to_string(),
            file_count,
            dir_count,
            total_bytes,
            cache_file_count,
            cache_dir_count,
            cache_bytes,
        })
    }

    pub fn clean_workspace_tmp(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
    ) -> TaskFlowResult<CleanWorkspaceTmpResponse> {
        self.clean_workspace_tmp_with_options(workspace_id, work_dir, false)
    }

    pub fn clean_workspace_tmp_with_options(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        include_caches: bool,
    ) -> TaskFlowResult<CleanWorkspaceTmpResponse> {
        validate_workspace_id_segment(workspace_id)?;
        let isolated_tmp = self.workspace_tmp_dir(workspace_id);
        let legacy_tmp = self.workspace_dir(workspace_id, work_dir).join("tmp");
        let mut removed_files = 0u64;
        let mut removed_dirs = 0u64;
        let mut freed_bytes = 0u64;
        if let Ok(meta) = fs::symlink_metadata(&isolated_tmp)
            && !meta.file_type().is_symlink()
            && meta.is_dir()
        {
            Self::purge_tmp_children_excluding_runtime(
                &isolated_tmp,
                true,
                include_caches,
                &mut removed_files,
                &mut removed_dirs,
                &mut freed_bytes,
            );
        }
        if let Ok(meta) = fs::symlink_metadata(&legacy_tmp)
            && !meta.file_type().is_symlink()
            && meta.is_dir()
        {
            Self::purge_tmp_children_excluding_runtime(
                &legacy_tmp,
                false,
                true,
                &mut removed_files,
                &mut removed_dirs,
                &mut freed_bytes,
            );
            if fs::read_dir(&legacy_tmp).is_ok_and(|mut it| it.next().is_none()) {
                let _ = fs::remove_dir(&legacy_tmp);
            }
        }
        let after = self.inspect_workspace_tmp_stats(workspace_id, work_dir)?;
        Ok(CleanWorkspaceTmpResponse {
            workspace_id: workspace_id.to_string(),
            removed_files,
            removed_dirs,
            freed_bytes,
            remaining_bytes: after.total_bytes,
            remaining_cache_bytes: after.cache_bytes,
            cleaned_caches: include_caches,
        })
    }

    /// Saves console chat image/file attachments into node-local `$TASKFLOW_TMP_DIR/chat-attachments/<upload_id>/`.
    pub fn save_chat_attachments(
        &self,
        req: &AgentUploadChatAttachmentsRequest,
    ) -> TaskFlowResult<UploadChatAttachmentsResponse> {
        const MAX_FILES_PER_UPLOAD: usize = 5;
        const MAX_SINGLE_FILE_BYTES: usize = 10 * 1024 * 1024;
        const MAX_TOTAL_BYTES: usize = 20 * 1024 * 1024;

        validate_workspace_id_segment(&req.workspace_id)?;
        if req.files.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "at least one file is required".into(),
            ));
        }
        if req.files.len() > MAX_FILES_PER_UPLOAD {
            return Err(TaskFlowError::InvalidRequest(format!(
                "too many attachments (max {MAX_FILES_PER_UPLOAD} per upload)"
            )));
        }

        let tmp_dir = self.workspace_tmp_dir(&req.workspace_id);
        if let Ok(meta) = fs::symlink_metadata(&tmp_dir)
            && (meta.file_type().is_symlink() || !meta.is_dir())
        {
            return Err(TaskFlowError::InvalidRequest(
                "workspace tmp directory cannot be a symlink or non-directory".into(),
            ));
        }
        let chat_att_root = tmp_dir.join("chat-attachments");
        if let Ok(meta) = fs::symlink_metadata(&chat_att_root)
            && (meta.file_type().is_symlink() || !meta.is_dir())
        {
            return Err(TaskFlowError::InvalidRequest(
                "workspace tmp/chat-attachments cannot be a symlink or non-directory".into(),
            ));
        }

        // Decode and validate all payloads in memory before touching disk so a partial error
        // never leaves orphan directories or half-written files behind.
        let mut total_bytes: usize = 0;
        let mut used_names: HashSet<String> = HashSet::new();
        let mut decoded_files: Vec<(String, String, Vec<u8>)> = Vec::with_capacity(req.files.len());
        for (idx, item) in req.files.iter().enumerate() {
            let bytes = BASE64.decode(item.content_base64.trim()).map_err(|e| {
                TaskFlowError::InvalidRequest(format!("invalid base64 for attachment #{idx}: {e}"))
            })?;
            if bytes.len() > MAX_SINGLE_FILE_BYTES {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "attachment '{}' exceeds 10MB limit",
                    item.filename
                )));
            }
            total_bytes = total_bytes.saturating_add(bytes.len());
            if total_bytes > MAX_TOTAL_BYTES {
                return Err(TaskFlowError::InvalidRequest(
                    "total attachments size exceeds 20MB limit".into(),
                ));
            }
            let mut safe_name = sanitize_attachment_filename(&item.filename);
            if !used_names.insert(safe_name.to_ascii_lowercase()) {
                safe_name = format!("{}_{}", idx + 1, safe_name);
                used_names.insert(safe_name.to_ascii_lowercase());
            }
            let mime = {
                let raw = item.mime_type.trim();
                if raw.is_empty() || raw.eq_ignore_ascii_case("application/octet-stream") {
                    guess_mime_type(&safe_name).to_string()
                } else {
                    raw.to_string()
                }
            };
            decoded_files.push((safe_name, mime, bytes));
        }

        let upload_id = format!("att-{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
        let target_dir = chat_att_root.join(&upload_id);
        fs::create_dir_all(&target_dir).map_err(|e| {
            TaskFlowError::Internal(format!(
                "failed creating chat-attachments directory {}: {e}",
                target_dir.display()
            ))
        })?;
        let canon_tmp = fs::canonicalize(&tmp_dir).map_err(|e| {
            TaskFlowError::Internal(format!(
                "failed canonicalizing workspace tmp dir {}: {e}",
                tmp_dir.display()
            ))
        })?;
        let canon_target = fs::canonicalize(&target_dir).map_err(|e| {
            TaskFlowError::Internal(format!(
                "failed canonicalizing chat-attachments dir {}: {e}",
                target_dir.display()
            ))
        })?;
        if !canon_target.starts_with(&canon_tmp) {
            return Err(TaskFlowError::InvalidRequest(
                "chat-attachments target escapes workspace tmp directory".into(),
            ));
        }

        let mut refs = Vec::with_capacity(decoded_files.len());
        for (idx, (safe_name, mime, bytes)) in decoded_files.into_iter().enumerate() {
            let abs_path = canon_target.join(&safe_name);
            if let Err(e) = fs::write(&abs_path, &bytes) {
                let _ = fs::remove_dir_all(&canon_target);
                return Err(TaskFlowError::Internal(format!(
                    "failed writing chat attachment {}: {e}",
                    abs_path.display()
                )));
            }
            let rel_path = format!("chat-attachments/{upload_id}/{safe_name}");
            refs.push(TurnAttachmentRef {
                attachment_id: format!("{upload_id}-{}", idx + 1),
                filename: safe_name,
                mime_type: mime,
                size_bytes: bytes.len() as u64,
                rel_path,
                sha256: sha256_hex(&bytes),
            });
        }

        Ok(UploadChatAttachmentsResponse {
            workspace_id: req.workspace_id.clone(),
            attachments: refs,
        })
    }

    pub async fn inspect_repo_git_status(
        &self,
        dir: &Path,
        opts: &InspectRepoGitStatusOpts,
    ) -> RepoGitStatus {
        self.inspect_repo_git_status_for_repo(dir, opts, None).await
    }

    pub async fn inspect_repo_git_status_for_repo(
        &self,
        dir: &Path,
        opts: &InspectRepoGitStatusOpts,
        repo_id: Option<&str>,
    ) -> RepoGitStatus {
        const LOCAL_GIT_TIMEOUT: Duration = Duration::from_secs(5);
        const REMOTE_GIT_TIMEOUT: Duration = Duration::from_secs(8);
        const DIRTY_SAMPLE_LIMIT: usize = 20;

        let local_path = Some(
            normalize_workspace_path(dir.to_path_buf())
                .to_string_lossy()
                .to_string(),
        );
        let mut status = RepoGitStatus {
            scope: opts.scope,
            enabled: true,
            is_git_repo: false,
            source: GitStatusSource::AgentLive,
            local_path,
            branch: None,
            detached_head: false,
            head_sha: None,
            has_uncommitted_changes: false,
            dirty_count: 0,
            staged_count: 0,
            unstaged_count: 0,
            untracked_count: 0,
            conflicted_count: 0,
            filtered_runtime_count: 0,
            dirty_sample: Vec::new(),
            has_remote: false,
            remote_name: None,
            remote_url: None,
            remote_ref: None,
            remote_sha: None,
            sync_state: GitRemoteSyncState::Unknown,
            ahead_count: None,
            behind_count: None,
            remote_checked_live: false,
            remote_checked_at: None,
            diff_stat_summary: None,
            diff_patch_preview: None,
            dirty_fingerprint: None,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
            error: None,
        };

        if !dir.is_dir() {
            status.error = Some("目录尚未在节点初始化".to_string());
            return status;
        }

        // Strict Git repo validation: prevent escaping to a parent directory's .git.
        let toplevel = match self
            .run_git_with_timeout(
                dir,
                &[],
                &["rev-parse", "--show-toplevel"],
                LOCAL_GIT_TIMEOUT,
            )
            .await
        {
            Ok(tl) if !tl.is_empty() => tl,
            _ => {
                status.sync_state = GitRemoteSyncState::NoRemote;
                return status;
            }
        };
        let canon_dir = fs::canonicalize(dir)
            .map(|p| normalize_path_for_prefix_cmp(&p))
            .unwrap_or_else(|_| normalize_path_for_prefix_cmp(dir));
        let canon_top = fs::canonicalize(Path::new(&toplevel))
            .map(|p| normalize_path_for_prefix_cmp(&p))
            .unwrap_or_else(|_| normalize_path_for_prefix_cmp(Path::new(&toplevel)));
        if canon_dir != canon_top {
            status.sync_state = GitRemoteSyncState::NoRemote;
            return status;
        }
        status.is_git_repo = true;

        // Checkpoint 1: Local uncommitted modifications (porcelain v1 -uall -z, no optional locks).
        let mut untracked_for_diff_stat: Vec<String> = Vec::new();
        let mut dirty_entries_for_fp: Option<BTreeMap<String, (String, Option<String>)>> = None;
        match self
            .run_git_raw_with_timeout(
                dir,
                &[],
                &[
                    "--no-optional-locks",
                    "status",
                    "--porcelain=v1",
                    "-uall",
                    "-z",
                ],
                LOCAL_GIT_TIMEOUT,
            )
            .await
        {
            Ok(raw_porcelain) => {
                let mut dirty_entries: BTreeMap<String, (String, Option<String>)> = BTreeMap::new();
                let mut iter = raw_porcelain.split('\0');
                while let Some(rec) = iter.next() {
                    if rec.len() < 4
                        || !rec.is_char_boundary(2)
                        || !rec.is_char_boundary(3)
                        || rec.as_bytes()[2] != b' '
                    {
                        continue;
                    }
                    let status_xy = &rec[..2];
                    let raw_path = &rec[3..];
                    let orig_path = if status_xy.starts_with('R') || status_xy.starts_with('C') {
                        iter.next()
                            .map(|p| p.trim_end_matches('/').replace('\\', "/"))
                            .filter(|p| !p.is_empty())
                    } else {
                        None
                    };
                    let normalized = raw_path.trim_end_matches('/').replace('\\', "/");
                    if normalized.is_empty() {
                        continue;
                    }
                    if opts.scope == GitRepoScope::Workspace
                        && is_internal_taskflow_runtime_path(&normalized)
                    {
                        status.filtered_runtime_count =
                            status.filtered_runtime_count.saturating_add(1);
                        continue;
                    }
                    let bytes = status_xy.as_bytes();
                    let x = bytes[0] as char;
                    let y = bytes[1] as char;
                    let is_conflict =
                        x == 'U' || y == 'U' || (x == 'A' && y == 'A') || (x == 'D' && y == 'D');
                    if is_conflict {
                        status.conflicted_count = status.conflicted_count.saturating_add(1);
                    } else if x == '?' && y == '?' {
                        status.untracked_count = status.untracked_count.saturating_add(1);
                    } else {
                        if x != ' ' && x != '?' {
                            status.staged_count = status.staged_count.saturating_add(1);
                        }
                        if y != ' ' && y != '?' {
                            status.unstaged_count = status.unstaged_count.saturating_add(1);
                        }
                    }
                    dirty_entries
                        .entry(normalized)
                        .or_insert_with(|| (status_xy.to_string(), orig_path));
                }
                status.dirty_count = dirty_entries.len() as u32;
                status.has_uncommitted_changes = status.dirty_count > 0;
                untracked_for_diff_stat = dirty_entries
                    .iter()
                    .filter(|(p, (c, _))| {
                        c.as_str() == "??" && !Self::is_diff_stat_excluded_path(p, opts.scope)
                    })
                    .map(|(p, _)| p.clone())
                    .take(20)
                    .collect();
                status.dirty_sample = dirty_entries
                    .iter()
                    .take(DIRTY_SAMPLE_LIMIT)
                    .map(|(path, (code, orig))| GitDirtyFileEntry {
                        code: code.clone(),
                        path: match orig {
                            Some(old) => format!("{old} -> {path}"),
                            None => path.clone(),
                        },
                    })
                    .collect();
                dirty_entries_for_fp = Some(dirty_entries);
            }
            Err(e) => {
                status.error = Some(sanitize_git_error_summary(&e.to_string(), 240));
            }
        }

        // Branch / HEAD state.
        let head_sha = self.read_head_sha(dir).await;
        status.head_sha = head_sha.clone();
        if let Some(ref dirty_entries) = dirty_entries_for_fp {
            let mut hasher = Sha256::new();
            let mut fp_valid = true;
            if opts.scope == GitRepoScope::Workspace {
                hasher.update(b"workspace-merkle-v1\n");
                if head_sha.is_some() {
                    if let Ok(raw_tree) = self
                        .run_git_raw_with_timeout(
                            dir,
                            &[],
                            &["--no-optional-locks", "ls-tree", "-r", "-z", "HEAD"],
                            Duration::from_secs(2),
                        )
                        .await
                    {
                        for rec in raw_tree.split('\0') {
                            if rec.is_empty() {
                                continue;
                            }
                            if let Some((_meta, raw_path)) = rec.split_once('\t') {
                                let norm = raw_path.trim_end_matches('/').replace('\\', "/");
                                if !norm.is_empty() && is_internal_taskflow_runtime_path(&norm) {
                                    continue;
                                }
                            }
                            hasher.update(rec.as_bytes());
                            hasher.update(b"\0");
                        }
                    } else {
                        fp_valid = false;
                    }
                } else {
                    hasher.update(b"UNBORN\0");
                }
                hasher.update(b"\n--cached-raw--\n");
                match self
                    .run_git_raw_with_timeout(
                        dir,
                        &[],
                        &["--no-optional-locks", "diff", "--raw", "-z", "--cached"],
                        Duration::from_secs(2),
                    )
                    .await
                {
                    Ok(cached_raw) => {
                        Self::hash_filtered_raw_git_diff_z(&mut hasher, &cached_raw, true);
                    }
                    Err(_) => {
                        fp_valid = false;
                    }
                }
                if head_sha.is_some() {
                    hasher.update(b"\n--worktree-raw--\n");
                    match self
                        .run_git_raw_with_timeout(
                            dir,
                            &[],
                            &["--no-optional-locks", "diff", "--raw", "-z"],
                            Duration::from_secs(2),
                        )
                        .await
                    {
                        Ok(worktree_raw) => {
                            Self::hash_filtered_raw_git_diff_z(&mut hasher, &worktree_raw, true);
                        }
                        Err(_) => {
                            fp_valid = false;
                        }
                    }
                }
            } else {
                hasher.update(head_sha.as_deref().unwrap_or("").as_bytes());
                hasher.update(b"\n--cached-raw--\n");
                match self
                    .run_git_raw_with_timeout(
                        dir,
                        &[],
                        &["--no-optional-locks", "diff", "--raw", "-z", "--cached"],
                        Duration::from_secs(2),
                    )
                    .await
                {
                    Ok(cached_raw) => {
                        hasher.update(cached_raw.as_bytes());
                    }
                    Err(_) => {
                        fp_valid = false;
                    }
                }
                if head_sha.is_some() {
                    hasher.update(b"\n--worktree-raw--\n");
                    match self
                        .run_git_raw_with_timeout(
                            dir,
                            &[],
                            &["--no-optional-locks", "diff", "--raw", "-z"],
                            Duration::from_secs(2),
                        )
                        .await
                    {
                        Ok(worktree_raw) => {
                            hasher.update(worktree_raw.as_bytes());
                        }
                        Err(_) => {
                            fp_valid = false;
                        }
                    }
                }
            }
            if fp_valid {
                hasher.update(b"\n--entries--\n");
                for (rel_path, (code, orig_opt)) in dirty_entries {
                    hasher.update(code.as_bytes());
                    hasher.update(b"\t");
                    hasher.update(rel_path.as_bytes());
                    if let Some(orig) = orig_opt {
                        hasher.update(b"\t<-");
                        hasher.update(orig.as_bytes());
                    }
                    let abs = dir.join(rel_path);
                    if let Ok(meta) = tokio::fs::symlink_metadata(&abs).await {
                        let mtime_ns = meta
                            .modified()
                            .ok()
                            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                            .map(|d| d.as_nanos())
                            .unwrap_or(0);
                        hasher.update(format!("\t{}\t{}\n", meta.len(), mtime_ns).as_bytes());
                    } else {
                        hasher.update(b"\tMISSING\n");
                    }
                }
                let digest = hasher.finalize();
                let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
                status.dirty_fingerprint = Some(format!("sha256:{hex}"));
            }
        }
        if opts.include_diff_stat {
            status.diff_stat_summary = self
                .collect_repo_diff_stat(
                    &opts.workspace_id,
                    dir,
                    status.dirty_count,
                    status.head_sha.as_deref(),
                    opts.base_sha.as_deref(),
                    opts.scoped_git_token.as_deref(),
                    &untracked_for_diff_stat,
                    opts.scope,
                )
                .await;
            if opts.include_diff_patch {
                status.diff_patch_preview = self
                    .collect_repo_diff_patch_preview(
                        &opts.workspace_id,
                        dir,
                        status.dirty_count,
                        status.head_sha.as_deref(),
                        opts.base_sha.as_deref(),
                        opts.scoped_git_token.as_deref(),
                        opts.scope,
                    )
                    .await;
            }
            status.cargo_manifest_version_bump_only = self
                .collect_cargo_manifest_version_bump_only(
                    dir,
                    status.head_sha.as_deref(),
                    opts.base_sha.as_deref(),
                    status.dirty_count,
                )
                .await;
            status.per_file_prod_lines = self
                .collect_rust_per_file_prod_lines(
                    dir,
                    status.head_sha.as_deref(),
                    opts.base_sha.as_deref(),
                    status.dirty_count,
                )
                .await;
        }
        let symbolic_branch = self
            .run_git_with_timeout(
                dir,
                &[],
                &["symbolic-ref", "--short", "HEAD"],
                LOCAL_GIT_TIMEOUT,
            )
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        // Remote discovery.
        let remotes: Vec<String> = self
            .run_git_with_timeout(dir, &[], &["remote"], LOCAL_GIT_TIMEOUT)
            .await
            .ok()
            .map(|out| {
                out.lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(ToString::to_string)
                    .collect()
            })
            .unwrap_or_default();
        status.has_remote = !remotes.is_empty();

        let mut resolved_remote_target: Option<(String, String)> = None;
        let mut raw_remote_url: Option<String> = None;

        if status.has_remote {
            let upstream = if symbolic_branch.is_some() {
                self.run_git_with_timeout(
                    dir,
                    &[],
                    &["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"],
                    LOCAL_GIT_TIMEOUT,
                )
                .await
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            } else {
                None
            };

            if let Some(up) = upstream {
                let mut best_match: Option<(&str, &str)> = None;
                for r in &remotes {
                    let prefix = format!("{r}/");
                    if let Some(rem_branch) = up.strip_prefix(&prefix)
                        && !rem_branch.is_empty()
                        && best_match.is_none_or(|(prev_r, _)| r.len() > prev_r.len())
                    {
                        best_match = Some((r.as_str(), rem_branch));
                    }
                }
                if let Some((r, b)) = best_match {
                    resolved_remote_target = Some((r.to_string(), b.to_string()));
                }
            }

            let chosen_remote = resolved_remote_target
                .as_ref()
                .map(|(r, _)| r.clone())
                .unwrap_or_else(|| {
                    if remotes.iter().any(|r| r == "origin") {
                        "origin".to_string()
                    } else {
                        remotes[0].clone()
                    }
                });

            if resolved_remote_target.is_none()
                && let Some(target_branch) = symbolic_branch
                    .clone()
                    .or_else(|| {
                        opts.expected_branch
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(ToString::to_string)
                    })
                    .or_else(|| {
                        opts.fallback_base_ref
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(ToString::to_string)
                    })
            {
                resolved_remote_target = Some((chosen_remote.clone(), target_branch));
            }

            status.remote_name = Some(chosen_remote.clone());
            raw_remote_url = self
                .read_raw_remote_url(dir, &chosen_remote, LOCAL_GIT_TIMEOUT)
                .await;
            status.remote_url = raw_remote_url
                .as_deref()
                .map(|u| redact_url_query_secrets(&sanitize_git_url_for_display(u)));
        }

        if head_sha.is_none() {
            status.branch = symbolic_branch;
            status.detached_head = false;
            status.sync_state = GitRemoteSyncState::UnbornBranch;
            return status;
        }
        let Some(cur_branch) = symbolic_branch else {
            status.branch = None;
            status.detached_head = true;
            status.sync_state = GitRemoteSyncState::DetachedHead;
            return status;
        };
        status.branch = Some(cur_branch);
        status.detached_head = false;

        if !status.has_remote {
            status.sync_state = GitRemoteSyncState::NoRemote;
            return status;
        }
        let Some((remote_name, remote_branch)) = resolved_remote_target else {
            status.sync_state = GitRemoteSyncState::NoTrackingRef;
            return status;
        };

        let tracking_ref = format!("refs/remotes/{remote_name}/{remote_branch}");
        status.remote_ref = Some(format!("{remote_name}/{remote_branch}"));
        let mut local_tracking_sha = self
            .run_git_with_timeout(
                dir,
                &[],
                &["rev-parse", "--verify", &tracking_ref],
                LOCAL_GIT_TIMEOUT,
            )
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let cache_key = (
            opts.workspace_id.clone(),
            opts.scope,
            repo_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_ascii_lowercase),
        );
        let cached_probe = {
            let guard = self.remote_probe_cache.lock().await;
            guard.get(&cache_key).cloned()
        };

        if opts.refresh_remote {
            let within_cooldown = !opts.force_refresh
                && !self.remote_status_cooldown.is_zero()
                && cached_probe
                    .as_ref()
                    .is_some_and(|c| c.probed_at.elapsed() < self.remote_status_cooldown);

            if within_cooldown && let Some(cached) = cached_probe {
                status.remote_checked_live = true;
                status.remote_checked_at = Some(cached.checked_at_rfc3339);
                if let Some(err_msg) = cached.error {
                    status.sync_state = GitRemoteSyncState::RemoteUnreachable;
                    status.remote_sha = local_tracking_sha;
                    status.error = Some(err_msg);
                    return status;
                }
                if cached.remote_ref_missing {
                    status.sync_state = GitRemoteSyncState::NoTrackingRef;
                    status.remote_sha = None;
                    status.ahead_count = self
                        .run_git_with_timeout(
                            dir,
                            &[],
                            &["rev-list", "--count", "HEAD"],
                            LOCAL_GIT_TIMEOUT,
                        )
                        .await
                        .ok()
                        .and_then(|s| s.trim().parse::<u32>().ok());
                    status.behind_count = Some(0);
                    return status;
                }
            } else {
                let auth_url = raw_remote_url
                    .as_deref()
                    .or(opts.git_repo_url_for_auth.as_deref())
                    .unwrap_or("");
                let effective_token = if should_attach_scoped_token(
                    &remote_name,
                    raw_remote_url.as_deref(),
                    opts.git_repo_url_for_auth.as_deref(),
                ) {
                    opts.scoped_git_token.as_deref()
                } else {
                    None
                };
                let secrets: Vec<&str> = effective_token.into_iter().collect();
                let auth_env =
                    Self::resolve_git_remote_probe_auth_env(auth_url, effective_token).await;
                let remote_head_ref = format!("refs/heads/{remote_branch}");
                let now_rfc3339 = Utc::now().to_rfc3339();

                match self
                    .run_git_with_timeout(
                        dir,
                        &auth_env,
                        &["ls-remote", "--", &remote_name, &remote_head_ref],
                        REMOTE_GIT_TIMEOUT,
                    )
                    .await
                {
                    Err(e) => {
                        let summary =
                            sanitize_git_error_summary_with_secrets(&e.to_string(), 240, &secrets);
                        {
                            let mut guard = self.remote_probe_cache.lock().await;
                            guard.insert(
                                cache_key,
                                RemoteProbeCacheEntry {
                                    probed_at: Instant::now(),
                                    checked_at_rfc3339: now_rfc3339.clone(),
                                    remote_ref_missing: false,
                                    error: Some(summary.clone()),
                                },
                            );
                        }
                        status.sync_state = GitRemoteSyncState::RemoteUnreachable;
                        status.remote_sha = local_tracking_sha;
                        status.remote_checked_live = true;
                        status.remote_checked_at = Some(now_rfc3339);
                        status.error = Some(summary);
                        return status;
                    }
                    Ok(ls_out) => {
                        let ls_sha = ls_out.lines().find_map(|line| {
                            let mut cols = line.split_whitespace();
                            let sha = cols.next()?.trim();
                            let ref_name = cols.next()?.trim();
                            if !sha.is_empty() && ref_name == remote_head_ref {
                                Some(sha)
                            } else {
                                None
                            }
                        });

                        let Some(remote_head_sha) = ls_sha else {
                            if local_tracking_sha.is_some() {
                                let ws_lock = self.lock_for_workspace(&opts.workspace_id).await;
                                let _ws_guard = ws_lock.lock().await;
                                let _ = self
                                    .run_git_with_timeout(
                                        dir,
                                        &[],
                                        &["update-ref", "-d", &tracking_ref],
                                        LOCAL_GIT_TIMEOUT,
                                    )
                                    .await;
                            }
                            {
                                let mut guard = self.remote_probe_cache.lock().await;
                                guard.insert(
                                    cache_key,
                                    RemoteProbeCacheEntry {
                                        probed_at: Instant::now(),
                                        checked_at_rfc3339: now_rfc3339.clone(),
                                        remote_ref_missing: true,
                                        error: None,
                                    },
                                );
                            }
                            status.sync_state = GitRemoteSyncState::NoTrackingRef;
                            status.remote_sha = None;
                            status.ahead_count = self
                                .run_git_with_timeout(
                                    dir,
                                    &[],
                                    &["rev-list", "--count", "HEAD"],
                                    LOCAL_GIT_TIMEOUT,
                                )
                                .await
                                .ok()
                                .and_then(|s| s.trim().parse::<u32>().ok());
                            status.behind_count = Some(0);
                            status.remote_checked_live = true;
                            status.remote_checked_at = Some(now_rfc3339);
                            return status;
                        };

                        if local_tracking_sha.as_deref() != Some(remote_head_sha) {
                            let fetch_refspec = format!("+{remote_head_ref}:{tracking_ref}");
                            let ws_lock = self.lock_for_workspace(&opts.workspace_id).await;
                            let _ws_guard = ws_lock.lock().await;
                            if let Err(fe) = self
                                .run_git_with_timeout(
                                    dir,
                                    &auth_env,
                                    &[
                                        "fetch",
                                        "--no-tags",
                                        "--quiet",
                                        "--",
                                        &remote_name,
                                        &fetch_refspec,
                                    ],
                                    REMOTE_GIT_TIMEOUT,
                                )
                                .await
                            {
                                let summary = sanitize_git_error_summary_with_secrets(
                                    &fe.to_string(),
                                    240,
                                    &secrets,
                                );
                                {
                                    let mut guard = self.remote_probe_cache.lock().await;
                                    guard.insert(
                                        cache_key,
                                        RemoteProbeCacheEntry {
                                            probed_at: Instant::now(),
                                            checked_at_rfc3339: now_rfc3339.clone(),
                                            remote_ref_missing: false,
                                            error: Some(summary.clone()),
                                        },
                                    );
                                }
                                status.sync_state = GitRemoteSyncState::RemoteUnreachable;
                                status.remote_sha = local_tracking_sha;
                                status.remote_checked_live = true;
                                status.remote_checked_at = Some(now_rfc3339);
                                status.error = Some(summary);
                                return status;
                            }
                            local_tracking_sha = self
                                .run_git_with_timeout(
                                    dir,
                                    &[],
                                    &["rev-parse", "--verify", &tracking_ref],
                                    LOCAL_GIT_TIMEOUT,
                                )
                                .await
                                .ok()
                                .map(|s| s.trim().to_string())
                                .filter(|s| !s.is_empty());
                        }
                        {
                            let mut guard = self.remote_probe_cache.lock().await;
                            guard.insert(
                                cache_key,
                                RemoteProbeCacheEntry {
                                    probed_at: Instant::now(),
                                    checked_at_rfc3339: now_rfc3339.clone(),
                                    remote_ref_missing: false,
                                    error: None,
                                },
                            );
                        }
                        status.remote_checked_live = true;
                        status.remote_checked_at = Some(now_rfc3339);
                    }
                }
            }
        } else {
            status.remote_checked_live = false;
            status.remote_checked_at = cached_probe.map(|c| c.checked_at_rfc3339);
        }

        if let Some(ref rsha) = local_tracking_sha {
            status.remote_sha = Some(rsha.clone());
            let range = format!("{tracking_ref}...HEAD");
            if let Ok(lr) = self
                .run_git_with_timeout(
                    dir,
                    &[],
                    &["rev-list", "--left-right", "--count", &range],
                    LOCAL_GIT_TIMEOUT,
                )
                .await
            {
                let mut parts = lr.split_whitespace();
                if let (Some(b_str), Some(a_str)) = (parts.next(), parts.next())
                    && let (Ok(behind), Ok(ahead)) = (b_str.parse::<u32>(), a_str.parse::<u32>())
                {
                    status.ahead_count = Some(ahead);
                    status.behind_count = Some(behind);
                    status.sync_state = match (ahead, behind) {
                        (0, 0) => GitRemoteSyncState::InSync,
                        (a, 0) if a > 0 => GitRemoteSyncState::Ahead,
                        (0, b) if b > 0 => GitRemoteSyncState::Behind,
                        _ => GitRemoteSyncState::Diverged,
                    };
                    return status;
                }
            }
            if status.head_sha.as_deref() == Some(rsha.as_str()) {
                status.ahead_count = Some(0);
                status.behind_count = Some(0);
                status.sync_state = GitRemoteSyncState::InSync;
            } else {
                status.sync_state = GitRemoteSyncState::Diverged;
            }
        } else {
            status.sync_state = GitRemoteSyncState::NoTrackingRef;
            status.ahead_count = self
                .run_git_with_timeout(
                    dir,
                    &[],
                    &["rev-list", "--count", "HEAD"],
                    LOCAL_GIT_TIMEOUT,
                )
                .await
                .ok()
                .and_then(|s| s.trim().parse::<u32>().ok());
            status.behind_count = Some(0);
        }

        status
    }

    fn is_diff_stat_excluded_path(p: &str, scope: GitRepoScope) -> bool {
        let mut norm = p.trim().replace('\\', "/");
        while let Some(rest) = norm.strip_prefix("./") {
            norm = rest.to_string();
        }
        norm = norm.trim_end_matches('/').to_string();
        if norm == ".taskflow/runtime"
            || norm.starts_with(".taskflow/runtime/")
            || norm.split('/').any(|seg| seg == "ssh" || seg == ".ssh")
        {
            return true;
        }
        if scope == GitRepoScope::Workspace {
            return is_internal_taskflow_runtime_path(&norm)
                || norm == ".taskflow/sessions"
                || norm == ".taskflow/outcomes";
        }
        false
    }

    fn sanitize_any_url_for_display(raw_url: &str) -> String {
        let Some(scheme_end) = raw_url.find("://") else {
            return raw_url.to_string();
        };
        let scheme = &raw_url[..scheme_end];
        if scheme.is_empty() {
            return raw_url.to_string();
        }
        let after_scheme = &raw_url[scheme_end + 3..];
        let (authority, suffix) = match after_scheme.find(['/', '?', '#']) {
            Some(idx) => (&after_scheme[..idx], &after_scheme[idx..]),
            None => (after_scheme, ""),
        };
        let stripped = if let Some((userinfo, host)) = authority.rsplit_once('@') {
            if scheme.eq_ignore_ascii_case("ssh") {
                let clean_user = userinfo.split(':').next().unwrap_or("");
                if !clean_user.is_empty() {
                    format!("{scheme}://{clean_user}@{host}{suffix}")
                } else {
                    format!("{scheme}://{host}{suffix}")
                }
            } else {
                format!("{scheme}://{host}{suffix}")
            }
        } else {
            raw_url.to_string()
        };
        redact_url_query_secrets(&stripped)
    }

    fn redact_embedded_url_credentials_multiline(input: &str) -> String {
        if !input.contains("://") {
            return input.to_string();
        }
        let lines: Vec<String> = input
            .split('\n')
            .map(|line| {
                if !line.contains("://") {
                    return line.to_string();
                }
                let bytes = line.as_bytes();
                let mut out = String::with_capacity(line.len());
                let mut cursor = 0usize;
                while let Some(rel) = line[cursor..].find("://") {
                    let sep_pos = cursor + rel;
                    let mut scheme_start = sep_pos;
                    while scheme_start > cursor {
                        let b = bytes[scheme_start - 1];
                        if b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.') {
                            scheme_start -= 1;
                        } else {
                            break;
                        }
                    }
                    // RFC 3986 scheme begins with ASCII alpha; trim leading punctuation/digits
                    // such as `1.http://` or `--https://`.
                    while scheme_start < sep_pos && !bytes[scheme_start].is_ascii_alphabetic() {
                        scheme_start += 1;
                    }
                    let mut url_end = sep_pos + 3;
                    for (off, ch) in line[sep_pos + 3..].char_indices() {
                        if matches!(
                            ch,
                            ' ' | '\t'
                                | '\r'
                                | '\n'
                                | '\''
                                | '"'
                                | ')'
                                | ']'
                                | '>'
                                | '<'
                                | '('
                                | '['
                                | '{'
                                | '}'
                                | ','
                                | ';'
                        ) {
                            break;
                        }
                        url_end = sep_pos + 3 + off + ch.len_utf8();
                    }
                    while url_end > sep_pos + 3 && matches!(bytes[url_end - 1], b'.' | b':') {
                        url_end -= 1;
                    }

                    out.push_str(&line[cursor..scheme_start]);
                    if scheme_start < sep_pos {
                        out.push_str(&Self::sanitize_any_url_for_display(
                            &line[scheme_start..url_end],
                        ));
                    } else {
                        out.push_str(&line[scheme_start..url_end]);
                    }
                    cursor = url_end;
                }
                out.push_str(&line[cursor..]);
                out
            })
            .collect();
        lines.join("\n")
    }

    fn truncate_utf8_bytes_with_suffix(input: &str, max_bytes: usize, suffix: &str) -> String {
        if input.len() <= max_bytes {
            return input.to_string();
        }
        let budget = max_bytes.saturating_sub(suffix.len());
        let mut cut = 0usize;
        for (idx, ch) in input.char_indices() {
            let next = idx + ch.len_utf8();
            if next > budget {
                break;
            }
            cut = next;
        }
        let mut out = input[..cut].to_string();
        out.push_str(suffix);
        out
    }

    #[allow(clippy::too_many_arguments)]
    async fn collect_repo_diff_stat(
        &self,
        workspace_id: &str,
        dir: &Path,
        dirty_count: u32,
        head_sha: Option<&str>,
        base_sha: Option<&str>,
        scoped_git_token: Option<&str>,
        untracked_paths: &[String],
        scope: GitRepoScope,
    ) -> Option<String> {
        const DIFF_TIMEOUT: Duration = Duration::from_secs(3);
        const MAX_DIFF_STAT_BYTES: usize = 4096;
        const EXCLUDE_PATHSPECS: [&str; 7] = [
            ":(exclude).taskflow/runtime",
            ":(exclude)ssh",
            ":(exclude).ssh",
            ":(exclude,glob)**/ssh/**",
            ":(exclude,glob)**/.ssh/**",
            ":(exclude,glob)**/ssh",
            ":(exclude,glob)**/.ssh",
        ];
        const WORKSPACE_EXCLUDE_PATHSPECS: [&str; 10] = [
            ":(exclude).taskflow/context.json",
            ":(exclude).taskflow/runtime_state.json",
            ":(exclude).taskflow/data_repos.json",
            ":(exclude).taskflow/runtime_epoch",
            ":(exclude).taskflow/runtime.staging",
            ":(exclude).taskflow/runtime.old",
            ":(exclude).taskflow/sessions",
            ":(exclude).taskflow/outcomes",
            ":(exclude,glob).taskflow/*.tmp",
            ":(exclude,glob).taskflow/**/*.tmp",
        ];

        let mut parts: Vec<String> = Vec::new();
        if dirty_count > 0 {
            let mut resolved_base_ref: Option<String> = None;
            if head_sha.is_some()
                && let Some(raw_base) = base_sha.map(str::trim).filter(|s| !s.is_empty())
            {
                let is_valid_hex = (7..=40).contains(&raw_base.len())
                    && raw_base.bytes().all(|b| b.is_ascii_hexdigit());
                if !is_valid_hex {
                    return None;
                }
                let Ok(resolved) = self
                    .run_git_with_timeout(
                        dir,
                        &[],
                        &["rev-parse", "--verify", &format!("{raw_base}^{{commit}}")],
                        DIFF_TIMEOUT,
                    )
                    .await
                else {
                    return None;
                };
                let trimmed = resolved.trim();
                if trimmed.is_empty() {
                    return None;
                }
                resolved_base_ref = Some(trimmed.to_string());
            }
            let mut args: Vec<&str> = if head_sha.is_some() {
                vec![
                    "--no-optional-locks",
                    "diff",
                    "--stat=1000,900",
                    resolved_base_ref.as_deref().unwrap_or("HEAD"),
                    "--",
                    ".",
                ]
            } else {
                vec![
                    "--no-optional-locks",
                    "diff",
                    "--stat=1000,900",
                    "--cached",
                    "--",
                    ".",
                ]
            };
            args.extend_from_slice(&EXCLUDE_PATHSPECS);
            if scope == GitRepoScope::Workspace {
                args.extend_from_slice(&WORKSPACE_EXCLUDE_PATHSPECS);
            }
            if let Ok(stat) = self
                .run_git_with_timeout(dir, &[], &args, DIFF_TIMEOUT)
                .await
                && !stat.trim().is_empty()
            {
                parts.push(stat.trim().to_string());
            }
            let untracked: Vec<&str> = untracked_paths
                .iter()
                .map(String::as_str)
                .filter(|p| !Self::is_diff_stat_excluded_path(p, scope))
                .take(20)
                .collect();
            if !untracked.is_empty() {
                parts.push(format!("Untracked files: {}", untracked.join(", ")));
            }
        } else if let Some(h) = head_sha {
            if let Some(raw_base) = base_sha.map(str::trim).filter(|s| !s.is_empty()) {
                let is_valid_hex = (7..=40).contains(&raw_base.len())
                    && raw_base.bytes().all(|b| b.is_ascii_hexdigit());
                if is_valid_hex
                    && let Ok(resolved_base) = self
                        .run_git_with_timeout(
                            dir,
                            &[],
                            &["rev-parse", "--verify", &format!("{raw_base}^{{commit}}")],
                            DIFF_TIMEOUT,
                        )
                        .await
                {
                    let resolved_base = resolved_base.trim();
                    if !resolved_base.is_empty() && !resolved_base.eq_ignore_ascii_case(h) {
                        let range = format!("{resolved_base}..HEAD");
                        let mut args = vec![
                            "--no-optional-locks",
                            "diff",
                            "--stat=1000,900",
                            range.as_str(),
                            "--",
                            ".",
                        ];
                        args.extend_from_slice(&EXCLUDE_PATHSPECS);
                        if scope == GitRepoScope::Workspace {
                            args.extend_from_slice(&WORKSPACE_EXCLUDE_PATHSPECS);
                        }
                        if let Ok(stat) = self
                            .run_git_with_timeout(dir, &[], &args, DIFF_TIMEOUT)
                            .await
                            && !stat.trim().is_empty()
                        {
                            parts.push(stat.trim().to_string());
                        }
                    }
                }
            } else {
                let mut args = vec![
                    "--no-optional-locks",
                    "show",
                    "--stat=1000,900",
                    "--oneline",
                    "-n",
                    "1",
                    "HEAD",
                    "--",
                    ".",
                ];
                args.extend_from_slice(&EXCLUDE_PATHSPECS);
                if scope == GitRepoScope::Workspace {
                    args.extend_from_slice(&WORKSPACE_EXCLUDE_PATHSPECS);
                }
                if let Ok(stat) = self
                    .run_git_with_timeout(dir, &[], &args, DIFF_TIMEOUT)
                    .await
                    && !stat.trim().is_empty()
                {
                    parts.push(stat.trim().to_string());
                }
            }
        }

        if parts.is_empty() {
            return None;
        }
        let eff_redactor = self
            .workspace_redactor(workspace_id)
            .with_extra_secret(scoped_git_token, "[REDACTED:git_token]");
        let redacted = Self::redact_embedded_url_credentials_multiline(
            &eff_redactor.redact_str(&parts.join("\n")),
        );
        const SUFFIX: &str = "\n...[truncated]";
        Some(Self::truncate_utf8_bytes_with_suffix(
            &redacted,
            MAX_DIFF_STAT_BYTES,
            SUFFIX,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn collect_repo_diff_patch_preview(
        &self,
        workspace_id: &str,
        dir: &Path,
        dirty_count: u32,
        head_sha: Option<&str>,
        base_sha: Option<&str>,
        scoped_git_token: Option<&str>,
        scope: GitRepoScope,
    ) -> Option<String> {
        const DIFF_TIMEOUT: Duration = Duration::from_secs(3);
        const MAX_DIFF_PATCH_BYTES: usize = 20_480;
        const EXCLUDE_PATHSPECS: [&str; 12] = [
            ":(exclude).taskflow/runtime",
            ":(exclude)ssh",
            ":(exclude).ssh",
            ":(exclude,glob)**/ssh/**",
            ":(exclude,glob)**/.ssh/**",
            ":(exclude,glob)**/ssh",
            ":(exclude,glob)**/.ssh",
            ":(exclude)Cargo.lock",
            ":(exclude,glob)**/Cargo.lock",
            ":(exclude,glob)**/package-lock.json",
            ":(exclude,glob)**/pnpm-lock.yaml",
            ":(exclude,glob)**/yarn.lock",
        ];
        const WORKSPACE_EXCLUDE_PATHSPECS: [&str; 10] = [
            ":(exclude).taskflow/context.json",
            ":(exclude).taskflow/runtime_state.json",
            ":(exclude).taskflow/data_repos.json",
            ":(exclude).taskflow/runtime_epoch",
            ":(exclude).taskflow/runtime.staging",
            ":(exclude).taskflow/runtime.old",
            ":(exclude).taskflow/sessions",
            ":(exclude).taskflow/outcomes",
            ":(exclude,glob).taskflow/*.tmp",
            ":(exclude,glob).taskflow/**/*.tmp",
        ];

        let raw_base = base_sha.map(str::trim).filter(|s| !s.is_empty());
        let mut resolved_base_ref: Option<String> = None;
        if head_sha.is_some()
            && let Some(rb) = raw_base
        {
            let is_valid_hex =
                (7..=40).contains(&rb.len()) && rb.bytes().all(|b| b.is_ascii_hexdigit());
            if !is_valid_hex {
                return None;
            }
            let Ok(resolved) = self
                .run_git_with_timeout(
                    dir,
                    &[],
                    &["rev-parse", "--verify", &format!("{rb}^{{commit}}")],
                    DIFF_TIMEOUT,
                )
                .await
            else {
                return None;
            };
            let trimmed = resolved.trim();
            if trimmed.is_empty() {
                return None;
            }
            resolved_base_ref = Some(trimmed.to_string());
        }

        let range_storage: String;
        let mut args: Vec<&str> = if dirty_count > 0 {
            if head_sha.is_some() {
                vec![
                    "--no-optional-locks",
                    "diff",
                    "--no-ext-diff",
                    "--unified=3",
                    "--no-color",
                    resolved_base_ref.as_deref().unwrap_or("HEAD"),
                    "--",
                    ".",
                ]
            } else {
                vec![
                    "--no-optional-locks",
                    "diff",
                    "--no-ext-diff",
                    "--unified=3",
                    "--no-color",
                    "--cached",
                    "--",
                    ".",
                ]
            }
        } else if let (Some(h), Some(rb)) = (head_sha, resolved_base_ref.as_deref()) {
            if rb.eq_ignore_ascii_case(h) {
                return None;
            }
            range_storage = format!("{rb}..HEAD");
            vec![
                "--no-optional-locks",
                "diff",
                "--no-ext-diff",
                "--unified=3",
                "--no-color",
                range_storage.as_str(),
                "--",
                ".",
            ]
        } else {
            return None;
        };
        args.extend_from_slice(&EXCLUDE_PATHSPECS);
        if scope == GitRepoScope::Workspace {
            args.extend_from_slice(&WORKSPACE_EXCLUDE_PATHSPECS);
        }

        let Ok(patch) = self
            .run_git_with_timeout(dir, &[], &args, DIFF_TIMEOUT)
            .await
        else {
            return None;
        };
        if patch.trim().is_empty() {
            return None;
        }
        let eff_redactor = self
            .workspace_redactor(workspace_id)
            .with_extra_secret(scoped_git_token, "[REDACTED:git_token]");
        let redacted = Self::redact_embedded_url_credentials_multiline(
            &eff_redactor.redact_str(patch.trim_end()),
        );
        const SUFFIX: &str =
            "\n... [diff patch truncated at 20 KiB; inspect remaining files via git diff]";
        Some(Self::truncate_utf8_bytes_with_suffix(
            &redacted,
            MAX_DIFF_PATCH_BYTES,
            SUFFIX,
        ))
    }

    fn hash_filtered_raw_git_diff_z(hasher: &mut Sha256, raw: &str, filter_runtime: bool) {
        if !filter_runtime {
            hasher.update(raw.as_bytes());
            return;
        }
        let mut iter = raw.split('\0');
        while let Some(meta) = iter.next() {
            if meta.is_empty() {
                continue;
            }
            let status_tok = meta.rsplit(' ').next().unwrap_or("");
            if status_tok.starts_with('R') || status_tok.starts_with('C') {
                let p1 = iter.next().unwrap_or("");
                let p2 = iter.next().unwrap_or("");
                let n1 = p1.trim_end_matches('/').replace('\\', "/");
                let n2 = p2.trim_end_matches('/').replace('\\', "/");
                if is_internal_taskflow_runtime_path(&n1) && is_internal_taskflow_runtime_path(&n2)
                {
                    continue;
                }
                hasher.update(meta.as_bytes());
                hasher.update(b"\0");
                hasher.update(p1.as_bytes());
                hasher.update(b"\0");
                hasher.update(p2.as_bytes());
                hasher.update(b"\0");
            } else if let Some(p) = iter.next() {
                let norm = p.trim_end_matches('/').replace('\\', "/");
                if !norm.is_empty() && is_internal_taskflow_runtime_path(&norm) {
                    continue;
                }
                hasher.update(meta.as_bytes());
                hasher.update(b"\0");
                hasher.update(p.as_bytes());
                hasher.update(b"\0");
            } else {
                hasher.update(meta.as_bytes());
                hasher.update(b"\0");
            }
        }
    }

    /// Returns the 1-indexed start line of a single top-level trailing `#[cfg(test)] mod ... { ... }`
    /// block spanning to EOF (allowing trailing whitespace/comments only).
    /// Fails closed (`None`) if zero or multiple `#[cfg(test)]` attributes exist, or if any code
    /// follows the closing brace.
    fn compute_rust_trailing_cfg_test_start_line(src: &str) -> Option<u32> {
        let mut attr_lines: Vec<u32> = Vec::new();
        for (idx, line) in src.lines().enumerate() {
            let t = line.trim_start();
            if t.starts_with("#[cfg(test)]") || t.starts_with("#[cfg(all(test") {
                attr_lines.push((idx + 1) as u32);
            }
        }
        if attr_lines.len() != 1 {
            return None;
        }
        let attr_line = attr_lines[0];
        let mut depth: i32 = 0;
        let mut seen_open = false;
        let mut close_line: Option<u32> = None;
        let mut in_block_comment = false;
        let mut in_string = false;
        let mut escape = false;
        for (idx, line) in src.lines().enumerate() {
            let line_no = (idx + 1) as u32;
            if line_no < attr_line {
                continue;
            }
            if let Some(cl) = close_line {
                let t = line.trim();
                if !t.is_empty() && !t.starts_with("//") {
                    return None;
                }
                let _ = cl;
                continue;
            }
            if line_no > attr_line && !seen_open {
                let t = line.trim();
                if !t.is_empty()
                    && !t.starts_with("//")
                    && !t.starts_with("#[")
                    && !t.contains("mod ")
                {
                    return None;
                }
            }
            let bytes = line.as_bytes();
            let mut i = 0usize;
            while i < bytes.len() {
                let b = bytes[i];
                if in_block_comment {
                    if b == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                        in_block_comment = false;
                        i += 2;
                        continue;
                    }
                    i += 1;
                    continue;
                }
                if in_string {
                    if escape {
                        escape = false;
                    } else if b == b'\\' {
                        escape = true;
                    } else if b == b'"' {
                        in_string = false;
                    }
                    i += 1;
                    continue;
                }
                if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                    break;
                }
                if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                    in_block_comment = true;
                    i += 2;
                    continue;
                }
                if b == b'\'' {
                    if i + 2 < bytes.len() && bytes[i + 1] != b'\\' && bytes[i + 2] == b'\'' {
                        i += 3;
                        continue;
                    }
                    if i + 3 < bytes.len() && bytes[i + 1] == b'\\' {
                        let max_end = (i + 12).min(bytes.len());
                        let mut j = i + 2;
                        if matches!(bytes[j], b'\\' | b'\'' | b'"') {
                            j += 1;
                        }
                        if let Some(rel) = bytes[j..max_end].iter().position(|&c| c == b'\'') {
                            if rel > 0 || j == i + 3 {
                                i = j + rel + 1;
                                continue;
                            }
                        }
                    }
                }
                if b == b'"' {
                    in_string = true;
                    i += 1;
                    continue;
                }
                if b == b'{' {
                    seen_open = true;
                    depth += 1;
                } else if b == b'}' && seen_open {
                    depth -= 1;
                    if depth < 0 {
                        return None;
                    }
                    if depth == 0 {
                        close_line = Some(line_no);
                    }
                }
                i += 1;
            }
        }
        if seen_open && depth == 0 && close_line.is_some() && !in_block_comment && !in_string {
            Some(attr_line)
        } else {
            None
        }
    }

    fn parse_hunk_range(tok: &str) -> Option<(u32, u32)> {
        let s = tok.strip_prefix('-').or_else(|| tok.strip_prefix('+'))?;
        if let Some((a, b)) = s.split_once(',') {
            Some((a.parse().ok()?, b.parse().ok()?))
        } else {
            Some((s.parse().ok()?, 1))
        }
    }

    /// Counts non-test changed lines (insertions + deletions) from a single-file `git diff -U0`
    /// patch, excluding hunks strictly inside the trailing `#[cfg(test)]` module.
    fn compute_rust_prod_changed_lines_from_u0_diff(
        u0_diff: &str,
        old_test_start: Option<u32>,
        new_test_start: u32,
    ) -> Option<u32> {
        let mut prod_lines = 0u32;
        let mut saw_hunk = false;
        let mut in_test_hunk = false;
        for line in u0_diff.lines() {
            if let Some(rest) = line.strip_prefix("@@ ") {
                let mut parts = rest.split_whitespace();
                let (old_start, old_count) = Self::parse_hunk_range(parts.next()?)?;
                let (new_start, new_count) = Self::parse_hunk_range(parts.next()?)?;
                saw_hunk = true;
                let new_in_test = new_count == 0 || new_start >= new_test_start;
                let old_in_test =
                    old_count == 0 || old_test_start.is_some_and(|ot| old_start >= ot);
                in_test_hunk = new_in_test && old_in_test;
                continue;
            }
            if !saw_hunk {
                continue;
            }
            if in_test_hunk {
                continue;
            }
            if (line.starts_with('+') && !line.starts_with("+++"))
                || (line.starts_with('-') && !line.starts_with("---"))
            {
                prod_lines = prod_lines.saturating_add(1);
            }
        }
        saw_hunk.then_some(prod_lines)
    }

    async fn collect_rust_per_file_prod_lines(
        &self,
        dir: &Path,
        head_sha: Option<&str>,
        base_sha: Option<&str>,
        dirty_count: u32,
    ) -> std::collections::BTreeMap<String, u32> {
        const MAX_FILES: usize = 32;
        const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;
        const DIFF_TIMEOUT: Duration = Duration::from_secs(3);
        let mut out = std::collections::BTreeMap::new();
        let diff_base = base_sha
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| head_sha.map(str::trim).filter(|s| !s.is_empty()));
        let Some(base_ref) = diff_base else {
            return out;
        };
        let mut rs_files = std::collections::BTreeSet::new();
        let diff_args: Vec<&str> = if dirty_count > 0 {
            vec!["--no-optional-locks", "diff", "--name-only", "-z", base_ref]
        } else {
            vec![
                "--no-optional-locks",
                "diff",
                "--name-only",
                "-z",
                base_ref,
                "HEAD",
            ]
        };
        if let Ok(raw) = self
            .run_git_raw_with_timeout(dir, &[], &diff_args, DIFF_TIMEOUT)
            .await
        {
            for p in raw.split('\0') {
                let norm = p.trim().replace('\\', "/");
                if norm.ends_with(".rs") && !norm.is_empty() {
                    rs_files.insert(norm);
                }
            }
        }
        for rel in rs_files.into_iter().take(MAX_FILES) {
            let full = dir.join(&rel);
            let Ok(meta) = std::fs::metadata(&full) else {
                continue;
            };
            if meta.len() > MAX_FILE_BYTES {
                continue;
            }
            let Ok(new_src) = std::fs::read_to_string(&full) else {
                continue;
            };
            let Some(new_test_start) = Self::compute_rust_trailing_cfg_test_start_line(&new_src)
            else {
                continue;
            };
            let spec_arg = format!("{base_ref}:{rel}");
            let old_test_start = self
                .run_git_raw_with_timeout(
                    dir,
                    &[],
                    &["--no-optional-locks", "show", &spec_arg],
                    DIFF_TIMEOUT,
                )
                .await
                .ok()
                .and_then(|old_src| Self::compute_rust_trailing_cfg_test_start_line(&old_src));
            let mut u0_args = vec!["--no-optional-locks", "diff", "-U0", base_ref];
            if dirty_count == 0 {
                u0_args.push("HEAD");
            }
            u0_args.push("--");
            u0_args.push(&rel);
            let Ok(u0_diff) = self
                .run_git_raw_with_timeout(dir, &[], &u0_args, DIFF_TIMEOUT)
                .await
            else {
                continue;
            };
            if let Some(prod_n) = Self::compute_rust_prod_changed_lines_from_u0_diff(
                &u0_diff,
                old_test_start,
                new_test_start,
            ) {
                out.insert(rel, prod_n);
            }
        }
        out
    }

    async fn collect_cargo_manifest_version_bump_only(
        &self,
        dir: &Path,
        head_sha: Option<&str>,
        base_sha: Option<&str>,
        dirty_count: u32,
    ) -> Option<bool> {
        const DIFF_TIMEOUT: Duration = Duration::from_secs(3);
        let is_cargo_manifest_file = |rel: &str| {
            let norm = rel.trim_end_matches('/').replace('\\', "/");
            if norm.is_empty() || is_internal_taskflow_runtime_path(&norm) {
                return false;
            }
            let lower = norm.to_ascii_lowercase();
            lower == "cargo.toml"
                || lower.ends_with("/cargo.toml")
                || lower == "cargo.lock"
                || lower.ends_with("/cargo.lock")
        };
        let is_cargo_lock_path = |rel: &str| {
            let lower = rel
                .trim_end_matches('/')
                .replace('\\', "/")
                .to_ascii_lowercase();
            lower == "cargo.lock" || lower.ends_with("/cargo.lock")
        };

        let mut dirty_cargo = std::collections::BTreeSet::new();
        let mut staged_cargo = std::collections::BTreeSet::new();
        if dirty_count > 0 {
            let Ok(raw_porcelain) = self
                .run_git_raw_with_timeout(
                    dir,
                    &[],
                    &[
                        "--no-optional-locks",
                        "status",
                        "--porcelain=v1",
                        "-uall",
                        "-z",
                    ],
                    DIFF_TIMEOUT,
                )
                .await
            else {
                return None;
            };
            let mut iter = raw_porcelain.split('\0');
            while let Some(rec) = iter.next() {
                if rec.len() < 4 || !rec.is_char_boundary(3) || rec.as_bytes()[2] != b' ' {
                    continue;
                }
                let status_xy = &rec[..2];
                let path = rec[3..].trim_end_matches('/').replace('\\', "/");
                let orig = if status_xy.starts_with('R') || status_xy.starts_with('C') {
                    iter.next()
                        .map(|p| p.trim_end_matches('/').replace('\\', "/"))
                } else {
                    None
                };
                if orig.as_deref().is_some_and(is_cargo_manifest_file) {
                    return Some(false);
                }
                if is_cargo_manifest_file(&path) {
                    let b = status_xy.as_bytes();
                    if b[0] == b'?'
                        || b[0] == b'D'
                        || b[1] == b'D'
                        || b[0] == b'R'
                        || b[0] == b'C'
                        || b[0] == b'U'
                        || b[1] == b'U'
                        || (b[0] == b'A' && b[1] == b'A')
                    {
                        return Some(false);
                    }
                    if b[0] != b' ' {
                        staged_cargo.insert(path.clone());
                    }
                    dirty_cargo.insert(path);
                }
            }
        }

        let Some(head) = head_sha else {
            return (!dirty_cargo.is_empty()).then_some(false);
        };

        let Some(raw_base) = base_sha.map(str::trim) else {
            // P1-02: Never fall back to HEAD~1 or HEAD when no review baseline exists.
            return (!dirty_cargo.is_empty()).then_some(false);
        };
        if raw_base.is_empty() {
            // Explicit empty baseline (unborn repo history): any Cargo manifest present is newly added.
            if !dirty_cargo.is_empty() {
                return Some(false);
            }
            if let Ok(raw_tree) = self
                .run_git_raw_with_timeout(
                    dir,
                    &[],
                    &[
                        "--no-optional-locks",
                        "ls-tree",
                        "-r",
                        "--name-only",
                        "-z",
                        head,
                    ],
                    DIFF_TIMEOUT,
                )
                .await
                && raw_tree.split('\0').any(is_cargo_manifest_file)
            {
                return Some(false);
            }
            return None;
        }
        let is_valid_hex =
            (7..=40).contains(&raw_base.len()) && raw_base.bytes().all(|b| b.is_ascii_hexdigit());
        if !is_valid_hex {
            return (!dirty_cargo.is_empty()).then_some(false);
        }
        let Ok(resolved_base) = self
            .run_git_with_timeout(
                dir,
                &[],
                &["rev-parse", "--verify", &format!("{raw_base}^{{commit}}")],
                DIFF_TIMEOUT,
            )
            .await
        else {
            return (!dirty_cargo.is_empty()).then_some(false);
        };
        let resolved_base = resolved_base.trim().to_string();
        if resolved_base.is_empty() {
            return (!dirty_cargo.is_empty()).then_some(false);
        }

        let mut committed_cargo = std::collections::BTreeSet::new();
        if !resolved_base.eq_ignore_ascii_case(head) {
            let range = format!("{resolved_base}..{head}");
            let Ok(raw_ns) = self
                .run_git_raw_with_timeout(
                    dir,
                    &[],
                    &["--no-optional-locks", "diff", "--name-status", "-z", &range],
                    DIFF_TIMEOUT,
                )
                .await
            else {
                return None;
            };
            let mut iter = raw_ns.split('\0');
            while let Some(status) = iter.next() {
                if status.is_empty() {
                    continue;
                }
                if status.starts_with('R') || status.starts_with('C') {
                    let p1 = iter.next().unwrap_or("");
                    let p2 = iter.next().unwrap_or("");
                    if is_cargo_manifest_file(p1) || is_cargo_manifest_file(p2) {
                        return Some(false);
                    }
                } else if let Some(p) = iter.next()
                    && is_cargo_manifest_file(p)
                {
                    if status != "M" {
                        return Some(false);
                    }
                    committed_cargo.insert(p.trim_end_matches('/').replace('\\', "/"));
                }
            }
        }

        let mut all_cargo = dirty_cargo;
        all_cargo.extend(committed_cargo);
        if all_cargo.is_empty() {
            return None;
        }

        let diff_base = resolved_base.as_str();
        for path in &all_cargo {
            let Ok(old_content) = self
                .run_git_raw_with_timeout(
                    dir,
                    &[],
                    &[
                        "--no-optional-locks",
                        "show",
                        &format!("{diff_base}:{path}"),
                    ],
                    DIFF_TIMEOUT,
                )
                .await
            else {
                return Some(false);
            };
            let new_content_opt = if dirty_count > 0 {
                tokio::fs::read_to_string(dir.join(path)).await.ok()
            } else {
                self.run_git_raw_with_timeout(
                    dir,
                    &[],
                    &["--no-optional-locks", "show", &format!("{head}:{path}")],
                    DIFF_TIMEOUT,
                )
                .await
                .ok()
            };
            let Some(new_content) = new_content_opt else {
                return Some(false);
            };

            if is_cargo_lock_path(path) {
                if !verify_cargo_lock_contents_internal_version_only(&old_content, &new_content) {
                    return Some(false);
                }
                if staged_cargo.contains(path) {
                    let Ok(idx_content) = self
                        .run_git_raw_with_timeout(
                            dir,
                            &[],
                            &["--no-optional-locks", "show", &format!(":{path}")],
                            DIFF_TIMEOUT,
                        )
                        .await
                    else {
                        return Some(false);
                    };
                    if idx_content != old_content
                        && !verify_cargo_lock_contents_internal_version_only(
                            &old_content,
                            &idx_content,
                        )
                    {
                        return Some(false);
                    }
                }
            } else {
                let diff_res = if dirty_count > 0 {
                    self.run_git_raw_with_timeout(
                        dir,
                        &[],
                        &[
                            "--no-optional-locks",
                            "diff",
                            "--no-ext-diff",
                            "-U0",
                            diff_base,
                            "--",
                            path,
                        ],
                        DIFF_TIMEOUT,
                    )
                    .await
                } else {
                    let range = format!("{diff_base}..{head}");
                    self.run_git_raw_with_timeout(
                        dir,
                        &[],
                        &[
                            "--no-optional-locks",
                            "diff",
                            "--no-ext-diff",
                            "-U0",
                            &range,
                            "--",
                            path,
                        ],
                        DIFF_TIMEOUT,
                    )
                    .await
                };
                let Ok(diff_text) = diff_res else {
                    return Some(false);
                };
                if diff_text.trim().is_empty()
                    || !verify_cargo_toml_diff_internal_version_only_with_old(
                        Some(&old_content),
                        &new_content,
                        &diff_text,
                    )
                {
                    return Some(false);
                }
                if staged_cargo.contains(path) {
                    let index_spec = format!(":{path}");
                    let Ok(idx_content) = self
                        .run_git_raw_with_timeout(
                            dir,
                            &[],
                            &["--no-optional-locks", "show", &index_spec],
                            DIFF_TIMEOUT,
                        )
                        .await
                    else {
                        return Some(false);
                    };
                    let Ok(idx_diff) = self
                        .run_git_raw_with_timeout(
                            dir,
                            &[],
                            &[
                                "--no-optional-locks",
                                "diff",
                                "--no-ext-diff",
                                "-U0",
                                diff_base,
                                "--cached",
                                "--",
                                path,
                            ],
                            DIFF_TIMEOUT,
                        )
                        .await
                    else {
                        return Some(false);
                    };
                    if !idx_diff.trim().is_empty()
                        && !verify_cargo_toml_diff_internal_version_only_with_old(
                            Some(&old_content),
                            &idx_content,
                            &idx_diff,
                        )
                    {
                        return Some(false);
                    }
                }
            }
        }
        Some(true)
    }

    pub async fn inspect_workspace_git_status(
        &self,
        req: &AgentWorkspaceGitStatusRequest,
    ) -> TaskFlowResult<WorkspaceGitStatusResponse> {
        let safe_ws_id = validate_workspace_id_segment(&req.workspace_id)?;

        let ws_fut = async {
            if req.scope.includes_workspace() {
                let ws_dir = self
                    .resolve_existing_workspace_dir(&safe_ws_id, req.work_dir.as_deref())
                    .unwrap_or_else(|_| self.workspace_dir(&safe_ws_id, req.work_dir.as_deref()));
                let opts = InspectRepoGitStatusOpts {
                    workspace_id: safe_ws_id.clone(),
                    scope: GitRepoScope::Workspace,
                    refresh_remote: req.refresh_remote,
                    force_refresh: req.force,
                    expected_branch: req.workspace_expected_branch.clone(),
                    fallback_base_ref: req.workspace_base_ref.clone(),
                    git_repo_url_for_auth: req.workspace_git_repo_url.clone(),
                    scoped_git_token: req.workspace_scoped_git_token.clone(),
                    include_diff_stat: req.include_diff_stat,
                    include_diff_patch: req.include_diff_patch,
                    base_sha: req
                        .workspace_base_sha
                        .clone()
                        .or_else(|| req.base_sha.clone()),
                };
                self.inspect_repo_git_status(&ws_dir, &opts).await
            } else {
                RepoGitStatus::disabled(GitRepoScope::Workspace)
            }
        };

        let data_enabled = req.process_data_store.as_ref().is_some_and(|p| p.enabled);
        let layout_mode = req
            .process_data_store
            .as_ref()
            .filter(|p| p.enabled)
            .map(|p| p.layout_mode)
            .unwrap_or_default();
        let data_fut = async {
            if !data_enabled || !req.scope.includes_data() {
                Ok::<(RepoGitStatus, Vec<NamedRepoGitStatus>), TaskFlowError>((
                    RepoGitStatus::disabled(GitRepoScope::Data),
                    Vec::new(),
                ))
            } else {
                let pds = req.process_data_store.as_ref().expect("checked enabled");
                if !pds.is_multi_repo() {
                    let st = match self
                        .resolve_existing_data_dir(&safe_ws_id, req.work_dir.as_deref())
                    {
                        Ok(data_dir) => {
                            let expected_branch = Some(Self::effective_data_branch(
                                pds,
                                req.data_expected_branch.as_deref(),
                            ));
                            let opts = InspectRepoGitStatusOpts {
                                workspace_id: safe_ws_id.clone(),
                                scope: GitRepoScope::Data,
                                refresh_remote: req.refresh_remote,
                                force_refresh: req.force,
                                expected_branch,
                                fallback_base_ref: Some(pds.base_ref.clone()),
                                git_repo_url_for_auth: Some(pds.git_repo_url.clone()),
                                scoped_git_token: resolved_pds_git_token(pds).map(str::to_string),
                                include_diff_stat: req.include_diff_stat
                                    && pds.sync_policy != DataRepoSyncPolicy::ReadOnlyPull,
                                include_diff_patch: req.include_diff_patch
                                    && pds.sync_policy != DataRepoSyncPolicy::ReadOnlyPull,
                                base_sha: req
                                    .data_base_sha
                                    .clone()
                                    .or_else(|| req.base_sha.clone()),
                            };
                            self.inspect_repo_git_status(&data_dir, &opts).await
                        }
                        Err(_) => RepoGitStatus {
                            scope: GitRepoScope::Data,
                            enabled: true,
                            is_git_repo: false,
                            source: GitStatusSource::AgentLive,
                            local_path: None,
                            branch: Some(Self::effective_data_branch(
                                pds,
                                req.data_expected_branch.as_deref(),
                            )),
                            detached_head: false,
                            head_sha: None,
                            has_uncommitted_changes: false,
                            dirty_count: 0,
                            staged_count: 0,
                            unstaged_count: 0,
                            untracked_count: 0,
                            conflicted_count: 0,
                            filtered_runtime_count: 0,
                            dirty_sample: Vec::new(),
                            has_remote: !pds.git_repo_url.trim().is_empty(),
                            remote_name: None,
                            remote_url: Some(sanitize_git_url_for_display(&pds.git_repo_url)),
                            remote_ref: None,
                            remote_sha: None,
                            sync_state: GitRemoteSyncState::Unknown,
                            ahead_count: None,
                            behind_count: None,
                            remote_checked_live: false,
                            remote_checked_at: None,
                            diff_stat_summary: None,
                            diff_patch_preview: None,
                            dirty_fingerprint: None,
                            cargo_manifest_version_bump_only: None,
                            per_file_prod_lines: Default::default(),
                            error: Some("中间数据目录尚未在节点检出".to_string()),
                        },
                    };
                    return Ok((st, Vec::new()));
                }

                let target_filter = req
                    .repo_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let enabled_repos = pds.effective_repos();
                let selected_repos: Vec<DataRepoConfig> = if let Some(tid) = target_filter {
                    let found = enabled_repos
                        .into_iter()
                        .find(|r| r.repo_id.eq_ignore_ascii_case(tid))
                        .ok_or_else(|| {
                            TaskFlowError::NotFound(format!(
                                "repository '{tid}' not found in process_data_store"
                            ))
                        })?;
                    vec![found]
                } else {
                    enabled_repos
                };

                let container_dir = self
                    .resolve_existing_data_dir(&safe_ws_id, req.work_dir.as_deref())
                    .ok();
                let mut named_statuses = Vec::with_capacity(selected_repos.len());
                for (idx, repo) in selected_repos.iter().enumerate() {
                    let mount = repo.effective_mount_path();
                    let sub_dir = container_dir.as_ref().and_then(|c| {
                        Self::resolve_safe_subrepo_dir(
                            c,
                            &mount,
                            &format!("process_data_store.repos[{idx}]"),
                        )
                        .ok()
                        .map(|(_, p)| p)
                    });
                    let base_sha = req
                        .data_base_shas
                        .get(&repo.repo_id)
                        .cloned()
                        .or_else(|| {
                            req.data_base_shas
                                .iter()
                                .find(|(k, _)| k.eq_ignore_ascii_case(&repo.repo_id))
                                .map(|(_, v)| v.clone())
                        })
                        .or_else(|| {
                            (repo.role == DataRepoRole::Primary)
                                .then(|| req.data_base_sha.clone().or_else(|| req.base_sha.clone()))
                                .flatten()
                        });
                    let is_read_only = repo.sync_policy == DataRepoSyncPolicy::ReadOnlyPull;
                    let resolved_repo_tok = repo
                        .credential_ref
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty() && !s.starts_with("cred:"))
                        .map(str::to_string);
                    let status = match sub_dir {
                        Some(ref sdir) if sdir.is_dir() => {
                            let want_diff_now = req.include_diff_stat
                                && !is_read_only
                                && (base_sha.is_some() || req.data_base_shas.is_empty());
                            let opts = InspectRepoGitStatusOpts {
                                workspace_id: safe_ws_id.clone(),
                                scope: GitRepoScope::Data,
                                refresh_remote: req.refresh_remote,
                                force_refresh: req.force,
                                expected_branch: repo.effective_branch(),
                                fallback_base_ref: Some(repo.base_ref.clone()),
                                git_repo_url_for_auth: Some(repo.git_repo_url.clone()),
                                scoped_git_token: resolved_repo_tok.clone(),
                                include_diff_stat: want_diff_now,
                                include_diff_patch: req.include_diff_patch && want_diff_now,
                                base_sha: base_sha.clone(),
                            };
                            let mut st = self
                                .inspect_repo_git_status_for_repo(sdir, &opts, Some(&repo.repo_id))
                                .await;
                            // If caller supplied `data_base_shas` omitting this repo, only gather diff_stat
                            // if this repo actually has local uncommitted changes (never fall back to `git show HEAD`).
                            if req.include_diff_stat
                                && !is_read_only
                                && !want_diff_now
                                && (st.dirty_count > 0 || st.has_uncommitted_changes)
                            {
                                let diff_opts = InspectRepoGitStatusOpts {
                                    refresh_remote: false,
                                    force_refresh: false,
                                    include_diff_stat: true,
                                    include_diff_patch: req.include_diff_patch,
                                    ..opts
                                };
                                let refreshed_diff_st = self
                                    .inspect_repo_git_status_for_repo(
                                        sdir,
                                        &diff_opts,
                                        Some(&repo.repo_id),
                                    )
                                    .await;
                                st.diff_stat_summary = refreshed_diff_st.diff_stat_summary;
                                st.diff_patch_preview = refreshed_diff_st.diff_patch_preview;
                                st.cargo_manifest_version_bump_only =
                                    refreshed_diff_st.cargo_manifest_version_bump_only;
                                st.per_file_prod_lines = refreshed_diff_st.per_file_prod_lines;
                            }
                            st
                        }
                        _ => RepoGitStatus {
                            scope: GitRepoScope::Data,
                            enabled: true,
                            is_git_repo: false,
                            source: GitStatusSource::AgentLive,
                            local_path: sub_dir
                                .map(|p| normalize_workspace_path(p).to_string_lossy().to_string()),
                            branch: repo.effective_branch(),
                            detached_head: false,
                            head_sha: None,
                            has_uncommitted_changes: false,
                            dirty_count: 0,
                            staged_count: 0,
                            unstaged_count: 0,
                            untracked_count: 0,
                            conflicted_count: 0,
                            filtered_runtime_count: 0,
                            dirty_sample: Vec::new(),
                            has_remote: !repo.git_repo_url.trim().is_empty(),
                            remote_name: None,
                            remote_url: Some(sanitize_git_url_for_display(&repo.git_repo_url)),
                            remote_ref: None,
                            remote_sha: None,
                            sync_state: GitRemoteSyncState::Unknown,
                            ahead_count: None,
                            behind_count: None,
                            remote_checked_live: false,
                            remote_checked_at: None,
                            diff_stat_summary: None,
                            diff_patch_preview: None,
                            dirty_fingerprint: None,
                            cargo_manifest_version_bump_only: None,
                            per_file_prod_lines: Default::default(),
                            error: Some("子仓库尚未在节点检出".to_string()),
                        },
                    };
                    named_statuses.push(NamedRepoGitStatus {
                        repo_id: repo.repo_id.clone(),
                        display_name: repo.display_name.clone(),
                        mount_path: mount,
                        role: repo.role,
                        sync_policy: repo.sync_policy,
                        enabled: repo.enabled,
                        status,
                    });
                }

                let mut agg_status = named_statuses
                    .iter()
                    .find(|n| n.role == DataRepoRole::Primary)
                    .or_else(|| named_statuses.first())
                    .map(|n| n.status.clone())
                    .unwrap_or_else(|| RepoGitStatus::disabled(GitRepoScope::Data));
                let diff_sections: Vec<String> = named_statuses
                    .iter()
                    .filter(|nr| nr.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
                    .filter_map(|nr| {
                        nr.status
                            .diff_stat_summary
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(|stat| format!("=== [{}] diff ===\n{}", nr.repo_id, stat))
                    })
                    .collect();
                agg_status.diff_stat_summary = if diff_sections.is_empty() {
                    None
                } else {
                    Some(Self::truncate_utf8_bytes_with_suffix(
                        &diff_sections.join("\n\n"),
                        4096,
                        "\n... [truncated to 4096B budget]",
                    ))
                };
                agg_status.dirty_count = named_statuses
                    .iter()
                    .filter(|nr| nr.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
                    .map(|nr| nr.status.dirty_count)
                    .sum();
                agg_status.has_uncommitted_changes = agg_status.dirty_count > 0;
                // Aggregate dirty_fingerprint across ALL writable sub-repos sorted by repo_id;
                // fail closed (None) if any writable repo failed fingerprint collection.
                let mut writable_repos: Vec<&NamedRepoGitStatus> = named_statuses
                    .iter()
                    .filter(|nr| nr.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
                    .collect();
                writable_repos.sort_by(|a, b| a.repo_id.cmp(&b.repo_id));
                if writable_repos
                    .iter()
                    .any(|nr| nr.status.dirty_fingerprint.is_none())
                {
                    agg_status.dirty_fingerprint = None;
                } else if !writable_repos.is_empty() {
                    let mut fp_hasher = Sha256::new();
                    for nr in writable_repos {
                        fp_hasher.update(nr.repo_id.as_bytes());
                        fp_hasher.update(b"\t");
                        fp_hasher.update(nr.status.head_sha.as_deref().unwrap_or("").as_bytes());
                        fp_hasher.update(b"\t");
                        fp_hasher.update(
                            nr.status
                                .dirty_fingerprint
                                .as_deref()
                                .unwrap_or("")
                                .as_bytes(),
                        );
                        fp_hasher.update(b"\n");
                    }
                    let digest = fp_hasher.finalize();
                    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
                    agg_status.dirty_fingerprint = Some(format!("sha256:{hex}"));
                }
                // P2-05: Aggregate cargo_manifest_version_bump_only across all writable sub-repos.
                let writable_flags: Vec<Option<bool>> = named_statuses
                    .iter()
                    .filter(|nr| nr.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
                    .map(|nr| nr.status.cargo_manifest_version_bump_only)
                    .collect();
                agg_status.cargo_manifest_version_bump_only =
                    if writable_flags.contains(&Some(false)) {
                        Some(false)
                    } else if writable_flags.contains(&Some(true)) {
                        Some(true)
                    } else {
                        None
                    };
                Ok((agg_status, named_statuses))
            }
        };

        let (workspace_repo, data_res) = tokio::join!(ws_fut, data_fut);
        let (data_repo, data_repos) = data_res?;

        Ok(WorkspaceGitStatusResponse {
            workspace_id: safe_ws_id,
            node_id: None,
            checked_at: Utc::now().to_rfc3339(),
            workspace_repo,
            data_repo,
            layout_mode,
            data_repos,
        })
    }

    pub async fn list_workspace_git_diff_files(
        &self,
        req: &AgentWorkspaceGitDiffFilesRequest,
    ) -> TaskFlowResult<WorkspaceGitDiffFilesResponse> {
        let safe_ws_id = validate_workspace_id_segment(&req.workspace_id)?;
        let (target_opt, repo_id_out, mount_path_out, expected_branch, fallback_base_ref) = self
            .resolve_git_diff_target(
                &safe_ws_id,
                req.work_dir.as_deref(),
                req.scope,
                req.repo_id.as_deref(),
                req.process_data_store.as_ref(),
                req.workspace_expected_branch.as_deref(),
                req.workspace_base_ref.as_deref(),
                req.data_expected_branch.as_deref(),
            )?;

        let empty_resp =
            |reason: String,
             branch: Option<String>,
             head_sha: Option<String>,
             remote_ref: Option<String>,
             has_parent: bool| WorkspaceGitDiffFilesResponse {
                workspace_id: safe_ws_id.clone(),
                scope: req.scope,
                repo_id: repo_id_out.clone(),
                mount_path: mount_path_out.clone(),
                mode: req.mode,
                branch,
                head_sha,
                base_ref: None,
                base_sha: None,
                target_label: match req.mode {
                    GitDiffCompareMode::WorkingTree | GitDiffCompareMode::Unpushed => {
                        "工作树 (含未提交)".to_string()
                    }
                    GitDiffCompareMode::LastCommit => "HEAD (最近提交)".to_string(),
                },
                has_remote_ref: remote_ref.is_some(),
                remote_ref,
                has_parent_commit: has_parent,
                total_files: 0,
                total_additions: 0,
                total_deletions: 0,
                truncated_files: false,
                unavailable_reason: Some(reason),
                files: Vec::new(),
            };

        let dir = match target_opt {
            Ok(d) => d,
            Err(msg) => return Ok(empty_resp(msg, None, None, None, false)),
        };

        if !self.is_strict_git_repo_root(&dir).await {
            return Ok(empty_resp(
                "当前目录不是独立 Git 仓库，暂不支持差异比对".to_string(),
                None,
                None,
                None,
                false,
            ));
        }

        let meta = self
            .inspect_repo_diff_meta(
                &dir,
                expected_branch.as_deref(),
                fallback_base_ref.as_deref(),
            )
            .await;

        let (base_spec, base_ref_label, base_sha_out, target_label, include_worktree) = match req
            .mode
        {
            GitDiffCompareMode::WorkingTree => {
                if let Some(ref h) = meta.head_sha {
                    (
                        "HEAD".to_string(),
                        Some("HEAD".to_string()),
                        Some(h.clone()),
                        "工作树 (含未提交)",
                        true,
                    )
                } else {
                    (
                        GIT_EMPTY_TREE_SHA.to_string(),
                        Some("(empty tree)".to_string()),
                        Some(GIT_EMPTY_TREE_SHA.to_string()),
                        "工作树 (含未提交)",
                        true,
                    )
                }
            }
            GitDiffCompareMode::Unpushed => {
                let Some(ref rref) = meta.remote_ref else {
                    let has_parent_commit = meta.head_sha.is_some();
                    return Ok(empty_resp(
                        "当前分支尚未关联远端追踪分支，暂无法按远端基线比对；可切换为「本地未提交」或「最近一次提交」".to_string(),
                        meta.branch,
                        meta.head_sha,
                        None,
                        has_parent_commit,
                    ));
                };
                (
                    format!("refs/remotes/{rref}"),
                    Some(rref.clone()),
                    meta.remote_sha.clone(),
                    "工作树 (含未提交)",
                    true,
                )
            }
            GitDiffCompareMode::LastCommit => {
                if meta.head_sha.is_none() {
                    return Ok(empty_resp(
                        "当前仓库尚无历史提交记录".to_string(),
                        meta.branch,
                        None,
                        meta.remote_ref,
                        false,
                    ));
                }
                let parent = meta
                    .parent_sha
                    .clone()
                    .unwrap_or_else(|| GIT_EMPTY_TREE_SHA.to_string());
                let label = if meta.parent_sha.is_some() {
                    "HEAD^".to_string()
                } else {
                    "(empty tree)".to_string()
                };
                (
                    parent.clone(),
                    Some(label),
                    Some(parent),
                    "HEAD (最近提交)",
                    false,
                )
            }
        };

        let mut porcelain_map: BTreeMap<String, PorcelainDiffEntry> = BTreeMap::new();
        if include_worktree {
            let raw_status = self
                .run_git_raw_with_timeout(
                    &dir,
                    &[],
                    &[
                        "--no-optional-locks",
                        "status",
                        "--porcelain=v1",
                        "-uall",
                        "-z",
                    ],
                    GIT_DIFF_TIMEOUT,
                )
                .await?;
            porcelain_map = parse_porcelain_diff_entries(&raw_status, req.scope);
        }

        let numstat_args: Vec<&str> = if include_worktree {
            vec![
                "--no-optional-locks",
                "diff",
                "--numstat",
                "-z",
                "--find-renames",
                base_spec.as_str(),
                "--",
                ".",
            ]
        } else {
            vec![
                "--no-optional-locks",
                "diff",
                "--numstat",
                "-z",
                "--find-renames",
                base_spec.as_str(),
                "HEAD",
                "--",
                ".",
            ]
        };
        let name_status_args: Vec<&str> = if include_worktree {
            vec![
                "--no-optional-locks",
                "diff",
                "--name-status",
                "-z",
                "--find-renames",
                base_spec.as_str(),
                "--",
                ".",
            ]
        } else {
            vec![
                "--no-optional-locks",
                "diff",
                "--name-status",
                "-z",
                "--find-renames",
                base_spec.as_str(),
                "HEAD",
                "--",
                ".",
            ]
        };

        let numstat_raw = self
            .run_git_raw_with_timeout(&dir, &[], &numstat_args, GIT_DIFF_TIMEOUT)
            .await?;
        let name_status_raw = self
            .run_git_raw_with_timeout(&dir, &[], &name_status_args, GIT_DIFF_TIMEOUT)
            .await?;

        let mut merged: BTreeMap<String, GitDiffFileSummary> = BTreeMap::new();
        for (status, old_path, path) in parse_git_name_status_z(&name_status_raw) {
            if is_git_diff_hidden_path(req.scope, &path)
                || old_path
                    .as_deref()
                    .is_some_and(|op| is_git_diff_hidden_path(req.scope, op))
            {
                continue;
            }
            let p_entry = porcelain_map.get(&path);
            merged.insert(
                path.clone(),
                GitDiffFileSummary {
                    path,
                    old_path,
                    status: if p_entry.is_some_and(|p| p.conflicted) {
                        GitDiffFileStatus::Conflicted
                    } else {
                        status
                    },
                    porcelain_code: p_entry.map(|p| p.code.clone()),
                    staged: p_entry.is_some_and(|p| p.staged),
                    unstaged: p_entry.is_some_and(|p| p.unstaged),
                    is_binary: false,
                    additions: 0,
                    deletions: 0,
                    repo_id: repo_id_out.clone(),
                },
            );
        }

        for (old_path, path, adds, dels, is_binary) in parse_git_numstat_z(&numstat_raw) {
            if is_git_diff_hidden_path(req.scope, &path)
                || old_path
                    .as_deref()
                    .is_some_and(|op| is_git_diff_hidden_path(req.scope, op))
            {
                continue;
            }
            let entry = merged.entry(path.clone()).or_insert_with(|| {
                let p_entry = porcelain_map.get(&path);
                GitDiffFileSummary {
                    path: path.clone(),
                    old_path: old_path.clone(),
                    status: if p_entry.is_some_and(|p| p.conflicted) {
                        GitDiffFileStatus::Conflicted
                    } else if old_path.is_some() {
                        GitDiffFileStatus::Renamed
                    } else {
                        GitDiffFileStatus::Modified
                    },
                    porcelain_code: p_entry.map(|p| p.code.clone()),
                    staged: p_entry.is_some_and(|p| p.staged),
                    unstaged: p_entry.is_some_and(|p| p.unstaged),
                    is_binary: false,
                    additions: 0,
                    deletions: 0,
                    repo_id: repo_id_out.clone(),
                }
            });
            if entry.old_path.is_none() && old_path.is_some() {
                entry.old_path = old_path;
            }
            entry.is_binary = is_binary;
            entry.additions = adds;
            entry.deletions = dels;
        }

        if include_worktree {
            let mut untracked_stat_budget = 100usize;
            for (path, p_entry) in &porcelain_map {
                if !p_entry.untracked {
                    continue;
                }
                if is_git_diff_hidden_path(req.scope, path) {
                    continue;
                }
                let mut is_binary = false;
                let mut additions = 0u32;
                if untracked_stat_budget > 0 {
                    let Ok((_clean, safe_path)) = self.resolve_safe_file_path(&dir, path) else {
                        continue;
                    };
                    if self.is_diff_blocked_secret_path(
                        req.scope,
                        &safe_ws_id,
                        req.work_dir.as_deref(),
                        &safe_path,
                    ) {
                        continue;
                    }
                    untracked_stat_budget -= 1;
                    let (bin, lines) = sniff_untracked_file_diff_stats(&safe_path);
                    is_binary = bin;
                    additions = lines;
                } else if let Ok((_clean, safe_path)) = self.resolve_safe_file_path(&dir, path) {
                    if self.is_diff_blocked_secret_path(
                        req.scope,
                        &safe_ws_id,
                        req.work_dir.as_deref(),
                        &safe_path,
                    ) {
                        continue;
                    }
                } else {
                    continue;
                }
                if req.mode == GitDiffCompareMode::Unpushed
                    && let Some(existing) = merged.get_mut(path)
                    && existing.status == GitDiffFileStatus::Deleted
                {
                    existing.status = GitDiffFileStatus::Modified;
                    existing.porcelain_code = Some(p_entry.code.clone());
                    existing.unstaged = true;
                    existing.is_binary |= is_binary;
                    existing.additions = additions;
                    continue;
                }
                merged
                    .entry(path.clone())
                    .or_insert_with(|| GitDiffFileSummary {
                        path: path.clone(),
                        old_path: None,
                        status: GitDiffFileStatus::Untracked,
                        porcelain_code: Some(p_entry.code.clone()),
                        staged: false,
                        unstaged: true,
                        is_binary,
                        additions,
                        deletions: 0,
                        repo_id: repo_id_out.clone(),
                    });
            }
        }

        let mut all_files: Vec<GitDiffFileSummary> = merged.into_values().collect();
        all_files.sort_by(|a, b| a.path.cmp(&b.path));
        let total_files = all_files.len() as u32;
        let total_additions = all_files
            .iter()
            .fold(0u32, |acc, f| acc.saturating_add(f.additions));
        let total_deletions = all_files
            .iter()
            .fold(0u32, |acc, f| acc.saturating_add(f.deletions));
        let truncated_files = all_files.len() > MAX_GIT_DIFF_FILES;
        if truncated_files {
            all_files.truncate(MAX_GIT_DIFF_FILES);
        }

        let has_parent_commit = meta.head_sha.is_some();
        Ok(WorkspaceGitDiffFilesResponse {
            workspace_id: safe_ws_id,
            scope: req.scope,
            repo_id: repo_id_out,
            mount_path: mount_path_out,
            mode: req.mode,
            branch: meta.branch,
            head_sha: meta.head_sha,
            base_ref: base_ref_label,
            base_sha: base_sha_out,
            target_label: target_label.to_string(),
            has_remote_ref: meta.remote_ref.is_some(),
            remote_ref: meta.remote_ref,
            has_parent_commit,
            total_files,
            total_additions,
            total_deletions,
            truncated_files,
            unavailable_reason: None,
            files: all_files,
        })
    }

    pub async fn get_workspace_git_diff_file(
        &self,
        req: &AgentWorkspaceGitDiffFileRequest,
    ) -> TaskFlowResult<WorkspaceGitDiffFileResponse> {
        let safe_ws_id = validate_workspace_id_segment(&req.workspace_id)?;
        let (target_opt, repo_id_out, mount_path_out, expected_branch, fallback_base_ref) = self
            .resolve_git_diff_target(
                &safe_ws_id,
                req.work_dir.as_deref(),
                req.scope,
                req.repo_id.as_deref(),
                req.process_data_store.as_ref(),
                req.workspace_expected_branch.as_deref(),
                req.workspace_base_ref.as_deref(),
                req.data_expected_branch.as_deref(),
            )?;

        let dir = match target_opt {
            Ok(d) => d,
            Err(msg) => return Err(TaskFlowError::Conflict(msg)),
        };

        let clean_path = normalize_and_validate_workspace_file_path(&req.path)
            .map_err(TaskFlowError::InvalidRequest)?;
        let clean_old_path = match req
            .old_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(op) => {
                let norm = normalize_and_validate_workspace_file_path(op)
                    .map_err(TaskFlowError::InvalidRequest)?;
                (norm != clean_path).then_some(norm)
            }
            None => None,
        };

        if is_git_diff_hidden_path(req.scope, &clean_path)
            || clean_old_path
                .as_deref()
                .is_some_and(|op| is_git_diff_hidden_path(req.scope, op))
        {
            return Err(TaskFlowError::InvalidRequest(
                "access to internal or runtime path diff is forbidden".to_string(),
            ));
        }

        if req.scope == GitRepoScope::Workspace {
            let candidate = dir.join(&clean_path);
            if self.is_diff_blocked_secret_path(
                req.scope,
                &safe_ws_id,
                req.work_dir.as_deref(),
                &candidate,
            ) {
                return Err(TaskFlowError::InvalidRequest(
                    "access to runtime SSH private key or secret file is forbidden".to_string(),
                ));
            }
            if let Some(ref op) = clean_old_path {
                let old_candidate = dir.join(op);
                if self.is_diff_blocked_secret_path(
                    req.scope,
                    &safe_ws_id,
                    req.work_dir.as_deref(),
                    &old_candidate,
                ) {
                    return Err(TaskFlowError::InvalidRequest(
                        "access to runtime SSH private key or secret file is forbidden".to_string(),
                    ));
                }
            }
        }

        if !self.is_strict_git_repo_root(&dir).await {
            return Err(TaskFlowError::Conflict(
                "当前目录不是独立 Git 仓库，暂不支持差异比对".to_string(),
            ));
        }

        if tokio::fs::symlink_metadata(dir.join(&clean_path))
            .await
            .is_ok_and(|m| m.file_type().is_dir())
            || clean_old_path.as_deref().is_some_and(|op| {
                std::fs::symlink_metadata(dir.join(op)).is_ok_and(|m| m.file_type().is_dir())
            })
        {
            return Err(TaskFlowError::InvalidRequest(
                "git diff path must refer to a regular file, not a directory".to_string(),
            ));
        }

        let context_lines = req
            .context_lines
            .unwrap_or(DEFAULT_GIT_DIFF_CONTEXT_LINES)
            .clamp(0, 20);
        let max_bytes = req
            .max_bytes
            .map(|v| (v as usize).clamp(4096, MAX_GIT_DIFF_MAX_BYTES))
            .unwrap_or(DEFAULT_GIT_DIFF_MAX_BYTES);

        let meta = self
            .inspect_repo_diff_meta(
                &dir,
                expected_branch.as_deref(),
                fallback_base_ref.as_deref(),
            )
            .await;

        let (base_spec, base_ref_label, base_sha_out, include_worktree) = match req.mode {
            GitDiffCompareMode::WorkingTree => {
                if let Some(ref h) = meta.head_sha {
                    (
                        "HEAD".to_string(),
                        Some("HEAD".to_string()),
                        Some(h.clone()),
                        true,
                    )
                } else {
                    (
                        GIT_EMPTY_TREE_SHA.to_string(),
                        Some("(empty tree)".to_string()),
                        Some(GIT_EMPTY_TREE_SHA.to_string()),
                        true,
                    )
                }
            }
            GitDiffCompareMode::Unpushed => {
                let Some(ref rref) = meta.remote_ref else {
                    return Err(TaskFlowError::Conflict(
                        "当前分支尚未关联远端追踪分支，暂无法按远端基线比对".to_string(),
                    ));
                };
                (
                    format!("refs/remotes/{rref}"),
                    Some(rref.clone()),
                    meta.remote_sha.clone(),
                    true,
                )
            }
            GitDiffCompareMode::LastCommit => {
                if meta.head_sha.is_none() {
                    return Err(TaskFlowError::Conflict(
                        "当前仓库尚无历史提交记录".to_string(),
                    ));
                }
                let parent = meta
                    .parent_sha
                    .clone()
                    .unwrap_or_else(|| GIT_EMPTY_TREE_SHA.to_string());
                let label = if meta.parent_sha.is_some() {
                    "HEAD^".to_string()
                } else {
                    "(empty tree)".to_string()
                };
                (parent.clone(), Some(label), Some(parent), false)
            }
        };

        let p_entry = if include_worktree {
            self.run_git_raw_with_timeout(
                &dir,
                &[],
                &[
                    "--literal-pathspecs",
                    "--no-optional-locks",
                    "status",
                    "--porcelain=v1",
                    "-uall",
                    "-z",
                    "--",
                    clean_path.as_str(),
                ],
                GIT_DIFF_TIMEOUT,
            )
            .await
            .ok()
            .and_then(|raw| parse_porcelain_diff_entries(&raw, req.scope).remove(&clean_path))
        } else {
            None
        };

        let eff_redactor = self.workspace_redactor(&safe_ws_id);
        let trunc_suffix = format!("\n... [diff output truncated at {} KiB]", max_bytes / 1024);

        // Handle untracked file by reading safely and synthesizing unified diff.
        // In Unpushed mode, if the same path still exists on the remote base commit
        // (delete-then-recreate), diff against that remote base blob instead of /dev/null.
        if p_entry.as_ref().is_some_and(|p| p.untracked) {
            let (_c, safe_path) = self.resolve_safe_file_path(&dir, &clean_path)?;
            if self.is_diff_blocked_secret_path(
                req.scope,
                &safe_ws_id,
                req.work_dir.as_deref(),
                &safe_path,
            ) {
                return Err(TaskFlowError::InvalidRequest(
                    "access to runtime SSH private key or secret file is forbidden".to_string(),
                ));
            }
            if req.mode == GitDiffCompareMode::Unpushed {
                let ls_tree = self
                    .run_git_raw_with_timeout(
                        &dir,
                        &[],
                        &[
                            "--literal-pathspecs",
                            "--no-optional-locks",
                            "ls-tree",
                            "-z",
                            base_spec.as_str(),
                            "--",
                            clean_path.as_str(),
                        ],
                        GIT_DIFF_TIMEOUT,
                    )
                    .await?;
                if ls_tree.starts_with("100644 blob ") || ls_tree.starts_with("100755 blob ") {
                    let local_file_size = fs::metadata(&safe_path).map(|m| m.len()).unwrap_or(0);
                    let mut local_sniff = Vec::with_capacity(8192);
                    if let Ok(mut f) = fs::File::open(&safe_path) {
                        let _ = f.by_ref().take(8192).read_to_end(&mut local_sniff);
                    }
                    if detect_is_binary(&clean_path, &local_sniff) {
                        return Ok(WorkspaceGitDiffFileResponse {
                            workspace_id: safe_ws_id,
                            scope: req.scope,
                            repo_id: repo_id_out,
                            mount_path: mount_path_out,
                            mode: req.mode,
                            path: clean_path,
                            old_path: None,
                            status: GitDiffFileStatus::Modified,
                            porcelain_code: p_entry.map(|p| p.code),
                            base_ref: base_ref_label,
                            base_sha: base_sha_out,
                            head_sha: meta.head_sha,
                            is_binary: true,
                            additions: 0,
                            deletions: 0,
                            truncated: false,
                            patch_bytes: 0,
                            patch: String::new(),
                            notice: Some("二进制文件不支持文本逐行差异比对".to_string()),
                        });
                    }
                    let show_spec = format!("{base_spec}:{clean_path}");
                    let size_out = tokio::time::timeout(
                        GIT_DIFF_TIMEOUT,
                        build_tokio_git_command(&dir)
                            .await
                            .args(["--no-optional-locks", "cat-file", "-s", show_spec.as_str()])
                            .stdin(std::process::Stdio::null())
                            .output(),
                    )
                    .await
                    .map_err(|_| {
                        TaskFlowError::GitSyncFailed(format!(
                            "git cat-file -s timed out for '{clean_path}'"
                        ))
                    })?
                    .map_err(|e| {
                        TaskFlowError::GitSyncFailed(format!("git cat-file -s failed: {e}"))
                    })?;
                    if !size_out.status.success() {
                        let stderr = String::from_utf8_lossy(&size_out.stderr);
                        return Err(TaskFlowError::GitSyncFailed(format!(
                            "git cat-file -s failed for '{show_spec}': {}",
                            stderr.trim()
                        )));
                    }
                    let base_blob_size = String::from_utf8_lossy(&size_out.stdout)
                        .trim()
                        .parse::<u64>()
                        .map_err(|e| {
                            TaskFlowError::GitSyncFailed(format!(
                                "invalid git cat-file -s output for '{show_spec}': {e}"
                            ))
                        })?;
                    if base_blob_size > MAX_GIT_NO_INDEX_BLOB_BYTES
                        || local_file_size > MAX_GIT_NO_INDEX_BLOB_BYTES
                    {
                        return Ok(WorkspaceGitDiffFileResponse {
                            workspace_id: safe_ws_id,
                            scope: req.scope,
                            repo_id: repo_id_out,
                            mount_path: mount_path_out,
                            mode: req.mode,
                            path: clean_path,
                            old_path: None,
                            status: GitDiffFileStatus::Modified,
                            porcelain_code: p_entry.map(|p| p.code),
                            base_ref: base_ref_label,
                            base_sha: base_sha_out,
                            head_sha: meta.head_sha,
                            is_binary: false,
                            additions: 0,
                            deletions: 0,
                            truncated: true,
                            patch_bytes: 0,
                            patch: String::new(),
                            notice: Some(format!(
                                "文件体积超过 {} MiB 文本比对上限，已跳过逐行差异计算",
                                MAX_GIT_NO_INDEX_BLOB_BYTES / (1024 * 1024)
                            )),
                        });
                    }
                    let base_out = tokio::time::timeout(
                        GIT_DIFF_TIMEOUT,
                        build_tokio_git_command(&dir)
                            .await
                            .args(["--no-optional-locks", "show", show_spec.as_str()])
                            .stdin(std::process::Stdio::null())
                            .output(),
                    )
                    .await
                    .map_err(|_| {
                        TaskFlowError::GitSyncFailed(format!(
                            "git show timed out for '{clean_path}'"
                        ))
                    })?
                    .map_err(|e| TaskFlowError::GitSyncFailed(format!("git show failed: {e}")))?;
                    if !base_out.status.success() {
                        let stderr = String::from_utf8_lossy(&base_out.stderr);
                        return Err(TaskFlowError::GitSyncFailed(format!(
                            "git show failed for '{show_spec}': {}",
                            stderr.trim()
                        )));
                    }
                    let base_bytes = base_out.stdout;
                    if detect_is_binary(&clean_path, &base_bytes[..base_bytes.len().min(8192)]) {
                        return Ok(WorkspaceGitDiffFileResponse {
                            workspace_id: safe_ws_id,
                            scope: req.scope,
                            repo_id: repo_id_out,
                            mount_path: mount_path_out,
                            mode: req.mode,
                            path: clean_path,
                            old_path: None,
                            status: GitDiffFileStatus::Modified,
                            porcelain_code: p_entry.map(|p| p.code),
                            base_ref: base_ref_label,
                            base_sha: base_sha_out,
                            head_sha: meta.head_sha,
                            is_binary: true,
                            additions: 0,
                            deletions: 0,
                            truncated: false,
                            patch_bytes: 0,
                            patch: String::new(),
                            notice: Some("二进制文件不支持文本逐行差异比对".to_string()),
                        });
                    }
                    struct TempDiffBaseGuard(PathBuf);
                    impl Drop for TempDiffBaseGuard {
                        fn drop(&mut self) {
                            let _ = fs::remove_file(&self.0);
                        }
                    }
                    let tmp_base_path = std::env::temp_dir()
                        .join(format!("taskflow-diff-base-{}.tmp", uuid::Uuid::new_v4()));
                    {
                        use std::io::Write as _;
                        let mut opts = fs::OpenOptions::new();
                        opts.write(true).create_new(true);
                        #[cfg(unix)]
                        {
                            use std::os::unix::fs::OpenOptionsExt as _;
                            opts.mode(0o600);
                        }
                        let mut tmp_file = opts.open(&tmp_base_path).map_err(|e| {
                            TaskFlowError::Internal(format!("create temp base file failed: {e}"))
                        })?;
                        tmp_file.write_all(&base_bytes).map_err(|e| {
                            let _ = fs::remove_file(&tmp_base_path);
                            TaskFlowError::Internal(format!("write temp base file failed: {e}"))
                        })?;
                        tmp_file.flush().map_err(|e| {
                            let _ = fs::remove_file(&tmp_base_path);
                            TaskFlowError::Internal(format!("flush temp base file failed: {e}"))
                        })?;
                    }
                    let _tmp_base_guard = TempDiffBaseGuard(tmp_base_path.clone());
                    let tmp_base_arg = strip_windows_verbatim_for_git(&tmp_base_path);
                    let local_diff_arg = if clean_path == "-" {
                        "./-"
                    } else {
                        clean_path.as_str()
                    };
                    let unified_flag = format!("--unified={context_lines}");
                    let no_idx_out = tokio::time::timeout(
                        GIT_DIFF_TIMEOUT,
                        build_tokio_git_command(&dir)
                            .await
                            .args([
                                "-c",
                                "core.autocrlf=false",
                                "--no-optional-locks",
                                "diff",
                                "--no-index",
                                "--no-ext-diff",
                                unified_flag.as_str(),
                                "--no-color",
                                "--",
                            ])
                            .arg(&tmp_base_arg)
                            .arg(local_diff_arg)
                            .stdin(std::process::Stdio::null())
                            .output(),
                    )
                    .await
                    .map_err(|_| {
                        TaskFlowError::GitSyncFailed(format!(
                            "git diff --no-index timed out for '{clean_path}'"
                        ))
                    })?
                    .map_err(|e| {
                        TaskFlowError::GitSyncFailed(format!("git diff --no-index failed: {e}"))
                    })?;
                    if !matches!(no_idx_out.status.code(), Some(0 | 1)) {
                        let stderr = String::from_utf8_lossy(&no_idx_out.stderr);
                        return Err(TaskFlowError::GitSyncFailed(format!(
                            "git diff --no-index failed for '{clean_path}': {}",
                            stderr.trim()
                        )));
                    }
                    let raw_no_idx = String::from_utf8_lossy(&no_idx_out.stdout);
                    let is_no_idx_binary = raw_no_idx.lines().any(|l| {
                        (l.starts_with("Binary files ") && l.ends_with(" differ"))
                            || l == "GIT binary patch"
                    });
                    if is_no_idx_binary {
                        return Ok(WorkspaceGitDiffFileResponse {
                            workspace_id: safe_ws_id,
                            scope: req.scope,
                            repo_id: repo_id_out,
                            mount_path: mount_path_out,
                            mode: req.mode,
                            path: clean_path,
                            old_path: None,
                            status: GitDiffFileStatus::Modified,
                            porcelain_code: p_entry.map(|p| p.code),
                            base_ref: base_ref_label,
                            base_sha: base_sha_out,
                            head_sha: meta.head_sha,
                            is_binary: true,
                            additions: 0,
                            deletions: 0,
                            truncated: false,
                            patch_bytes: 0,
                            patch: String::new(),
                            notice: Some("二进制文件不支持文本逐行差异比对".to_string()),
                        });
                    }
                    let rewritten = rewrite_no_index_diff_headers(&raw_no_idx, &clean_path);
                    let trimmed = rewritten.trim_end_matches(['\r', '\n']);
                    let (adds, dels) = count_unified_diff_adds_dels(trimmed);
                    let redacted = Self::redact_embedded_url_credentials_multiline(
                        &eff_redactor.redact_str(trimmed),
                    );
                    let final_truncated = redacted.len() > max_bytes;
                    let final_patch = if final_truncated {
                        Self::truncate_utf8_bytes_with_suffix(&redacted, max_bytes, &trunc_suffix)
                    } else {
                        redacted
                    };
                    let notice = if final_truncated {
                        Some(format!(
                            "差异内容超过 {} KiB 上限，已截断显示",
                            max_bytes / 1024
                        ))
                    } else if final_patch.is_empty() {
                        Some("当前基准下该文件无文本差异".to_string())
                    } else {
                        None
                    };
                    return Ok(WorkspaceGitDiffFileResponse {
                        workspace_id: safe_ws_id,
                        scope: req.scope,
                        repo_id: repo_id_out,
                        mount_path: mount_path_out,
                        mode: req.mode,
                        path: clean_path,
                        old_path: None,
                        status: GitDiffFileStatus::Modified,
                        porcelain_code: p_entry.map(|p| p.code),
                        base_ref: base_ref_label,
                        base_sha: base_sha_out,
                        head_sha: meta.head_sha,
                        is_binary: false,
                        additions: adds,
                        deletions: dels,
                        truncated: final_truncated,
                        patch_bytes: final_patch.len(),
                        patch: final_patch,
                        notice,
                    });
                }
            }
            let (is_bin, synth_patch, adds, truncated) =
                build_untracked_file_unified_diff(&safe_path, &clean_path, max_bytes)?;
            if is_bin {
                return Ok(WorkspaceGitDiffFileResponse {
                    workspace_id: safe_ws_id,
                    scope: req.scope,
                    repo_id: repo_id_out,
                    mount_path: mount_path_out,
                    mode: req.mode,
                    path: clean_path,
                    old_path: None,
                    status: GitDiffFileStatus::Untracked,
                    porcelain_code: p_entry.map(|p| p.code),
                    base_ref: base_ref_label,
                    base_sha: base_sha_out,
                    head_sha: meta.head_sha,
                    is_binary: true,
                    additions: 0,
                    deletions: 0,
                    truncated: false,
                    patch_bytes: 0,
                    patch: String::new(),
                    notice: Some("新增二进制文件不支持文本逐行差异比对".to_string()),
                });
            }
            let redacted = Self::redact_embedded_url_credentials_multiline(
                &eff_redactor.redact_str(&synth_patch),
            );
            let final_truncated = truncated || redacted.len() > max_bytes;
            let final_patch = if redacted.len() > max_bytes {
                Self::truncate_utf8_bytes_with_suffix(&redacted, max_bytes, &trunc_suffix)
            } else {
                redacted
            };
            let notice = final_truncated
                .then(|| format!("差异内容超过 {} KiB 上限，已截断显示", max_bytes / 1024));
            return Ok(WorkspaceGitDiffFileResponse {
                workspace_id: safe_ws_id,
                scope: req.scope,
                repo_id: repo_id_out,
                mount_path: mount_path_out,
                mode: req.mode,
                path: clean_path,
                old_path: None,
                status: GitDiffFileStatus::Untracked,
                porcelain_code: p_entry.map(|p| p.code),
                base_ref: base_ref_label,
                base_sha: base_sha_out,
                head_sha: meta.head_sha,
                is_binary: false,
                additions: adds,
                deletions: 0,
                truncated: final_truncated,
                patch_bytes: final_patch.len(),
                patch: final_patch,
                notice,
            });
        }

        let unified_flag = format!("--unified={context_lines}");
        let mut pathspecs: Vec<&str> = Vec::with_capacity(2);
        if let Some(ref op) = clean_old_path {
            pathspecs.push(op.as_str());
        }
        pathspecs.push(clean_path.as_str());

        let mut ns_args: Vec<&str> = vec![
            "--literal-pathspecs",
            "--no-optional-locks",
            "diff",
            "--numstat",
            "-z",
            "--find-renames",
            base_spec.as_str(),
        ];
        let mut st_args: Vec<&str> = vec![
            "--literal-pathspecs",
            "--no-optional-locks",
            "diff",
            "--name-status",
            "-z",
            "--find-renames",
            base_spec.as_str(),
        ];
        let mut diff_args: Vec<&str> = vec![
            "--literal-pathspecs",
            "--no-optional-locks",
            "diff",
            "--no-ext-diff",
            unified_flag.as_str(),
            "--no-color",
            "--find-renames",
            base_spec.as_str(),
        ];
        if !include_worktree {
            ns_args.push("HEAD");
            st_args.push("HEAD");
            diff_args.push("HEAD");
        }
        ns_args.push("--");
        st_args.push("--");
        diff_args.push("--");
        ns_args.extend_from_slice(&pathspecs);
        st_args.extend_from_slice(&pathspecs);
        diff_args.extend_from_slice(&pathspecs);

        let ns_raw = self
            .run_git_raw_with_timeout(&dir, &[], &ns_args, GIT_DIFF_TIMEOUT)
            .await?;
        let st_raw = self
            .run_git_raw_with_timeout(&dir, &[], &st_args, GIT_DIFF_TIMEOUT)
            .await?;
        let diff_raw = self
            .run_git_raw_with_timeout(&dir, &[], &diff_args, GIT_DIFF_TIMEOUT)
            .await?;

        let parsed_ns = parse_git_numstat_z(&ns_raw);
        let parsed_st = parse_git_name_status_z(&st_raw);
        let is_allowed_hit = |p: &str| p == clean_path || clean_old_path.as_deref() == Some(p);
        if (clean_old_path.is_none() && (parsed_st.len() > 1 || parsed_ns.len() > 1))
            || parsed_st.len() > 2
            || parsed_ns.len() > 2
        {
            return Err(TaskFlowError::InvalidRequest(
                "git diff path must match a single file, not a directory or multiple files"
                    .to_string(),
            ));
        }
        for (_, op, p) in &parsed_st {
            if is_git_diff_hidden_path(req.scope, p)
                || op
                    .as_deref()
                    .is_some_and(|old_p| is_git_diff_hidden_path(req.scope, old_p))
            {
                return Err(TaskFlowError::InvalidRequest(
                    "access to internal or runtime path diff is forbidden".to_string(),
                ));
            }
            if req.scope == GitRepoScope::Workspace
                && (self.is_diff_blocked_secret_path(
                    req.scope,
                    &safe_ws_id,
                    req.work_dir.as_deref(),
                    &dir.join(p),
                ) || op.as_deref().is_some_and(|old_p| {
                    self.is_diff_blocked_secret_path(
                        req.scope,
                        &safe_ws_id,
                        req.work_dir.as_deref(),
                        &dir.join(old_p),
                    )
                }))
            {
                return Err(TaskFlowError::InvalidRequest(
                    "access to runtime SSH private key or secret file is forbidden".to_string(),
                ));
            }
            if !is_allowed_hit(p) || op.as_deref().is_some_and(|old_p| !is_allowed_hit(old_p)) {
                return Err(TaskFlowError::InvalidRequest(
                    "git diff path must exactly match the requested single file".to_string(),
                ));
            }
        }
        for (op, p, _, _, _) in &parsed_ns {
            if is_git_diff_hidden_path(req.scope, p)
                || op
                    .as_deref()
                    .is_some_and(|old_p| is_git_diff_hidden_path(req.scope, old_p))
            {
                return Err(TaskFlowError::InvalidRequest(
                    "access to internal or runtime path diff is forbidden".to_string(),
                ));
            }
            if req.scope == GitRepoScope::Workspace
                && (self.is_diff_blocked_secret_path(
                    req.scope,
                    &safe_ws_id,
                    req.work_dir.as_deref(),
                    &dir.join(p),
                ) || op.as_deref().is_some_and(|old_p| {
                    self.is_diff_blocked_secret_path(
                        req.scope,
                        &safe_ws_id,
                        req.work_dir.as_deref(),
                        &dir.join(old_p),
                    )
                }))
            {
                return Err(TaskFlowError::InvalidRequest(
                    "access to runtime SSH private key or secret file is forbidden".to_string(),
                ));
            }
            if !is_allowed_hit(p) || op.as_deref().is_some_and(|old_p| !is_allowed_hit(old_p)) {
                return Err(TaskFlowError::InvalidRequest(
                    "git diff path must exactly match the requested single file".to_string(),
                ));
            }
        }
        if !diff_raw.trim().is_empty() && parsed_st.is_empty() && parsed_ns.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "unexpected git diff output without matching file entry".to_string(),
            ));
        }
        let matched_ns = parsed_ns
            .iter()
            .find(|(_, p, _, _, _)| p == &clean_path)
            .or_else(|| parsed_ns.first());
        let matched_st = parsed_st
            .iter()
            .find(|(_, _, p)| p == &clean_path)
            .or_else(|| parsed_st.first());

        let is_binary = matched_ns.is_some_and(|(_, _, _, _, b)| *b)
            || diff_raw.lines().any(|l| {
                (l.starts_with("Binary files ") && l.ends_with(" differ"))
                    || l == "GIT binary patch"
            });

        let resolved_old_path = matched_st
            .and_then(|(_, op, _)| op.clone())
            .or_else(|| matched_ns.and_then(|(op, _, _, _, _)| op.clone()))
            .or(clean_old_path);
        let status = if p_entry.as_ref().is_some_and(|p| p.conflicted) {
            GitDiffFileStatus::Conflicted
        } else if let Some((st, _, _)) = matched_st {
            *st
        } else if resolved_old_path.is_some() {
            GitDiffFileStatus::Renamed
        } else {
            GitDiffFileStatus::Modified
        };

        if is_binary {
            return Ok(WorkspaceGitDiffFileResponse {
                workspace_id: safe_ws_id,
                scope: req.scope,
                repo_id: repo_id_out,
                mount_path: mount_path_out,
                mode: req.mode,
                path: clean_path,
                old_path: resolved_old_path,
                status,
                porcelain_code: p_entry.map(|p| p.code),
                base_ref: base_ref_label,
                base_sha: base_sha_out,
                head_sha: meta.head_sha,
                is_binary: true,
                additions: 0,
                deletions: 0,
                truncated: false,
                patch_bytes: 0,
                patch: String::new(),
                notice: Some("二进制文件不支持文本逐行差异比对".to_string()),
            });
        }

        let (patch_adds, patch_dels) = count_unified_diff_adds_dels(&diff_raw);
        let additions = matched_ns.map(|(_, _, a, _, _)| *a).unwrap_or(patch_adds);
        let deletions = matched_ns.map(|(_, _, _, d, _)| *d).unwrap_or(patch_dels);

        let trimmed = diff_raw.trim_end_matches(['\r', '\n']);
        let redacted =
            Self::redact_embedded_url_credentials_multiline(&eff_redactor.redact_str(trimmed));
        let truncated = redacted.len() > max_bytes;
        let final_patch = if truncated {
            Self::truncate_utf8_bytes_with_suffix(&redacted, max_bytes, &trunc_suffix)
        } else {
            redacted
        };

        let notice = if truncated {
            Some(format!(
                "差异内容超过 {} KiB 上限，已截断显示",
                max_bytes / 1024
            ))
        } else if final_patch.is_empty() {
            if req.mode == GitDiffCompareMode::WorkingTree
                && p_entry.as_ref().is_some_and(|p| p.staged || p.unstaged)
            {
                Some("当前工作树与基准版本内容一致（仅暂存区状态存在差异）".to_string())
            } else {
                Some("当前基准下该文件无文本差异".to_string())
            }
        } else {
            None
        };

        Ok(WorkspaceGitDiffFileResponse {
            workspace_id: safe_ws_id,
            scope: req.scope,
            repo_id: repo_id_out,
            mount_path: mount_path_out,
            mode: req.mode,
            path: clean_path,
            old_path: resolved_old_path,
            status,
            porcelain_code: p_entry.map(|p| p.code),
            base_ref: base_ref_label,
            base_sha: base_sha_out,
            head_sha: meta.head_sha,
            is_binary: false,
            additions,
            deletions,
            truncated,
            patch_bytes: final_patch.len(),
            patch: final_patch,
            notice,
        })
    }

    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn resolve_git_diff_target(
        &self,
        safe_ws_id: &str,
        work_dir: Option<&str>,
        scope: GitRepoScope,
        repo_id: Option<&str>,
        process_data_store: Option<&ProcessDataStoreConfig>,
        ws_expected_branch: Option<&str>,
        ws_base_ref: Option<&str>,
        data_expected_branch: Option<&str>,
    ) -> TaskFlowResult<(
        Result<PathBuf, String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    )> {
        match scope {
            GitRepoScope::Workspace => {
                let res = self
                    .resolve_existing_workspace_dir(safe_ws_id, work_dir)
                    .map_err(|_| "工作目录尚未在节点初始化".to_string());
                Ok((
                    res,
                    None,
                    None,
                    ws_expected_branch.map(ToString::to_string),
                    ws_base_ref.map(ToString::to_string),
                ))
            }
            GitRepoScope::Data => {
                let Some(pds) = process_data_store.filter(|p| p.enabled) else {
                    return Err(TaskFlowError::Conflict(
                        "process_data_store is not enabled on workspace".to_string(),
                    ));
                };
                if !pds.is_multi_repo() {
                    let res = self
                        .resolve_existing_data_dir(safe_ws_id, work_dir)
                        .map_err(|_| "中间数据目录尚未在节点检出".to_string());
                    let exp_br = Some(Self::effective_data_branch(pds, data_expected_branch));
                    return Ok((res, None, None, exp_br, Some(pds.base_ref.clone())));
                }
                let enabled_repos = pds.effective_repos();
                let target_filter = repo_id
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
                let chosen = if let Some(tid) = target_filter {
                    enabled_repos
                        .into_iter()
                        .find(|r| r.repo_id.eq_ignore_ascii_case(tid))
                        .ok_or_else(|| {
                            TaskFlowError::NotFound(format!(
                                "repo_id '{tid}' not found in workspace '{safe_ws_id}'"
                            ))
                        })?
                } else {
                    enabled_repos
                        .iter()
                        .find(|r| r.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
                        .cloned()
                        .or_else(|| enabled_repos.into_iter().next())
                        .ok_or_else(|| {
                            TaskFlowError::Conflict(
                                "no enabled data repositories configured on workspace".to_string(),
                            )
                        })?
                };
                let data_root = match self.resolve_existing_data_dir(safe_ws_id, work_dir) {
                    Ok(d) => d,
                    Err(_) => {
                        return Ok((
                            Err("中间数据目录尚未在节点检出".to_string()),
                            Some(chosen.repo_id.clone()),
                            Some(chosen.effective_mount_path()),
                            chosen.configured_branch().map(ToString::to_string),
                            Some(chosen.base_ref.clone()),
                        ));
                    }
                };
                let (clean_mount, sub_dir) = Self::resolve_safe_subrepo_dir(
                    &data_root,
                    &chosen.effective_mount_path(),
                    "process_data_store.repos",
                )?;
                let res = if sub_dir.is_dir() {
                    Ok(sub_dir)
                } else {
                    Err("数据子仓尚未在节点检出".to_string())
                };
                Ok((
                    res,
                    Some(chosen.repo_id.clone()),
                    Some(clean_mount),
                    chosen.configured_branch().map(ToString::to_string),
                    Some(chosen.base_ref.clone()),
                ))
            }
        }
    }

    async fn is_strict_git_repo_root(&self, dir: &Path) -> bool {
        if !dir.is_dir() {
            return false;
        }
        let Ok(toplevel) = self
            .run_git_with_timeout(
                dir,
                &[],
                &["rev-parse", "--show-toplevel"],
                GIT_DIFF_TIMEOUT,
            )
            .await
        else {
            return false;
        };
        let tl = toplevel.trim();
        if tl.is_empty() {
            return false;
        }
        let canon_dir = fs::canonicalize(dir)
            .map(|p| normalize_path_for_prefix_cmp(&p))
            .unwrap_or_else(|_| normalize_path_for_prefix_cmp(dir));
        let canon_top = fs::canonicalize(Path::new(tl))
            .map(|p| normalize_path_for_prefix_cmp(&p))
            .unwrap_or_else(|_| normalize_path_for_prefix_cmp(Path::new(tl)));
        canon_dir == canon_top
    }

    async fn inspect_repo_diff_meta(
        &self,
        dir: &Path,
        expected_branch: Option<&str>,
        fallback_base_ref: Option<&str>,
    ) -> RepoDiffMeta {
        let head_sha = self
            .run_git_with_timeout(
                dir,
                &[],
                &["--no-optional-locks", "rev-parse", "--verify", "HEAD"],
                GIT_DIFF_TIMEOUT,
            )
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let parent_sha = if head_sha.is_some() {
            self.run_git_with_timeout(
                dir,
                &[],
                &["--no-optional-locks", "rev-parse", "--verify", "HEAD^"],
                GIT_DIFF_TIMEOUT,
            )
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        } else {
            None
        };

        let symbolic_branch = self
            .run_git_with_timeout(
                dir,
                &[],
                &["--no-optional-locks", "symbolic-ref", "--short", "HEAD"],
                GIT_DIFF_TIMEOUT,
            )
            .await
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let remotes: Vec<String> = self
            .run_git_with_timeout(
                dir,
                &[],
                &["--no-optional-locks", "remote"],
                GIT_DIFF_TIMEOUT,
            )
            .await
            .ok()
            .map(|out| {
                out.lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(ToString::to_string)
                    .collect()
            })
            .unwrap_or_default();

        let mut remote_ref: Option<String> = None;
        let mut remote_sha: Option<String> = None;
        if !remotes.is_empty() {
            let upstream = if symbolic_branch.is_some() {
                self.run_git_with_timeout(
                    dir,
                    &[],
                    &[
                        "--no-optional-locks",
                        "rev-parse",
                        "--abbrev-ref",
                        "--symbolic-full-name",
                        "@{u}",
                    ],
                    GIT_DIFF_TIMEOUT,
                )
                .await
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            } else {
                None
            };

            let mut candidate_ref = upstream;
            if candidate_ref.is_none() {
                let chosen_remote = if remotes.iter().any(|r| r == "origin") {
                    "origin"
                } else {
                    remotes[0].as_str()
                };
                if let Some(target_branch) = symbolic_branch
                    .as_deref()
                    .or_else(|| expected_branch.map(str::trim).filter(|s| !s.is_empty()))
                    .or_else(|| fallback_base_ref.map(str::trim).filter(|s| !s.is_empty()))
                {
                    candidate_ref = Some(format!("{chosen_remote}/{target_branch}"));
                }
            }

            if let Some(cand) = candidate_ref {
                let full_ref = format!("refs/remotes/{cand}^{{commit}}");
                if let Ok(sha) = self
                    .run_git_with_timeout(
                        dir,
                        &[],
                        &["--no-optional-locks", "rev-parse", "--verify", &full_ref],
                        GIT_DIFF_TIMEOUT,
                    )
                    .await
                    && !sha.trim().is_empty()
                {
                    remote_ref = Some(cand);
                    remote_sha = Some(sha.trim().to_string());
                }
            }
        }

        RepoDiffMeta {
            branch: symbolic_branch,
            head_sha,
            parent_sha,
            remote_ref,
            remote_sha,
        }
    }

    fn is_diff_blocked_secret_path(
        &self,
        scope: GitRepoScope,
        workspace_id: &str,
        work_dir: Option<&str>,
        safe_path: &Path,
    ) -> bool {
        if scope != GitRepoScope::Workspace {
            return false;
        }
        let ws_dir = self.workspace_dir(workspace_id, work_dir);
        let tmp_dir = self.workspace_tmp_dir(workspace_id);
        crate::runtime_resources::is_blocked_runtime_secret_path(&ws_dir, Some(&tmp_dir), safe_path)
            || crate::runtime_resources::is_blocked_control_runtime_file(&ws_dir, safe_path)
    }

    pub async fn read_head_sha_for_guard(&self, dir: &Path) -> Option<String> {
        self.read_head_sha(dir).await
    }

    async fn collect_single_repo_changed_paths(
        &self,
        dir: &Path,
        pre_sha: Option<&str>,
        exclude_taskflow: bool,
    ) -> TaskFlowResult<Vec<String>> {
        const LOCAL_GIT_TIMEOUT: Duration = Duration::from_secs(15);
        let mut paths = std::collections::BTreeSet::new();
        if !dir.exists() {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "repo directory '{}' does not exist",
                dir.display()
            )));
        }
        let push_clean = |paths: &mut std::collections::BTreeSet<String>, raw_path: &str| {
            let clean = raw_path.trim_end_matches('/').replace('\\', "/");
            if clean.is_empty()
                || clean == ".git"
                || clean.starts_with(".git/")
                || (exclude_taskflow && is_internal_taskflow_runtime_path(&clean))
            {
                return;
            }
            paths.insert(clean);
        };

        let raw = self
            .run_git_raw_with_timeout(
                dir,
                &[],
                &[
                    "--no-optional-locks",
                    "status",
                    "--porcelain=v1",
                    "-uall",
                    "-z",
                ],
                LOCAL_GIT_TIMEOUT,
            )
            .await?;
        let mut iter = raw.split('\0');
        while let Some(rec) = iter.next() {
            if rec.len() < 4 || !rec.is_char_boundary(2) || !rec.is_char_boundary(3) {
                continue;
            }
            let status_xy = &rec.as_bytes()[..2];
            let raw_path = &rec[3..];
            let is_rename_or_copy = status_xy[0] == b'R'
                || status_xy[0] == b'C'
                || status_xy[1] == b'R'
                || status_xy[1] == b'C';
            if is_rename_or_copy && let Some(orig_path) = iter.next() {
                push_clean(&mut paths, orig_path);
            }
            push_clean(&mut paths, raw_path);
        }

        if let Some(raw_base) = pre_sha {
            let base = raw_base.trim();
            if let Some(head) = self.read_head_sha(dir).await {
                if base.is_empty() {
                    let raw_root = self
                        .run_git_raw_with_timeout(
                            dir,
                            &[],
                            &[
                                "--no-optional-locks",
                                "ls-tree",
                                "-r",
                                "--name-only",
                                "-z",
                                &head,
                            ],
                            LOCAL_GIT_TIMEOUT,
                        )
                        .await?;
                    for raw_path in raw_root.split('\0') {
                        push_clean(&mut paths, raw_path);
                    }
                } else if !head.eq_ignore_ascii_case(base) {
                    let range = format!("{base}..{head}");
                    let raw_diff = self
                        .run_git_raw_with_timeout(
                            dir,
                            &[],
                            &["--no-optional-locks", "diff", "--name-only", "-z", &range],
                            LOCAL_GIT_TIMEOUT,
                        )
                        .await?;
                    for raw_path in raw_diff.split('\0') {
                        push_clean(&mut paths, raw_path);
                    }
                }
            }
        }
        Ok(paths.into_iter().collect())
    }

    /// Collects changed/untracked paths across `$WORKSPACE` and writable `$DATA` repos
    /// (unconditionally skipping `READ_ONLY_PULL` sub-repos) without the `dirty_sample` cap.
    /// Fails closed (`Err`) if Git inspection fails or times out or if a sub-repo path escapes root.
    pub async fn list_changed_files_for_guards(
        &self,
        ws_dir: &Path,
        data_dir: Option<&Path>,
        pds: Option<&ProcessDataStoreConfig>,
        pre_ws_sha: Option<&str>,
        pre_data_head: Option<&str>,
        pre_repo_heads: &HashMap<String, String>,
    ) -> TaskFlowResult<(Vec<String>, Vec<(Option<String>, String)>)> {
        let ws_paths = self
            .collect_single_repo_changed_paths(ws_dir, pre_ws_sha, true)
            .await?;

        let mut data_out = std::collections::BTreeSet::new();
        if let (Some(ddir), Some(cfg)) = (data_dir, pds)
            && cfg.enabled
        {
            match cfg.layout_mode {
                taskflow_proto::DataStoreLayoutMode::SingleRoot => {
                    if cfg.sync_policy != DataRepoSyncPolicy::ReadOnlyPull {
                        for p in self
                            .collect_single_repo_changed_paths(ddir, pre_data_head, false)
                            .await?
                        {
                            data_out.insert((None, p));
                        }
                    }
                }
                taskflow_proto::DataStoreLayoutMode::MultiSubdir => {
                    for repo in cfg.effective_repos() {
                        if repo.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                            continue;
                        }
                        let mount = repo.effective_mount_path();
                        let (_, sub_dir) = Self::resolve_safe_subrepo_dir(
                            ddir,
                            &mount,
                            &format!("process_data_store.repos[{}]", repo.repo_id),
                        )?;
                        let pre = pre_repo_heads.get(&repo.repo_id).map(String::as_str);
                        for p in self
                            .collect_single_repo_changed_paths(&sub_dir, pre, false)
                            .await?
                        {
                            data_out.insert((Some(repo.repo_id.clone()), p));
                        }
                    }
                }
            }
        }

        Ok((ws_paths, data_out.into_iter().collect()))
    }

    fn is_transient_git_remote_error(err: &TaskFlowError) -> bool {
        if is_git_auth_error(err) {
            return true;
        }
        let lower = err.to_string().to_ascii_lowercase();
        lower.contains("timed out after")
            || lower.contains("stalled with no progress")
            || lower.contains("connection refused")
            || lower.contains("failed to connect")
            || lower.contains("could not resolve")
            || lower.contains("unable to access")
            || lower.contains("connection reset")
            || lower.contains("connection was reset")
            || lower.contains("the remote end hung up")
            || lower.contains("early eof")
            || lower.contains("rpc failed")
            || lower.contains("recv failure")
            || lower.contains("broken pipe")
            || lower.contains("unexpected disconnect")
            || lower.contains("502")
            || lower.contains("503")
            || lower.contains("504")
            || lower.contains("429")
            || lower.contains("signal: 15")
            || lower.contains("sigterm")
    }

    async fn fetch_origin_propagate_transient(
        &self,
        dir: &Path,
        auth: &[(String, String)],
        refspec: &str,
    ) -> TaskFlowResult<()> {
        let (clone_timeout, stall_timeout) = effective_git_clone_timeouts();
        if let Err(err) = self
            .run_git_clone_with_stall_timeout(
                dir,
                auth,
                &["fetch", "origin", refspec],
                clone_timeout,
                stall_timeout,
            )
            .await
            && Self::is_transient_git_remote_error(&err)
        {
            return Err(err);
        }
        Ok(())
    }

    async fn configure_workspace_git_identity(&self, dir: &Path) -> TaskFlowResult<()> {
        // Enforce deterministic line endings across Windows & Linux/WSL.
        self.run_git(dir, &[], &["config", "core.autocrlf", "false"])
            .await?;
        self.run_git(dir, &[], &["config", "core.quotepath", "false"])
            .await?;
        self.run_git(dir, &[], &["config", "user.name", &self.git_user_name])
            .await?;
        self.run_git(dir, &[], &["config", "user.email", &self.git_user_email])
            .await?;
        Ok(())
    }

    async fn try_reuse_existing_workspace_repo(
        &self,
        dir: &Path,
        repo_url: &str,
        auth: &[(String, String)],
        source_branch: Option<&str>,
    ) -> TaskFlowResult<bool> {
        if !dir.join(".git").exists() {
            return Ok(false);
        }
        let Ok(inside) = self
            .run_git(dir, &[], &["rev-parse", "--is-inside-work-tree"])
            .await
        else {
            return Ok(false);
        };
        if inside != "true" {
            return Ok(false);
        }
        // An aborted clone (e.g. killed before receiving any pack) leaves `.git` with 0 objects.
        let Ok(head_any) = self
            .run_git(dir, &[], &["rev-list", "--all", "-n", "1"])
            .await
        else {
            return Ok(false);
        };
        if head_any.trim().is_empty() {
            return Ok(false);
        }

        if self.ensure_git_origin(dir, repo_url).await.is_err() {
            return Ok(false);
        }

        if self.configure_workspace_git_identity(dir).await.is_err() {
            return Ok(false);
        }
        if self
            .run_git(dir, &[], &["rev-parse", "--verify", "HEAD"])
            .await
            .is_ok()
            && self.run_git(dir, &[], &["reset", "--hard"]).await.is_err()
        {
            return Ok(false);
        }
        if self.run_git(dir, &[], &["clean", "-ffdx"]).await.is_err() {
            return Ok(false);
        }

        let (clone_timeout, stall_timeout) = effective_git_clone_timeouts();
        if let Err(err) = self
            .run_git_clone_with_stall_timeout(
                dir,
                auth,
                &[
                    "fetch",
                    "--prune",
                    "origin",
                    "+refs/heads/*:refs/remotes/origin/*",
                ],
                clone_timeout,
                stall_timeout,
            )
            .await
        {
            if Self::is_transient_git_remote_error(&err) {
                return Err(TaskFlowError::GitSyncFailed(format_clone_failure_hint(
                    repo_url,
                    &err.to_string(),
                )));
            }
            return Ok(false);
        }

        if let Some(src_branch) = source_branch.map(str::trim).filter(|s| !s.is_empty()) {
            let remote_ref = format!("refs/remotes/origin/{src_branch}");
            if self
                .run_git(dir, &[], &["rev-parse", "--verify", &remote_ref])
                .await
                .is_err()
            {
                let refspec = format!("+refs/heads/{src_branch}:refs/remotes/origin/{src_branch}");
                self.fetch_origin_propagate_transient(dir, auth, &refspec)
                    .await?;
            }
        }

        Ok(true)
    }

    async fn fresh_clone_workspace_dir(
        &self,
        dir: &Path,
        repo_url: &str,
        auth: &[(String, String)],
        mode: MigrationMode,
        workspace_id: &str,
    ) -> TaskFlowResult<()> {
        // Strict lock order: caller holds workspace_locks -> cancel inflight repack -> workspace_gc_locks
        self.cancel_inflight_workspace_repack(workspace_id);
        let gc_lock = self.gc_lock_for_workspace(workspace_id).await;
        let _gc_guard = gc_lock.write_owned().await;
        if dir.exists() {
            tokio::fs::remove_dir_all(dir).await.map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("clean fixed active dir failed: {e}"))
            })?;
        }
        tokio::fs::create_dir_all(dir)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("create active dir failed: {e}")))?;

        let dir_str = dir.to_string_lossy().to_string();
        let cache = self.cache_dir(workspace_id);
        let (clone_timeout, stall_timeout) = effective_git_clone_timeouts();
        let mut cloned = false;
        if cache.join("HEAD").exists() && mode != MigrationMode::ColdTakeover {
            let cache_str = cache.to_string_lossy().to_string();
            match self
                .run_git_clone_with_stall_timeout(
                    self.workspace_root(),
                    auth,
                    &[
                        "clone",
                        "--no-checkout",
                        "-c",
                        "core.autocrlf=false",
                        "--reference-if-able",
                        &cache_str,
                        "--",
                        repo_url,
                        &dir_str,
                    ],
                    clone_timeout,
                    stall_timeout,
                )
                .await
            {
                Ok(_) => cloned = dir.join(".git").exists(),
                Err(err) => {
                    let hinted_err = TaskFlowError::GitSyncFailed(format_clone_failure_hint(
                        repo_url,
                        &err.to_string(),
                    ));
                    if Self::is_transient_git_remote_error(&hinted_err) {
                        return Err(hinted_err);
                    }
                    if dir.exists() {
                        tokio::fs::remove_dir_all(dir).await.map_err(|e| {
                            TaskFlowError::GitSyncFailed(format!(
                                "clean failed reference clone dir: {e}"
                            ))
                        })?;
                    }
                    tokio::fs::create_dir_all(dir).await.map_err(|e| {
                        TaskFlowError::GitSyncFailed(format!("recreate active dir failed: {e}"))
                    })?;
                }
            }
        }
        if !cloned {
            let parent = dir.parent().unwrap_or(&self.workspace_root);
            self.run_git_clone_with_stall_timeout(
                parent,
                auth,
                &[
                    "clone",
                    "--no-checkout",
                    "-c",
                    "core.autocrlf=false",
                    "--",
                    repo_url,
                    &dir_str,
                ],
                clone_timeout,
                stall_timeout,
            )
            .await
            .map_err(|err| {
                TaskFlowError::GitSyncFailed(format_clone_failure_hint(repo_url, &err.to_string()))
            })?;
        }

        self.configure_workspace_git_identity(dir).await?;
        Ok(())
    }

    async fn checkout_workspace_branch(
        &self,
        dir: &Path,
        auth: &[(String, String)],
        req: &ActivateWorkspaceRequest,
        branch: &str,
    ) -> TaskFlowResult<()> {
        let has_sealed_commit = req.checkout_sha.as_deref().is_some_and(|s| !s.is_empty());
        if has_sealed_commit {
            let sha = req.checkout_sha.as_deref().unwrap();
            let obj_spec = format!("{sha}^{{commit}}");
            if self
                .run_git(dir, &[], &["cat-file", "-e", &obj_spec])
                .await
                .is_err()
            {
                self.fetch_origin_propagate_transient(
                    dir,
                    auth,
                    "+refs/heads/*:refs/remotes/origin/*",
                )
                .await?;
                if let Some(src_branch) = req
                    .source_branch
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let refspec =
                        format!("+refs/heads/{src_branch}:refs/remotes/origin/{src_branch}");
                    self.fetch_origin_propagate_transient(dir, auth, &refspec)
                        .await?;
                }
            }
            self.run_git(dir, &[], &["checkout", "-f", "-B", branch, sha])
                .await?;
        } else {
            let origin_branch = format!("origin/{branch}");
            let local_branch_ref = format!("refs/heads/{branch}");
            let base_ref = &req.runtime_spec.git_base_ref;
            let origin_ref = format!("origin/{base_ref}");
            if self
                .run_git(dir, &[], &["checkout", "-f", "-B", branch, &origin_branch])
                .await
                .is_ok()
                || self
                    .run_git(dir, &[], &["checkout", "-f", "-B", branch, &origin_ref])
                    .await
                    .is_ok()
                || self
                    .run_git(dir, &[], &["checkout", "-f", "-B", branch, base_ref])
                    .await
                    .is_ok()
            {
                // Checked out an existing remote epoch branch or base ref.
            } else if self
                .run_git(dir, &[], &["rev-parse", "--verify", &local_branch_ref])
                .await
                .is_ok()
            {
                self.run_git(dir, &[], &["checkout", "-f", branch]).await?;
            } else {
                let current_sym = self
                    .run_git(dir, &[], &["symbolic-ref", "--quiet", "--short", "HEAD"])
                    .await
                    .ok()
                    .map(|s| s.trim().to_string());
                let has_head = self
                    .run_git(dir, &[], &["rev-parse", "--verify", "HEAD"])
                    .await
                    .is_ok();
                if current_sym.as_deref() == Some(branch) && !has_head {
                    // Already positioned on the unborn target branch.
                } else {
                    // Empty initial repository: ensure orphan branch with initial `.taskflow/context.json`.
                    self.run_git(dir, &[], &["checkout", "--orphan", branch])
                        .await?;
                }
            }
        }
        Ok(())
    }

    pub async fn activate_workspace(
        &self,
        req: &ActivateWorkspaceRequest,
    ) -> TaskFlowResult<CheckoutWorkspaceOutput> {
        let lock = self.lock_for_workspace(&req.workspace_id).await;
        let _guard = lock.lock().await;

        let dir = self.workspace_dir(&req.workspace_id, req.runtime_spec.work_dir.as_deref());
        let repo_url = &req.runtime_spec.git_repo_url;
        let auth = Self::resolve_git_auth_env(repo_url, req.scoped_git_token.as_deref()).await;
        let branch = format!("ws/{}/epoch-{}", req.workspace_id, req.new_epoch);

        let mut reused_in_place = false;
        if req.mode != MigrationMode::ColdTakeover && dir.join(".git").exists() {
            reused_in_place = self
                .try_reuse_existing_workspace_repo(
                    &dir,
                    repo_url,
                    &auth,
                    req.source_branch.as_deref(),
                )
                .await?;
        }
        if !reused_in_place {
            self.fresh_clone_workspace_dir(&dir, repo_url, &auth, req.mode, &req.workspace_id)
                .await?;
        }

        if let Err(err) = self
            .checkout_workspace_branch(&dir, &auth, req, &branch)
            .await
        {
            if reused_in_place && !Self::is_transient_git_remote_error(&err) {
                tracing::warn!(
                    workspace_id = %req.workspace_id,
                    error = %err,
                    "in-place workspace git reuse checkout failed; falling back to clean clone"
                );
                self.fresh_clone_workspace_dir(&dir, repo_url, &auth, req.mode, &req.workspace_id)
                    .await?;
                self.checkout_workspace_branch(&dir, &auth, req, &branch)
                    .await?;
            } else {
                return Err(err);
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
                process_data_anchor: None,
                process_data_anchors: Vec::new(),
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
            let push_res = self
                .run_git(&dir, &auth, &["push", "origin", &refspec])
                .await;
            if let Err(push_err) = push_res {
                let can_adopt_concurrent_remote = req
                    .checkout_sha
                    .as_deref()
                    .is_none_or(|s| s.trim().is_empty())
                    && req
                        .expected_context_digest
                        .as_deref()
                        .is_none_or(|s| s.trim().is_empty())
                    && req.expected_context_revision.unwrap_or(0) == 0;
                if can_adopt_concurrent_remote {
                    let fetch_refspec =
                        format!("+refs/heads/{branch}:refs/remotes/origin/{branch}");
                    let remote_ref = format!("origin/{branch}");
                    if self
                        .run_git(&dir, &auth, &["fetch", "origin", &fetch_refspec])
                        .await
                        .is_ok()
                        && self
                            .run_git(&dir, &[], &["rev-parse", "--verify", &remote_ref])
                            .await
                            .is_ok()
                    {
                        tracing::info!(
                            workspace_id = %req.workspace_id,
                            branch = %branch,
                            error = %push_err,
                            "initial rev-0 push raced concurrent remote commit; adopting remote branch state"
                        );
                        self.run_git(&dir, &[], &["reset", "--hard", &remote_ref])
                            .await?;
                        Self::ensure_workspace_layout(&dir).await?;
                    }
                }
            }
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
                    process_data_anchor: None,
                    process_data_anchors: Vec::new(),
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

        let computed_digest = compute_context_digest_async(dir.clone()).await?;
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

        self.invalidate_remote_probe_cache(&req.workspace_id, None)
            .await;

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
        tokio::fs::create_dir_all(dir.join("artifacts"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;

        let gitignore_path = dir.join(".gitignore");
        let required_lines = [
            ".taskflow/runtime_state.json",
            ".taskflow/data_repos.json",
            ".taskflow/runtime_epoch",
            ".taskflow/runtime/",
            ".taskflow/runtime.staging/",
            ".taskflow/runtime.old/",
            ".taskflow/sessions/review-*.jsonl",
            ".taskflow/sessions/review-*.meta.json",
            ".taskflow/*.tmp",
            ".taskflow/**/*.tmp",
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
        Self::ensure_git_info_exclude(dir).await;
        Ok(())
    }

    async fn ensure_git_info_exclude(dir: &Path) {
        let required_lines = [
            ".taskflow/runtime_state.json",
            ".taskflow/data_repos.json",
            ".taskflow/runtime_epoch",
            ".taskflow/runtime/",
            ".taskflow/runtime.staging/",
            ".taskflow/runtime.old/",
            ".taskflow/sessions/review-*.jsonl",
            ".taskflow/sessions/review-*.meta.json",
            ".taskflow/*.tmp",
            ".taskflow/**/*.tmp",
            "tmp/",
        ];
        let git_info_dir = dir.join(".git").join("info");
        if dir.join(".git").is_dir() && tokio::fs::create_dir_all(&git_info_dir).await.is_ok() {
            let exclude_path = git_info_dir.join("exclude");
            let mut exc = tokio::fs::read_to_string(&exclude_path)
                .await
                .unwrap_or_default();
            let mut exc_changed = false;
            for line in required_lines {
                if !exc.lines().any(|l| l.trim() == line) {
                    if !exc.is_empty() && !exc.ends_with('\n') {
                        exc.push('\n');
                    }
                    exc.push_str(line);
                    exc.push('\n');
                    exc_changed = true;
                }
            }
            if exc_changed {
                let _ = tokio::fs::write(&exclude_path, exc).await;
            }
        }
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
        self.run_git(dir, &[], &["--no-optional-locks", "status", "--porcelain"])
            .await
            .map(|s| s.trim().is_empty())
            .unwrap_or(false)
    }

    pub async fn has_tracked_or_unignored_workspace_changes(&self, dir: &Path) -> bool {
        self.run_git(
            dir,
            &[],
            &["--no-optional-locks", "status", "--porcelain", "-uall"],
        )
        .await
        .map(|s| !s.trim().is_empty())
        .unwrap_or(true)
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
        let final_path = dir.join(".taskflow/context.json");
        let bytes =
            serde_json::to_vec_pretty(ctx).map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        atomic_write_bytes(&final_path, &bytes)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        Ok(())
    }

    pub async fn write_task_outcome_atomic(
        dir: &Path,
        task_id: &str,
        outcome_doc: &Value,
    ) -> TaskFlowResult<String> {
        let rel = format!(".taskflow/outcomes/{task_id}.json");
        let final_path = dir.join(&rel);
        let bytes = serde_json::to_vec_pretty(outcome_doc)
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        atomic_write_bytes(&final_path, &bytes)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        Ok(rel)
    }

    async fn has_merge_head(&self, dir: &Path) -> bool {
        let dot_git = dir.join(".git");
        if tokio::fs::metadata(&dot_git)
            .await
            .is_ok_and(|meta| meta.is_dir())
        {
            return tokio::fs::try_exists(dot_git.join("MERGE_HEAD"))
                .await
                .unwrap_or(false);
        }
        self.run_git(dir, &[], &["rev-parse", "-q", "--verify", "MERGE_HEAD"])
            .await
            .is_ok()
    }

    async fn stage_and_commit_workspace_dir(&self, dir: &Path, msg: &str) -> TaskFlowResult<bool> {
        // Keep tmp/ and runtime markers ignored via .git/info/exclude even if
        // .gitignore was edited; do not pass `:?` pathspecs matching ignored
        // paths or `git add` fails with "ignored by one of your .gitignore files".
        Self::ensure_git_info_exclude(dir).await;
        const RACE_BACKOFFS_MS: [u64; 2] = [50, 150];
        for attempt in 0..=RACE_BACKOFFS_MS.len() {
            match self.run_git(dir, &[], &["add", "-A"]).await {
                Ok(_) => break,
                Err(err) if is_transient_git_stage_or_commit_race(&err) => {
                    if let Some(&backoff_ms) = RACE_BACKOFFS_MS.get(attempt) {
                        tracing::warn!(
                            dir = %dir.display(),
                            attempt = attempt + 1,
                            error = %err,
                            "retrying git add -A after transient filesystem race"
                        );
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
        }
        let _ = self
            .run_git(
                dir,
                &[],
                &[
                    "rm",
                    "-r",
                    "--cached",
                    "--ignore-unmatch",
                    "--",
                    "tmp",
                    ".taskflow/runtime_state.json",
                    ".taskflow/data_repos.json",
                    ".taskflow/runtime_epoch",
                    ".taskflow/runtime",
                    ".taskflow/runtime.staging",
                    ".taskflow/runtime.old",
                    ":(glob).taskflow/sessions/review-*.jsonl",
                    ":(glob).taskflow/sessions/review-*.meta.json",
                ],
            )
            .await;
        for attempt in 0..=RACE_BACKOFFS_MS.len() {
            let dirty = self
                .run_git(dir, &[], &["--no-optional-locks", "status", "--porcelain"])
                .await?;
            if dirty.trim().is_empty() && !self.has_merge_head(dir).await {
                return Ok(attempt > 0);
            }
            match self.run_git(dir, &[], &["commit", "-m", msg]).await {
                Ok(_) => return Ok(true),
                Err(err) if is_transient_git_stage_or_commit_race(&err) => {
                    if let Some(&backoff_ms) = RACE_BACKOFFS_MS.get(attempt) {
                        tracing::warn!(
                            dir = %dir.display(),
                            attempt = attempt + 1,
                            error = %err,
                            "retrying git commit after transient filesystem race"
                        );
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("loop returns on Ok or Err")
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
        self.checkpoint_push_with_anchor(
            workspace_id,
            workspace_dir,
            epoch,
            context_revision,
            common_goal,
            retention_policy,
            shared_facts_patch,
            completed_task_refs_patch,
            active_execution,
            None,
            reason,
            git_repo_url,
            scoped_git_token,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn checkpoint_push_with_anchor(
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
        process_data_anchor: Option<ProcessDataAnchor>,
        reason: CommitReason,
        git_repo_url: &str,
        scoped_git_token: Option<&str>,
    ) -> TaskFlowResult<CheckpointPushOutput> {
        self.checkpoint_push_with_anchors(
            workspace_id,
            workspace_dir,
            epoch,
            context_revision,
            common_goal,
            retention_policy,
            shared_facts_patch,
            completed_task_refs_patch,
            active_execution,
            process_data_anchor,
            Vec::new(),
            reason,
            git_repo_url,
            scoped_git_token,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn checkpoint_push_with_anchors(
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
        process_data_anchor: Option<ProcessDataAnchor>,
        process_data_anchors: Vec<DataRepoAnchor>,
        reason: CommitReason,
        git_repo_url: &str,
        scoped_git_token: Option<&str>,
    ) -> TaskFlowResult<CheckpointPushOutput> {
        let mut prepared = self
            .prepare_checkpoint_commit_with_anchors(
                workspace_id,
                workspace_dir,
                epoch,
                context_revision,
                common_goal,
                retention_policy,
                shared_facts_patch,
                completed_task_refs_patch,
                active_execution,
                process_data_anchor,
                process_data_anchors,
                reason,
            )
            .await?;
        self.push_prepared_checkpoint_with_reconcile(
            &mut prepared,
            workspace_dir,
            retention_policy,
            git_repo_url,
            scoped_git_token,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_checkpoint_commit_with_anchors(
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
        process_data_anchor: Option<ProcessDataAnchor>,
        process_data_anchors: Vec<DataRepoAnchor>,
        reason: CommitReason,
    ) -> TaskFlowResult<PreparedCheckpointCommit> {
        self.prepare_checkpoint_commit_with_anchors_and_sanitize(
            workspace_id,
            workspace_dir,
            epoch,
            context_revision,
            common_goal,
            retention_policy,
            shared_facts_patch,
            completed_task_refs_patch,
            active_execution,
            process_data_anchor,
            process_data_anchors,
            reason,
            false,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_checkpoint_commit_with_anchors_and_sanitize(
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
        process_data_anchor: Option<ProcessDataAnchor>,
        process_data_anchors: Vec<DataRepoAnchor>,
        reason: CommitReason,
        sanitize_context_json: bool,
        keep_active_repo_ids: Option<&[String]>,
    ) -> TaskFlowResult<PreparedCheckpointCommit> {
        let lock = self.lock_for_workspace(workspace_id).await;
        let _guard = lock.lock().await;

        let dir = workspace_dir.to_path_buf();
        if self.has_merge_head(&dir).await {
            let _ = self.run_git(&dir, &[], &["merge", "--abort"]).await;
        }
        Self::ensure_workspace_layout(&dir).await?;
        compact_oversized_session_jsonls_async(dir.clone(), workspace_id.to_string()).await;

        // 1) Sanitize workspace first (symlink purge + retention whitelist + quota check).
        let sanitize_stats =
            enforce_workspace_sanitizer_async(dir.clone(), retention_policy.clone()).await?;
        if sanitize_stats.purged_ephemeral_count > 0 {
            tracing::info!(
                workspace_id = %workspace_id,
                purged = sanitize_stats.purged_ephemeral_count,
                sample = ?sanitize_stats.purged_paths,
                "WorkspaceSanitizer purged unretained workspace files"
            );
        }

        // 2) Merge authoritative `.taskflow/context.json`.
        // Whenever an existing `.taskflow/context.json` is already present on disk (e.g. after a
        // prior checkpoint or `sync_workspace_files_live`), the new checkpoint commit MUST advance
        // `context_revision` strictly past the on-disk revision so it never collides with an
        // already-recorded `(workspace_id, epoch, context_revision)` row on Control.
        let (mut ctx_file, min_next_rev) = match Self::read_context_file(&dir).await {
            Ok(existing) => {
                let min_next = existing.context_revision.saturating_add(1);
                (existing, min_next)
            }
            Err(_) => (
                WorkspaceContextFile {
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
                    process_data_anchor: None,
                    process_data_anchors: Vec::new(),
                    updated_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                },
                context_revision,
            ),
        };

        ctx_file.epoch = epoch;
        ctx_file.context_revision = context_revision.max(min_next_rev);
        ctx_file.common_goal = common_goal.to_string();
        ctx_file.retention_policy = retention_policy.clone();
        ctx_file.retained_files_hashes = sanitize_stats.retained_files_hashes.clone();
        ctx_file.active_execution = active_execution;
        if let Some(mut anchor) = process_data_anchor {
            anchor.git_repo_url = sanitize_git_url_for_display(&anchor.git_repo_url);
            ctx_file.process_data_anchor = Some(anchor);
        } else if let Some(ref mut existing_anchor) = ctx_file.process_data_anchor {
            existing_anchor.git_repo_url =
                sanitize_git_url_for_display(&existing_anchor.git_repo_url);
        }
        if !process_data_anchors.is_empty() {
            ctx_file.process_data_anchors = process_data_anchors
                .into_iter()
                .map(|mut a| {
                    a.git_repo_url = sanitize_git_url_for_display(&a.git_repo_url);
                    a
                })
                .collect();
        } else if !ctx_file.process_data_anchors.is_empty() {
            for a in &mut ctx_file.process_data_anchors {
                a.git_repo_url = sanitize_git_url_for_display(&a.git_repo_url);
            }
        }
        ctx_file.updated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();

        if let Some(patch) = shared_facts_patch {
            merge_json_objects(&mut ctx_file.shared_facts, patch);
        }
        if sanitize_context_json {
            if let Some(obj) = ctx_file.shared_facts.as_object_mut() {
                obj.remove("reclaimed_subsessions");
            }
            if let Some(keep_ids) = keep_active_repo_ids {
                let keep_low: HashSet<String> = keep_ids
                    .iter()
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect();
                ctx_file.process_data_anchors.retain(|anchor| {
                    keep_low.contains(&anchor.repo_id.trim().to_ascii_lowercase())
                });
            } else if !ctx_file.process_data_anchors.is_empty() {
                // Single-repo or PDS disabled: stale multi-repo anchors should be cleared on sanitize.
                ctx_file.process_data_anchors.clear();
            }
        }
        if let Some((task_id, rel_outcome)) = completed_task_refs_patch {
            ctx_file
                .completed_task_refs
                .insert(task_id.to_string(), rel_outcome.to_string());
        }

        Self::write_context_file_atomic(&dir, &ctx_file).await?;

        // 3) Compute deterministic cross-OS digest.
        let context_digest_sha256 = compute_context_digest_async(dir.clone()).await?;

        // 4) Stage, commit, verify clean working tree.
        let msg = format!(
            "checkpoint({}): ws={} epoch={} rev={}",
            reason.as_str(),
            workspace_id,
            epoch,
            ctx_file.context_revision
        );
        self.stage_and_commit_workspace_dir(&dir, &msg).await?;
        let after_dirty_raw = self
            .run_git_raw(
                &dir,
                &[],
                &[
                    "--no-optional-locks",
                    "status",
                    "--porcelain",
                    "-uall",
                    "-z",
                ],
            )
            .await?;
        // A newly started ACP turn can concurrently append live session logs or runtime state
        // right after `report_acp_turn_status_fast` while the prior turn's checkpoint commit is
        // still finishing. Those live `.taskflow/` writes belong to the new turn's next checkpoint
        // and must not fail the prior turn's commit.
        let unexpected_after_dirty: Vec<String> =
            Self::parse_porcelain_dirty_paths(&after_dirty_raw)
                .into_iter()
                .filter(|p| {
                    p != ".taskflow/runtime_state.json"
                        && p != ".taskflow/data_repos.json"
                        && p != ".taskflow/runtime_epoch"
                        && !is_transient_taskflow_tmp(p)
                        && !is_taskflow_runtime_dir_path(p)
                        && !p.starts_with(".taskflow/sessions/")
                        && !p.starts_with(".taskflow/outcomes/")
                })
                .collect();
        if !unexpected_after_dirty.is_empty() {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "dirty files remained after commit in {workspace_id}: {}",
                unexpected_after_dirty.join(", ")
            )));
        }

        let sha = self.run_git(&dir, &[], &["rev-parse", "HEAD"]).await?;
        let branch = format!("ws/{workspace_id}/epoch-{epoch}");
        Ok(PreparedCheckpointCommit {
            workspace_id: workspace_id.to_string(),
            epoch,
            branch,
            sha,
            context_digest_sha256,
            context_file: ctx_file,
            sanitize_stats,
        })
    }

    async fn compute_commit_tree_digest(
        &self,
        dir: &Path,
        commit_sha: &str,
        retained_files_hashes: &BTreeMap<String, String>,
    ) -> TaskFlowResult<(String, u64)> {
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};

        let ls_out = build_tokio_git_command(dir)
            .await
            .args([
                "--no-optional-locks",
                "ls-tree",
                "-r",
                "-l",
                "-z",
                commit_sha,
            ])
            .stdin(std::process::Stdio::null())
            .output()
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("git ls-tree failed: {e}")))?;
        if !ls_out.status.success() {
            let stderr = String::from_utf8_lossy(&ls_out.stderr);
            return Err(TaskFlowError::GitSyncFailed(format!(
                "git ls-tree {commit_sha} failed: {}",
                stderr.trim()
            )));
        }

        let mut entries: Vec<(String, String)> = Vec::new();
        let mut retained_total_bytes: u64 = 0;
        for rec in ls_out.stdout.split(|&b| b == 0) {
            if rec.is_empty() {
                continue;
            }
            let Some(tab_pos) = rec.iter().position(|&b| b == b'\t') else {
                return Err(TaskFlowError::GitSyncFailed(
                    "git ls-tree emitted malformed record without tab separator".to_string(),
                ));
            };
            let meta = std::str::from_utf8(&rec[..tab_pos]).map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("git ls-tree non-utf8 metadata: {e}"))
            })?;
            let mut parts = meta.split_whitespace();
            let (Some(mode), Some(kind), Some(oid), Some(size_str)) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "git ls-tree malformed metadata: '{meta}'"
                )));
            };
            if kind != "blob" || (mode != "100644" && mode != "100755") {
                continue;
            }
            let rel = String::from_utf8_lossy(&rec[tab_pos + 1..]).replace('\\', "/");
            if is_context_digest_excluded_path(&rel) {
                continue;
            }
            if let Ok(sz) = size_str.parse::<u64>()
                && retained_files_hashes.contains_key(&rel)
            {
                retained_total_bytes = retained_total_bytes.saturating_add(sz);
            }
            entries.push((rel, oid.to_string()));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));

        let mut hasher = Sha256::new();
        if entries.is_empty() {
            return Ok((hex_encode_bytes(&hasher.finalize()), 0));
        }

        let mut child = build_tokio_git_command(dir)
            .await
            .args(["--no-optional-locks", "cat-file", "--batch"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("spawn git cat-file failed: {e}")))?;
        let mut stdin = child.stdin.take().ok_or_else(|| {
            TaskFlowError::GitSyncFailed("git cat-file stdin pipe unavailable".to_string())
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            TaskFlowError::GitSyncFailed("git cat-file stdout pipe unavailable".to_string())
        })?;
        let stderr = child.stderr.take();

        let oids_for_writer: Vec<String> = entries.iter().map(|(_, oid)| oid.clone()).collect();
        let writer = tokio::spawn(async move {
            for oid in oids_for_writer {
                stdin.write_all(oid.as_bytes()).await?;
                stdin.write_all(b"\n").await?;
            }
            stdin.shutdown().await?;
            Ok::<(), std::io::Error>(())
        });

        let mut reader = tokio::io::BufReader::new(stdout);
        let mut header_line = String::new();
        let mut buf = vec![0u8; 64 * 1024];
        for (rel, expected_oid) in &entries {
            header_line.clear();
            let n = reader.read_line(&mut header_line).await.map_err(|e| {
                TaskFlowError::GitSyncFailed(format!(
                    "git cat-file read header for '{rel}' failed: {e}"
                ))
            })?;
            if n == 0 {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "git cat-file unexpected EOF while reading '{rel}'"
                )));
            }
            let hdr = header_line.trim_end_matches(['\r', '\n']);
            let mut hp = hdr.split_whitespace();
            let (Some(got_oid), Some(got_type), Some(size_str)) = (hp.next(), hp.next(), hp.next())
            else {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "git cat-file malformed header for '{rel}': '{hdr}'"
                )));
            };
            if got_type != "blob" || got_oid != expected_oid.as_str() {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "git cat-file unexpected object for '{rel}': '{hdr}' (expected {expected_oid})"
                )));
            }
            let blob_size: u64 = size_str.parse().map_err(|e| {
                TaskFlowError::GitSyncFailed(format!(
                    "git cat-file invalid size for '{rel}' ('{size_str}'): {e}"
                ))
            })?;
            hasher.update(rel.as_bytes());
            hasher.update([0u8]);
            hasher.update(blob_size.to_be_bytes());
            hasher.update([0u8]);

            let mut remaining = blob_size;
            while remaining > 0 {
                let to_read = (remaining as usize).min(buf.len());
                reader.read_exact(&mut buf[..to_read]).await.map_err(|e| {
                    TaskFlowError::GitSyncFailed(format!(
                        "git cat-file read blob '{rel}' failed: {e}"
                    ))
                })?;
                hasher.update(&buf[..to_read]);
                remaining -= to_read as u64;
            }
            let mut nl = [0u8; 1];
            reader.read_exact(&mut nl).await.map_err(|e| {
                TaskFlowError::GitSyncFailed(format!(
                    "git cat-file read newline for '{rel}' failed: {e}"
                ))
            })?;
        }

        writer
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("cat-file writer join error: {e}")))?
            .map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("cat-file stdin write failed: {e}"))
            })?;
        let status = child
            .wait()
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("wait git cat-file failed: {e}")))?;
        if !status.success() {
            let mut err_bytes = Vec::new();
            if let Some(mut se) = stderr {
                let _ = se.read_to_end(&mut err_bytes).await;
            }
            let err_text = String::from_utf8_lossy(&err_bytes);
            return Err(TaskFlowError::GitSyncFailed(format!(
                "git cat-file exited with {status}: {}",
                err_text.trim()
            )));
        }

        Ok((hex_encode_bytes(&hasher.finalize()), retained_total_bytes))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn push_prepared_checkpoint_with_reconcile(
        &self,
        prepared: &mut PreparedCheckpointCommit,
        workspace_dir: &Path,
        retention_policy: &WorkspaceRetentionPolicy,
        git_repo_url: &str,
        scoped_git_token: Option<&str>,
    ) -> TaskFlowResult<CheckpointPushOutput> {
        let workspace_id = prepared.workspace_id.as_str();
        let epoch = prepared.epoch;
        let lock = self.lock_for_workspace(workspace_id).await;
        let _guard = lock.lock().await;

        let dir = workspace_dir.to_path_buf();
        if let Some(local_epoch) = Self::read_local_epoch_marker(&dir).await
            && local_epoch != epoch
        {
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} local epoch marker ({local_epoch}) != prepared checkpoint epoch ({epoch})"
            )));
        }
        let branch = prepared.branch.clone();
        let mut ctx_file = prepared.context_file.clone();
        let mut sanitize_stats = prepared.sanitize_stats.clone();
        let mut context_digest_sha256 = prepared.context_digest_sha256.clone();
        let mut sha = prepared.sha.clone();
        let current_head = self.run_git(&dir, &[], &["rev-parse", "HEAD"]).await?;
        if current_head != sha {
            let is_descendant = self
                .run_git(&dir, &[], &["merge-base", "--is-ancestor", &sha, "HEAD"])
                .await
                .is_ok();
            if !is_descendant {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace {workspace_id} HEAD ({current_head}) is not a descendant of prepared checkpoint ({sha})"
                )));
            }
            let ctx_spec = format!("{current_head}:.taskflow/context.json");
            let raw_ctx = self
                .run_git_raw(
                    &dir,
                    &[],
                    &["--no-optional-locks", "show", ctx_spec.as_str()],
                )
                .await?;
            let refreshed_ctx: WorkspaceContextFile =
                serde_json::from_str(&raw_ctx).map_err(|e| {
                    TaskFlowError::GitSyncFailed(format!(
                        "invalid committed context.json at {ctx_spec}: {e}"
                    ))
                })?;
            if refreshed_ctx.epoch != epoch {
                return Err(TaskFlowError::EpochFenced(format!(
                    "workspace {workspace_id} committed context epoch ({}) != prepared checkpoint epoch ({epoch})",
                    refreshed_ctx.epoch
                )));
            }
            let (refreshed_digest, retained_total_bytes) = self
                .compute_commit_tree_digest(
                    &dir,
                    &current_head,
                    &refreshed_ctx.retained_files_hashes,
                )
                .await?;
            let mut refreshed_stats = SanitizeStats {
                purged_ephemeral_count: 0,
                purged_paths: Vec::new(),
                retained_files_hashes: refreshed_ctx.retained_files_hashes.clone(),
                retained_total_bytes,
            };
            merge_purged_stats(&sanitize_stats, &mut refreshed_stats);
            sha = current_head;
            ctx_file = refreshed_ctx;
            sanitize_stats = refreshed_stats;
            context_digest_sha256 = refreshed_digest;
            prepared.sha = sha.clone();
            prepared.context_file = ctx_file.clone();
            prepared.sanitize_stats = sanitize_stats.clone();
            prepared.context_digest_sha256 = context_digest_sha256.clone();
        }
        if !git_repo_url.trim().is_empty() {
            let _ = self.ensure_git_origin(&dir, git_repo_url).await;
        }
        let auth = Self::resolve_git_auth_env(git_repo_url, scoped_git_token).await;
        const MAX_RECONCILE_ATTEMPTS: usize = 5;
        let mut attempt = 0usize;
        let mut ancestor_retry_used = false;
        loop {
            let refspec = format!("{sha}:refs/heads/{branch}");
            match self
                .run_git(&dir, &auth, &["push", "origin", &refspec])
                .await
            {
                Ok(_) => break,
                Err(push_err) => {
                    if is_git_auth_error(&push_err)
                        || !is_reconcilable_push_rejection(&push_err)
                        || attempt >= MAX_RECONCILE_ATTEMPTS
                    {
                        return Err(push_err);
                    }
                    attempt += 1;
                    if attempt >= 2 {
                        tokio::time::sleep(Duration::from_millis((attempt as u64 - 1) * 80)).await;
                    }
                    // Reconcile if Control advanced the epoch branch concurrently (e.g. ManualEdit while RUNNING).
                    let _ = self.ensure_git_origin(&dir, git_repo_url).await;
                    let fetch_spec = format!("+refs/heads/{branch}:refs/remotes/origin/{branch}");
                    let named_remote_ref = format!("refs/remotes/origin/{branch}");
                    let fetched_ref = match self
                        .run_git(&dir, &auth, &["fetch", "origin", &fetch_spec])
                        .await
                    {
                        Ok(_) => named_remote_ref.as_str(),
                        Err(primary_fetch_err) => {
                            if is_remote_unreachable_or_timeout_error(&primary_fetch_err) {
                                tracing::warn!(
                                    workspace_id = %workspace_id,
                                    epoch,
                                    attempt,
                                    branch = %branch,
                                    error = %primary_fetch_err,
                                    "checkpoint reconcile primary fetch hit auth/network error; skipping FETCH_HEAD fallback"
                                );
                                return Err(TaskFlowError::GitSyncFailed(format!(
                                    "checkpoint push failed ({push_err}) and auto-reconcile fetch failed: {primary_fetch_err}"
                                )));
                            }
                            tracing::warn!(
                                workspace_id = %workspace_id,
                                epoch,
                                attempt,
                                branch = %branch,
                                error = %primary_fetch_err,
                                "checkpoint reconcile fetch to refs/remotes failed; retrying via FETCH_HEAD"
                            );
                            let fallback_refspec = format!("refs/heads/{branch}");
                            if let Err(fallback_fetch_err) = self
                                .run_git(
                                    &dir,
                                    &auth,
                                    &[
                                        "fetch",
                                        "--refmap=",
                                        "--no-tags",
                                        "origin",
                                        &fallback_refspec,
                                    ],
                                )
                                .await
                            {
                                tracing::warn!(
                                    workspace_id = %workspace_id,
                                    epoch,
                                    attempt,
                                    branch = %branch,
                                    primary_error = %primary_fetch_err,
                                    fallback_error = %fallback_fetch_err,
                                    "checkpoint reconcile fallback fetch failed"
                                );
                                return Err(TaskFlowError::GitSyncFailed(format!(
                                    "checkpoint push failed ({push_err}) and auto-reconcile fetch failed: {fallback_fetch_err} (primary: {primary_fetch_err})"
                                )));
                            }
                            "FETCH_HEAD"
                        }
                    };
                    let remote_sha = match self
                        .run_git(&dir, &[], &["rev-parse", fetched_ref])
                        .await
                    {
                        Ok(s) => s,
                        Err(rev_err) => {
                            tracing::warn!(
                                workspace_id = %workspace_id,
                                epoch,
                                attempt,
                                fetched_ref = %fetched_ref,
                                error = %rev_err,
                                "checkpoint reconcile rev-parse failed after fetch"
                            );
                            return Err(TaskFlowError::GitSyncFailed(format!(
                                "checkpoint push failed ({push_err}) and auto-reconcile rev-parse failed: {rev_err}"
                            )));
                        }
                    };
                    let is_already_ancestor = remote_sha == sha
                        || self
                            .run_git(
                                &dir,
                                &[],
                                &["merge-base", "--is-ancestor", &remote_sha, "HEAD"],
                            )
                            .await
                            .is_ok();
                    if is_already_ancestor {
                        if ancestor_retry_used {
                            tracing::warn!(
                                workspace_id = %workspace_id,
                                epoch,
                                attempt,
                                remote_sha = %remote_sha,
                                local_sha = %sha,
                                "checkpoint reconcile saw remote ref already ancestor of HEAD repeatedly; aborting"
                            );
                            return Err(push_err);
                        }
                        ancestor_retry_used = true;
                        tracing::warn!(
                            workspace_id = %workspace_id,
                            epoch,
                            attempt,
                            remote_sha = %remote_sha,
                            local_sha = %sha,
                            "checkpoint reconcile saw remote ref already ancestor of HEAD; retrying push once"
                        );
                        continue;
                    }
                    let remote_ctx = self
                        .run_git_raw(
                            &dir,
                            &[],
                            &["show", &format!("{remote_sha}:.taskflow/context.json")],
                        )
                        .await
                        .ok()
                        .and_then(|s| serde_json::from_str::<WorkspaceContextFile>(&s).ok());
                    let remote_rev = remote_ctx.as_ref().map(|c| c.context_revision).unwrap_or(0);

                    // Commit any live .taskflow/ changes that landed between the initial commit and
                    // merge so `git merge` always starts from a clean working tree.
                    let pre_reconcile_msg = format!(
                        "checkpoint(pre-reconcile): ws={} epoch={} rev={}",
                        workspace_id, epoch, ctx_file.context_revision
                    );
                    let _ = self
                        .stage_and_commit_workspace_dir(&dir, &pre_reconcile_msg)
                        .await?;

                    if let Err(merge_err) = self
                        .run_git(
                            &dir,
                            &[],
                            &[
                                "merge",
                                "--no-commit",
                                "--no-ff",
                                "--allow-unrelated-histories",
                                &remote_sha,
                            ],
                        )
                        .await
                    {
                        let unmerged_raw = self
                            .run_git_raw(&dir, &[], &["diff", "--name-only", "--diff-filter=U"])
                            .await
                            .unwrap_or_default();
                        let unmerged: Vec<&str> = unmerged_raw
                            .lines()
                            .map(|l| l.trim())
                            .filter(|l| !l.is_empty())
                            .collect();
                        let short_remote: String = remote_sha.chars().take(8).collect();
                        let mut resolved = !unmerged.is_empty();
                        if resolved {
                            for p in unmerged {
                                if p.starts_with(".taskflow/") || p == ".gitignore" {
                                    // Internal metadata (e.g. context.json) is recomputed below; prefer local
                                    // or remote cleanly without creating conflict sidecars.
                                    let exists_local = self
                                        .run_git(
                                            &dir,
                                            &[],
                                            &["cat-file", "-e", &format!("HEAD:{p}")],
                                        )
                                        .await
                                        .is_ok();
                                    let exists_remote = self
                                        .run_git(
                                            &dir,
                                            &[],
                                            &["cat-file", "-e", &format!("{remote_sha}:{p}")],
                                        )
                                        .await
                                        .is_ok();
                                    let step_ok = if exists_local {
                                        self.run_git(&dir, &[], &["checkout", "--ours", "--", p])
                                            .await
                                            .is_ok()
                                            && self
                                                .run_git(&dir, &[], &["add", "--", p])
                                                .await
                                                .is_ok()
                                    } else if exists_remote {
                                        self.run_git(&dir, &[], &["checkout", &remote_sha, "--", p])
                                            .await
                                            .is_ok()
                                            && self
                                                .run_git(&dir, &[], &["add", "--", p])
                                                .await
                                                .is_ok()
                                    } else {
                                        self.run_git(
                                            &dir,
                                            &[],
                                            &["rm", "-f", "--ignore-unmatch", "--", p],
                                        )
                                        .await
                                        .is_ok()
                                    };
                                    if !step_ok {
                                        resolved = false;
                                        break;
                                    }
                                    continue;
                                }

                                // For user/authoritative files, never silently overwrite local changes with remote:
                                // preserve local version in place AND save remote version as a conflict sidecar
                                // under `artifacts/conflicts/` when both sides exist and differ.
                                let spec_remote = format!("{remote_sha}:{p}");
                                let exists_remote = self
                                    .run_git(&dir, &[], &["cat-file", "-e", &spec_remote])
                                    .await
                                    .is_ok();
                                let exists_local = self
                                    .run_git(&dir, &[], &["cat-file", "-e", &format!("HEAD:{p}")])
                                    .await
                                    .is_ok();
                                if exists_local
                                    && exists_remote
                                    && let Ok(remote_bytes) = build_tokio_git_command(&dir)
                                        .await
                                        .args(["show", &spec_remote])
                                        .stdin(std::process::Stdio::null())
                                        .output()
                                        .await
                                    && remote_bytes.status.success()
                                {
                                    let safe_rel = p.replace(['/', '\\'], "__");
                                    let sidecar_dir = dir.join("artifacts").join("conflicts");
                                    let _ = tokio::fs::create_dir_all(&sidecar_dir).await;
                                    let sidecar_path = sidecar_dir
                                        .join(format!("{safe_rel}.remote-{short_remote}"));
                                    let _ =
                                        tokio::fs::write(&sidecar_path, &remote_bytes.stdout).await;
                                    tracing::warn!(
                                        workspace_id = %workspace_id,
                                        path = %p,
                                        remote_sha = %short_remote,
                                        sidecar = %sidecar_path.display(),
                                        "checkpoint reconcile conflict: kept local file and saved remote copy"
                                    );
                                }
                                let step_ok = if exists_local {
                                    self.run_git(&dir, &[], &["checkout", "--ours", "--", p])
                                        .await
                                        .is_ok()
                                        && self.run_git(&dir, &[], &["add", "--", p]).await.is_ok()
                                } else if exists_remote {
                                    self.run_git(&dir, &[], &["checkout", &remote_sha, "--", p])
                                        .await
                                        .is_ok()
                                        && self.run_git(&dir, &[], &["add", "--", p]).await.is_ok()
                                } else {
                                    self.run_git(
                                        &dir,
                                        &[],
                                        &["rm", "-f", "--ignore-unmatch", "--", p],
                                    )
                                    .await
                                    .is_ok()
                                };
                                if !step_ok {
                                    resolved = false;
                                    break;
                                }
                            }
                        }
                        let remaining_unmerged = if resolved {
                            self.run_git_raw(&dir, &[], &["diff", "--name-only", "--diff-filter=U"])
                                .await
                                .map(|s| s.trim().to_string())
                                .unwrap_or_else(|_| "unresolved".to_string())
                        } else {
                            "unresolved".to_string()
                        };
                        if !resolved || !remaining_unmerged.is_empty() {
                            let _ = self.run_git(&dir, &[], &["merge", "--abort"]).await;
                            return Err(TaskFlowError::GitSyncFailed(format!(
                                "checkpoint push failed ({push_err}) and auto-reconcile merge failed: {merge_err}"
                            )));
                        }
                    }
                    let post_merge_res: TaskFlowResult<(SanitizeStats, String, String)> = async {
                        Self::ensure_workspace_layout(&dir).await?;
                        let merged_stats = enforce_workspace_sanitizer_async(
                            dir.clone(),
                            retention_policy.clone(),
                        )
                        .await?;
                        ctx_file.context_revision = ctx_file.context_revision.max(remote_rev + 1);
                        ctx_file.retained_files_hashes = merged_stats.retained_files_hashes.clone();
                        if ctx_file.process_data_anchor.is_none()
                            && let Some(rc) = remote_ctx
                        {
                            ctx_file.process_data_anchor = rc.process_data_anchor;
                        }
                        ctx_file.updated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
                        Self::write_context_file_atomic(&dir, &ctx_file).await?;
                        let next_digest = compute_context_digest_async(dir.clone()).await?;
                        let reconcile_msg = format!(
                            "checkpoint(reconcile): ws={} epoch={} rev={}",
                            workspace_id, epoch, ctx_file.context_revision
                        );
                        self.stage_and_commit_workspace_dir(&dir, &reconcile_msg)
                            .await?;
                        let next_sha = self.run_git(&dir, &[], &["rev-parse", "HEAD"]).await?;
                        Ok((merged_stats, next_digest, next_sha))
                    }
                    .await;
                    match post_merge_res {
                        Ok((mut merged_stats, next_digest, next_sha)) => {
                            merge_purged_stats(&sanitize_stats, &mut merged_stats);
                            sanitize_stats = merged_stats.clone();
                            context_digest_sha256 = next_digest.clone();
                            sha = next_sha.clone();
                            prepared.sanitize_stats = merged_stats;
                            prepared.context_digest_sha256 = next_digest;
                            prepared.sha = next_sha;
                            prepared.context_file = ctx_file.clone();
                        }
                        Err(err) => {
                            let _ = self.run_git(&dir, &[], &["merge", "--abort"]).await;
                            return Err(err);
                        }
                    }
                }
            }
        }

        self.invalidate_remote_probe_cache(workspace_id, Some(GitRepoScope::Workspace))
            .await;

        let workspace_stats = json!({
            "retained_file_count": sanitize_stats.retained_files_hashes.len(),
            "retained_total_bytes": sanitize_stats.retained_total_bytes,
            "purged_ephemeral_count": sanitize_stats.purged_ephemeral_count,
            "purged_ephemeral_paths": sanitize_stats.purged_paths,
        });

        drop(_guard);
        self.schedule_workspace_repack_if_needed(workspace_id, dir);

        Ok(CheckpointPushOutput {
            git_branch: branch,
            git_commit_sha: sha,
            context_digest_sha256,
            context_file: ctx_file,
            purged_ephemeral_count: sanitize_stats.purged_ephemeral_count,
            purged_ephemeral_paths: sanitize_stats.purged_paths,
            workspace_stats,
        })
    }

    pub async fn maybe_repack_workspace_repo_with_thresholds(
        &self,
        workspace_id: &str,
        workspace_dir: &Path,
        thresholds: GitRepackThresholds,
    ) -> TaskFlowResult<Option<GitRepackReport>> {
        WorkspaceRepackHandle {
            workspace_locks: Arc::clone(&self.workspace_locks),
            workspace_gc_locks: Arc::clone(&self.workspace_gc_locks),
            repack_state: Arc::clone(&self.repack_state),
            repack_inflight: Arc::clone(&self.repack_inflight),
            repack_cancels: Arc::clone(&self.repack_cancels),
        }
        .maybe_repack_workspace_repo_with_thresholds(workspace_id, workspace_dir, thresholds)
        .await
    }

    fn schedule_workspace_repack_if_needed(&self, workspace_id: &str, workspace_dir: PathBuf) {
        if let Ok(state) = self.repack_state.lock()
            && state
                .get(workspace_id)
                .is_some_and(|entry| entry.last_attempt.elapsed() < entry.cooldown)
        {
            return;
        }
        let inserted = self
            .repack_inflight
            .lock()
            .map(|mut set| set.insert(workspace_id.to_string()))
            .unwrap_or(false);
        if !inserted {
            return;
        }
        let handle_repack = WorkspaceRepackHandle {
            workspace_locks: Arc::clone(&self.workspace_locks),
            workspace_gc_locks: Arc::clone(&self.workspace_gc_locks),
            repack_state: Arc::clone(&self.repack_state),
            repack_inflight: Arc::clone(&self.repack_inflight),
            repack_cancels: Arc::clone(&self.repack_cancels),
        };
        let ws_id = workspace_id.to_string();
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            if let Ok(mut set) = self.repack_inflight.lock() {
                set.remove(&ws_id);
            }
            return;
        };
        rt.spawn(async move {
            let _inflight_guard = RepackInflightGuard {
                key: ws_id.clone(),
                inflight: Arc::clone(&handle_repack.repack_inflight),
            };
            let _ = handle_repack
                .maybe_repack_workspace_repo_with_thresholds(
                    &ws_id,
                    &workspace_dir,
                    GitRepackThresholds::default(),
                )
                .await;
        });
    }

    pub async fn gc_workspace(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        expected_epoch: i64,
    ) -> TaskFlowResult<GcWorkspaceResponse> {
        let lock = self.lock_for_workspace(workspace_id).await;
        let _guard = lock.lock().await;
        // Strict lock order: workspace_locks -> cancel inflight repack -> workspace_gc_locks
        self.cancel_inflight_workspace_repack(workspace_id);
        let gc_lock = self.gc_lock_for_workspace(workspace_id).await;
        let _gc_guard = gc_lock.write_owned().await;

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
                crate::runtime_resources::wipe_legacy_workspace_runtime_resources(dir);
                tokio::fs::remove_dir_all(dir).await.map_err(|e| {
                    TaskFlowError::Internal(format!("gc remove {:?} failed: {e}", dir))
                })?;
            }
        }
        let isolated_tmp = self.workspace_tmp_dir(workspace_id);
        if isolated_tmp.exists() {
            crate::runtime_resources::wipe_runtime_resources(&isolated_tmp);
            let _ = tokio::fs::remove_dir_all(&isolated_tmp).await;
        }
        let cache = self.cache_dir(workspace_id);
        if cache.exists() {
            let _ = tokio::fs::remove_dir_all(&cache).await;
        }
        let mut data_removed_or_absent = true;
        if let Ok(data_dir) = self.resolve_existing_data_dir(workspace_id, work_dir)
            && data_dir.exists()
        {
            if let Err(err) = tokio::fs::remove_dir_all(&data_dir).await {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    path = %data_dir.display(),
                    error = %err,
                    "gc_workspace failed removing process data dir; retaining binding meta"
                );
                data_removed_or_absent = false;
            }
        }
        if data_removed_or_absent
            && let Ok(binding_meta) = self.data_binding_meta_path(workspace_id)
            && binding_meta.exists()
        {
            let _ = tokio::fs::remove_file(&binding_meta).await;
        }
        self.invalidate_remote_probe_cache(workspace_id, None).await;
        self.remove_workspace_redactor(workspace_id, None);
        if let Ok(mut state) = self.repack_state.lock() {
            state.remove(workspace_id);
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
        let safe_ws_id = validate_workspace_id_segment(workspace_id)?;
        let workspaces_base = self.workspace_root.join("workspaces");
        let primary = self.workspace_dir(&safe_ws_id, work_dir);
        if primary.is_dir() {
            if let (Ok(canon_base), Ok(canon_dir)) = (
                fs::canonicalize(&workspaces_base),
                fs::canonicalize(&primary),
            ) {
                if canon_dir.starts_with(&canon_base) {
                    return Ok(primary);
                }
            }
        }
        let active_base = self.workspace_root.join("active");
        let legacy = active_base.join(&safe_ws_id);
        if legacy.is_dir() {
            if let (Ok(canon_base), Ok(canon_dir)) =
                (fs::canonicalize(&active_base), fs::canonicalize(&legacy))
            {
                if canon_dir.starts_with(&canon_base) {
                    return Ok(legacy);
                }
            }
        }
        Err(TaskFlowError::NotFound(format!(
            "workspace directory for '{safe_ws_id}' does not exist on node"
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
        if !final_meta.is_file() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "path '{clean}' is not a regular file"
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

    pub fn resolve_scoped_root_dir(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        scope: WorkspaceFileScope,
    ) -> TaskFlowResult<PathBuf> {
        match scope {
            WorkspaceFileScope::Workspace => {
                self.resolve_existing_workspace_dir(workspace_id, work_dir)
            }
            WorkspaceFileScope::Data => self.resolve_existing_data_dir(workspace_id, work_dir),
            WorkspaceFileScope::Tmp => {
                let d = self.workspace_tmp_dir(workspace_id);
                if !d.exists() {
                    fs::create_dir_all(&d).map_err(|e| {
                        TaskFlowError::Internal(format!("create workspace tmp_dir failed: {e}"))
                    })?;
                }
                Ok(d)
            }
        }
    }

    fn classify_scoped_entry(
        scope: WorkspaceFileScope,
        rel_path: &str,
    ) -> (WorkspaceFileZone, bool) {
        match scope {
            WorkspaceFileScope::Workspace => classify_workspace_file_zone(rel_path),
            WorkspaceFileScope::Data => {
                let hidden = rel_path.split('/').any(|s| s.starts_with('.'));
                (WorkspaceFileZone::ProcessData, hidden)
            }
            WorkspaceFileScope::Tmp => {
                let hidden = rel_path.split('/').any(|s| s.starts_with('.'));
                (WorkspaceFileZone::Tmp, hidden)
            }
        }
    }

    fn dir_has_visible_child(dir_path: &Path, include_hidden: bool) -> bool {
        let Ok(rd) = fs::read_dir(dir_path) else {
            return false;
        };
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
            if !include_hidden && name.starts_with('.') {
                continue;
            }
            return true;
        }
        false
    }

    fn detect_git_ignored_paths(root_dir: &Path, rel_paths: &[String]) -> HashSet<String> {
        if rel_paths.is_empty() {
            return HashSet::new();
        }
        if root_dir.join(".git").exists() {
            return Self::run_git_check_ignore(root_dir, rel_paths);
        }

        // `MULTI_SUBDIR` container: no `.git` at root_dir; group relative paths by nearest sub-repo `.git` ancestor.
        let mut out = HashSet::new();
        let mut dir_has_git: HashMap<PathBuf, bool> = HashMap::new();
        let mut grouped: HashMap<PathBuf, Vec<(String, String)>> = HashMap::new();

        for full_rel in rel_paths {
            let norm = full_rel.trim().replace('\\', "/");
            if norm == ".taskflow-data-repos.json" {
                out.insert(full_rel.clone());
                continue;
            }
            let segs: Vec<&str> = norm.split('/').filter(|s| !s.is_empty()).collect();
            if segs.len() < 2 {
                continue;
            }
            let mut prefix_path = root_dir.to_path_buf();
            let mut matched_repo_idx: Option<usize> = None;
            let max_probe = (segs.len() - 1).min(4);
            for (idx, seg) in segs.iter().take(max_probe).enumerate() {
                prefix_path.push(seg);
                let has_git = *dir_has_git
                    .entry(prefix_path.clone())
                    .or_insert_with(|| prefix_path.join(".git").exists());
                if has_git {
                    matched_repo_idx = Some(idx);
                    break;
                }
            }
            if let Some(idx) = matched_repo_idx {
                let repo_root: PathBuf = segs[..=idx]
                    .iter()
                    .fold(root_dir.to_path_buf(), |acc, s| acc.join(s));
                let sub_rel = segs[idx + 1..].join("/");
                if !sub_rel.is_empty() {
                    grouped
                        .entry(repo_root)
                        .or_default()
                        .push((sub_rel, full_rel.clone()));
                }
            }
        }

        for (repo_root, pairs) in grouped {
            let sub_paths: Vec<String> = pairs.iter().map(|(sub, _)| sub.clone()).collect();
            let matched = Self::run_git_check_ignore(&repo_root, &sub_paths);
            for (sub, full_rel) in pairs {
                if matched.contains(&sub) {
                    out.insert(full_rel);
                }
            }
        }
        out
    }

    fn run_git_check_ignore(repo_root: &Path, rel_paths: &[String]) -> HashSet<String> {
        use std::io::Write;
        if rel_paths.is_empty() || !repo_root.join(".git").exists() {
            return HashSet::new();
        }
        let Ok(mut child) = build_std_git_command(repo_root)
            .args(["check-ignore", "--stdin", "-z"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
        else {
            return HashSet::new();
        };
        let writer = child.stdin.take().map(|mut stdin| {
            let owned_paths = rel_paths.to_vec();
            std::thread::spawn(move || {
                for p in owned_paths {
                    if stdin.write_all(p.as_bytes()).is_err() || stdin.write_all(&[0]).is_err() {
                        break;
                    }
                }
            })
        });
        let out = child.wait_with_output();
        if let Some(handle) = writer {
            let _ = handle.join();
        }
        let Ok(out) = out else {
            return HashSet::new();
        };
        if !out.status.success() && out.stdout.is_empty() {
            return HashSet::new();
        }
        out.stdout
            .split(|&b| b == 0)
            .filter(|slice| !slice.is_empty())
            .map(|slice| {
                String::from_utf8_lossy(slice)
                    .trim_end_matches('/')
                    .to_string()
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn list_scoped_dir_live(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        scope: WorkspaceFileScope,
        dir: Option<&str>,
        include_hidden: bool,
        hide_ignored: bool,
        limit: usize,
        offset: usize,
    ) -> TaskFlowResult<ScopedDirListing> {
        let root_dir = self.resolve_scoped_root_dir(workspace_id, work_dir, scope)?;
        let clean_dir =
            normalize_and_validate_dir_path(dir).map_err(TaskFlowError::InvalidRequest)?;

        let canon_root = fs::canonicalize(&root_dir).map_err(|e| {
            TaskFlowError::NotFound(format!("scoped root {:?} unavailable: {e}", root_dir))
        })?;
        let target_dir = if clean_dir.is_empty() {
            root_dir.clone()
        } else {
            let mut cur = root_dir.clone();
            for seg in clean_dir.split('/') {
                cur.push(seg);
                let meta = fs::symlink_metadata(&cur).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        TaskFlowError::NotFound(format!("directory '{clean_dir}' not found"))
                    } else {
                        TaskFlowError::Internal(format!("stat '{clean_dir}' failed: {e}"))
                    }
                })?;
                if meta.file_type().is_symlink() {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "symlink directory access is not permitted: '{clean_dir}'"
                    )));
                }
            }
            cur
        };

        let canon_target = fs::canonicalize(&target_dir).map_err(|e| {
            TaskFlowError::NotFound(format!("directory '{clean_dir}' unavailable: {e}"))
        })?;
        if !canon_target.starts_with(&canon_root) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "directory '{clean_dir}' escapes root"
            )));
        }
        if !canon_target.is_dir() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "path '{clean_dir}' is not a directory"
            )));
        }

        let rd = fs::read_dir(&canon_target).map_err(|e| {
            TaskFlowError::Internal(format!("read_dir {:?} failed: {e}", canon_target))
        })?;

        struct RawChild {
            name: String,
            rel_path: String,
            full_path: PathBuf,
            is_dir: bool,
            zone: WorkspaceFileZone,
            hidden: bool,
        }

        let mut raw_items = Vec::new();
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
            if scope == WorkspaceFileScope::Data
                && clean_dir.is_empty()
                && name.eq_ignore_ascii_case(".taskflow-data-repos.json")
            {
                continue;
            }
            let rel_path = if clean_dir.is_empty() {
                name.clone()
            } else {
                format!("{clean_dir}/{name}")
            };
            let blocked_runtime = match scope {
                WorkspaceFileScope::Tmp => {
                    crate::runtime_resources::is_blocked_tmp_runtime_rel_path(&rel_path)
                        || crate::runtime_resources::is_blocked_control_runtime_rel_path(&rel_path)
                }
                WorkspaceFileScope::Workspace => {
                    crate::runtime_resources::is_blocked_workspace_runtime_rel_path(&rel_path)
                        || crate::runtime_resources::is_blocked_control_runtime_rel_path(&rel_path)
                }
                WorkspaceFileScope::Data => false,
            };
            if blocked_runtime {
                continue;
            }
            let (zone, hidden) = Self::classify_scoped_entry(scope, &rel_path);
            if hidden && !include_hidden {
                continue;
            }
            raw_items.push(RawChild {
                name,
                rel_path,
                full_path: item.path(),
                is_dir: ft.is_dir(),
                zone,
                hidden,
            });
        }

        let ignored_set = if hide_ignored || scope == WorkspaceFileScope::Data {
            let rel_list: Vec<String> = raw_items.iter().map(|i| i.rel_path.clone()).collect();
            Self::detect_git_ignored_paths(&canon_root, &rel_list)
        } else {
            HashSet::new()
        };
        if hide_ignored {
            raw_items.retain(|i| !ignored_set.contains(&i.rel_path));
        }

        raw_items.sort_by(|a, b| {
            b.is_dir
                .cmp(&a.is_dir)
                .then_with(|| {
                    a.name
                        .to_ascii_lowercase()
                        .cmp(&b.name.to_ascii_lowercase())
                })
                .then_with(|| a.name.cmp(&b.name))
        });

        let total_in_dir = raw_items.len();
        let bounded_limit = limit.clamp(1, 1000);
        let bounded_offset = offset.min(total_in_dir);
        let slice_end = (bounded_offset + bounded_limit).min(total_in_dir);
        let has_more = slice_end < total_in_dir;
        let next_offset = has_more.then_some(slice_end);

        let entries = raw_items[bounded_offset..slice_end]
            .iter()
            .map(|item| {
                let meta = fs::symlink_metadata(&item.full_path).ok();
                let size_bytes = if item.is_dir {
                    0
                } else {
                    meta.as_ref().map(|m| m.len()).unwrap_or(0)
                };
                let mtime = meta.as_ref().and_then(|m| m.modified().ok()).map(|t| {
                    chrono::DateTime::<Utc>::from(t)
                        .format("%Y-%m-%d %H:%M:%S UTC")
                        .to_string()
                });
                let has_children = item
                    .is_dir
                    .then(|| Self::dir_has_visible_child(&item.full_path, include_hidden));
                let ignored = ignored_set.contains(&item.rel_path);
                WorkspaceFileEntry {
                    name: item.name.clone(),
                    path: item.rel_path.clone(),
                    is_dir: item.is_dir,
                    zone: item.zone,
                    size_bytes,
                    mtime,
                    hidden: item.hidden,
                    has_children,
                    ignored,
                }
            })
            .collect();

        Ok(ScopedDirListing {
            root_display_path: normalize_workspace_path(root_dir),
            dir: clean_dir,
            entries,
            total_in_dir,
            has_more,
            next_offset,
            truncated: has_more,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search_scoped_files_live(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        scope: WorkspaceFileScope,
        query: &str,
        include_hidden: bool,
        hide_ignored: bool,
        limit: usize,
    ) -> TaskFlowResult<WorkspaceFileSearchResponse> {
        self.search_scoped_files_live_in_dir(
            workspace_id,
            work_dir,
            scope,
            None,
            query,
            include_hidden,
            hide_ignored,
            limit,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search_scoped_files_live_in_dir(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        scope: WorkspaceFileScope,
        sub_prefix: Option<&str>,
        query: &str,
        include_hidden: bool,
        hide_ignored: bool,
        limit: usize,
    ) -> TaskFlowResult<WorkspaceFileSearchResponse> {
        const MAX_VISITED: usize = 20_000;
        const MAX_DEPTH: usize = 16;
        const COMMON_IGNORED_DIRS: &[&str] = &[
            "node_modules",
            "target",
            ".venv",
            "venv",
            "__pycache__",
            ".pytest_cache",
            ".mypy_cache",
            "dist",
        ];

        let root_dir = self.resolve_scoped_root_dir(workspace_id, work_dir, scope)?;
        let q_lower = query.trim().to_ascii_lowercase();
        let bounded_limit = limit.clamp(1, 200);
        if q_lower.is_empty() {
            return Ok(WorkspaceFileSearchResponse {
                workspace_id: workspace_id.to_string(),
                scope,
                source: WorkspaceFileSource::AgentLive,
                query: query.to_string(),
                entries: Vec::new(),
                truncated: false,
            });
        }

        let mut stack: Vec<(PathBuf, String, usize)> = if let Some(raw_sub) =
            sub_prefix.map(str::trim).filter(|s| !s.is_empty())
        {
            let clean_sub = normalize_and_validate_dir_path(Some(raw_sub))
                .map_err(TaskFlowError::InvalidRequest)?;
            if clean_sub.is_empty() {
                vec![(root_dir.clone(), String::new(), 0)]
            } else {
                let canon_root = fs::canonicalize(&root_dir).map_err(|e| {
                    TaskFlowError::NotFound(format!("scoped root {:?} unavailable: {e}", root_dir))
                })?;
                let mut cur = root_dir.clone();
                let mut exists = true;
                for seg in clean_sub.split('/') {
                    cur.push(seg);
                    match fs::symlink_metadata(&cur) {
                        Ok(meta) if meta.file_type().is_symlink() => {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "symlink directory access is not permitted: '{clean_sub}'"
                            )));
                        }
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            exists = false;
                            break;
                        }
                        Err(e) => {
                            return Err(TaskFlowError::Internal(format!(
                                "stat '{clean_sub}' failed: {e}"
                            )));
                        }
                    }
                }
                if !exists {
                    return Ok(WorkspaceFileSearchResponse {
                        workspace_id: workspace_id.to_string(),
                        scope,
                        source: WorkspaceFileSource::AgentLive,
                        query: query.to_string(),
                        entries: Vec::new(),
                        truncated: false,
                    });
                }
                let canon_sub = fs::canonicalize(&cur).map_err(|e| {
                    TaskFlowError::NotFound(format!("directory '{clean_sub}' unavailable: {e}"))
                })?;
                if !canon_sub.starts_with(&canon_root) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "directory '{clean_sub}' escapes root"
                    )));
                }
                vec![(cur, clean_sub, 0)]
            }
        } else {
            vec![(root_dir.clone(), String::new(), 0)]
        };

        let mut matches = Vec::new();
        let mut truncated = false;
        let mut visited = 0usize;

        while let Some((dir_path, rel_prefix, depth)) = stack.pop() {
            if truncated {
                break;
            }
            if depth > MAX_DEPTH || visited >= MAX_VISITED {
                if visited >= MAX_VISITED {
                    truncated = true;
                }
                continue;
            }
            let Ok(rd) = fs::read_dir(&dir_path) else {
                continue;
            };
            let mut subdirs = Vec::new();
            let mut batch_items = Vec::new();
            for item in rd.flatten() {
                visited += 1;
                if visited > MAX_VISITED {
                    truncated = true;
                    break;
                }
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
                if scope == WorkspaceFileScope::Data
                    && rel_prefix.is_empty()
                    && name.eq_ignore_ascii_case(".taskflow-data-repos.json")
                {
                    continue;
                }
                let is_dir = ft.is_dir();
                if hide_ignored && is_dir && COMMON_IGNORED_DIRS.contains(&name.as_str()) {
                    continue;
                }
                let rel_path = if rel_prefix.is_empty() {
                    name.clone()
                } else {
                    format!("{rel_prefix}/{name}")
                };
                let blocked_runtime = match scope {
                    WorkspaceFileScope::Tmp => {
                        crate::runtime_resources::is_blocked_tmp_runtime_rel_path(&rel_path)
                            || crate::runtime_resources::is_blocked_control_runtime_rel_path(
                                &rel_path,
                            )
                    }
                    WorkspaceFileScope::Workspace => {
                        crate::runtime_resources::is_blocked_workspace_runtime_rel_path(&rel_path)
                            || crate::runtime_resources::is_blocked_control_runtime_rel_path(
                                &rel_path,
                            )
                    }
                    WorkspaceFileScope::Data => false,
                };
                if blocked_runtime {
                    continue;
                }
                let (zone, hidden) = Self::classify_scoped_entry(scope, &rel_path);
                if hidden && !include_hidden {
                    continue;
                }
                batch_items.push((name, rel_path, item.path(), is_dir, zone, hidden));
            }

            let ignored_set = if hide_ignored && batch_items.len() <= 512 {
                let paths: Vec<String> = batch_items.iter().map(|x| x.1.clone()).collect();
                Self::detect_git_ignored_paths(&root_dir, &paths)
            } else {
                HashSet::new()
            };

            batch_items.sort_by(|a, b| b.3.cmp(&a.3).then_with(|| a.0.cmp(&b.0)));
            for (name, rel_path, full_path, is_dir, zone, hidden) in batch_items {
                let ignored = ignored_set.contains(&rel_path);
                if hide_ignored && ignored {
                    continue;
                }
                if rel_path.to_ascii_lowercase().contains(&q_lower) {
                    if matches.len() < bounded_limit {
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
                        matches.push(WorkspaceFileEntry {
                            name,
                            path: rel_path.clone(),
                            is_dir,
                            zone,
                            size_bytes,
                            mtime,
                            hidden,
                            has_children: is_dir
                                .then(|| Self::dir_has_visible_child(&full_path, include_hidden)),
                            ignored,
                        });
                    } else {
                        truncated = true;
                        break;
                    }
                }
                if is_dir && depth < MAX_DEPTH {
                    subdirs.push((full_path, rel_path, depth + 1));
                }
            }
            if truncated {
                break;
            }
            for sub in subdirs.into_iter().rev() {
                stack.push(sub);
            }
        }

        Ok(WorkspaceFileSearchResponse {
            workspace_id: workspace_id.to_string(),
            scope,
            source: WorkspaceFileSource::AgentLive,
            query: query.to_string(),
            entries: matches,
            truncated,
        })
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
                if crate::runtime_resources::is_blocked_workspace_runtime_rel_path(&rel_path)
                    || crate::runtime_resources::is_blocked_control_runtime_rel_path(&rel_path)
                {
                    continue;
                }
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
                    has_children: is_dir
                        .then(|| Self::dir_has_visible_child(&full_path, include_hidden)),
                    ignored: false,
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

    #[allow(clippy::too_many_arguments)]
    pub fn list_scoped_dir_recursive_live(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        scope: WorkspaceFileScope,
        dir: Option<&str>,
        include_hidden: bool,
        skip_ephemeral_and_vendor: bool,
        max_entries: usize,
    ) -> TaskFlowResult<(PathBuf, String, Vec<WorkspaceFileEntry>, bool)> {
        const SKIP_IGNORED_DIRS: &[&str] = &[
            "node_modules",
            "target",
            ".venv",
            "venv",
            "__pycache__",
            ".pytest_cache",
            ".mypy_cache",
            "dist",
            "build",
            ".next",
            "tmp",
            ".taskflow",
        ];
        let bounded_limit = max_entries.clamp(1, 5000);
        let root_dir = self.resolve_scoped_root_dir(workspace_id, work_dir, scope)?;
        let clean_dir =
            normalize_and_validate_dir_path(dir).map_err(TaskFlowError::InvalidRequest)?;

        let canon_root = fs::canonicalize(&root_dir).map_err(|e| {
            TaskFlowError::NotFound(format!("scoped root {:?} unavailable: {e}", root_dir))
        })?;
        let target_dir = if clean_dir.is_empty() {
            root_dir.clone()
        } else {
            let mut cur = root_dir.clone();
            for seg in clean_dir.split('/') {
                cur.push(seg);
                let meta = fs::symlink_metadata(&cur).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        TaskFlowError::NotFound(format!("directory '{clean_dir}' not found"))
                    } else {
                        TaskFlowError::Internal(format!("stat '{clean_dir}' failed: {e}"))
                    }
                })?;
                if meta.file_type().is_symlink() {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "symlink directory access is not permitted: '{clean_dir}'"
                    )));
                }
            }
            cur
        };

        let canon_target = fs::canonicalize(&target_dir).map_err(|e| {
            TaskFlowError::NotFound(format!("directory '{clean_dir}' unavailable: {e}"))
        })?;
        if !canon_target.starts_with(&canon_root) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "directory '{clean_dir}' escapes root"
            )));
        }
        if !canon_target.is_dir() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "path '{clean_dir}' is not a directory"
            )));
        }

        let mut entries = Vec::new();
        let mut truncated = false;
        let mut stack: Vec<(PathBuf, String)> = vec![(canon_target, clean_dir.clone())];

        while let Some((dir_path, rel_prefix)) = stack.pop() {
            let rd = fs::read_dir(&dir_path).map_err(|e| {
                TaskFlowError::Internal(format!("read_dir {:?} failed: {e}", dir_path))
            })?;
            let mut dir_items = Vec::new();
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
                if scope == WorkspaceFileScope::Data
                    && rel_prefix.is_empty()
                    && name.eq_ignore_ascii_case(".taskflow-data-repos.json")
                {
                    continue;
                }
                let is_dir = ft.is_dir();
                if skip_ephemeral_and_vendor
                    && is_dir
                    && SKIP_IGNORED_DIRS
                        .iter()
                        .any(|d| d.eq_ignore_ascii_case(&name))
                {
                    continue;
                }
                let rel_path = if rel_prefix.is_empty() {
                    name.clone()
                } else {
                    format!("{rel_prefix}/{name}")
                };
                let blocked_runtime = match scope {
                    WorkspaceFileScope::Tmp => {
                        crate::runtime_resources::is_blocked_tmp_runtime_rel_path(&rel_path)
                            || crate::runtime_resources::is_blocked_control_runtime_rel_path(
                                &rel_path,
                            )
                    }
                    WorkspaceFileScope::Workspace => {
                        crate::runtime_resources::is_blocked_workspace_runtime_rel_path(&rel_path)
                            || crate::runtime_resources::is_blocked_control_runtime_rel_path(
                                &rel_path,
                            )
                    }
                    WorkspaceFileScope::Data => false,
                };
                if blocked_runtime {
                    continue;
                }
                let (zone, hidden) = Self::classify_scoped_entry(scope, &rel_path);
                if hidden && !include_hidden {
                    continue;
                }
                if skip_ephemeral_and_vendor
                    && matches!(zone, WorkspaceFileZone::Tmp | WorkspaceFileZone::System)
                {
                    continue;
                }
                dir_items.push((name, rel_path, item.path(), is_dir, zone, hidden));
            }
            if skip_ephemeral_and_vendor
                && scope == WorkspaceFileScope::Data
                && !dir_items.is_empty()
            {
                let rel_paths: Vec<String> = dir_items
                    .iter()
                    .map(|(_, rel_path, _, _, _, _)| rel_path.clone())
                    .collect();
                let mut ignored_set = HashSet::new();
                for chunk in rel_paths.chunks(256) {
                    ignored_set.extend(Self::detect_git_ignored_paths(&canon_root, chunk));
                }
                if !ignored_set.is_empty() {
                    dir_items.retain(|(_, rel_path, _, _, _, _)| !ignored_set.contains(rel_path));
                }
            }
            dir_items.sort_by(|a, b| b.3.cmp(&a.3).then_with(|| a.0.cmp(&b.0)));

            let mut subdirs_to_push = Vec::new();
            for (name, rel_path, full_path, is_dir, zone, hidden) in dir_items {
                if entries.len() >= bounded_limit {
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
                    has_children: None,
                    ignored: false,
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

        Ok((
            normalize_workspace_path(root_dir),
            clean_dir,
            entries,
            truncated,
        ))
    }

    pub fn read_workspace_file_preview_live(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        rel_path: &str,
        mode: Option<&str>,
        max_bytes: Option<u64>,
    ) -> TaskFlowResult<WorkspaceFileContentResponse> {
        self.read_scoped_file_preview_live(
            workspace_id,
            work_dir,
            WorkspaceFileScope::Workspace,
            rel_path,
            mode,
            max_bytes,
        )
    }

    pub fn read_scoped_file_preview_live(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        scope: WorkspaceFileScope,
        rel_path: &str,
        mode: Option<&str>,
        max_bytes: Option<u64>,
    ) -> TaskFlowResult<WorkspaceFileContentResponse> {
        const MAX_BINARY_HASH_BYTES: u64 = 32 * 1024 * 1024;
        const MAX_TEXT_HASH_BYTES: u64 = 1024 * 1024;
        let root_dir = self.resolve_scoped_root_dir(workspace_id, work_dir, scope)?;
        let (clean_rel, safe_path) = self.resolve_safe_file_path(&root_dir, rel_path)?;
        if matches!(
            scope,
            WorkspaceFileScope::Workspace | WorkspaceFileScope::Tmp
        ) {
            let ws_dir = self.workspace_dir(workspace_id, work_dir);
            let tmp_dir = self.workspace_tmp_dir(workspace_id);
            if crate::runtime_resources::is_blocked_runtime_secret_path(
                &ws_dir,
                Some(&tmp_dir),
                &safe_path,
            ) || crate::runtime_resources::is_blocked_control_runtime_file(&ws_dir, &safe_path)
            {
                return Err(TaskFlowError::InvalidRequest(
                    "access to runtime SSH private key or secret file is forbidden".to_string(),
                ));
            }
        }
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
        let (zone, _) = Self::classify_scoped_entry(scope, &clean_rel);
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
    ) -> TaskFlowResult<(fs::File, String, String)> {
        self.open_scoped_file_for_download_live(
            workspace_id,
            work_dir,
            WorkspaceFileScope::Workspace,
            rel_path,
        )
    }

    pub fn open_scoped_file_for_download_live(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        scope: WorkspaceFileScope,
        rel_path: &str,
    ) -> TaskFlowResult<(fs::File, String, String)> {
        let root_dir = self.resolve_scoped_root_dir(workspace_id, work_dir, scope)?;
        let (clean_rel, safe_path) = self.resolve_safe_file_path(&root_dir, rel_path)?;
        if matches!(
            scope,
            WorkspaceFileScope::Workspace | WorkspaceFileScope::Tmp
        ) {
            let ws_dir = self.workspace_dir(workspace_id, work_dir);
            let tmp_dir = self.workspace_tmp_dir(workspace_id);
            if crate::runtime_resources::is_blocked_runtime_secret_path(
                &ws_dir,
                Some(&tmp_dir),
                &safe_path,
            ) || crate::runtime_resources::is_blocked_control_runtime_file(&ws_dir, &safe_path)
            {
                return Err(TaskFlowError::InvalidRequest(
                    "access to runtime SSH private key or secret file is forbidden".to_string(),
                ));
            }
        }
        let file = fs::File::open(&safe_path)
            .map_err(|e| TaskFlowError::Internal(format!("open '{clean_rel}' failed: {e}")))?;
        let meta = file
            .metadata()
            .map_err(|e| TaskFlowError::Internal(format!("stat '{clean_rel}' failed: {e}")))?;
        if !meta.is_file() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "path '{clean_rel}' is not a regular file"
            )));
        }
        let content_disposition = build_content_disposition_attachment(&clean_rel);
        let mime_type = guess_mime_type(&clean_rel).to_string();
        Ok((file, content_disposition, mime_type))
    }

    /// Fail-closed physical existence check for context refresh audit candidate paths.
    /// Rejects traversal, absolute/control paths, `.git`/`.taskflow`, and any symlink segment.
    pub fn verify_workspace_paths(
        &self,
        workspace_id: &str,
        work_dir: Option<&str>,
        items: &[taskflow_proto::AgentVerifyPathItem],
    ) -> TaskFlowResult<taskflow_proto::AgentVerifyPathsResponse> {
        const MAX_ITEMS: usize = 256;
        if items.len() > MAX_ITEMS {
            return Err(TaskFlowError::InvalidRequest(format!(
                "verify-paths batch exceeds max {MAX_ITEMS} items"
            )));
        }
        let ws_dir_opt = self
            .resolve_existing_workspace_dir(workspace_id, work_dir)
            .ok();
        let data_dir_opt = self.resolve_existing_data_dir(workspace_id, work_dir).ok();
        let repo_mounts: Vec<(String, String)> = ws_dir_opt
            .as_ref()
            .and_then(|wd| fs::read_to_string(wd.join(".taskflow/data_repos.json")).ok())
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
            .and_then(|val| val.get("repos").and_then(|v| v.as_array()).cloned())
            .map(|arr| {
                arr.into_iter()
                    .filter_map(|v| {
                        let rid = v.get("repo_id")?.as_str()?.trim().to_ascii_lowercase();
                        let mount = v
                            .get("mount_path")
                            .and_then(|m| m.as_str())
                            .unwrap_or(&rid)
                            .trim()
                            .replace('\\', "/")
                            .trim_matches('/')
                            .to_string();
                        (!rid.is_empty() && !mount.is_empty()).then_some((rid, mount))
                    })
                    .collect()
            })
            .unwrap_or_default();

        let check_under_root = |root: &Path,
                                clean: &str,
                                kind: taskflow_proto::AgentVerifyPathKind|
         -> Result<bool, &'static str> {
            let Ok(canon_root) = fs::canonicalize(root) else {
                return Err("root unavailable");
            };
            let mut cur = root.to_path_buf();
            for seg in clean.split('/') {
                cur.push(seg);
                let meta = match fs::symlink_metadata(&cur) {
                    Ok(m) => m,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err("not found"),
                    Err(_) => return Err("stat failed"),
                };
                if meta.file_type().is_symlink() {
                    return Err("symlink rejected");
                }
            }
            let final_meta = fs::symlink_metadata(&cur).map_err(|_| "stat failed")?;
            let canon_target = fs::canonicalize(&cur).map_err(|_| "canonicalize failed")?;
            if !canon_target.starts_with(&canon_root) {
                return Err("path escapes root");
            }
            let is_dir = final_meta.is_dir();
            if kind == taskflow_proto::AgentVerifyPathKind::File && !final_meta.is_file() {
                return Err("not a regular file");
            }
            if kind == taskflow_proto::AgentVerifyPathKind::FileOrDir
                && !final_meta.is_file()
                && !is_dir
            {
                return Err("not a regular file or dir");
            }
            Ok(is_dir)
        };

        let mut results = Vec::with_capacity(items.len());
        for item in items {
            let raw = item.path.trim().replace('\\', "/");
            let mut clean = raw.as_str();
            while let Some(rest) = clean.strip_prefix("./") {
                clean = rest;
            }
            let clean = clean.trim_end_matches('/');
            let invalid_reason = if clean.is_empty()
                || clean.starts_with('/')
                || clean.len() > 240
                || clean.chars().any(|c| c.is_control())
                || (clean.len() >= 2
                    && clean.as_bytes()[0].is_ascii_alphabetic()
                    && clean.as_bytes()[1] == b':')
                || clean.split('/').any(|seg| {
                    seg.is_empty()
                        || seg == "."
                        || seg == ".."
                        || seg.eq_ignore_ascii_case(".git")
                        || seg.eq_ignore_ascii_case(".taskflow")
                }) {
                Some("invalid relative path")
            } else {
                None
            };
            if let Some(reason) = invalid_reason {
                results.push(taskflow_proto::AgentVerifyPathResult {
                    path: item.path.clone(),
                    exists: false,
                    is_dir: false,
                    scope: None,
                    repo_id: None,
                    reason: Some(reason.to_string()),
                });
                continue;
            }

            let matched_repo_id = repo_mounts
                .iter()
                .filter_map(|(rid, m)| {
                    let ml = m.to_ascii_lowercase();
                    let cl = clean.to_ascii_lowercase();
                    (cl == ml || cl.starts_with(&format!("{ml}/")))
                        .then_some((ml.len(), rid.clone()))
                })
                .max_by_key(|(len, _)| *len)
                .map(|(_, rid)| rid);

            let mut matched: Option<taskflow_proto::AgentVerifyPathResult> = None;
            let mut last_reason = "not found";
            if let Some(ref ws_root) = ws_dir_opt {
                match check_under_root(ws_root, clean, item.kind) {
                    Ok(is_dir) => {
                        matched = Some(taskflow_proto::AgentVerifyPathResult {
                            path: item.path.clone(),
                            exists: true,
                            is_dir,
                            scope: Some("workspace".to_string()),
                            repo_id: None,
                            reason: None,
                        });
                    }
                    Err(r) => last_reason = r,
                }
            }
            if matched.is_none()
                && last_reason != "symlink rejected"
                && last_reason != "path escapes root"
                && let Some(ref data_root) = data_dir_opt
            {
                match check_under_root(data_root, clean, item.kind) {
                    Ok(is_dir) => {
                        matched = Some(taskflow_proto::AgentVerifyPathResult {
                            path: item.path.clone(),
                            exists: true,
                            is_dir,
                            scope: Some("data".to_string()),
                            repo_id: matched_repo_id.or_else(|| Some("default".to_string())),
                            reason: None,
                        });
                    }
                    Err(r) => last_reason = r,
                }
            }

            results.push(
                matched.unwrap_or_else(|| taskflow_proto::AgentVerifyPathResult {
                    path: item.path.clone(),
                    exists: false,
                    is_dir: false,
                    scope: None,
                    repo_id: None,
                    reason: Some(last_reason.to_string()),
                }),
            );
        }

        Ok(taskflow_proto::AgentVerifyPathsResponse { results })
    }

    fn parse_porcelain_dirty_paths(porcelain_z_out: &str) -> HashSet<String> {
        let mut set = HashSet::new();
        let mut iter = porcelain_z_out.split('\0');
        while let Some(rec) = iter.next() {
            if rec.len() < 4 {
                continue;
            }
            let status_xy = &rec[..2];
            let raw_path = &rec[3..];
            if status_xy.starts_with('R') || status_xy.starts_with('C') {
                // Skip original path token following rename/copy in -z output.
                let _ = iter.next();
            }
            let normalized = raw_path.trim_end_matches('/').replace('\\', "/");
            if !normalized.is_empty() {
                set.insert(normalized);
            }
        }
        set
    }

    fn read_preview_text_and_sha(
        &self,
        ws_dir: &Path,
        rel_path: &str,
    ) -> (Option<String>, Option<String>) {
        const MAX_DIFF_PREVIEW_BYTES: usize = 256 * 1024;
        const MAX_CONFLICT_HASH_BYTES: u64 = 16 * 1024 * 1024;
        let Ok((_, safe_path)) = self.resolve_safe_file_path(ws_dir, rel_path) else {
            return (None, None);
        };
        if crate::runtime_resources::is_blocked_runtime_secret_path(ws_dir, None, &safe_path)
            || crate::runtime_resources::is_blocked_control_runtime_file(ws_dir, &safe_path)
        {
            return (None, None);
        }
        let Ok(mut file) = fs::File::open(&safe_path) else {
            return (None, None);
        };
        let Ok(meta) = file.metadata() else {
            return (None, None);
        };
        if !meta.is_file() {
            return (None, None);
        }

        let mut preview_buf = Vec::with_capacity((meta.len() as usize).min(MAX_DIFF_PREVIEW_BYTES));
        if file
            .by_ref()
            .take(MAX_DIFF_PREVIEW_BYTES as u64)
            .read_to_end(&mut preview_buf)
            .is_err()
        {
            return (None, None);
        }

        let sha = if meta.len() <= MAX_CONFLICT_HASH_BYTES {
            let mut hasher = Sha256::new();
            hasher.update(&preview_buf);
            let mut hbuf = [0u8; 64 * 1024];
            let mut ok = true;
            loop {
                match file.read(&mut hbuf) {
                    Ok(0) => break,
                    Ok(n) => hasher.update(&hbuf[..n]),
                    Err(_) => {
                        ok = false;
                        break;
                    }
                }
            }
            ok.then(|| hex_encode_bytes(&hasher.finalize()))
        } else {
            None
        };

        let text = if detect_is_binary(rel_path, &preview_buf) {
            None
        } else {
            Some(decode_bounded_utf8_preview(
                &preview_buf,
                false,
                meta.len() > MAX_DIFF_PREVIEW_BYTES as u64,
            ))
        };
        (text, sha)
    }

    pub async fn sync_workspace_files_live(
        &self,
        req: &SyncWorkspaceFilesRequest,
    ) -> TaskFlowResult<SyncWorkspaceFilesResponse> {
        let safe_ws_id = validate_workspace_id_segment(&req.workspace_id)?;
        let lock = self.lock_for_workspace(&safe_ws_id).await;
        let _guard = lock.lock().await;

        let dir = self.resolve_existing_workspace_dir(&safe_ws_id, req.work_dir.as_deref())?;
        self.ensure_git_origin(&dir, &req.git_repo_url).await?;
        let auth =
            Self::resolve_git_auth_env(&req.git_repo_url, req.scoped_git_token.as_deref()).await;
        let branch = format!("ws/{}/epoch-{}", safe_ws_id, req.epoch);
        let refspec = format!("refs/heads/{branch}:refs/remotes/origin/{branch}");

        // Fetch remote commits into remotes/origin (and explicit commit if needed).
        let _ = self
            .run_git(&dir, &auth, &["fetch", "origin", &refspec])
            .await;
        if self
            .run_git(&dir, &[], &["cat-file", "-e", &req.target_commit_sha])
            .await
            .is_err()
        {
            self.run_git(&dir, &auth, &["fetch", "origin", &req.target_commit_sha])
                .await?;
        }

        let dirty_raw = self
            .run_git_raw(
                &dir,
                &[],
                &[
                    "--no-optional-locks",
                    "status",
                    "--porcelain",
                    "-uall",
                    "-z",
                ],
            )
            .await?;
        let dirty_paths = Self::parse_porcelain_dirty_paths(&dirty_raw);

        if !req.force_overwrite && !dirty_paths.is_empty() {
            let mut candidate_targets: HashSet<String> = req
                .changed_paths
                .iter()
                .map(|p| p.trim().replace('\\', "/"))
                .filter(|p| !p.is_empty())
                .collect();
            if let Ok(diff_out) = self
                .run_git_raw(
                    &dir,
                    &[],
                    &["diff", "--name-only", "-z", "HEAD", &req.target_commit_sha],
                )
                .await
            {
                for line in diff_out.split('\0') {
                    let p = line.trim().replace('\\', "/");
                    if !p.is_empty() && p != ".taskflow/context.json" {
                        candidate_targets.insert(p);
                    }
                }
            }

            let mut conflict_paths: Vec<String> = dirty_paths
                .iter()
                .filter(|dp| {
                    if candidate_targets.is_empty() {
                        *dp != ".taskflow/context.json"
                    } else {
                        candidate_targets.iter().any(|tp| {
                            *dp == tp
                                || dp.starts_with(&format!("{tp}/"))
                                || tp.starts_with(&format!("{dp}/"))
                        })
                    }
                })
                .cloned()
                .collect();
            conflict_paths.sort();
            conflict_paths.dedup();

            if !conflict_paths.is_empty() {
                let mut conflicts = Vec::with_capacity(conflict_paths.len());
                for cpath in &conflict_paths {
                    let spec = format!("{}:{cpath}", req.target_commit_sha);
                    let control_content = self.run_git_raw(&dir, &[], &["show", &spec]).await.ok();
                    let (node_content, node_sha256) = self.read_preview_text_and_sha(&dir, cpath);
                    conflicts.push(ConflictFileDetail {
                        path: cpath.clone(),
                        control_content,
                        node_content,
                        node_sha256,
                    });
                }
                let head_sha = self.read_head_sha(&dir).await.unwrap_or_default();
                let digest = compute_context_digest_async(dir.clone()).await?;
                return Ok(SyncWorkspaceFilesResponse {
                    workspace_id: safe_ws_id,
                    epoch: req.epoch,
                    synced_commit_sha: head_sha,
                    context_digest_sha256: digest,
                    conflict_paths,
                    conflicts,
                });
            }
        }

        if req.force_overwrite {
            // Collect tracked/target tree paths so force_overwrite only removes colliding paths and keeps
            // unrelated local untracked files (e.g. `artifacts/` or user scratch notes) intact.
            let mut target_paths: HashSet<String> = req
                .changed_paths
                .iter()
                .map(|p| p.trim().replace('\\', "/"))
                .filter(|p| !p.is_empty())
                .collect();
            target_paths.insert(".taskflow/context.json".to_string());
            if let Ok(ls_out) = self
                .run_git_raw(
                    &dir,
                    &[],
                    &["ls-tree", "-r", "-z", "--name-only", &req.target_commit_sha],
                )
                .await
            {
                for entry in ls_out.split('\0') {
                    let clean = entry.trim().replace('\\', "/");
                    if !clean.is_empty() {
                        target_paths.insert(clean);
                    }
                }
            }
            if let Ok(head_ls) = self.run_git_raw(&dir, &[], &["ls-files", "-z"]).await {
                for entry in head_ls.split('\0') {
                    let clean = entry.trim().replace('\\', "/");
                    if !clean.is_empty() {
                        target_paths.insert(clean);
                    }
                }
            }

            for dirty in &dirty_paths {
                let collides = target_paths.iter().any(|tp| {
                    dirty == tp
                        || dirty.starts_with(&format!("{tp}/"))
                        || tp.starts_with(&format!("{dirty}/"))
                });
                if collides {
                    let target = dir.join(dirty);
                    if let Ok(meta) = fs::symlink_metadata(&target) {
                        if meta.is_dir() && !meta.file_type().is_symlink() {
                            let _ = tokio::fs::remove_dir_all(&target).await;
                        } else {
                            let _ = tokio::fs::remove_file(&target).await;
                        }
                    }
                }
            }
            self.run_git(
                &dir,
                &[],
                &["checkout", "-f", "-B", &branch, &req.target_commit_sha],
            )
            .await?;
            self.run_git(&dir, &[], &["reset", "--hard", &req.target_commit_sha])
                .await?;
        } else {
            let already_contains_target = self
                .run_git(
                    &dir,
                    &[],
                    &[
                        "merge-base",
                        "--is-ancestor",
                        &req.target_commit_sha,
                        "HEAD",
                    ],
                )
                .await
                .is_ok();
            if !already_contains_target {
                // Control `.taskflow/context.json` is authoritative on file sync if it was only locally touched.
                if dirty_paths.contains(".taskflow/context.json") {
                    let _ = self
                        .run_git(&dir, &[], &["checkout", "--", ".taskflow/context.json"])
                        .await;
                }
                if self
                    .run_git(&dir, &[], &["merge", "--ff-only", &req.target_commit_sha])
                    .await
                    .is_err()
                {
                    let remaining_dirty: HashSet<String> = self
                        .run_git_raw(
                            &dir,
                            &[],
                            &[
                                "--no-optional-locks",
                                "status",
                                "--porcelain",
                                "-uall",
                                "-z",
                            ],
                        )
                        .await
                        .map(|r| Self::parse_porcelain_dirty_paths(&r))
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|p| !is_internal_taskflow_runtime_path(p))
                        .collect();
                    if !remaining_dirty.is_empty() {
                        return Err(TaskFlowError::Conflict(format!(
                            "node workspace '{}' has local uncommitted changes blocking sync",
                            safe_ws_id
                        )));
                    }
                    // No local dirty files, e.g. branch head reset after offline mutation; move cleanly to target commit.
                    self.run_git(
                        &dir,
                        &[],
                        &["checkout", "-B", &branch, &req.target_commit_sha],
                    )
                    .await?;
                }
            }
        }

        Self::ensure_workspace_layout(&dir).await?;
        let synced_sha = self
            .read_head_sha(&dir)
            .await
            .unwrap_or_else(|| req.target_commit_sha.clone());
        let digest = compute_context_digest_async(dir.clone()).await?;

        self.invalidate_remote_probe_cache(&req.workspace_id, Some(GitRepoScope::Workspace))
            .await;

        Ok(SyncWorkspaceFilesResponse {
            workspace_id: req.workspace_id.clone(),
            epoch: req.epoch,
            synced_commit_sha: synced_sha,
            context_digest_sha256: digest,
            conflict_paths: Vec::new(),
            conflicts: Vec::new(),
        })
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

fn is_pure_cargo_version_assignment(trimmed_line: &str) -> bool {
    let Some(rest) = trimmed_line.strip_prefix("version") else {
        return false;
    };
    let rest = rest.trim_start();
    let Some(rest) = rest.strip_prefix('=') else {
        return false;
    };
    let rest = rest.trim_start();
    let Some(rest) = rest.strip_prefix('"') else {
        return false;
    };
    let Some((val, after)) = rest.split_once('"') else {
        return false;
    };
    if val.is_empty()
        || !val
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '+'))
    {
        return false;
    }
    let after = after.trim();
    after.is_empty() || after.starts_with('#')
}

fn strip_toml_inline_comment(line: &str) -> &str {
    let mut in_double = false;
    let mut in_single = false;
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_double {
            if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                in_single = false;
            }
            continue;
        }
        match ch {
            '"' => in_double = true,
            '\'' => in_single = true,
            '#' => return &line[..idx],
            _ => {}
        }
    }
    line
}

fn build_toml_line_sections(cargo_toml_content: &str) -> (Vec<String>, Vec<bool>) {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum LexState {
        Normal,
        BasicString,
        LiteralString,
        MultilineBasic,
        MultilineLiteral,
    }

    let mut sections = vec![String::new()];
    let mut line_has_multiline = vec![false];
    let mut current_section = String::new();
    let mut lex_state = LexState::Normal;

    for raw_line in cargo_toml_content.lines() {
        let bytes = raw_line.as_bytes();
        let line_started_normal = lex_state == LexState::Normal;
        let mut touches_multiline = !line_started_normal;

        let mut i = 0usize;
        let mut normal_end = bytes.len();
        while i < bytes.len() {
            match lex_state {
                LexState::Normal => match bytes[i] {
                    b'#' => {
                        normal_end = i;
                        break;
                    }
                    b'"' => {
                        if bytes[i..].starts_with(b"\"\"\"") {
                            lex_state = LexState::MultilineBasic;
                            touches_multiline = true;
                            i += 3;
                        } else {
                            lex_state = LexState::BasicString;
                            i += 1;
                        }
                    }
                    b'\'' => {
                        if bytes[i..].starts_with(b"'''") {
                            lex_state = LexState::MultilineLiteral;
                            touches_multiline = true;
                            i += 3;
                        } else {
                            lex_state = LexState::LiteralString;
                            i += 1;
                        }
                    }
                    _ => i += 1,
                },
                LexState::BasicString => match bytes[i] {
                    b'\\' => i = (i + 2).min(bytes.len()),
                    b'"' => {
                        lex_state = LexState::Normal;
                        i += 1;
                    }
                    _ => i += 1,
                },
                LexState::LiteralString => {
                    if bytes[i] == b'\'' {
                        lex_state = LexState::Normal;
                    }
                    i += 1;
                }
                LexState::MultilineBasic => {
                    if bytes[i] == b'\\' {
                        i = (i + 2).min(bytes.len());
                    } else if bytes[i..].starts_with(b"\"\"\"") {
                        let q_run = bytes[i..].iter().take_while(|&&b| b == b'"').count().min(5);
                        lex_state = LexState::Normal;
                        i += q_run;
                    } else {
                        i += 1;
                    }
                }
                LexState::MultilineLiteral => {
                    if bytes[i..].starts_with(b"'''") {
                        let q_run = bytes[i..]
                            .iter()
                            .take_while(|&&b| b == b'\'')
                            .count()
                            .min(5);
                        lex_state = LexState::Normal;
                        i += q_run;
                    } else {
                        i += 1;
                    }
                }
            }
        }

        // Single-line strings cannot span newlines in TOML; recover cleanly on malformed lines.
        if matches!(lex_state, LexState::BasicString | LexState::LiteralString) {
            lex_state = LexState::Normal;
        }

        if line_started_normal && !touches_multiline && lex_state == LexState::Normal {
            let trimmed = raw_line[..normal_end].trim();
            if trimmed.starts_with('[') && trimmed.ends_with(']') {
                current_section = trimmed
                    .chars()
                    .filter(|c| !c.is_whitespace())
                    .collect::<String>()
                    .to_ascii_lowercase();
            }
        }

        sections.push(current_section.clone());
        line_has_multiline.push(touches_multiline);
    }

    (sections, line_has_multiline)
}

fn parse_diff_hunk_starts(hunk_header: &str) -> Option<(usize, usize)> {
    let minus_part = hunk_header.split_once(" -")?.1;
    let old_token = minus_part.split([' ', ',']).next()?;
    let old_start = old_token.parse::<usize>().ok()?;
    let plus_part = hunk_header.split_once(" +")?.1;
    let new_token = plus_part.split([' ', ',']).next()?;
    let new_start = new_token.parse::<usize>().ok()?;
    Some((old_start, new_start))
}

fn has_disallowed_git_diff_meta_header(diff: &str) -> bool {
    diff.lines().any(|line| {
        line.starts_with("Binary files ")
            || line.starts_with("new file mode ")
            || line.starts_with("deleted file mode ")
            || line.starts_with("rename from ")
            || line.starts_with("rename to ")
            || line.starts_with("copy from ")
            || line.starts_with("copy to ")
    })
}

fn verify_cargo_toml_diff_internal_version_only(cargo_toml_content: &str, diff: &str) -> bool {
    verify_cargo_toml_diff_internal_version_only_with_old(None, cargo_toml_content, diff)
}

pub(crate) fn verify_cargo_toml_diff_internal_version_only_with_old(
    old_toml_content: Option<&str>,
    new_toml_content: &str,
    diff: &str,
) -> bool {
    if has_disallowed_git_diff_meta_header(diff) {
        return false;
    }
    let (new_sections, new_ml) = build_toml_line_sections(new_toml_content);
    let old_parsed = old_toml_content.map(build_toml_line_sections);
    let mut saw_hunk = false;
    let mut cur_old_line: Option<usize> = None;
    let mut cur_new_line: Option<usize> = None;
    let mut minus_cnt = 0usize;
    let mut plus_cnt = 0usize;

    for line in diff.lines() {
        if line.starts_with("@@ ") {
            saw_hunk = true;
            match parse_diff_hunk_starts(line) {
                Some((o, n)) => {
                    cur_old_line = Some(o);
                    cur_new_line = Some(n);
                }
                None => return false,
            }
            continue;
        }
        if line.starts_with("diff ")
            || line.starts_with("index ")
            || line.starts_with("--- ")
            || line.starts_with("+++ ")
            || line.starts_with("\\ No newline")
        {
            continue;
        }
        let (Some(o), Some(n)) = (cur_old_line, cur_new_line) else {
            continue;
        };
        if line.starts_with(' ') {
            cur_old_line = Some(o + 1);
            cur_new_line = Some(n + 1);
        } else if let Some(added) = line.strip_prefix('+') {
            if !is_pure_cargo_version_assignment(added.trim()) {
                return false;
            }
            if new_ml.get(n).copied().unwrap_or(true) {
                return false;
            }
            let sec = new_sections.get(n).map(String::as_str);
            if !matches!(sec, Some("[package]" | "[workspace.package]")) {
                return false;
            }
            plus_cnt += 1;
            cur_new_line = Some(n + 1);
        } else if let Some(removed) = line.strip_prefix('-') {
            if !is_pure_cargo_version_assignment(removed.trim()) {
                return false;
            }
            if let Some((ref old_sections, ref old_ml)) = old_parsed {
                if old_ml.get(o).copied().unwrap_or(true) {
                    return false;
                }
                let sec = old_sections.get(o).map(String::as_str);
                if !matches!(sec, Some("[package]" | "[workspace.package]")) {
                    return false;
                }
            } else {
                let sec_idx = n.min(new_sections.len().saturating_sub(1));
                if new_ml.get(sec_idx).copied().unwrap_or(true) {
                    return false;
                }
                let sec = new_sections.get(sec_idx).map(String::as_str);
                if !matches!(sec, Some("[package]" | "[workspace.package]")) {
                    return false;
                }
            }
            minus_cnt += 1;
            cur_old_line = Some(o + 1);
        } else {
            return false;
        }
    }

    saw_hunk && minus_cnt > 0 && minus_cnt == plus_cnt
}

pub(crate) fn verify_cargo_lock_contents_internal_version_only(
    old_lock: &str,
    new_lock: &str,
) -> bool {
    fn split_lock_sections(text: &str) -> (Vec<&str>, Vec<Vec<&str>>) {
        let mut preamble = Vec::new();
        let mut sections: Vec<Vec<&str>> = Vec::new();
        for line in text.lines() {
            let t = line.trim();
            if t == "[[package]]" || (t.starts_with('[') && t.ends_with(']')) {
                sections.push(vec![line]);
            } else if let Some(cur) = sections.last_mut() {
                cur.push(line);
            } else {
                preamble.push(line);
            }
        }
        (preamble, sections)
    }

    let (old_pre, old_secs) = split_lock_sections(old_lock);
    let (new_pre, new_secs) = split_lock_sections(new_lock);
    if old_pre != new_pre || old_secs.len() != new_secs.len() {
        return false;
    }

    let mut changed_blocks = 0usize;
    for (old_blk, new_blk) in old_secs.iter().zip(new_secs.iter()) {
        if old_blk == new_blk {
            continue;
        }
        changed_blocks += 1;
        if old_blk.first().map(|s| s.trim()) != Some("[[package]]")
            || new_blk.first().map(|s| s.trim()) != Some("[[package]]")
            || old_blk.len() != new_blk.len()
        {
            return false;
        }
        let has_external_marker = |blk: &[&str]| {
            blk.iter().any(|l| {
                let no_c = strip_toml_inline_comment(l.trim()).trim();
                no_c.strip_prefix("source")
                    .is_some_and(|r| r.trim_start().starts_with('='))
                    || no_c
                        .strip_prefix("checksum")
                        .is_some_and(|r| r.trim_start().starts_with('='))
            })
        };
        if has_external_marker(old_blk) || has_external_marker(new_blk) {
            return false;
        }
        let extract_name = |blk: &[&str]| -> Option<String> {
            blk.iter().find_map(|l| {
                let no_c = strip_toml_inline_comment(l.trim()).trim();
                let rest = no_c
                    .strip_prefix("name")?
                    .trim_start()
                    .strip_prefix('=')?
                    .trim();
                Some(rest.to_string())
            })
        };
        let (Some(oname), Some(nname)) = (extract_name(old_blk), extract_name(new_blk)) else {
            return false;
        };
        if oname != nname || oname.is_empty() {
            return false;
        }
        let mut ver_changes = 0usize;
        for (o, n) in old_blk.iter().zip(new_blk.iter()) {
            if o != n {
                if !is_pure_cargo_version_assignment(o.trim())
                    || !is_pure_cargo_version_assignment(n.trim())
                {
                    return false;
                }
                ver_changes += 1;
            }
        }
        if ver_changes == 0 {
            return false;
        }
    }

    changed_blocks > 0
}

fn verify_cargo_lock_diff_internal_version_only(diff: &str) -> bool {
    if has_disallowed_git_diff_meta_header(diff) {
        return false;
    }

    #[derive(Default)]
    struct LockPkgSeg {
        has_pkg_header: bool,
        has_name_line: bool,
        has_source_or_checksum: bool,
        all_diffs_version_only: bool,
        minus_cnt: usize,
        plus_cnt: usize,
    }
    impl LockPkgSeg {
        fn new(has_pkg_header: bool) -> Self {
            Self {
                has_pkg_header,
                all_diffs_version_only: true,
                ..Default::default()
            }
        }
        fn has_diff(&self) -> bool {
            self.minus_cnt > 0 || self.plus_cnt > 0 || !self.all_diffs_version_only
        }
        fn is_valid_if_changed(&self) -> bool {
            if !self.has_diff() {
                return true;
            }
            self.has_pkg_header
                && self.has_name_line
                && !self.has_source_or_checksum
                && self.all_diffs_version_only
                && self.minus_cnt > 0
                && self.minus_cnt == self.plus_cnt
        }
    }

    let mut saw_hunk = false;
    let mut in_hunk = false;
    let mut total_changes = 0usize;
    let mut seg = LockPkgSeg::new(false);

    for line in diff.lines() {
        if line.starts_with("@@ ") {
            if in_hunk && !seg.is_valid_if_changed() {
                return false;
            }
            saw_hunk = true;
            in_hunk = true;
            seg = LockPkgSeg::new(false);
            continue;
        }
        if line.starts_with("diff ")
            || line.starts_with("index ")
            || line.starts_with("--- ")
            || line.starts_with("+++ ")
            || line.starts_with("\\ No newline")
        {
            continue;
        }
        if !in_hunk {
            continue;
        }
        let Some((prefix, body)) = line.chars().next().map(|c| (c, &line[c.len_utf8()..])) else {
            continue;
        };
        if !matches!(prefix, ' ' | '+' | '-') {
            return false;
        }
        let trimmed = body.trim();
        if trimmed == "[[package]]" {
            if !seg.is_valid_if_changed() {
                return false;
            }
            seg = LockPkgSeg::new(prefix == ' ');
            if prefix != ' ' {
                seg.all_diffs_version_only = false;
            }
            continue;
        }

        let is_source_or_checksum = trimmed
            .strip_prefix("source")
            .is_some_and(|r| r.trim_start().starts_with('='))
            || trimmed
                .strip_prefix("checksum")
                .is_some_and(|r| r.trim_start().starts_with('='));
        if is_source_or_checksum {
            seg.has_source_or_checksum = true;
        }

        match prefix {
            ' ' => {
                if trimmed
                    .strip_prefix("name")
                    .is_some_and(|r| r.trim_start().starts_with('='))
                {
                    seg.has_name_line = true;
                }
            }
            '+' => {
                total_changes += 1;
                if is_pure_cargo_version_assignment(trimmed) {
                    seg.plus_cnt += 1;
                } else {
                    seg.all_diffs_version_only = false;
                }
            }
            '-' => {
                total_changes += 1;
                if is_pure_cargo_version_assignment(trimmed) {
                    seg.minus_cnt += 1;
                } else {
                    seg.all_diffs_version_only = false;
                }
            }
            _ => {}
        }
    }

    saw_hunk && total_changes > 0 && seg.is_valid_if_changed()
}

/// Returns `true` when non-empty Cargo diffs modify ONLY internal workspace
/// package `version = "..."` lines (never dependencies, external crates with `source =`,
/// checksums, `[workspace.dependencies]`, or other manifest settings).
pub fn is_cargo_diff_internal_version_bump_only(
    cargo_toml_content: &str,
    cargo_toml_diff: &str,
    cargo_lock_diff: &str,
) -> bool {
    let has_toml = !cargo_toml_diff.trim().is_empty();
    let has_lock = !cargo_lock_diff.trim().is_empty();
    if !has_toml && !has_lock {
        return false;
    }
    if has_toml
        && !verify_cargo_toml_diff_internal_version_only(cargo_toml_content, cargo_toml_diff)
    {
        return false;
    }
    if has_lock && !verify_cargo_lock_diff_internal_version_only(cargo_lock_diff) {
        return false;
    }
    true
}

/// Returns `true` when `err` is a `GitSyncFailed` caused by missing, expired,
/// or rejected HTTP/Git authentication credentials.
pub fn is_git_auth_error(err: &TaskFlowError) -> bool {
    let TaskFlowError::GitSyncFailed(msg) = err else {
        return false;
    };
    let lower = msg.to_ascii_lowercase();
    lower.contains("could not read username")
        || lower.contains("could not read password")
        || lower.contains("terminal prompts disabled")
        || lower.contains("authentication failed")
        || lower.contains("invalid username or password")
        || lower.contains("http basic: access denied")
        || lower.contains("returned error: 401")
        || lower.contains("returned error: 403")
        || lower.contains("http 401")
        || lower.contains("http 403")
        || lower.contains("(401)")
        || lower.contains("(403)")
        || lower.contains("status 401")
        || lower.contains("status 403")
        || lower.contains("unauthorized")
}

fn is_reconcilable_push_rejection(err: &TaskFlowError) -> bool {
    if is_git_auth_error(err) {
        return false;
    }
    let TaskFlowError::GitSyncFailed(msg) = err else {
        return false;
    };
    let lower = msg.to_ascii_lowercase();
    lower.contains("fetch first")
        || lower.contains("non-fast-forward")
        || lower.contains("updates were rejected")
        || lower.contains("[rejected]")
        || lower.contains("stale info")
}

fn is_remote_unreachable_or_timeout_error(err: &TaskFlowError) -> bool {
    if is_git_auth_error(err) {
        return true;
    }
    let TaskFlowError::GitSyncFailed(msg) = err else {
        return false;
    };
    let lower = msg.to_ascii_lowercase();
    lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("connection refused")
        || lower.contains("could not resolve host")
        || lower.contains("unable to access")
        || lower.contains("failed to connect")
        || lower.contains("connection reset")
        || lower.contains("repository not found")
        || lower.contains("does not appear to be a git repository")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scoped_file_apis_block_runtime_secrets_and_control_state_but_allow_manifest() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("work").to_string_lossy().to_string(),
            ..Default::default()
        });
        let ws_dir = svc.workspace_dir("WS-FILE-SEC", None);
        std::fs::create_dir_all(ws_dir.join("tmp/.taskflow-runtime/ssh")).unwrap();
        std::fs::create_dir_all(ws_dir.join(".taskflow")).unwrap();
        std::fs::write(
            ws_dir.join("tmp/.taskflow-runtime/ssh/prod.key"),
            "-----BEGIN OPENSSH PRIVATE KEY-----\nSECRET\n",
        )
        .unwrap();
        std::fs::write(
            ws_dir.join("tmp/.taskflow-runtime/ssh/config"),
            "Host prod\n  HostName 10.0.0.1\n",
        )
        .unwrap();
        std::fs::write(ws_dir.join("tmp/.taskflow-runtime/resources.json"), "{}").unwrap();
        std::fs::write(
            ws_dir.join(".taskflow/runtime_state.json"),
            "{\"instance_token\":\"secret-tok\"}",
        )
        .unwrap();

        let ssh_dir = svc
            .list_scoped_dir_live(
                "WS-FILE-SEC",
                None,
                WorkspaceFileScope::Workspace,
                Some("tmp/.taskflow-runtime/ssh"),
                true,
                false,
                100,
                0,
            )
            .unwrap();
        let names: Vec<&str> = ssh_dir.entries.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"config"));
        assert!(!names.contains(&"prod.key"));

        let (_, all_entries, _) = svc
            .list_workspace_files_live("WS-FILE-SEC", None, true)
            .unwrap();
        let all_paths: Vec<&str> = all_entries.iter().map(|e| e.path.as_str()).collect();
        assert!(!all_paths.contains(&"tmp/.taskflow-runtime/ssh/prod.key"));
        assert!(!all_paths.contains(&".taskflow/runtime_state.json"));
        assert!(all_paths.contains(&"tmp/.taskflow-runtime/resources.json"));

        assert!(matches!(
            svc.read_scoped_file_preview_live(
                "WS-FILE-SEC",
                None,
                WorkspaceFileScope::Workspace,
                "tmp/.taskflow-runtime/ssh/prod.key",
                None,
                None,
            )
            .unwrap_err(),
            TaskFlowError::InvalidRequest(_)
        ));
        assert!(matches!(
            svc.open_scoped_file_for_download_live(
                "WS-FILE-SEC",
                None,
                WorkspaceFileScope::Workspace,
                ".taskflow/runtime_state.json",
            )
            .unwrap_err(),
            TaskFlowError::InvalidRequest(_)
        ));
        assert!(
            svc.read_scoped_file_preview_live(
                "WS-FILE-SEC",
                None,
                WorkspaceFileScope::Workspace,
                "tmp/.taskflow-runtime/resources.json",
                None,
                None,
            )
            .is_ok()
        );
    }

    #[test]
    fn is_git_auth_error_detects_auth_failures_and_ignores_other_errors() {
        assert!(is_git_auth_error(&TaskFlowError::GitSyncFailed(
            "git [\"push\", \"origin\", \"HEAD:refs/heads/ws/WS-20261207-4D618F/epoch-1\"] failed (exit status: 128): fatal: could not read Username for 'http://127.0.0.1:19080': terminal prompts disabled".to_string()
        )));
        assert!(is_git_auth_error(&TaskFlowError::GitSyncFailed(
            "remote: HTTP Basic: Access denied (401)".to_string()
        )));
        assert!(is_git_auth_error(&TaskFlowError::GitSyncFailed(
            "fatal: Authentication failed for 'http://127.0.0.1:19080/git/WS-1.git/'".to_string()
        )));
        assert!(is_git_auth_error(&TaskFlowError::GitSyncFailed(
            "error: The requested URL returned error: 401 while accessing http://127.0.0.1:19080/git/WS-1.git".to_string()
        )));
        assert!(is_git_auth_error(&TaskFlowError::GitSyncFailed(
            "error: The requested URL returned error: 403".to_string()
        )));
        assert!(!is_git_auth_error(&TaskFlowError::GitSyncFailed(
            "git [\"push\", \"origin\", \"HEAD:refs/heads/ws/WS-20261208-401A2B/epoch-1\"] failed (exit status: 1): ! [rejected] abc403def -> refs/heads/ws/WS-20261208-401A2B/epoch-1 (non-fast-forward)".to_string()
        )));
        assert!(!is_git_auth_error(&TaskFlowError::GitSyncFailed(
            "! [rejected] HEAD -> refs/heads/ws/WS-1/epoch-1 (non-fast-forward)".to_string()
        )));
        assert!(!is_git_auth_error(&TaskFlowError::GitSyncFailed(
            "dirty files remained after commit in WS-1: M foo.txt".to_string()
        )));
        assert!(!is_git_auth_error(&TaskFlowError::InsufficientDisk(
            "no space left".to_string()
        )));
    }

    #[tokio::test]
    async fn transient_taskflow_tmp_files_are_ignored_by_sanitizer_digest_and_git_add() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().join("ws-tmp-ignore");
        std::fs::create_dir_all(ws.join(".taskflow/sessions")).unwrap();
        std::fs::create_dir_all(ws.join(".taskflow/outcomes")).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&ws, &[], &["init"]).await.unwrap();
        GitWorkspaceService::ensure_workspace_layout(&ws)
            .await
            .unwrap();

        std::fs::write(ws.join(".taskflow/context.json"), "{}\n").unwrap();
        let digest_before = compute_context_digest(&ws).unwrap();

        let rt_tmp = ws.join(".taskflow/runtime_state.json.tmp");
        let sess_tmp = ws.join(".taskflow/sessions/main.json.tmp");
        let out_tmp = ws.join(".taskflow/outcomes/TSK-1.json.tmp");
        std::fs::write(&rt_tmp, "{\"tmp\":1}").unwrap();
        std::fs::write(&sess_tmp, "{\"tmp\":2}").unwrap();
        std::fs::write(&out_tmp, "{\"tmp\":3}").unwrap();

        // Sanitizer must not delete active atomic-write .tmp files.
        let stats =
            WorkspaceSanitizer::enforce(&ws, &WorkspaceRetentionPolicy::ContextOnly).unwrap();
        assert_eq!(stats.purged_ephemeral_count, 0);
        assert!(rt_tmp.exists());
        assert!(sess_tmp.exists());
        assert!(out_tmp.exists());

        // Digest must ignore transient .taskflow/*.tmp files.
        let digest_with_tmp = compute_context_digest(&ws).unwrap();
        assert_eq!(digest_before, digest_with_tmp);

        // `git add -A` must completely ignore all transient .taskflow/**/*.tmp files.
        svc.run_git(&ws, &[], &["add", "-A"]).await.unwrap();
        let staged = svc
            .run_git(&ws, &[], &["diff", "--cached", "--name-only"])
            .await
            .unwrap();
        assert!(
            !staged.contains(".tmp"),
            "staged files must exclude .tmp: {staged}"
        );
    }

    #[tokio::test]
    async fn inspect_repo_git_status_covers_local_dirty_classification_and_runtime_filtering() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .with_remote_status_cooldown(Duration::ZERO);

        // 1. Plain non-git directory -> is_git_repo = false.
        let plain_dir = tmp.path().join("plain");
        std::fs::create_dir_all(&plain_dir).unwrap();
        let st_plain = svc
            .inspect_repo_git_status(
                &plain_dir,
                &InspectRepoGitStatusOpts {
                    workspace_id: "WS-PLAIN".to_string(),
                    scope: GitRepoScope::Workspace,
                    refresh_remote: false,
                    force_refresh: false,
                    expected_branch: None,
                    fallback_base_ref: None,
                    git_repo_url_for_auth: None,
                    scoped_git_token: None,
                    include_diff_stat: false,
                    include_diff_patch: false,
                    base_sha: None,
                },
            )
            .await;
        assert!(!st_plain.is_git_repo);
        assert_eq!(st_plain.sync_state, GitRemoteSyncState::NoRemote);

        // 2. Empty repo (unborn branch) + parent escape guard on nested subdir.
        let repo_dir = tmp.path().join("ws-repo");
        std::fs::create_dir_all(repo_dir.join("nested")).unwrap();
        svc.run_git(&repo_dir, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&repo_dir).await.unwrap();
        std::fs::write(repo_dir.join("untracked_init.txt"), "hello").unwrap();

        let st_nested = svc
            .inspect_repo_git_status(
                &repo_dir.join("nested"),
                &InspectRepoGitStatusOpts {
                    workspace_id: "WS-NESTED".to_string(),
                    scope: GitRepoScope::Data,
                    refresh_remote: false,
                    force_refresh: false,
                    expected_branch: None,
                    fallback_base_ref: None,
                    git_repo_url_for_auth: None,
                    scoped_git_token: None,
                    include_diff_stat: false,
                    include_diff_patch: false,
                    base_sha: None,
                },
            )
            .await;
        assert!(
            !st_nested.is_git_repo,
            "nested subdir must not inherit parent .git"
        );

        let st_unborn = svc
            .inspect_repo_git_status(
                &repo_dir,
                &InspectRepoGitStatusOpts {
                    workspace_id: "WS-UNBORN".to_string(),
                    scope: GitRepoScope::Workspace,
                    refresh_remote: false,
                    force_refresh: false,
                    expected_branch: None,
                    fallback_base_ref: None,
                    git_repo_url_for_auth: None,
                    scoped_git_token: None,
                    include_diff_stat: false,
                    include_diff_patch: false,
                    base_sha: None,
                },
            )
            .await;
        assert!(st_unborn.is_git_repo);
        assert!(st_unborn.head_sha.is_none());
        assert_eq!(st_unborn.sync_state, GitRemoteSyncState::UnbornBranch);
        assert_eq!(st_unborn.untracked_count, 1);
        assert_eq!(st_unborn.dirty_count, 1);
        assert!(st_unborn.has_uncommitted_changes);

        // 3. Initial commit, then test TaskFlow runtime filtering in Workspace scope.
        svc.run_git(&repo_dir, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&repo_dir, &[], &["commit", "-m", "init"])
            .await
            .unwrap();
        std::fs::create_dir_all(repo_dir.join(".taskflow/sessions")).unwrap();
        std::fs::create_dir_all(repo_dir.join(".taskflow/outcomes")).unwrap();
        std::fs::write(repo_dir.join(".taskflow/context.json"), "{}").unwrap();
        std::fs::write(repo_dir.join(".taskflow/runtime_state.json"), "{}").unwrap();
        std::fs::write(repo_dir.join(".taskflow/runtime_epoch"), "1").unwrap();
        std::fs::write(repo_dir.join(".taskflow/sessions/main.json"), "{}").unwrap();
        std::fs::write(repo_dir.join(".taskflow/outcomes/TSK-1.json"), "{}").unwrap();

        let st_filtered = svc
            .inspect_repo_git_status(
                &repo_dir,
                &InspectRepoGitStatusOpts {
                    workspace_id: "WS-RT".to_string(),
                    scope: GitRepoScope::Workspace,
                    refresh_remote: false,
                    force_refresh: false,
                    expected_branch: None,
                    fallback_base_ref: None,
                    git_repo_url_for_auth: None,
                    scoped_git_token: None,
                    include_diff_stat: false,
                    include_diff_patch: false,
                    base_sha: None,
                },
            )
            .await;
        assert!(!st_filtered.has_uncommitted_changes);
        assert_eq!(st_filtered.dirty_count, 0);
        assert!(st_filtered.filtered_runtime_count >= 5);
        assert_eq!(st_filtered.sync_state, GitRemoteSyncState::NoRemote);

        // 4. Staged, unstaged, untracked, and >20 sample cap.
        std::fs::write(repo_dir.join("staged.txt"), "s").unwrap();
        svc.run_git(&repo_dir, &[], &["add", "staged.txt"])
            .await
            .unwrap();
        std::fs::write(repo_dir.join("untracked_init.txt"), "modified").unwrap();
        std::fs::create_dir_all(repo_dir.join("artifacts")).unwrap();
        for i in 0..22 {
            std::fs::write(repo_dir.join(format!("artifacts/file_{i:02}.txt")), "x").unwrap();
        }
        let st_dirty = svc
            .inspect_repo_git_status(
                &repo_dir,
                &InspectRepoGitStatusOpts {
                    workspace_id: "WS-RT".to_string(),
                    scope: GitRepoScope::Workspace,
                    refresh_remote: false,
                    force_refresh: false,
                    expected_branch: None,
                    fallback_base_ref: None,
                    git_repo_url_for_auth: None,
                    scoped_git_token: None,
                    include_diff_stat: false,
                    include_diff_patch: false,
                    base_sha: None,
                },
            )
            .await;
        assert!(st_dirty.has_uncommitted_changes);
        assert_eq!(st_dirty.staged_count, 1);
        assert_eq!(st_dirty.unstaged_count, 1);
        assert_eq!(st_dirty.untracked_count, 22);
        assert_eq!(st_dirty.dirty_count, 24);
        assert_eq!(st_dirty.dirty_sample.len(), 20);

        // 5. Merge conflict detection.
        svc.run_git(&repo_dir, &[], &["reset", "--hard", "HEAD"])
            .await
            .unwrap();
        svc.run_git(&repo_dir, &[], &["clean", "-fd"])
            .await
            .unwrap();
        svc.run_git(&repo_dir, &[], &["checkout", "-b", "branch-a"])
            .await
            .unwrap();
        std::fs::write(repo_dir.join("untracked_init.txt"), "from-a\n").unwrap();
        svc.run_git(&repo_dir, &[], &["commit", "-am", "a"])
            .await
            .unwrap();
        svc.run_git(&repo_dir, &[], &["checkout", "-"])
            .await
            .unwrap();
        std::fs::write(repo_dir.join("untracked_init.txt"), "from-main\n").unwrap();
        svc.run_git(&repo_dir, &[], &["commit", "-am", "main-change"])
            .await
            .unwrap();
        let _ = svc.run_git(&repo_dir, &[], &["merge", "branch-a"]).await;

        let st_conflict = svc
            .inspect_repo_git_status(
                &repo_dir,
                &InspectRepoGitStatusOpts {
                    workspace_id: "WS-RT".to_string(),
                    scope: GitRepoScope::Workspace,
                    refresh_remote: false,
                    force_refresh: false,
                    expected_branch: None,
                    fallback_base_ref: None,
                    git_repo_url_for_auth: None,
                    scoped_git_token: None,
                    include_diff_stat: false,
                    include_diff_patch: false,
                    base_sha: None,
                },
            )
            .await;
        assert_eq!(st_conflict.conflicted_count, 1);
        assert!(st_conflict.has_uncommitted_changes);
    }

    #[tokio::test]
    async fn inspect_repo_git_status_covers_remote_sync_states_and_redacted_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .with_remote_status_cooldown(Duration::ZERO);

        let bare = tmp.path().join("remote.git");
        let clone1 = tmp.path().join("clone1");
        let clone2 = tmp.path().join("clone2");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&clone1).unwrap();
        svc.run_git(&bare, &[], &["init", "--bare", "-b", "main"])
            .await
            .unwrap();

        // Initialize clone1 with remote origin, commit locally before push -> NO_TRACKING_REF.
        svc.run_git(&clone1, &[], &["init", "-b", "main"])
            .await
            .unwrap();
        svc.configure_git_repo_identity(&clone1).await.unwrap();
        let bare_str = bare.to_string_lossy().to_string();
        svc.run_git(&clone1, &[], &["remote", "add", "origin", &bare_str])
            .await
            .unwrap();
        std::fs::write(clone1.join("a.txt"), "v1\n").unwrap();
        svc.run_git(&clone1, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&clone1, &[], &["commit", "-m", "c1"])
            .await
            .unwrap();

        let mk_opts = |refresh: bool| InspectRepoGitStatusOpts {
            workspace_id: "WS-SYNC".to_string(),
            scope: GitRepoScope::Data,
            refresh_remote: refresh,
            force_refresh: refresh,
            expected_branch: Some("main".to_string()),
            fallback_base_ref: Some("main".to_string()),
            git_repo_url_for_auth: None,
            scoped_git_token: None,
            include_diff_stat: false,
            include_diff_patch: false,
            base_sha: None,
        };

        let st_unpushed_branch = svc.inspect_repo_git_status(&clone1, &mk_opts(true)).await;
        assert!(st_unpushed_branch.has_remote);
        assert_eq!(
            st_unpushed_branch.sync_state,
            GitRemoteSyncState::NoTrackingRef
        );
        assert_eq!(st_unpushed_branch.ahead_count, Some(1));
        assert_eq!(st_unpushed_branch.behind_count, Some(0));
        assert!(st_unpushed_branch.remote_checked_live);

        // Push -> IN_SYNC.
        svc.run_git(&clone1, &[], &["push", "-u", "origin", "main"])
            .await
            .unwrap();
        let st_insync = svc.inspect_repo_git_status(&clone1, &mk_opts(false)).await;
        assert_eq!(st_insync.sync_state, GitRemoteSyncState::InSync);
        assert_eq!(st_insync.ahead_count, Some(0));
        assert_eq!(st_insync.behind_count, Some(0));

        // Clone2 clones remote for peer pushes.
        let clone2_str = clone2.to_string_lossy().to_string();
        svc.run_git(tmp.path(), &[], &["clone", &bare_str, &clone2_str])
            .await
            .unwrap();
        svc.configure_git_repo_identity(&clone2).await.unwrap();

        // Local commit in clone1 without push -> AHEAD (dirty_count == 0, ahead == 1).
        std::fs::write(clone1.join("a.txt"), "v2-local\n").unwrap();
        svc.run_git(&clone1, &[], &["commit", "-am", "c2-local"])
            .await
            .unwrap();
        let st_ahead = svc.inspect_repo_git_status(&clone1, &mk_opts(false)).await;
        assert_eq!(st_ahead.dirty_count, 0);
        assert_eq!(st_ahead.sync_state, GitRemoteSyncState::Ahead);
        assert_eq!(st_ahead.ahead_count, Some(1));
        assert_eq!(st_ahead.behind_count, Some(0));

        // Peer pushes to remote -> clone1 is now DIVERGED on live remote check.
        std::fs::write(clone2.join("b.txt"), "from-peer\n").unwrap();
        svc.run_git(&clone2, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&clone2, &[], &["commit", "-m", "c2-peer"])
            .await
            .unwrap();
        svc.run_git(&clone2, &[], &["push", "origin", "main"])
            .await
            .unwrap();

        let st_diverged = svc.inspect_repo_git_status(&clone1, &mk_opts(true)).await;
        assert_eq!(st_diverged.sync_state, GitRemoteSyncState::Diverged);
        assert_eq!(st_diverged.ahead_count, Some(1));
        assert_eq!(st_diverged.behind_count, Some(1));
        assert!(st_diverged.remote_checked_live);

        // Reset clone1 back to c1 -> BEHIND (0 ahead, 1 behind).
        svc.run_git(&clone1, &[], &["reset", "--hard", "HEAD~1"])
            .await
            .unwrap();
        let st_behind = svc.inspect_repo_git_status(&clone1, &mk_opts(false)).await;
        assert_eq!(st_behind.sync_state, GitRemoteSyncState::Behind);
        assert_eq!(st_behind.ahead_count, Some(0));
        assert_eq!(st_behind.behind_count, Some(1));

        // Detached HEAD -> DETACHED_HEAD.
        svc.run_git(&clone1, &[], &["checkout", "--detach", "HEAD"])
            .await
            .unwrap();
        let st_detached = svc.inspect_repo_git_status(&clone1, &mk_opts(false)).await;
        assert!(st_detached.detached_head);
        assert!(st_detached.branch.is_none());
        assert_eq!(st_detached.sync_state, GitRemoteSyncState::DetachedHead);

        // Remote unreachable with embedded secret credentials -> REMOTE_UNREACHABLE, local dirty preserved, secret redacted!
        svc.run_git(&clone1, &[], &["checkout", "main"])
            .await
            .unwrap();
        std::fs::write(clone1.join("local_dirty.txt"), "unsaved").unwrap();
        svc.run_git(
            &clone1,
            &[],
            &[
                "remote",
                "set-url",
                "origin",
                "http://alice:topsecretpass@127.0.0.1:1/unreachable.git",
            ],
        )
        .await
        .unwrap();
        let st_err = svc.inspect_repo_git_status(&clone1, &mk_opts(true)).await;
        assert_eq!(st_err.sync_state, GitRemoteSyncState::RemoteUnreachable);
        assert_eq!(st_err.dirty_count, 1);
        assert!(st_err.has_uncommitted_changes);
        assert!(
            !st_err
                .remote_url
                .as_deref()
                .unwrap_or("")
                .contains("topsecretpass"),
            "remote_url must redact secret"
        );
        assert!(
            !st_err
                .error
                .as_deref()
                .unwrap_or("")
                .contains("topsecretpass"),
            "error must redact secret"
        );
    }

    #[test]
    fn sanitize_git_error_summary_redacts_auth_headers_query_and_explicit_secrets() {
        let out_bearer = sanitize_git_error_summary(
            "failed request header Authorization: Bearer super-secret-jwt-999 on host",
            240,
        );
        assert!(
            !out_bearer.contains("super-secret-jwt-999"),
            "Bearer token must be redacted: {out_bearer}"
        );
        assert!(out_bearer.contains("Authorization: Bearer ***"));

        let out_basic = sanitize_git_error_summary("Authorization: Basic dXNlcjpwYXNzMTIz", 240);
        assert!(
            !out_basic.contains("dXNlcjpwYXNzMTIz"),
            "Basic credential must be redacted: {out_basic}"
        );
        assert!(out_basic.contains("Authorization: Basic ***"));

        let out_compact =
            sanitize_git_error_summary("Authorization:Bearer compact-secret-456", 240);
        assert!(
            !out_compact.contains("compact-secret-456"),
            "compact Authorization:Bearer must be redacted: {out_compact}"
        );

        let out_url = sanitize_git_error_summary(
            "unable to access 'https://u:pw@example.com/repo.git?access_token=tok987&ref=main'",
            240,
        );
        assert!(
            !out_url.contains("pw"),
            "userinfo must be redacted: {out_url}"
        );
        assert!(
            !out_url.contains("tok987"),
            "query token must be redacted: {out_url}"
        );

        let out_explicit = sanitize_git_error_summary_with_secrets(
            "remote rejected raw-secret-token-xyz",
            240,
            &["__HDR__:Authorization: Basic raw-secret-token-xyz"],
        );
        assert!(
            !out_explicit.contains("raw-secret-token-xyz"),
            "explicit secret must be redacted: {out_explicit}"
        );
    }

    #[test]
    fn should_attach_scoped_token_blocks_non_origin_and_cross_origin_remotes() {
        assert!(should_attach_scoped_token(
            "origin",
            Some("http://127.0.0.1:8080/git/ws-1.git"),
            Some("http://127.0.0.1:8080/git/ws-1.git"),
        ));
        assert!(should_attach_scoped_token(
            "origin",
            Some("https://user:pw@git.example.com/org/repo.git"),
            Some("https://git.example.com/org/other.git"),
        ));
        assert!(!should_attach_scoped_token(
            "upstream",
            Some("http://127.0.0.1:8080/git/ws-1.git"),
            Some("http://127.0.0.1:8080/git/ws-1.git"),
        ));
        assert!(!should_attach_scoped_token(
            "origin",
            Some("https://evil.example.com/repo.git"),
            Some("https://git.example.com/repo.git"),
        ));
        assert!(!should_attach_scoped_token(
            "origin",
            Some("http://git.example.com/repo.git"),
            Some("https://git.example.com/repo.git"),
        ));
    }

    #[tokio::test]
    async fn inspect_repo_git_status_deleted_remote_branch_remains_consistent_within_cooldown() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .with_remote_status_cooldown(Duration::from_secs(60));

        let bare = tmp.path().join("remote.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        svc.run_git(&bare, &[], &["init", "--bare", "-b", "main"])
            .await
            .unwrap();
        svc.run_git(&work, &[], &["init", "-b", "main"])
            .await
            .unwrap();
        svc.configure_git_repo_identity(&work).await.unwrap();
        let bare_str = bare.to_string_lossy().to_string();
        svc.run_git(&work, &[], &["remote", "add", "origin", &bare_str])
            .await
            .unwrap();
        std::fs::write(work.join("a.txt"), "v1\n").unwrap();
        svc.run_git(&work, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&work, &[], &["commit", "-m", "c1"])
            .await
            .unwrap();
        svc.run_git(&work, &[], &["push", "-u", "origin", "main"])
            .await
            .unwrap();

        // Delete remote branch directly on bare repo while local still has stale refs/remotes/origin/main.
        svc.run_git(&bare, &[], &["symbolic-ref", "HEAD", "refs/heads/other"])
            .await
            .unwrap();
        svc.run_git(&bare, &[], &["branch", "-D", "main"])
            .await
            .unwrap();

        let opts = InspectRepoGitStatusOpts {
            workspace_id: "WS-DEL-BRANCH".to_string(),
            scope: GitRepoScope::Data,
            refresh_remote: true,
            force_refresh: false,
            expected_branch: Some("main".to_string()),
            fallback_base_ref: Some("main".to_string()),
            git_repo_url_for_auth: None,
            scoped_git_token: None,
            include_diff_stat: false,
            include_diff_patch: false,
            base_sha: None,
        };
        let first = svc.inspect_repo_git_status(&work, &opts).await;
        assert_eq!(first.sync_state, GitRemoteSyncState::NoTrackingRef);
        assert!(first.remote_checked_live);

        // Second call within 60s cooldown must stay NoTrackingRef (never regress to InSync).
        let second = svc.inspect_repo_git_status(&work, &opts).await;
        assert_eq!(second.sync_state, GitRemoteSyncState::NoTrackingRef);
        assert!(second.remote_checked_live);
    }

    #[test]
    fn sanitizer_preserves_drafts_and_runtime_dir_under_context_only_and_tmp_clean_works() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("work").to_string_lossy().to_string(),
            ..Default::default()
        });
        let ws_dir = svc.workspace_dir("WS-SAN-DRAFTS", None);
        let tmp_dir = svc.workspace_tmp_dir("WS-SAN-DRAFTS");
        std::fs::create_dir_all(ws_dir.join("drafts/DRF-1/attachments")).unwrap();
        std::fs::create_dir_all(ws_dir.join("subsessions/SUB-1")).unwrap();
        std::fs::create_dir_all(ws_dir.join("docs")).unwrap();
        std::fs::create_dir_all(ws_dir.join("artifacts")).unwrap();
        std::fs::create_dir_all(tmp_dir.join("runtime/ssh")).unwrap();
        std::fs::create_dir_all(tmp_dir.join("scratch")).unwrap();
        std::fs::write(ws_dir.join("drafts/DRF-1/DRAFT.md"), "# Draft\n").unwrap();
        std::fs::write(ws_dir.join("drafts/DRF-1/attachments/shot.png"), b"\x89PNG").unwrap();
        std::fs::write(ws_dir.join("subsessions/SUB-1/BRIEF.md"), "# Brief\n").unwrap();
        std::fs::write(ws_dir.join("docs/arch.txt"), "architecture").unwrap();
        std::fs::write(ws_dir.join("README.md"), "# Readme\n").unwrap();
        std::fs::write(ws_dir.join("artifacts/out.txt"), "ok").unwrap();
        std::fs::write(tmp_dir.join("runtime/resources.json"), "{}").unwrap();
        std::fs::write(tmp_dir.join("runtime/ssh/k.key"), "secret").unwrap();
        std::fs::write(tmp_dir.join("scratch/temp.log"), "1234567890").unwrap();
        std::fs::write(ws_dir.join("stray.txt"), "should purge").unwrap();

        let stats =
            WorkspaceSanitizer::enforce(&ws_dir, &WorkspaceRetentionPolicy::ContextOnly).unwrap();
        assert!(ws_dir.join("drafts/DRF-1/DRAFT.md").exists());
        assert!(ws_dir.join("drafts/DRF-1/attachments/shot.png").exists());
        assert!(ws_dir.join("subsessions/SUB-1/BRIEF.md").exists());
        assert!(ws_dir.join("docs/arch.txt").exists());
        assert!(ws_dir.join("README.md").exists());
        assert!(ws_dir.join("artifacts/out.txt").exists());
        assert!(tmp_dir.join("runtime/resources.json").exists());
        assert!(tmp_dir.join("runtime/ssh/k.key").exists());
        assert!(!ws_dir.join("stray.txt").exists());
        assert_eq!(stats.purged_paths, vec!["stray.txt"]);
        assert!(
            stats
                .retained_files_hashes
                .contains_key("drafts/DRF-1/attachments/shot.png")
        );
        assert!(stats.retained_files_hashes.contains_key("docs/arch.txt"));
        assert!(stats.retained_files_hashes.contains_key("README.md"));

        let tmp_stats = svc
            .inspect_workspace_tmp_stats("WS-SAN-DRAFTS", None)
            .unwrap();
        assert_eq!(tmp_stats.file_count, 1);
        assert_eq!(tmp_stats.dir_count, 1);
        assert_eq!(tmp_stats.total_bytes, 10);

        let cleaned = svc.clean_workspace_tmp("WS-SAN-DRAFTS", None).unwrap();
        assert_eq!(cleaned.removed_files, 1);
        assert_eq!(cleaned.removed_dirs, 1);
        assert_eq!(cleaned.freed_bytes, 10);
        assert_eq!(cleaned.remaining_bytes, 0);
        // Cleaning tmp must NOT touch isolated runtime/!
        assert!(tmp_dir.join("runtime/resources.json").exists());

        // Three-tier tmp stats: managed tool caches go to cache_* and are preserved by default clean.
        std::fs::create_dir_all(tmp_dir.join("node-compile-cache/sub")).unwrap();
        std::fs::write(tmp_dir.join("node-compile-cache/sub/v8.bin"), b"12345678").unwrap();
        std::fs::create_dir_all(tmp_dir.join("gh-cli-cache")).unwrap();
        std::fs::write(tmp_dir.join("gh-cli-cache/state.json"), b"abcd").unwrap();
        std::fs::write(tmp_dir.join("stray.log"), b"err").unwrap();

        let tiered = svc
            .inspect_workspace_tmp_stats("WS-SAN-DRAFTS", None)
            .unwrap();
        assert_eq!(tiered.file_count, 1);
        assert_eq!(tiered.total_bytes, 3);
        assert_eq!(tiered.cache_file_count, 2);
        assert_eq!(tiered.cache_bytes, 12);

        let clean_default = svc
            .clean_workspace_tmp_with_options("WS-SAN-DRAFTS", None, false)
            .unwrap();
        assert_eq!(clean_default.removed_files, 1);
        assert_eq!(clean_default.freed_bytes, 3);
        assert_eq!(clean_default.remaining_bytes, 0);
        assert_eq!(clean_default.remaining_cache_bytes, 12);
        assert!(!clean_default.cleaned_caches);
        assert!(tmp_dir.join("node-compile-cache/sub/v8.bin").exists());
        assert!(tmp_dir.join("runtime/resources.json").exists());

        let clean_all = svc
            .clean_workspace_tmp_with_options("WS-SAN-DRAFTS", None, true)
            .unwrap();
        assert_eq!(clean_all.remaining_bytes, 0);
        assert_eq!(clean_all.remaining_cache_bytes, 0);
        assert!(clean_all.cleaned_caches);
        assert!(clean_all.freed_bytes >= 12);
        assert!(!tmp_dir.join("node-compile-cache").exists());
        assert!(!tmp_dir.join("gh-cli-cache").exists());
        assert!(tmp_dir.join("runtime/resources.json").exists());
    }

    #[tokio::test]
    async fn refresh_data_repo_now_fast_forwards_and_skips_dirty_or_diverged() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let peer = tmp.path().join("peer");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&peer).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare", "-b", "main"])
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["init", "-b", "main"])
            .await
            .unwrap();
        svc.configure_git_repo_identity(&peer).await.unwrap();
        let bare_str = bare.to_string_lossy().to_string();
        svc.run_git(&peer, &[], &["remote", "add", "origin", &bare_str])
            .await
            .unwrap();
        std::fs::write(peer.join("code.rs"), "fn v1() {}\n").unwrap();
        svc.run_git(&peer, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&peer, &[], &["commit", "-m", "v1"])
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["push", "-u", "origin", "main"])
            .await
            .unwrap();

        let data_dir = svc.workspace_root().join(".workdata").join("WS-PULL");
        std::fs::create_dir_all(data_dir.parent().unwrap()).unwrap();
        svc.run_git(
            data_dir.parent().unwrap(),
            &[],
            &[
                "clone",
                "-c",
                "core.autocrlf=false",
                &bare_str,
                data_dir.to_string_lossy().as_ref(),
            ],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&data_dir).await.unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: bare_str.clone(),
            base_ref: "main".into(),
            work_branch: Some("main".into()),
            sync_policy: DataRepoSyncPolicy::ManualPushOnly,
            credential_ref: None,
            clone_depth: None,
            required_disk_mb: 0,
            storage_tags: Vec::new(),
            ..Default::default()
        };
        let req = RefreshDataRepoRequest {
            workspace_id: "WS-PULL".into(),
            work_dir: None,
            epoch: 1,
            instance_token: String::new(),
            process_data_store: pds,
            repo_id: None,
        };

        // 1) Already up to date
        let r0 = svc.refresh_data_repo_now(&req).await.unwrap();
        assert_eq!(r0.status, "ALREADY_UP_TO_DATE");
        assert!(!r0.updated);

        // 2) Peer pushes v2 -> dirty local skips pull
        std::fs::write(peer.join("code.rs"), "fn v2() {}\n").unwrap();
        svc.run_git(&peer, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&peer, &[], &["commit", "-m", "v2"])
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["push", "origin", "main"])
            .await
            .unwrap();

        std::fs::write(data_dir.join("dirty.tmp"), "wip").unwrap();
        let r1 = svc.refresh_data_repo_now(&req).await.unwrap();
        assert_eq!(r1.status, "DIRTY_SKIPPED");
        assert!(!r1.updated);
        assert_eq!(r1.behind_count, 1);

        // 3) Clean local -> fast-forwards cleanly
        std::fs::remove_file(data_dir.join("dirty.tmp")).unwrap();
        let r2 = svc.refresh_data_repo_now(&req).await.unwrap();
        assert_eq!(r2.status, "FAST_FORWARDED");
        assert!(r2.updated);
        assert_eq!(
            std::fs::read_to_string(data_dir.join("code.rs")).unwrap(),
            "fn v2() {}\n"
        );

        // 4) Branch mismatch skips pull
        svc.run_git(&data_dir, &[], &["checkout", "-b", "feature/other"])
            .await
            .unwrap();
        let r3 = svc.refresh_data_repo_now(&req).await.unwrap();
        assert_eq!(r3.status, "BRANCH_MISMATCH_SKIPPED");
        assert!(!r3.updated);

        // 5) Detached HEAD skips pull
        svc.run_git(&data_dir, &[], &["checkout", "--detach", "HEAD"])
            .await
            .unwrap();
        let r4 = svc.refresh_data_repo_now(&req).await.unwrap();
        assert_eq!(r4.status, "DETACHED_HEAD_SKIPPED");
        assert!(!r4.updated);
    }

    #[tokio::test]
    async fn checkout_data_repo_never_rewinds_ahead_mainline_and_fast_forwards_when_clean_behind() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let peer = tmp.path().join("peer");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&peer).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare"]).await.unwrap();
        svc.run_git(&peer, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&peer).await.unwrap();
        std::fs::write(peer.join("data.txt"), "v1\n").unwrap();
        svc.run_git(&peer, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&peer, &[], &["commit", "-m", "v1"])
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["branch", "-M", "master"])
            .await
            .unwrap();
        svc.run_git(
            &peer,
            &[],
            &["remote", "add", "origin", &bare.to_string_lossy()],
        )
        .await
        .unwrap();
        svc.run_git(&peer, &[], &["push", "-u", "origin", "master"])
            .await
            .unwrap();
        let v1_sha = svc.read_head_sha(&peer).await.unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: bare.to_string_lossy().to_string(),
            base_ref: "master".into(),
            work_branch: None,
            credential_ref: None,
            sync_policy: DataRepoSyncPolicy::ManualPushOnly,
            clone_depth: None,
            required_disk_mb: 1,
            storage_tags: vec![],
            ..Default::default()
        };

        // Initial checkout with blank work_branch follows base_ref ("master").
        let c1 = svc
            .checkout_data_repo(
                "WS-KEEP-AHEAD",
                None,
                &pds,
                Some("stale-override"),
                None,
                &[],
            )
            .await
            .unwrap();
        assert_eq!(c1.data_repo_branch, "master");
        assert_eq!(c1.head_sha.as_deref(), Some(v1_sha.as_str()));

        let data_dir = std::path::PathBuf::from(&c1.active_data_dir);
        // Peer pushes v2 -> clean local master behind remote fast-forwards on checkout_data_repo(..., None).
        std::fs::write(peer.join("data.txt"), "v2\n").unwrap();
        svc.run_git(&peer, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&peer, &[], &["commit", "-m", "v2"])
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["push", "origin", "master"])
            .await
            .unwrap();
        let v2_sha = svc.read_head_sha(&peer).await.unwrap();

        let c2 = svc
            .checkout_data_repo("WS-KEEP-AHEAD", None, &pds, None, None, &[])
            .await
            .unwrap();
        assert_eq!(c2.head_sha.as_deref(), Some(v2_sha.as_str()));

        // Local unpushed commit v3 + dirty WIP must NOT be rewound by stale expected_sha=v1_sha or wiped.
        std::fs::write(data_dir.join("data.txt"), "v3\n").unwrap();
        svc.run_git(&data_dir, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&data_dir, &[], &["commit", "-m", "v3-local"])
            .await
            .unwrap();
        let v3_sha = svc.read_head_sha(&data_dir).await.unwrap();
        std::fs::write(data_dir.join("wip.txt"), "keep-me\n").unwrap();

        let c3 = svc
            .checkout_data_repo("WS-KEEP-AHEAD", None, &pds, None, Some(&v1_sha), &[])
            .await
            .unwrap();
        assert_eq!(c3.head_sha.as_deref(), Some(v3_sha.as_str()));
        assert_eq!(c3.dirty_count, 1);
        assert_eq!(
            std::fs::read_to_string(data_dir.join("wip.txt")).unwrap(),
            "keep-me\n"
        );

        let c4 = svc
            .checkout_data_repo("WS-KEEP-AHEAD", None, &pds, None, None, &[])
            .await
            .unwrap();
        assert_eq!(c4.head_sha.as_deref(), Some(v3_sha.as_str()));
        assert_eq!(c4.dirty_count, 1);
    }

    #[tokio::test]
    async fn push_data_repo_rejects_detached_head_and_temporary_branch_mismatch() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let peer = tmp.path().join("peer");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&peer).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare"]).await.unwrap();
        svc.run_git(&peer, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&peer).await.unwrap();
        std::fs::write(peer.join("README.md"), "init\n").unwrap();
        svc.run_git(&peer, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&peer, &[], &["commit", "-m", "init"])
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["branch", "-M", "master"])
            .await
            .unwrap();
        svc.run_git(
            &peer,
            &[],
            &["remote", "add", "origin", &bare.to_string_lossy()],
        )
        .await
        .unwrap();
        svc.run_git(&peer, &[], &["push", "-u", "origin", "master"])
            .await
            .unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: bare.to_string_lossy().to_string(),
            base_ref: "master".into(),
            work_branch: None,
            credential_ref: None,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            clone_depth: None,
            required_disk_mb: 1,
            storage_tags: vec![],
            ..Default::default()
        };
        let co = svc
            .checkout_data_repo("WS-PUSH-GUARD", None, &pds, None, None, &[])
            .await
            .unwrap();
        let data_dir = std::path::PathBuf::from(&co.active_data_dir);

        // Temporary branch must be rejected instead of pushing temp commits onto master.
        svc.run_git(&data_dir, &[], &["checkout", "-b", "tmp/debug"])
            .await
            .unwrap();
        std::fs::write(data_dir.join("tmp.txt"), "debug\n").unwrap();
        let push_req = PushDataRepoRequest {
            workspace_id: "WS-PUSH-GUARD".into(),
            work_dir: None,
            epoch: 1,
            instance_token: String::new(),
            process_data_store: pds.clone(),
            message: Some("push check".into()),
            repo_id: None,
            enforce_sync_policy: false,
        };
        let err_temp = svc.push_data_repo_now(&push_req).await.unwrap_err();
        assert!(matches!(err_temp, TaskFlowError::InvalidRequest(_)));

        // Detached HEAD must also be rejected.
        svc.run_git(&data_dir, &[], &["checkout", "--detach", "HEAD"])
            .await
            .unwrap();
        let err_detach = svc.push_data_repo_now(&push_req).await.unwrap_err();
        assert!(matches!(err_detach, TaskFlowError::InvalidRequest(_)));

        // Switching back to master and cleaning up the temporary branch allows push to succeed.
        svc.run_git(&data_dir, &[], &["checkout", "master"])
            .await
            .unwrap();
        svc.run_git(&data_dir, &[], &["branch", "-D", "tmp/debug"])
            .await
            .unwrap();
        let pushed = svc.push_data_repo_now(&push_req).await.unwrap();
        assert_eq!(pushed.data_repo_branch, "master");
    }

    #[tokio::test]
    async fn push_data_repo_rejects_unborn_branch_mismatch() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        std::fs::create_dir_all(&bare).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare"]).await.unwrap();

        let data_dir = svc
            .workspace_root()
            .join(".workdata")
            .join("WS-UNBORN-GUARD");
        std::fs::create_dir_all(&data_dir).unwrap();
        svc.run_git(&data_dir, &[], &["init", "-b", "main"])
            .await
            .unwrap();
        std::fs::write(data_dir.join("seed.txt"), "hello\n").unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: bare.to_string_lossy().to_string(),
            base_ref: "master".into(),
            work_branch: None,
            credential_ref: None,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            clone_depth: None,
            required_disk_mb: 1,
            storage_tags: vec![],
            ..Default::default()
        };
        let err = svc
            .push_data_repo_now(&PushDataRepoRequest {
                workspace_id: "WS-UNBORN-GUARD".into(),
                work_dir: None,
                epoch: 1,
                instance_token: String::new(),
                process_data_store: pds,
                message: Some("unborn push".into()),
                repo_id: None,
                enforce_sync_policy: false,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, TaskFlowError::InvalidRequest(_)));
        // Unborn repo must NOT have committed on main before failing.
        assert!(svc.read_head_sha(&data_dir).await.is_none());
    }

    #[test]
    fn context_digest_ignores_taskflow_runtime_secrets() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().join("ws");
        std::fs::create_dir_all(ws.join("artifacts")).unwrap();
        std::fs::write(ws.join("artifacts/report.md"), "# report\n").unwrap();

        let d1 = compute_context_digest(&ws).unwrap();

        std::fs::create_dir_all(ws.join(".taskflow/runtime/ssh")).unwrap();
        std::fs::write(
            ws.join(".taskflow/runtime/ssh/prod.key"),
            "-----BEGIN PRIVATE KEY-----\nSECRET\n",
        )
        .unwrap();
        std::fs::create_dir_all(ws.join(".taskflow/runtime.staging")).unwrap();
        std::fs::write(ws.join(".taskflow/runtime.staging/tmp.env"), "TOKEN=abc\n").unwrap();

        let d2 = compute_context_digest(&ws).unwrap();
        assert_eq!(
            d1, d2,
            ".taskflow/runtime* secret files must not affect context digest"
        );
    }

    #[test]
    fn save_chat_attachments_blocks_symlink_and_avoids_orphans_on_partial_error() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        });
        let tmp_dir = svc.workspace_tmp_dir("WS-ATT-SAFE");
        std::fs::create_dir_all(&tmp_dir).unwrap();

        // 1) Partial invalid payload (2nd file has bad base64) must fail BEFORE creating any upload directory.
        let err = svc
            .save_chat_attachments(&AgentUploadChatAttachmentsRequest {
                workspace_id: "WS-ATT-SAFE".into(),
                work_dir: None,
                files: vec![
                    taskflow_proto::AgentUploadChatAttachmentItem {
                        filename: "ok.txt".into(),
                        mime_type: "text/plain".into(),
                        content_base64: BASE64.encode(b"valid"),
                    },
                    taskflow_proto::AgentUploadChatAttachmentItem {
                        filename: "bad.txt".into(),
                        mime_type: "text/plain".into(),
                        content_base64: "%%%not-base64%%%".into(),
                    },
                ],
            })
            .unwrap_err();
        assert!(err.to_string().contains("invalid base64"));
        assert!(
            !tmp_dir.join("chat-attachments").exists(),
            "failed upload must not leave orphan chat-attachments directories"
        );

        // 2) Symlinked tmp/chat-attachments pointing outside workspace must be rejected.
        #[cfg(unix)]
        {
            let outside = tmp.path().join("outside-target");
            std::fs::create_dir_all(&outside).unwrap();
            std::os::unix::fs::symlink(&outside, tmp_dir.join("chat-attachments")).unwrap();
            let sym_err = svc
                .save_chat_attachments(&AgentUploadChatAttachmentsRequest {
                    workspace_id: "WS-ATT-SAFE".into(),
                    work_dir: None,
                    files: vec![taskflow_proto::AgentUploadChatAttachmentItem {
                        filename: "escape.txt".into(),
                        mime_type: "text/plain".into(),
                        content_base64: BASE64.encode(b"pwned"),
                    }],
                })
                .unwrap_err();
            assert!(
                sym_err.to_string().contains("symlink"),
                "expected symlink rejection, got: {sym_err}"
            );
            assert!(std::fs::read_dir(&outside).unwrap().next().is_none());
        }
    }

    #[tokio::test]
    async fn compute_dir_size_mb_cached_measures_non_zero_and_respects_ttl() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        // Write 1.5 MiB so integer MiB calculation is >= 1.
        std::fs::write(data_dir.join("payload.bin"), vec![7u8; 1_600_000]).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        });

        let first = svc
            .compute_dir_size_mb_cached(&data_dir, std::time::Duration::from_secs(60))
            .await;
        assert!(first >= 1, "expected >= 1 MB for 1.6MB dir, got {first}");

        // Add another 3 MiB within TTL; cached result must be returned immediately.
        std::fs::write(data_dir.join("payload2.bin"), vec![9u8; 3_200_000]).unwrap();
        let second = svc
            .compute_dir_size_mb_cached(&data_dir, std::time::Duration::from_secs(60))
            .await;
        assert_eq!(second, first, "expected cached dir size within TTL");

        // Zero max_wait on expired TTL triggers background refresh without blocking,
        // returning stale cached size immediately and populating the cache asynchronously.
        let non_blocking = svc
            .compute_dir_size_mb_bounded(
                &data_dir,
                std::time::Duration::ZERO,
                std::time::Duration::ZERO,
            )
            .await;
        assert!(non_blocking == first || non_blocking >= 4);

        let mut populated = non_blocking;
        for _ in 0..50 {
            if populated >= 4 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            populated = svc
                .compute_dir_size_mb_bounded(
                    &data_dir,
                    std::time::Duration::from_secs(60),
                    std::time::Duration::ZERO,
                )
                .await;
        }
        assert!(
            populated >= 4,
            "expected >= 4 MB after background refresh, got {populated}"
        );
    }

    #[tokio::test]
    async fn activate_workspace_reuses_existing_git_repo_and_recovers_empty_git() {
        use std::process::Command;
        use taskflow_proto::{
            ActivateWorkspaceRequest, MigrationMode, WorkspaceContextFile,
            WorkspaceRetentionPolicy, WorkspaceRuntimeSpec,
        };

        let tmp = tempfile::tempdir().unwrap();
        let bare_repo = tmp.path().join("remote.git");
        assert!(
            Command::new("git")
                .args(["init", "--bare", bare_repo.to_str().unwrap()])
                .status()
                .unwrap()
                .success()
        );

        let seed = tmp.path().join("seed");
        fs::create_dir_all(seed.join(".taskflow")).unwrap();
        let ctx1 = WorkspaceContextFile {
            schema_version: "2.0".into(),
            workspace_id: "WS-REUSE-1".into(),
            epoch: 1,
            context_revision: 1,
            common_goal: "reuse test".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            shared_facts: serde_json::json!({}),
            completed_task_refs: Default::default(),
            active_execution: None,
            retained_files_hashes: Default::default(),
            process_data_anchor: None,
            process_data_anchors: Vec::new(),
            updated_at: "2026-12-10T00:00:00Z".into(),
        };
        fs::write(
            seed.join(".taskflow/context.json"),
            serde_json::to_vec_pretty(&ctx1).unwrap(),
        )
        .unwrap();
        fs::write(seed.join("note.txt"), "v1\n").unwrap();
        for args in [
            vec!["init", "-b", "main"],
            vec!["config", "user.name", "tester"],
            vec!["config", "user.email", "tester@example.com"],
            vec!["config", "core.autocrlf", "false"],
            vec!["add", "-A"],
            vec!["commit", "-m", "commit 1"],
            vec![
                "push",
                bare_repo.to_str().unwrap(),
                "HEAD:refs/heads/ws/WS-REUSE-1/epoch-1",
            ],
        ] {
            assert!(
                Command::new("git")
                    .args(&args)
                    .current_dir(&seed)
                    .status()
                    .unwrap()
                    .success()
            );
        }
        let sha1 = String::from_utf8(
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&seed)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("agent-root").to_string_lossy().to_string(),
            ..Default::default()
        });

        let make_req = |epoch: i64, sha: String, mode: MigrationMode| ActivateWorkspaceRequest {
            workspace_id: "WS-REUSE-1".into(),
            new_epoch: epoch,
            instance_token: format!("tok-{epoch}"),
            checkout_sha: Some(sha),
            expected_context_revision: None,
            expected_context_digest: None,
            source_branch: Some(format!("ws/WS-REUSE-1/epoch-{epoch}")),
            mode,
            runtime_spec: WorkspaceRuntimeSpec {
                name: "Reuse WS".into(),
                work_dir: None,
                common_goal: "reuse test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_repo_url: bare_repo.to_string_lossy().to_string(),
                git_base_ref: "main".into(),
                disk_quota_mb: 256,
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                active_task: None,
                active_item: None,
                completed_task_refs: Default::default(),
                process_data_store: None,
                expected_data_branch: None,
                expected_data_sha: None,
                expected_data_repos: Vec::new(),
                default_acp_profile: None,
                default_acp_model: None,
                default_acp_thought_level: None,
                orchestrator_api_url: None,
                orchestrator_token: None,
                context_manifest: None,
                metadata_version: 1,
                governance_policy_revision: 0,
                effective_governance_policy: None,
            },
            scoped_git_token: None,
            resolved_resources: None,
            resolved_shared_context: None,
            initial_runtime_seq: 0,
        };

        // 1) Initial activation clones into ws_dir; drop a sentinel file inside `.git/` to verify reuse.
        let out1 = svc
            .activate_workspace(&make_req(1, sha1.clone(), MigrationMode::LiveCheckpoint))
            .await
            .unwrap();
        assert_eq!(out1.checked_out_sha, sha1);
        let sentinel = out1.workspace_dir.join(".git/taskflow-reuse-sentinel");
        fs::write(&sentinel, b"keep-me").unwrap();
        // Also leave dirty & untracked files in worktree; reuse must clean them.
        fs::write(out1.workspace_dir.join("note.txt"), "dirty\n").unwrap();
        fs::write(out1.workspace_dir.join("untracked.tmp"), "junk").unwrap();

        // Advance remote with epoch-2 commit.
        fs::write(seed.join("note.txt"), "v2\n").unwrap();
        for args in [
            vec!["add", "-A"],
            vec!["commit", "-m", "commit 2"],
            vec![
                "push",
                bare_repo.to_str().unwrap(),
                "HEAD:refs/heads/ws/WS-REUSE-1/epoch-2",
            ],
        ] {
            assert!(
                Command::new("git")
                    .args(&args)
                    .current_dir(&seed)
                    .status()
                    .unwrap()
                    .success()
            );
        }
        let sha2 = String::from_utf8(
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&seed)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();

        // 2) Reactivation reuses `.git` in-place (sentinel preserved) and wipes dirty/untracked worktree files.
        let out2 = svc
            .activate_workspace(&make_req(2, sha2.clone(), MigrationMode::LiveCheckpoint))
            .await
            .unwrap();
        assert_eq!(out2.checked_out_sha, sha2);
        assert!(
            sentinel.exists(),
            "in-place reuse must preserve existing .git directory without full re-clone"
        );
        assert_eq!(
            fs::read_to_string(out2.workspace_dir.join("note.txt")).unwrap(),
            "v2\n"
        );
        assert!(!out2.workspace_dir.join("untracked.tmp").exists());

        // 3) Simulate an aborted empty `.git/` (0 commits); activate_workspace must recover via clean clone.
        fs::remove_dir_all(&out2.workspace_dir).unwrap();
        assert!(
            Command::new("git")
                .args(["init", out2.workspace_dir.to_str().unwrap()])
                .status()
                .unwrap()
                .success()
        );
        let out3 = svc
            .activate_workspace(&make_req(2, sha2.clone(), MigrationMode::LiveCheckpoint))
            .await
            .unwrap();
        assert_eq!(out3.checked_out_sha, sha2);
        assert_eq!(
            fs::read_to_string(out3.workspace_dir.join("note.txt")).unwrap(),
            "v2\n"
        );

        // 4) Unborn HEAD with downloaded objects (from `--no-checkout` clone) must be reused in-place.
        fs::remove_dir_all(&out2.workspace_dir).unwrap();
        assert!(
            Command::new("git")
                .args([
                    "clone",
                    "--no-checkout",
                    bare_repo.to_str().unwrap(),
                    out2.workspace_dir.to_str().unwrap(),
                ])
                .status()
                .unwrap()
                .success()
        );
        // Point HEAD at an unborn branch while remote tracking refs still exist.
        assert!(
            Command::new("git")
                .args(["symbolic-ref", "HEAD", "refs/heads/unborn-branch"])
                .current_dir(&out2.workspace_dir)
                .status()
                .unwrap()
                .success()
        );
        fs::write(&sentinel, b"keep-unborn-head").unwrap();
        let out_unborn = svc
            .activate_workspace(&make_req(2, sha2.clone(), MigrationMode::LiveCheckpoint))
            .await
            .unwrap();
        assert_eq!(out_unborn.checked_out_sha, sha2);
        assert!(
            sentinel.exists(),
            "in-place reuse must tolerate unborn HEAD when objects exist"
        );

        // 5) Transient curl/EOF errors must be recognized so transient drops never wipe `.git`.
        assert!(GitWorkspaceService::is_transient_git_remote_error(
            &TaskFlowError::GitSyncFailed(
                "error: RPC failed; curl 56 Recv failure: Connection was reset".into()
            )
        ));
        assert!(GitWorkspaceService::is_transient_git_remote_error(
            &TaskFlowError::GitSyncFailed("fatal: the remote end hung up unexpectedly".into())
        ));

        // 6) ColdTakeover forces clean re-clone (sentinel gone).
        fs::write(&sentinel, b"drop-on-cold").unwrap();
        let out4 = svc
            .activate_workspace(&make_req(2, sha2.clone(), MigrationMode::ColdTakeover))
            .await
            .unwrap();
        assert_eq!(out4.checked_out_sha, sha2);
        assert!(
            !sentinel.exists(),
            "ColdTakeover must perform a clean re-clone"
        );
    }

    #[tokio::test]
    async fn checkpoint_push_reconciles_non_fast_forward_with_dirty_session_files_and_concurrent_remote_handover()
     {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let peer = tmp.path().join("peer");
        let ws_root = tmp.path().join("wsroot");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&peer).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare"]).await.unwrap();
        svc.run_git(&peer, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&peer).await.unwrap();
        std::fs::create_dir_all(peer.join(".taskflow")).unwrap();
        std::fs::write(
            peer.join(".taskflow/context.json"),
            serde_json::to_vec_pretty(&WorkspaceContextFile {
                schema_version: "2.0".into(),
                workspace_id: "WS-RECON".into(),
                epoch: 1,
                context_revision: 5,
                common_goal: "reconcile test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                shared_facts: json!({}),
                completed_task_refs: BTreeMap::new(),
                active_execution: None,
                retained_files_hashes: BTreeMap::new(),
                process_data_anchor: None,
                process_data_anchors: Vec::new(),
                updated_at: "2026-12-10T00:00:00Z".into(),
            })
            .unwrap(),
        )
        .unwrap();
        svc.run_git(&peer, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&peer, &[], &["commit", "-m", "init"])
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["branch", "-M", "ws/WS-RECON/epoch-1"])
            .await
            .unwrap();
        svc.run_git(
            &peer,
            &[],
            &["remote", "add", "origin", &bare.to_string_lossy()],
        )
        .await
        .unwrap();
        svc.run_git(&peer, &[], &["push", "-u", "origin", "ws/WS-RECON/epoch-1"])
            .await
            .unwrap();

        let ws_dir = ws_root.join("workspaces").join("WS-RECON");
        std::fs::create_dir_all(ws_dir.parent().unwrap()).unwrap();
        svc.run_git(
            ws_dir.parent().unwrap(),
            &[],
            &[
                "clone",
                "-c",
                "core.autocrlf=false",
                "--branch",
                "ws/WS-RECON/epoch-1",
                &bare.to_string_lossy(),
                ws_dir.to_string_lossy().as_ref(),
            ],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&ws_dir).await.unwrap();

        // Advance remote concurrently with a Control draft handover commit (revision 6).
        std::fs::create_dir_all(peer.join("drafts/DRF-1")).unwrap();
        std::fs::write(peer.join("drafts/DRF-1/DRAFT.md"), "# Draft Handover\n").unwrap();
        let mut peer_ctx = GitWorkspaceService::read_context_file(&peer).await.unwrap();
        peer_ctx.context_revision = 6;
        GitWorkspaceService::write_context_file_atomic(&peer, &peer_ctx)
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&peer, &[], &["commit", "-m", "handover"])
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["push", "origin", "ws/WS-RECON/epoch-1"])
            .await
            .unwrap();

        // Locally add session logs and pass a lower context_revision=3; reconcile must succeed,
        // pull in `drafts/DRF-1/DRAFT.md`, and keep context_revision >= remote_rev + 1 (= 7).
        std::fs::create_dir_all(ws_dir.join(".taskflow/sessions")).unwrap();
        std::fs::write(
            ws_dir.join(".taskflow/sessions/main.jsonl"),
            "{\"turn\":1}\n",
        )
        .unwrap();

        let out = svc
            .checkpoint_push_with_anchor(
                "WS-RECON",
                &ws_dir,
                1,
                3,
                "reconcile test",
                &WorkspaceRetentionPolicy::ContextOnly,
                None,
                None,
                None,
                None,
                CommitReason::TaskOutcome,
                &bare.to_string_lossy(),
                None,
            )
            .await
            .expect("checkpoint_push_with_anchor must auto-reconcile cleanly");
        assert!(ws_dir.join("drafts/DRF-1/DRAFT.md").exists());
        assert!(out.context_file.context_revision >= 7);

        // Passing an even lower revision afterwards must never regress context_revision.
        let out2 = svc
            .checkpoint_push_with_anchor(
                "WS-RECON",
                &ws_dir,
                1,
                2,
                "reconcile test",
                &WorkspaceRetentionPolicy::ContextOnly,
                None,
                None,
                None,
                None,
                CommitReason::TaskOutcome,
                &bare.to_string_lossy(),
                None,
            )
            .await
            .unwrap();
        assert!(out2.context_file.context_revision >= out.context_file.context_revision);
    }

    #[tokio::test]
    async fn atomic_write_bytes_handles_concurrent_writers_without_tmp_leaks() {
        let tmp = tempfile::tempdir().unwrap();
        let tf_dir = tmp.path().join(".taskflow");
        let target = tf_dir.join("runtime_state.json");

        let mut joins = Vec::new();
        for idx in 0..24u32 {
            let path = target.clone();
            joins.push(tokio::spawn(async move {
                let payload = serde_json::to_vec_pretty(&serde_json::json!({
                    "writer": idx,
                    "ok": true
                }))
                .unwrap();
                atomic_write_bytes(&path, &payload).await
            }));
        }
        for j in joins {
            j.await.unwrap().expect("atomic_write_bytes must succeed");
        }

        let raw = std::fs::read_to_string(&target).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed.get("ok").and_then(|v| v.as_bool()), Some(true));

        let leftover_tmps: Vec<String> = std::fs::read_dir(&tf_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|name| name.ends_with(".tmp"))
            .collect();
        assert!(
            leftover_tmps.is_empty(),
            "expected zero leftover .tmp files, found: {leftover_tmps:?}"
        );
    }

    #[tokio::test]
    async fn stage_and_commit_concludes_merge_head_even_when_tree_is_identical() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig::default());
        svc.run_git(&repo, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&repo).await.unwrap();
        std::fs::write(repo.join("same.txt"), "hello\n").unwrap();
        svc.run_git(&repo, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&repo, &[], &["commit", "-m", "base"])
            .await
            .unwrap();
        svc.run_git(&repo, &[], &["branch", "-M", "main"])
            .await
            .unwrap();

        svc.run_git(&repo, &[], &["checkout", "-b", "side"])
            .await
            .unwrap();
        svc.run_git(&repo, &[], &["commit", "--allow-empty", "-m", "side-empty"])
            .await
            .unwrap();

        svc.run_git(&repo, &[], &["checkout", "main"])
            .await
            .unwrap();
        svc.run_git(&repo, &[], &["merge", "--no-commit", "--no-ff", "side"])
            .await
            .unwrap();

        assert!(
            svc.run_git(&repo, &[], &["rev-parse", "-q", "--verify", "MERGE_HEAD"])
                .await
                .is_ok(),
            "MERGE_HEAD must exist before stage_and_commit_workspace_dir"
        );
        let committed = svc
            .stage_and_commit_workspace_dir(&repo, "conclude empty merge")
            .await
            .expect("stage_and_commit_workspace_dir must conclude merge");
        assert!(committed);
        assert!(
            svc.run_git(&repo, &[], &["rev-parse", "-q", "--verify", "MERGE_HEAD"])
                .await
                .is_err(),
            "MERGE_HEAD must be cleared after commit"
        );
    }

    #[tokio::test]
    async fn has_merge_head_fast_path_covers_standard_repo_and_gitfile_worktree() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig::default());
        svc.run_git(&repo, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&repo).await.unwrap();
        std::fs::write(repo.join("same.txt"), "hello\n").unwrap();
        svc.run_git(&repo, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&repo, &[], &["commit", "-m", "base"])
            .await
            .unwrap();
        let head_sha = svc
            .run_git(&repo, &[], &["rev-parse", "HEAD"])
            .await
            .unwrap()
            .trim()
            .to_string();

        // Standard repo (.git directory) fast path.
        assert!(repo.join(".git").is_dir());
        assert!(!svc.has_merge_head(&repo).await);
        let std_merge_head = repo.join(".git").join("MERGE_HEAD");
        std::fs::write(&std_merge_head, format!("{head_sha}\n")).unwrap();
        assert!(svc.has_merge_head(&repo).await);
        std::fs::remove_file(&std_merge_head).unwrap();
        assert!(!svc.has_merge_head(&repo).await);

        // Gitfile / linked worktree (.git file) fallback path via `git rev-parse --verify MERGE_HEAD`.
        let wt = tmp.path().join("linked-wt");
        svc.run_git(
            &repo,
            &[],
            &["worktree", "add", "--detach", &wt.to_string_lossy(), "HEAD"],
        )
        .await
        .unwrap();
        assert!(wt.join(".git").is_file());
        let wt_gitdir_raw = svc
            .run_git(&wt, &[], &["rev-parse", "--git-dir"])
            .await
            .unwrap();
        let wt_gitdir = {
            let p = PathBuf::from(wt_gitdir_raw.trim());
            if p.is_absolute() { p } else { wt.join(p) }
        };
        assert!(!svc.has_merge_head(&wt).await);
        let wt_merge_head = wt_gitdir.join("MERGE_HEAD");
        std::fs::write(&wt_merge_head, format!("{head_sha}\n")).unwrap();
        assert!(svc.has_merge_head(&wt).await);
        std::fs::remove_file(&wt_merge_head).unwrap();
        assert!(!svc.has_merge_head(&wt).await);
    }

    #[test]
    fn sanitizer_retains_docs_and_markdown_under_context_only_while_purging_clutter() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().join("ws-doc-retain");
        std::fs::create_dir_all(ws.join("docs/architecture")).unwrap();
        std::fs::create_dir_all(ws.join("subsessions/SUB-1")).unwrap();
        std::fs::create_dir_all(ws.join("drafts/DRF-1")).unwrap();
        std::fs::create_dir_all(ws.join("artifacts/dist")).unwrap();
        std::fs::create_dir_all(ws.join("random_dir")).unwrap();

        std::fs::write(ws.join("README.md"), "# README\n").unwrap();
        std::fs::write(ws.join("RELEASE_NOTES.MD"), "# Release\n").unwrap();
        std::fs::write(ws.join("docs/architecture/spec.txt"), "spec").unwrap();
        std::fs::write(ws.join("subsessions/SUB-1/BRIEF.md"), "brief").unwrap();
        std::fs::write(ws.join("drafts/DRF-1/DRAFT.md"), "draft").unwrap();
        std::fs::write(ws.join("artifacts/dist/build.json"), "{}").unwrap();
        std::fs::write(ws.join("random_dir/debug.log"), "clutter").unwrap();
        std::fs::write(ws.join("scratch.tmp"), "clutter").unwrap();

        let stats =
            WorkspaceSanitizer::enforce(&ws, &WorkspaceRetentionPolicy::ContextOnly).unwrap();
        assert!(ws.join("README.md").exists());
        assert!(ws.join("RELEASE_NOTES.MD").exists());
        assert!(ws.join("docs/architecture/spec.txt").exists());
        assert!(ws.join("subsessions/SUB-1/BRIEF.md").exists());
        assert!(ws.join("drafts/DRF-1/DRAFT.md").exists());
        assert!(ws.join("artifacts/dist/build.json").exists());
        assert!(!ws.join("random_dir/debug.log").exists());
        assert!(!ws.join("scratch.tmp").exists());
        assert_eq!(stats.purged_ephemeral_count, 2);
        assert!(
            stats
                .purged_paths
                .contains(&"random_dir/debug.log".to_string())
        );
        assert!(stats.purged_paths.contains(&"scratch.tmp".to_string()));
    }

    #[tokio::test]
    async fn task_complete_auto_archives_data_repo_and_warns_on_temp_branch() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let seed = tmp.path().join("seed");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&seed).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare", "-b", "main"])
            .await
            .unwrap();
        svc.run_git(&seed, &[], &["init", "-b", "main"])
            .await
            .unwrap();
        svc.configure_git_repo_identity(&seed).await.unwrap();
        let bare_str = bare.to_string_lossy().to_string();
        svc.run_git(&seed, &[], &["remote", "add", "origin", &bare_str])
            .await
            .unwrap();
        std::fs::write(seed.join("lib.rs"), "pub fn base() {}\n").unwrap();
        svc.run_git(&seed, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed, &[], &["commit", "-m", "init"])
            .await
            .unwrap();
        svc.run_git(&seed, &[], &["push", "-u", "origin", "main"])
            .await
            .unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: bare_str.clone(),
            base_ref: "main".into(),
            work_branch: None,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            ..Default::default()
        };
        let out = svc
            .checkout_data_repo("WS-ARCH", None, &pds, None, None, &[])
            .await
            .unwrap();
        let data_dir = out.active_data_dir;

        // 1) Task completion on mainline branch auto-commits and pushes to origin/main.
        std::fs::write(data_dir.join("feature.rs"), "pub fn f() -> u8 { 1 }\n").unwrap();
        let res = svc
            .archive_data_repo_on_task_complete(
                "WS-ARCH",
                None,
                &pds,
                "taskflow(WS-ARCH): archive task 1",
            )
            .await
            .unwrap();
        assert!(res.auto_committed);
        assert!(res.pushed);
        assert!(res.warning.is_none());
        assert_eq!(res.anchor.data_repo_branch, "main");

        svc.run_git(&seed, &[], &["pull", "--ff-only", "origin", "main"])
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(seed.join("feature.rs")).unwrap(),
            "pub fn f() -> u8 { 1 }\n"
        );

        // 2) Switching to a temporary branch produces a non-fatal warning rather than mutating remote.
        svc.run_git(&data_dir, &[], &["checkout", "-b", "temp-debug"])
            .await
            .unwrap();
        std::fs::write(data_dir.join("debug.txt"), "wip\n").unwrap();
        let warn_res = svc
            .archive_data_repo_on_task_complete(
                "WS-ARCH",
                None,
                &pds,
                "taskflow(WS-ARCH): archive task 2",
            )
            .await
            .unwrap();
        assert!(!warn_res.pushed);
        assert!(warn_res.warning.is_some());
    }

    #[tokio::test]
    async fn checkout_data_repo_cleans_merged_legacy_taskflow_branch_and_preserves_unmerged() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let seed = tmp.path().join("seed");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&seed).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare", "-b", "main"])
            .await
            .unwrap();
        svc.run_git(&seed, &[], &["init", "-b", "main"])
            .await
            .unwrap();
        svc.configure_git_repo_identity(&seed).await.unwrap();
        let bare_str = bare.to_string_lossy().to_string();
        svc.run_git(&seed, &[], &["remote", "add", "origin", &bare_str])
            .await
            .unwrap();
        std::fs::write(seed.join("app.txt"), "v1\n").unwrap();
        svc.run_git(&seed, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed, &[], &["commit", "-m", "v1"])
            .await
            .unwrap();
        svc.run_git(&seed, &[], &["push", "-u", "origin", "main"])
            .await
            .unwrap();

        let data_dir = svc.workspace_root().join(".workdata").join("WS-LEGACY-BR");
        std::fs::create_dir_all(data_dir.parent().unwrap()).unwrap();
        svc.run_git(
            data_dir.parent().unwrap(),
            &[],
            &["clone", &bare_str, data_dir.to_string_lossy().as_ref()],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&data_dir).await.unwrap();

        // Create both an already-merged taskflow/* branch and an unmerged taskflow/* branch.
        svc.run_git(&data_dir, &[], &["branch", "taskflow/WS-LEGACY-BR"])
            .await
            .unwrap();
        svc.run_git(&data_dir, &[], &["checkout", "-b", "taskflow/unmerged-wip"])
            .await
            .unwrap();
        std::fs::write(data_dir.join("wip.txt"), "unmerged\n").unwrap();
        svc.run_git(&data_dir, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&data_dir, &[], &["commit", "-m", "wip"])
            .await
            .unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: bare_str,
            base_ref: "main".into(),
            work_branch: None,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            ..Default::default()
        };
        let out = svc
            .checkout_data_repo("WS-LEGACY-BR", None, &pds, None, None, &[])
            .await
            .unwrap();
        assert_eq!(out.data_repo_branch, "main");
        let branches = svc
            .run_git(&data_dir, &[], &["branch", "--list", "taskflow/*"])
            .await
            .unwrap();
        assert!(
            !branches.contains("taskflow/WS-LEGACY-BR"),
            "merged legacy taskflow branch must be cleaned up"
        );
        assert!(
            branches.contains("taskflow/unmerged-wip"),
            "unmerged taskflow branch must never be force-deleted"
        );
    }

    #[tokio::test]
    async fn checkpoint_push_advances_strictly_past_on_disk_context_revision() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let seed = tmp.path().join("seed");
        let ws_root = tmp.path().join("wsroot");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&seed).unwrap();
        std::fs::create_dir_all(&ws_root).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare"]).await.unwrap();
        svc.run_git(&seed, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&seed).await.unwrap();
        std::fs::create_dir_all(seed.join(".taskflow")).unwrap();
        std::fs::write(
            seed.join(".taskflow/context.json"),
            serde_json::to_vec_pretty(&WorkspaceContextFile {
                schema_version: "2.0".into(),
                workspace_id: "WS-MONO".into(),
                epoch: 1,
                context_revision: 6,
                common_goal: "monotonic rev".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                shared_facts: json!({}),
                completed_task_refs: BTreeMap::new(),
                active_execution: None,
                retained_files_hashes: BTreeMap::new(),
                process_data_anchor: None,
                process_data_anchors: Vec::new(),
                updated_at: "2026-12-11T00:00:00Z".into(),
            })
            .unwrap(),
        )
        .unwrap();
        svc.run_git(&seed, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed, &[], &["commit", "-m", "synced rev 6"])
            .await
            .unwrap();
        svc.run_git(&seed, &[], &["branch", "-M", "ws/WS-MONO/epoch-1"])
            .await
            .unwrap();
        svc.run_git(
            &seed,
            &[],
            &["remote", "add", "origin", &bare.to_string_lossy()],
        )
        .await
        .unwrap();
        svc.run_git(&seed, &[], &["push", "-u", "origin", "ws/WS-MONO/epoch-1"])
            .await
            .unwrap();

        let ws_dir = ws_root.join("WS-MONO");
        svc.run_git(
            &ws_root,
            &[],
            &[
                "clone",
                "--branch",
                "ws/WS-MONO/epoch-1",
                &bare.to_string_lossy(),
                ws_dir.to_string_lossy().as_ref(),
            ],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&ws_dir).await.unwrap();

        let out = svc
            .checkpoint_push_with_anchor(
                "WS-MONO",
                &ws_dir,
                1,
                6,
                "monotonic rev",
                &WorkspaceRetentionPolicy::ContextOnly,
                None,
                None,
                None,
                None,
                CommitReason::TaskOutcome,
                &bare.to_string_lossy(),
                None,
            )
            .await
            .expect("checkpoint_push_with_anchor must succeed with strictly advancing revision");
        assert_eq!(out.context_file.context_revision, 7);

        let committed_raw = svc
            .run_git_raw(
                &bare,
                &[],
                &["show", "ws/WS-MONO/epoch-1:.taskflow/context.json"],
            )
            .await
            .unwrap();
        let committed: WorkspaceContextFile = serde_json::from_str(&committed_raw).unwrap();
        assert_eq!(committed.context_revision, 7);
    }

    #[tokio::test]
    async fn checkpoint_push_reconciles_unrelated_root_histories_without_gitignore_sidecar() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let remote_seed = tmp.path().join("remote-seed");
        let ws_root = tmp.path().join("wsroot");
        let ws_dir = ws_root.join("WS-UNREL");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&remote_seed).unwrap();
        std::fs::create_dir_all(&ws_dir).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare"]).await.unwrap();

        // Remote branch holds an orphan root commit with its own `.gitignore` + `subsessions/SUB-1/BRIEF.md`.
        std::fs::create_dir_all(remote_seed.join(".taskflow")).unwrap();
        std::fs::create_dir_all(remote_seed.join("subsessions/SUB-1")).unwrap();
        std::fs::write(remote_seed.join(".gitignore"), "tmp/\n").unwrap();
        std::fs::write(
            remote_seed.join("subsessions/SUB-1/BRIEF.md"),
            "# Remote Brief\n",
        )
        .unwrap();
        std::fs::write(
            remote_seed.join(".taskflow/context.json"),
            serde_json::to_vec_pretty(&WorkspaceContextFile {
                schema_version: "2.0".into(),
                workspace_id: "WS-UNREL".into(),
                epoch: 1,
                context_revision: 1,
                common_goal: "unrel test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                shared_facts: json!({}),
                completed_task_refs: BTreeMap::new(),
                active_execution: None,
                retained_files_hashes: BTreeMap::new(),
                process_data_anchor: None,
                process_data_anchors: Vec::new(),
                updated_at: "2026-12-11T00:00:00Z".into(),
            })
            .unwrap(),
        )
        .unwrap();
        svc.run_git(&remote_seed, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&remote_seed).await.unwrap();
        svc.run_git(&remote_seed, &[], &["add", "-A"])
            .await
            .unwrap();
        svc.run_git(&remote_seed, &[], &["commit", "-m", "orphan remote brief"])
            .await
            .unwrap();
        svc.run_git(
            &remote_seed,
            &[],
            &[
                "push",
                &bare.to_string_lossy(),
                "HEAD:refs/heads/ws/WS-UNREL/epoch-1",
            ],
        )
        .await
        .unwrap();

        // Local workspace starts from an unrelated root commit with local `.gitignore` and session meta.
        svc.run_git(&ws_dir, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&ws_dir).await.unwrap();
        GitWorkspaceService::ensure_workspace_layout(&ws_dir)
            .await
            .unwrap();
        std::fs::create_dir_all(ws_dir.join(".taskflow/sessions")).unwrap();
        std::fs::write(
            ws_dir.join(".taskflow/sessions/main.meta.json"),
            r#"{"session_key":"main"}"#,
        )
        .unwrap();
        std::fs::write(
            ws_dir.join(".taskflow/context.json"),
            serde_json::to_vec_pretty(&WorkspaceContextFile {
                schema_version: "2.0".into(),
                workspace_id: "WS-UNREL".into(),
                epoch: 1,
                context_revision: 0,
                common_goal: "unrel test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                shared_facts: json!({}),
                completed_task_refs: BTreeMap::new(),
                active_execution: None,
                retained_files_hashes: BTreeMap::new(),
                process_data_anchor: None,
                process_data_anchors: Vec::new(),
                updated_at: "2026-12-11T00:00:00Z".into(),
            })
            .unwrap(),
        )
        .unwrap();
        svc.run_git(&ws_dir, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&ws_dir, &[], &["commit", "-m", "local init root"])
            .await
            .unwrap();
        svc.run_git(&ws_dir, &[], &["branch", "-M", "ws/WS-UNREL/epoch-1"])
            .await
            .unwrap();
        svc.run_git(
            &ws_dir,
            &[],
            &["remote", "add", "origin", &bare.to_string_lossy()],
        )
        .await
        .unwrap();

        let out = svc
            .checkpoint_push_with_anchor(
                "WS-UNREL",
                &ws_dir,
                1,
                1,
                "unrel test",
                &WorkspaceRetentionPolicy::ContextOnly,
                None,
                None,
                None,
                None,
                CommitReason::IdleSuspend,
                &bare.to_string_lossy(),
                None,
            )
            .await
            .expect("checkpoint_push_with_anchor must merge unrelated root histories cleanly");
        assert!(out.context_file.context_revision >= 2);
        assert!(ws_dir.join("subsessions/SUB-1/BRIEF.md").exists());
        assert!(ws_dir.join(".taskflow/sessions/main.meta.json").exists());
        svc.run_git(
            &bare,
            &[],
            &[
                "cat-file",
                "-e",
                "ws/WS-UNREL/epoch-1:subsessions/SUB-1/BRIEF.md",
            ],
        )
        .await
        .expect("remote branch HEAD must preserve subsessions brief");
        svc.run_git(
            &bare,
            &[],
            &[
                "cat-file",
                "-e",
                "ws/WS-UNREL/epoch-1:.taskflow/sessions/main.meta.json",
            ],
        )
        .await
        .expect("remote branch HEAD must preserve local session meta");
        let conflicts_dir = ws_dir.join("artifacts/conflicts");
        if conflicts_dir.exists() {
            let has_gitignore_sidecar = std::fs::read_dir(&conflicts_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .any(|e| e.file_name().to_string_lossy().contains(".gitignore"));
            assert!(
                !has_gitignore_sidecar,
                "unexpected .gitignore conflict sidecar under artifacts/conflicts"
            );
        }
    }

    #[tokio::test]
    async fn transient_git_stage_race_classifier_and_activate_adopts_concurrent_remote_root() {
        assert!(is_transient_git_stage_or_commit_race(
            &TaskFlowError::GitSyncFailed(
                "error: open(\".taskflow/sessions/main.meta.json.tmp\"): No such file or directory\nerror: unable to index file '.taskflow/sessions/main.meta.json.tmp'".into()
            )
        ));
        assert!(is_transient_git_stage_or_commit_race(
            &TaskFlowError::GitSyncFailed(
                "fatal: Unable to create '/ws/.git/index.lock': File exists.".into()
            )
        ));
        assert!(is_transient_git_stage_or_commit_race(
            &TaskFlowError::GitSyncFailed("Permission denied".into())
        ));
        assert!(!is_transient_git_stage_or_commit_race(
            &TaskFlowError::GitSyncFailed("fatal: authentication failed".into())
        ));

        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("bare.git");
        let seed = tmp.path().join("seed");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(seed.join(".taskflow")).unwrap();
        std::fs::create_dir_all(seed.join("subsessions/SUB-1")).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("agent-root").to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare"]).await.unwrap();

        let remote_ctx = WorkspaceContextFile {
            schema_version: "2.0".into(),
            workspace_id: "WS-ADOPT".into(),
            epoch: 1,
            context_revision: 1,
            common_goal: "adopt concurrent remote root".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            shared_facts: json!({}),
            completed_task_refs: BTreeMap::new(),
            active_execution: None,
            retained_files_hashes: BTreeMap::new(),
            process_data_anchor: None,
            process_data_anchors: Vec::new(),
            updated_at: "2026-12-11T00:00:00Z".into(),
        };
        std::fs::write(
            seed.join(".taskflow/context.json"),
            serde_json::to_vec_pretty(&remote_ctx).unwrap(),
        )
        .unwrap();
        std::fs::write(
            seed.join("subsessions/SUB-1/BRIEF.md"),
            "# Concurrent Brief\n",
        )
        .unwrap();

        svc.run_git(&seed, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&seed).await.unwrap();
        svc.run_git(&seed, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed, &[], &["commit", "-m", "concurrent control rev 1"])
            .await
            .unwrap();
        let remote_sha = svc.read_head_sha(&seed).await.unwrap();
        svc.run_git(
            &seed,
            &[],
            &[
                "push",
                &bare.to_string_lossy(),
                "HEAD:refs/heads/ws/WS-ADOPT/epoch-1",
            ],
        )
        .await
        .unwrap();

        let req = ActivateWorkspaceRequest {
            workspace_id: "WS-ADOPT".into(),
            new_epoch: 1,
            instance_token: "tok-adopt-1".into(),
            checkout_sha: None,
            expected_context_revision: None,
            expected_context_digest: None,
            source_branch: None,
            mode: MigrationMode::ColdTakeover,
            runtime_spec: taskflow_proto::WorkspaceRuntimeSpec {
                name: "Adopt WS".into(),
                work_dir: None,
                common_goal: "adopt concurrent remote root".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_repo_url: bare.to_string_lossy().to_string(),
                git_base_ref: "main".into(),
                disk_quota_mb: 256,
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                active_task: None,
                active_item: None,
                completed_task_refs: Default::default(),
                process_data_store: None,
                expected_data_branch: None,
                expected_data_sha: None,
                expected_data_repos: Vec::new(),
                default_acp_profile: None,
                default_acp_model: None,
                default_acp_thought_level: None,
                orchestrator_api_url: None,
                orchestrator_token: None,
                context_manifest: None,
                metadata_version: 1,
                governance_policy_revision: 0,
                effective_governance_policy: None,
            },
            scoped_git_token: None,
            resolved_resources: None,
            resolved_shared_context: None,
            initial_runtime_seq: 0,
        };

        let out = svc.activate_workspace(&req).await.expect(
            "activate_workspace must adopt concurrent remote commit when rev-0 push conflicts",
        );
        assert_eq!(out.checked_out_sha, remote_sha);
        assert_eq!(out.context_file.context_revision, 1);
        assert!(
            out.workspace_dir
                .join("subsessions/SUB-1/BRIEF.md")
                .exists()
        );
    }

    #[tokio::test]
    async fn checkpoint_push_reconciles_via_fetch_head_fallback_and_surfaces_fetch_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let seed = tmp.path().join("seed");
        let peer = tmp.path().join("peer");
        let ws_root = tmp.path().join("agent-ws");
        let ws_dir = ws_root.join("workspaces/WS-RECON-DF");
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            ..Default::default()
        });

        svc.run_git(tmp.path(), &[], &["init", "--bare", "remote.git"])
            .await
            .unwrap();
        svc.run_git(tmp.path(), &[], &["init", "seed"])
            .await
            .unwrap();
        svc.configure_git_repo_identity(&seed).await.unwrap();
        svc.run_git(&seed, &[], &["checkout", "-B", "ws/WS-RECON-DF/epoch-1"])
            .await
            .unwrap();
        GitWorkspaceService::ensure_workspace_layout(&seed)
            .await
            .unwrap();
        let ctx0 = WorkspaceContextFile {
            schema_version: "2.0".into(),
            workspace_id: "WS-RECON-DF".into(),
            epoch: 1,
            context_revision: 1,
            common_goal: "df fallback".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            shared_facts: json!({}),
            completed_task_refs: Default::default(),
            active_execution: None,
            retained_files_hashes: Default::default(),
            process_data_anchor: None,
            process_data_anchors: Vec::new(),
            updated_at: "2026-12-11T00:00:00Z".into(),
        };
        GitWorkspaceService::write_context_file_atomic(&seed, &ctx0)
            .await
            .unwrap();
        svc.run_git(&seed, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed, &[], &["commit", "-m", "rev 1"])
            .await
            .unwrap();
        svc.run_git(
            &seed,
            &[],
            &["remote", "add", "origin", &bare.to_string_lossy()],
        )
        .await
        .unwrap();
        svc.run_git(&seed, &[], &["push", "origin", "ws/WS-RECON-DF/epoch-1"])
            .await
            .unwrap();

        svc.run_git(
            tmp.path(),
            &[],
            &[
                "clone",
                "--branch",
                "ws/WS-RECON-DF/epoch-1",
                &bare.to_string_lossy(),
                peer.to_str().unwrap(),
            ],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&peer).await.unwrap();

        std::fs::create_dir_all(ws_dir.parent().unwrap()).unwrap();
        svc.run_git(
            ws_dir.parent().unwrap(),
            &[],
            &[
                "clone",
                "--branch",
                "ws/WS-RECON-DF/epoch-1",
                &bare.to_string_lossy(),
                ws_dir.to_string_lossy().as_ref(),
            ],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&ws_dir).await.unwrap();

        // Advance remote concurrently.
        std::fs::create_dir_all(peer.join("drafts/DRF-DF")).unwrap();
        std::fs::write(peer.join("drafts/DRF-DF/DRAFT.md"), "# DF Reconcile\n").unwrap();
        let mut peer_ctx = GitWorkspaceService::read_context_file(&peer).await.unwrap();
        peer_ctx.context_revision = 4;
        GitWorkspaceService::write_context_file_atomic(&peer, &peer_ctx)
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&peer, &[], &["commit", "-m", "remote rev 4"])
            .await
            .unwrap();
        svc.run_git(&peer, &[], &["push", "origin", "ws/WS-RECON-DF/epoch-1"])
            .await
            .unwrap();

        // Plant a valid-OID D/F conflict blocking `.git/refs/remotes/origin/ws/WS-RECON-DF/epoch-1`
        // so the primary remote-tracking fetch fails and `FETCH_HEAD` fallback must take over.
        let head_sha = svc
            .run_git(&ws_dir, &[], &["rev-parse", "HEAD"])
            .await
            .unwrap();
        let conflicting_parent = ws_dir.join(".git/refs/remotes/origin/ws/WS-RECON-DF");
        if conflicting_parent.exists() {
            std::fs::remove_dir_all(&conflicting_parent).unwrap();
        }
        std::fs::create_dir_all(conflicting_parent.parent().unwrap()).unwrap();
        std::fs::write(&conflicting_parent, format!("{}\n", head_sha.trim())).unwrap();

        std::fs::create_dir_all(ws_dir.join(".taskflow/sessions")).unwrap();
        std::fs::write(ws_dir.join(".taskflow/sessions/main.jsonl"), "{\"t\":1}\n").unwrap();

        let out = svc
            .checkpoint_push_with_anchor(
                "WS-RECON-DF",
                &ws_dir,
                1,
                2,
                "df fallback",
                &WorkspaceRetentionPolicy::ContextOnly,
                None,
                None,
                None,
                None,
                CommitReason::TaskOutcome,
                &bare.to_string_lossy(),
                None,
            )
            .await
            .expect("checkpoint_push_with_anchor must succeed via FETCH_HEAD fallback");
        assert!(ws_dir.join("drafts/DRF-DF/DRAFT.md").exists());
        assert!(out.context_file.context_revision >= 5);

        // Non-rejection errors (such as missing remote repo) must fail fast with raw push error
        // without triggering auto-reconcile fetches.
        std::fs::write(ws_dir.join(".taskflow/sessions/main.jsonl"), "{\"t\":2}\n").unwrap();
        let broken_url = tmp.path().join("does-not-exist.git");
        let err = svc
            .checkpoint_push_with_anchor(
                "WS-RECON-DF",
                &ws_dir,
                1,
                6,
                "df fallback",
                &WorkspaceRetentionPolicy::ContextOnly,
                None,
                None,
                None,
                None,
                CommitReason::TaskOutcome,
                &broken_url.to_string_lossy(),
                None,
            )
            .await
            .unwrap_err();
        assert!(
            !err.to_string().contains("auto-reconcile fetch failed"),
            "non-rejection push failure must skip reconcile fetch, got {err:?}"
        );

        // When a genuine (fetch first) push rejection triggers reconcile and the remote upload-pack
        // returns an HTTP 500/network error, surface the fetch diagnostic and skip FETCH_HEAD fallback.
        use axum::{
            Router,
            extract::{Query as AxumQuery, State as AxumState},
            http::{HeaderValue, StatusCode, header},
            response::Response,
            routing::get,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Deserialize)]
        struct ServiceQ {
            service: Option<String>,
        }
        let pkt_line = |data: &[u8]| -> Vec<u8> {
            let mut out = format!("{:04x}", data.len() + 4).into_bytes();
            out.extend_from_slice(data);
            out
        };
        let upload_pack_hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&upload_pack_hits);
        let branch_name = "refs/heads/ws/WS-RECON-DF/epoch-1".to_string();
        let app = Router::new()
            .route(
                "/repo.git/info/refs",
                get(
                    move |AxumState(hits): AxumState<Arc<AtomicUsize>>,
                          AxumQuery(q): AxumQuery<ServiceQ>| async move {
                        let svc_name = q.service.unwrap_or_default();
                        if svc_name == "git-upload-pack" {
                            hits.fetch_add(1, Ordering::SeqCst);
                            let mut resp = Response::new(axum::body::Body::from(
                                "simulated upload-pack 500",
                            ));
                            *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
                            return resp;
                        }
                        let dummy_sha = "1111111111111111111111111111111111111111";
                        let mut body = pkt_line(format!("# service={svc_name}\n").as_bytes());
                        body.extend_from_slice(b"0000");
                        let cap_line = format!(
                            "{dummy_sha} {branch_name}\0report-status delete-refs ofs-delta agent=taskflow-test/1.0\n"
                        );
                        body.extend_from_slice(&pkt_line(cap_line.as_bytes()));
                        body.extend_from_slice(b"0000");
                        let mut resp = Response::new(axum::body::Body::from(body));
                        *resp.status_mut() = StatusCode::OK;
                        resp.headers_mut().insert(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static("application/x-git-receive-pack-advertisement"),
                        );
                        resp
                    },
                ),
            )
            .with_state(hits_clone);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        std::fs::write(ws_dir.join(".taskflow/sessions/main.jsonl"), "{\"t\":3}\n").unwrap();
        let http_url = format!("http://{addr}/repo.git");
        let err = svc
            .checkpoint_push_with_anchor(
                "WS-RECON-DF",
                &ws_dir,
                1,
                7,
                "df fallback",
                &WorkspaceRetentionPolicy::ContextOnly,
                None,
                None,
                None,
                None,
                CommitReason::TaskOutcome,
                &http_url,
                None,
            )
            .await
            .unwrap_err();
        server.abort();
        assert!(
            err.to_string().contains("auto-reconcile fetch failed"),
            "expected fetch diagnostic in error, got {err:?}"
        );
        assert_eq!(
            upload_pack_hits.load(Ordering::SeqCst),
            1,
            "network/500 fetch failure must skip FETCH_HEAD fallback fetch"
        );
    }

    #[tokio::test]
    async fn checkpoint_push_bounds_already_ancestor_retries_and_classifies_errors() {
        assert!(is_reconcilable_push_rejection(
            &TaskFlowError::GitSyncFailed(
                "! [rejected] HEAD -> refs/heads/ws/WS-1/epoch-1 (fetch first)".into()
            )
        ));
        assert!(is_reconcilable_push_rejection(
            &TaskFlowError::GitSyncFailed(
                "! [rejected] HEAD -> refs/heads/ws/WS-1/epoch-1 (non-fast-forward)".into()
            )
        ));
        assert!(!is_reconcilable_push_rejection(
            &TaskFlowError::GitSyncFailed("http 401 unauthorized".into())
        ));
        assert!(!is_reconcilable_push_rejection(
            &TaskFlowError::GitSyncFailed(
                "HTTP 413 pack payload exceeds max_pack_size_bytes".into()
            )
        ));
        assert!(!is_reconcilable_push_rejection(
            &TaskFlowError::GitSyncFailed("Connection timed out after 180s".into())
        ));

        assert!(is_remote_unreachable_or_timeout_error(
            &TaskFlowError::GitSyncFailed("fatal: unable to access '...': HTTP 500".into())
        ));
        assert!(is_remote_unreachable_or_timeout_error(
            &TaskFlowError::GitSyncFailed("Connection timed out".into())
        ));
        assert!(is_remote_unreachable_or_timeout_error(
            &TaskFlowError::GitSyncFailed("HTTP Basic: Access denied (403)".into())
        ));
        assert!(!is_remote_unreachable_or_timeout_error(
            &TaskFlowError::GitSyncFailed(
                "error: cannot lock ref 'refs/remotes/origin/ws/x'".into()
            )
        ));

        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("agent-ws");
        let ws_dir = ws_root.join("workspaces/WS-ANC-LIMIT");
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            ..Default::default()
        });
        std::fs::create_dir_all(&ws_dir).unwrap();
        svc.run_git(&ws_dir, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&ws_dir).await.unwrap();
        svc.run_git(&ws_dir, &[], &["checkout", "-B", "ws/WS-ANC-LIMIT/epoch-1"])
            .await
            .unwrap();
        GitWorkspaceService::ensure_workspace_layout(&ws_dir)
            .await
            .unwrap();
        let ctx1 = WorkspaceContextFile {
            schema_version: "2.0".into(),
            workspace_id: "WS-ANC-LIMIT".into(),
            epoch: 1,
            context_revision: 1,
            common_goal: "ancestor bound".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            shared_facts: json!({}),
            completed_task_refs: Default::default(),
            active_execution: None,
            retained_files_hashes: Default::default(),
            process_data_anchor: None,
            process_data_anchors: Vec::new(),
            updated_at: "2026-12-11T00:00:00Z".into(),
        };
        GitWorkspaceService::write_context_file_atomic(&ws_dir, &ctx1)
            .await
            .unwrap();
        svc.run_git(&ws_dir, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&ws_dir, &[], &["commit", "-m", "rev 1"])
            .await
            .unwrap();
        let anc_sha = svc
            .run_git(&ws_dir, &[], &["rev-parse", "HEAD"])
            .await
            .unwrap()
            .trim()
            .to_string();

        use axum::{
            Router,
            body::Bytes,
            extract::{Query as AxumQuery, State as AxumState},
            http::{HeaderValue, StatusCode, header},
            response::Response,
            routing::{get, post},
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Deserialize)]
        struct ServiceQ {
            service: Option<String>,
        }
        #[derive(Clone)]
        struct MockState {
            anc_sha: String,
            branch_ref: String,
            receive_pack_posts: Arc<AtomicUsize>,
        }
        let pkt_line = |data: &[u8]| -> Vec<u8> {
            let mut out = format!("{:04x}", data.len() + 4).into_bytes();
            out.extend_from_slice(data);
            out
        };
        let posts = Arc::new(AtomicUsize::new(0));
        let state = MockState {
            anc_sha,
            branch_ref: "refs/heads/ws/WS-ANC-LIMIT/epoch-1".into(),
            receive_pack_posts: Arc::clone(&posts),
        };
        let app = Router::new()
            .route(
                "/repo.git/info/refs",
                get(
                    move |AxumState(st): AxumState<MockState>,
                          AxumQuery(q): AxumQuery<ServiceQ>| async move {
                        let svc_name = q.service.unwrap_or_default();
                        let mut body = pkt_line(format!("# service={svc_name}\n").as_bytes());
                        body.extend_from_slice(b"0000");
                        let (caps, ctype) = if svc_name == "git-upload-pack" {
                            (
                                "multi_ack side-band-64k ofs-delta agent=taskflow-test/1.0",
                                "application/x-git-upload-pack-advertisement",
                            )
                        } else {
                            (
                                "report-status delete-refs ofs-delta agent=taskflow-test/1.0",
                                "application/x-git-receive-pack-advertisement",
                            )
                        };
                        let line = format!("{} {}\0{caps}\n", st.anc_sha, st.branch_ref);
                        body.extend_from_slice(&pkt_line(line.as_bytes()));
                        body.extend_from_slice(b"0000");
                        let mut resp = Response::new(axum::body::Body::from(body));
                        *resp.status_mut() = StatusCode::OK;
                        resp.headers_mut()
                            .insert(header::CONTENT_TYPE, HeaderValue::from_static(ctype));
                        resp
                    },
                ),
            )
            .route(
                "/repo.git/git-receive-pack",
                post(
                    move |AxumState(st): AxumState<MockState>, _body: Bytes| async move {
                        st.receive_pack_posts.fetch_add(1, Ordering::SeqCst);
                        let mut body = pkt_line(b"unpack ok\n");
                        body.extend_from_slice(&pkt_line(
                            format!("ng {} non-fast-forward\n", st.branch_ref).as_bytes(),
                        ));
                        body.extend_from_slice(b"0000");
                        let mut resp = Response::new(axum::body::Body::from(body));
                        *resp.status_mut() = StatusCode::OK;
                        resp.headers_mut().insert(
                            header::CONTENT_TYPE,
                            HeaderValue::from_static("application/x-git-receive-pack-result"),
                        );
                        resp
                    },
                ),
            )
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        std::fs::create_dir_all(ws_dir.join(".taskflow/sessions")).unwrap();
        std::fs::write(ws_dir.join(".taskflow/sessions/main.jsonl"), "{\"t\":1}\n").unwrap();
        let http_url = format!("http://{addr}/repo.git");
        let err = svc
            .checkpoint_push_with_anchor(
                "WS-ANC-LIMIT",
                &ws_dir,
                1,
                2,
                "ancestor bound",
                &WorkspaceRetentionPolicy::ContextOnly,
                None,
                None,
                None,
                None,
                CommitReason::TaskOutcome,
                &http_url,
                None,
            )
            .await
            .unwrap_err();
        server.abort();
        assert!(is_reconcilable_push_rejection(&err), "got {err:?}");
        assert_eq!(
            posts.load(Ordering::SeqCst),
            2,
            "is_already_ancestor retry must execute at most once (initial push + 1 retry)"
        );
    }

    #[tokio::test]
    async fn v25_collect_repo_diff_stat_redacts_secrets_handles_unborn_excludes_ssh_and_base_sha() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("work").to_string_lossy().to_string(),
            ..Default::default()
        });
        assert!(GitWorkspaceService::is_protected_tmp_runtime_child(
            std::ffi::OsStr::new("chat-attachments")
        ));

        svc.set_workspace_redactor(
            "WS-STAT",
            1,
            Arc::new(crate::runtime_resources::SecretRedactor::from_entries(&[
                taskflow_proto::ResolvedSecretEntry {
                    alias: "API_TOK".into(),
                    value: "live_ws_secret_42".into(),
                },
            ])),
        );

        let repo_dir = tmp.path().join("repo");
        std::fs::create_dir_all(repo_dir.join(".ssh")).unwrap();
        let run = |args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&repo_dir)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        run(&["init", "-b", "main"]);
        run(&["config", "user.name", "Tester"]);
        run(&["config", "user.email", "tester@localhost"]);

        // Unborn repo with staged change + excluded .ssh file
        std::fs::write(repo_dir.join("init_live_ws_secret_42.md"), "hello\n").unwrap();
        std::fs::write(repo_dir.join(".ssh/id_rsa"), "PRIVATE KEY\n").unwrap();
        run(&["add", "init_live_ws_secret_42.md", ".ssh/id_rsa"]);

        let unborn_stat = svc
            .collect_repo_diff_stat(
                "WS-STAT",
                &repo_dir,
                1,
                None,
                None,
                Some("ghs_scoped_88"),
                &[
                    ".ssh/id_rsa".into(),
                    "untracked_ghs_scoped_88_https://user:ghp_emb_77@example.com/a.txt".into(),
                ],
                GitRepoScope::Data,
            )
            .await
            .unwrap();
        assert!(
            unborn_stat.contains("[REDACTED:API_TOK]"),
            "missing [REDACTED:API_TOK] in: {unborn_stat}"
        );
        assert!(
            unborn_stat.contains("[REDACTED:git_token]"),
            "missing [REDACTED:git_token] in: {unborn_stat}"
        );
        assert!(!unborn_stat.contains("live_ws_secret_42"));
        assert!(!unborn_stat.contains("ghs_scoped_88"));
        assert!(!unborn_stat.contains("ghp_emb_77"));
        assert!(!unborn_stat.contains(".ssh/id_rsa"));

        run(&["commit", "-m", "initial commit"]);
        let head1 = run(&["rev-parse", "HEAD"]);

        // Clean repo with base_sha == HEAD or invalid base_sha must return None (never git show HEAD)
        assert_eq!(
            svc.collect_repo_diff_stat(
                "WS-STAT",
                &repo_dir,
                0,
                Some(&head1),
                Some(&head1),
                None,
                &[],
                GitRepoScope::Data,
            )
            .await,
            None
        );
        assert_eq!(
            svc.collect_repo_diff_stat(
                "WS-STAT",
                &repo_dir,
                0,
                Some(&head1),
                Some("not-hex!"),
                None,
                &[],
                GitRepoScope::Data,
            )
            .await,
            None
        );

        // Second commit + base_sha == head1 shows diff against head1 and redacts secrets
        std::fs::write(repo_dir.join("feature_ghs_scoped_88.rs"), "pub fn f() {}\n").unwrap();
        run(&["add", "feature_ghs_scoped_88.rs"]);
        run(&["commit", "-m", "second commit"]);
        let head2 = run(&["rev-parse", "HEAD"]);

        let range_stat = svc
            .collect_repo_diff_stat(
                "WS-STAT",
                &repo_dir,
                0,
                Some(&head2),
                Some(&head1),
                Some("ghs_scoped_88"),
                &[],
                GitRepoScope::Data,
            )
            .await
            .unwrap();
        assert!(
            range_stat.contains("feature_[REDACTED:git_token]"),
            "unexpected range_stat: {range_stat}"
        );
        assert!(!range_stat.contains("ghs_scoped_88"));
        assert!(!range_stat.contains("init_"));
    }

    #[test]
    fn redact_embedded_url_credentials_handles_utf8_prefix_multi_urls_and_non_http_schemes() {
        let line = "测试http://alice:sec123@git.example.com/a.git\thttps://bob:ghp_tok@example.com/b.git?access_token=abc,ssh://deploy:keypw@host.local:22/repo;postgres://pguser:pgpass@db.local:5432/app?token=qtok\tredis://:rpass@cache.local:6379/0";
        let redacted = GitWorkspaceService::redact_embedded_url_credentials_multiline(line);
        assert!(redacted.starts_with("测试http://"));
        for leaked in [
            "sec123", "ghp_tok", "abc", "keypw", "pguser", "pgpass", "qtok", "rpass",
        ] {
            assert!(
                !redacted.contains(leaked),
                "secret '{leaked}' leaked in redacted output: {redacted}"
            );
        }
        assert!(redacted.contains("http://git.example.com/a.git"));
        assert!(redacted.contains("https://example.com/b.git"));
        assert!(redacted.contains("ssh://deploy@host.local:22/repo"));
        assert!(redacted.contains("postgres://db.local:5432/app"));
        assert!(redacted.contains("redis://cache.local:6379/0"));
    }

    #[test]
    fn workspace_redactor_enforces_epoch_monotonicity() {
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig::default());
        let r_ep2 = Arc::new(crate::runtime_resources::SecretRedactor::from_entries(&[
            taskflow_proto::ResolvedSecretEntry {
                alias: "EP2".into(),
                value: "secret_ep2_val".into(),
            },
        ]));
        let r_ep1 = Arc::new(crate::runtime_resources::SecretRedactor::from_entries(&[
            taskflow_proto::ResolvedSecretEntry {
                alias: "EP1".into(),
                value: "secret_ep1_val".into(),
            },
        ]));

        svc.set_workspace_redactor("WS-EPOCH", 2, r_ep2);
        // Stale epoch 1 must NOT overwrite or remove epoch 2 redactor
        svc.set_workspace_redactor("WS-EPOCH", 1, r_ep1);
        svc.remove_workspace_redactor("WS-EPOCH", Some(1));
        assert_eq!(svc.workspace_redactor("WS-EPOCH").rule_count(), 1);
        assert!(
            svc.workspace_redactor("WS-EPOCH")
                .redact_str("val=secret_ep2_val")
                .contains("[REDACTED:EP2]")
        );

        // Matching epoch 2 removes it
        svc.remove_workspace_redactor("WS-EPOCH", Some(2));
        assert_eq!(svc.workspace_redactor("WS-EPOCH").rule_count(), 0);
    }

    #[tokio::test]
    async fn collect_repo_diff_stat_with_dirty_and_base_sha_includes_committed_and_dirty_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let repo_dir = tmp.path().join("repo");
        std::fs::create_dir_all(&repo_dir).unwrap();
        let run = |args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(&repo_dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        run(&["init", "-b", "main"]);
        run(&["config", "user.name", "Tester"]);
        run(&["config", "user.email", "tester@localhost"]);
        std::fs::write(repo_dir.join("base.txt"), "base\n").unwrap();
        run(&["add", "base.txt"]);
        run(&["commit", "-m", "base"]);
        let base_sha = run(&["rev-parse", "HEAD"]);

        std::fs::write(repo_dir.join("committed_since_base.rs"), "pub fn a() {}\n").unwrap();
        run(&["add", "committed_since_base.rs"]);
        run(&["commit", "-m", "committed delta"]);
        let head_sha = run(&["rev-parse", "HEAD"]);

        // Now add a dirty tracked edit on top of head_sha and check diff against base_sha
        std::fs::write(repo_dir.join("dirty_wip.rs"), "pub fn wip() {}\n").unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig::default());
        let stat = svc
            .collect_repo_diff_stat(
                "WS-DIFF-BASE",
                &repo_dir,
                1,
                Some(&head_sha),
                Some(&base_sha),
                None,
                &["dirty_wip.rs".to_string()],
                GitRepoScope::Data,
            )
            .await
            .unwrap();
        assert!(
            stat.contains("committed_since_base.rs"),
            "missing committed delta since base_sha in diff_stat: {stat}"
        );
        assert!(
            stat.contains("dirty_wip.rs"),
            "missing dirty WIP file in diff_stat: {stat}"
        );
    }

    #[tokio::test]
    async fn inspect_workspace_git_status_uses_per_repo_base_shas_without_cross_contamination() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_id = "WS-SPLIT-SHA";
        let ws_dir = tmp.path().join("workspaces").join(ws_id);
        let data_dir = tmp.path().join(".workdata").join(ws_id);
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();

        let git_in = |dir: &Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        git_in(&ws_dir, &["init", "-b", "main"]);
        git_in(&ws_dir, &["config", "user.name", "Tester"]);
        git_in(&ws_dir, &["config", "user.email", "t@localhost"]);
        std::fs::write(ws_dir.join("README.md"), "# Init\n").unwrap();
        git_in(&ws_dir, &["add", "README.md"]);
        git_in(&ws_dir, &["commit", "-m", "ws init"]);
        let ws_base_sha = git_in(&ws_dir, &["rev-parse", "HEAD"]);

        git_in(&data_dir, &["init", "-b", "main"]);
        git_in(&data_dir, &["config", "user.name", "Tester"]);
        git_in(&data_dir, &["config", "user.email", "t@localhost"]);
        std::fs::write(data_dir.join("lib.rs"), "pub fn init() {}\n").unwrap();
        git_in(&data_dir, &["add", "lib.rs"]);
        git_in(&data_dir, &["commit", "-m", "data init"]);
        let data_base_sha = git_in(&data_dir, &["rev-parse", "HEAD"]);

        // Modify & cleanly commit ONLY workspace repo; data repo remains clean at data_base_sha.
        std::fs::create_dir_all(ws_dir.join("artifacts")).unwrap();
        std::fs::write(ws_dir.join("artifacts/doc_only.md"), "updated spec\n").unwrap();
        git_in(&ws_dir, &["add", "-A"]);
        git_in(&ws_dir, &["commit", "-m", "docs: add doc_only"]);

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        });
        let resp = svc
            .inspect_workspace_git_status(&AgentWorkspaceGitStatusRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: taskflow_proto::GitStatusScopeFilter::All,
                refresh_remote: false,
                force: false,
                workspace_git_repo_url: None,
                workspace_base_ref: Some("main".into()),
                workspace_expected_branch: Some("main".into()),
                workspace_scoped_git_token: None,
                process_data_store: Some(taskflow_proto::ProcessDataStoreConfig {
                    enabled: true,
                    git_repo_url: "https://example.com/data.git".into(),
                    base_ref: "main".into(),
                    work_branch: Some("main".into()),
                    sync_policy: taskflow_proto::DataRepoSyncPolicy::ManualPushOnly,
                    required_disk_mb: 0,
                    storage_tags: vec![],
                    clone_depth: None,
                    credential_ref: None,
                    ..Default::default()
                }),
                data_expected_branch: Some("main".into()),
                include_diff_stat: true,
                include_diff_patch: false,
                base_sha: None,
                workspace_base_sha: Some(ws_base_sha),
                data_base_sha: Some(data_base_sha),
                repo_id: None,
                data_base_shas: Default::default(),
            })
            .await
            .unwrap();

        assert!(
            resp.data_repo.diff_stat_summary.is_none(),
            "unchanged data repo must NOT fall back to git show -n 1 HEAD when data_base_sha == HEAD: {:?}",
            resp.data_repo.diff_stat_summary
        );
        let ws_stat = resp
            .workspace_repo
            .diff_stat_summary
            .expect("workspace repo must produce diff_stat against workspace_base_sha");
        assert!(
            ws_stat.contains("doc_only.md"),
            "missing doc_only.md in workspace diff_stat: {ws_stat}"
        );
    }

    #[tokio::test]
    async fn multi_repo_container_checkout_ignore_refresh_and_quiesce() {
        let tmp = tempfile::tempdir().unwrap();
        let bare_api = tmp.path().join("api.git");
        let bare_lib = tmp.path().join("shared-lib.git");
        let seed_api = tmp.path().join("seed-api");
        let seed_lib = tmp.path().join("seed-lib");
        let agent_root = tmp.path().join("agent-root");

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: agent_root.to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(
            tmp.path(),
            &[],
            &["init", "--bare", bare_api.to_str().unwrap()],
        )
        .await
        .unwrap();
        svc.run_git(
            tmp.path(),
            &[],
            &["init", "--bare", bare_lib.to_str().unwrap()],
        )
        .await
        .unwrap();

        // Seed `api` repo with `.gitignore` covering `target/`
        svc.run_git(
            tmp.path(),
            &[],
            &["init", "-b", "main", seed_api.to_str().unwrap()],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&seed_api).await.unwrap();
        std::fs::write(seed_api.join(".gitignore"), "target/\n").unwrap();
        std::fs::write(seed_api.join("lib.rs"), "pub fn api_v1() {}\n").unwrap();
        svc.run_git(&seed_api, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed_api, &[], &["commit", "-m", "api init"])
            .await
            .unwrap();
        svc.run_git(
            &seed_api,
            &[],
            &["push", bare_api.to_str().unwrap(), "HEAD:refs/heads/main"],
        )
        .await
        .unwrap();

        // Seed `shared-lib` repo
        svc.run_git(
            tmp.path(),
            &[],
            &["init", "-b", "main", seed_lib.to_str().unwrap()],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&seed_lib).await.unwrap();
        std::fs::write(seed_lib.join("shared.rs"), "pub const V: u32 = 1;\n").unwrap();
        svc.run_git(&seed_lib, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed_lib, &[], &["commit", "-m", "lib init"])
            .await
            .unwrap();
        svc.run_git(
            &seed_lib,
            &[],
            &["push", bare_lib.to_str().unwrap(), "HEAD:refs/heads/main"],
        )
        .await
        .unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "api".into(),
                    mount_path: "services/api".into(),
                    git_repo_url: format!("{}#v26", bare_api.to_string_lossy()),
                    base_ref: "main".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    role: DataRepoRole::Primary,
                    credential_ref: Some("cred:secret-token".into()),
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "shared-lib".into(),
                    mount_path: "libs/shared-lib".into(),
                    git_repo_url: bare_lib.to_string_lossy().to_string(),
                    base_ref: "main".into(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    role: DataRepoRole::Dependency,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        // Note: file:// URLs work directly; replace `#v26` on api url cleanly:
        let mut pds_local = pds;
        pds_local.repos[0].git_repo_url = bare_api.to_string_lossy().to_string();

        let out = svc
            .checkout_data_repo("WS-MULTI-UNIT", None, &pds_local, None, None, &[])
            .await
            .unwrap();
        let data_dir = PathBuf::from(&out.active_data_dir);
        assert!(data_dir.join("services/api/lib.rs").exists());
        assert!(data_dir.join("libs/shared-lib/shared.rs").exists());

        // Manifest `<ws_dir>/.taskflow/data_repos.json` exists without credential_ref plaintext,
        // and legacy `.taskflow-data-repos.json` inside `$DATA` is removed.
        let ws_dir = svc.workspace_dir("WS-MULTI-UNIT", None);
        let manifest_text =
            std::fs::read_to_string(ws_dir.join(".taskflow/data_repos.json")).unwrap();
        assert!(!data_dir.join(".taskflow-data-repos.json").exists());
        assert!(!manifest_text.contains("cred:secret-token"));
        assert!(manifest_text.contains("services/api"));
        assert!(manifest_text.contains("libs/shared-lib"));

        // Per-subrepo `.gitignore` + manifest ignore detection inside MULTI_SUBDIR container
        std::fs::create_dir_all(data_dir.join("services/api/target")).unwrap();
        std::fs::write(data_dir.join("services/api/target/foo.bin"), "ignored\n").unwrap();
        let ignored = GitWorkspaceService::detect_git_ignored_paths(
            &data_dir,
            &[
                ".taskflow-data-repos.json".to_string(),
                "services/api/target/foo.bin".to_string(),
                "libs/shared-lib/shared.rs".to_string(),
            ],
        );
        assert!(ignored.contains(".taskflow-data-repos.json"));
        assert!(ignored.contains("services/api/target/foo.bin"));
        assert!(!ignored.contains("libs/shared-lib/shared.rs"));

        // Pushing ReadOnlyPull repo explicitly returns READ_ONLY_REPO_PUSH_FORBIDDEN
        let push_ro_err = svc
            .push_data_repo_now(&PushDataRepoRequest {
                workspace_id: "WS-MULTI-UNIT".into(),
                work_dir: None,
                epoch: 1,
                instance_token: String::new(),
                process_data_store: pds_local.clone(),
                message: Some("should fail".into()),
                repo_id: Some("shared-lib".into()),
                enforce_sync_policy: false,
            })
            .await
            .unwrap_err();
        assert!(
            push_ro_err
                .to_string()
                .contains("READ_ONLY_REPO_PUSH_FORBIDDEN"),
            "unexpected error: {push_ro_err}"
        );

        // Clean local edit on `shared-lib` does NOT block quiesce (marked skipped_read_only=true),
        // while `api` edit gets committed & pushed.
        std::fs::write(data_dir.join("services/api/lib.rs"), "pub fn api_v2() {}\n").unwrap();
        std::fs::write(data_dir.join("libs/shared-lib/shared.rs"), "dirty local\n").unwrap();
        let q_out = svc
            .quiesce_push_data_repo("WS-MULTI-UNIT", None, &pds_local, "quiesce multi")
            .await
            .unwrap();
        assert_eq!(q_out.sealed_data_repos.len(), 2);
        let ro_seal = q_out
            .sealed_data_repos
            .iter()
            .find(|s| s.repo_id == "shared-lib")
            .unwrap();
        assert!(ro_seal.skipped_read_only);
        assert!(!ro_seal.auto_committed);
        let api_seal = q_out
            .sealed_data_repos
            .iter()
            .find(|s| s.repo_id == "api")
            .unwrap();
        assert!(api_seal.auto_committed);
        assert!(!api_seal.skipped_read_only);

        // Restore `shared-lib` clean, push v2 from peer, and verify targeted refresh fast-forwards.
        svc.run_git(
            &data_dir.join("libs/shared-lib"),
            &[],
            &["checkout", "--", "shared.rs"],
        )
        .await
        .unwrap();
        std::fs::write(seed_lib.join("shared.rs"), "pub const V: u32 = 2;\n").unwrap();
        svc.run_git(&seed_lib, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed_lib, &[], &["commit", "-m", "lib v2"])
            .await
            .unwrap();
        svc.run_git(
            &seed_lib,
            &[],
            &["push", bare_lib.to_str().unwrap(), "HEAD:refs/heads/main"],
        )
        .await
        .unwrap();
        let peer_v2_sha = svc.read_head_sha(&seed_lib).await.unwrap();

        let ref_out = svc
            .refresh_data_repo_now(&RefreshDataRepoRequest {
                workspace_id: "WS-MULTI-UNIT".into(),
                work_dir: None,
                epoch: 1,
                instance_token: String::new(),
                process_data_store: pds_local.clone(),
                repo_id: Some("shared-lib".into()),
            })
            .await
            .unwrap();
        assert!(ref_out.updated);
        assert_eq!(ref_out.head_commit_sha.as_str(), peer_v2_sha.as_str());

        // Multi-repo `inspect_workspace_git_status` populates `layout_mode` and `data_repos`.
        let ws_dir = svc.workspace_dir("WS-MULTI-UNIT", None);
        GitWorkspaceService::ensure_workspace_layout(&ws_dir)
            .await
            .unwrap();
        let status_resp = svc
            .inspect_workspace_git_status(&AgentWorkspaceGitStatusRequest {
                workspace_id: "WS-MULTI-UNIT".into(),
                work_dir: None,
                scope: taskflow_proto::GitStatusScopeFilter::Data,
                refresh_remote: false,
                force: false,
                workspace_git_repo_url: None,
                workspace_base_ref: None,
                workspace_expected_branch: None,
                workspace_scoped_git_token: None,
                process_data_store: Some(pds_local),
                data_expected_branch: None,
                include_diff_stat: false,
                include_diff_patch: false,
                base_sha: None,
                workspace_base_sha: None,
                data_base_sha: None,
                repo_id: None,
                data_base_shas: Default::default(),
            })
            .await
            .unwrap();
        assert_eq!(
            status_resp.layout_mode,
            taskflow_proto::DataStoreLayoutMode::MultiSubdir
        );
        assert_eq!(status_resp.data_repos.len(), 2);
    }

    #[test]
    fn multi_repo_scoped_token_origin_isolation_and_cred_ref_filter() {
        assert!(should_attach_scoped_token(
            "origin",
            Some("https://repo-a.internal:8443/org/api.git"),
            Some("https://repo-a.internal:8443/org/other.git"),
        ));
        assert!(!should_attach_scoped_token(
            "origin",
            Some("https://repo-a.internal:8443/org/api.git"),
            Some("https://repo-b.internal:8443/org/web.git"),
        ));
        assert!(!should_attach_scoped_token(
            "origin",
            Some("http://repo-a.internal:8443/org/api.git"),
            Some("https://repo-a.internal:8443/org/api.git"),
        ));

        let mut cfg_cred = ProcessDataStoreConfig {
            credential_ref: Some("  cred:my-secret-id  ".to_string()),
            ..Default::default()
        };
        assert_eq!(resolved_pds_git_token(&cfg_cred), None);

        cfg_cred.credential_ref = Some("  glpat-live-token-123 ".to_string());
        assert_eq!(
            resolved_pds_git_token(&cfg_cred),
            Some("glpat-live-token-123")
        );

        cfg_cred.credential_ref = Some("   ".to_string());
        assert_eq!(resolved_pds_git_token(&cfg_cred), None);
    }

    #[tokio::test]
    async fn sync_data_repos_config_atomic_dirty_precheck_and_parent_cleanup() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });

        let bare_api = tmp.path().join("api.git");
        let seed_api = tmp.path().join("seed-api");
        let bare_worker = tmp.path().join("worker.git");
        let seed_worker = tmp.path().join("seed-worker");
        std::fs::create_dir_all(&bare_api).unwrap();
        std::fs::create_dir_all(&bare_worker).unwrap();
        svc.run_git(
            tmp.path(),
            &[],
            &["init", "--bare", bare_api.to_str().unwrap()],
        )
        .await
        .unwrap();
        svc.run_git(
            tmp.path(),
            &[],
            &["init", "--bare", bare_worker.to_str().unwrap()],
        )
        .await
        .unwrap();

        for (seed, bare, file) in [
            (&seed_api, &bare_api, "api.rs"),
            (&seed_worker, &bare_worker, "worker.rs"),
        ] {
            svc.run_git(
                tmp.path(),
                &[],
                &["init", "-b", "main", seed.to_str().unwrap()],
            )
            .await
            .unwrap();
            svc.configure_git_repo_identity(seed).await.unwrap();
            std::fs::write(seed.join(file), "pub fn init() {}\n").unwrap();
            svc.run_git(seed, &[], &["add", "-A"]).await.unwrap();
            svc.run_git(seed, &[], &["commit", "-m", "init"])
                .await
                .unwrap();
            svc.run_git(
                seed,
                &[],
                &["push", bare.to_str().unwrap(), "HEAD:refs/heads/main"],
            )
            .await
            .unwrap();
        }

        let initial_pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "api".into(),
                    mount_path: "services/api".into(),
                    git_repo_url: bare_api.to_string_lossy().to_string(),
                    base_ref: "main".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    role: DataRepoRole::Primary,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "worker".into(),
                    mount_path: "nested/sub/worker".into(),
                    git_repo_url: bare_worker.to_string_lossy().to_string(),
                    base_ref: "main".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let out = svc
            .checkout_data_repo("WS-ATOMIC-SYNC", None, &initial_pds, None, None, &[])
            .await
            .unwrap();
        let data_dir = PathBuf::from(&out.active_data_dir);
        assert!(data_dir.join("services/api/api.rs").exists());
        assert!(data_dir.join("nested/sub/worker/worker.rs").exists());

        // Make second repo dirty, then attempt removing BOTH repos without force_remove_dirty.
        // Pre-check must fail before removing the first clean repo!
        std::fs::write(
            data_dir.join("nested/sub/worker/dirty.txt"),
            "uncommitted\n",
        )
        .unwrap();
        let kept_none = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![DataRepoConfig {
                repo_id: "extra".into(),
                mount_path: "extra".into(),
                git_repo_url: bare_api.to_string_lossy().to_string(),
                base_ref: "main".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let fail_req = SyncDataRepoConfigRequest {
            workspace_id: "WS-ATOMIC-SYNC".into(),
            work_dir: None,
            epoch: 1,
            instance_token: String::new(),
            process_data_store: Some(kept_none.clone()),
            force_remove_dirty: false,
            removed_repo_mounts: vec![
                ("api".into(), "services/api".into()),
                ("worker".into(), "nested/sub/worker".into()),
            ],
        };
        assert!(
            svc.sync_data_repos_config(&fail_req, &data_dir, &kept_none)
                .await
                .is_err()
        );
        assert!(
            data_dir.join("services/api/api.rs").exists(),
            "first clean repo must remain untouched when second repo fails dirty precheck"
        );

        // Retry removing only `nested/sub/worker` with force_remove_dirty=true;
        // empty intermediate parent dirs `nested/sub` and `nested` must be cleaned up inside data_dir.
        let keep_api = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![initial_pds.repos[0].clone()],
            ..Default::default()
        };
        let force_req = SyncDataRepoConfigRequest {
            workspace_id: "WS-ATOMIC-SYNC".into(),
            work_dir: None,
            epoch: 1,
            instance_token: String::new(),
            process_data_store: Some(keep_api.clone()),
            force_remove_dirty: true,
            removed_repo_mounts: vec![("worker".into(), "nested/sub/worker".into())],
        };
        svc.sync_data_repos_config(&force_req, &data_dir, &keep_api)
            .await
            .unwrap();
        assert!(!data_dir.join("nested/sub/worker").exists());
        assert!(!data_dir.join("nested/sub").exists());
        assert!(!data_dir.join("nested").exists());
        assert!(data_dir.exists());
        assert!(data_dir.join("services/api/api.rs").exists());
    }

    #[tokio::test]
    async fn inspect_workspace_git_status_multi_repo_diff_stat_bounds_and_filters() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });

        let make_bare_and_seed = |name: &str| {
            let bare = tmp.path().join(format!("{name}.git"));
            let seed = tmp.path().join(format!("seed-{name}"));
            (bare, seed)
        };
        let (bare_a, seed_a) = make_bare_and_seed("a");
        let (bare_b, seed_b) = make_bare_and_seed("b");
        let (bare_c, seed_c) = make_bare_and_seed("c");
        let (bare_ro, seed_ro) = make_bare_and_seed("ro");

        let mut head_shas = Vec::new();
        for (bare, seed, idx) in [
            (&bare_a, &seed_a, 0usize),
            (&bare_b, &seed_b, 1),
            (&bare_c, &seed_c, 2),
            (&bare_ro, &seed_ro, 3),
        ] {
            std::fs::create_dir_all(bare).unwrap();
            svc.run_git(tmp.path(), &[], &["init", "--bare", bare.to_str().unwrap()])
                .await
                .unwrap();
            svc.run_git(
                tmp.path(),
                &[],
                &["init", "-b", "main", seed.to_str().unwrap()],
            )
            .await
            .unwrap();
            svc.configure_git_repo_identity(seed).await.unwrap();
            std::fs::write(seed.join(format!("file_{idx}.txt")), "v1\n").unwrap();
            svc.run_git(seed, &[], &["add", "-A"]).await.unwrap();
            svc.run_git(seed, &[], &["commit", "-m", "init"])
                .await
                .unwrap();
            svc.run_git(
                seed,
                &[],
                &["push", bare.to_str().unwrap(), "HEAD:refs/heads/main"],
            )
            .await
            .unwrap();
            head_shas.push(svc.read_head_sha(seed).await.unwrap());
        }

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "repo-a".into(),
                    mount_path: "repo-a".into(),
                    git_repo_url: bare_a.to_string_lossy().to_string(),
                    base_ref: "main".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    role: DataRepoRole::Primary,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "repo-b".into(),
                    mount_path: "repo-b".into(),
                    git_repo_url: bare_b.to_string_lossy().to_string(),
                    base_ref: "main".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "repo-c".into(),
                    mount_path: "repo-c".into(),
                    git_repo_url: bare_c.to_string_lossy().to_string(),
                    base_ref: "main".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "ref-ro".into(),
                    mount_path: "ref-ro".into(),
                    git_repo_url: bare_ro.to_string_lossy().to_string(),
                    base_ref: "main".into(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    role: DataRepoRole::Dependency,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let out = svc
            .checkout_data_repo("WS-DIFF-STAT", None, &pds, None, None, &[])
            .await
            .unwrap();
        let data_dir = PathBuf::from(&out.active_data_dir);
        let ws_dir = svc.workspace_dir("WS-DIFF-STAT", None);
        GitWorkspaceService::ensure_workspace_layout(&ws_dir)
            .await
            .unwrap();

        // Advance repo-a and repo-b with huge filenames/changes so diff stat truncation can be checked;
        // leave repo-c clean & omit it from `data_base_shas`; make ref-ro dirty.
        for i in 0..80 {
            let long_name = format!("very_long_segment_for_diff_budget_check_{i:02}_abcdefghij.rs");
            std::fs::write(data_dir.join("repo-a").join(&long_name), "pub fn x() {}\n").unwrap();
            std::fs::write(data_dir.join("repo-b").join(&long_name), "pub fn y() {}\n").unwrap();
        }
        std::fs::write(data_dir.join("ref-ro/ro_dirty.txt"), "dirty ro\n").unwrap();

        let mut base_shas = BTreeMap::new();
        base_shas.insert("repo-a".to_string(), head_shas[0].clone());
        base_shas.insert("repo-b".to_string(), head_shas[1].clone());

        let status = svc
            .inspect_workspace_git_status(&AgentWorkspaceGitStatusRequest {
                workspace_id: "WS-DIFF-STAT".into(),
                work_dir: None,
                scope: taskflow_proto::GitStatusScopeFilter::Data,
                refresh_remote: false,
                force: true,
                workspace_git_repo_url: None,
                workspace_base_ref: None,
                workspace_expected_branch: None,
                workspace_scoped_git_token: None,
                process_data_store: Some(pds),
                data_expected_branch: None,
                include_diff_stat: true,
                include_diff_patch: false,
                base_sha: None,
                workspace_base_sha: None,
                data_base_sha: None,
                repo_id: None,
                data_base_shas: base_shas,
            })
            .await
            .unwrap();

        // Writable dirty_count = 80 (repo-a) + 80 (repo-b) = 160; ref-ro's dirty file excluded.
        assert_eq!(status.data_repo.dirty_count, 160);
        let ro_entry = status
            .data_repos
            .iter()
            .find(|r| r.repo_id == "ref-ro")
            .unwrap();
        assert!(ro_entry.status.diff_stat_summary.is_none());
        let c_entry = status
            .data_repos
            .iter()
            .find(|r| r.repo_id == "repo-c")
            .unwrap();
        assert!(c_entry.status.diff_stat_summary.is_none());

        let agg = status.data_repo.diff_stat_summary.as_deref().unwrap();
        assert!(
            agg.len() <= 4096,
            "aggregated diff len {} > 4096",
            agg.len()
        );
        assert!(agg.contains("=== [repo-a] diff ==="));
    }

    #[tokio::test]
    async fn list_scoped_dir_recursive_live_respects_subrepo_gitignore() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });
        let bare = tmp.path().join("api.git");
        let seed = tmp.path().join("seed-api");
        std::fs::create_dir_all(&bare).unwrap();
        svc.run_git(tmp.path(), &[], &["init", "--bare", bare.to_str().unwrap()])
            .await
            .unwrap();
        svc.run_git(
            tmp.path(),
            &[],
            &["init", "-b", "main", seed.to_str().unwrap()],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&seed).await.unwrap();
        std::fs::write(seed.join(".gitignore"), "generated_out/\n*.ignored\n").unwrap();
        std::fs::create_dir_all(seed.join("src")).unwrap();
        std::fs::write(seed.join("src/main.rs"), "fn main() {}\n").unwrap();
        svc.run_git(&seed, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed, &[], &["commit", "-m", "init"])
            .await
            .unwrap();
        svc.run_git(
            &seed,
            &[],
            &["push", bare.to_str().unwrap(), "HEAD:refs/heads/main"],
        )
        .await
        .unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![DataRepoConfig {
                repo_id: "api".into(),
                mount_path: "services/api".into(),
                git_repo_url: bare.to_string_lossy().to_string(),
                base_ref: "main".into(),
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                role: DataRepoRole::Primary,
                ..Default::default()
            }],
            ..Default::default()
        };
        let out = svc
            .checkout_data_repo("WS-REC-IGNORE", None, &pds, None, None, &[])
            .await
            .unwrap();
        let data_dir = PathBuf::from(&out.active_data_dir);
        std::fs::create_dir_all(data_dir.join("services/api/generated_out")).unwrap();
        std::fs::write(
            data_dir.join("services/api/generated_out/secret.txt"),
            "ignored dir",
        )
        .unwrap();
        std::fs::write(data_dir.join("services/api/foo.ignored"), "ignored file").unwrap();

        let (_, _, entries, _) = svc
            .list_scoped_dir_recursive_live(
                "WS-REC-IGNORE",
                None,
                WorkspaceFileScope::Data,
                None,
                false,
                true,
                200,
            )
            .unwrap();
        let paths: Vec<&str> = entries.iter().map(|e| e.path.as_str()).collect();
        assert!(paths.contains(&"services/api/src/main.rs"));
        assert!(!paths.iter().any(|p| p.contains("generated_out")));
        assert!(!paths.iter().any(|p| p.ends_with("foo.ignored")));
    }

    #[test]
    fn compact_session_jsonl_shrinks_oversized_tool_payloads_losslessly() {
        let tmp = tempfile::tempdir().unwrap();
        let jsonl_path = tmp.path().join("main.jsonl");
        let big_prefix = "const x = 1;\n".repeat(12_000);
        let big_suffix = "// end\n".repeat(8_000);
        let rec1 = SessionUpdateRecord {
            seq: 1,
            workspace_id: "WS-COMPACT".into(),
            task_id: "TSK-1".into(),
            item_id: "ITM-1".into(),
            session_key: "main".into(),
            turn_index: 1,
            kind: taskflow_proto::SessionUpdateKind::UserPrompt,
            payload: json!({"text": "run edit"}),
            timestamp: "2026-12-13T10:00:00Z".into(),
        };
        let rec2 = SessionUpdateRecord {
            seq: 2,
            workspace_id: "WS-COMPACT".into(),
            task_id: "TSK-1".into(),
            item_id: "ITM-1".into(),
            session_key: "main".into(),
            turn_index: 1,
            kind: taskflow_proto::SessionUpdateKind::ToolCallUpdate,
            payload: json!({
                "sessionUpdate": "tool_call_update",
                "kind": "edit",
                "rawInput": {"Edits": [{"Target": "a", "Replacement": "b"}], "pad": "z".repeat(40_000)},
                "content": [{
                    "type": "diff",
                    "path": "src/main.rs",
                    "oldText": format!("{big_prefix}let v = 1;\n{big_suffix}"),
                    "newText": format!("{big_prefix}let v = 2;\n{big_suffix}")
                }]
            }),
            timestamp: "2026-12-13T10:00:01Z".into(),
        };
        let rec3 = SessionUpdateRecord {
            seq: 3,
            workspace_id: "WS-COMPACT".into(),
            task_id: "TSK-1".into(),
            item_id: "ITM-1".into(),
            session_key: "main".into(),
            turn_index: 1,
            kind: taskflow_proto::SessionUpdateKind::TurnCompleted,
            payload: json!({"stop_reason": "end_turn", "turn_count": 1}),
            timestamp: "2026-12-13T10:00:02Z".into(),
        };

        let raw = format!(
            "{}\n{}\n{}\n",
            serde_json::to_string(&rec1).unwrap(),
            serde_json::to_string(&rec2).unwrap(),
            serde_json::to_string(&rec3).unwrap()
        );
        std::fs::write(&jsonl_path, raw.as_bytes()).unwrap();

        let outcome = compact_session_jsonl_file_sync(&jsonl_path, 64 * 1024, 32 * 1024)
            .unwrap()
            .expect("oversized file should be compacted");
        let (before_bytes, after_bytes, trimmed_head) = outcome;
        assert!(before_bytes > 64 * 1024);
        assert!(after_bytes < before_bytes);
        assert!(after_bytes <= 64 * 1024);
        assert!(!trimmed_head);

        let lines: Vec<SessionUpdateRecord> = std::fs::read_to_string(&jsonl_path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0].seq, 1);
        assert_eq!(lines[1].seq, 2);
        assert_eq!(lines[2].seq, 3);
        assert_eq!(
            lines[1]
                .payload
                .get("rawInput")
                .and_then(|v| v.get("truncated"))
                .and_then(|v| v.as_bool()),
            Some(true)
        );
    }

    #[test]
    fn compact_session_jsonl_trims_oldest_lines_when_still_above_limit() {
        let tmp = tempfile::tempdir().unwrap();
        let jsonl_path = tmp.path().join("main.jsonl");
        let mut raw = String::new();
        for seq in 1..=120u64 {
            let rec = SessionUpdateRecord {
                seq,
                workspace_id: "WS-TRIM".into(),
                task_id: "TSK-1".into(),
                item_id: "ITM-1".into(),
                session_key: "main".into(),
                turn_index: seq as u32,
                kind: taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                payload: json!({"content": {"type": "text", "text": format!("msg-{seq}-{}", "a".repeat(120))}}),
                timestamp: "2026-12-13T10:00:00Z".into(),
            };
            raw.push_str(&serde_json::to_string(&rec).unwrap());
            raw.push('\n');
        }
        std::fs::write(&jsonl_path, raw.as_bytes()).unwrap();

        let (before_bytes, after_bytes, trimmed_head) =
            compact_session_jsonl_file_sync(&jsonl_path, 8 * 1024, 4 * 1024)
                .unwrap()
                .expect("file over 8KiB should be trimmed");
        assert!(before_bytes > 8 * 1024);
        assert!(trimmed_head);
        assert!(after_bytes <= 4 * 1024);

        let lines: Vec<SessionUpdateRecord> = std::fs::read_to_string(&jsonl_path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(!lines.is_empty());
        assert_eq!(lines.last().unwrap().seq, 120);
        assert!(lines.first().unwrap().seq > 1);
    }

    #[test]
    fn compact_and_rotate_rolls_back_created_archives_when_active_replace_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let sessions_dir = tmp.path().join(".taskflow").join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let existing_arch = sessions_dir.join("main.archive-0001.jsonl");
        let existing_bytes = b"{\"seq\":0}\n".to_vec();
        std::fs::write(&existing_arch, &existing_bytes).unwrap();

        let jsonl_path = sessions_dir.join("main.jsonl");
        let mut raw = String::new();
        for seq in 1..=60u64 {
            let rec = SessionUpdateRecord {
                seq,
                workspace_id: "WS-ROLLBACK".into(),
                task_id: "TSK-1".into(),
                item_id: "ITM-1".into(),
                session_key: "main".into(),
                turn_index: seq as u32,
                kind: taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                payload: json!({"content": {"type": "text", "text": format!("msg-{seq}-{}", "x".repeat(200))}}),
                timestamp: "2026-12-22T10:00:00Z".into(),
            };
            raw.push_str(&format!("{}\n", serde_json::to_string(&rec).unwrap()));
        }
        std::fs::write(&jsonl_path, raw.as_bytes()).unwrap();

        let err = compact_and_rotate_session_jsonl_file_sync_with_active_replace(
            &jsonl_path,
            8 * 1024,
            3 * 1024,
            4 * 1024,
            3,
            true,
            |_tmp, _dst| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "injected replace failure",
                ))
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(std::fs::read(&jsonl_path).unwrap(), raw.as_bytes());
        assert_eq!(std::fs::read(&existing_arch).unwrap(), existing_bytes);

        let files_after_fail: Vec<String> = {
            let mut v: Vec<String> = std::fs::read_dir(&sessions_dir)
                .unwrap()
                .flatten()
                .filter_map(|e| e.file_name().to_str().map(str::to_string))
                .collect();
            v.sort();
            v
        };
        assert_eq!(
            files_after_fail,
            vec!["main.archive-0001.jsonl", "main.jsonl"],
            "new archives and tmp files must be rolled back on active replace failure"
        );

        let (_, after, trimmed) = compact_and_rotate_session_jsonl_file_sync(
            &jsonl_path,
            8 * 1024,
            3 * 1024,
            4 * 1024,
            8,
            true,
        )
        .unwrap()
        .expect("retry rotation should succeed");
        assert!(trimmed);
        assert!(after <= 3 * 1024);
        assert!(
            sessions_dir.join("main.archive-0002.jsonl").exists(),
            "retry should reuse sequence 0002 without gaps or duplicates"
        );
        assert_eq!(std::fs::read(&existing_arch).unwrap(), existing_bytes);
    }

    #[test]
    fn compact_and_rotate_creates_immutable_chunks_prunes_oldest_and_skips_reviews() {
        let tmp = tempfile::tempdir().unwrap();
        let sessions_dir = tmp.path().join(".taskflow").join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let jsonl_path = sessions_dir.join("main.jsonl");

        let mk_line = |seq: u64| {
            let rec = SessionUpdateRecord {
                seq,
                workspace_id: "WS-ROT".into(),
                task_id: "TSK-1".into(),
                item_id: "ITM-1".into(),
                session_key: "main".into(),
                turn_index: seq as u32,
                kind: taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                payload: json!({"content": {"type": "text", "text": format!("msg-{seq}-{}", "x".repeat(200))}}),
                timestamp: "2026-12-22T10:00:00Z".into(),
            };
            format!("{}\n", serde_json::to_string(&rec).unwrap())
        };

        let mut raw = String::new();
        for seq in 1..=60u64 {
            raw.push_str(&mk_line(seq));
        }
        std::fs::write(&jsonl_path, raw.as_bytes()).unwrap();

        let (before, after, trimmed) = compact_and_rotate_session_jsonl_file_sync(
            &jsonl_path,
            8 * 1024,
            3 * 1024,
            4 * 1024,
            3,
            true,
        )
        .unwrap()
        .expect("should rotate oversized main.jsonl");
        assert!(before > 8 * 1024);
        assert!(trimmed);
        assert!(after <= 3 * 1024);

        let mut arch_files: Vec<String> = std::fs::read_dir(&sessions_dir)
            .unwrap()
            .flatten()
            .filter_map(|e| e.file_name().to_str().map(str::to_string))
            .filter(|n| taskflow_proto::parse_session_archive_filename(n).is_some())
            .collect();
        arch_files.sort();
        assert_eq!(
            arch_files.len(),
            3,
            "expected max_archive_segments=3 cap after rotation #1, got {arch_files:?}"
        );
        assert!(
            !sessions_dir.join("main.archive-0001.jsonl").exists(),
            "oldest archive chunk main.archive-0001.jsonl should be pruned beyond max_archive_segments=3"
        );
        for f in &arch_files {
            assert!(
                std::fs::metadata(sessions_dir.join(f)).unwrap().len() <= 4 * 1024,
                "archive chunk {f} exceeded max_archive_chunk_bytes"
            );
        }

        // Snapshot newest existing chunk to verify immutability across a second rotation.
        let last_seq_before = arch_files
            .iter()
            .filter_map(|n| taskflow_proto::parse_session_archive_filename(n).map(|(_, s)| s))
            .max()
            .unwrap();
        let preserved_name =
            taskflow_proto::format_session_archive_filename("main", last_seq_before);
        let preserved_bytes = std::fs::read(sessions_dir.join(&preserved_name)).unwrap();

        // Append just enough new events (~6 KiB -> 2 new chunks) to trigger a second rotation
        // while keeping `preserved_name` inside the newest 3 retained chunks.
        let mut more = String::new();
        for seq in 61..=76u64 {
            more.push_str(&mk_line(seq));
        }
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&jsonl_path)
                .unwrap();
            f.write_all(more.as_bytes()).unwrap();
        }
        let _ = compact_and_rotate_session_jsonl_file_sync(
            &jsonl_path,
            8 * 1024,
            3 * 1024,
            4 * 1024,
            3,
            true,
        )
        .unwrap()
        .expect("should rotate a second time");
        assert_eq!(
            std::fs::read(sessions_dir.join(&preserved_name)).unwrap(),
            preserved_bytes,
            "existing archive chunk must remain strictly immutable"
        );
        let arch_files_after: Vec<(u32, String)> = {
            let mut v: Vec<(u32, String)> = std::fs::read_dir(&sessions_dir)
                .unwrap()
                .flatten()
                .filter_map(|e| e.file_name().to_str().map(str::to_string))
                .filter_map(|n| {
                    let s = taskflow_proto::parse_session_archive_filename(&n).map(|(_, s)| s)?;
                    Some((s, n))
                })
                .collect();
            v.sort();
            v
        };
        assert_eq!(
            arch_files_after.len(),
            3,
            "must prune oldest archives beyond 3"
        );
        assert!(arch_files_after.last().unwrap().0 > last_seq_before);

        // review-* sessions must never generate archive chunks.
        let rev_path = sessions_dir.join("review-CYC1.jsonl");
        std::fs::write(&rev_path, raw.as_bytes()).unwrap();
        let _ = compact_and_rotate_session_jsonl_file_sync(
            &rev_path,
            8 * 1024,
            3 * 1024,
            4 * 1024,
            3,
            true,
        )
        .unwrap();
        let rev_archives: Vec<String> = std::fs::read_dir(&sessions_dir)
            .unwrap()
            .flatten()
            .filter_map(|e| e.file_name().to_str().map(str::to_string))
            .filter(|n| n.starts_with("review-CYC1.archive-"))
            .collect();
        assert!(
            rev_archives.is_empty(),
            "review-* must never emit archive files"
        );
    }

    #[test]
    fn compact_and_rotate_normal_and_burst_windows_avoid_orphan_shards() {
        let mk_line = |seq: u64| {
            let rec = SessionUpdateRecord {
                seq,
                workspace_id: "WS-BAL".into(),
                task_id: "TSK-1".into(),
                item_id: "ITM-1".into(),
                session_key: "main".into(),
                turn_index: seq as u32,
                kind: taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                payload: json!({"content": {"type": "text", "text": format!("msg-{seq}-{}", "b".repeat(180))}}),
                timestamp: "2026-12-26T10:00:00Z".into(),
            };
            format!("{}\n", serde_json::to_string(&rec).unwrap())
        };

        // Case 1: Normal rotation (~12.6 KiB with 12/6/8 KiB windows) -> single <= 8 KiB archive chunk.
        let tmp_norm = tempfile::tempdir().unwrap();
        let sess_norm = tmp_norm.path().join(".taskflow").join("sessions");
        std::fs::create_dir_all(&sess_norm).unwrap();
        let path_norm = sess_norm.join("main.jsonl");
        let mut raw_norm = String::new();
        let mut seq = 1u64;
        while raw_norm.len() < 12_900 {
            raw_norm.push_str(&mk_line(seq));
            seq += 1;
        }
        std::fs::write(&path_norm, raw_norm.as_bytes()).unwrap();
        let (_, after_norm, trimmed_norm) = compact_and_rotate_session_jsonl_file_sync(
            &path_norm,
            12 * 1024,
            6 * 1024,
            8 * 1024,
            8,
            true,
        )
        .unwrap()
        .expect("normal rotation must run");
        assert!(trimmed_norm);
        assert!(after_norm <= 6 * 1024);
        let norm_chunks: Vec<u64> = std::fs::read_dir(&sess_norm)
            .unwrap()
            .flatten()
            .filter_map(|e| {
                let n = e.file_name().to_str()?.to_string();
                taskflow_proto::parse_session_archive_filename(&n)?;
                Some(std::fs::metadata(e.path()).unwrap().len())
            })
            .collect();
        assert_eq!(
            norm_chunks.len(),
            1,
            "normal 12.6 KiB rotation must emit exactly 1 chunk, got {norm_chunks:?}"
        );
        assert!(norm_chunks[0] <= 8 * 1024);

        // Case 2: Burst rotation (~14.6 KiB -> split_offset ~8.6 KiB > 8 KiB) -> 2 balanced chunks.
        let tmp_burst = tempfile::tempdir().unwrap();
        let sess_burst = tmp_burst.path().join(".taskflow").join("sessions");
        std::fs::create_dir_all(&sess_burst).unwrap();
        let path_burst = sess_burst.join("main.jsonl");
        let mut raw_burst = String::new();
        let mut bseq = 1u64;
        while raw_burst.len() < 14_950 {
            raw_burst.push_str(&mk_line(bseq));
            bseq += 1;
        }
        std::fs::write(&path_burst, raw_burst.as_bytes()).unwrap();
        let (_, after_burst, trimmed_burst) = compact_and_rotate_session_jsonl_file_sync(
            &path_burst,
            12 * 1024,
            6 * 1024,
            8 * 1024,
            8,
            true,
        )
        .unwrap()
        .expect("burst rotation must run");
        assert!(trimmed_burst);
        assert!(after_burst <= 6 * 1024);
        let burst_chunks: Vec<u64> = std::fs::read_dir(&sess_burst)
            .unwrap()
            .flatten()
            .filter_map(|e| {
                let n = e.file_name().to_str()?.to_string();
                taskflow_proto::parse_session_archive_filename(&n)?;
                Some(std::fs::metadata(e.path()).unwrap().len())
            })
            .collect();
        assert_eq!(
            burst_chunks.len(),
            2,
            "burst 14.6 KiB rotation must emit 2 balanced chunks, got {burst_chunks:?}"
        );
        for sz in &burst_chunks {
            assert!(*sz <= 8 * 1024, "chunk {sz} exceeded 8 KiB cap");
            assert!(
                *sz >= 3 * 1024,
                "chunk {sz} is too small (orphan shard): {burst_chunks:?}"
            );
        }
    }

    #[tokio::test]
    async fn sync_data_repos_config_uses_work_dir_fetches_remote_branch_and_search_scopes_repo() {
        let tmp = tempfile::tempdir().unwrap();
        let bare_root = tmp.path().join("bare-repo.git");
        let seed_root = tmp.path().join("seed-repo");
        let ws_root = tmp.path().join("ws-root");
        std::fs::create_dir_all(&ws_root).unwrap();

        let status = std::process::Command::new("git")
            .args(["init", "--bare"])
            .arg(&bare_root)
            .status()
            .unwrap();
        assert!(status.success());

        let status = std::process::Command::new("git")
            .args(["clone"])
            .arg(&bare_root)
            .arg(&seed_root)
            .status()
            .unwrap();
        assert!(status.success());

        for args in [
            vec!["config", "user.name", "Test"],
            vec!["config", "user.email", "test@example.com"],
            vec!["checkout", "-B", "main"],
        ] {
            let st = std::process::Command::new("git")
                .args(&args)
                .current_dir(&seed_root)
                .status()
                .unwrap();
            assert!(st.success());
        }
        std::fs::create_dir_all(seed_root.join("a/b/c/d/e")).unwrap();
        std::fs::write(seed_root.join("a/b/c/d/e/deep.txt"), b"deep-ok").unwrap();
        for args in [
            vec!["add", "."],
            vec!["commit", "-m", "init main"],
            vec!["push", "-u", "origin", "main"],
            vec!["checkout", "-B", "release-v2"],
        ] {
            let st = std::process::Command::new("git")
                .args(&args)
                .current_dir(&seed_root)
                .status()
                .unwrap();
            assert!(st.success());
        }
        std::fs::write(seed_root.join("release.txt"), b"from-release").unwrap();
        for args in [
            vec!["add", "."],
            vec!["commit", "-m", "release commit"],
            vec!["push", "-u", "origin", "release-v2"],
        ] {
            let st = std::process::Command::new("git")
                .args(&args)
                .current_dir(&seed_root)
                .status()
                .unwrap();
            assert!(st.success());
        }

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            git_user_name: "Test".into(),
            git_user_email: "test@example.com".into(),
            ..Default::default()
        });
        let ws_dir = ws_root.join("workspaces/custom-portfolio");
        let data_dir = ws_root.join(".workdata/custom-portfolio");
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();

        let sub_a = data_dir.join("services/api");
        let st = std::process::Command::new("git")
            .args(["clone", "--branch", "main", "--single-branch"])
            .arg(&bare_root)
            .arg(&sub_a)
            .status()
            .unwrap();
        assert!(st.success());

        let sub_b = data_dir.join("services/other");
        std::fs::create_dir_all(&sub_b).unwrap();
        std::fs::write(sub_b.join("deep.txt"), b"other-repo").unwrap();

        let mut cfg = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![DataRepoConfig {
                repo_id: "api".into(),
                mount_path: "services/api".into(),
                git_repo_url: bare_root.to_string_lossy().to_string(),
                base_ref: "release-v2".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        cfg.normalize_and_derive_roles();

        let req = SyncDataRepoConfigRequest {
            workspace_id: "WS-CUSTOM-DIR".into(),
            work_dir: Some("custom-portfolio".into()),
            epoch: 1,
            instance_token: String::new(),
            process_data_store: Some(cfg.clone()),
            force_remove_dirty: false,
            removed_repo_mounts: Vec::new(),
        };
        let out = svc
            .sync_data_repos_config(&req, &data_dir, &cfg)
            .await
            .unwrap();
        assert_eq!(out.data_repo_branch, "release-v2");
        assert!(sub_a.join("release.txt").exists());
        assert!(ws_dir.join(".taskflow/data_repos.json").is_file());
        assert!(!ws_root.join("workspaces/WS-CUSTOM-DIR").exists());

        let res = svc
            .search_scoped_files_live_in_dir(
                "WS-CUSTOM-DIR",
                Some("custom-portfolio"),
                WorkspaceFileScope::Data,
                Some("services/api"),
                "deep",
                false,
                false,
                50,
            )
            .unwrap();
        assert_eq!(res.entries.len(), 1);
        assert_eq!(res.entries[0].path, "services/api/a/b/c/d/e/deep.txt");
    }

    #[tokio::test]
    async fn checkout_multi_repo_writes_manifest_before_clone_and_checks_out_in_parallel_preserving_order()
     {
        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("ws-root");
        std::fs::create_dir_all(&ws_root).unwrap();

        let make_bare = |name: &str| -> (String, String) {
            let bare = tmp.path().join(format!("{name}.git"));
            let seed = tmp.path().join(format!("seed-{name}"));
            let url = format!("file://{}", bare.to_string_lossy());
            for (dir, args) in [
                (&bare, vec!["init", "--bare", "-b", "master"]),
                (&seed, vec!["clone", url.as_str(), seed.to_str().unwrap()]),
            ] {
                if args[0] == "init" {
                    let st = std::process::Command::new("git")
                        .args(&args)
                        .arg(dir)
                        .status()
                        .unwrap();
                    assert!(st.success());
                } else {
                    let st = std::process::Command::new("git")
                        .args(&args)
                        .status()
                        .unwrap();
                    assert!(st.success());
                }
            }
            for args in [
                vec!["config", "user.name", "Test"],
                vec!["config", "user.email", "test@example.com"],
                vec!["checkout", "-B", "master"],
            ] {
                let st = std::process::Command::new("git")
                    .current_dir(&seed)
                    .args(&args)
                    .status()
                    .unwrap();
                assert!(st.success());
            }
            std::fs::write(seed.join(format!("{name}.txt")), format!("hello {name}\n")).unwrap();
            for args in [
                vec!["add", "-A"],
                vec!["commit", "-m", "init"],
                vec!["push", "-u", "origin", "master"],
            ] {
                let st = std::process::Command::new("git")
                    .current_dir(&seed)
                    .args(&args)
                    .status()
                    .unwrap();
                assert!(st.success());
            }
            let sha_out = std::process::Command::new("git")
                .current_dir(&seed)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap();
            assert!(sha_out.status.success());
            (
                url,
                String::from_utf8_lossy(&sha_out.stdout).trim().to_string(),
            )
        };

        let (u0, s0) = make_bare("r0");
        let (u1, s1) = make_bare("r1");
        let (u2, s2) = make_bare("r2");
        let (u3, s3) = make_bare("r3");

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            git_user_name: "Test".into(),
            git_user_email: "test@example.com".into(),
            ..Default::default()
        });

        let mut cfg_ok = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "r0".into(),
                    mount_path: "services/r0".into(),
                    git_repo_url: u0.clone(),
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    role: DataRepoRole::Primary,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "r1".into(),
                    mount_path: "services/r1".into(),
                    git_repo_url: u1.clone(),
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::ManualPushOnly,
                    role: DataRepoRole::Component,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "r2".into(),
                    mount_path: "services/r2".into(),
                    git_repo_url: u2.clone(),
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::ManualPushOnly,
                    role: DataRepoRole::Component,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "r3".into(),
                    mount_path: "libs/r3".into(),
                    git_repo_url: u3.clone(),
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    role: DataRepoRole::Dependency,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        cfg_ok.normalize_and_derive_roles();

        let out = svc
            .checkout_data_repo_with_sealed("WS-PAR-4", None, &cfg_ok, None, None, &[], &[])
            .await
            .expect("parallel 4-repo checkout must succeed");
        let order: Vec<&str> = out
            .data_repos_state
            .iter()
            .map(|r| r.repo_id.as_str())
            .collect();
        assert_eq!(order, vec!["r0", "r1", "r2", "r3"]);
        assert_eq!(
            out.data_repos_state
                .iter()
                .map(|r| r.head_sha.as_deref().unwrap())
                .collect::<Vec<_>>(),
            vec![s0.as_str(), s1.as_str(), s2.as_str(), s3.as_str()]
        );

        let manifest_path = svc
            .workspace_dir("WS-PAR-4", None)
            .join(".taskflow/data_repos.json");
        assert!(
            manifest_path.is_file(),
            "manifest must exist at {manifest_path:?}"
        );
        let manifest_val: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
        assert_eq!(manifest_val["repos"].as_array().unwrap().len(), 4);
        for repo_entry in manifest_val["repos"].as_array().unwrap() {
            assert!(
                repo_entry["head_sha"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty()),
                "manifest repo missing head_sha: {repo_entry}"
            );
        }

        // Second workspace with one unreachable repo: clone fails, yet early manifest MUST exist on disk!
        let missing_bare = tmp.path().join("definitely-missing-bare.git");
        let mut cfg_fail = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "ok0".into(),
                    mount_path: "services/ok0".into(),
                    git_repo_url: u0,
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    role: DataRepoRole::Primary,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "bad1".into(),
                    mount_path: "services/bad1".into(),
                    git_repo_url: format!("file://{}", missing_bare.to_string_lossy()),
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    role: DataRepoRole::Dependency,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        cfg_fail.normalize_and_derive_roles();

        let err = svc
            .checkout_data_repo_with_sealed(
                "WS-EARLY-MANIFEST",
                None,
                &cfg_fail,
                None,
                None,
                &[],
                &[],
            )
            .await
            .unwrap_err();
        assert!(
            !err.to_string().is_empty(),
            "missing remote repo must fail checkout"
        );
        let early_manifest_path = svc
            .workspace_dir("WS-EARLY-MANIFEST", None)
            .join(".taskflow/data_repos.json");
        assert!(
            early_manifest_path.is_file(),
            "initial manifest must be written BEFORE cloning fails"
        );
        let early_val: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&early_manifest_path).unwrap()).unwrap();
        let early_repos = early_val["repos"].as_array().unwrap();
        assert_eq!(early_repos.len(), 2);
        assert_eq!(early_repos[0]["repo_id"], "ok0");
        assert_eq!(early_repos[0]["mount_path"], "services/ok0");
        assert_eq!(early_repos[1]["repo_id"], "bad1");
        assert_eq!(early_repos[1]["mount_path"], "services/bad1");

        // Verify partial failure did NOT leave a ghost empty directory for bad1 and retry succeeds cleanly.
        let fail_data_dir = svc
            .resolve_existing_data_dir("WS-EARLY-MANIFEST", None)
            .unwrap();
        assert!(
            !fail_data_dir.join("services/bad1").exists(),
            "failed sub-repo must not leave empty ghost directory on disk"
        );
        assert!(fail_data_dir.join("services/ok0/.git").is_dir());

        // Fix bad1 URL and retry checkout -> must preserve order & populate manifest cleanly.
        let mut cfg_retry = cfg_fail.clone();
        cfg_retry.repos[1].git_repo_url = u1.clone();
        cfg_retry.normalize_and_derive_roles();
        let retry_out = svc
            .checkout_data_repo_with_sealed(
                "WS-EARLY-MANIFEST",
                None,
                &cfg_retry,
                None,
                None,
                &[],
                &[],
            )
            .await
            .expect("retry after fixing failed repo must succeed cleanly");
        assert_eq!(retry_out.data_repos_state.len(), 2);
        assert_eq!(
            retry_out.data_repos_state[0].head_sha.as_deref(),
            Some(s0.as_str())
        );
        assert_eq!(
            retry_out.data_repos_state[1].head_sha.as_deref(),
            Some(s1.as_str())
        );

        // Re-activation preserves prior head_sha in early manifest while syncing.
        let (u4, s4) = make_bare("r4");
        let (u5, s5) = make_bare("r5");
        let existing_states = svc
            .read_existing_manifest_states("WS-EARLY-MANIFEST", None)
            .await;
        assert_eq!(existing_states.len(), 2);
        assert_eq!(existing_states[0].head_sha.as_deref(), Some(s0.as_str()));

        // sync_data_repos_config failure on invalid added repo MUST NOT overwrite existing manifest!
        let mut cfg_bad_sync = cfg_retry.clone();
        cfg_bad_sync.repos.push(DataRepoConfig {
            repo_id: "broken-add".into(),
            mount_path: "services/broken-add".into(),
            git_repo_url: format!(
                "file://{}",
                tmp.path().join("nope-sync.git").to_string_lossy()
            ),
            base_ref: "master".into(),
            sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
            role: DataRepoRole::Dependency,
            ..Default::default()
        });
        cfg_bad_sync.normalize_and_derive_roles();
        let sync_req_bad = SyncDataRepoConfigRequest {
            workspace_id: "WS-EARLY-MANIFEST".into(),
            work_dir: None,
            epoch: 1,
            instance_token: String::new(),
            process_data_store: Some(cfg_bad_sync.clone()),
            force_remove_dirty: false,
            removed_repo_mounts: Vec::new(),
        };
        assert!(
            svc.sync_data_repos_config(&sync_req_bad, &fail_data_dir, &cfg_bad_sync)
                .await
                .is_err()
        );
        assert!(!fail_data_dir.join("services/broken-add").exists());
        let after_bad_sync: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&early_manifest_path).unwrap()).unwrap();
        let preserved_repos = after_bad_sync["repos"].as_array().unwrap();
        assert_eq!(
            preserved_repos.len(),
            2,
            "failed sync must preserve prior manifest repos"
        );
        assert_eq!(preserved_repos[0]["head_sha"].as_str(), Some(s0.as_str()));
        assert_eq!(preserved_repos[1]["head_sha"].as_str(), Some(s1.as_str()));

        // > 4 repos (6 repos) semaphore queueing + corrupt .git auto-recovery
        let mut cfg_six = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "r0".into(),
                    mount_path: "services/r0".into(),
                    git_repo_url: cfg_retry.repos[0].git_repo_url.clone(),
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    role: DataRepoRole::Primary,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "r1".into(),
                    mount_path: "services/r1".into(),
                    git_repo_url: u1.clone(),
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::ManualPushOnly,
                    role: DataRepoRole::Component,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "r2".into(),
                    mount_path: "services/r2".into(),
                    git_repo_url: u2.clone(),
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::ManualPushOnly,
                    role: DataRepoRole::Component,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "r3".into(),
                    mount_path: "libs/r3".into(),
                    git_repo_url: u3.clone(),
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    role: DataRepoRole::Dependency,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "r4".into(),
                    mount_path: "services/r4".into(),
                    git_repo_url: u4,
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::ManualPushOnly,
                    role: DataRepoRole::Component,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "r5".into(),
                    mount_path: "libs/r5".into(),
                    git_repo_url: u5,
                    base_ref: "master".into(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    role: DataRepoRole::Dependency,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        cfg_six.normalize_and_derive_roles();
        let out_six = svc
            .checkout_data_repo_with_sealed("WS-PAR-6", None, &cfg_six, None, None, &[], &[])
            .await
            .expect("6-repo queued checkout must succeed");
        let order_six: Vec<&str> = out_six
            .data_repos_state
            .iter()
            .map(|r| r.repo_id.as_str())
            .collect();
        assert_eq!(order_six, vec!["r0", "r1", "r2", "r3", "r4", "r5"]);
        assert_eq!(
            out_six.data_repos_state[4].head_sha.as_deref(),
            Some(s4.as_str())
        );
        assert_eq!(
            out_six.data_repos_state[5].head_sha.as_deref(),
            Some(s5.as_str())
        );

        // Corrupt r5's .git/index.lock -> sync_data_repos_config detects unhealthy repo and recovers via staging clone
        std::fs::write(
            out_six.active_data_dir.join("libs/r5/.git/index.lock"),
            "stale lock",
        )
        .unwrap();
        let sync_six_req = SyncDataRepoConfigRequest {
            workspace_id: "WS-PAR-6".into(),
            work_dir: None,
            epoch: 1,
            instance_token: String::new(),
            process_data_store: Some(cfg_six.clone()),
            force_remove_dirty: false,
            removed_repo_mounts: Vec::new(),
        };
        let healed = svc
            .sync_data_repos_config(&sync_six_req, &out_six.active_data_dir, &cfg_six)
            .await
            .expect("sync_data_repos_config must heal corrupt .git repo");
        assert_eq!(
            healed.data_repos_state[5].head_sha.as_deref(),
            Some(s5.as_str())
        );
        assert!(
            !out_six
                .active_data_dir
                .join("libs/r5/.git/index.lock")
                .exists()
        );
    }

    #[tokio::test]
    async fn dirty_fingerprint_detects_modifications_untracked_and_deletions() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("ws-root");
        let repo_dir = tmp.path().join("repo");
        std::fs::create_dir_all(&repo_dir).unwrap();
        let git_exec = |args: &[&str]| {
            let st = std::process::Command::new("git")
                .args(args)
                .current_dir(&repo_dir)
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        git_exec(&["init", "-b", "master"]);
        git_exec(&["config", "user.email", "t@example.com"]);
        git_exec(&["config", "user.name", "Test"]);
        std::fs::write(repo_dir.join("a.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
        git_exec(&["add", "."]);
        git_exec(&["commit", "-m", "init"]);

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            git_user_name: "Test".into(),
            git_user_email: "t@example.com".into(),
            ..Default::default()
        });
        let opts = InspectRepoGitStatusOpts {
            workspace_id: "WS-FP".into(),
            scope: GitRepoScope::Data,
            refresh_remote: false,
            force_refresh: true,
            expected_branch: Some("master".into()),
            fallback_base_ref: Some("master".into()),
            git_repo_url_for_auth: None,
            scoped_git_token: None,
            include_diff_stat: false,
            include_diff_patch: false,
            base_sha: None,
        };

        let st_clean1 = svc.inspect_repo_git_status(&repo_dir, &opts).await;
        let st_clean2 = svc.inspect_repo_git_status(&repo_dir, &opts).await;
        assert!(st_clean1.dirty_fingerprint.is_some());
        assert_eq!(st_clean1.dirty_fingerprint, st_clean2.dirty_fingerprint);

        std::fs::write(repo_dir.join("a.rs"), "pub fn a() -> i32 { 222 }\n").unwrap();
        let st_mod = svc.inspect_repo_git_status(&repo_dir, &opts).await;
        assert_ne!(st_mod.dirty_fingerprint, st_clean1.dirty_fingerprint);

        std::fs::write(repo_dir.join("new.rs"), "pub fn b() {}\n").unwrap();
        let st_untracked = svc.inspect_repo_git_status(&repo_dir, &opts).await;
        assert_ne!(st_untracked.dirty_fingerprint, st_mod.dirty_fingerprint);

        std::fs::remove_file(repo_dir.join("new.rs")).unwrap();
        let st_removed = svc.inspect_repo_git_status(&repo_dir, &opts).await;
        assert_eq!(st_removed.dirty_fingerprint, st_mod.dirty_fingerprint);

        // Staging an edit and changing staged OID while keeping same length + mtime alters fingerprint.
        std::fs::write(repo_dir.join("a.rs"), "pub fn a() -> i32 { 333 }\n").unwrap();
        git_exec(&["add", "a.rs"]);
        let st_staged = svc.inspect_repo_git_status(&repo_dir, &opts).await;
        std::fs::write(repo_dir.join("a.rs"), "pub fn a() -> i32 { 444 }\n").unwrap();
        git_exec(&["add", "a.rs"]);
        let st_staged2 = svc.inspect_repo_git_status(&repo_dir, &opts).await;
        assert_ne!(st_staged.dirty_fingerprint, st_staged2.dirty_fingerprint);

        // Long path stays unclipped in --stat=1000,900.
        let deep = repo_dir.join(
            "crates/very/deep/nested/subdir/module/auth_token_validator_extra_long_filename.rs",
        );
        std::fs::create_dir_all(deep.parent().unwrap()).unwrap();
        std::fs::write(&deep, "pub fn tok() {}\n").unwrap();
        let stat_long = svc
            .collect_repo_diff_stat(
                "WS-FP",
                &repo_dir,
                1,
                st_clean1.head_sha.as_deref(),
                None,
                None,
                &["crates/very/deep/nested/subdir/module/auth_token_validator_extra_long_filename.rs".to_string()],
                GitRepoScope::Data,
            )
            .await
            .unwrap();
        assert!(stat_long.contains("auth_token_validator_extra_long_filename.rs"));
    }

    #[tokio::test]
    async fn unborn_two_commit_changed_paths_includes_initial_commit_files() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("ws-root");
        let repo_dir = tmp.path().join("unborn-two");
        std::fs::create_dir_all(repo_dir.join("src")).unwrap();
        let git_exec = |args: &[&str]| {
            let st = std::process::Command::new("git")
                .args(args)
                .current_dir(&repo_dir)
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        git_exec(&["init", "-b", "master"]);
        git_exec(&["config", "user.email", "t@example.com"]);
        git_exec(&["config", "user.name", "Test"]);

        // Commit 1: source file
        std::fs::write(repo_dir.join("src/lib.rs"), "pub fn init() {}\n").unwrap();
        git_exec(&["add", "src/lib.rs"]);
        git_exec(&["commit", "-m", "commit 1 src"]);

        // Commit 2: docs file only
        std::fs::write(repo_dir.join("README.md"), "# Readme\n").unwrap();
        git_exec(&["add", "README.md"]);
        git_exec(&["commit", "-m", "commit 2 docs"]);

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            git_user_name: "Test".into(),
            git_user_email: "t@example.com".into(),
            ..Default::default()
        });

        // pre_sha = Some("") represents unborn repo before Commit 1
        let changed = svc
            .collect_single_repo_changed_paths(&repo_dir, Some(""), true)
            .await
            .unwrap();
        assert!(
            changed.iter().any(|p| p == "src/lib.rs"),
            "F-08: 2-commit unborn baseline must still include Commit 1 src/lib.rs, got {changed:?}"
        );
        assert!(changed.iter().any(|p| p == "README.md"));
    }

    #[test]
    fn cargo_internal_version_bump_purity_checks() {
        let root_toml = r#"[workspace]
members = ["crates/a", "crates/b"]

[workspace.package]
version = "0.2.0-rc.82"
edition = "2024"

[workspace.dependencies]
serde = "1.0.219"
"#;
        let pure_ws_pkg_diff = r#"@@ -3,5 +3,5 @@ members = ["crates/a", "crates/b"]
 
 [workspace.package]
-version = "0.2.0-rc.81"
+version = "0.2.0-rc.82"
 edition = "2024"
"#;
        let pure_member_toml = r#"[package]
name = "taskflow-agent"
version = "0.2.0-rc.82"
edition = "2024"

[dependencies]
serde = "1.0.219"
"#;
        let pure_member_diff = r#"@@ -1,5 +1,5 @@
 [package]
 name = "taskflow-agent"
-version = "0.2.0-rc.81"
+version = "0.2.0-rc.82"
 edition = "2024"
"#;
        let lock_diff_internal_with_adjacent_ext = r#"@@ -100,11 +100,11 @@ dependencies = [
 [[package]]
 name = "anyhow"
 version = "1.0.95"
 source = "registry+https://github.com/rust-lang/crates.io-index"
 checksum = "abcdef"
 
 [[package]]
 name = "taskflow-agent"
-version = "0.2.0-rc.81"
+version = "0.2.0-rc.82"
 dependencies = [
  "anyhow",
@@ -150,7 +150,7 @@ dependencies = [
 [[package]]
 name = "taskflow-proto"
-version = "0.2.0-rc.81"
+version = "0.2.0-rc.82"
"#;

        assert!(is_cargo_diff_internal_version_bump_only(
            root_toml,
            pure_ws_pkg_diff,
            lock_diff_internal_with_adjacent_ext
        ));
        assert!(is_cargo_diff_internal_version_bump_only(
            pure_member_toml,
            pure_member_diff,
            ""
        ));

        // Empty diffs must fail closed
        assert!(!is_cargo_diff_internal_version_bump_only(root_toml, "", ""));

        // Adding or changing external dependency in [dependencies] -> false
        let ext_dep_diff = r#"@@ -5,3 +5,4 @@ edition = "2024"
 [dependencies]
 serde = "1.0.219"
+tokio = "1.40"
"#;
        assert!(!is_cargo_diff_internal_version_bump_only(
            pure_member_toml,
            ext_dep_diff,
            ""
        ));

        // Changing [workspace.dependencies] line -> false
        let ws_deps_diff = r#"@@ -7,3 +7,3 @@ edition = "2024"
 [workspace.dependencies]
-serde = "1.0.218"
+serde = "1.0.219"
"#;
        assert!(!is_cargo_diff_internal_version_bump_only(
            root_toml,
            ws_deps_diff,
            ""
        ));

        // Registry crate version bump in Cargo.lock (source comes AFTER version!) -> false
        let ext_lock_diff = r#"@@ -100,7 +100,7 @@ checksum = "111"
 [[package]]
 name = "serde"
-version = "1.0.218"
+version = "1.0.219"
 source = "registry+https://github.com/rust-lang/crates.io-index"
 checksum = "222"
"#;
        assert!(!is_cargo_diff_internal_version_bump_only(
            "",
            "",
            ext_lock_diff
        ));

        // Feature/edition tweak alongside version -> false
        let feature_tweak = r#"@@ -1,5 +1,5 @@
 [package]
 name = "taskflow-agent"
-version = "0.2.0-rc.81"
-edition = "2021"
+version = "0.2.0-rc.82"
+edition = "2024"
"#;
        assert!(!is_cargo_diff_internal_version_bump_only(
            pure_member_toml,
            feature_tweak,
            ""
        ));

        // P1-03a: description = '"""' must not break subsequent section parsing.
        let trap_toml = r#"[package]
name = "taskflow-agent"
version = "0.2.0-rc.82"
description = '"""'

[dependencies.foo]
version = "9.9.9"
"#;
        let trap_diff = r#"@@ -4,4 +4,4 @@ description = '"""'
 
 [dependencies.foo]
-version = "1.0.0"
+version = "9.9.9"
"#;
        assert!(!is_cargo_diff_internal_version_bump_only(
            trap_toml, trap_diff, ""
        ));

        // P1-03b: deleted dependency version right before [package] must fail when verified with old_toml.
        let old_dep_first = r#"[dependencies.foo]
path = "../foo"
version = "1.0.0"

[workspace.package]
version = "0.2.0-rc.81"
"#;
        let new_dep_removed = r#"[dependencies.foo]
path = "../foo"

[workspace.package]
version = "0.2.0-rc.82"
"#;
        let dep_del_diff = r#"@@ -2,5 +2,4 @@ path = "../foo"
-version = "1.0.0"
 
 [workspace.package]
-version = "0.2.0-rc.81"
+version = "0.2.0-rc.82"
"#;
        assert!(!verify_cargo_toml_diff_internal_version_only_with_old(
            Some(old_dep_first),
            new_dep_removed,
            dep_del_diff,
        ));

        // P1-03d: full-file Cargo.lock check catches source="git+..." separated by >10 lines of dependencies.
        let old_lock_git = r#"version = 4

[[package]]
name = "ext-git-crate"
version = "0.1.0"
dependencies = [
 "a",
 "b",
 "c",
 "d",
 "e",
 "f",
 "g",
 "h",
 "i",
 "j",
]
source = "git+https://example.com/repo.git#111"
"#;
        let new_lock_git = old_lock_git.replace("0.1.0", "0.2.0");
        assert!(!verify_cargo_lock_contents_internal_version_only(
            old_lock_git,
            &new_lock_git
        ));
        let old_lock_int =
            old_lock_git.replace("source = \"git+https://example.com/repo.git#111\"\n", "");
        let new_lock_int = old_lock_int.replace("0.1.0", "0.2.0");
        assert!(verify_cargo_lock_contents_internal_version_only(
            &old_lock_int,
            &new_lock_int
        ));
    }

    #[tokio::test]
    async fn workspace_merkle_fingerprint_and_cargo_bump_sublock_staged_and_missing_base() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_root = tmp.path().join("ws-root");
        let repo_dir = tmp.path().join("ws-repo");
        std::fs::create_dir_all(repo_dir.join(".taskflow/sessions")).unwrap();
        std::fs::create_dir_all(repo_dir.join(".taskflow/outcomes")).unwrap();
        std::fs::create_dir_all(repo_dir.join("sub")).unwrap();
        let git_exec = |args: &[&str]| {
            let st = std::process::Command::new("git")
                .args(args)
                .current_dir(&repo_dir)
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        git_exec(&["init", "-b", "master"]);
        git_exec(&["config", "user.email", "t@example.com"]);
        git_exec(&["config", "user.name", "Test"]);
        std::fs::write(
            repo_dir.join("Cargo.toml"),
            "[package]\nname = \"root\"\nversion = \"0.1.0\"\n",
        )
        .unwrap();
        std::fs::write(
            repo_dir.join("sub/Cargo.lock"),
            "version = 4\n\n[[package]]\nname = \"ext\"\nversion = \"1.0.0\"\nsource = \"git+https://example.com/ext#1\"\n",
        )
        .unwrap();
        std::fs::write(repo_dir.join(".taskflow/context.json"), "{\"rev\":1}\n").unwrap();
        git_exec(&["add", "."]);
        git_exec(&["commit", "-m", "init"]);
        let base_sha = String::from_utf8(
            std::process::Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&repo_dir)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            git_user_name: "Test".into(),
            git_user_email: "t@example.com".into(),
            ..Default::default()
        });
        let ws_opts = InspectRepoGitStatusOpts {
            workspace_id: "WS-MERKLE".into(),
            scope: GitRepoScope::Workspace,
            refresh_remote: false,
            force_refresh: true,
            expected_branch: Some("master".into()),
            fallback_base_ref: Some("master".into()),
            git_repo_url_for_auth: None,
            scoped_git_token: None,
            include_diff_stat: true,
            include_diff_patch: false,
            base_sha: Some(base_sha.clone()),
        };

        let st0 = svc.inspect_repo_git_status(&repo_dir, &ws_opts).await;
        // P0-02: Committing only .taskflow/ runtime/outcome/session files changes head_sha but NOT workspace dirty_fingerprint!
        std::fs::write(repo_dir.join(".taskflow/context.json"), "{\"rev\":2}\n").unwrap();
        std::fs::write(
            repo_dir.join(".taskflow/outcomes/ITM-REV.json"),
            "{\"verdict\":\"LGTM\"}\n",
        )
        .unwrap();
        std::fs::write(repo_dir.join(".taskflow/sessions/review-1.jsonl"), "{}\n").unwrap();
        git_exec(&["add", ".taskflow"]);
        git_exec(&["commit", "-m", "checkpoint(TASK_OUTCOME)"]);
        let st1 = svc.inspect_repo_git_status(&repo_dir, &ws_opts).await;
        assert_ne!(st0.head_sha, st1.head_sha);
        assert_eq!(st0.dirty_fingerprint, st1.dirty_fingerprint);

        // P1-02: missing base_sha or invalid base_sha fails closed rather than falling back to HEAD~1/HEAD.
        assert_eq!(
            svc.collect_cargo_manifest_version_bump_only(
                &repo_dir,
                st1.head_sha.as_deref(),
                None,
                0
            )
            .await,
            None
        );
        assert_eq!(
            svc.collect_repo_diff_stat(
                "WS-MERKLE",
                &repo_dir,
                0,
                st1.head_sha.as_deref(),
                Some("deadbeefdeadbeef"),
                None,
                &[],
                GitRepoScope::Workspace,
            )
            .await,
            None
        );

        // P1-01: sub/Cargo.lock dependency tamper fails closed even if root Cargo.toml is bumped.
        std::fs::write(
            repo_dir.join("Cargo.toml"),
            "[package]\nname = \"root\"\nversion = \"0.1.1\"\n",
        )
        .unwrap();
        std::fs::write(
            repo_dir.join("sub/Cargo.lock"),
            "version = 4\n\n[[package]]\nname = \"ext\"\nversion = \"1.0.1\"\nsource = \"git+https://example.com/ext#1\"\n",
        )
        .unwrap();
        git_exec(&["add", "."]);
        git_exec(&["commit", "-m", "sublock bump"]);
        let st2 = svc.inspect_repo_git_status(&repo_dir, &ws_opts).await;
        assert_eq!(st2.cargo_manifest_version_bump_only, Some(false));

        // P1-03c: MM state where index has dep change and worktree reverts dep + bumps version must fail closed.
        git_exec(&["reset", "--hard", &base_sha]);
        std::fs::write(
            repo_dir.join("Cargo.toml"),
            "[package]\nname = \"root\"\nversion = \"0.1.0\"\n\n[dependencies]\nserde = \"1\"\n",
        )
        .unwrap();
        git_exec(&["add", "Cargo.toml"]);
        std::fs::write(
            repo_dir.join("Cargo.toml"),
            "[package]\nname = \"root\"\nversion = \"0.1.1\"\n",
        )
        .unwrap();
        let st_mm = svc.inspect_repo_git_status(&repo_dir, &ws_opts).await;
        assert_eq!(st_mm.cargo_manifest_version_bump_only, Some(false));
    }

    #[tokio::test]
    async fn f02_workspace_diff_stat_excludes_taskflow_sessions_context_and_outcomes() {
        let tmp = tempfile::tempdir().unwrap();
        let repo_dir = tmp.path().join("ws-repo");
        std::fs::create_dir_all(repo_dir.join(".taskflow/sessions")).unwrap();
        std::fs::create_dir_all(repo_dir.join(".taskflow/outcomes")).unwrap();
        std::fs::create_dir_all(repo_dir.join("docs")).unwrap();
        let git_exec = |args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(&repo_dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        git_exec(&["init", "-b", "master"]);
        git_exec(&["config", "user.name", "Tester"]);
        git_exec(&["config", "user.email", "tester@localhost"]);
        std::fs::write(repo_dir.join("README.md"), "# Init\n").unwrap();
        git_exec(&["add", "README.md"]);
        git_exec(&["commit", "-m", "init"]);
        let base_sha = git_exec(&["rev-parse", "HEAD"]);

        std::fs::write(
            repo_dir.join(".taskflow/sessions/main.jsonl"),
            "{\"seq\":1}\n",
        )
        .unwrap();
        std::fs::write(repo_dir.join(".taskflow/context.json"), "{\"rev\":1}\n").unwrap();
        std::fs::write(repo_dir.join(".taskflow/runtime_state.json"), "{}\n").unwrap();
        std::fs::write(
            repo_dir.join(".taskflow/outcomes/ITM-1.json"),
            "{\"ok\":true}\n",
        )
        .unwrap();
        git_exec(&["add", ".taskflow"]);
        git_exec(&["commit", "-m", "checkpoint(IDLE_SUSPEND)"]);

        // Also create an untracked session log that must not leak into diff_stat_summary.
        std::fs::write(repo_dir.join(".taskflow/sessions/tmp.jsonl"), "{}\n").unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig::default());
        let ws_opts = InspectRepoGitStatusOpts {
            workspace_id: "WS-F02".into(),
            scope: GitRepoScope::Workspace,
            refresh_remote: false,
            force_refresh: true,
            expected_branch: Some("master".into()),
            fallback_base_ref: Some("master".into()),
            git_repo_url_for_auth: None,
            scoped_git_token: None,
            include_diff_stat: true,
            include_diff_patch: false,
            base_sha: Some(base_sha.clone()),
        };
        let st_internal_only = svc.inspect_repo_git_status(&repo_dir, &ws_opts).await;
        assert_eq!(
            st_internal_only.diff_stat_summary, None,
            "workspace diff_stat_summary must exclude .taskflow internal runtime/session/context/outcome files"
        );

        // Commit a real user doc alongside another session log update -> only docs/note.md appears.
        std::fs::remove_file(repo_dir.join(".taskflow/sessions/tmp.jsonl")).unwrap();
        std::fs::write(
            repo_dir.join(".taskflow/sessions/main.jsonl"),
            "{\"seq\":2}\n",
        )
        .unwrap();
        std::fs::write(repo_dir.join("docs/note.md"), "doc line 1\ndoc line 2\n").unwrap();
        git_exec(&["add", ".taskflow/sessions/main.jsonl", "docs/note.md"]);
        git_exec(&["commit", "-m", "doc + session log"]);
        let st_mixed = svc.inspect_repo_git_status(&repo_dir, &ws_opts).await;
        let summary = st_mixed
            .diff_stat_summary
            .as_deref()
            .expect("docs/note.md should produce diff_stat_summary");
        assert!(summary.contains("docs/note.md"), "got: {summary}");
        assert!(!summary.contains(".taskflow/"), "got: {summary}");
    }

    #[tokio::test]
    async fn dirty_fingerprint_fails_closed_when_git_diff_raw_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let repo_dir = tmp.path().join("fp-diff-fail");
        std::fs::create_dir_all(&repo_dir).unwrap();
        let git_exec = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(&repo_dir)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        git_exec(&["init", "-b", "master"]);
        git_exec(&["config", "user.name", "Tester"]);
        git_exec(&["config", "user.email", "tester@localhost"]);
        std::fs::write(repo_dir.join("a.txt"), "hello\n").unwrap();
        git_exec(&["add", "a.txt"]);
        git_exec(&["commit", "-m", "init"]);
        // Create a real dirty modification while keeping `.git/index` healthy so `git status` succeeds.
        std::fs::write(repo_dir.join("a.txt"), "hello dirty\n").unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig::default());
        let data_opts = InspectRepoGitStatusOpts {
            workspace_id: "WS-FP-FAIL".into(),
            scope: GitRepoScope::Data,
            refresh_remote: false,
            force_refresh: true,
            expected_branch: Some("master".into()),
            fallback_base_ref: Some("master".into()),
            git_repo_url_for_auth: None,
            scoped_git_token: None,
            include_diff_stat: false,
            include_diff_patch: false,
            base_sha: None,
        };
        let ws_opts = InspectRepoGitStatusOpts {
            scope: GitRepoScope::Workspace,
            ..data_opts.clone()
        };

        for (label, opts) in [("Data", &data_opts), ("Workspace", &ws_opts)] {
            svc.set_test_fail_git_raw_args(None);
            let baseline = svc.inspect_repo_git_status(&repo_dir, opts).await;
            assert!(
                baseline.error.is_none(),
                "{label} baseline git status failed unexpectedly: {:?}",
                baseline.error
            );
            assert!(
                baseline.dirty_fingerprint.is_some(),
                "{label} baseline should produce a dirty_fingerprint"
            );

            svc.set_test_fail_git_raw_args(Some(vec![
                "--no-optional-locks",
                "diff",
                "--raw",
                "-z",
                "--cached",
            ]));
            let cached_fail = svc.inspect_repo_git_status(&repo_dir, opts).await;
            assert!(
                cached_fail.error.is_none(),
                "{label} cached diff failure test must pass git status first: {:?}",
                cached_fail.error
            );
            assert_eq!(
                cached_fail.dirty_fingerprint, None,
                "{label} dirty_fingerprint must fail closed when diff --raw -z --cached fails"
            );

            svc.set_test_fail_git_raw_args(Some(vec![
                "--no-optional-locks",
                "diff",
                "--raw",
                "-z",
            ]));
            let worktree_fail = svc.inspect_repo_git_status(&repo_dir, opts).await;
            assert!(
                worktree_fail.error.is_none(),
                "{label} worktree diff failure test must pass git status first: {:?}",
                worktree_fail.error
            );
            assert_eq!(
                worktree_fail.dirty_fingerprint, None,
                "{label} dirty_fingerprint must fail closed when diff --raw -z fails"
            );
        }

        // Also cover Workspace `ls-tree -r -z HEAD` failure branch.
        svc.set_test_fail_git_raw_args(Some(vec![
            "--no-optional-locks",
            "ls-tree",
            "-r",
            "-z",
            "HEAD",
        ]));
        let ls_tree_fail = svc.inspect_repo_git_status(&repo_dir, &ws_opts).await;
        assert!(
            ls_tree_fail.error.is_none(),
            "Workspace ls-tree failure test must pass git status first: {:?}",
            ls_tree_fail.error
        );
        assert_eq!(
            ls_tree_fail.dirty_fingerprint, None,
            "Workspace dirty_fingerprint must fail closed when ls-tree -r -z HEAD fails"
        );
        svc.set_test_fail_git_raw_args(None);
    }

    #[tokio::test]
    async fn collect_repo_diff_patch_preview_excludes_lockfiles_redacts_and_truncates() {
        let dir = tempfile::tempdir().unwrap();
        let repo_dir = dir.path().join("repo");
        std::fs::create_dir_all(&repo_dir).unwrap();
        let run_git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(&repo_dir)
                .args(args)
                .output()
                .expect("git");
            assert!(out.status.success(), "git {args:?} failed: {:?}", out);
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        run_git(&["init", "-b", "master"]);
        run_git(&["config", "user.email", "t@example.com"]);
        run_git(&["config", "user.name", "Test"]);
        std::fs::write(repo_dir.join("src.rs"), "pub fn v() -> i32 { 1 }\n").unwrap();
        std::fs::write(repo_dir.join("Cargo.lock"), "lock v1\n").unwrap();
        run_git(&["add", "."]);
        run_git(&["commit", "-m", "init"]);
        let base_sha = run_git(&["rev-parse", "HEAD"]);

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig::default());
        // Clean & same HEAD -> None
        assert_eq!(
            svc.collect_repo_diff_patch_preview(
                "WS-PATCH",
                &repo_dir,
                0,
                Some(&base_sha),
                Some(&base_sha),
                None,
                GitRepoScope::Data,
            )
            .await,
            None
        );

        // Dirty change touching lockfile, .taskflow runtime, and secret token
        std::fs::create_dir_all(repo_dir.join(".taskflow/sessions")).unwrap();
        std::fs::write(repo_dir.join(".taskflow/sessions/main.jsonl"), "noise\n").unwrap();
        std::fs::write(repo_dir.join("Cargo.lock"), "lock v2\n").unwrap();
        std::fs::write(
            repo_dir.join("src.rs"),
            "pub fn v() -> i32 { 2 } // https://user:super_secret_tok@example.com/repo.git\n",
        )
        .unwrap();
        let ws_preview = svc
            .collect_repo_diff_patch_preview(
                "WS-PATCH",
                &repo_dir,
                2,
                Some(&base_sha),
                Some(&base_sha),
                Some("super_secret_tok"),
                GitRepoScope::Workspace,
            )
            .await
            .expect("expected patch preview");
        assert!(ws_preview.contains("src.rs"));
        assert!(
            !ws_preview.contains("Cargo.lock"),
            "lockfile must be excluded"
        );
        assert!(
            !ws_preview.contains("super_secret_tok"),
            "secret token must be redacted: {ws_preview}"
        );
        assert!(
            !ws_preview.contains("main.jsonl"),
            ".taskflow/sessions must be excluded"
        );

        // Oversized diff > 20 KiB truncates cleanly with suffix
        let big = (0..1200)
            .map(|i| format!("pub const LINE_{i}: &str = \"payload_value_{i}\";\n"))
            .collect::<String>();
        std::fs::write(repo_dir.join("src.rs"), big).unwrap();
        let trunc = svc
            .collect_repo_diff_patch_preview(
                "WS-PATCH",
                &repo_dir,
                1,
                Some(&base_sha),
                Some(&base_sha),
                None,
                GitRepoScope::Data,
            )
            .await
            .expect("expected truncated preview");
        assert!(trunc.len() <= 20_600, "got {} bytes", trunc.len());
        assert!(trunc.contains("diff patch truncated at 20 KiB"));
    }

    #[test]
    fn parse_git_numstat_and_name_status_z_handles_renames_and_binary() {
        let numstat = concat!(
            "4\t2\tsrc/main.rs\0-\t-\tassets/logo.png\0",
            "3\t1\t\0src/old.rs\0src/new.rs\0"
        );
        let parsed_ns = parse_git_numstat_z(numstat);
        assert_eq!(parsed_ns.len(), 3);
        assert_eq!(parsed_ns[0], (None, "src/main.rs".into(), 4, 2, false));
        assert_eq!(parsed_ns[1], (None, "assets/logo.png".into(), 0, 0, true));
        assert_eq!(
            parsed_ns[2],
            (Some("src/old.rs".into()), "src/new.rs".into(), 3, 1, false)
        );

        let name_status = "M\0src/main.rs\0R100\0src/old.rs\0src/new.rs\0A\0new.txt\0D\0gone.txt\0";
        let parsed_st = parse_git_name_status_z(name_status);
        assert_eq!(parsed_st.len(), 4);
        assert_eq!(
            parsed_st[0],
            (GitDiffFileStatus::Modified, None, "src/main.rs".into())
        );
        assert_eq!(
            parsed_st[1],
            (
                GitDiffFileStatus::Renamed,
                Some("src/old.rs".into()),
                "src/new.rs".into()
            )
        );
        assert_eq!(
            parsed_st[2],
            (GitDiffFileStatus::Added, None, "new.txt".into())
        );
        assert_eq!(
            parsed_st[3],
            (GitDiffFileStatus::Deleted, None, "gone.txt".into())
        );
    }

    #[tokio::test]
    async fn git_diff_workspace_and_data_covers_modes_untracked_renames_binary_redaction_and_security()
     {
        let root = tempfile::tempdir().unwrap();
        let ws_root = root.path().join("ws-root");
        let scratch_root = root.path().join("scratch");
        let data_bare = root.path().join("data.git");
        let ws_id = "WS-DIFF-UNIT";
        let ws_dir = ws_root.join("workspaces").join(ws_id);
        let data_dir = ws_root.join(".workdata").join(ws_id);
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&scratch_root).unwrap();
        std::fs::create_dir_all(&data_bare).unwrap();

        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .args(args)
                .output()
                .expect("git");
            assert!(
                out.status.success(),
                "git {args:?} in {cwd:?} failed: {:?}",
                out
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        // Workspace repo with root commit + runtime noise + secret redaction check
        run_git(&ws_dir, &["init", "-b", "master"]);
        run_git(&ws_dir, &["config", "user.name", "Diff Tester"]);
        run_git(&ws_dir, &["config", "user.email", "diff@example.com"]);
        std::fs::create_dir_all(ws_dir.join("artifacts")).unwrap();
        std::fs::write(ws_dir.join("artifacts/doc.md"), "line 1\nline 2\n").unwrap();
        run_git(&ws_dir, &["add", "."]);
        run_git(&ws_dir, &["commit", "-m", "root commit"]);

        std::fs::create_dir_all(ws_dir.join(".taskflow/sessions")).unwrap();
        std::fs::write(
            ws_dir.join(".taskflow/sessions/main.jsonl"),
            "secret-session-noise\n",
        )
        .unwrap();
        std::fs::create_dir_all(ws_dir.join(".taskflow/runtime")).unwrap();
        std::fs::write(ws_dir.join(".taskflow/runtime/id_rsa"), "PRIVATE KEY\n").unwrap();
        std::fs::write(
            ws_dir.join("artifacts/doc.md"),
            "line 1\nline 2 updated https://alice:tok_super_secret@example.com/r.git\n",
        )
        .unwrap();
        std::fs::write(
            ws_dir.join("artifacts/new_note.md"),
            "hello new\nworld new\n",
        )
        .unwrap();
        std::fs::write(
            ws_dir.join("artifacts/new_bin.png"),
            [0x89u8, b'P', b'N', b'G', 0, 1, 2],
        )
        .unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });

        // WorkingTree list filters .taskflow/* noise and includes modified/untracked/binary
        let ws_list = svc
            .list_workspace_git_diff_files(&AgentWorkspaceGitDiffFilesRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::WorkingTree,
                process_data_store: None,
                workspace_base_ref: Some("master".into()),
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert!(ws_list.unavailable_reason.is_none());
        let paths: Vec<&str> = ws_list.files.iter().map(|f| f.path.as_str()).collect();
        assert!(paths.contains(&"artifacts/doc.md"));
        assert!(paths.contains(&"artifacts/new_note.md"));
        assert!(paths.contains(&"artifacts/new_bin.png"));
        assert!(!paths.iter().any(|p| p.contains(".taskflow")));

        // Modified file diff redacts embedded URL credentials
        let doc_diff = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::WorkingTree,
                path: "artifacts/doc.md".into(),
                old_path: None,
                context_lines: Some(3),
                max_bytes: None,
                process_data_store: None,
                workspace_base_ref: Some("master".into()),
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert!(!doc_diff.is_binary);
        assert!(doc_diff.patch.contains("+line 2 updated"));
        assert!(!doc_diff.patch.contains("tok_super_secret"));

        // Untracked text synthesizes unified diff; untracked binary returns is_binary=true
        let new_diff = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::WorkingTree,
                path: "artifacts/new_note.md".into(),
                old_path: None,
                context_lines: None,
                max_bytes: None,
                process_data_store: None,
                workspace_base_ref: Some("master".into()),
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert_eq!(new_diff.status, GitDiffFileStatus::Untracked);
        assert_eq!(new_diff.additions, 2);
        assert!(new_diff.patch.contains("@@ -0,0 +1,2 @@"));

        let bin_diff = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::WorkingTree,
                path: "artifacts/new_bin.png".into(),
                old_path: None,
                context_lines: None,
                max_bytes: None,
                process_data_store: None,
                workspace_base_ref: Some("master".into()),
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert!(bin_diff.is_binary);
        assert!(bin_diff.patch.is_empty());

        // Blocked runtime/secret/directory/case-variant paths rejected
        for blocked in [
            ".taskflow",
            ".Taskflow/sessions/main.jsonl",
            ".taskflow/runtime/id_rsa",
            ".taskflow/sessions/main.jsonl",
            "tmp",
            ".git/config",
            "sub/.git/config",
            "artifacts",
        ] {
            let err = svc
                .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                    workspace_id: ws_id.into(),
                    work_dir: Some(ws_id.into()),
                    scope: GitRepoScope::Workspace,
                    repo_id: None,
                    mode: GitDiffCompareMode::WorkingTree,
                    path: blocked.into(),
                    old_path: None,
                    context_lines: None,
                    max_bytes: None,
                    process_data_store: None,
                    workspace_base_ref: Some("master".into()),
                    workspace_expected_branch: Some("master".into()),
                    data_expected_branch: None,
                })
                .await
                .unwrap_err();
            assert!(
                matches!(err, TaskFlowError::InvalidRequest(_)),
                "expected InvalidRequest for {blocked}, got {err:?}"
            );
        }

        // Magic/glob pathspecs must never expand to hidden or real files
        for magic in [
            "*",
            ".taskflo[w]/sessions/main.jsonl",
            ":(glob).taskflow/**",
            ":(glob)**",
        ] {
            match svc
                .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                    workspace_id: ws_id.into(),
                    work_dir: Some(ws_id.into()),
                    scope: GitRepoScope::Workspace,
                    repo_id: None,
                    mode: GitDiffCompareMode::WorkingTree,
                    path: magic.into(),
                    old_path: None,
                    context_lines: None,
                    max_bytes: None,
                    process_data_store: None,
                    workspace_base_ref: Some("master".into()),
                    workspace_expected_branch: Some("master".into()),
                    data_expected_branch: None,
                })
                .await
            {
                Ok(resp) => assert!(
                    resp.patch.is_empty() && resp.additions == 0 && resp.deletions == 0,
                    "magic pathspec {magic} leaked diff content: {resp:?}"
                ),
                Err(err) => assert!(
                    matches!(err, TaskFlowError::InvalidRequest(_)),
                    "unexpected error for magic pathspec {magic}: {err:?}"
                ),
            }
        }

        // LastCommit on root commit diffs cleanly against empty tree
        let root_last = svc
            .list_workspace_git_diff_files(&AgentWorkspaceGitDiffFilesRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::LastCommit,
                process_data_store: None,
                workspace_base_ref: Some("master".into()),
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert_eq!(root_last.base_ref.as_deref(), Some("(empty tree)"));
        assert!(root_last.files.iter().any(|f| f.path == "artifacts/doc.md"));

        // Data repo with remote tracking ref: rename + unpushed commit + LastCommit
        run_git(&data_bare, &["init", "--bare", "-b", "master"]);
        run_git(&data_dir, &["init", "-b", "master"]);
        run_git(&data_dir, &["config", "user.name", "Diff Tester"]);
        run_git(&data_dir, &["config", "user.email", "diff@example.com"]);
        let remote_url = format!("file://{}", data_bare.to_string_lossy());
        run_git(&data_dir, &["remote", "add", "origin", &remote_url]);
        std::fs::write(
            data_dir.join("old.rs"),
            "pub fn a() -> i32 { 1 }\npub fn b() {}\npub fn c() {}\npub fn d() {}\n",
        )
        .unwrap();
        run_git(&data_dir, &["add", "."]);
        run_git(&data_dir, &["commit", "-m", "init data"]);
        run_git(&data_dir, &["push", "-u", "origin", "master"]);

        run_git(&data_dir, &["mv", "old.rs", "new.rs"]);
        std::fs::write(
            data_dir.join("new.rs"),
            "pub fn a() -> i32 { 2 }\npub fn b() {}\npub fn c() {}\npub fn d() {}\n",
        )
        .unwrap();
        run_git(&data_dir, &["add", "-A"]);
        run_git(&data_dir, &["commit", "-m", "rename old to new"]);

        let pds = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: remote_url,
            base_ref: "master".into(),
            ..Default::default()
        };
        let unpushed = svc
            .list_workspace_git_diff_files(&AgentWorkspaceGitDiffFilesRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Data,
                repo_id: None,
                mode: GitDiffCompareMode::Unpushed,
                process_data_store: Some(pds.clone()),
                workspace_base_ref: None,
                workspace_expected_branch: None,
                data_expected_branch: Some("master".into()),
            })
            .await
            .unwrap();
        assert!(unpushed.has_remote_ref);
        assert_eq!(unpushed.files.len(), 1);
        assert_eq!(unpushed.files[0].status, GitDiffFileStatus::Renamed);
        assert_eq!(unpushed.files[0].old_path.as_deref(), Some("old.rs"));
        assert_eq!(unpushed.files[0].path, "new.rs");

        let ren_patch = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Data,
                repo_id: None,
                mode: GitDiffCompareMode::LastCommit,
                path: "new.rs".into(),
                old_path: Some("old.rs".into()),
                context_lines: Some(3),
                max_bytes: None,
                process_data_store: Some(pds),
                workspace_base_ref: None,
                workspace_expected_branch: None,
                data_expected_branch: Some("master".into()),
            })
            .await
            .unwrap();
        assert_eq!(ren_patch.status, GitDiffFileStatus::Renamed);
        assert_eq!(ren_patch.old_path.as_deref(), Some("old.rs"));
        assert!(ren_patch.patch.contains("rename from old.rs"));
        assert!(ren_patch.patch.contains("-pub fn a() -> i32 { 1 }"));
        assert!(ren_patch.patch.contains("+pub fn a() -> i32 { 2 }"));
    }

    #[tokio::test]
    async fn git_diff_hidden_path_case_insensitive_and_removed_dir_rejected() {
        for hidden in [
            ".taskflow",
            ".Taskflow/context.json",
            ".TASKFLOW/sessions/main.jsonl",
            "tmp",
            "TMP",
            ".git",
            ".GIT/config",
            "sub/.git/config",
        ] {
            assert!(
                is_git_diff_hidden_path(GitRepoScope::Workspace, hidden),
                "expected Workspace hidden path: {hidden}"
            );
        }
        assert!(!is_git_diff_hidden_path(
            GitRepoScope::Workspace,
            "artifacts/doc.md"
        ));
        assert!(is_git_diff_hidden_path(
            GitRepoScope::Data,
            "sub/.GIT/config"
        ));

        let root = tempfile::tempdir().unwrap();
        let ws_root = root.path().join("ws-root");
        let scratch_root = root.path().join("scratch");
        let ws_id = "WS-DIFF-SEC";
        let ws_dir = ws_root.join("workspaces").join(ws_id);
        std::fs::create_dir_all(ws_dir.join("removed_dir")).unwrap();
        std::fs::create_dir_all(&scratch_root).unwrap();

        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .args(args)
                .output()
                .expect("git");
            assert!(out.status.success(), "git {args:?} failed: {:?}", out);
        };
        run_git(&ws_dir, &["init", "-b", "master"]);
        run_git(&ws_dir, &["config", "user.name", "Sec Tester"]);
        run_git(&ws_dir, &["config", "user.email", "sec@example.com"]);
        std::fs::write(ws_dir.join("removed_dir/item.txt"), "old content\n").unwrap();
        std::fs::write(ws_dir.join("keep.txt"), "keep\n").unwrap();
        run_git(&ws_dir, &["add", "."]);
        run_git(&ws_dir, &["commit", "-m", "add removed_dir"]);
        std::fs::remove_dir_all(ws_dir.join("removed_dir")).unwrap();
        run_git(&ws_dir, &["add", "-A"]);
        run_git(&ws_dir, &["commit", "-m", "remove removed_dir"]);

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });
        let err = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::LastCommit,
                path: "removed_dir".into(),
                old_path: None,
                context_lines: None,
                max_bytes: None,
                process_data_store: None,
                workspace_base_ref: Some("master".into()),
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, TaskFlowError::InvalidRequest(_)),
            "expected InvalidRequest for removed_dir in LastCommit, got {err:?}"
        );
    }

    #[tokio::test]
    async fn git_diff_multi_subdir_preserves_same_name_top_level_dir() {
        let root = tempfile::tempdir().unwrap();
        let ws_root = root.path().join("ws-root");
        let scratch_root = root.path().join("scratch");
        let ws_id = "WS-DIFF-MULTI";
        let data_dir = ws_root.join(".workdata").join(ws_id);
        let sub_dir = data_dir.join("backend");
        let bare_dir = root.path().join("backend.git");
        std::fs::create_dir_all(&sub_dir).unwrap();
        std::fs::create_dir_all(&bare_dir).unwrap();
        std::fs::create_dir_all(&scratch_root).unwrap();

        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .args(args)
                .output()
                .expect("git");
            assert!(out.status.success(), "git {args:?} failed: {:?}", out);
        };
        run_git(&bare_dir, &["init", "--bare", "-b", "master"]);
        run_git(&sub_dir, &["init", "-b", "master"]);
        run_git(&sub_dir, &["config", "user.name", "Multi Tester"]);
        run_git(&sub_dir, &["config", "user.email", "multi@example.com"]);
        let remote_url = format!("file://{}", bare_dir.to_string_lossy());
        run_git(&sub_dir, &["remote", "add", "origin", &remote_url]);
        std::fs::create_dir_all(sub_dir.join("backend/src")).unwrap();
        std::fs::write(
            sub_dir.join("backend/src/main.rs"),
            "fn main() { /* v1 */ }\n",
        )
        .unwrap();
        run_git(&sub_dir, &["add", "."]);
        run_git(&sub_dir, &["commit", "-m", "init backend"]);
        run_git(&sub_dir, &["push", "-u", "origin", "master"]);

        std::fs::write(
            sub_dir.join("backend/src/main.rs"),
            "fn main() { /* v2 */ }\n",
        )
        .unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![DataRepoConfig {
                repo_id: "backend".into(),
                mount_path: "backend".into(),
                git_repo_url: remote_url,
                base_ref: "master".into(),
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                role: DataRepoRole::Primary,
                ..Default::default()
            }],
            ..Default::default()
        };
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });

        let listed = svc
            .list_workspace_git_diff_files(&AgentWorkspaceGitDiffFilesRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Data,
                repo_id: Some("backend".into()),
                mode: GitDiffCompareMode::WorkingTree,
                process_data_store: Some(pds.clone()),
                workspace_base_ref: None,
                workspace_expected_branch: None,
                data_expected_branch: Some("master".into()),
            })
            .await
            .unwrap();
        assert!(
            listed.files.iter().any(|f| f.path == "backend/src/main.rs"),
            "expected backend/src/main.rs in {:?}",
            listed.files
        );

        let diff = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Data,
                repo_id: Some("backend".into()),
                mode: GitDiffCompareMode::WorkingTree,
                path: "backend/src/main.rs".into(),
                old_path: None,
                context_lines: Some(3),
                max_bytes: None,
                process_data_store: Some(pds),
                workspace_base_ref: None,
                workspace_expected_branch: None,
                data_expected_branch: Some("master".into()),
            })
            .await
            .unwrap();
        assert_eq!(diff.path, "backend/src/main.rs");
        assert!(diff.patch.contains("-fn main() { /* v1 */ }"));
        assert!(diff.patch.contains("+fn main() { /* v2 */ }"));
    }

    #[tokio::test]
    async fn git_diff_ignores_external_diff_and_propagates_errors_and_handles_recreated_unpushed() {
        let dir = tempfile::tempdir().unwrap();
        let ws_root = dir.path().join("ws_root");
        let scratch_root = dir.path().join("scratch_root");
        let remote_bare = dir.path().join("remote.git");
        let ws_id = "WS-DIFF-FIXES";
        let repo_dir = ws_root.join("workspaces").join(ws_id);
        fs::create_dir_all(&repo_dir).unwrap();
        fs::create_dir_all(&remote_bare).unwrap();

        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run_git(&remote_bare, &["init", "--bare", "-b", "master"]);
        let remote_url = format!(
            "file://{}",
            remote_bare.to_string_lossy().replace('\\', "/")
        );

        run_git(&repo_dir, &["init", "-b", "master"]);
        run_git(&repo_dir, &["config", "user.email", "t@t.local"]);
        run_git(&repo_dir, &["config", "user.name", "T"]);
        run_git(
            &repo_dir,
            &["config", "diff.external", "nonexistent-ext-diff-tool-xyz"],
        );
        run_git(&repo_dir, &["remote", "add", "origin", &remote_url]);
        fs::write(repo_dir.join("hello.txt"), "line1 \nline2\t\n").unwrap();
        fs::write(repo_dir.join("recreated.txt"), "old-line\nshared\n").unwrap();
        run_git(&repo_dir, &["add", "."]);
        run_git(&repo_dir, &["commit", "-m", "init"]);
        run_git(&repo_dir, &["push", "-u", "origin", "master"]);

        // 1. Modify hello.txt keeping trailing space/tab, and add untracked file with trailing spaces.
        fs::write(repo_dir.join("hello.txt"), "line1 \nline2-mod\t \n").unwrap();
        fs::write(repo_dir.join("new_ws.txt"), "keep_space   \n").unwrap();

        // 2. Delete recreated.txt in local HEAD commit, then recreate as untracked file.
        run_git(&repo_dir, &["rm", "recreated.txt"]);
        run_git(&repo_dir, &["commit", "-m", "delete recreated"]);
        fs::write(repo_dir.join("recreated.txt"), "new-line\nshared\n").unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });

        // F-04: collect_repo_diff_patch_preview and get_workspace_git_diff_file ignore diff.external.
        let preview = svc
            .collect_repo_diff_patch_preview(
                ws_id,
                &repo_dir,
                1,
                Some("HEAD"),
                None,
                None,
                GitRepoScope::Workspace,
            )
            .await;
        assert!(
            preview.is_some(),
            "patch preview must succeed despite broken diff.external"
        );
        let file_diff = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::WorkingTree,
                path: "hello.txt".into(),
                old_path: None,
                context_lines: Some(3),
                max_bytes: None,
                process_data_store: None,
                workspace_base_ref: None,
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert!(
            file_diff.patch.contains("+line2-mod\t "),
            "must preserve trailing spaces/tabs on tracked diff, got: {:?}",
            file_diff.patch
        );

        let untracked_diff = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::WorkingTree,
                path: "new_ws.txt".into(),
                old_path: None,
                context_lines: Some(3),
                max_bytes: None,
                process_data_store: None,
                workspace_base_ref: None,
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert!(
            untracked_diff.patch.contains("+keep_space   "),
            "must preserve trailing spaces on untracked diff, got: {:?}",
            untracked_diff.patch
        );

        // F-03: Unpushed mode upgrades deleted+recreated untracked file to Modified and diffs vs remote base.
        let unpushed_list = svc
            .list_workspace_git_diff_files(&AgentWorkspaceGitDiffFilesRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::Unpushed,
                process_data_store: None,
                workspace_base_ref: None,
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        let rec_entry = unpushed_list
            .files
            .iter()
            .find(|f| f.path == "recreated.txt")
            .expect("expected recreated.txt in unpushed diff list");
        assert_eq!(rec_entry.status, GitDiffFileStatus::Modified);
        assert!(rec_entry.unstaged);
        assert_eq!(rec_entry.porcelain_code.as_deref(), Some("??"));

        let rec_diff = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::Unpushed,
                path: "recreated.txt".into(),
                old_path: None,
                context_lines: Some(3),
                max_bytes: None,
                process_data_store: None,
                workspace_base_ref: None,
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert_eq!(rec_diff.status, GitDiffFileStatus::Modified);
        assert!(rec_diff.patch.contains("--- a/recreated.txt"));
        assert!(rec_diff.patch.contains("+++ b/recreated.txt"));
        assert!(rec_diff.patch.contains("-old-line"));
        assert!(rec_diff.patch.contains("+new-line"));

        // F-01: Corrupt .git/index so git status/diff fails -> must return Err, not silent 0-file Ok.
        fs::write(repo_dir.join(".git/index"), b"corrupt").unwrap();
        let err = svc
            .list_workspace_git_diff_files(&AgentWorkspaceGitDiffFilesRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::WorkingTree,
                process_data_store: None,
                workspace_base_ref: None,
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await;
        assert!(
            err.is_err(),
            "list_workspace_git_diff_files must propagate git errors instead of returning 0 files"
        );

        assert_eq!(
            strip_windows_verbatim_for_git(Path::new(r"\\?\C:\Users\demo\file.txt")),
            Path::new(r"C:\Users\demo\file.txt")
        );
        assert_eq!(
            strip_windows_verbatim_for_git(Path::new(r"\\?\UNC\srv\share\file.txt")),
            Path::new(r"\\srv\share\file.txt")
        );
    }

    #[tokio::test]
    async fn review_session_files_excluded_and_prepared_checkpoint_retry_creates_single_commit() {
        let dir = tempfile::tempdir().unwrap();
        let ws_root = dir.path().join("ws_root");
        let scratch_root = dir.path().join("scratch_root");
        let remote_bare = dir.path().join("remote.git");
        let ws_id = "WS-CKPT-HYGIENE";
        let repo_dir = ws_root.join(ws_id);
        fs::create_dir_all(repo_dir.join(".taskflow/sessions")).unwrap();
        fs::create_dir_all(&remote_bare).unwrap();

        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        run_git(&remote_bare, &["init", "--bare", "-b", "master"]);
        let remote_url = format!(
            "file://{}",
            remote_bare.to_string_lossy().replace('\\', "/")
        );

        run_git(&repo_dir, &["init", "-b", "master"]);
        run_git(&repo_dir, &["config", "user.email", "t@t.local"]);
        run_git(&repo_dir, &["config", "user.name", "T"]);
        run_git(&repo_dir, &["remote", "add", "origin", &remote_url]);
        fs::write(
            repo_dir.join(".taskflow/sessions/review-ABC-r1.jsonl"),
            "{\"k\":1}\n",
        )
        .unwrap();
        fs::write(
            repo_dir.join(".taskflow/sessions/review-ABC-r1.meta.json"),
            "{\"closed\":true}\n",
        )
        .unwrap();
        fs::write(repo_dir.join(".taskflow/sessions/main.jsonl"), "{}\n").unwrap();
        run_git(&repo_dir, &["add", "-f", ".taskflow/sessions"]);
        run_git(&repo_dir, &["commit", "-m", "seed tracked review files"]);

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });
        assert!(
            svc.stage_and_commit_workspace_dir(&repo_dir, "exclude review files")
                .await
                .unwrap()
        );
        let tracked = run_git(&repo_dir, &["ls-files", ".taskflow/sessions"]);
        assert!(
            tracked.contains("main.jsonl"),
            "main.jsonl must stay tracked, got: {tracked}"
        );
        assert!(
            !tracked.contains("review-ABC-r1"),
            "review-* session files must be untracked, got: {tracked}"
        );
        assert!(
            !svc.has_tracked_or_unignored_workspace_changes(&repo_dir)
                .await,
            "excluded review files must not mark workspace dirty"
        );

        let before_count: usize = run_git(&repo_dir, &["rev-list", "--count", "HEAD"])
            .parse()
            .unwrap();
        let policy = WorkspaceRetentionPolicy::ContextOnly;
        let mut prepared = svc
            .prepare_checkpoint_commit_with_anchors(
                ws_id,
                &repo_dir,
                1,
                1,
                "goal",
                &policy,
                None,
                None,
                None,
                None,
                Vec::new(),
                CommitReason::IdleSuspend,
            )
            .await
            .unwrap();
        let after_prepare_count: usize = run_git(&repo_dir, &["rev-list", "--count", "HEAD"])
            .parse()
            .unwrap();
        assert_eq!(after_prepare_count, before_count + 1);

        // First push attempt fails due to invalid remote URL.
        let bad_url = format!(
            "file://{}",
            dir.path()
                .join("missing-remote.git")
                .to_string_lossy()
                .replace('\\', "/")
        );
        assert!(
            svc.push_prepared_checkpoint_with_reconcile(
                &mut prepared,
                &repo_dir,
                &policy,
                &bad_url,
                None,
            )
            .await
            .is_err()
        );

        // Retry with valid remote URL must push the exact single prepared commit without rev+1 duplicate.
        let pushed = svc
            .push_prepared_checkpoint_with_reconcile(
                &mut prepared,
                &repo_dir,
                &policy,
                &remote_url,
                None,
            )
            .await
            .unwrap();
        let after_retry_count: usize = run_git(&repo_dir, &["rev-list", "--count", "HEAD"])
            .parse()
            .unwrap();
        assert_eq!(after_retry_count, after_prepare_count);
        assert_eq!(pushed.git_commit_sha, prepared.sha);
        assert_eq!(pushed.context_file.context_revision, 1);
        assert!(
            repo_dir
                .join(".taskflow/sessions/review-ABC-r1.jsonl")
                .exists(),
            "ignored review-*.jsonl must still exist on disk during digest parity test"
        );

        // Fresh clone via activate_workspace with expected_context_digest must match (no DigestMismatch).
        let clone_root = dir.path().join("clone_root");
        let clone_svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: clone_root.to_string_lossy().to_string(),
            scratch_root: Some(
                dir.path()
                    .join("clone_scratch")
                    .to_string_lossy()
                    .to_string(),
            ),
            ..Default::default()
        });
        let act_out = clone_svc
            .activate_workspace(&ActivateWorkspaceRequest {
                workspace_id: ws_id.into(),
                new_epoch: 1,
                instance_token: "tok-digest-parity".into(),
                checkout_sha: Some(pushed.git_commit_sha.clone()),
                expected_context_revision: Some(pushed.context_file.context_revision),
                expected_context_digest: Some(pushed.context_digest_sha256.clone()),
                source_branch: Some(pushed.git_branch.clone()),
                mode: MigrationMode::LiveCheckpoint,
                runtime_spec: taskflow_proto::WorkspaceRuntimeSpec {
                    name: "Digest Parity WS".into(),
                    work_dir: None,
                    common_goal: "goal".into(),
                    retention_policy: policy.clone(),
                    git_repo_url: remote_url.clone(),
                    git_base_ref: "master".into(),
                    disk_quota_mb: 256,
                    default_input_timeout: Default::default(),
                    allow_auto_plan_mutation: false,
                    active_task: None,
                    active_item: None,
                    completed_task_refs: Default::default(),
                    process_data_store: None,
                    expected_data_branch: None,
                    expected_data_sha: None,
                    expected_data_repos: Vec::new(),
                    default_acp_profile: None,
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    orchestrator_api_url: None,
                    orchestrator_token: None,
                    context_manifest: None,
                    metadata_version: 1,
                    governance_policy_revision: 0,
                    effective_governance_policy: None,
                },
                scoped_git_token: None,
                resolved_resources: None,
                resolved_shared_context: None,
                initial_runtime_seq: 0,
            })
            .await
            .expect(
                "activate_workspace must match digest when review-* files exist on source node",
            );
        assert_eq!(act_out.checked_out_sha, pushed.git_commit_sha);
    }

    #[tokio::test]
    async fn push_prepared_checkpoint_refreshes_advanced_head_and_rejects_diverged_head() {
        let dir = tempfile::tempdir().unwrap();
        let ws_root = dir.path().join("ws_root");
        let scratch_root = dir.path().join("scratch_root");
        let remote_bare = dir.path().join("remote.git");
        let ws_id = "WS-CKPT-HEAD-RACE";
        let repo_dir = ws_root.join("workspaces").join(ws_id);
        fs::create_dir_all(&repo_dir).unwrap();
        fs::create_dir_all(&remote_bare).unwrap();

        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        run_git(&remote_bare, &["init", "--bare", "-b", "master"]);
        let remote_url = format!(
            "file://{}",
            remote_bare.to_string_lossy().replace('\\', "/")
        );

        run_git(&repo_dir, &["init", "-b", "master"]);
        run_git(&repo_dir, &["config", "user.email", "t@t.local"]);
        run_git(&repo_dir, &["config", "user.name", "T"]);
        run_git(&repo_dir, &["remote", "add", "origin", &remote_url]);
        fs::write(repo_dir.join("doc.txt"), "v0\n").unwrap();
        run_git(&repo_dir, &["add", "."]);
        run_git(&repo_dir, &["commit", "-m", "init"]);

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });
        let policy = WorkspaceRetentionPolicy::ContextOnly;

        // 1. Prepare checkpoint A (rev 1) without pushing yet.
        fs::write(repo_dir.join("doc.txt"), "v1\n").unwrap();
        let mut prepared_a = svc
            .prepare_checkpoint_commit_with_anchors(
                ws_id,
                &repo_dir,
                1,
                1,
                "goal",
                &policy,
                None,
                None,
                None,
                None,
                Vec::new(),
                CommitReason::IdleSuspend,
            )
            .await
            .unwrap();
        let sha_a = prepared_a.sha.clone();

        // 2. Concurrent commit advances HEAD to B (rev 2) before A's push retry acquires the lock.
        fs::create_dir_all(repo_dir.join(".taskflow/sessions")).unwrap();
        fs::write(
            repo_dir.join(".taskflow/sessions/main.jsonl"),
            "{\"committed\":true}\n",
        )
        .unwrap();
        fs::write(repo_dir.join("doc.txt"), "v2\n").unwrap();
        let prepared_b = svc
            .prepare_checkpoint_commit_with_anchors(
                ws_id,
                &repo_dir,
                1,
                2,
                "goal",
                &policy,
                None,
                None,
                None,
                None,
                Vec::new(),
                CommitReason::IdleSuspend,
            )
            .await
            .unwrap();
        let sha_b = prepared_b.sha.clone();
        assert_ne!(sha_a, sha_b);

        // Simulate dirty in-flight writes arriving AFTER commit B and BEFORE A's push retry:
        // must neither be purged by sanitizer nor pollute the committed tree digest.
        fs::write(
            repo_dir.join(".taskflow/sessions/main.jsonl"),
            "{\"committed\":true}\n{\"in_flight\":true}\n",
        )
        .unwrap();
        let in_flight_path = repo_dir.join("in_flight_unretained.txt");
        fs::write(&in_flight_path, "keep-in-flight\n").unwrap();

        let pushed = svc
            .push_prepared_checkpoint_with_reconcile(
                &mut prepared_a,
                &repo_dir,
                &policy,
                &remote_url,
                None,
            )
            .await
            .unwrap();
        assert!(
            in_flight_path.exists(),
            "push_prepared_checkpoint_with_reconcile must not run sanitizer on dirty worktree"
        );
        assert_eq!(pushed.git_commit_sha, sha_b);
        assert_eq!(pushed.context_file.context_revision, 2);
        assert_eq!(
            pushed.context_digest_sha256,
            prepared_b.context_digest_sha256
        );
        assert_eq!(prepared_a.sha, sha_b);
        assert_eq!(prepared_a.context_file.context_revision, 2);

        // Fresh clone via activate_workspace must match committed tree digest with zero DigestMismatch.
        let clone_root = dir.path().join("clone_root");
        let clone_svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: clone_root.to_string_lossy().to_string(),
            scratch_root: Some(
                dir.path()
                    .join("clone_scratch")
                    .to_string_lossy()
                    .to_string(),
            ),
            ..Default::default()
        });
        let act_out = clone_svc
            .activate_workspace(&ActivateWorkspaceRequest {
                workspace_id: ws_id.into(),
                new_epoch: 1,
                instance_token: "tok-tree-digest".into(),
                checkout_sha: Some(pushed.git_commit_sha.clone()),
                expected_context_revision: Some(pushed.context_file.context_revision),
                expected_context_digest: Some(pushed.context_digest_sha256.clone()),
                source_branch: Some(pushed.git_branch.clone()),
                mode: MigrationMode::LiveCheckpoint,
                runtime_spec: taskflow_proto::WorkspaceRuntimeSpec {
                    name: "Tree Digest WS".into(),
                    work_dir: None,
                    common_goal: "goal".into(),
                    retention_policy: policy.clone(),
                    git_repo_url: remote_url.clone(),
                    git_base_ref: "master".into(),
                    disk_quota_mb: 256,
                    default_input_timeout: Default::default(),
                    allow_auto_plan_mutation: false,
                    active_task: None,
                    active_item: None,
                    completed_task_refs: Default::default(),
                    process_data_store: None,
                    expected_data_branch: None,
                    expected_data_sha: None,
                    expected_data_repos: Vec::new(),
                    default_acp_profile: None,
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    orchestrator_api_url: None,
                    orchestrator_token: None,
                    context_manifest: None,
                    metadata_version: 1,
                    governance_policy_revision: 0,
                    effective_governance_policy: None,
                },
                scoped_git_token: None,
                resolved_resources: None,
                resolved_shared_context: None,
                initial_runtime_seq: 0,
            })
            .await
            .expect(
                "activate_workspace must match committed tree digest despite dirty source tree",
            );
        assert_eq!(act_out.checked_out_sha, pushed.git_commit_sha);

        // 3. Local runtime_epoch marker mismatch must return EpochFenced.
        let epoch_marker_path = repo_dir.join(".taskflow/runtime_epoch");
        fs::write(&epoch_marker_path, "99").unwrap();
        let err_marker = svc
            .push_prepared_checkpoint_with_reconcile(
                &mut prepared_a,
                &repo_dir,
                &policy,
                &remote_url,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err_marker, TaskFlowError::EpochFenced(_)),
            "expected EpochFenced on local epoch marker mismatch, got {err_marker:?}"
        );
        let _ = fs::remove_file(&epoch_marker_path);

        // 4. Descendant commit with mismatched context.json epoch must return EpochFenced.
        let _prepared_e2 = svc
            .prepare_checkpoint_commit_with_anchors(
                ws_id,
                &repo_dir,
                2,
                3,
                "goal",
                &policy,
                None,
                None,
                None,
                None,
                Vec::new(),
                CommitReason::IdleSuspend,
            )
            .await
            .unwrap();
        let err_ctx_epoch = svc
            .push_prepared_checkpoint_with_reconcile(
                &mut prepared_a,
                &repo_dir,
                &policy,
                &remote_url,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err_ctx_epoch, TaskFlowError::EpochFenced(_)),
            "expected EpochFenced when descendant context.json epoch differs, got {err_ctx_epoch:?}"
        );

        // 5. Non-ancestor divergence (HEAD reset behind prepared commit) must fail with Conflict.
        fs::write(repo_dir.join("doc.txt"), "v3\n").unwrap();
        let mut prepared_c = svc
            .prepare_checkpoint_commit_with_anchors(
                ws_id,
                &repo_dir,
                1,
                4,
                "goal",
                &policy,
                None,
                None,
                None,
                None,
                Vec::new(),
                CommitReason::IdleSuspend,
            )
            .await
            .unwrap();
        run_git(&repo_dir, &["reset", "--hard", &sha_a]);
        let err = svc
            .push_prepared_checkpoint_with_reconcile(
                &mut prepared_c,
                &repo_dir,
                &policy,
                &remote_url,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, TaskFlowError::Conflict(_)),
            "expected Conflict when HEAD is not a descendant of prepared checkpoint, got {err:?}"
        );
    }

    #[tokio::test]
    async fn unpushed_recreated_untracked_late_binary_returns_is_binary_without_host_path_leak() {
        let dir = tempfile::tempdir().unwrap();
        let ws_root = dir.path().join("ws_root");
        let scratch_root = dir.path().join("scratch_root");
        let remote_bare = dir.path().join("remote.git");
        let ws_id = "WS-DIFF-LATE-BIN";
        let repo_dir = ws_root.join("workspaces").join(ws_id);
        fs::create_dir_all(&repo_dir).unwrap();
        fs::create_dir_all(&remote_bare).unwrap();

        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run_git(&remote_bare, &["init", "--bare", "-b", "master"]);
        let remote_url = format!(
            "file://{}",
            remote_bare.to_string_lossy().replace('\\', "/")
        );

        run_git(&repo_dir, &["init", "-b", "master"]);
        run_git(&repo_dir, &["config", "user.email", "t@t.local"]);
        run_git(&repo_dir, &["config", "user.name", "T"]);
        run_git(&repo_dir, &["remote", "add", "origin", &remote_url]);

        fs::write(repo_dir.join(".gitattributes"), "late_bin.txt binary\n").unwrap();
        fs::write(repo_dir.join("late_bin.txt"), "base-ascii-content\n").unwrap();
        run_git(&repo_dir, &["add", "."]);
        run_git(&repo_dir, &["commit", "-m", "init late bin"]);
        run_git(&repo_dir, &["push", "-u", "origin", "master"]);

        run_git(&repo_dir, &["rm", "late_bin.txt"]);
        run_git(&repo_dir, &["commit", "-m", "delete late bin"]);
        fs::write(repo_dir.join("late_bin.txt"), "local-ascii-content\n").unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });
        let res = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::Unpushed,
                path: "late_bin.txt".into(),
                old_path: None,
                context_lines: Some(3),
                max_bytes: None,
                process_data_store: None,
                workspace_base_ref: None,
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert!(res.is_binary, "expected is_binary=true, got {res:?}");
        assert!(
            res.patch.is_empty(),
            "binary diff must not leak patch or host paths: {:?}",
            res.patch
        );
        assert!(
            !res.notice
                .as_deref()
                .unwrap_or("")
                .contains(&repo_dir.to_string_lossy().to_string()),
            "notice must not leak host path: {:?}",
            res.notice
        );
    }

    #[tokio::test]
    async fn unpushed_recreated_untracked_oversized_base_blob_skips_git_show_via_cat_file_size() {
        let dir = tempfile::tempdir().unwrap();
        let ws_root = dir.path().join("ws_root");
        let scratch_root = dir.path().join("scratch_root");
        let remote_bare = dir.path().join("remote.git");
        let ws_id = "WS-DIFF-OVERSIZED";
        let repo_dir = ws_root.join("workspaces").join(ws_id);
        fs::create_dir_all(&repo_dir).unwrap();
        fs::create_dir_all(&remote_bare).unwrap();

        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run_git(&remote_bare, &["init", "--bare", "-b", "master"]);
        let remote_url = format!(
            "file://{}",
            remote_bare.to_string_lossy().replace('\\', "/")
        );

        run_git(&repo_dir, &["init", "-b", "master"]);
        run_git(&repo_dir, &["config", "user.email", "t@t.local"]);
        run_git(&repo_dir, &["config", "user.name", "T"]);
        run_git(&repo_dir, &["remote", "add", "origin", &remote_url]);

        let oversized = vec![b'X'; (MAX_GIT_NO_INDEX_BLOB_BYTES as usize) + 128];
        fs::write(repo_dir.join("big.txt"), &oversized).unwrap();
        run_git(&repo_dir, &["add", "."]);
        run_git(&repo_dir, &["commit", "-m", "init oversized"]);
        run_git(&repo_dir, &["push", "-u", "origin", "master"]);

        run_git(&repo_dir, &["rm", "big.txt"]);
        run_git(&repo_dir, &["commit", "-m", "delete oversized"]);
        fs::write(repo_dir.join("big.txt"), "small replacement\n").unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });
        let res = svc
            .get_workspace_git_diff_file(&AgentWorkspaceGitDiffFileRequest {
                workspace_id: ws_id.into(),
                work_dir: Some(ws_id.into()),
                scope: GitRepoScope::Workspace,
                repo_id: None,
                mode: GitDiffCompareMode::Unpushed,
                path: "big.txt".into(),
                old_path: None,
                context_lines: Some(3),
                max_bytes: None,
                process_data_store: None,
                workspace_base_ref: None,
                workspace_expected_branch: Some("master".into()),
                data_expected_branch: None,
            })
            .await
            .unwrap();
        assert!(res.truncated, "expected truncated=true, got {res:?}");
        assert!(!res.is_binary, "expected is_binary=false, got {res:?}");
        assert!(res.patch.is_empty());
        assert!(
            res.notice.as_deref().unwrap_or("").contains("文本比对上限"),
            "expected size limit notice, got {:?}",
            res.notice
        );
    }

    #[tokio::test]
    async fn auto_repack_workspace_repo_compacts_loose_objects_and_preserves_head_and_digest() {
        let dir = tempfile::tempdir().unwrap();
        let ws_root = dir.path().join("ws_root");
        let scratch_root = dir.path().join("scratch_root");
        let ws_id = "WS-AUTO-REPACK";
        let repo_dir = ws_root.join("workspaces").join(ws_id);
        fs::create_dir_all(repo_dir.join(".taskflow/sessions")).unwrap();

        let run_git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&repo_dir)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run_git(&["init", "-b", "ws/WS-AUTO-REPACK/epoch-1"]);
        run_git(&["config", "user.email", "t@t.local"]);
        run_git(&["config", "user.name", "T"]);

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });
        let policy = WorkspaceRetentionPolicy::ContextOnly;
        let base_chunk = "event=tool_output payload=".repeat(4000);
        let mut session_buf = String::new();
        for rev in 1..=8 {
            session_buf.push_str(&format!("turn={rev} {base_chunk}\n"));
            fs::write(repo_dir.join(".taskflow/sessions/main.jsonl"), &session_buf).unwrap();
            svc.prepare_checkpoint_commit_with_anchors(
                ws_id,
                &repo_dir,
                1,
                rev,
                "auto repack goal",
                &policy,
                None,
                None,
                None,
                None,
                Vec::new(),
                CommitReason::TaskOutcome,
            )
            .await
            .unwrap();
        }

        let head_before = svc
            .run_git(&repo_dir, &[], &["rev-parse", "HEAD"])
            .await
            .unwrap();
        let digest_before = compute_context_digest_async(repo_dir.clone())
            .await
            .unwrap();
        let health_before = inspect_git_objects_health(&repo_dir.join(".git"));
        assert!(
            health_before.loose_count >= 8,
            "expected multiple loose objects before repack, got {health_before:?}"
        );

        // Below thresholds -> no-op.
        let skipped = svc
            .maybe_repack_workspace_repo_with_thresholds(
                ws_id,
                &repo_dir,
                GitRepackThresholds {
                    max_loose_bytes: u64::MAX,
                    max_loose_count: usize::MAX,
                    max_pack_count: usize::MAX,
                },
            )
            .await
            .unwrap();
        assert!(skipped.is_none());

        // Lock held -> non-blocking skip.
        let ws_lock = svc.lock_for_workspace(ws_id).await;
        let held = ws_lock.lock().await;
        let busy_skip = svc
            .maybe_repack_workspace_repo_with_thresholds(
                ws_id,
                &repo_dir,
                GitRepackThresholds {
                    max_loose_bytes: 0,
                    max_loose_count: 1,
                    max_pack_count: 0,
                },
            )
            .await
            .unwrap();
        assert!(busy_skip.is_none());
        drop(held);

        // Trigger repack with low loose_count threshold.
        let report = svc
            .maybe_repack_workspace_repo_with_thresholds(
                ws_id,
                &repo_dir,
                GitRepackThresholds {
                    max_loose_bytes: 0,
                    max_loose_count: 1,
                    max_pack_count: 0,
                },
            )
            .await
            .unwrap()
            .expect("expected repack report");
        assert_eq!(report.after.loose_count, 0, "after={:?}", report.after);
        assert_eq!(report.after.pack_count, 1, "after={:?}", report.after);
        assert!(
            report.after.pack_bytes < report.before.loose_bytes,
            "expected pack_bytes ({}) < loose_bytes ({})",
            report.after.pack_bytes,
            report.before.loose_bytes
        );

        let head_after = svc
            .run_git(&repo_dir, &[], &["rev-parse", "HEAD"])
            .await
            .unwrap();
        let digest_after = compute_context_digest_async(repo_dir.clone())
            .await
            .unwrap();
        assert_eq!(head_after, head_before);
        assert_eq!(digest_after, digest_before);

        // Tier 1 incremental repack compacts new loose objects into a second pack.
        for rev in 9..=10 {
            session_buf.push_str(&format!("turn={rev} {base_chunk}\n"));
            fs::write(repo_dir.join(".taskflow/sessions/main.jsonl"), &session_buf).unwrap();
            svc.prepare_checkpoint_commit_with_anchors(
                ws_id,
                &repo_dir,
                1,
                rev,
                "auto repack goal",
                &policy,
                None,
                None,
                None,
                None,
                Vec::new(),
                CommitReason::TaskOutcome,
            )
            .await
            .unwrap();
        }
        let head_tier_before = svc
            .run_git(&repo_dir, &[], &["rev-parse", "HEAD"])
            .await
            .unwrap();
        let digest_tier_before = compute_context_digest_async(repo_dir.clone())
            .await
            .unwrap();
        let incremental = svc
            .maybe_repack_workspace_repo_with_thresholds(
                ws_id,
                &repo_dir,
                GitRepackThresholds {
                    max_loose_bytes: 0,
                    max_loose_count: 1,
                    max_pack_count: 8,
                },
            )
            .await
            .unwrap()
            .expect("expected incremental repack report");
        assert_eq!(
            incremental.after.loose_count, 0,
            "after={:?}",
            incremental.after
        );
        assert_eq!(
            incremental.after.pack_count, 2,
            "after={:?}",
            incremental.after
        );

        // Tier 2 consolidation repack merges both packs into one.
        let consolidated = svc
            .maybe_repack_workspace_repo_with_thresholds(
                ws_id,
                &repo_dir,
                GitRepackThresholds {
                    max_loose_bytes: u64::MAX,
                    max_loose_count: usize::MAX,
                    max_pack_count: 2,
                },
            )
            .await
            .unwrap()
            .expect("expected consolidation repack report");
        assert_eq!(
            consolidated.after.loose_count, 0,
            "after={:?}",
            consolidated.after
        );
        assert_eq!(
            consolidated.after.pack_count, 1,
            "after={:?}",
            consolidated.after
        );

        let head_tier_after = svc
            .run_git(&repo_dir, &[], &["rev-parse", "HEAD"])
            .await
            .unwrap();
        let digest_tier_after = compute_context_digest_async(repo_dir).await.unwrap();
        assert_eq!(head_tier_after, head_tier_before);
        assert_eq!(digest_tier_after, digest_tier_before);
    }

    #[tokio::test]
    async fn workspace_repack_temp_dot_prefix_is_ignored_and_cleaned() {
        let dir = tempfile::tempdir().unwrap();
        let ws_root = dir.path().join("ws_root");
        let scratch_root = dir.path().join("scratch_root");
        let ws_id = "WS-DOT-TMP";
        let repo_dir = ws_root.join("workspaces").join(ws_id);
        fs::create_dir_all(repo_dir.join(".taskflow/sessions")).unwrap();

        let run_git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&repo_dir)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run_git(&["init", "-b", "ws/WS-DOT-TMP/epoch-1"]);
        run_git(&["config", "user.email", "t@t.local"]);
        run_git(&["config", "user.name", "T"]);

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });
        fs::write(
            repo_dir.join(".taskflow/sessions/main.jsonl"),
            "dot-tmp\n".repeat(500),
        )
        .unwrap();
        svc.prepare_checkpoint_commit_with_anchors(
            ws_id,
            &repo_dir,
            1,
            1,
            "dot tmp",
            &WorkspaceRetentionPolicy::ContextOnly,
            None,
            None,
            None,
            None,
            Vec::new(),
            CommitReason::TaskOutcome,
        )
        .await
        .unwrap();
        let report = svc
            .maybe_repack_workspace_repo_with_thresholds(
                ws_id,
                &repo_dir,
                GitRepackThresholds {
                    max_loose_bytes: 0,
                    max_loose_count: 1,
                    max_pack_count: 0,
                },
            )
            .await
            .unwrap()
            .expect("expected repack report");
        assert_eq!(report.after.pack_count, 1);

        let git_dir = repo_dir.join(".git");
        let pack_dir = git_dir.join("objects").join("pack");
        let real_pack = fs::read_dir(&pack_dir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().and_then(|s| s.to_str()) == Some("pack"))
            .expect("real pack exists");
        let dot_stem = ".tmp-12345-pack-0123456789abcdef0123456789abcdef01234567";
        for ext in ["pack", "idx", "rev", "mtimes"] {
            fs::write(pack_dir.join(format!("{dot_stem}.{ext}")), b"corrupt-temp").unwrap();
        }
        fs::write(pack_dir.join("tmp_pack_xyz"), b"legacy-temp").unwrap();

        let health = inspect_git_objects_health(&git_dir);
        assert_eq!(health.pack_count, 1);
        assert_eq!(health.pack_bytes, report.after.pack_bytes);

        cleanup_orphan_repack_temps(&git_dir);
        for ext in ["pack", "idx", "rev", "mtimes"] {
            assert!(!pack_dir.join(format!("{dot_stem}.{ext}")).exists());
        }
        assert!(!pack_dir.join("tmp_pack_xyz").exists());
        assert!(real_pack.exists());
    }

    #[tokio::test]
    async fn workspace_repack_decoupled_from_ws_lock_and_kills_process_tree_on_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let ws_root = dir.path().join("ws_root");
        let scratch_root = dir.path().join("scratch_root");
        let ws_id = "WS-GC-DECOUPLE";
        let repo_dir = ws_root.join("workspaces").join(ws_id);
        fs::create_dir_all(repo_dir.join(".git/objects")).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });
        let gc_lock = svc.gc_lock_for_workspace(ws_id).await;
        let gc_guard = gc_lock.write_owned().await;
        assert!(svc.lock_for_workspace(ws_id).await.try_lock_owned().is_ok());
        let skipped = svc
            .maybe_repack_workspace_repo_with_thresholds(
                ws_id,
                &repo_dir,
                GitRepackThresholds {
                    max_loose_bytes: 0,
                    max_loose_count: 1,
                    max_pack_count: 0,
                },
            )
            .await
            .unwrap();
        assert!(skipped.is_none());
        drop(gc_guard);

        let started = Instant::now();
        #[cfg(unix)]
        let (timeout_cmd, pid_file) = {
            let pf = dir.path().join("grandchild.pid");
            let mut c = Command::new("sh");
            c.args([
                "-c",
                &format!(
                    "sleep 30 & echo $! > '{0}.tmp' && mv '{0}.tmp' '{0}'; wait",
                    pf.display()
                ),
            ]);
            (c, Some(pf))
        };
        #[cfg(windows)]
        let timeout_cmd = {
            let mut c = Command::new("cmd");
            c.args(["/C", "ping -n 30 127.0.0.1"]);
            c
        };
        let timeout_res =
            run_workspace_repack_process_tree(timeout_cmd, Duration::from_millis(500), None).await;
        assert!(timeout_res.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
        #[cfg(unix)]
        if let Some(pf) = pid_file {
            let raw_pid = fs::read_to_string(&pf).unwrap();
            let pid = raw_pid.trim();
            assert!(!pid.is_empty(), "grandchild pid file must not be empty");
            let mut dead = false;
            for _ in 0..40 {
                let alive = std::process::Command::new("kill")
                    .args(["-0", pid])
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .status()
                    .map(|s| s.success())
                    .unwrap_or(false);
                if !alive {
                    dead = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(dead, "grandchild pid {pid} should be killed on timeout");
        }

        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        #[cfg(unix)]
        let cancel_cmd = {
            let mut c = Command::new("sh");
            c.args(["-c", "sleep 30"]);
            c
        };
        #[cfg(windows)]
        let cancel_cmd = {
            let mut c = Command::new("cmd");
            c.args(["/C", "ping -n 30 127.0.0.1"]);
            c
        };
        let cancel_started = Instant::now();
        let cancel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            let _ = cancel_tx.send(true);
        });
        let cancel_res =
            run_workspace_repack_process_tree(cancel_cmd, Duration::from_secs(15), Some(cancel_rx))
                .await;
        let _ = cancel_task.await;
        assert!(matches!(
            cancel_res,
            Ok(WorkspaceRepackExecOutcome::Cancelled)
        ));
        assert!(cancel_started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn activate_workspace_rev0_retry_adopts_existing_remote_epoch_branch_without_orphan_error()
     {
        let dir = tempfile::tempdir().unwrap();
        let ws_root = dir.path().join("ws_root");
        let scratch_root = dir.path().join("scratch_root");
        let bare_repo = dir.path().join("origin.git");
        let status = std::process::Command::new("git")
            .args(["init", "--bare", bare_repo.to_str().unwrap()])
            .status()
            .unwrap();
        assert!(status.success());

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            scratch_root: Some(scratch_root.to_string_lossy().to_string()),
            ..Default::default()
        });
        let req = ActivateWorkspaceRequest {
            workspace_id: "WS-RETRY-ORPHAN".to_string(),
            new_epoch: 1,
            instance_token: "tok-retry-orphan-1".to_string(),
            mode: MigrationMode::LiveCheckpoint,
            source_branch: None,
            checkout_sha: None,
            expected_context_revision: Some(0),
            expected_context_digest: None,
            scoped_git_token: None,
            resolved_resources: None,
            resolved_shared_context: None,
            initial_runtime_seq: 0,
            runtime_spec: taskflow_proto::WorkspaceRuntimeSpec {
                name: "Retry Orphan WS".to_string(),
                work_dir: None,
                common_goal: "retry activation".to_string(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_repo_url: bare_repo.to_string_lossy().to_string(),
                git_base_ref: "master".to_string(),
                disk_quota_mb: 256,
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                active_task: None,
                active_item: None,
                completed_task_refs: Default::default(),
                process_data_store: None,
                expected_data_branch: None,
                expected_data_sha: None,
                expected_data_repos: Vec::new(),
                default_acp_profile: None,
                default_acp_model: None,
                default_acp_thought_level: None,
                orchestrator_api_url: None,
                orchestrator_token: None,
                context_manifest: None,
                metadata_version: 1,
                governance_policy_revision: 0,
                effective_governance_policy: None,
            },
        };

        let first = svc.activate_workspace(&req).await.unwrap();
        assert!(!first.checked_out_sha.is_empty());

        // Retry with in-place existing workspace dir (simulates post-data-clone-failure retry).
        let second = svc.activate_workspace(&req).await.unwrap();
        assert_eq!(second.checked_out_sha, first.checked_out_sha);
        let ws_dir = svc.workspace_dir(&req.workspace_id, None);
        assert!(ws_dir.join(".taskflow/context.json").is_file());

        // Retry after removing local workspace dir (fresh clone path where origin/<branch> exists).
        fs::remove_dir_all(&ws_dir).unwrap();
        let third = svc.activate_workspace(&req).await.unwrap();
        assert_eq!(third.checked_out_sha, first.checked_out_sha);
        assert!(ws_dir.join(".taskflow/context.json").is_file());
    }

    #[test]
    fn git_auth_env_injects_ssh_batch_and_keepalive_and_probe_uses_short_timeout() {
        if std::env::var_os("GIT_SSH_COMMAND").is_some() {
            return;
        }
        let ssh_env =
            GitWorkspaceService::git_auth_env("git@github.com:muidea/magicEngine.git", None);
        let ssh_cmd = ssh_env
            .iter()
            .find(|(k, _)| *k == "GIT_SSH_COMMAND")
            .map(|(_, v)| v.as_str())
            .expect("expected GIT_SSH_COMMAND for SSH URL");
        assert!(ssh_cmd.contains("BatchMode=yes"));
        assert!(ssh_cmd.contains("ServerAliveInterval=30"));
        assert!(ssh_cmd.contains("ConnectTimeout=15"));

        let probe_env = GitWorkspaceService::git_remote_probe_auth_env(
            "git@github.com:muidea/magicEngine.git",
            None,
        );
        let probe_cmds: Vec<&str> = probe_env
            .iter()
            .filter(|(k, _)| *k == "GIT_SSH_COMMAND")
            .map(|(_, v)| v.as_str())
            .collect();
        assert_eq!(probe_cmds.len(), 1);
        assert!(probe_cmds[0].contains("ConnectTimeout=5"));

        assert!(
            !GitWorkspaceService::git_auth_env("https://github.com/muidea/repo.git", None)
                .iter()
                .any(|(k, _)| k == "GIT_SSH_COMMAND")
        );
        assert!(!GitWorkspaceService::is_ssh_git_url(r"C:\repos\magic.git"));
        assert!(GitWorkspaceService::is_ssh_git_url(
            "ssh://git@github.com:443/muidea/magic.git"
        ));
    }

    #[test]
    fn git_auth_env_shields_http_url_from_global_insteadof_and_skips_unsafe_urls() {
        let envs = GitWorkspaceService::git_auth_env(
            "https://github.com/muidea/magicOrm.git",
            Some("pat-test-1234"),
        );
        let lookup = |key: &str| -> Option<&str> {
            envs.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
        };
        assert_eq!(lookup("GIT_CONFIG_COUNT"), Some("5"));
        assert_eq!(lookup("GIT_CONFIG_KEY_0"), Some("http.extraheader"));
        assert_eq!(
            lookup("GIT_CONFIG_VALUE_0"),
            Some("Authorization: Bearer pat-test-1234")
        );
        assert_eq!(
            lookup("GIT_CONFIG_KEY_1"),
            Some("url.https://github.com/muidea/magicOrm.git.insteadOf")
        );
        assert_eq!(
            lookup("GIT_CONFIG_VALUE_1"),
            Some("https://github.com/muidea/magicOrm.git")
        );
        assert_eq!(
            lookup("GIT_CONFIG_KEY_2"),
            Some("url.https://github.com/muidea/magicOrm.git.pushInsteadOf")
        );
        assert_eq!(
            lookup("GIT_CONFIG_KEY_3"),
            Some("url.https://github.com/muidea/magicOrm.insteadOf")
        );
        assert_eq!(
            lookup("GIT_CONFIG_VALUE_3"),
            Some("https://github.com/muidea/magicOrm")
        );
        assert_eq!(
            lookup("GIT_CONFIG_KEY_4"),
            Some("url.https://github.com/muidea/magicOrm.pushInsteadOf")
        );

        // Unsafe or non-HTTP URLs must not emit insteadOf self-maps.
        assert!(
            GitWorkspaceService::git_config_instead_of_self_maps("https://github.com/").is_empty()
        );
        assert!(
            GitWorkspaceService::git_config_instead_of_self_maps(
                "https://user:pass@github.com/muidea/repo.git"
            )
            .is_empty()
        );
        assert!(
            GitWorkspaceService::git_config_instead_of_self_maps(
                "https://github.com/muidea/repo.git\n"
            )
            .is_empty()
        );
        assert!(
            GitWorkspaceService::git_config_instead_of_self_maps("git@github.com:muidea/repo.git")
                .is_empty()
        );
        // Root-level `/.git` stripped to empty path must not emit broken self-map.
        assert!(
            GitWorkspaceService::git_config_instead_of_self_maps("https://github.com/.git")
                .iter()
                .all(|(k, _)| k.contains("/.git."))
        );

        // Verify real offline git honors GIT_CONFIG_* self-map over global insteadOf/pushInsteadOf.
        let tmp = tempfile::tempdir().unwrap();
        let global_cfg = tmp.path().join("gitconfig");
        std::fs::write(
            &global_cfg,
            "[url \"git@github.com:\"]\n\tinsteadOf = https://github.com/\n\tpushInsteadOf = https://github.com/\n",
        )
        .unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        let init_status = std::process::Command::new("git")
            .current_dir(&repo)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", &global_cfg)
            .args(["init"])
            .status()
            .unwrap();
        assert!(init_status.success());
        let remote_status = std::process::Command::new("git")
            .current_dir(&repo)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", &global_cfg)
            .args([
                "remote",
                "add",
                "origin",
                "https://github.com/muidea/magicOrm.git",
            ])
            .status()
            .unwrap();
        assert!(remote_status.success());

        let unshielded = std::process::Command::new("git")
            .current_dir(&repo)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", &global_cfg)
            .args(["remote", "get-url", "origin"])
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&unshielded.stdout).trim(),
            "git@github.com:muidea/magicOrm.git"
        );

        let mut fetch_cmd = std::process::Command::new("git");
        fetch_cmd
            .current_dir(&repo)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", &global_cfg)
            .args(["remote", "get-url", "origin"]);
        for (k, v) in &envs {
            fetch_cmd.env(k, v);
        }
        let shielded_fetch = fetch_cmd.output().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&shielded_fetch.stdout).trim(),
            "https://github.com/muidea/magicOrm.git"
        );

        let mut push_cmd = std::process::Command::new("git");
        push_cmd
            .current_dir(&repo)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", &global_cfg)
            .args(["remote", "get-url", "--push", "origin"]);
        for (k, v) in &envs {
            push_cmd.env(k, v);
        }
        let shielded_push = push_cmd.output().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&shielded_push.stdout).trim(),
            "https://github.com/muidea/magicOrm.git"
        );
    }

    #[tokio::test]
    async fn git_proxy_env_helper_injects_and_respects_existing_and_loopback() {
        let mut envs = Vec::new();
        GitWorkspaceService::apply_resolved_git_proxy_env(
            &mut envs,
            "http://127.0.0.1:10809",
            false,
            false,
        );
        for key in ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"] {
            assert!(
                envs.iter()
                    .any(|(k, v)| k == key && v == "http://127.0.0.1:10809"),
                "missing {key} in {envs:?}"
            );
        }
        assert!(
            envs.iter()
                .any(|(k, v)| k == "NO_PROXY" && v == "127.0.0.1,localhost,::1")
        );
        assert!(
            envs.iter()
                .any(|(k, v)| k == "no_proxy" && v == "127.0.0.1,localhost,::1")
        );

        let mut proc_proxy_envs = Vec::new();
        GitWorkspaceService::apply_resolved_git_proxy_env(
            &mut proc_proxy_envs,
            "http://127.0.0.1:10809",
            true,
            false,
        );
        assert!(proc_proxy_envs.is_empty());

        let mut existing_proxy_envs =
            vec![("HTTPS_PROXY".to_string(), "http://custom:8080".into())];
        GitWorkspaceService::apply_resolved_git_proxy_env(
            &mut existing_proxy_envs,
            "http://127.0.0.1:10809",
            false,
            false,
        );
        assert_eq!(existing_proxy_envs.len(), 1);

        let mut existing_no_proxy_envs = vec![("NO_PROXY".to_string(), "corp.internal".into())];
        GitWorkspaceService::apply_resolved_git_proxy_env(
            &mut existing_no_proxy_envs,
            "http://127.0.0.1:10809",
            false,
            false,
        );
        assert!(
            existing_no_proxy_envs
                .iter()
                .any(|(k, v)| k == "HTTPS_PROXY" && v == "http://127.0.0.1:10809")
        );
        assert!(
            !existing_no_proxy_envs
                .iter()
                .any(|(k, v)| k == "NO_PROXY" && v == "127.0.0.1,localhost,::1")
        );

        let loopback =
            GitWorkspaceService::resolve_git_auth_env("http://127.0.0.1:19080/r.git", None).await;
        assert!(!loopback.iter().any(|(k, _)| {
            ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"]
                .iter()
                .any(|p| k.eq_ignore_ascii_case(p))
        }));
        let ssh =
            GitWorkspaceService::resolve_git_auth_env("git@github.com:muidea/repo.git", None).await;
        assert!(!ssh.iter().any(|(k, _)| {
            ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"]
                .iter()
                .any(|p| k.eq_ignore_ascii_case(p))
        }));
    }

    #[tokio::test]
    async fn git_clone_stall_timeout_kills_stalled_process_tree_and_allows_active_progress() {
        let tmp = tempfile::tempdir().unwrap();

        // Subtest A: stalling process triggers fast stall timeout and kills grandchild process tree.
        #[cfg(unix)]
        let (stall_cmd, pid_file, stall_timeout) = {
            let pid_file = tmp.path().join("clone_child.pid");
            let mut cmd = Command::new("sh");
            cmd.current_dir(tmp.path()).args([
                "-c",
                "sleep 30 & p=$!; echo \"$p\" > \"$1.tmp\" && mv \"$1.tmp\" \"$1\"; printf 'remote: Compressing objects: 100%% (10/10), done.\\r' >&2; wait \"$p\"",
                "sh",
                &pid_file.to_string_lossy(),
            ]);
            (cmd, pid_file, Duration::from_millis(400))
        };
        #[cfg(windows)]
        let (stall_cmd, stall_timeout) = {
            let mut cmd = Command::new("cmd");
            cmd.current_dir(tmp.path()).args([
                "/C",
                "echo remote: Compressing objects: 100% (10/10), done. 1>&2 & ping -n 30 127.0.0.1 >nul",
            ]);
            (cmd, Duration::from_millis(800))
        };

        let start = Instant::now();
        let err = run_git_clone_cmd_with_stall_timeout(
            stall_cmd,
            vec!["clone".into(), "--progress".into()],
            Duration::from_secs(10),
            stall_timeout,
        )
        .await
        .expect_err("stalled clone must fail early");
        assert!(
            start.elapsed() < Duration::from_secs(8),
            "stall timeout took too long: {:?}",
            start.elapsed()
        );
        let msg = err.to_string();
        assert!(msg.contains("stalled with no progress"), "msg={msg}");
        assert!(
            msg.contains("remote: Compressing objects: 100% (10/10), done."),
            "missing last progress in {msg}"
        );
        assert!(GitWorkspaceService::is_transient_git_remote_error(&err));

        #[cfg(unix)]
        {
            if let Ok(pid_raw) = std::fs::read_to_string(&pid_file) {
                let child_pid = pid_raw.trim().to_string();
                if !child_pid.is_empty() {
                    let mut alive = true;
                    for _ in 0..40 {
                        let status = std::process::Command::new("kill")
                            .args(["-0", &child_pid])
                            .stdout(std::process::Stdio::null())
                            .stderr(std::process::Stdio::null())
                            .status();
                        if !status.is_ok_and(|s| s.success()) {
                            alive = false;
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    assert!(
                        !alive,
                        "stalled clone grandchild pid {child_pid} survived kill"
                    );
                }
            }
        }

        // Subtest B: active progress beyond stall_timeout succeeds.
        #[cfg(unix)]
        let (active_cmd, active_stall_timeout) = {
            let mut cmd = Command::new("sh");
            cmd.current_dir(tmp.path()).args([
                "-c",
                "for i in 1 2 3 4 5; do printf 'Receiving objects: %d%%\\r' \"$((i*20))\" >&2; sleep 0.18; done; echo done-ok",
            ]);
            (cmd, Duration::from_millis(550))
        };
        #[cfg(windows)]
        let (active_cmd, active_stall_timeout) = {
            let mut cmd = Command::new("cmd");
            cmd.current_dir(tmp.path()).args([
                "/C",
                "echo Receiving objects: 1/4 1>&2 & ping -n 2 127.0.0.1 >nul & echo Receiving objects: 2/4 1>&2 & ping -n 2 127.0.0.1 >nul & echo Receiving objects: 3/4 1>&2 & ping -n 2 127.0.0.1 >nul & echo Receiving objects: 4/4 1>&2 & echo done-ok",
            ]);
            (cmd, Duration::from_millis(2200))
        };

        let active_start = Instant::now();
        let out = run_git_clone_cmd_with_stall_timeout(
            active_cmd,
            vec!["clone".into(), "--progress".into()],
            Duration::from_secs(15),
            active_stall_timeout,
        )
        .await
        .expect("active progress clone must succeed");
        assert!(out.contains("done-ok"), "out={out}");
        assert!(
            active_start.elapsed() >= active_stall_timeout,
            "active progress test finished too early ({:?} < {:?})",
            active_start.elapsed(),
            active_stall_timeout
        );

        // Subtest C: failure hints match SSH/HTTP/other cases cleanly.
        let ssh_hint = format_clone_failure_hint(
            "git@github.com:muidea/magicOrm.git",
            "git [\"clone\"] stalled with no progress for 60s",
        );
        assert!(ssh_hint.contains("url.*.insteadOf"));
        assert!(ssh_hint.contains("ProxyCommand"));
        let https_hint = format_clone_failure_hint(
            "https://github.com/muidea/magicOrm.git",
            "git [\"clone\"] timed out after 300s",
        );
        assert!(https_hint.contains("代理连通性"));
        assert!(https_hint.contains("~/.gitconfig"));
        let plain = format_clone_failure_hint("https://github.com/a/b.git", "permission denied");
        assert_eq!(plain, "permission denied");
    }

    #[tokio::test]
    async fn read_raw_remote_url_and_git_status_ignore_insteadof_rewrite() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .with_remote_status_cooldown(Duration::ZERO);

        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        svc.run_git(&repo, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&repo).await.unwrap();
        svc.run_git(
            &repo,
            &[],
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/muidea/magicOrm.git",
            ],
        )
        .await
        .unwrap();
        svc.run_git(
            &repo,
            &[],
            &[
                "config",
                "url.git@github.com:.insteadOf",
                "https://github.com/",
            ],
        )
        .await
        .unwrap();
        svc.run_git(
            &repo,
            &[],
            &[
                "config",
                "url.git@github.com:.pushInsteadOf",
                "https://github.com/",
            ],
        )
        .await
        .unwrap();
        std::fs::write(repo.join("README.md"), "init\n").unwrap();
        svc.run_git(&repo, &[], &["add", "README.md"])
            .await
            .unwrap();
        svc.run_git(&repo, &[], &["commit", "-m", "init"])
            .await
            .unwrap();

        // 1. Confirm direct `git remote get-url` is rewritten by insteadOf.
        let rewritten = svc
            .run_git(&repo, &[], &["remote", "get-url", "--", "origin"])
            .await
            .unwrap();
        assert_eq!(rewritten, "git@github.com:muidea/magicOrm.git");

        // 2. read_raw_remote_url returns the raw .git/config URL unaffected by insteadOf.
        assert_eq!(
            svc.read_raw_remote_url(&repo, "origin", Duration::from_secs(5))
                .await
                .as_deref(),
            Some("https://github.com/muidea/magicOrm.git")
        );

        // 3. Invalid, control-char, and missing remote names return None.
        assert!(
            svc.read_raw_remote_url(&repo, "", Duration::from_secs(5))
                .await
                .is_none()
        );
        assert!(
            svc.read_raw_remote_url(&repo, "origin\n", Duration::from_secs(5))
                .await
                .is_none()
        );
        assert!(
            svc.read_raw_remote_url(&repo, "missing", Duration::from_secs(5))
                .await
                .is_none()
        );

        // 4. ensure_git_origin preserves the raw HTTPS URL without spuriously rewriting it.
        svc.ensure_git_origin(&repo, "https://github.com/muidea/magicOrm.git")
            .await
            .unwrap();
        assert_eq!(
            svc.read_raw_remote_url(&repo, "origin", Duration::from_secs(5))
                .await
                .as_deref(),
            Some("https://github.com/muidea/magicOrm.git")
        );

        // 5. inspect_repo_git_status reports raw HTTPS remote_url so token & self-map stay intact.
        let status = svc
            .inspect_repo_git_status(
                &repo,
                &InspectRepoGitStatusOpts {
                    workspace_id: "WS-RAW-REMOTE".to_string(),
                    scope: GitRepoScope::Workspace,
                    refresh_remote: false,
                    force_refresh: false,
                    expected_branch: None,
                    fallback_base_ref: Some("master".to_string()),
                    git_repo_url_for_auth: Some("https://github.com/muidea/magicOrm.git".into()),
                    scoped_git_token: Some("pat-secret-123".to_string()),
                    include_diff_stat: false,
                    include_diff_patch: false,
                    base_sha: None,
                },
            )
            .await;
        assert_eq!(
            status.remote_url.as_deref(),
            Some("https://github.com/muidea/magicOrm.git")
        );
        assert!(should_attach_scoped_token(
            "origin",
            status.remote_url.as_deref(),
            Some("https://github.com/muidea/magicOrm.git"),
        ));
        let auth_env = GitWorkspaceService::git_auth_env(
            status.remote_url.as_deref().unwrap(),
            Some("pat-secret-123"),
        );
        assert!(
            auth_env
                .iter()
                .any(|(k, v)| k == "GIT_CONFIG_KEY_0" && v == "http.extraheader")
        );
        assert!(auth_env.iter().any(|(k, v)| {
            k.starts_with("GIT_CONFIG_KEY_")
                && v == "url.https://github.com/muidea/magicOrm.git.insteadOf"
        }));

        // 6. Verify the same property against an external GIT_CONFIG_GLOBAL file.
        let global_cfg = tmp.path().join("global-gitconfig");
        std::fs::write(
            &global_cfg,
            "[url \"git@github.com:\"]\n\tinsteadOf = https://github.com/\n\tpushInsteadOf = https://github.com/\n",
        )
        .unwrap();
        let repo2 = tmp.path().join("repo2");
        std::fs::create_dir_all(&repo2).unwrap();
        assert!(
            std::process::Command::new("git")
                .current_dir(&repo2)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", &global_cfg)
                .args(["init"])
                .status()
                .unwrap()
                .success()
        );
        assert!(
            std::process::Command::new("git")
                .current_dir(&repo2)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", &global_cfg)
                .args([
                    "remote",
                    "add",
                    "origin",
                    "https://github.com/muidea/magicOrm.git",
                ])
                .status()
                .unwrap()
                .success()
        );
        let cfg_raw = std::process::Command::new("git")
            .current_dir(&repo2)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", &global_cfg)
            .args(["config", "--get-all", "--", "remote.origin.url"])
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&cfg_raw.stdout).trim(),
            "https://github.com/muidea/magicOrm.git"
        );
        let get_url_rewritten = std::process::Command::new("git")
            .current_dir(&repo2)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", &global_cfg)
            .args(["remote", "get-url", "--", "origin"])
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&get_url_rewritten.stdout).trim(),
            "git@github.com:muidea/magicOrm.git"
        );
    }

    #[test]
    fn list_activating_workspace_ids_tracks_sorted_active_guards() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        });
        assert!(svc.list_activating_workspace_ids().is_empty());

        let map = svc.activating_workspaces();
        let g_b = crate::session_supervisor::ActivatingWorkspaceGuard::enter(&map, "WS-B");
        let g_a1 = crate::session_supervisor::ActivatingWorkspaceGuard::enter(&map, "WS-A");
        let g_a2 = crate::session_supervisor::ActivatingWorkspaceGuard::enter(&map, "WS-A");
        assert_eq!(
            svc.list_activating_workspace_ids(),
            vec!["WS-A".to_string(), "WS-B".to_string()]
        );

        drop(g_a1);
        assert_eq!(
            svc.list_activating_workspace_ids(),
            vec!["WS-A".to_string(), "WS-B".to_string()]
        );
        drop(g_a2);
        assert_eq!(
            svc.list_activating_workspace_ids(),
            vec!["WS-B".to_string()]
        );
        drop(g_b);
        assert!(svc.list_activating_workspace_ids().is_empty());
    }

    #[test]
    fn extract_ssh_git_host_and_ssh_effective_config_parser() {
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host("git@github.com:muidea/magicOrm.git")
                .as_deref(),
            Some("github.com")
        );
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host("ssh://git@ssh.github.com:443/muidea/r.git")
                .as_deref(),
            Some("ssh.github.com")
        );
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host("ssh://git@[::1]:2222/muidea/r.git")
                .as_deref(),
            Some("::1")
        );
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host("host-alias.internal:team/repo.git")
                .as_deref(),
            Some("host-alias.internal")
        );
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host("git@GitHub-Work:team/repo.git").as_deref(),
            Some("GitHub-Work")
        );
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host("ssh://git@GitLab-Corp:2222/team/repo.git")
                .as_deref(),
            Some("GitLab-Corp")
        );
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host("https://github.com/muidea/r.git"),
            None
        );
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host("-badhost:repo.git"),
            None
        );
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host("git@bad host:repo.git"),
            None
        );
        assert_eq!(
            GitWorkspaceService::extract_ssh_git_host(r"C:\repos\magic.git"),
            None
        );

        let plain = GitWorkspaceService::parse_ssh_effective_config(
            "host github.com\r\nhostname ssh.github.com\r\nport 443\r\nproxycommand none\r\nproxyjump none\r\n",
        )
        .unwrap();
        assert_eq!(
            plain,
            SshHostEffectiveConfig {
                hostname: "ssh.github.com".into(),
                has_custom_proxy: false,
            }
        );

        let with_cmd = GitWorkspaceService::parse_ssh_effective_config(
            "hostname github.com\nProxyCommand nc -x 127.0.0.1:1080 %h %p\n",
        )
        .unwrap();
        assert!(with_cmd.has_custom_proxy);

        let with_jump = GitWorkspaceService::parse_ssh_effective_config(
            "hostname internal.git\nProxyJump bastion.example.com\n",
        )
        .unwrap();
        assert!(with_jump.has_custom_proxy);

        assert!(GitWorkspaceService::parse_ssh_effective_config("port 22\n").is_none());
    }

    #[tokio::test]
    async fn probe_ssh_host_config_preserves_case_for_openssh_host_aliases() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg_path = normalize_workspace_path(tmp.path().join("ssh_config"));
        std::fs::write(
            &cfg_path,
            "Host GitHub-Work\n    HostName 10.0.0.5\n    ProxyJump bastion.internal\n",
        )
        .unwrap();

        let upper = GitWorkspaceService::run_ssh_probe_g("GitHub-Work", Some(&cfg_path)).await;
        #[cfg(unix)]
        assert!(
            upper.is_some(),
            "expected ssh -G -F to succeed for GitHub-Work on Unix"
        );
        if let Some(upper_cfg) = upper {
            assert_eq!(
                upper_cfg,
                SshHostEffectiveConfig {
                    hostname: "10.0.0.5".into(),
                    has_custom_proxy: true,
                }
            );
            let lower_cfg = GitWorkspaceService::run_ssh_probe_g("github-work", Some(&cfg_path))
                .await
                .expect("expected ssh -G -F to succeed for github-work");
            assert_eq!(
                lower_cfg,
                SshHostEffectiveConfig {
                    hostname: "github-work".into(),
                    has_custom_proxy: false,
                }
            );
        }
    }

    #[test]
    fn ssh_proxy_helper_path_and_env_injection_respects_safety_and_existing_proxy() {
        assert_eq!(
            GitWorkspaceService::normalize_ssh_proxy_helper_exe_str(
                "/usr/local/bin/taskflow-agent",
                false
            )
            .as_deref(),
            Some("/usr/local/bin/taskflow-agent")
        );
        assert_eq!(
            GitWorkspaceService::normalize_ssh_proxy_helper_exe_str(
                r"\\?\C:\Program Files\TaskFlow\taskflow-agent.exe",
                true
            )
            .as_deref(),
            Some("C:/Program Files/TaskFlow/taskflow-agent.exe")
        );
        assert_eq!(
            GitWorkspaceService::normalize_ssh_proxy_helper_exe_str(
                r"\\?\UNC\server\share\taskflow-agent.exe",
                true
            ),
            None
        );
        assert_eq!(
            GitWorkspaceService::normalize_ssh_proxy_helper_exe_str(
                "/tmp/deps/taskflow_agent_mods-deadbeef",
                false
            ),
            None
        );
        for unsafe_path in [
            "/opt/task'flow/taskflow-agent",
            "/opt/a\"b/taskflow-agent",
            "/opt/a$b/taskflow-agent",
            "/opt/a;b/taskflow-agent",
            "/opt/a&b/taskflow-agent",
            "/opt/a%b/taskflow-agent",
        ] {
            assert_eq!(
                GitWorkspaceService::normalize_ssh_proxy_helper_exe_str(unsafe_path, false),
                None,
                "must reject unsafe path: {unsafe_path}"
            );
        }

        let mut no_ssh_cmd = Vec::new();
        assert!(!GitWorkspaceService::apply_ssh_outbound_proxy_env(
            &mut no_ssh_cmd,
            "http://127.0.0.1:10809",
            "/usr/local/bin/taskflow-agent",
            false
        ));

        let mut bad_scheme = vec![(
            "GIT_SSH_COMMAND".to_string(),
            "ssh -o BatchMode=yes".to_string(),
        )];
        assert!(!GitWorkspaceService::apply_ssh_outbound_proxy_env(
            &mut bad_scheme,
            "https://proxy:8443",
            "/usr/local/bin/taskflow-agent",
            false
        ));

        let mut existing_pc = vec![(
            "GIT_SSH_COMMAND".to_string(),
            "ssh -o ProxyCommand=custom".to_string(),
        )];
        assert!(!GitWorkspaceService::apply_ssh_outbound_proxy_env(
            &mut existing_pc,
            "http://127.0.0.1:10809",
            "/usr/local/bin/taskflow-agent",
            false
        ));

        let mut envs = vec![(
            "GIT_SSH_COMMAND".to_string(),
            "ssh -o BatchMode=yes -o ConnectTimeout=15".to_string(),
        )];
        assert!(GitWorkspaceService::apply_ssh_outbound_proxy_env(
            &mut envs,
            "http://alice:pw123@127.0.0.1:10809",
            "/opt/taskflow/taskflow-agent",
            false
        ));
        let ssh_cmd = &envs.iter().find(|(k, _)| k == "GIT_SSH_COMMAND").unwrap().1;
        assert!(
            ssh_cmd.contains(
                "-o 'ProxyCommand=\"/opt/taskflow/taskflow-agent\" --ssh-proxy-connect %h %p'"
            ),
            "unexpected GIT_SSH_COMMAND: {ssh_cmd}"
        );
        assert!(
            !ssh_cmd.contains("pw123") && !ssh_cmd.contains("alice"),
            "proxy credentials must never appear in GIT_SSH_COMMAND: {ssh_cmd}"
        );
        assert_eq!(
            envs.iter()
                .find(|(k, _)| k == "TASKFLOW_SSH_PROXY_URL")
                .map(|(_, v)| v.as_str()),
            Some("http://alice:pw123@127.0.0.1:10809")
        );
        assert!(
            !envs
                .iter()
                .any(|(k, _)| k == "TASKFLOW_SSH_PROXY_CONNECT_TIMEOUT_SECS")
        );

        let mut probe_envs = vec![(
            "GIT_SSH_COMMAND".to_string(),
            "ssh -o BatchMode=yes -o ConnectTimeout=5".to_string(),
        )];
        assert!(GitWorkspaceService::apply_ssh_outbound_proxy_env(
            &mut probe_envs,
            "socks5h://127.0.0.1:1080",
            "/opt/taskflow/taskflow-agent",
            true
        ));
        assert_eq!(
            probe_envs
                .iter()
                .find(|(k, _)| k == "TASKFLOW_SSH_PROXY_CONNECT_TIMEOUT_SECS")
                .map(|(_, v)| v.as_str()),
            Some("4")
        );
    }

    #[tokio::test]
    async fn git_fetch_also_injects_progress_and_respects_stall_timeout() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        });
        let repo = tmp.path().join("fetch_repo");
        std::fs::create_dir_all(&repo).unwrap();
        svc.run_git(&repo, &[], &["init"]).await.unwrap();
        svc.run_git(
            &repo,
            &[],
            &[
                "remote",
                "add",
                "origin",
                "ssh://git@example.invalid/repo.git",
            ],
        )
        .await
        .unwrap();

        #[cfg(unix)]
        let stall_timeout = Duration::from_millis(400);
        #[cfg(windows)]
        let stall_timeout = Duration::from_millis(800);

        let auth = vec![(
            "GIT_SSH_COMMAND".to_string(),
            "sh -c 'if [ \"$1\" = \"-G\" ]; then exit 0; fi; echo remote: fetching >&2; sleep 30' _"
                .to_string(),
        )];
        let start = Instant::now();
        let err = svc
            .run_git_clone_with_stall_timeout(
                &repo,
                &auth,
                &["fetch", "origin"],
                Duration::from_secs(15),
                stall_timeout,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "git fetch stall did not stop early: {:?}",
            start.elapsed()
        );
        assert!(err.contains("\"fetch\", \"--progress\""), "err was: {err}");
        assert!(err.contains("stalled with no progress"), "err was: {err}");
        assert!(
            err.contains("last progress: remote: fetching"),
            "err was: {err}"
        );
    }

    #[tokio::test]
    async fn prefetch_partial_fetch_short_circuits_transient_stall_and_falls_back_on_unsupported() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        });
        let repo = tmp.path().join("prefetch_repo");
        std::fs::create_dir_all(&repo).unwrap();
        svc.run_git(&repo, &[], &["init", "--bare"]).await.unwrap();
        let repo_url = "git@github.com:muidea/magicOrm.git";
        svc.run_git(&repo, &[], &["remote", "add", "origin", repo_url])
            .await
            .unwrap();

        #[cfg(unix)]
        let stall_timeout = Duration::from_millis(400);
        #[cfg(windows)]
        let stall_timeout = Duration::from_millis(800);

        // Subcase A: transient stall on `--filter=blob:none` short-circuits immediately (1 fetch attempt).
        let counter_a = normalize_workspace_path(tmp.path().join("counter_a.txt"))
            .to_string_lossy()
            .replace('\\', "/");
        let auth_a = vec![(
            "GIT_SSH_COMMAND".to_string(),
            format!(
                "sh -c 'if [ \"$1\" = \"-G\" ]; then exit 0; fi; echo x >> \"{counter_a}\"; echo remote: partial >&2; sleep 30' _"
            ),
        )];
        let err_a = svc
            .fetch_with_partial_fallback(
                &repo,
                &auth_a,
                repo_url,
                "refs/heads/main:refs/heads/main",
                Duration::from_secs(15),
                stall_timeout,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(err_a.contains("--filter=blob:none"), "err_a: {err_a}");
        assert!(err_a.contains("\"--progress\""), "err_a: {err_a}");
        assert!(err_a.contains("stalled with no progress"), "err_a: {err_a}");
        assert!(err_a.contains("ProxyCommand"), "err_a: {err_a}");
        let count_a = std::fs::read_to_string(&counter_a)
            .unwrap_or_default()
            .lines()
            .count();
        assert_eq!(
            count_a, 1,
            "transient stall must not trigger fallback fetch"
        );

        // Subcase B: non-transient failure falls back to full fetch (2 fetch attempts).
        let counter_b = normalize_workspace_path(tmp.path().join("counter_b.txt"))
            .to_string_lossy()
            .replace('\\', "/");
        let auth_b = vec![(
            "GIT_SSH_COMMAND".to_string(),
            format!(
                "sh -c 'if [ \"$1\" = \"-G\" ]; then exit 0; fi; echo x >> \"{counter_b}\"; echo \"fatal: server does not support filter\" >&2; exit 128' _"
            ),
        )];
        let err_b = svc
            .fetch_with_partial_fallback(
                &repo,
                &auth_b,
                repo_url,
                "refs/heads/main:refs/heads/main",
                Duration::from_secs(15),
                stall_timeout,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err_b.contains("server does not support filter"),
            "err_b: {err_b}"
        );
        let count_b = std::fs::read_to_string(&counter_b)
            .unwrap_or_default()
            .lines()
            .count();
        assert_eq!(
            count_b, 2,
            "non-transient failure must fall back to full fetch"
        );
    }

    #[tokio::test]
    async fn checkpoint_push_surfaces_purged_ephemeral_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let seed = tmp.path().join("seed");
        let ws_root = tmp.path().join("wsroot");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&seed).unwrap();
        std::fs::create_dir_all(&ws_root).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare"]).await.unwrap();
        svc.run_git(&seed, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&seed).await.unwrap();
        std::fs::write(seed.join("README.md"), "# Seed\n").unwrap();
        svc.run_git(&seed, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed, &[], &["commit", "-m", "init"])
            .await
            .unwrap();
        svc.run_git(&seed, &[], &["branch", "-M", "ws/WS-PURGE/epoch-1"])
            .await
            .unwrap();
        svc.run_git(
            &seed,
            &[],
            &["remote", "add", "origin", &bare.to_string_lossy()],
        )
        .await
        .unwrap();
        svc.run_git(&seed, &[], &["push", "-u", "origin", "ws/WS-PURGE/epoch-1"])
            .await
            .unwrap();

        let ws_dir = ws_root.join("WS-PURGE");
        svc.run_git(
            &ws_root,
            &[],
            &[
                "clone",
                "--branch",
                "ws/WS-PURGE/epoch-1",
                &bare.to_string_lossy(),
                ws_dir.to_string_lossy().as_ref(),
            ],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&ws_dir).await.unwrap();
        std::fs::create_dir_all(ws_dir.join("scripts")).unwrap();
        std::fs::write(ws_dir.join("scripts/sync-data-vendors.sh"), "#!/bin/sh\n").unwrap();

        let policy = WorkspaceRetentionPolicy::GoalDeclaredFiles {
            allow_globs: vec!["docs/**".into(), "artifacts/**".into(), "*.md".into()],
            deny_globs: vec!["**/*.tmp".into()],
            max_file_size_bytes: None,
            total_max_bytes: None,
            max_file_count: None,
        };
        let out = svc
            .checkpoint_push_with_anchor(
                "WS-PURGE",
                &ws_dir,
                1,
                1,
                "purge paths test",
                &policy,
                None,
                None,
                None,
                None,
                CommitReason::IdleSuspend,
                &bare.to_string_lossy(),
                None,
            )
            .await
            .expect("checkpoint push should succeed");
        assert!(!ws_dir.join("scripts/sync-data-vendors.sh").exists());
        assert_eq!(out.purged_ephemeral_count, 1);
        assert_eq!(
            out.purged_ephemeral_paths,
            vec!["scripts/sync-data-vendors.sh"]
        );
        assert_eq!(
            out.workspace_stats["purged_ephemeral_paths"],
            json!(["scripts/sync-data-vendors.sh"])
        );
    }

    #[tokio::test]
    async fn checkpoint_push_reconcile_preserves_purged_ephemeral_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("remote.git");
        let seed = tmp.path().join("seed");
        let remote_writer = tmp.path().join("remote_writer");
        let ws_root = tmp.path().join("wsroot");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&seed).unwrap();
        std::fs::create_dir_all(&ws_root).unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: ws_root.to_string_lossy().to_string(),
            ..Default::default()
        });
        svc.run_git(&bare, &[], &["init", "--bare"]).await.unwrap();
        svc.run_git(&seed, &[], &["init"]).await.unwrap();
        svc.configure_git_repo_identity(&seed).await.unwrap();
        std::fs::write(seed.join("README.md"), "# Seed\n").unwrap();
        svc.run_git(&seed, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&seed, &[], &["commit", "-m", "init"])
            .await
            .unwrap();
        svc.run_git(&seed, &[], &["branch", "-M", "ws/WS-REC-PURGE/epoch-1"])
            .await
            .unwrap();
        svc.run_git(
            &seed,
            &[],
            &["remote", "add", "origin", &bare.to_string_lossy()],
        )
        .await
        .unwrap();
        svc.run_git(
            &seed,
            &[],
            &["push", "-u", "origin", "ws/WS-REC-PURGE/epoch-1"],
        )
        .await
        .unwrap();

        let ws_dir = ws_root.join("WS-REC-PURGE");
        svc.run_git(
            &ws_root,
            &[],
            &[
                "clone",
                "--branch",
                "ws/WS-REC-PURGE/epoch-1",
                &bare.to_string_lossy(),
                ws_dir.to_string_lossy().as_ref(),
            ],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&ws_dir).await.unwrap();

        // Advance remote branch so local push hits non-fast-forward and executes reconcile merge.
        svc.run_git(
            tmp.path(),
            &[],
            &[
                "clone",
                "--branch",
                "ws/WS-REC-PURGE/epoch-1",
                &bare.to_string_lossy(),
                remote_writer.to_string_lossy().as_ref(),
            ],
        )
        .await
        .unwrap();
        svc.configure_git_repo_identity(&remote_writer)
            .await
            .unwrap();
        std::fs::create_dir_all(remote_writer.join("docs")).unwrap();
        std::fs::write(remote_writer.join("docs/remote_note.md"), "# Remote\n").unwrap();
        svc.run_git(&remote_writer, &[], &["add", "-A"])
            .await
            .unwrap();
        svc.run_git(&remote_writer, &[], &["commit", "-m", "remote ahead"])
            .await
            .unwrap();
        svc.run_git(
            &remote_writer,
            &[],
            &["push", "origin", "ws/WS-REC-PURGE/epoch-1"],
        )
        .await
        .unwrap();

        // Place an unretained file locally that prepare_checkpoint_commit_with_anchors deletes before push/reconcile.
        std::fs::create_dir_all(ws_dir.join("scripts")).unwrap();
        std::fs::write(ws_dir.join("scripts/sync-data-vendors.sh"), "#!/bin/sh\n").unwrap();

        let policy = WorkspaceRetentionPolicy::GoalDeclaredFiles {
            allow_globs: vec!["docs/**".into(), "artifacts/**".into(), "*.md".into()],
            deny_globs: vec!["**/*.tmp".into()],
            max_file_size_bytes: None,
            total_max_bytes: None,
            max_file_count: None,
        };
        let out = svc
            .checkpoint_push_with_anchor(
                "WS-REC-PURGE",
                &ws_dir,
                1,
                1,
                "reconcile purge paths test",
                &policy,
                None,
                None,
                None,
                None,
                CommitReason::IdleSuspend,
                &bare.to_string_lossy(),
                None,
            )
            .await
            .expect("checkpoint push reconcile should succeed");
        assert!(!ws_dir.join("scripts/sync-data-vendors.sh").exists());
        assert!(ws_dir.join("docs/remote_note.md").exists());
        assert_eq!(out.purged_ephemeral_count, 1);
        assert_eq!(
            out.purged_ephemeral_paths,
            vec!["scripts/sync-data-vendors.sh"]
        );
        assert_eq!(out.workspace_stats["purged_ephemeral_count"], json!(1));
        assert_eq!(
            out.workspace_stats["purged_ephemeral_paths"],
            json!(["scripts/sync-data-vendors.sh"])
        );
    }

    #[tokio::test]
    async fn push_enforce_policy_manual_and_refresh_ahead_preserve_archive_warning() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().join("wsroot").to_string_lossy().to_string(),
            ..Default::default()
        });

        let bare_api = tmp.path().join("api.git");
        let seed_api = tmp.path().join("seed-api");
        let bare_lib = tmp.path().join("lib.git");
        let seed_lib = tmp.path().join("seed-lib");
        std::fs::create_dir_all(&bare_api).unwrap();
        std::fs::create_dir_all(&bare_lib).unwrap();
        svc.run_git(
            tmp.path(),
            &[],
            &["init", "--bare", bare_api.to_str().unwrap()],
        )
        .await
        .unwrap();
        svc.run_git(
            tmp.path(),
            &[],
            &["init", "--bare", bare_lib.to_str().unwrap()],
        )
        .await
        .unwrap();

        for (seed, bare, file) in [
            (&seed_api, &bare_api, "api.rs"),
            (&seed_lib, &bare_lib, "lib.rs"),
        ] {
            svc.run_git(
                tmp.path(),
                &[],
                &["init", "-b", "main", seed.to_str().unwrap()],
            )
            .await
            .unwrap();
            svc.run_git(seed, &[], &["config", "user.name", "Seed"])
                .await
                .unwrap();
            svc.run_git(seed, &[], &["config", "user.email", "seed@local"])
                .await
                .unwrap();
            std::fs::write(seed.join(file), "pub const V: u32 = 1;\n").unwrap();
            svc.run_git(seed, &[], &["add", "-A"]).await.unwrap();
            svc.run_git(seed, &[], &["commit", "-m", "init"])
                .await
                .unwrap();
            svc.run_git(
                seed,
                &[],
                &["push", bare.to_str().unwrap(), "HEAD:refs/heads/main"],
            )
            .await
            .unwrap();
        }

        let data_dir = svc
            .workspace_root()
            .join(".workdata")
            .join("WS-MANUAL-WARN");
        std::fs::create_dir_all(&data_dir).unwrap();
        let api_dir = data_dir.join("services/api");
        let lib_dir = data_dir.join("libs/lib");
        std::fs::create_dir_all(api_dir.parent().unwrap()).unwrap();
        std::fs::create_dir_all(lib_dir.parent().unwrap()).unwrap();
        svc.run_git(
            tmp.path(),
            &[],
            &[
                "clone",
                "-b",
                "main",
                bare_api.to_str().unwrap(),
                api_dir.to_str().unwrap(),
            ],
        )
        .await
        .unwrap();
        svc.run_git(
            tmp.path(),
            &[],
            &[
                "clone",
                "-b",
                "main",
                bare_lib.to_str().unwrap(),
                lib_dir.to_str().unwrap(),
            ],
        )
        .await
        .unwrap();

        // Local committed but unpushed change on ManualPushOnly repo `api` (dirty=0, ahead=1).
        svc.run_git(&api_dir, &[], &["config", "user.name", "Worker"])
            .await
            .unwrap();
        svc.run_git(&api_dir, &[], &["config", "user.email", "worker@local"])
            .await
            .unwrap();
        std::fs::write(api_dir.join("api.rs"), "pub const V: u32 = 2;\n").unwrap();
        svc.run_git(&api_dir, &[], &["add", "-A"]).await.unwrap();
        svc.run_git(&api_dir, &[], &["commit", "-m", "local unpushed"])
            .await
            .unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "api".into(),
                    mount_path: "services/api".into(),
                    git_repo_url: bare_api.to_string_lossy().to_string(),
                    base_ref: "main".into(),
                    role: DataRepoRole::Primary,
                    sync_policy: DataRepoSyncPolicy::ManualPushOnly,
                    enabled: true,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "lib".into(),
                    mount_path: "libs/lib".into(),
                    git_repo_url: bare_lib.to_string_lossy().to_string(),
                    base_ref: "main".into(),
                    role: DataRepoRole::Component,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    enabled: true,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        // 1. Enforced push skips ManualPushOnly and reports true ahead_count=1 without NO_CHANGES.
        let enforced_push = svc
            .push_data_repo_now(&PushDataRepoRequest {
                workspace_id: "WS-MANUAL-WARN".into(),
                work_dir: None,
                epoch: 1,
                instance_token: String::new(),
                process_data_store: pds.clone(),
                message: Some("enforced push".into()),
                repo_id: None,
                enforce_sync_policy: true,
            })
            .await
            .unwrap();
        assert_eq!(enforced_push.skipped_count, 1);
        assert_eq!(enforced_push.succeeded_count, 1);
        assert_eq!(enforced_push.failed_count, 0);
        let api_enforced = enforced_push
            .results
            .iter()
            .find(|r| r.repo_id == "api")
            .unwrap();
        assert_eq!(api_enforced.status, "SKIPPED_MANUAL_PUSH_ONLY");
        assert!(!api_enforced.pushed_changes);
        assert_eq!(api_enforced.dirty_count, 0);
        assert_eq!(api_enforced.ahead_count, 1);
        assert_eq!(api_enforced.behind_count, 0);
        assert_eq!(
            taskflow_proto::resolve_repo_op_archive_warning(Some("prev push failed"), api_enforced)
                .as_deref(),
            Some("prev push failed")
        );

        // 2. Refresh reports ALREADY_UP_TO_DATE with ahead_count=1 and preserves archive_warning.
        let refresh_resp = svc
            .refresh_data_repo_now(&RefreshDataRepoRequest {
                workspace_id: "WS-MANUAL-WARN".into(),
                work_dir: None,
                epoch: 1,
                instance_token: String::new(),
                process_data_store: pds.clone(),
                repo_id: Some("api".into()),
            })
            .await
            .unwrap();
        let api_refresh = refresh_resp
            .results
            .iter()
            .find(|r| r.repo_id == "api")
            .unwrap();
        assert_eq!(api_refresh.status, "ALREADY_UP_TO_DATE");
        assert_eq!(api_refresh.dirty_count, 0);
        assert_eq!(api_refresh.ahead_count, 1);
        assert_eq!(
            taskflow_proto::resolve_repo_op_archive_warning(Some("prev push failed"), api_refresh)
                .as_deref(),
            Some("prev push failed")
        );

        // 3. Explicit push (enforce_sync_policy=false) pushes api and clears archive_warning.
        let manual_push = svc
            .push_data_repo_now(&PushDataRepoRequest {
                workspace_id: "WS-MANUAL-WARN".into(),
                work_dir: None,
                epoch: 1,
                instance_token: String::new(),
                process_data_store: pds,
                message: Some("manual push".into()),
                repo_id: Some("api".into()),
                enforce_sync_policy: false,
            })
            .await
            .unwrap();
        let api_pushed = manual_push
            .results
            .iter()
            .find(|r| r.repo_id == "api")
            .unwrap();
        assert_eq!(api_pushed.status, "PUSHED");
        assert!(api_pushed.pushed_changes);
        assert_eq!(api_pushed.ahead_count, 0);
        assert_eq!(
            taskflow_proto::resolve_repo_op_archive_warning(Some("prev push failed"), api_pushed),
            None
        );
    }

    #[tokio::test]
    async fn sanitize_context_json_strips_reclaimed_and_stale_anchors() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_dir = tmp.path().join("ws-sanitize");
        tokio::fs::create_dir_all(ws_dir.join(".taskflow"))
            .await
            .unwrap();
        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        });
        let run = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&ws_dir)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run(&["init"]);
        run(&["config", "user.name", "TaskFlow Test"]);
        run(&["config", "user.email", "test@localhost"]);
        let init_ctx = WorkspaceContextFile {
            schema_version: "2.0".into(),
            workspace_id: "WS-SAN".into(),
            epoch: 1,
            context_revision: 1,
            common_goal: "goal".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            shared_facts: serde_json::json!({
                "reclaimed_subsessions": { "SUB-OLD": "2026-12-01T00:00:00Z" },
                "keep_key": "ok"
            }),
            completed_task_refs: BTreeMap::new(),
            active_execution: None,
            retained_files_hashes: BTreeMap::new(),
            process_data_anchor: None,
            process_data_anchors: vec![
                DataRepoAnchor {
                    repo_id: "active-repo".into(),
                    mount_path: "active-repo".into(),
                    git_repo_url: "https://example.local/active.git".into(),
                    branch: "master".into(),
                    head_sha: Some("11111111".into()),
                },
                DataRepoAnchor {
                    repo_id: "stale-repo".into(),
                    mount_path: "stale-repo".into(),
                    git_repo_url: "https://example.local/stale.git".into(),
                    branch: "master".into(),
                    head_sha: Some("22222222".into()),
                },
            ],
            updated_at: "2026-12-23T00:00:00Z".into(),
        };
        tokio::fs::write(
            ws_dir.join(".taskflow/context.json"),
            serde_json::to_vec_pretty(&init_ctx).unwrap(),
        )
        .await
        .unwrap();

        let keep = vec!["active-repo".to_string()];
        let _prepared = svc
            .prepare_checkpoint_commit_with_anchors_and_sanitize(
                "WS-SAN",
                &ws_dir,
                1,
                2,
                "goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                None,
                None,
                None,
                None,
                Vec::new(),
                CommitReason::ManualEdit,
                true,
                Some(&keep),
            )
            .await
            .unwrap();
        let after = GitWorkspaceService::read_context_file(&ws_dir)
            .await
            .unwrap();
        assert!(after.shared_facts.get("reclaimed_subsessions").is_none());
        assert_eq!(after.shared_facts["keep_key"], "ok");
        assert_eq!(after.process_data_anchors.len(), 1);
        assert_eq!(after.process_data_anchors[0].repo_id, "active-repo");
    }

    #[test]
    fn rust_trailing_cfg_test_prod_lines_handles_char_literals_and_fail_closed() {
        let src = r#"pub fn prod() -> usize {
    1
}

#[cfg(test)]
mod tests {
    #[test]
    fn char_literals() {
        let _a = '"';
        let _b = b'"';
        let _c = '{';
        let _d = '}';
        let _e = '\'';
        let _f = '\\';
        let _g = "a } b";
        assert_eq!(super::prod(), 1);
    }
}
"#;
        let start = GitWorkspaceService::compute_rust_trailing_cfg_test_start_line(src);
        assert_eq!(
            start,
            Some(5),
            "trailing #[cfg(test)] should start at line 5"
        );

        // Only test hunk changed -> 0 prod lines.
        let test_only_diff = "@@ -10 +10,2 @@\n-        let _a = '\"';\n+        let _a = '\"';\n+        let _x = 1;\n";
        assert_eq!(
            GitWorkspaceService::compute_rust_prod_changed_lines_from_u0_diff(
                test_only_diff,
                start,
                start.unwrap()
            ),
            Some(0)
        );

        // One prod hunk (2 lines) + one test hunk (3 lines) -> 2 prod lines.
        let mixed_diff = "@@ -2 +2 @@\n-    1\n+    2\n@@ -12 +12,2 @@\n-        let _c = '{';\n+        let _c = '}';\n+        let _z = 9;\n";
        assert_eq!(
            GitWorkspaceService::compute_rust_prod_changed_lines_from_u0_diff(
                mixed_diff,
                start,
                start.unwrap()
            ),
            Some(2)
        );

        // Trailing non-comment code after closing brace -> fail closed (None).
        let trailing_code = format!("{src}\npub fn after_tests() {{}}\n");
        assert_eq!(
            GitWorkspaceService::compute_rust_trailing_cfg_test_start_line(&trailing_code),
            None
        );

        // Multiple #[cfg(test)] blocks -> fail closed (None).
        let multi_cfg = "#[cfg(test)]\nfn h() {}\n#[cfg(test)]\nmod tests {}\n";
        assert_eq!(
            GitWorkspaceService::compute_rust_trailing_cfg_test_start_line(multi_cfg),
            None
        );
    }

    #[test]
    fn compact_session_jsonl_coalesces_adjacent_chunks_with_matching_key() {
        let tmp = tempfile::tempdir().unwrap();
        let jsonl_path = tmp.path().join("main.jsonl");
        let mk = |seq: u64,
                  turn_index: u32,
                  item_id: &str,
                  kind: taskflow_proto::SessionUpdateKind,
                  text: &str| SessionUpdateRecord {
            seq,
            workspace_id: "WS-COAL".into(),
            task_id: "TSK-1".into(),
            item_id: item_id.into(),
            session_key: "main".into(),
            turn_index,
            kind,
            payload: match kind {
                taskflow_proto::SessionUpdateKind::ToolCall => {
                    json!({"title": text, "status": "completed"})
                }
                _ => json!({"content": {"type": "text", "text": text}}),
            },
            timestamp: "2026-12-24T10:00:00Z".into(),
        };
        let recs = vec![
            mk(
                1,
                1,
                "ITM-1",
                taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                "He",
            ),
            mk(
                2,
                1,
                "ITM-1",
                taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                "llo ",
            ),
            mk(
                3,
                1,
                "ITM-1",
                taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                "world",
            ),
            // Different item_id -> must stay separate.
            mk(
                4,
                1,
                "ITM-2",
                taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                "Item2",
            ),
            // Interleaved tool call -> breaks coalescing.
            mk(
                5,
                1,
                "ITM-2",
                taskflow_proto::SessionUpdateKind::ToolCall,
                "cargo check",
            ),
            mk(
                6,
                1,
                "ITM-2",
                taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                "After",
            ),
            // Different turn_index -> must stay separate.
            mk(
                7,
                2,
                "ITM-2",
                taskflow_proto::SessionUpdateKind::AgentMessageChunk,
                "Turn2",
            ),
        ];
        let mut raw = String::new();
        for r in &recs {
            raw.push_str(&serde_json::to_string(r).unwrap());
            raw.push('\n');
        }
        std::fs::write(&jsonl_path, raw.as_bytes()).unwrap();

        let compacted = compact_session_jsonl_file_sync(&jsonl_path, 1, usize::MAX).unwrap();
        assert!(compacted.is_some());
        let out: Vec<SessionUpdateRecord> = std::fs::read_to_string(&jsonl_path)
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(
            out.len(),
            5,
            "expected 3 adjacent chunks merged into 1 (7 -> 5)"
        );
        assert_eq!(
            out[0].payload["content"]["text"].as_str(),
            Some("Hello world")
        );
        assert_eq!(out[1].item_id, "ITM-2");
        assert_eq!(out[2].kind, taskflow_proto::SessionUpdateKind::ToolCall);
        assert_eq!(out[3].payload["content"]["text"].as_str(), Some("After"));
        assert_eq!(out[4].turn_index, 2);
    }

    #[test]
    fn verify_workspace_paths_rejects_escape_and_symlinks() {
        let tmp = tempfile::tempdir().unwrap();
        let work_root = tmp.path().join("work");
        let data_root = tmp.path().join("data");
        let outside_dir = tmp.path().join("outside");
        std::fs::create_dir_all(&work_root).unwrap();
        std::fs::create_dir_all(&data_root).unwrap();
        std::fs::create_dir_all(&outside_dir).unwrap();
        std::fs::write(outside_dir.join("secret.txt"), "top-secret").unwrap();

        let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
            workspace_root: work_root.to_string_lossy().to_string(),
            data_roots: vec![DataRootConfig {
                path: data_root.to_string_lossy().to_string(),
                priority: 100,
                tags: Vec::new(),
                min_free_mb: 0,
            }],
            ..Default::default()
        });
        let ws_id = "WS-VERIFY-PATHS";
        let ws_dir = svc.workspace_dir(ws_id, None);
        let data_dir = GitWorkspaceService::data_dir_in_root(&data_root, ws_id, None).unwrap();

        std::fs::create_dir_all(ws_dir.join("artifacts")).unwrap();
        std::fs::create_dir_all(ws_dir.join(".taskflow")).unwrap();
        std::fs::write(ws_dir.join("artifacts/spec.md"), "# spec\n").unwrap();
        std::fs::write(ws_dir.join(".taskflow/state.json"), "{}").unwrap();
        std::fs::write(
            ws_dir.join(".taskflow/data_repos.json"),
            r#"{"repos":[{"repo_id":"magicwebsite","mount_path":"magicwebsite"}]}"#,
        )
        .unwrap();

        std::fs::create_dir_all(data_dir.join("magicwebsite/src/content/docs")).unwrap();
        std::fs::write(
            data_dir.join("magicwebsite/src/content/docs/guide.md"),
            "# guide\n",
        )
        .unwrap();
        std::fs::create_dir_all(data_dir.join("crates/foo")).unwrap();
        std::fs::create_dir_all(data_dir.join(".git")).unwrap();
        std::fs::write(data_dir.join(".git/HEAD"), "ref: refs/heads/master\n").unwrap();

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(
                outside_dir.join("secret.txt"),
                ws_dir.join("artifacts/sym_escape.md"),
            )
            .unwrap();
            std::os::unix::fs::symlink(&outside_dir, data_dir.join("sym_dir_escape")).unwrap();
        }

        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut items = vec![
            taskflow_proto::AgentVerifyPathItem {
                path: "artifacts/spec.md".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            },
            taskflow_proto::AgentVerifyPathItem {
                path: "magicwebsite/src/content/docs/guide.md".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            },
            taskflow_proto::AgentVerifyPathItem {
                path: "crates/foo".into(),
                kind: taskflow_proto::AgentVerifyPathKind::FileOrDir,
            },
            taskflow_proto::AgentVerifyPathItem {
                path: "crates/foo".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            },
            taskflow_proto::AgentVerifyPathItem {
                path: "../secret.txt".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            },
            taskflow_proto::AgentVerifyPathItem {
                path: "/etc/passwd".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            },
            taskflow_proto::AgentVerifyPathItem {
                path: ".git/HEAD".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            },
            taskflow_proto::AgentVerifyPathItem {
                path: ".taskflow/state.json".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            },
            taskflow_proto::AgentVerifyPathItem {
                path: "foo\0bar".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            },
            taskflow_proto::AgentVerifyPathItem {
                path: "missing.md".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            },
        ];
        #[cfg(unix)]
        {
            items.push(taskflow_proto::AgentVerifyPathItem {
                path: "artifacts/sym_escape.md".into(),
                kind: taskflow_proto::AgentVerifyPathKind::File,
            });
            items.push(taskflow_proto::AgentVerifyPathItem {
                path: "sym_dir_escape".into(),
                kind: taskflow_proto::AgentVerifyPathKind::FileOrDir,
            });
        }

        let resp = svc.verify_workspace_paths(ws_id, None, &items).unwrap();
        assert_eq!(resp.results.len(), items.len());

        assert!(resp.results[0].exists);
        assert!(!resp.results[0].is_dir);
        assert_eq!(resp.results[0].scope.as_deref(), Some("workspace"));

        assert!(resp.results[1].exists);
        assert!(!resp.results[1].is_dir);
        assert_eq!(resp.results[1].scope.as_deref(), Some("data"));
        assert_eq!(resp.results[1].repo_id.as_deref(), Some("magicwebsite"));

        assert!(resp.results[2].exists && resp.results[2].is_dir);
        assert!(!resp.results[3].exists);

        for res in resp.results.iter().take(10).skip(4) {
            assert!(
                !res.exists,
                "adversarial path '{}' must be rejected",
                res.path
            );
        }
        #[cfg(unix)]
        {
            assert!(!resp.results[10].exists);
            assert_eq!(resp.results[10].reason.as_deref(), Some("symlink rejected"));
            assert!(!resp.results[11].exists);
            assert_eq!(resp.results[11].reason.as_deref(), Some("symlink rejected"));
        }
    }
}
