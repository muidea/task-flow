use axum::{
    body::Bytes,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flate2::{
    Compression, Decompress, FlushDecompress, Status as FlateStatus,
    read::{MultiGzDecoder, ZlibDecoder},
    write::ZlibEncoder,
};
use modorch::{prelude::*, *};
use serde::Deserialize;
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs,
    io::{BufReader, Read, Seek, SeekFrom, Write},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU16, Ordering},
    },
    time::{Duration, Instant},
};
use taskflow_proto::{
    CommitReason, ContextFileEntry, ExportGitRefs, TaskFlowError, TaskFlowResult,
    WorkspaceContextFile, WorkspaceFileEntry, WorkspaceFileZone, WorkspaceGitHistoryMode,
    WorkspaceRetentionPolicy, WorkspaceSeedFile, classify_workspace_file_zone,
    normalize_and_validate_dir_path, normalize_and_validate_editable_workspace_path,
    normalize_and_validate_seed_path, reject_reserved_dir_as_file_path, validate_seed_files_batch,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, OwnedRwLockReadGuard, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

const ZERO_OID: &str = "0000000000000000000000000000000000000000";
const MAX_SCOPED_GIT_TOKENS: usize = 4096;
const MAX_PACKED_OBJECT_BYTES: usize = 512 * 1024 * 1024;
const MAX_PACK_DELTA_DEPTH: usize = 128;
const BUILTIN_GIT_AUTO_REPACK_LOOSE_BYTES: u64 = 128 * 1024 * 1024;
const BUILTIN_GIT_AUTO_REPACK_LOOSE_COUNT: usize = 2000;
const BUILTIN_GIT_AUTO_REPACK_PACK_COUNT: usize = 8;
const BUILTIN_GIT_AUTO_REPACK_COOLDOWN: Duration = Duration::from_secs(300);
const BUILTIN_GIT_AUTO_REPACK_MAX_COOLDOWN: Duration = Duration::from_secs(3600);
const BUILTIN_GIT_AUTO_REPACK_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltinGitTreeBlobEntry {
    pub path: String,
    pub mode: String,
    pub oid: String,
    pub size_bytes: u64,
}

impl BuiltinGitTreeBlobEntry {
    pub fn is_symlink(&self) -> bool {
        self.mode == "120000"
    }

    pub fn is_regular_file(&self) -> bool {
        matches!(self.mode.as_str(), "100644" | "100755")
    }
}

#[derive(Debug, Clone)]
pub struct OrphanBranchHeadCandidate {
    pub git_branch: String,
    pub commit_sha: String,
    pub context_revision: i64,
    pub context_digest_sha256: String,
    pub commit_reason: CommitReason,
    pub commits_ahead: u32,
    pub commit_timestamp_unix: Option<i64>,
}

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
            BUILTIN_GIT_AUTO_REPACK_MAX_COOLDOWN
        } else if productive {
            BUILTIN_GIT_AUTO_REPACK_COOLDOWN
        } else {
            state
                .get(key)
                .map(|prev| {
                    prev.cooldown
                        .saturating_mul(2)
                        .min(BUILTIN_GIT_AUTO_REPACK_MAX_COOLDOWN)
                })
                .unwrap_or_else(|| {
                    BUILTIN_GIT_AUTO_REPACK_COOLDOWN
                        .saturating_mul(2)
                        .min(BUILTIN_GIT_AUTO_REPACK_MAX_COOLDOWN)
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

enum RepackExecOutcome {
    Completed,
    GitNotFound,
    Cancelled,
}

async fn send_repack_sigkill_group(pid: u32) {
    #[cfg(unix)]
    {
        if pid <= 1 {
            return;
        }
        let pgid = format!("-{pid}");
        let _ = tokio::process::Command::new("kill")
            .args(["-s", "KILL", "--", &pgid])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output()
            .await;
    }
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let _ = tokio::process::Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .output()
            .await;
    }
}

#[cfg(windows)]
struct RepackJobObjectGuard {
    handle: isize,
}

#[cfg(windows)]
impl RepackJobObjectGuard {
    fn attach_pid(pid: u32) -> Option<Self> {
        use std::ffi::c_void;
        use std::ptr::null;

        #[allow(dead_code)]
        #[repr(C)]
        struct IoCounters {
            read_operation_count: u64,
            write_operation_count: u64,
            other_operation_count: u64,
            read_transfer_count: u64,
            write_transfer_count: u64,
            other_transfer_count: u64,
        }

        #[allow(dead_code)]
        #[repr(C)]
        struct BasicLimitInfo {
            per_process_user_time_limit: i64,
            per_job_user_time_limit: i64,
            limit_flags: u32,
            minimum_working_set_size: usize,
            maximum_working_set_size: usize,
            active_process_limit: u32,
            affinity: usize,
            priority_class: u32,
            scheduling_class: u32,
        }

        #[allow(dead_code)]
        #[repr(C)]
        struct ExtendedLimitInfo {
            basic_limit_information: BasicLimitInfo,
            io_info: IoCounters,
            process_memory_limit: usize,
            job_memory_limit: usize,
            peak_process_memory_used: usize,
            peak_job_memory_used: usize,
        }

        const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: i32 = 9;
        const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
        const PROCESS_SET_QUOTA: u32 = 0x0100;
        const PROCESS_TERMINATE: u32 = 0x0001;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CreateJobObjectW(security_attrs: *const c_void, name: *const u16) -> isize;
            fn SetInformationJobObject(
                job: isize,
                info_class: i32,
                info: *const c_void,
                info_len: u32,
            ) -> i32;
            fn AssignProcessToJobObject(job: isize, process: isize) -> i32;
            fn OpenProcess(access: u32, inherit: i32, pid: u32) -> isize;
            fn CloseHandle(handle: isize) -> i32;
        }

        unsafe {
            let job = CreateJobObjectW(null(), null());
            if job == 0 {
                return None;
            }
            let mut info: ExtendedLimitInfo = std::mem::zeroed();
            info.basic_limit_information.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            let ok_info = SetInformationJobObject(
                job,
                JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
                (&raw const info).cast::<c_void>(),
                std::mem::size_of::<ExtendedLimitInfo>() as u32,
            );
            if ok_info == 0 {
                let _ = CloseHandle(job);
                return None;
            }
            let proc_h = OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, 0, pid);
            if proc_h == 0 {
                let _ = CloseHandle(job);
                return None;
            }
            let assigned = AssignProcessToJobObject(job, proc_h);
            let _ = CloseHandle(proc_h);
            if assigned == 0 {
                let _ = CloseHandle(job);
                return None;
            }
            Some(Self { handle: job })
        }
    }
}

#[cfg(windows)]
impl Drop for RepackJobObjectGuard {
    fn drop(&mut self) {
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CloseHandle(handle: isize) -> i32;
        }
        unsafe {
            let _ = CloseHandle(self.handle);
        }
    }
}

async fn run_repack_process_tree(
    mut cmd: tokio::process::Command,
    timeout: Duration,
    mut cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
) -> TaskFlowResult<RepackExecOutcome> {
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

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(RepackExecOutcome::GitNotFound);
        }
        Err(e) => {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "spawn git repack failed: {e}"
            )));
        }
    };
    let pid_opt = child.id();
    #[cfg(windows)]
    let mut job_guard = pid_opt.and_then(RepackJobObjectGuard::attach_pid);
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
                Ok(RepackExecOutcome::Completed)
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
                send_repack_sigkill_group(pid).await;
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
                send_repack_sigkill_group(pid).await;
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
            let _ = collect_stderr(stderr_task).await;
            Ok(RepackExecOutcome::Cancelled)
        }
    }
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
            max_loose_bytes: BUILTIN_GIT_AUTO_REPACK_LOOSE_BYTES,
            max_loose_count: BUILTIN_GIT_AUTO_REPACK_LOOSE_COUNT,
            max_pack_count: BUILTIN_GIT_AUTO_REPACK_PACK_COUNT,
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

fn is_transient_fs_sharing_error(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::PermissionDenied
        || matches!(err.raw_os_error(), Some(32) | Some(5))
}

fn atomic_rename_with_retry(src: &Path, dst: &Path) -> std::io::Result<()> {
    const BACKOFFS_MS: [u64; 4] = [10, 25, 50, 100];
    let mut attempt = 0usize;
    loop {
        match fs::rename(src, dst) {
            Ok(()) => return Ok(()),
            Err(err) if is_transient_fs_sharing_error(&err) && attempt < BACKOFFS_MS.len() => {
                std::thread::sleep(std::time::Duration::from_millis(BACKOFFS_MS[attempt]));
                attempt += 1;
            }
            Err(err) => {
                let _ = fs::remove_file(src);
                return Err(err);
            }
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct BuiltinGitConfig {
    #[serde(default = "default_repos_dir")]
    pub repos_dir: String,
    #[serde(default = "default_keep_recent_epochs")]
    pub keep_recent_epochs: usize,
    #[serde(default = "default_token_ttl_secs")]
    pub default_token_ttl_secs: u64,
    #[serde(default = "default_max_pack_size_bytes")]
    pub max_pack_size_bytes: usize,
}

fn default_repos_dir() -> String {
    "./data/git-repos".to_string()
}

fn default_keep_recent_epochs() -> usize {
    2
}

fn default_token_ttl_secs() -> u64 {
    3600
}

fn default_max_pack_size_bytes() -> usize {
    256 * 1024 * 1024
}

impl Default for BuiltinGitConfig {
    fn default() -> Self {
        Self {
            repos_dir: default_repos_dir(),
            keep_recent_epochs: default_keep_recent_epochs(),
            default_token_ttl_secs: default_token_ttl_secs(),
            max_pack_size_bytes: default_max_pack_size_bytes(),
        }
    }
}

pub fn builtin_git_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::initiator("builtin-git"));
    desc.execution = ExecutionPolicy::Concurrent {
        max_in_flight: NonZeroUsize::new(64).expect("non-zero"),
    };
    desc.failure = FailurePolicy::FailFast;
    desc
}

pub struct BuiltinGitFactory;

impl InitiatorFactory for BuiltinGitFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        builtin_git_descriptor()
    }

    fn validate_config(&self, config: &ComponentConfig) -> FrameworkResult<()> {
        if config.is_null() {
            return Ok(());
        }
        let parsed: BuiltinGitConfig = serde_json::from_value(config.clone()).map_err(|e| {
            FrameworkError::InvalidConfig(format!("invalid builtin-git config: {e}"))
        })?;
        if parsed.repos_dir.trim().is_empty() {
            return Err(FrameworkError::InvalidConfig(
                "repos_dir cannot be empty".into(),
            ));
        }
        Ok(())
    }

    fn create(&self, config: &ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
        let cfg = if config.is_null() {
            BuiltinGitConfig::default()
        } else {
            serde_json::from_value(config.clone()).map_err(|e| {
                FrameworkError::InvalidConfig(format!("invalid builtin-git config: {e}"))
            })?
        };
        Ok(Box::new(BuiltinGitInitiator {
            config: cfg,
            service: None,
        }))
    }
}

pub struct BuiltinGitInitiator {
    config: BuiltinGitConfig,
    service: Option<Arc<BuiltinGitService>>,
}

#[async_trait]
impl Lifecycle for BuiltinGitInitiator {
    async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
        let svc = BuiltinGitService::new(self.config.clone())
            .map_err(|e| FrameworkError::InvalidConfig(e.to_string()))?;
        self.service = Some(Arc::new(svc));
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        self.service.take();
        Ok(())
    }
}

impl Initiator for BuiltinGitInitiator {
    fn descriptor(&self) -> ComponentDescriptor {
        builtin_git_descriptor()
    }

    fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
        let svc = self.service.as_ref().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("builtin-git service not initialized".into())
        })?;
        publisher.publish("builtin-git", svc.clone())
    }
}

enum CommitFileEntry {
    ExistingOid(String),
    NewBytes(Vec<u8>),
}

struct ControlCommitBase {
    effective_parent: Option<String>,
    files: BTreeMap<String, CommitFileEntry>,
    modes: BTreeMap<String, &'static str>,
}

#[derive(Debug, Clone)]
pub struct ControlContextCommitOutput {
    pub git_branch: String,
    pub commit_sha: String,
    pub context_digest_sha256: String,
    pub context_revision: i64,
    pub parent_commit_sha: Option<String>,
    pub pruned_delivery_count: usize,
    pub no_op: bool,
}

#[derive(Debug, Clone, Default)]
struct ContextJsonSanitizeSpec {
    prune_recent_delivery_keys: Vec<String>,
    rebuild_t2_memory: bool,
    keep_active_repo_ids: Option<Vec<String>>,
    prune_reclaimed_subsessions: bool,
}

#[derive(Debug, Clone)]
pub struct ScopedGitToken {
    pub token: String,
    pub workspace_id: String,
    pub node_id: String,
    pub epoch: i64,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GitObjKind {
    Commit,
    Tree,
    Blob,
    Tag,
}

impl GitObjKind {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Commit => "commit",
            Self::Tree => "tree",
            Self::Blob => "blob",
            Self::Tag => "tag",
        }
    }

    fn pack_type_id(&self) -> u8 {
        match self {
            Self::Commit => 1,
            Self::Tree => 2,
            Self::Blob => 3,
            Self::Tag => 4,
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "commit" => Some(Self::Commit),
            "tree" => Some(Self::Tree),
            "blob" => Some(Self::Blob),
            "tag" => Some(Self::Tag),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum WorkspaceFileOp {
    Upsert {
        path: String,
        content: String,
        base_sha256: Option<String>,
    },
    UpsertBytes {
        path: String,
        content: Vec<u8>,
    },
    Mkdir {
        path: String,
    },
    Rename {
        from_path: String,
        to_path: String,
    },
    Delete {
        path: String,
        recursive: bool,
    },
    CreateIfMissing {
        path: String,
        content: String,
    },
    PurgeEphemeralSession {
        session_key: String,
    },
    PruneOldSessionArchives {
        keep_latest_per_session: usize,
    },
    SanitizeContextJson {
        prune_recent_delivery_keys: Vec<String>,
        rebuild_t2_memory: bool,
        keep_active_repo_ids: Option<Vec<String>>,
        prune_reclaimed_subsessions: bool,
    },
}

const MAX_OID_SHA256_CACHE_ENTRIES: usize = 8192;

#[derive(Default)]
struct BoundedSha256Cache {
    map: HashMap<String, String>,
    order: VecDeque<String>,
    max_entries: usize,
}

impl BoundedSha256Cache {
    fn new(max_entries: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            max_entries: max_entries.max(1),
        }
    }

    fn get(&self, oid: &str) -> Option<&String> {
        self.map.get(oid)
    }

    fn insert(&mut self, oid: String, sha: String) {
        if self.map.contains_key(&oid) {
            return;
        }
        while self.order.len() >= self.max_entries {
            if let Some(evicted) = self.order.pop_front() {
                self.map.remove(&evicted);
            }
        }
        self.order.push_back(oid.clone());
        self.map.insert(oid, sha);
    }
}

pub struct BuiltinGitService {
    config: BuiltinGitConfig,
    repos_dir: PathBuf,
    locks: Arc<Mutex<HashMap<String, Arc<RwLock<()>>>>>,
    repo_gc_locks: Arc<Mutex<HashMap<String, Arc<RwLock<()>>>>>,
    tokens: RwLock<HashMap<String, ScopedGitToken>>,
    oid_sha256_cache: Arc<std::sync::Mutex<BoundedSha256Cache>>,
    repack_state: Arc<std::sync::Mutex<HashMap<String, RepackCooldownState>>>,
    repack_inflight: Arc<std::sync::Mutex<HashSet<String>>>,
    repack_cancels: Arc<std::sync::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>>,
    default_http_port: AtomicU16,
}

impl BuiltinGitService {
    pub fn new(config: BuiltinGitConfig) -> TaskFlowResult<Self> {
        let repos_dir = PathBuf::from(&config.repos_dir);
        fs::create_dir_all(&repos_dir).map_err(|e| {
            TaskFlowError::Internal(format!("create builtin-git repos dir failed: {e}"))
        })?;
        Ok(Self {
            config,
            repos_dir,
            locks: Arc::new(Mutex::new(HashMap::new())),
            repo_gc_locks: Arc::new(Mutex::new(HashMap::new())),
            tokens: RwLock::new(HashMap::new()),
            oid_sha256_cache: Arc::new(std::sync::Mutex::new(BoundedSha256Cache::new(
                MAX_OID_SHA256_CACHE_ENTRIES,
            ))),
            repack_state: Arc::new(std::sync::Mutex::new(HashMap::new())),
            repack_inflight: Arc::new(std::sync::Mutex::new(HashSet::new())),
            repack_cancels: Arc::new(std::sync::Mutex::new(HashMap::new())),
            default_http_port: AtomicU16::new(8080),
        })
    }

    pub fn repos_dir(&self) -> &Path {
        &self.repos_dir
    }

    pub fn set_default_http_port(&self, port: u16) {
        if port > 0 {
            self.default_http_port.store(port, Ordering::SeqCst);
        }
    }

    pub fn resolve_git_repo_url(
        &self,
        workspace_id: &str,
        configured_advertise_url: Option<&str>,
    ) -> String {
        let clean_ws = Self::validate_workspace_id(workspace_id).unwrap_or(workspace_id);
        let base = if let Some(url) = configured_advertise_url
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            url.trim_end_matches('/').to_string()
        } else {
            let port = self.default_http_port.load(Ordering::SeqCst);
            format!("http://127.0.0.1:{port}")
        };
        format!("{base}/git/{clean_ws}.git")
    }

    async fn workspace_lock(&self, workspace_id: &str) -> Arc<RwLock<()>> {
        let mut map = self.locks.lock().await;
        Arc::clone(
            map.entry(workspace_id.to_string())
                .or_insert_with(|| Arc::new(RwLock::new(()))),
        )
    }

    async fn repo_gc_lock(&self, workspace_id: &str) -> Arc<RwLock<()>> {
        let mut map = self.repo_gc_locks.lock().await;
        Arc::clone(
            map.entry(workspace_id.to_string())
                .or_insert_with(|| Arc::new(RwLock::new(()))),
        )
    }

    fn cancel_inflight_repack(&self, workspace_id: &str) {
        if let Ok(map) = self.repack_cancels.lock()
            && let Some(tx) = map.get(workspace_id)
        {
            let _ = tx.send(true);
        }
    }

    fn validate_workspace_id(workspace_id: &str) -> TaskFlowResult<&str> {
        let clean = workspace_id.strip_suffix(".git").unwrap_or(workspace_id);
        if clean.is_empty() || clean.contains('/') || clean.contains('\\') || clean.contains("..") {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid workspace git repository id '{workspace_id}'"
            )));
        }
        Ok(clean)
    }

    fn repo_path(&self, workspace_id: &str) -> TaskFlowResult<PathBuf> {
        let clean = Self::validate_workspace_id(workspace_id)?;
        Ok(self.repos_dir.join(format!("{clean}.git")))
    }

    fn normalize_default_branch(branch: &str) -> String {
        let trimmed = branch.trim().trim_start_matches("refs/heads/");
        if trimmed.is_empty()
            || trimmed.starts_with('/')
            || trimmed.ends_with('/')
            || trimmed.starts_with('-')
            || trimmed.contains("..")
            || trimmed.contains('\\')
            || trimmed.contains('\0')
            || trimmed.chars().any(char::is_whitespace)
        {
            "master".to_string()
        } else {
            trimmed.to_string()
        }
    }

    pub async fn ensure_repo(&self, workspace_id: &str) -> TaskFlowResult<PathBuf> {
        self.ensure_repo_with_branch(workspace_id, "master").await
    }

    pub async fn ensure_repo_with_branch(
        &self,
        workspace_id: &str,
        default_branch: &str,
    ) -> TaskFlowResult<PathBuf> {
        let clean = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_branch = Self::normalize_default_branch(default_branch);
        let ws_lock = self.workspace_lock(&clean).await;
        let _guard = ws_lock.write_owned().await;
        let repo = self.repo_path(&clean)?;
        let repo_ret = repo.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            Self::init_bare_repo_on_disk_with_branch(&repo, &clean_branch)
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("ensure_repo task failed: {e}")))??;
        Ok(repo_ret)
    }

    pub async fn delete_repo(&self, workspace_id: &str) -> TaskFlowResult<()> {
        let clean = Self::validate_workspace_id(workspace_id)?.to_string();
        self.revoke_workspace_tokens(&clean).await;
        // Strict lock order: ws_lock -> cancel inflight repack -> repo_gc_lock
        let ws_lock = self.workspace_lock(&clean).await;
        let _ws_guard = ws_lock.write_owned().await;
        self.cancel_inflight_repack(&clean);
        let gc_lock = self.repo_gc_lock(&clean).await;
        let _gc_guard = gc_lock.write_owned().await;
        let repo = self.repo_path(&clean)?;
        let clean_for_state = clean.clone();
        tokio::task::spawn_blocking(move || {
            let _ws_guard = _ws_guard;
            let _gc_guard = _gc_guard;
            if repo.exists() {
                fs::remove_dir_all(&repo).map_err(|e| {
                    TaskFlowError::Internal(format!("remove bare repo {clean} failed: {e}"))
                })?;
            }
            Ok::<_, TaskFlowError>(())
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("delete_repo task failed: {e}")))??;
        if let Ok(mut state) = self.repack_state.lock() {
            state.remove(&clean_for_state);
        }
        Ok(())
    }

    fn bare_repo_initialized(repo: &Path) -> bool {
        repo.join("HEAD").is_file()
            && repo.join("config").is_file()
            && repo.join("objects").is_dir()
            && repo.join("refs").join("heads").is_dir()
            && repo.join("refs").join("tags").is_dir()
    }

    fn write_file_atomic_if_missing(dst: &Path, content: &[u8]) -> std::io::Result<()> {
        if dst.exists() {
            return Ok(());
        }
        let parent = dst.parent().unwrap_or_else(|| Path::new("."));
        let name = dst.file_name().and_then(|s| s.to_str()).unwrap_or("file");
        let tmp = parent.join(format!(".{name}.tmp-{}", Uuid::new_v4().simple()));
        fs::write(&tmp, content)?;
        atomic_rename_with_retry(&tmp, dst)
    }

    fn init_bare_repo_on_disk(repo: &Path) -> TaskFlowResult<()> {
        Self::init_bare_repo_on_disk_with_branch(repo, "master")
    }

    fn init_bare_repo_on_disk_with_branch(repo: &Path, default_branch: &str) -> TaskFlowResult<()> {
        let clean_branch = Self::normalize_default_branch(default_branch);
        fs::create_dir_all(repo.join("objects"))
            .map_err(|e| TaskFlowError::Internal(format!("create objects dir: {e}")))?;
        fs::create_dir_all(repo.join("refs").join("heads"))
            .map_err(|e| TaskFlowError::Internal(format!("create refs/heads dir: {e}")))?;
        fs::create_dir_all(repo.join("refs").join("tags"))
            .map_err(|e| TaskFlowError::Internal(format!("create refs/tags dir: {e}")))?;
        let head = repo.join("HEAD");
        let head_content = format!("ref: refs/heads/{clean_branch}\n");
        Self::write_file_atomic_if_missing(&head, head_content.as_bytes())
            .map_err(|e| TaskFlowError::Internal(format!("write HEAD: {e}")))?;
        let config_path = repo.join("config");
        Self::write_file_atomic_if_missing(
            &config_path,
            b"[core]\n\trepositoryformatversion = 0\n\tfilemode = false\n\tbare = true\n",
        )
        .map_err(|e| TaskFlowError::Internal(format!("write config: {e}")))?;
        Ok(())
    }

    async fn acquire_initialized_read_guard(
        &self,
        clean_ws: &str,
        repo: &Path,
    ) -> TaskFlowResult<OwnedRwLockReadGuard<()>> {
        let ws_lock = self.workspace_lock(clean_ws).await;
        let guard = ws_lock.clone().read_owned().await;
        if Self::bare_repo_initialized(repo) {
            return Ok(guard);
        }
        drop(guard);
        let write_guard = ws_lock.clone().write_owned().await;
        let repo_for_init = repo.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let _wg = write_guard;
            Self::init_bare_repo_on_disk(&repo_for_init)
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("init bare repo task failed: {e}")))??;
        Ok(ws_lock.read_owned().await)
    }

    // -------------------------------------------------------------------------
    // Scoped Git Token Management
    // -------------------------------------------------------------------------

    pub async fn issue_scoped_token(
        &self,
        workspace_id: &str,
        node_id: &str,
        epoch: i64,
        ttl_secs: Option<u64>,
    ) -> String {
        let clean_ws = Self::validate_workspace_id(workspace_id)
            .unwrap_or(workspace_id)
            .to_string();
        let token = format!("gitok_{}", Uuid::new_v4().simple());
        let ttl = ttl_secs
            .unwrap_or(self.config.default_token_ttl_secs)
            .max(30);
        let expires_at = Utc::now() + ChronoDuration::seconds(ttl as i64);

        let mut guard = self.tokens.write().await;
        let now = Utc::now();
        guard.retain(|_, v| v.expires_at > now);
        while guard.len() >= MAX_SCOPED_GIT_TOKENS {
            let oldest_key = guard
                .iter()
                .min_by_key(|(_, v)| v.expires_at)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest_key {
                guard.remove(&k);
            } else {
                break;
            }
        }
        guard.insert(
            token.clone(),
            ScopedGitToken {
                token: token.clone(),
                workspace_id: clean_ws,
                node_id: node_id.to_string(),
                epoch,
                expires_at,
            },
        );
        token
    }

    pub async fn verify_token(
        &self,
        workspace_id: &str,
        headers: &HeaderMap,
    ) -> TaskFlowResult<ScopedGitToken> {
        self.verify_token_for_node(workspace_id, headers, None)
            .await
    }

    pub async fn verify_token_for_node(
        &self,
        workspace_id: &str,
        headers: &HeaderMap,
        expected_node_id: Option<&str>,
    ) -> TaskFlowResult<ScopedGitToken> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?;
        let raw_auth = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                TaskFlowError::Unauthorized("missing Authorization header for builtin-git".into())
            })?;

        let candidate = extract_auth_token(raw_auth).ok_or_else(|| {
            TaskFlowError::Unauthorized("invalid Authorization scheme for builtin-git".into())
        })?;

        let guard = self.tokens.read().await;
        let matched = guard
            .values()
            .find(|entry| crate::constant_time_eq(entry.token.as_bytes(), candidate.as_bytes()));
        let entry = matched.ok_or_else(|| {
            TaskFlowError::Unauthorized("unknown or revoked builtin-git token".into())
        })?;

        if entry.workspace_id != clean_ws {
            return Err(TaskFlowError::Unauthorized(format!(
                "git token scoped to {} cannot access {}",
                entry.workspace_id, clean_ws
            )));
        }
        if entry.expires_at <= Utc::now() {
            return Err(TaskFlowError::Unauthorized(
                "expired builtin-git token".into(),
            ));
        }
        if let Some(expected) = expected_node_id.map(str::trim).filter(|s| !s.is_empty())
            && !entry.node_id.is_empty()
            && entry.node_id != "recovery"
            && entry.node_id != expected
        {
            return Err(TaskFlowError::Unauthorized(format!(
                "git token scoped to node '{}' cannot be used by node '{expected}'",
                entry.node_id
            )));
        }
        Ok(entry.clone())
    }

    pub async fn revoke_workspace_tokens(&self, workspace_id: &str) {
        let clean_ws = Self::validate_workspace_id(workspace_id).unwrap_or(workspace_id);
        let mut guard = self.tokens.write().await;
        guard.retain(|_, v| v.workspace_id != clean_ws);
    }

    pub async fn revoke_epoch_below(&self, workspace_id: &str, min_epoch: i64) {
        let clean_ws = Self::validate_workspace_id(workspace_id).unwrap_or(workspace_id);
        let mut guard = self.tokens.write().await;
        guard.retain(|_, v| !(v.workspace_id == clean_ws && v.epoch < min_epoch));
    }

    fn clone_for_repack(&self) -> BuiltinGitRepackHandle {
        BuiltinGitRepackHandle {
            repos_dir: self.repos_dir.clone(),
            locks: Arc::clone(&self.locks),
            repo_gc_locks: Arc::clone(&self.repo_gc_locks),
            repack_state: Arc::clone(&self.repack_state),
            repack_inflight: Arc::clone(&self.repack_inflight),
            repack_cancels: Arc::clone(&self.repack_cancels),
        }
    }

    pub async fn maybe_repack_repo_with_thresholds(
        &self,
        workspace_id: &str,
        thresholds: GitRepackThresholds,
    ) -> TaskFlowResult<Option<GitRepackReport>> {
        self.clone_for_repack()
            .maybe_repack_repo_with_thresholds(workspace_id, thresholds)
            .await
    }

    pub async fn inspect_repo_objects_health(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<GitObjectsHealth> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let repo = self.repo_path(&clean_ws)?;
        if !repo.join("objects").is_dir() {
            return Ok(GitObjectsHealth::default());
        }
        tokio::task::spawn_blocking(move || inspect_git_objects_health(&repo))
            .await
            .map_err(|e| TaskFlowError::Internal(format!("inspect git objects failed: {e}")))
    }

    /// Runs `git gc --prune=now` on the BuiltinGit bare repository under strict lock ordering:
    /// `ws_lock` -> `cancel_inflight_repack` -> `repo_gc_lock`. Returns `(before_bytes, after_bytes)`.
    pub async fn compact_repo_now(&self, workspace_id: &str) -> TaskFlowResult<(u64, u64)> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _ws_guard = ws_lock.write_owned().await;
        self.cancel_inflight_repack(&clean_ws);
        let gc_lock = self.repo_gc_lock(&clean_ws).await;
        let _gc_guard = gc_lock.write_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        if !repo.join("objects").is_dir() {
            return Ok((0, 0));
        }
        let repo_before = repo.clone();
        let before_health =
            tokio::task::spawn_blocking(move || inspect_git_objects_health(&repo_before))
                .await
                .map_err(|e| TaskFlowError::Internal(format!("inspect git objects failed: {e}")))?;
        let before = before_health
            .loose_bytes
            .saturating_add(before_health.pack_bytes);

        let mut gc_cmd = tokio::process::Command::new("git");
        gc_cmd
            .current_dir(&repo)
            .args([
                "-c",
                "safe.directory=*",
                "-c",
                "gc.auto=0",
                "-c",
                "gc.packRefs=false",
                "-c",
                "pack.threads=1",
                "-c",
                "pack.windowMemory=256m",
                "gc",
                "--prune=now",
            ])
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GCM_INTERACTIVE", "never")
            .env("GIT_ASKPASS", "");
        match run_repack_process_tree(gc_cmd, BUILTIN_GIT_AUTO_REPACK_TIMEOUT, None).await {
            Ok(RepackExecOutcome::Completed) => {
                let repo_after = repo;
                let after_health =
                    tokio::task::spawn_blocking(move || inspect_git_objects_health(&repo_after))
                        .await
                        .map_err(|e| {
                            TaskFlowError::Internal(format!("inspect git objects failed: {e}"))
                        })?;
                let after = after_health
                    .loose_bytes
                    .saturating_add(after_health.pack_bytes);
                Ok((before, after))
            }
            Ok(RepackExecOutcome::GitNotFound) => Err(TaskFlowError::Internal(
                "native git binary unavailable for builtin-git gc".into(),
            )),
            Ok(RepackExecOutcome::Cancelled) => {
                cleanup_orphan_repack_temps(&repo);
                Err(TaskFlowError::Conflict(
                    "builtin-git gc was cancelled by repository lifecycle operation".into(),
                ))
            }
            Err(err) => {
                cleanup_orphan_repack_temps(&repo);
                Err(err)
            }
        }
    }

    /// Returns `true` if `commit_oid` exists and has at least one `parent ` header line.
    /// Returns `Ok(false)` when the bare repo does not exist yet or when `commit_oid` is a root commit.
    pub async fn commit_has_parents(
        &self,
        workspace_id: &str,
        commit_oid: &str,
    ) -> TaskFlowResult<bool> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let oid = commit_oid.trim().to_string();
        if oid.len() != 40 || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(false);
        }
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _ws_guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        if !repo.join("objects").is_dir() {
            return Ok(false);
        }
        tokio::task::spawn_blocking(move || {
            let _ws_guard = _ws_guard;
            let (kind, data) =
                Self::read_object_with_depth(&repo, &oid, MAX_PACKED_OBJECT_BYTES, 0)?;
            if kind != GitObjKind::Commit {
                return Ok(false);
            }
            let text = String::from_utf8_lossy(&data);
            for line in text.lines() {
                if line.is_empty() {
                    break;
                }
                if line.starts_with("parent ") {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("commit_has_parents task failed: {e}")))?
    }

    /// Creates an orphan root snapshot commit on `branch` preserving 100% of files & modes at
    /// `expected_head_oid` (strict CAS). Does NOT delete old refs or run `git gc` yet so the
    /// caller can safely roll back via `rollback_branch_ref_if_matches` if SQLite commit fails.
    #[allow(clippy::too_many_arguments)]
    pub async fn squash_branch_history_to_root_snapshot(
        &self,
        workspace_id: &str,
        branch: &str,
        expected_head_oid: &str,
        epoch: i64,
        new_context_revision: i64,
        common_goal: &str,
        retention_policy: &WorkspaceRetentionPolicy,
        commit_message: &str,
    ) -> TaskFlowResult<ControlContextCommitOutput> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_branch = Self::validate_target_branch(branch)?.to_string();
        let expected_oid = expected_head_oid.trim().to_string();
        if expected_oid.len() != 40 || !expected_oid.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TaskFlowError::InvalidRequest(
                "expected_head_oid must be a 40-char hex hash".into(),
            ));
        }

        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _ws_guard = ws_lock.write_owned().await;
        self.cancel_inflight_repack(&clean_ws);
        let gc_lock = self.repo_gc_lock(&clean_ws).await;
        let _gc_guard = gc_lock.write_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let common_goal = common_goal.to_string();
        let retention_policy = retention_policy.clone();
        let commit_message = commit_message.to_string();

        tokio::task::spawn_blocking(move || {
            let _ws_guard = _ws_guard;
            let _gc_guard = _gc_guard;
            Self::init_bare_repo_on_disk(&repo)?;
            let ControlCommitBase {
                effective_parent,
                mut files,
                mut modes,
            } = Self::resolve_control_commit_parent_and_tree(
                &repo,
                &clean_branch,
                Some(&expected_oid),
            )?;

            let existing_ctx: Option<WorkspaceContextFile> = files
                .get(".taskflow/context.json")
                .and_then(|e| Self::read_commit_entry_bytes(&repo, e).ok())
                .and_then(|b| serde_json::from_slice(&b).ok());
            let updated_ctx = WorkspaceContextFile {
                schema_version: "2.0".to_string(),
                workspace_id: clean_ws.clone(),
                epoch,
                context_revision: new_context_revision,
                common_goal,
                retention_policy,
                shared_facts: existing_ctx
                    .as_ref()
                    .map(|c| c.shared_facts.clone())
                    .unwrap_or_else(|| serde_json::json!({})),
                completed_task_refs: existing_ctx
                    .as_ref()
                    .map(|c| c.completed_task_refs.clone())
                    .unwrap_or_default(),
                active_execution: existing_ctx
                    .as_ref()
                    .and_then(|c| c.active_execution.clone()),
                retained_files_hashes: existing_ctx
                    .as_ref()
                    .map(|c| c.retained_files_hashes.clone())
                    .unwrap_or_default(),
                process_data_anchor: existing_ctx
                    .as_ref()
                    .and_then(|c| c.process_data_anchor.clone()),
                process_data_anchors: existing_ctx
                    .as_ref()
                    .map(|c| c.process_data_anchors.clone())
                    .unwrap_or_default(),
                updated_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            };
            let ctx_bytes = serde_json::to_vec_pretty(&updated_ctx).map_err(|e| {
                TaskFlowError::Internal(format!("serialize .taskflow/context.json: {e}"))
            })?;
            files.insert(
                ".taskflow/context.json".to_string(),
                CommitFileEntry::NewBytes(ctx_bytes),
            );
            modes.insert(".taskflow/context.json".to_string(), "100644");

            let context_digest_sha256 = Self::compute_context_digest_from_entries(&repo, &files)?;
            let file_refs: BTreeMap<&str, &CommitFileEntry> =
                files.iter().map(|(k, v)| (k.as_str(), v)).collect();
            let mode_refs: BTreeMap<&str, &'static str> =
                modes.iter().map(|(k, &v)| (k.as_str(), v)).collect();
            let root_tree_oid = Self::write_tree_map(&repo, &file_refs, &mode_refs)?;

            let ts = Utc::now().timestamp();
            let commit_payload = format!(
                "tree {root_tree_oid}\n\
                 author TaskFlow Control <taskflow-control@localhost> {ts} +0000\n\
                 committer TaskFlow Control <taskflow-control@localhost> {ts} +0000\n\n\
                 {}\n",
                commit_message.trim()
            );
            let commit_sha =
                Self::write_loose_object(&repo, GitObjKind::Commit, commit_payload.as_bytes())?;

            let refname = format!("refs/heads/{clean_branch}");
            let ref_path = repo.join("refs").join("heads").join(&clean_branch);
            if let Some(parent_dir) = ref_path.parent() {
                fs::create_dir_all(parent_dir)
                    .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            }
            let tmp_ref = ref_path.with_extension(format!("tmp-{}", Uuid::new_v4().simple()));
            if let Err(e) = fs::write(&tmp_ref, format!("{commit_sha}\n")) {
                let _ = fs::remove_file(&tmp_ref);
                return Err(TaskFlowError::Internal(e.to_string()));
            }
            atomic_rename_with_retry(&tmp_ref, &ref_path)
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let _ = fs::write(repo.join("HEAD"), format!("ref: {refname}\n"));

            Ok(ControlContextCommitOutput {
                git_branch: clean_branch,
                commit_sha,
                context_digest_sha256,
                context_revision: new_context_revision,
                parent_commit_sha: effective_parent,
                pruned_delivery_count: 0,
                no_op: false,
            })
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!(
                "squash_branch_history_to_root_snapshot failed: {e}"
            ))
        })?
    }

    /// Deletes every ref other than `refs/heads/{active_branch}`, clears bare-repo `logs/`,
    /// and runs `git gc --prune=now` under strict lock ordering. Call ONLY after SQLite commit!
    pub async fn prune_non_active_refs_and_compact_repo(
        &self,
        workspace_id: &str,
        active_branch: &str,
    ) -> TaskFlowResult<(u64, u64)> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_branch = Self::validate_target_branch(active_branch)?.to_string();
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _ws_guard = ws_lock.write_owned().await;
        self.cancel_inflight_repack(&clean_ws);
        let gc_lock = self.repo_gc_lock(&clean_ws).await;
        let _gc_guard = gc_lock.write_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        if !repo.join("objects").is_dir() {
            return Ok((0, 0));
        }

        let repo_before = repo.clone();
        let keep_ref = format!("refs/heads/{clean_branch}");
        let keep_ref_task = keep_ref.clone();
        let (before, active_oid) =
            tokio::task::spawn_blocking(move || -> TaskFlowResult<(u64, Option<String>)> {
                let before_health = inspect_git_objects_health(&repo_before);
                let before_bytes = before_health
                    .loose_bytes
                    .saturating_add(before_health.pack_bytes);
                let active_oid = Self::read_ref_oid_including_packed(&repo_before, &keep_ref_task)?;
                let out = std::process::Command::new("git")
                    .current_dir(&repo_before)
                    .args([
                        "-c",
                        "safe.directory=*",
                        "for-each-ref",
                        "--format=%(refname)",
                    ])
                    .env("GIT_TERMINAL_PROMPT", "0")
                    .env("GCM_INTERACTIVE", "never")
                    .env("GIT_ASKPASS", "")
                    .output()
                    .map_err(|e| {
                        TaskFlowError::Internal(format!("git for-each-ref failed: {e}"))
                    })?;
                if !out.status.success() {
                    return Err(TaskFlowError::Internal(format!(
                        "git for-each-ref failed: {}",
                        String::from_utf8_lossy(&out.stderr).trim()
                    )));
                }
                for r in String::from_utf8_lossy(&out.stdout)
                    .lines()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && *s != keep_ref_task.as_str())
                {
                    let del = std::process::Command::new("git")
                        .current_dir(&repo_before)
                        .args([
                            "-c",
                            "safe.directory=*",
                            "update-ref",
                            "--no-deref",
                            "-d",
                            r,
                        ])
                        .env("GIT_TERMINAL_PROMPT", "0")
                        .env("GCM_INTERACTIVE", "never")
                        .env("GIT_ASKPASS", "")
                        .output();
                    if let Ok(d) = del
                        && !d.status.success()
                    {
                        tracing::warn!(
                            ref_name = %r,
                            stderr = %String::from_utf8_lossy(&d.stderr).trim(),
                            "failed deleting non-active bare repo ref during squash compaction"
                        );
                    }
                }
                if let Some(ref oid) = active_oid {
                    Self::ensure_loose_ref_file(&repo_before, &keep_ref_task, oid)?;
                }
                let packed_refs = repo_before.join("packed-refs");
                if packed_refs.is_file() {
                    fs::remove_file(&packed_refs).map_err(|e| {
                        TaskFlowError::Internal(format!("remove stale packed-refs: {e}"))
                    })?;
                }
                let logs_dir = repo_before.join("logs");
                if logs_dir.exists() {
                    let _ = fs::remove_dir_all(&logs_dir);
                }
                let _ = fs::write(repo_before.join("HEAD"), format!("ref: {keep_ref_task}\n"));
                Ok((before_bytes, active_oid))
            })
            .await
            .map_err(|e| {
                TaskFlowError::Internal(format!("prune_non_active_refs task failed: {e}"))
            })??;

        let mut gc_cmd = tokio::process::Command::new("git");
        gc_cmd
            .current_dir(&repo)
            .args([
                "-c",
                "safe.directory=*",
                "-c",
                "gc.auto=0",
                "-c",
                "gc.packRefs=false",
                "-c",
                "pack.threads=1",
                "-c",
                "pack.windowMemory=256m",
                "gc",
                "--prune=now",
            ])
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GCM_INTERACTIVE", "never")
            .env("GIT_ASKPASS", "");
        match run_repack_process_tree(gc_cmd, BUILTIN_GIT_AUTO_REPACK_TIMEOUT, None).await {
            Ok(RepackExecOutcome::Completed) => {
                let repo_after = repo;
                let after = tokio::task::spawn_blocking(move || -> TaskFlowResult<u64> {
                    if let Some(ref oid) = active_oid {
                        let ref_path = repo_after.join(&keep_ref);
                        if !ref_path.is_file() {
                            Self::ensure_loose_ref_file(&repo_after, &keep_ref, oid)?;
                        }
                    }
                    let after_health = inspect_git_objects_health(&repo_after);
                    Ok(after_health
                        .loose_bytes
                        .saturating_add(after_health.pack_bytes))
                })
                .await
                .map_err(|e| {
                    TaskFlowError::Internal(format!("inspect git objects failed: {e}"))
                })??;
                Ok((before, after))
            }
            Ok(RepackExecOutcome::GitNotFound) => Err(TaskFlowError::Internal(
                "native git binary unavailable for builtin-git gc".into(),
            )),
            Ok(RepackExecOutcome::Cancelled) => {
                cleanup_orphan_repack_temps(&repo);
                Err(TaskFlowError::Conflict(
                    "builtin-git gc was cancelled by repository lifecycle operation".into(),
                ))
            }
            Err(err) => {
                cleanup_orphan_repack_temps(&repo);
                Err(err)
            }
        }
    }

    async fn run_native_repack(
        repo: &Path,
        consolidate_all_packs: bool,
        timeout: Duration,
        cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> TaskFlowResult<RepackExecOutcome> {
        let mut repack_cmd = tokio::process::Command::new("git");
        repack_cmd.current_dir(repo).args([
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
        let outcome = run_repack_process_tree(repack_cmd, timeout, cancel_rx).await?;
        if matches!(outcome, RepackExecOutcome::GitNotFound) {
            tracing::debug!("native git unavailable; skipping builtin-git auto-repack");
        }
        Ok(outcome)
    }

    fn schedule_repo_repack_if_needed(&self, workspace_id: &str) {
        let Ok(clean_ws) = Self::validate_workspace_id(workspace_id).map(str::to_string) else {
            return;
        };
        if let Ok(state) = self.repack_state.lock()
            && state
                .get(&clean_ws)
                .is_some_and(|entry| entry.last_attempt.elapsed() < entry.cooldown)
        {
            return;
        }
        let inserted = self
            .repack_inflight
            .lock()
            .map(|mut set| set.insert(clean_ws.clone()))
            .unwrap_or(false);
        if !inserted {
            return;
        }
        let handle_repack = self.clone_for_repack();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            if let Ok(mut set) = self.repack_inflight.lock() {
                set.remove(&clean_ws);
            }
            return;
        };
        handle.spawn(async move {
            let _inflight_guard = RepackInflightGuard {
                key: clean_ws.clone(),
                inflight: Arc::clone(&handle_repack.repack_inflight),
            };
            let _ = handle_repack
                .maybe_repack_repo_with_thresholds(&clean_ws, GitRepackThresholds::default())
                .await;
        });
    }

    pub async fn prune_old_epochs(
        &self,
        workspace_id: &str,
        current_epoch: i64,
    ) -> TaskFlowResult<usize> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.write_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let keep = self.config.keep_recent_epochs as i64;
        let clean_for_task = clean_ws.clone();
        let removed = tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            if !repo.join("refs").exists() && !repo.join("packed-refs").is_file() {
                return Ok(0);
            }
            let prefix = format!("refs/heads/ws/{clean_for_task}/");
            let mut removed = 0usize;
            for refname in Self::collect_all_refs_including_packed(&repo)?.into_keys() {
                let Some(name) = refname.strip_prefix(&prefix) else {
                    continue;
                };
                if let Some(num_str) = name.strip_prefix("epoch-")
                    && let Ok(ep) = num_str.parse::<i64>()
                    && ep + keep < current_epoch
                {
                    let ref_path = repo.join(&refname);
                    let deleted = ref_path.is_file() && fs::remove_file(&ref_path).is_ok();
                    let removed_packed = Self::remove_ref_from_packed_refs(&repo, &refname)?;
                    if deleted || removed_packed {
                        removed += 1;
                    }
                }
            }
            Ok(removed)
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("prune_old_epochs task failed: {e}")))??;
        self.schedule_repo_repack_if_needed(&clean_ws);
        Ok(removed)
    }

    // -------------------------------------------------------------------------
    // Smart HTTP v1 Handlers
    // -------------------------------------------------------------------------

    pub async fn handle_info_refs(
        &self,
        workspace_id: &str,
        service: Option<&str>,
        headers: &HeaderMap,
    ) -> Response {
        self.handle_info_refs_for_node(workspace_id, service, headers, None)
            .await
    }

    pub async fn handle_info_refs_for_node(
        &self,
        workspace_id: &str,
        service: Option<&str>,
        headers: &HeaderMap,
        expected_node_id: Option<&str>,
    ) -> Response {
        if let Err(err) = self
            .verify_token_for_node(workspace_id, headers, expected_node_id)
            .await
        {
            return unauthorized_git_response(&err.to_string());
        }
        let Some(svc) = service else {
            return plain_err(StatusCode::BAD_REQUEST, "missing service query parameter");
        };
        if svc != "git-upload-pack" && svc != "git-receive-pack" {
            return plain_err(StatusCode::FORBIDDEN, "unsupported git service");
        }
        let svc = svc.to_string();

        let clean_ws = match Self::validate_workspace_id(workspace_id) {
            Ok(c) => c.to_string(),
            Err(e) => return plain_err(StatusCode::BAD_REQUEST, &e.to_string()),
        };

        let repo = match self.repo_path(&clean_ws) {
            Ok(r) => r,
            Err(e) => return plain_err(StatusCode::BAD_REQUEST, &e.to_string()),
        };
        let _guard = match self.acquire_initialized_read_guard(&clean_ws, &repo).await {
            Ok(g) => g,
            Err(e) => return plain_err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
        };
        let res = tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            let refs = Self::collect_all_refs_including_packed(&repo).map_err(|e| e.to_string())?;
            let (head_symref, head_oid) = Self::select_advertised_head(&repo, &refs);
            Ok::<_, String>((refs, head_symref, head_oid))
        })
        .await;
        let (refs, head_symref, head_oid) = match res {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => return plain_err(StatusCode::INTERNAL_SERVER_ERROR, &e),
            Err(e) => return plain_err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
        };

        let mut out = Vec::new();
        write_pkt_line(&mut out, format!("# service={svc}\n").as_bytes());
        out.extend_from_slice(b"0000");
        let caps = if svc == "git-upload-pack" {
            // Advertise multi_ack/no-done so stateless-rpc `git upload-pack` completes
            // incremental `have` negotiation without interleaving raw `ACK` lines into
            // the client's sideband stream.
            if let Some(ref sym) = head_symref {
                format!(
                    "multi_ack thin-pack side-band side-band-64k ofs-delta multi_ack_detailed no-done symref=HEAD:{sym} agent=taskflow-builtin-git/2.0"
                )
            } else {
                "multi_ack thin-pack side-band side-band-64k ofs-delta multi_ack_detailed no-done agent=taskflow-builtin-git/2.0"
                    .to_string()
            }
        } else {
            "report-status delete-refs ofs-delta agent=taskflow-builtin-git/2.0".to_string()
        };

        if refs.is_empty() {
            let mut line = Vec::new();
            line.extend_from_slice(format!("{ZERO_OID} capabilities^{{}}\0{caps}\n").as_bytes());
            write_pkt_line(&mut out, &line);
        } else {
            let mut ordered: Vec<(String, String)> = Vec::new();
            if let Some(oid) = head_oid {
                ordered.push(("HEAD".to_string(), oid));
            }
            for (name, oid) in refs {
                ordered.push((name, oid));
            }
            for (idx, (name, oid)) in ordered.into_iter().enumerate() {
                let mut line = format!("{oid} {name}").into_bytes();
                if idx == 0 {
                    line.push(0);
                    line.extend_from_slice(caps.as_bytes());
                }
                line.push(b'\n');
                write_pkt_line(&mut out, &line);
            }
        }
        out.extend_from_slice(b"0000");

        let mut resp = Response::new(axum::body::Body::from(out));
        *resp.status_mut() = StatusCode::OK;
        if let Ok(hv) = HeaderValue::from_str(&format!("application/x-{svc}-advertisement")) {
            resp.headers_mut().insert(header::CONTENT_TYPE, hv);
        }
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        resp
    }

    pub async fn handle_upload_pack(
        &self,
        workspace_id: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Response {
        self.handle_upload_pack_for_node(workspace_id, headers, body, None)
            .await
    }

    pub async fn handle_upload_pack_for_node(
        &self,
        workspace_id: &str,
        headers: &HeaderMap,
        body: Bytes,
        expected_node_id: Option<&str>,
    ) -> Response {
        if let Err(err) = self
            .verify_token_for_node(workspace_id, headers, expected_node_id)
            .await
        {
            return unauthorized_git_response(&err.to_string());
        }
        let clean_ws = match Self::validate_workspace_id(workspace_id) {
            Ok(c) => c.to_string(),
            Err(e) => return plain_err(StatusCode::BAD_REQUEST, &e.to_string()),
        };
        let payload = match maybe_gunzip_async(headers, body, self.config.max_pack_size_bytes).await
        {
            Ok(p) => p,
            Err((status, msg)) => return plain_err(status, &msg),
        };

        let repo = match self.repo_path(&clean_ws) {
            Ok(r) => r,
            Err(e) => return plain_err(StatusCode::BAD_REQUEST, &e.to_string()),
        };
        let guard = match self.acquire_initialized_read_guard(&clean_ws, &repo).await {
            Ok(g) => g,
            Err(e) => return plain_err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
        };

        let (wants, haves, caps, saw_done) = match parse_upload_pack_request(&payload) {
            Ok(v) => v,
            Err(e) => return plain_err(StatusCode::BAD_REQUEST, &e.to_string()),
        };

        if wants.is_empty() {
            let mut resp_bytes = Vec::new();
            write_pkt_line(&mut resp_bytes, b"NAK\n");
            return ok_git_response("application/x-git-upload-pack-result", resp_bytes);
        }

        // Prefer native `git upload-pack --stateless-rpc` for both initial clones and incremental
        // `have` fetches (multi-round deep-history negotiation and packed object deltas).
        let guard =
            match Self::try_native_git_upload_pack_stream(repo.clone(), payload, guard).await {
                Ok(resp) => return resp,
                Err(returned_guard) => returned_guard,
            };

        if !saw_done {
            let mut resp_bytes = Vec::new();
            write_pkt_line(&mut resp_bytes, b"NAK\n");
            return ok_git_response("application/x-git-upload-pack-result", resp_bytes);
        }

        let sideband_max_chunk = sideband_max_chunk_from_caps(&caps);
        Self::spawn_rust_upload_pack_stream(repo, wants, haves, sideband_max_chunk, guard)
    }

    async fn collect_captured_stderr(task: Option<tokio::task::JoinHandle<String>>) -> String {
        let Some(task) = task else {
            return String::new();
        };
        match tokio::time::timeout(std::time::Duration::from_secs(2), task).await {
            Ok(Ok(s)) => s,
            _ => String::new(),
        }
    }

    async fn try_native_git_upload_pack_stream(
        repo: PathBuf,
        payload: Vec<u8>,
        guard: OwnedRwLockReadGuard<()>,
    ) -> Result<Response, OwnedRwLockReadGuard<()>> {
        let mut cmd = tokio::process::Command::new("git");
        cmd.arg("-c")
            .arg("safe.directory=*")
            .arg("-c")
            .arg("uploadpack.allowAnySHA1InWant=true")
            .arg("-c")
            .arg("pack.windowMemory=64m")
            .arg("-c")
            .arg("pack.threads=1")
            .arg("upload-pack")
            .arg("--stateless-rpc")
            .arg(&repo)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                tracing::debug!(error = %e, "native git upload-pack unavailable; falling back to builtin stream");
                return Err(guard);
            }
        };

        let Some(mut stdin) = child.stdin.take() else {
            return Err(guard);
        };
        let Some(mut stdout) = child.stdout.take() else {
            return Err(guard);
        };
        let mut stderr_task = child.stderr.take().map(|mut stderr| {
            tokio::spawn(async move {
                const MAX_STDERR_CAPTURE: usize = 4096;
                let mut captured = Vec::new();
                let mut buf = [0u8; 1024];
                loop {
                    match stderr.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            let rem = MAX_STDERR_CAPTURE.saturating_sub(captured.len());
                            if rem > 0 {
                                let take = n.min(rem);
                                captured.extend_from_slice(&buf[..take]);
                            }
                        }
                    }
                }
                String::from_utf8_lossy(&captured).trim().to_string()
            })
        });

        // Feed stdin asynchronously so large have-lists never deadlock against stdout buffering.
        tokio::spawn(async move {
            let _ = stdin.write_all(&payload).await;
            let _ = stdin.shutdown().await;
        });

        let mut first_buf = vec![0u8; 65536];
        let first_n = match stdout.read(&mut first_buf).await {
            Ok(n) if n > 0 => n,
            Ok(_) => {
                let status = child.wait().await;
                let stderr_snippet = Self::collect_captured_stderr(stderr_task.take()).await;
                tracing::warn!(
                    repo = %repo.display(),
                    status = ?status,
                    stderr = %stderr_snippet,
                    "native git upload-pack produced empty stdout; falling back to builtin stream"
                );
                return Err(guard);
            }
            Err(e) => {
                let _ = child.kill().await;
                let status = child.wait().await;
                let stderr_snippet = Self::collect_captured_stderr(stderr_task.take()).await;
                tracing::warn!(
                    repo = %repo.display(),
                    status = ?status,
                    error = %e,
                    stderr = %stderr_snippet,
                    "native git upload-pack stdout read failed; falling back to builtin stream"
                );
                return Err(guard);
            }
        };
        first_buf.truncate(first_n);

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(16);
        tokio::spawn(async move {
            let _guard = guard;
            let mut child = child;
            if tx.send(Ok(Bytes::from(first_buf))).await.is_err() {
                let _ = child.kill().await;
                if let Some(t) = stderr_task.take() {
                    t.abort();
                }
                return;
            }
            let mut buf = vec![0u8; 65536];
            loop {
                tokio::select! {
                    _ = tx.closed() => {
                        let _ = child.kill().await;
                        if let Some(t) = stderr_task.take() {
                            t.abort();
                        }
                        break;
                    }
                    res = stdout.read(&mut buf) => {
                        match res {
                            Ok(0) => {
                                let status = child.wait().await;
                                let stderr_snippet =
                                    Self::collect_captured_stderr(stderr_task.take()).await;
                                if !matches!(&status, Ok(s) if s.success()) {
                                    tracing::warn!(
                                        repo = %repo.display(),
                                        status = ?status,
                                        stderr = %stderr_snippet,
                                        "native git upload-pack exited non-zero after streaming"
                                    );
                                }
                                break;
                            }
                            Ok(n) => {
                                if tx
                                    .send(Ok(Bytes::copy_from_slice(&buf[..n])))
                                    .await
                                    .is_err()
                                {
                                    let _ = child.kill().await;
                                    if let Some(t) = stderr_task.take() {
                                        t.abort();
                                    }
                                    break;
                                }
                            }
                            Err(e) => {
                                let _ = tx.send(Err(e)).await;
                                let _ = child.kill().await;
                                if let Some(t) = stderr_task.take() {
                                    t.abort();
                                }
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok(ok_git_stream_response(
            "application/x-git-upload-pack-result",
            rx,
        ))
    }

    fn spawn_rust_upload_pack_stream(
        repo: PathBuf,
        wants: Vec<String>,
        haves: HashSet<String>,
        sideband_max_chunk: Option<usize>,
        guard: OwnedRwLockReadGuard<()>,
    ) -> Response {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(16);
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let oids =
                match Self::collect_reachable_object_oids(&repo, &wants, &haves, || tx.is_closed())
                {
                    Ok(v) => v,
                    Err(e) => {
                        if !tx.is_closed() {
                            let _ = tx.blocking_send(Err(std::io::Error::other(e.to_string())));
                        }
                        return;
                    }
                };

            let mut nak = Vec::new();
            write_pkt_line(&mut nak, b"NAK\n");
            if tx.blocking_send(Ok(Bytes::from(nak))).is_err() {
                return;
            }

            let mut writer = SidebandPackWriter::new(tx.clone(), sideband_max_chunk);
            let mut pack_hdr = Vec::with_capacity(12);
            pack_hdr.extend_from_slice(b"PACK");
            pack_hdr.extend_from_slice(&2u32.to_be_bytes());
            pack_hdr.extend_from_slice(&(oids.len() as u32).to_be_bytes());
            if writer.write_all(&pack_hdr).is_err() {
                return;
            }

            for oid in oids {
                if tx.is_closed() {
                    return;
                }
                let (kind, data) = match Self::read_loose_object(&repo, &oid) {
                    Ok(obj) => obj,
                    Err(e) => {
                        let _ = tx.blocking_send(Err(std::io::Error::other(e.to_string())));
                        return;
                    }
                };
                let mut obj_hdr = Vec::with_capacity(10);
                encode_pack_obj_header(&mut obj_hdr, kind.pack_type_id(), data.len());
                if writer.write_all(&obj_hdr).is_err() {
                    return;
                }
                let mut encoder = ZlibEncoder::new(&mut writer, Compression::default());
                if encoder.write_all(&data).is_err() || encoder.finish().is_err() {
                    return;
                }
            }

            let _ = writer.finish_with_trailer();
        });

        ok_git_stream_response("application/x-git-upload-pack-result", rx)
    }

    pub async fn handle_receive_pack(
        &self,
        workspace_id: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Response {
        self.handle_receive_pack_for_node(workspace_id, headers, body, None)
            .await
    }

    pub async fn handle_receive_pack_for_node(
        &self,
        workspace_id: &str,
        headers: &HeaderMap,
        body: Bytes,
        expected_node_id: Option<&str>,
    ) -> Response {
        if let Err(err) = self
            .verify_token_for_node(workspace_id, headers, expected_node_id)
            .await
        {
            return unauthorized_git_response(&err.to_string());
        }
        let clean_ws = match Self::validate_workspace_id(workspace_id) {
            Ok(c) => c.to_string(),
            Err(e) => return plain_err(StatusCode::BAD_REQUEST, &e.to_string()),
        };
        let payload = match maybe_gunzip_async(headers, body, self.config.max_pack_size_bytes).await
        {
            Ok(p) => p,
            Err((status, msg)) => return plain_err(status, &msg),
        };

        let max_pack_bytes = self.config.max_pack_size_bytes;
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let guard = ws_lock.write_owned().await;
        let repo = match self.repo_path(&clean_ws) {
            Ok(r) => r,
            Err(e) => return plain_err(StatusCode::BAD_REQUEST, &e.to_string()),
        };

        let clean_for_repack = clean_ws.clone();
        let (resp, should_schedule_repack) = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            if let Err(e) = Self::init_bare_repo_on_disk(&repo) {
                return (
                    plain_err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
                    false,
                );
            }

            let (commands, caps, pack_slice) = match parse_receive_pack_request(&payload) {
                Ok(v) => v,
                Err(e) => return (plain_err(StatusCode::BAD_REQUEST, &e.to_string()), false),
            };

            let max_obj_bytes = if max_pack_bytes > 0 {
                max_pack_bytes.max(64 * 1024 * 1024)
            } else {
                256 * 1024 * 1024
            };
            let unpack_res = if pack_slice.starts_with(b"PACK") {
                Self::unpack_packfile_into_repo(&repo, pack_slice, max_obj_bytes)
            } else {
                Ok(0)
            };

            let mut report = Vec::new();
            let report_status = caps.contains("report-status");
            let mut updated_any_ref = false;

            match unpack_res {
                Ok(_) => {
                    if report_status {
                        write_pkt_line(&mut report, b"unpack ok\n");
                    }
                    for cmd in &commands {
                        match Self::apply_ref_command(&repo, cmd) {
                            Ok(()) => {
                                updated_any_ref = true;
                                if report_status {
                                    write_pkt_line(
                                        &mut report,
                                        format!("ok {}\n", cmd.refname).as_bytes(),
                                    );
                                }
                            }
                            Err(e) => {
                                if report_status {
                                    write_pkt_line(
                                        &mut report,
                                        format!("ng {} {}\n", cmd.refname, e).as_bytes(),
                                    );
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    if report_status {
                        write_pkt_line(&mut report, format!("unpack {}\n", e).as_bytes());
                        for cmd in &commands {
                            write_pkt_line(
                                &mut report,
                                format!("ng {} unpack failed\n", cmd.refname).as_bytes(),
                            );
                        }
                    } else {
                        return (plain_err(StatusCode::BAD_REQUEST, &e.to_string()), false);
                    }
                }
            }

            if report_status {
                report.extend_from_slice(b"0000");
            }

            if caps.contains("side-band-64k") || caps.contains("side-band") {
                let mut muxed = Vec::new();
                if !report.is_empty() {
                    let mut pkt = Vec::with_capacity(1 + report.len());
                    pkt.push(1);
                    pkt.extend_from_slice(&report);
                    write_pkt_line(&mut muxed, &pkt);
                }
                muxed.extend_from_slice(b"0000");
                return (
                    ok_git_response("application/x-git-receive-pack-result", muxed),
                    updated_any_ref,
                );
            }

            (
                ok_git_response("application/x-git-receive-pack-result", report),
                updated_any_ref,
            )
        })
        .await
        .unwrap_or_else(|e| {
            (
                plain_err(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("receive-pack worker failed: {e}"),
                ),
                false,
            )
        });
        if should_schedule_repack {
            self.schedule_repo_repack_if_needed(&clean_for_repack);
        }
        resp
    }

    // -------------------------------------------------------------------------
    // Control-side Context Inspection Helpers (pure Rust object reads)
    // -------------------------------------------------------------------------

    pub async fn list_files_at_commit(
        &self,
        workspace_id: &str,
        commit_oid: &str,
    ) -> TaskFlowResult<Vec<ContextFileEntry>> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let commit_oid = commit_oid.to_string();
        tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            if !repo.exists() {
                return Ok(Vec::new());
            }
            let tree_oid = Self::commit_tree_oid(&repo, &commit_oid)?;
            let mut files = Vec::new();
            Self::walk_tree_entries(&repo, &tree_oid, "", &mut files)?;
            files.sort_by(|a, b| a.path.cmp(&b.path));
            Ok(files)
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("list_files_at_commit task failed: {e}")))?
    }

    /// Walks a commit tree returning blob modes, OIDs, and sizes (skips `160000` gitlinks, preserves `120000` symlinks).
    pub async fn list_tree_blobs_at_commit(
        &self,
        workspace_id: &str,
        commit_oid: &str,
    ) -> TaskFlowResult<Vec<BuiltinGitTreeBlobEntry>> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let commit_oid = commit_oid.to_string();
        tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            if !repo.exists() {
                return Err(TaskFlowError::NotFound(format!(
                    "git repository for workspace '{clean_ws}' not found"
                )));
            }
            let tree_oid = Self::commit_tree_oid(&repo, &commit_oid)?;
            let mut blobs = Vec::new();
            Self::walk_tree_blobs(&repo, &tree_oid, "", &mut blobs)?;
            blobs.sort_by(|a, b| a.path.cmp(&b.path));
            Ok(blobs)
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("list_tree_blobs_at_commit task failed: {e}"))
        })?
    }

    pub async fn commit_exists(
        &self,
        workspace_id: &str,
        commit_oid: &str,
    ) -> TaskFlowResult<bool> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_oid = commit_oid.trim().to_ascii_lowercase();
        if clean_oid.len() != 40 || !clean_oid.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid commit oid '{commit_oid}' (expected 40-char hex SHA-1)"
            )));
        }
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            if !repo.exists() {
                return Ok(false);
            }
            match Self::commit_tree_oid(&repo, &clean_oid) {
                Ok(_) => Ok(true),
                Err(TaskFlowError::NotFound(_)) => Ok(false),
                Err(TaskFlowError::InvalidRequest(msg)) if msg.contains("is not a commit") => {
                    Ok(false)
                }
                Err(err) => Err(err),
            }
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("commit_exists task failed: {e}")))?
    }

    pub async fn list_dir_entries_at_commit(
        &self,
        workspace_id: &str,
        commit_oid: &str,
        dir: &str,
        include_hidden: bool,
        limit: usize,
        offset: usize,
    ) -> TaskFlowResult<(Vec<WorkspaceFileEntry>, usize, bool)> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_dir =
            normalize_and_validate_dir_path(Some(dir)).map_err(TaskFlowError::InvalidRequest)?;
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let commit_oid = commit_oid.to_string();
        tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            if !repo.exists() {
                let mut entries = Vec::new();
                if clean_dir.is_empty() {
                    entries.push(WorkspaceFileEntry {
                        name: "artifacts".to_string(),
                        path: "artifacts".to_string(),
                        is_dir: true,
                        zone: WorkspaceFileZone::Artifacts,
                        size_bytes: 0,
                        mtime: None,
                        hidden: false,
                        has_children: Some(false),
                        ignored: false,
                    });
                }
                let total = entries.len();
                return Ok((entries, total, false));
            }

            let root_tree_oid = Self::commit_tree_oid(&repo, &commit_oid)?;
            let target_tree_oid = if clean_dir.is_empty() {
                Some(root_tree_oid.clone())
            } else {
                Self::find_tree_oid(&repo, &root_tree_oid, &clean_dir)?
            };

            let Some(tree_oid) = target_tree_oid else {
                if Self::find_blob_in_tree(&repo, &root_tree_oid, &clean_dir)?.is_some() {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "path '{clean_dir}' is not a directory"
                    )));
                }
                if clean_dir == "artifacts" {
                    return Ok((Vec::new(), 0, false));
                }
                return Err(TaskFlowError::NotFound(format!(
                    "directory '{clean_dir}' not found in commit {commit_oid}"
                )));
            };

            let (kind, data) = Self::read_loose_object(&repo, &tree_oid)?;
            if kind != GitObjKind::Tree {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "path '{clean_dir}' is not a directory"
                )));
            }

            struct RawSnapshotItem {
                name: String,
                rel_path: String,
                oid: String,
                is_dir: bool,
                zone: WorkspaceFileZone,
                hidden: bool,
            }

            let mut raw_items = Vec::new();
            let mut saw_artifacts = false;
            for (mode, name, oid) in Self::parse_tree_entries(&data)? {
                if name.eq_ignore_ascii_case(".git") {
                    continue;
                }
                let rel_path = if clean_dir.is_empty() {
                    name.clone()
                } else {
                    format!("{clean_dir}/{name}")
                };
                if rel_path == "artifacts" {
                    saw_artifacts = true;
                }
                let (zone, hidden) = classify_workspace_file_zone(&rel_path);
                if hidden && !include_hidden {
                    continue;
                }
                let is_dir = mode == "40000" || mode == "040000";
                raw_items.push(RawSnapshotItem {
                    name,
                    rel_path,
                    oid,
                    is_dir,
                    zone,
                    hidden,
                });
            }

            if clean_dir.is_empty() && !saw_artifacts {
                raw_items.push(RawSnapshotItem {
                    name: "artifacts".to_string(),
                    rel_path: "artifacts".to_string(),
                    oid: String::new(),
                    is_dir: true,
                    zone: WorkspaceFileZone::Artifacts,
                    hidden: false,
                });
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

            let paged = raw_items[bounded_offset..slice_end]
                .iter()
                .map(|item| {
                    let size_bytes = if item.is_dir || item.oid.is_empty() {
                        0
                    } else if let Ok((GitObjKind::Blob, sz)) =
                        Self::read_loose_object_header(&repo, &item.oid)
                    {
                        sz
                    } else {
                        0
                    };
                    let has_children = item.is_dir.then(|| {
                        if item.oid.is_empty() {
                            false
                        } else {
                            Self::tree_has_visible_child(&repo, &item.oid, include_hidden)
                        }
                    });
                    WorkspaceFileEntry {
                        name: item.name.clone(),
                        path: item.rel_path.clone(),
                        is_dir: item.is_dir,
                        zone: item.zone,
                        size_bytes,
                        mtime: None,
                        hidden: item.hidden,
                        has_children,
                        ignored: false,
                    }
                })
                .collect();

            Ok((paged, total_in_dir, has_more))
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("list_dir_entries_at_commit task failed: {e}"))
        })?
    }

    pub async fn search_files_at_commit(
        &self,
        workspace_id: &str,
        commit_oid: &str,
        query: &str,
        include_hidden: bool,
        limit: usize,
    ) -> TaskFlowResult<(Vec<WorkspaceFileEntry>, bool)> {
        let q_lower = query.trim().to_ascii_lowercase();
        let bounded_limit = limit.clamp(1, 200);
        if q_lower.is_empty() {
            return Ok((Vec::new(), false));
        }
        let all = self.list_files_at_commit(workspace_id, commit_oid).await?;
        let mut out = Vec::new();
        let mut truncated = false;
        for f in all {
            if f.path
                .split('/')
                .next()
                .is_some_and(|s| s.eq_ignore_ascii_case(".git"))
            {
                continue;
            }
            let (zone, hidden) = classify_workspace_file_zone(&f.path);
            if hidden && !include_hidden {
                continue;
            }
            if f.path.to_ascii_lowercase().contains(&q_lower) {
                if out.len() >= bounded_limit {
                    truncated = true;
                    break;
                }
                let name = f.path.rsplit('/').next().unwrap_or(&f.path).to_string();
                out.push(WorkspaceFileEntry {
                    name,
                    path: f.path,
                    is_dir: false,
                    zone,
                    size_bytes: f.size_bytes,
                    mtime: None,
                    hidden,
                    has_children: None,
                    ignored: false,
                });
            }
        }
        Ok((out, truncated))
    }

    pub async fn read_file_at_commit(
        &self,
        workspace_id: &str,
        commit_oid: &str,
        rel_path: &str,
    ) -> TaskFlowResult<Option<Vec<u8>>> {
        let clean_rel = rel_path.trim_start_matches('/').replace('\\', "/");
        if clean_rel.is_empty() || clean_rel.contains("..") {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid relative context path '{rel_path}'"
            )));
        }
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let commit_oid = commit_oid.to_string();
        tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            if !repo.exists() {
                return Ok(None);
            }
            let tree_oid = Self::commit_tree_oid(&repo, &commit_oid)?;
            Self::find_blob_in_tree(&repo, &tree_oid, &clean_rel)
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read_file_at_commit task failed: {e}")))?
    }

    /// Reads a regular file blob at `commit_oid`; rejects `120000` symlinks and skips `160000` gitlinks.
    pub async fn read_regular_file_at_commit(
        &self,
        workspace_id: &str,
        commit_oid: &str,
        rel_path: &str,
    ) -> TaskFlowResult<Option<Vec<u8>>> {
        let clean_rel = rel_path.trim_start_matches('/').replace('\\', "/");
        if clean_rel.is_empty() || clean_rel.contains("..") {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid relative context path '{rel_path}'"
            )));
        }
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let commit_oid = commit_oid.to_string();
        tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            if !repo.exists() {
                return Ok(None);
            }
            let tree_oid = Self::commit_tree_oid(&repo, &commit_oid)?;
            let Some((mode, bytes)) = Self::find_blob_mode_in_tree(&repo, &tree_oid, &clean_rel)?
            else {
                return Ok(None);
            };
            if mode == "120000" {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "symlink path '{clean_rel}' cannot be exported"
                )));
            }
            if mode == "160000" {
                return Ok(None);
            }
            Ok(Some(bytes))
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("read_regular_file_at_commit task failed: {e}"))
        })?
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn commit_workspace_files(
        &self,
        workspace_id: &str,
        branch: &str,
        parent_commit_oid: Option<&str>,
        epoch: i64,
        new_context_revision: i64,
        common_goal: &str,
        retention_policy: &WorkspaceRetentionPolicy,
        upserts: &[WorkspaceSeedFile],
        deletes: &[String],
        commit_message: &str,
    ) -> TaskFlowResult<ControlContextCommitOutput> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_branch = Self::validate_target_branch(branch)?.to_string();
        let validated_upserts = validate_seed_files_batch(upserts)?;
        let mut validated_deletes = Vec::with_capacity(deletes.len());
        for d in deletes {
            validated_deletes.push(normalize_and_validate_seed_path(d)?);
        }

        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.write_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let parent_commit_oid = parent_commit_oid.map(str::to_string);
        let common_goal = common_goal.to_string();
        let retention_policy = retention_policy.clone();
        let commit_message = commit_message.to_string();
        let oid_sha256_cache = self.oid_sha256_cache.clone();

        let ws_for_repack = clean_ws.clone();
        let out = tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            Self::init_bare_repo_on_disk(&repo)?;

            let ControlCommitBase {
                effective_parent,
                mut files,
                mut modes,
            } = Self::resolve_control_commit_parent_and_tree(
                &repo,
                &clean_branch,
                parent_commit_oid.as_deref(),
            )?;

            for del_path in validated_deletes {
                if files.remove(&del_path).is_none() {
                    return Err(TaskFlowError::NotFound(format!(
                        "context file '{del_path}' not found in workspace {clean_ws}"
                    )));
                }
                modes.remove(&del_path);
            }
            for up in validated_upserts {
                files.insert(up.path, CommitFileEntry::NewBytes(up.content.into_bytes()));
            }

            Self::finalize_control_commit(
                &repo,
                &clean_ws,
                &clean_branch,
                effective_parent.as_deref(),
                epoch,
                new_context_revision,
                &common_goal,
                &retention_policy,
                files,
                &modes,
                &commit_message,
                &oid_sha256_cache,
                None,
                false,
            )
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("commit_workspace_files task failed: {e}"))
        })??;
        self.schedule_repo_repack_if_needed(&ws_for_repack);
        Ok(out)
    }

    fn ensure_no_ancestor_file_conflict(
        files: &BTreeMap<String, CommitFileEntry>,
        target: &str,
    ) -> TaskFlowResult<()> {
        let mut cur = String::new();
        let parts: Vec<&str> = target.split('/').collect();
        for seg in &parts[..parts.len().saturating_sub(1)] {
            if !cur.is_empty() {
                cur.push('/');
            }
            cur.push_str(seg);
            if files.contains_key(&cur) {
                return Err(TaskFlowError::Conflict(format!(
                    "path '{target}' conflicts with existing file '{cur}'"
                )));
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn mutate_workspace_files_extended(
        &self,
        workspace_id: &str,
        branch: &str,
        parent_commit_oid: Option<&str>,
        epoch: i64,
        new_context_revision: i64,
        common_goal: &str,
        retention_policy: &WorkspaceRetentionPolicy,
        ops: &[WorkspaceFileOp],
        commit_message: &str,
    ) -> TaskFlowResult<(ControlContextCommitOutput, Vec<String>)> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_branch = Self::validate_target_branch(branch)?.to_string();
        if ops.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "workspace file mutation requires at least one operation".into(),
            ));
        }

        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.write_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let parent_commit_oid = parent_commit_oid.map(str::to_string);
        let common_goal = common_goal.to_string();
        let retention_policy = retention_policy.clone();
        let ops_owned = ops.to_vec();
        let commit_message = commit_message.to_string();
        let oid_sha256_cache = self.oid_sha256_cache.clone();

        let ws_for_repack = clean_ws.clone();
        let res = tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            Self::init_bare_repo_on_disk(&repo)?;

            let ControlCommitBase {
                effective_parent,
                mut files,
                mut modes,
            } = Self::resolve_control_commit_parent_and_tree(
                &repo,
                &clean_branch,
                parent_commit_oid.as_deref(),
            )?;

            let mut changed_paths = Vec::new();
            let mut sanitize_spec: Option<ContextJsonSanitizeSpec> = None;
            for op in &ops_owned {
                match op {
                    WorkspaceFileOp::Upsert {
                        path,
                        content,
                        base_sha256,
                    } => {
                        let clean_path = normalize_and_validate_editable_workspace_path(path)?;
                        reject_reserved_dir_as_file_path(&clean_path)?;
                        Self::ensure_no_ancestor_file_conflict(&files, &clean_path)?;
                        let dir_prefix = format!("{clean_path}/");
                        if files.keys().any(|k| k.starts_with(&dir_prefix)) {
                            return Err(TaskFlowError::Conflict(format!(
                                "cannot overwrite existing directory '{clean_path}' with a file"
                            )));
                        }
                        if let Some(expected_sha) = base_sha256
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            let current_sha = match files.get(&clean_path) {
                                Some(CommitFileEntry::NewBytes(b)) => Some(sha256_hex_bytes(b)),
                                Some(CommitFileEntry::ExistingOid(oid)) => {
                                    Some(Self::stream_loose_blob_sha256(&repo, oid)?)
                                }
                                None => None,
                            };
                            if current_sha.as_deref() != Some(expected_sha) {
                                return Err(TaskFlowError::Conflict(format!(
                                    "file '{clean_path}' changed concurrently on control plane (expected sha256 {expected_sha}, got {:?})",
                                    current_sha
                                )));
                            }
                        }
                        if content.len() > 2 * 1024 * 1024 {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "file '{clean_path}' exceeds 2 MiB online edit limit"
                            )));
                        }
                        files.insert(
                            clean_path.clone(),
                            CommitFileEntry::NewBytes(content.as_bytes().to_vec()),
                        );
                        changed_paths.push(clean_path);
                    }
                    WorkspaceFileOp::CreateIfMissing { path, content } => {
                        let clean_path = normalize_and_validate_editable_workspace_path(path)?;
                        reject_reserved_dir_as_file_path(&clean_path)?;
                        if files.contains_key(&clean_path) {
                            return Err(TaskFlowError::Conflict(format!(
                                "file '{clean_path}' already exists"
                            )));
                        }
                        Self::ensure_no_ancestor_file_conflict(&files, &clean_path)?;
                        let dir_prefix = format!("{clean_path}/");
                        if files.keys().any(|k| k.starts_with(&dir_prefix)) {
                            return Err(TaskFlowError::Conflict(format!(
                                "cannot overwrite existing directory '{clean_path}' with a file"
                            )));
                        }
                        if content.len() > 2 * 1024 * 1024 {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "file '{clean_path}' exceeds 2 MiB online edit limit"
                            )));
                        }
                        files.insert(
                            clean_path.clone(),
                            CommitFileEntry::NewBytes(content.as_bytes().to_vec()),
                        );
                        changed_paths.push(clean_path);
                    }
                    WorkspaceFileOp::UpsertBytes { path, content } => {
                        let clean_path = normalize_and_validate_editable_workspace_path(path)?;
                        reject_reserved_dir_as_file_path(&clean_path)?;
                        Self::ensure_no_ancestor_file_conflict(&files, &clean_path)?;
                        let dir_prefix = format!("{clean_path}/");
                        if files.keys().any(|k| k.starts_with(&dir_prefix)) {
                            return Err(TaskFlowError::Conflict(format!(
                                "cannot overwrite existing directory '{clean_path}' with a file"
                            )));
                        }
                        if content.len() > 20 * 1024 * 1024 {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "attachment '{clean_path}' exceeds 20 MiB single-file limit"
                            )));
                        }
                        files.insert(
                            clean_path.clone(),
                            CommitFileEntry::NewBytes(content.clone()),
                        );
                        changed_paths.push(clean_path);
                    }
                    WorkspaceFileOp::Mkdir { path } => {
                        let clean_dir = normalize_and_validate_editable_workspace_path(path)?;
                        Self::ensure_no_ancestor_file_conflict(&files, &clean_dir)?;
                        let prefix = format!("{clean_dir}/");
                        let has_any = files.keys().any(|k| k.starts_with(&prefix));
                        if files.contains_key(&clean_dir) {
                            return Err(TaskFlowError::Conflict(format!(
                                "cannot create directory '{clean_dir}': file already exists"
                            )));
                        }
                        if has_any {
                            return Err(TaskFlowError::Conflict(format!(
                                "directory '{clean_dir}' already exists"
                            )));
                        }
                        let keep_path = format!("{clean_dir}/.gitkeep");
                        files.insert(keep_path.clone(), CommitFileEntry::NewBytes(Vec::new()));
                        changed_paths.push(keep_path);
                    }
                    WorkspaceFileOp::Rename { from_path, to_path } => {
                        let clean_from =
                            normalize_and_validate_editable_workspace_path(from_path)?;
                        let clean_to = normalize_and_validate_editable_workspace_path(to_path)?;
                        let from_is_file = files.contains_key(&clean_from);
                        let prefix_from = format!("{clean_from}/");
                        let from_is_dir =
                            !from_is_file && files.keys().any(|k| k.starts_with(&prefix_from));
                        if !from_is_file && !from_is_dir {
                            return Err(TaskFlowError::NotFound(format!(
                                "source path '{clean_from}' not found"
                            )));
                        }
                        if clean_from == clean_to {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "source and destination '{clean_to}' are identical"
                            )));
                        }
                        Self::ensure_no_ancestor_file_conflict(&files, &clean_to)?;
                        if from_is_file {
                            reject_reserved_dir_as_file_path(&clean_to)?;
                            if files.contains_key(&clean_to)
                                || files.keys().any(|k| k.starts_with(&format!("{clean_to}/")))
                            {
                                return Err(TaskFlowError::Conflict(format!(
                                    "destination '{clean_to}' already exists"
                                )));
                            }
                            let entry = files.remove(&clean_from).expect("exists");
                            if let Some(m) = modes.remove(&clean_from) {
                                modes.insert(clean_to.clone(), m);
                            }
                            files.insert(clean_to.clone(), entry);
                            changed_paths.push(clean_from);
                            changed_paths.push(clean_to);
                        } else {
                            if clean_to.starts_with(&prefix_from) {
                                return Err(TaskFlowError::InvalidRequest(format!(
                                    "cannot rename directory '{clean_from}' into itself '{clean_to}'"
                                )));
                            }
                            let moving: Vec<String> = files
                                .keys()
                                .filter(|k| k.starts_with(&prefix_from))
                                .cloned()
                                .collect();
                            let prefix_to = format!("{clean_to}/");
                            if files.contains_key(&clean_to)
                                || files.keys().any(|k| k.starts_with(&prefix_to))
                            {
                                return Err(TaskFlowError::Conflict(format!(
                                    "destination directory '{clean_to}' already exists"
                                )));
                            }
                            for old_k in moving {
                                let suffix = &old_k[prefix_from.len()..];
                                let new_k = format!("{clean_to}/{suffix}");
                                if let Some(entry) = files.remove(&old_k) {
                                    if let Some(m) = modes.remove(&old_k) {
                                        modes.insert(new_k.clone(), m);
                                    }
                                    files.insert(new_k.clone(), entry);
                                    changed_paths.push(old_k);
                                    changed_paths.push(new_k);
                                }
                            }
                        }
                    }
                    WorkspaceFileOp::Delete { path, recursive } => {
                        let clean_path = normalize_and_validate_editable_workspace_path(path)?;
                        if files.remove(&clean_path).is_some() {
                            modes.remove(&clean_path);
                            changed_paths.push(clean_path);
                        } else {
                            let prefix = format!("{clean_path}/");
                            let under: Vec<String> = files
                                .keys()
                                .filter(|k| k.starts_with(&prefix))
                                .cloned()
                                .collect();
                            if under.is_empty() {
                                return Err(TaskFlowError::NotFound(format!(
                                    "file or directory '{clean_path}' not found"
                                )));
                            }
                            let own_keep = format!("{clean_path}/.gitkeep");
                            let non_empty = under.iter().any(|k| k != &own_keep);
                            if !*recursive && non_empty {
                                return Err(TaskFlowError::InvalidRequest(format!(
                                    "directory '{clean_path}' is not empty; pass recursive=true to delete"
                                )));
                            }
                            for k in under {
                                files.remove(&k);
                                modes.remove(&k);
                                changed_paths.push(k);
                            }
                        }
                    }
                    WorkspaceFileOp::PurgeEphemeralSession { session_key } => {
                        let clean_sk = taskflow_proto::sanitize_session_key(session_key);
                        if !taskflow_proto::is_ephemeral_subsession_key(&clean_sk) {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "refusing to purge non-ephemeral session '{clean_sk}'"
                            )));
                        }
                        let mut to_remove = vec![
                            format!(".taskflow/sessions/{clean_sk}.meta.json"),
                            format!(".taskflow/sessions/{clean_sk}.jsonl"),
                        ];
                        for k in files.keys() {
                            if let Some(fname) = k.strip_prefix(".taskflow/sessions/")
                                && taskflow_proto::parse_session_archive_filename(fname)
                                    .is_some_and(|(base, _)| base == clean_sk)
                            {
                                to_remove.push(k.clone());
                            }
                        }
                        for rel in to_remove {
                            if files.remove(&rel).is_some() {
                                modes.remove(&rel);
                                changed_paths.push(rel);
                            }
                        }
                    }
                    WorkspaceFileOp::PruneOldSessionArchives {
                        keep_latest_per_session,
                    } => {
                        let keep = (*keep_latest_per_session).max(1);
                        let mut by_session: BTreeMap<String, Vec<(u32, String)>> = BTreeMap::new();
                        for k in files.keys() {
                            if let Some(fname) = k.strip_prefix(".taskflow/sessions/")
                                && let Some((base, seq)) =
                                    taskflow_proto::parse_session_archive_filename(fname)
                            {
                                by_session
                                    .entry(base.to_string())
                                    .or_default()
                                    .push((seq, k.clone()));
                            }
                        }
                        for (_base, mut chunks) in by_session {
                            chunks.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
                            for (_seq, rel) in chunks.into_iter().skip(keep) {
                                if files.remove(&rel).is_some() {
                                    modes.remove(&rel);
                                    changed_paths.push(rel);
                                }
                            }
                        }
                    }
                    WorkspaceFileOp::SanitizeContextJson {
                        prune_recent_delivery_keys,
                        rebuild_t2_memory,
                        keep_active_repo_ids,
                        prune_reclaimed_subsessions,
                    } => {
                        let spec = sanitize_spec.get_or_insert_with(Default::default);
                        for k in prune_recent_delivery_keys {
                            if !spec.prune_recent_delivery_keys.iter().any(|e| e == k) {
                                spec.prune_recent_delivery_keys.push(k.clone());
                            }
                        }
                        spec.rebuild_t2_memory |= *rebuild_t2_memory;
                        if keep_active_repo_ids.is_some() {
                            spec.keep_active_repo_ids = keep_active_repo_ids.clone();
                        }
                        spec.prune_reclaimed_subsessions |= *prune_reclaimed_subsessions;
                    }
                }
            }

            if changed_paths.is_empty() && sanitize_spec.is_none() {
                return Err(TaskFlowError::InvalidRequest(
                    "workspace file mutation produced no changes".into(),
                ));
            }

            changed_paths.sort();
            changed_paths.dedup();

            let changed_paths_empty = changed_paths.is_empty();
            let out = Self::finalize_control_commit(
                &repo,
                &clean_ws,
                &clean_branch,
                effective_parent.as_deref(),
                epoch,
                new_context_revision,
                &common_goal,
                &retention_policy,
                files,
                &modes,
                &commit_message,
                &oid_sha256_cache,
                sanitize_spec.as_ref(),
                changed_paths_empty,
            )?;
            Ok((out, changed_paths))
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("mutate_workspace_files_extended task failed: {e}"))
        })??;
        self.schedule_repo_repack_if_needed(&ws_for_repack);
        Ok(res)
    }

    fn resolve_control_commit_parent_and_tree(
        repo: &Path,
        clean_branch: &str,
        parent_commit_oid: Option<&str>,
    ) -> TaskFlowResult<ControlCommitBase> {
        let refname = format!("refs/heads/{clean_branch}");
        let cur_head = Self::read_ref_oid_including_packed(repo, &refname)?;
        let mut files = BTreeMap::new();
        let mut modes = BTreeMap::new();

        if let Some(expected) = parent_commit_oid.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(ref head_sha) = cur_head
                && head_sha != expected
            {
                return Err(TaskFlowError::Conflict(format!(
                    "concurrent branch advance on '{clean_branch}' (expected parent {expected}, current ref {head_sha})"
                )));
            }
            let tree_oid = Self::commit_tree_oid(repo, expected)?;
            Self::collect_tree_entries(repo, &tree_oid, "", &mut files, &mut modes)?;
            return Ok(ControlCommitBase {
                effective_parent: Some(expected.to_string()),
                files,
                modes,
            });
        }

        if let Some(head_sha) = cur_head {
            let tree_oid = Self::commit_tree_oid(repo, &head_sha)?;
            Self::collect_tree_entries(repo, &tree_oid, "", &mut files, &mut modes)?;
            let is_rev0_init = files
                .get(".taskflow/context.json")
                .and_then(|e| Self::read_commit_entry_bytes(repo, e).ok())
                .and_then(|b| serde_json::from_slice::<WorkspaceContextFile>(&b).ok())
                .is_some_and(|ctx| ctx.context_revision == 0);
            if is_rev0_init {
                return Ok(ControlCommitBase {
                    effective_parent: Some(head_sha),
                    files,
                    modes,
                });
            }
            return Err(TaskFlowError::Conflict(format!(
                "concurrent branch advance on '{clean_branch}' (expected empty branch, current ref {head_sha})"
            )));
        }

        Ok(ControlCommitBase {
            effective_parent: None,
            files,
            modes,
        })
    }

    fn validate_target_branch(branch: &str) -> TaskFlowResult<&str> {
        let clean_branch = branch.trim().trim_start_matches("refs/heads/");
        if clean_branch.is_empty()
            || clean_branch.starts_with('/')
            || clean_branch.ends_with('/')
            || clean_branch.contains("..")
            || clean_branch.contains('\\')
            || clean_branch.contains('\0')
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid target branch '{branch}'"
            )));
        }
        Ok(clean_branch)
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_control_commit(
        repo: &Path,
        clean_ws: &str,
        clean_branch: &str,
        parent_commit_oid: Option<&str>,
        epoch: i64,
        new_context_revision: i64,
        common_goal: &str,
        retention_policy: &WorkspaceRetentionPolicy,
        mut files: BTreeMap<String, CommitFileEntry>,
        modes: &BTreeMap<String, &'static str>,
        commit_message: &str,
        oid_sha256_cache: &Arc<std::sync::Mutex<BoundedSha256Cache>>,
        sanitize_spec: Option<&ContextJsonSanitizeSpec>,
        changed_paths_empty: bool,
    ) -> TaskFlowResult<ControlContextCommitOutput> {
        let refname = format!("refs/heads/{clean_branch}");
        let ref_path = repo.join(&refname);
        if let Some(expected_parent) = parent_commit_oid.map(str::trim).filter(|s| !s.is_empty())
            && let Some(cur_head) = Self::read_ref_oid_including_packed(repo, &refname)?
            && !cur_head.eq_ignore_ascii_case(expected_parent)
        {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent branch advance on '{clean_branch}' (expected parent {expected_parent}, current ref {cur_head})"
            )));
        }
        // Keep `.gitignore` consistent with `GitWorkspaceService::ensure_workspace_layout`.
        let existing_gitignore_bytes = match files.get(".gitignore") {
            Some(entry) => Self::read_commit_entry_bytes(repo, entry).ok(),
            None => None,
        };
        let mut gitignore = existing_gitignore_bytes
            .as_deref()
            .and_then(|b| std::str::from_utf8(b).ok())
            .unwrap_or("")
            .to_string();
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
        let mut gitignore_changed = existing_gitignore_bytes.is_none();
        for line in required_lines {
            if !gitignore.lines().any(|l| l.trim() == line) {
                if !gitignore.is_empty() && !gitignore.ends_with('\n') {
                    gitignore.push('\n');
                }
                gitignore.push_str(line);
                gitignore.push('\n');
                gitignore_changed = true;
            }
        }
        if gitignore_changed {
            files.insert(
                ".gitignore".to_string(),
                CommitFileEntry::NewBytes(gitignore.into_bytes()),
            );
        }

        let existing_ctx = files
            .get(".taskflow/context.json")
            .and_then(|e| Self::read_commit_entry_bytes(repo, e).ok())
            .and_then(|b| serde_json::from_slice::<WorkspaceContextFile>(&b).ok());

        let mut needed_oids: Vec<String> = Vec::new();
        for (rel, entry) in &files {
            if rel != ".gitignore"
                && !rel.starts_with(".taskflow/")
                && let CommitFileEntry::ExistingOid(oid) = entry
            {
                needed_oids.push(oid.clone());
            }
        }
        let mut cached_sha256s: HashMap<String, String> = HashMap::new();
        if !needed_oids.is_empty()
            && let Ok(cache) = oid_sha256_cache.lock()
        {
            for oid in &needed_oids {
                if let Some(sha) = cache.get(oid) {
                    cached_sha256s.insert(oid.clone(), sha.clone());
                }
            }
        }
        let mut newly_hashed_oids: Vec<(String, String)> = Vec::new();
        let mut retained_files_hashes = BTreeMap::new();
        for (rel, entry) in &files {
            if rel != ".gitignore" && !rel.starts_with(".taskflow/") {
                let sha = match entry {
                    CommitFileEntry::NewBytes(bytes) => sha256_hex_bytes(bytes),
                    CommitFileEntry::ExistingOid(oid) => {
                        if let Some(hit) = cached_sha256s.get(oid) {
                            hit.clone()
                        } else {
                            let computed = Self::stream_loose_blob_sha256(repo, oid)?;
                            cached_sha256s.insert(oid.clone(), computed.clone());
                            newly_hashed_oids.push((oid.clone(), computed.clone()));
                            computed
                        }
                    }
                };
                retained_files_hashes.insert(rel.clone(), sha);
            }
        }
        if !newly_hashed_oids.is_empty()
            && let Ok(mut cache) = oid_sha256_cache.lock()
        {
            for (oid, sha) in newly_hashed_oids {
                cache.insert(oid, sha);
            }
        }

        let mut shared_facts = existing_ctx
            .as_ref()
            .map(|c| c.shared_facts.clone())
            .unwrap_or_else(|| serde_json::json!({}));
        let mut process_data_anchors = existing_ctx
            .as_ref()
            .map(|c| c.process_data_anchors.clone())
            .unwrap_or_default();
        let mut pruned_delivery_count = 0usize;
        if let Some(spec) = sanitize_spec {
            if !spec.prune_recent_delivery_keys.is_empty() || spec.rebuild_t2_memory {
                pruned_delivery_count = taskflow_proto::prune_and_rebuild_recent_deliveries(
                    &mut shared_facts,
                    &spec.prune_recent_delivery_keys,
                    spec.rebuild_t2_memory,
                );
            }
            if spec.prune_reclaimed_subsessions
                && let Some(obj) = shared_facts.as_object_mut()
            {
                obj.remove("reclaimed_subsessions");
            }
            if let Some(ref keep_ids) = spec.keep_active_repo_ids {
                let keep_low: HashSet<String> = keep_ids
                    .iter()
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect();
                process_data_anchors.retain(|anchor| {
                    keep_low.contains(&anchor.repo_id.trim().to_ascii_lowercase())
                });
            }
        }

        if changed_paths_empty
            && sanitize_spec.is_some()
            && !gitignore_changed
            && let Some(ref prev) = existing_ctx
            && prev.shared_facts == shared_facts
            && prev.process_data_anchors == process_data_anchors
            && prev.retained_files_hashes == retained_files_hashes
            && prev.common_goal == common_goal
            && prev.retention_policy == *retention_policy
        {
            return Ok(ControlContextCommitOutput {
                git_branch: clean_branch.to_string(),
                commit_sha: parent_commit_oid.map(str::trim).unwrap_or("").to_string(),
                context_digest_sha256: String::new(),
                context_revision: prev.context_revision,
                parent_commit_sha: parent_commit_oid
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
                pruned_delivery_count: 0,
                no_op: true,
            });
        }

        let updated_ctx = WorkspaceContextFile {
            schema_version: "2.0".to_string(),
            workspace_id: clean_ws.to_string(),
            epoch,
            context_revision: new_context_revision,
            common_goal: common_goal.to_string(),
            retention_policy: retention_policy.clone(),
            shared_facts,
            completed_task_refs: existing_ctx
                .as_ref()
                .map(|c| c.completed_task_refs.clone())
                .unwrap_or_default(),
            active_execution: existing_ctx
                .as_ref()
                .and_then(|c| c.active_execution.clone()),
            retained_files_hashes,
            process_data_anchor: existing_ctx
                .as_ref()
                .and_then(|c| c.process_data_anchor.clone()),
            process_data_anchors,
            updated_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        };
        let ctx_bytes = serde_json::to_vec_pretty(&updated_ctx).map_err(|e| {
            TaskFlowError::Internal(format!("serialize .taskflow/context.json: {e}"))
        })?;
        files.insert(
            ".taskflow/context.json".to_string(),
            CommitFileEntry::NewBytes(ctx_bytes),
        );

        let context_digest_sha256 = Self::compute_context_digest_from_entries(repo, &files)?;
        let file_refs: BTreeMap<&str, &CommitFileEntry> =
            files.iter().map(|(k, v)| (k.as_str(), v)).collect();
        let mode_refs: BTreeMap<&str, &'static str> =
            modes.iter().map(|(k, &v)| (k.as_str(), v)).collect();
        let root_tree_oid = Self::write_tree_map(repo, &file_refs, &mode_refs)?;

        let ts = Utc::now().timestamp();
        let mut commit_payload = String::new();
        commit_payload.push_str(&format!("tree {root_tree_oid}\n"));
        if let Some(parent_oid) = parent_commit_oid.map(str::trim).filter(|s| !s.is_empty()) {
            commit_payload.push_str(&format!("parent {parent_oid}\n"));
        }
        commit_payload.push_str(&format!(
            "author TaskFlow Control <taskflow-control@localhost> {ts} +0000\n"
        ));
        commit_payload.push_str(&format!(
            "committer TaskFlow Control <taskflow-control@localhost> {ts} +0000\n\n"
        ));
        commit_payload.push_str(commit_message.trim());
        commit_payload.push('\n');

        let commit_sha =
            Self::write_loose_object(repo, GitObjKind::Commit, commit_payload.as_bytes())?;

        if let Some(parent_dir) = ref_path.parent() {
            fs::create_dir_all(parent_dir).map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        }
        let tmp_ref = ref_path.with_extension(format!("tmp-{}", Uuid::new_v4().simple()));
        if let Err(e) = fs::write(&tmp_ref, format!("{commit_sha}\n")) {
            let _ = fs::remove_file(&tmp_ref);
            return Err(TaskFlowError::Internal(e.to_string()));
        }
        atomic_rename_with_retry(&tmp_ref, &ref_path)
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

        let head_file = repo.join("HEAD");
        if !head_file.exists() || parent_commit_oid.is_none() {
            let _ = fs::write(&head_file, format!("ref: {refname}\n"));
        }

        Ok(ControlContextCommitOutput {
            git_branch: clean_branch.to_string(),
            commit_sha,
            context_digest_sha256,
            context_revision: new_context_revision,
            parent_commit_sha: parent_commit_oid
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            pruned_delivery_count,
            no_op: false,
        })
    }

    pub async fn rollback_branch_ref(
        &self,
        workspace_id: &str,
        branch: &str,
        previous_oid: Option<&str>,
    ) -> TaskFlowResult<()> {
        self.rollback_branch_ref_inner(workspace_id, branch, None, previous_oid)
            .await
    }

    pub async fn rollback_branch_ref_if_matches(
        &self,
        workspace_id: &str,
        branch: &str,
        expected_current_oid: &str,
        previous_oid: Option<&str>,
    ) -> TaskFlowResult<()> {
        self.rollback_branch_ref_inner(
            workspace_id,
            branch,
            Some(expected_current_oid),
            previous_oid,
        )
        .await
    }

    async fn rollback_branch_ref_inner(
        &self,
        workspace_id: &str,
        branch: &str,
        expected_current_oid: Option<&str>,
        previous_oid: Option<&str>,
    ) -> TaskFlowResult<()> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_branch = Self::validate_target_branch(branch)?.to_string();
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let _guard = ws_lock.write_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        let expected_current_oid = expected_current_oid.map(str::to_string);
        let previous_oid = previous_oid.map(str::to_string);
        tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            let refname = format!("refs/heads/{clean_branch}");
            let ref_path = repo.join(&refname);
            if let Some(exp_cur) = expected_current_oid.as_deref() {
                let Some(cur) = Self::read_ref_oid_including_packed(&repo, &refname)? else {
                    return Ok(());
                };
                if !cur.eq_ignore_ascii_case(exp_cur.trim()) {
                    return Ok(());
                }
            }
            if let Some(prev) = previous_oid
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Self::ensure_loose_ref_file(&repo, &refname, prev)?;
            } else {
                if ref_path.exists() {
                    fs::remove_file(&ref_path)
                        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                }
                Self::remove_ref_from_packed_refs(&repo, &refname)?;
            }
            Ok(())
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("rollback_branch_ref task failed: {e}")))?
    }

    /// Asynchronous wrapper for [`count_commits_ahead`] that executes BFS on `spawn_blocking`.
    pub async fn count_commits_ahead_async(
        &self,
        workspace_id: &str,
        base_oid: &str,
        tip_oid: &str,
    ) -> Option<u32> {
        let base = base_oid.trim().to_string();
        let tip = tip_oid.trim().to_string();
        if base.is_empty() || tip.is_empty() {
            return None;
        }
        if base == tip {
            return Some(0);
        }
        let clean_ws = Self::validate_workspace_id(workspace_id).ok()?.to_string();
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean_ws).ok()?;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            Self::count_commits_ahead_in_repo(&repo, &base, &tip)
        })
        .await
        .ok()
        .flatten()
    }

    /// Counts commits reachable from `tip_oid` that are not reachable from `base_oid`
    /// (equivalent to `git rev-list --count <base_oid>..<tip_oid>`).
    /// Returns `Some(0)` if `tip_oid` is equal to or an ancestor of `base_oid`,
    /// or `None` if either commit cannot be inspected within the scan limit.
    pub fn count_commits_ahead(
        &self,
        workspace_id: &str,
        base_oid: &str,
        tip_oid: &str,
    ) -> Option<u32> {
        let repo = self.repo_path(workspace_id).ok()?;
        Self::count_commits_ahead_in_repo(&repo, base_oid, tip_oid)
    }

    fn is_strict_ancestor_in_repo(repo: &Path, ancestor_oid: &str, descendant_oid: &str) -> bool {
        const MAX_SCAN: usize = 1024;
        let ancestor = ancestor_oid.trim();
        let descendant = descendant_oid.trim();
        if ancestor.is_empty() || descendant.is_empty() || ancestor.eq_ignore_ascii_case(descendant)
        {
            return false;
        }
        let target = ancestor.to_ascii_lowercase();
        let mut seen = HashSet::new();
        let mut q = VecDeque::new();
        q.push_back(descendant.to_ascii_lowercase());
        while let Some(oid) = q.pop_front() {
            if !seen.insert(oid.clone()) {
                continue;
            }
            if seen.len() > MAX_SCAN {
                break;
            }
            let Ok((kind, data)) = Self::read_loose_object(repo, &oid) else {
                continue;
            };
            if kind != GitObjKind::Commit {
                continue;
            }
            let text = String::from_utf8_lossy(&data);
            for line in text.lines() {
                if let Some(p) = line.strip_prefix("parent ") {
                    let parent = p.trim().to_ascii_lowercase();
                    if parent == target {
                        return true;
                    }
                    if !parent.is_empty() && !seen.contains(&parent) {
                        q.push_back(parent);
                    }
                } else if line.is_empty() {
                    break;
                }
            }
        }
        false
    }

    fn parse_commit_committer_timestamp(commit_raw: &[u8]) -> Option<i64> {
        let text = String::from_utf8_lossy(commit_raw);
        let mut committer_ts = None;
        let mut author_ts = None;
        let parse_line = |rest: &str| -> Option<i64> {
            let mut parts = rest.split_whitespace().rev();
            let _tz = parts.next()?;
            parts.next()?.parse::<i64>().ok()
        };
        for line in text.lines() {
            if line.is_empty() {
                break;
            }
            if let Some(rest) = line.strip_prefix("committer ") {
                committer_ts = parse_line(rest);
            } else if let Some(rest) = line.strip_prefix("author ") {
                author_ts = parse_line(rest);
            }
        }
        committer_ts.or(author_ts)
    }

    fn infer_commit_reason_from_message(commit_raw: &[u8]) -> CommitReason {
        let text = String::from_utf8_lossy(commit_raw);
        let body = text
            .split_once("\n\n")
            .map(|(_, b)| b)
            .or_else(|| text.split_once("\r\n\r\n").map(|(_, b)| b))
            .unwrap_or("");
        let first_line = body
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .unwrap_or("");
        if first_line.starts_with("checkpoint(NODE_QUIESCE):") {
            CommitReason::NodeQuiesce
        } else if first_line.starts_with("checkpoint(IDLE_SUSPEND):") {
            CommitReason::IdleSuspend
        } else if first_line.starts_with("checkpoint(TASK_OUTCOME):") {
            CommitReason::TaskOutcome
        } else if first_line.starts_with("checkpoint(PRE_MIGRATE_FINAL):") {
            CommitReason::PreMigrateFinal
        } else if first_line.starts_with("checkpoint(INTERACTION_TIMEOUT):") {
            CommitReason::InteractionTimeout
        } else if first_line.starts_with("checkpoint(MANUAL_EDIT):") {
            CommitReason::ManualEdit
        } else {
            CommitReason::PeriodicSafepoint
        }
    }

    /// Inspects whether BuiltinGit's `refs/heads/{branch}` has advanced strictly ahead of
    /// `expected_parent_oid` (e.g. an orphaned `NODE_QUIESCE` push whose `POST /states` was lost
    /// during an Agent upgrade). Never weakens strict CAS on write paths; callers explicitly
    /// reconcile the DB ledger only when ancestry, workspace_id, epoch, and context_revision all
    /// validate strictly.
    pub async fn inspect_orphan_branch_advance(
        &self,
        workspace_id: &str,
        branch: &str,
        expected_epoch: i64,
        expected_parent_oid: Option<&str>,
        expected_current_revision: i64,
    ) -> TaskFlowResult<Option<OrphanBranchHeadCandidate>> {
        let clean_ws = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_branch = Self::validate_target_branch(branch)?.to_string();
        let expected_parent = expected_parent_oid
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());
        let ws_lock = self.workspace_lock(&clean_ws).await;
        let guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean_ws)?;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let refname = format!("refs/heads/{clean_branch}");
            let raw_head = Self::read_ref_oid_including_packed(&repo, &refname)?;
            let Some(cur_head) = raw_head
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
            else {
                return Ok(None);
            };
            let commits_ahead = if let Some(ref exp) = expected_parent {
                if cur_head.eq_ignore_ascii_case(exp) {
                    return Ok(None);
                }
                if !Self::is_strict_ancestor_in_repo(&repo, exp, &cur_head) {
                    return Ok(None);
                }
                Self::count_commits_ahead_in_repo(&repo, exp, &cur_head)
                    .unwrap_or(1)
                    .max(1)
            } else if expected_current_revision == 0 {
                1
            } else {
                return Ok(None);
            };

            let (kind, raw_commit) = Self::read_loose_object(&repo, &cur_head)?;
            if kind != GitObjKind::Commit {
                return Ok(None);
            }
            let tree_oid = Self::commit_tree_oid(&repo, &cur_head)?;
            let commit_reason = Self::infer_commit_reason_from_message(&raw_commit);
            let commit_timestamp_unix = Self::parse_commit_committer_timestamp(&raw_commit);
            let mut files = BTreeMap::new();
            let mut modes = BTreeMap::new();
            Self::collect_tree_entries(&repo, &tree_oid, "", &mut files, &mut modes)?;
            let Some(ctx_entry) = files.get(".taskflow/context.json") else {
                return Ok(None);
            };
            let Ok(ctx_bytes) = Self::read_commit_entry_bytes(&repo, ctx_entry) else {
                return Ok(None);
            };
            let Ok(ctx) = serde_json::from_slice::<WorkspaceContextFile>(&ctx_bytes) else {
                return Ok(None);
            };
            if ctx.workspace_id != clean_ws
                || ctx.epoch != expected_epoch
                || ctx.context_revision <= expected_current_revision
            {
                return Ok(None);
            }
            let context_digest_sha256 = Self::compute_context_digest_from_entries(&repo, &files)?;
            Ok(Some(OrphanBranchHeadCandidate {
                git_branch: clean_branch,
                commit_sha: cur_head,
                context_revision: ctx.context_revision,
                context_digest_sha256,
                commit_reason,
                commits_ahead,
                commit_timestamp_unix,
            }))
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("inspect_orphan_branch_advance task failed: {e}"))
        })?
    }

    fn count_commits_ahead_in_repo(repo: &Path, base_oid: &str, tip_oid: &str) -> Option<u32> {
        const MAX_SCAN: usize = 1024;
        let base = base_oid.trim();
        let tip = tip_oid.trim();
        if base.is_empty() || tip.is_empty() {
            return None;
        }
        if base == tip {
            return Some(0);
        }
        let read_parents = |oid: &str| -> Option<Vec<String>> {
            let (kind, data) = Self::read_loose_object(repo, oid).ok()?;
            if kind != GitObjKind::Commit {
                return None;
            }
            let text = String::from_utf8_lossy(&data);
            let mut parents = Vec::new();
            for line in text.lines() {
                if let Some(p) = line.strip_prefix("parent ") {
                    let trimmed = p.trim();
                    if !trimmed.is_empty() {
                        parents.push(trimmed.to_string());
                    }
                } else if line.is_empty() {
                    break;
                }
            }
            Some(parents)
        };

        let mut base_ancestors = HashSet::new();
        let mut q = VecDeque::new();
        q.push_back(base.to_string());
        while let Some(oid) = q.pop_front() {
            if !base_ancestors.insert(oid.clone()) {
                continue;
            }
            if oid == tip {
                return Some(0);
            }
            if base_ancestors.len() >= MAX_SCAN {
                break;
            }
            let Some(parents) = read_parents(&oid) else {
                // `base` may be a local-only commit not pushed to builtin_git; bail out safely.
                if oid == base {
                    return None;
                }
                continue;
            };
            for p in parents {
                if !base_ancestors.contains(&p) {
                    q.push_back(p);
                }
            }
        }

        let mut tip_seen = HashSet::new();
        let mut tq = VecDeque::new();
        tq.push_back(tip.to_string());
        let mut count: u32 = 0;
        while let Some(oid) = tq.pop_front() {
            if base_ancestors.contains(&oid) || !tip_seen.insert(oid.clone()) {
                continue;
            }
            let parents = read_parents(&oid)?;
            count = count.saturating_add(1);
            if tip_seen.len() >= MAX_SCAN {
                break;
            }
            for p in parents {
                if !base_ancestors.contains(&p) && !tip_seen.contains(&p) {
                    tq.push_back(p);
                }
            }
        }
        Some(count)
    }

    fn collect_tree_entries(
        repo: &Path,
        tree_oid: &str,
        prefix: &str,
        out: &mut BTreeMap<String, CommitFileEntry>,
        modes: &mut BTreeMap<String, &'static str>,
    ) -> TaskFlowResult<()> {
        let (kind, data) = Self::read_loose_object(repo, tree_oid)?;
        if kind != GitObjKind::Tree {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "expected tree for {tree_oid}"
            )));
        }
        for (mode, name, oid) in Self::parse_tree_entries(&data)? {
            let full_path = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            if mode == "40000" || mode == "040000" {
                Self::collect_tree_entries(repo, &oid, &full_path, out, modes)?;
            } else if mode == "160000" {
                continue;
            } else {
                if mode == "100755" || mode == "755" {
                    modes.insert(full_path.clone(), "100755");
                }
                out.insert(full_path, CommitFileEntry::ExistingOid(oid));
            }
        }
        Ok(())
    }

    fn write_tree_map<'a>(
        repo: &Path,
        files: &BTreeMap<&'a str, &'a CommitFileEntry>,
        modes: &BTreeMap<&'a str, &'static str>,
    ) -> TaskFlowResult<String> {
        type DirTreeEntries<'b> = BTreeMap<
            &'b str,
            (
                BTreeMap<&'b str, &'b CommitFileEntry>,
                BTreeMap<&'b str, &'static str>,
            ),
        >;
        let mut blobs_here: Vec<(&str, &CommitFileEntry, &'static str)> = Vec::new();
        let mut subdirs: DirTreeEntries<'a> = BTreeMap::new();

        for (&rel, &entry) in files {
            let mode = modes.get(rel).copied().unwrap_or("100644");
            if let Some((head, rest)) = rel.split_once('/') {
                let dir_entry = subdirs.entry(head).or_default();
                dir_entry.0.insert(rest, entry);
                if mode != "100644" {
                    dir_entry.1.insert(rest, mode);
                }
            } else {
                blobs_here.push((rel, entry, mode));
            }
        }

        // Git canonical tree entry ordering: file entries sort by `name`, dir entries by `name/`.
        struct RawTreeEntry<'b> {
            sort_key: String,
            mode: &'static str,
            name: &'b str,
            oid_bytes: [u8; 20],
        }

        let mut entries: Vec<RawTreeEntry<'a>> =
            Vec::with_capacity(blobs_here.len() + subdirs.len());
        for (name, entry, mode) in blobs_here {
            if subdirs.contains_key(name) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "path collision between file and directory '{name}'"
                )));
            }
            let oid_bytes = match entry {
                CommitFileEntry::ExistingOid(oid) => hex_decode_oid(oid)?,
                CommitFileEntry::NewBytes(bytes) => {
                    let oid_hex = Self::write_loose_object(repo, GitObjKind::Blob, bytes)?;
                    hex_decode_oid(&oid_hex)?
                }
            };
            entries.push(RawTreeEntry {
                sort_key: name.to_string(),
                mode,
                name,
                oid_bytes,
            });
        }
        for (dir_name, (sub_files, sub_modes)) in subdirs {
            if sub_files.is_empty() {
                continue;
            }
            let sub_oid_hex = Self::write_tree_map(repo, &sub_files, &sub_modes)?;
            entries.push(RawTreeEntry {
                sort_key: format!("{dir_name}/"),
                mode: "40000",
                name: dir_name,
                oid_bytes: hex_decode_oid(&sub_oid_hex)?,
            });
        }
        entries.sort_by(|a, b| a.sort_key.as_bytes().cmp(b.sort_key.as_bytes()));

        let mut raw_tree = Vec::new();
        for e in entries {
            raw_tree.extend_from_slice(e.mode.as_bytes());
            raw_tree.push(b' ');
            raw_tree.extend_from_slice(e.name.as_bytes());
            raw_tree.push(0);
            raw_tree.extend_from_slice(&e.oid_bytes);
        }
        Self::write_loose_object(repo, GitObjKind::Tree, &raw_tree)
    }

    // -------------------------------------------------------------------------
    // Loose Object, Tree, Ref & PACK v2 Engine
    // -------------------------------------------------------------------------

    fn collect_refs(repo: &Path) -> TaskFlowResult<BTreeMap<String, String>> {
        let mut refs = BTreeMap::new();
        let refs_root = repo.join("refs");
        if refs_root.exists() {
            Self::walk_ref_dir(repo, &refs_root, &mut refs)?;
        }
        Ok(refs)
    }

    fn walk_ref_dir(
        repo: &Path,
        dir: &Path,
        out: &mut BTreeMap<String, String>,
    ) -> TaskFlowResult<()> {
        for entry in fs::read_dir(dir).map_err(|e| TaskFlowError::Internal(e.to_string()))? {
            let entry = entry.map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let path = entry.path();
            if path.is_dir() {
                Self::walk_ref_dir(repo, &path, out)?;
            } else if path.is_file() {
                let rel = path
                    .strip_prefix(repo)
                    .map_err(|e| TaskFlowError::Internal(e.to_string()))?
                    .to_string_lossy()
                    .replace('\\', "/");
                let content = fs::read_to_string(&path)
                    .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                let oid = content.trim().to_string();
                if oid.len() == 40 && oid.bytes().all(|b| b.is_ascii_hexdigit()) {
                    out.insert(rel, oid);
                }
            }
        }
        Ok(())
    }

    fn select_advertised_head(
        repo: &Path,
        refs: &BTreeMap<String, String>,
    ) -> (Option<String>, Option<String>) {
        let head_ref = Self::resolve_head_ref(repo).ok().flatten();
        if refs.is_empty() {
            return (
                Some(
                    head_ref
                        .filter(|r| r.starts_with("refs/heads/"))
                        .unwrap_or_else(|| "refs/heads/master".to_string()),
                ),
                None,
            );
        }
        if let Some(ref target) = head_ref
            && target.starts_with("refs/heads/")
            && let Some(oid) = refs.get(target)
        {
            return (Some(target.clone()), Some(oid.clone()));
        }
        if let Some(oid) = refs.get("refs/heads/master") {
            return (Some("refs/heads/master".to_string()), Some(oid.clone()));
        }
        if let Some(oid) = refs.get("refs/heads/main") {
            return (Some("refs/heads/main".to_string()), Some(oid.clone()));
        }
        if let Some((best_ref, best_oid, _)) = refs
            .iter()
            .filter_map(|(name, oid)| {
                if !name.starts_with("refs/heads/ws/") {
                    return None;
                }
                let ep = name
                    .rsplit('/')
                    .next()?
                    .strip_prefix("epoch-")?
                    .parse::<i64>()
                    .ok()?;
                Some((name, oid, ep))
            })
            .max_by(|(name_a, _, ep_a), (name_b, _, ep_b)| {
                ep_a.cmp(ep_b).then_with(|| name_a.cmp(name_b))
            })
        {
            return (Some(best_ref.clone()), Some(best_oid.clone()));
        }
        if let Some((branch, oid)) = refs
            .iter()
            .find(|(name, _)| name.starts_with("refs/heads/"))
        {
            return (Some(branch.clone()), Some(oid.clone()));
        }
        (None, None)
    }

    fn resolve_head_ref(repo: &Path) -> TaskFlowResult<Option<String>> {
        let head_path = repo.join("HEAD");
        if !head_path.exists() {
            return Ok(None);
        }
        let text =
            fs::read_to_string(head_path).map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let trimmed = text.trim();
        if let Some(target) = trimmed.strip_prefix("ref: ") {
            return Ok(Some(target.trim().to_string()));
        }
        Ok(None)
    }

    fn apply_ref_command(repo: &Path, cmd: &RefUpdateCommand) -> TaskFlowResult<()> {
        if !cmd.refname.starts_with("refs/")
            || cmd.refname.contains("..")
            || cmd.refname.contains('\\')
            || cmd.refname.contains('\0')
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid refname {}",
                cmd.refname
            )));
        }

        let ref_path = repo.join(&cmd.refname);
        let current = Self::read_ref_oid_including_packed(repo, &cmd.refname)?
            .unwrap_or_else(|| ZERO_OID.to_string());

        if !cmd.old_oid.eq_ignore_ascii_case(&current) {
            return Err(TaskFlowError::Conflict(format!(
                "stale old_oid for {} (expected {current}, got {})",
                cmd.refname, cmd.old_oid
            )));
        }

        if cmd.new_oid == ZERO_OID {
            if ref_path.exists() {
                fs::remove_file(&ref_path).map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            }
            Self::remove_ref_from_packed_refs(repo, &cmd.refname)?;
            return Ok(());
        }

        if Self::read_loose_object(repo, &cmd.new_oid).is_err() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "missing target object {}",
                cmd.new_oid
            )));
        }

        Self::ensure_loose_ref_file(repo, &cmd.refname, &cmd.new_oid)?;
        if cmd.refname.starts_with("refs/heads/") {
            let head_dangling = match Self::resolve_head_ref(repo).ok().flatten() {
                Some(target) => Self::read_ref_oid_including_packed(repo, &target)
                    .ok()
                    .flatten()
                    .is_none(),
                None => true,
            };
            if head_dangling {
                let head_path = repo.join("HEAD");
                let tmp_head = head_path.with_extension(format!("tmp-{}", Uuid::new_v4().simple()));
                if fs::write(&tmp_head, format!("ref: {}\n", cmd.refname)).is_ok() {
                    let _ = atomic_rename_with_retry(&tmp_head, &head_path);
                } else {
                    let _ = fs::remove_file(&tmp_head);
                }
            }
        }
        Ok(())
    }

    fn object_path(repo: &Path, oid_hex: &str) -> TaskFlowResult<PathBuf> {
        if oid_hex.len() != 40 || !oid_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid object oid '{oid_hex}'"
            )));
        }
        Ok(repo.join("objects").join(&oid_hex[..2]).join(&oid_hex[2..]))
    }

    fn write_loose_object(repo: &Path, kind: GitObjKind, data: &[u8]) -> TaskFlowResult<String> {
        let header = format!("{} {}\0", kind.as_str(), data.len());
        let mut hasher = Sha1::new();
        hasher.update(header.as_bytes());
        hasher.update(data);
        let digest = hasher.finalize();
        let oid_hex = hex_encode(&digest);

        let path = Self::object_path(repo, &oid_hex)?;
        if path.exists() {
            return Ok(oid_hex);
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        }
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
        encoder
            .write_all(header.as_bytes())
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        encoder
            .write_all(data)
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let compressed = encoder
            .finish()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

        let tmp = path.with_extension(format!("tmp-{}", Uuid::new_v4().simple()));
        if let Err(e) = fs::write(&tmp, compressed) {
            let _ = fs::remove_file(&tmp);
            return Err(TaskFlowError::Internal(e.to_string()));
        }
        if let Err(err) = atomic_rename_with_retry(&tmp, &path) {
            let _ = fs::remove_file(&tmp);
            if path.exists() {
                return Ok(oid_hex);
            }
            return Err(TaskFlowError::Internal(err.to_string()));
        }
        Ok(oid_hex)
    }

    fn parse_oid_20(oid_hex: &str) -> Option<[u8; 20]> {
        if oid_hex.len() != 40 || !oid_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let mut out = [0u8; 20];
        let bytes = oid_hex.as_bytes();
        for (i, slot) in out.iter_mut().enumerate() {
            let hi = (bytes[i * 2] as char).to_digit(16)? as u8;
            let lo = (bytes[i * 2 + 1] as char).to_digit(16)? as u8;
            *slot = (hi << 4) | lo;
        }
        Some(out)
    }

    fn find_oid_in_pack_idx(idx_path: &Path, target_oid: &[u8; 20]) -> IdxLookupOutcome {
        let mut file = match fs::File::open(idx_path) {
            Ok(f) => f,
            Err(e) if is_transient_pack_io_error(&e) => return IdxLookupOutcome::TransientError,
            Err(_) => return IdxLookupOutcome::NotFound,
        };
        let file_len = match file.metadata() {
            Ok(m) => m.len(),
            Err(e) if is_transient_pack_io_error(&e) => return IdxLookupOutcome::TransientError,
            Err(_) => return IdxLookupOutcome::NotFound,
        };
        if file_len < 1032 + 40 {
            return IdxLookupOutcome::NotFound;
        }
        let mut hdr = [0u8; 8];
        if let Err(e) = file.read_exact(&mut hdr) {
            return if is_transient_pack_io_error(&e) {
                IdxLookupOutcome::TransientError
            } else {
                IdxLookupOutcome::NotFound
            };
        }
        if hdr[..4] != [0xff, 0x74, 0x4f, 0x63] || hdr[4..8] != [0, 0, 0, 2] {
            return IdxLookupOutcome::NotFound;
        }
        let mut fanout_buf = [0u8; 256 * 4];
        if let Err(e) = file.read_exact(&mut fanout_buf) {
            return if is_transient_pack_io_error(&e) {
                IdxLookupOutcome::TransientError
            } else {
                IdxLookupOutcome::NotFound
            };
        }
        let mut fanout = [0u64; 256];
        let mut prev = 0u64;
        for (i, slot) in fanout.iter_mut().enumerate() {
            let v = u32::from_be_bytes(fanout_buf[i * 4..i * 4 + 4].try_into().unwrap()) as u64;
            if v < prev {
                return IdxLookupOutcome::NotFound;
            }
            prev = v;
            *slot = v;
        }
        let total = fanout[255];
        let names_off = 1032u64;
        let Some(min_len) = total
            .checked_mul(28)
            .and_then(|n| names_off.checked_add(n))
            .and_then(|n| n.checked_add(40))
        else {
            return IdxLookupOutcome::NotFound;
        };
        if file_len < min_len {
            return IdxLookupOutcome::NotFound;
        }
        let first = target_oid[0] as usize;
        let mut lo = if first == 0 { 0 } else { fanout[first - 1] };
        let mut hi = fanout[first];
        if lo >= hi {
            return IdxLookupOutcome::NotFound;
        }
        let mut candidate = [0u8; 20];
        let mut found_idx = None;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let oid_pos = names_off + mid * 20;
            if let Err(e) = file.seek(SeekFrom::Start(oid_pos)) {
                return if is_transient_pack_io_error(&e) {
                    IdxLookupOutcome::TransientError
                } else {
                    IdxLookupOutcome::NotFound
                };
            }
            if let Err(e) = file.read_exact(&mut candidate) {
                return if is_transient_pack_io_error(&e) {
                    IdxLookupOutcome::TransientError
                } else {
                    IdxLookupOutcome::NotFound
                };
            }
            match candidate.cmp(target_oid) {
                std::cmp::Ordering::Equal => {
                    found_idx = Some(mid);
                    break;
                }
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
            }
        }
        let Some(idx) = found_idx else {
            return IdxLookupOutcome::NotFound;
        };
        let offsets_off = names_off + total * 24;
        let off_pos = offsets_off + idx * 4;
        let mut raw_off_buf = [0u8; 4];
        if let Err(e) = file.seek(SeekFrom::Start(off_pos)) {
            return if is_transient_pack_io_error(&e) {
                IdxLookupOutcome::TransientError
            } else {
                IdxLookupOutcome::NotFound
            };
        }
        if let Err(e) = file.read_exact(&mut raw_off_buf) {
            return if is_transient_pack_io_error(&e) {
                IdxLookupOutcome::TransientError
            } else {
                IdxLookupOutcome::NotFound
            };
        }
        let raw_off = u32::from_be_bytes(raw_off_buf);
        if (raw_off & 0x8000_0000) == 0 {
            return IdxLookupOutcome::Found(raw_off as u64);
        }
        let large_idx = (raw_off & 0x7fff_ffff) as u64;
        let large_table_off = names_off + total * 28;
        let Some(large_pos) = large_idx
            .checked_mul(8)
            .and_then(|n| large_table_off.checked_add(n))
        else {
            return IdxLookupOutcome::NotFound;
        };
        if large_pos.saturating_add(8) > file_len - 40 {
            return IdxLookupOutcome::NotFound;
        }
        let mut large_buf = [0u8; 8];
        if let Err(e) = file.seek(SeekFrom::Start(large_pos)) {
            return if is_transient_pack_io_error(&e) {
                IdxLookupOutcome::TransientError
            } else {
                IdxLookupOutcome::NotFound
            };
        }
        if let Err(e) = file.read_exact(&mut large_buf) {
            return if is_transient_pack_io_error(&e) {
                IdxLookupOutcome::TransientError
            } else {
                IdxLookupOutcome::NotFound
            };
        }
        IdxLookupOutcome::Found(u64::from_be_bytes(large_buf))
    }

    fn list_non_temp_pack_idx_names(pack_dir: &Path) -> Vec<String> {
        let Ok(entries) = fs::read_dir(pack_dir) else {
            return Vec::new();
        };
        let mut names = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if is_temp_pack_entry_name(&name) || !name.ends_with(".idx") {
                continue;
            }
            names.push(name);
        }
        names.sort();
        names
    }

    fn locate_packed_object_detailed(repo: &Path, oid_hex: &str) -> PackLocateOutcome {
        let Some(target_oid) = Self::parse_oid_20(oid_hex) else {
            return PackLocateOutcome {
                found: None,
                observed_mutation: false,
                idx_names: Vec::new(),
            };
        };
        let pack_dir = repo.join("objects").join("pack");
        let entries = match fs::read_dir(&pack_dir) {
            Ok(e) => e,
            Err(e) if is_transient_fs_sharing_error(&e) => {
                return PackLocateOutcome {
                    found: None,
                    observed_mutation: true,
                    idx_names: Vec::new(),
                };
            }
            Err(_) => {
                return PackLocateOutcome {
                    found: None,
                    observed_mutation: false,
                    idx_names: Vec::new(),
                };
            }
        };
        let mut observed_mutation = false;
        let mut idx_names: Vec<String> = Vec::new();
        let mut candidates: Vec<(std::time::SystemTime, PathBuf, PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("idx") {
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if is_temp_pack_entry_name(&name) {
                continue;
            }
            idx_names.push(name);
            let pack_path = path.with_extension("pack");
            if !pack_path.is_file() {
                observed_mutation = true;
                continue;
            }
            let mtime = match entry.metadata() {
                Ok(m) => m.modified().unwrap_or(std::time::UNIX_EPOCH),
                Err(e) => {
                    if is_transient_pack_io_error(&e) {
                        observed_mutation = true;
                    }
                    std::time::UNIX_EPOCH
                }
            };
            candidates.push((mtime, path, pack_path));
        }
        idx_names.sort();
        candidates.sort_by_key(|a| std::cmp::Reverse(a.0));
        for (_, idx_path, pack_path) in candidates {
            match Self::find_oid_in_pack_idx(&idx_path, &target_oid) {
                IdxLookupOutcome::Found(offset) => {
                    return PackLocateOutcome {
                        found: Some((pack_path, offset)),
                        observed_mutation,
                        idx_names,
                    };
                }
                IdxLookupOutcome::TransientError => {
                    observed_mutation = true;
                }
                IdxLookupOutcome::NotFound => {}
            }
        }
        PackLocateOutcome {
            found: None,
            observed_mutation,
            idx_names,
        }
    }

    #[cfg(test)]
    fn locate_packed_object(repo: &Path, oid_hex: &str) -> TaskFlowResult<Option<(PathBuf, u64)>> {
        Ok(Self::locate_packed_object_detailed(repo, oid_hex).found)
    }

    fn should_retry_pack_miss(repo: &Path, loose_path: &Path, locate: &PackLocateOutcome) -> bool {
        if locate.observed_mutation || loose_path.exists() {
            return true;
        }
        let pack_dir = repo.join("objects").join("pack");
        Self::list_non_temp_pack_idx_names(&pack_dir) != locate.idx_names
    }

    fn open_validated_pack_file(pack_path: &Path) -> Result<(fs::File, u64), PackOpenError> {
        let mut file = match fs::File::open(pack_path) {
            Ok(f) => f,
            Err(e) if is_transient_pack_io_error(&e) => {
                return Err(PackOpenError::Disappeared);
            }
            Err(e) => {
                return Err(PackOpenError::Fatal(TaskFlowError::GitSyncFailed(format!(
                    "open pack {:?} failed: {e}",
                    pack_path
                ))));
            }
        };
        let file_len = match file.metadata() {
            Ok(m) => m.len(),
            Err(e) => {
                return Err(PackOpenError::Fatal(TaskFlowError::GitSyncFailed(format!(
                    "stat pack {:?} failed: {e}",
                    pack_path
                ))));
            }
        };
        if file_len < 32 {
            return Err(PackOpenError::Fatal(TaskFlowError::GitSyncFailed(format!(
                "invalid pack length {file_len} in {:?}",
                pack_path
            ))));
        }
        let mut hdr = [0u8; 8];
        if let Err(e) = file.read_exact(&mut hdr) {
            return Err(PackOpenError::Fatal(TaskFlowError::GitSyncFailed(format!(
                "read pack header {:?} failed: {e}",
                pack_path
            ))));
        }
        if &hdr[..4] != b"PACK" || u32::from_be_bytes(hdr[4..8].try_into().unwrap()) != 2 {
            return Err(PackOpenError::Fatal(TaskFlowError::GitSyncFailed(format!(
                "unsupported pack format in {:?}",
                pack_path
            ))));
        }
        Ok((file, file_len))
    }

    fn seek_pack_entry(
        file: fs::File,
        file_len: u64,
        pack_path: &Path,
        offset: u64,
    ) -> TaskFlowResult<(BufReader<fs::File>, u8, u64)> {
        if offset < 12 || offset >= file_len - 20 {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "invalid pack offset {offset} in {:?}",
                pack_path
            )));
        }
        let mut file = file;
        file.seek(SeekFrom::Start(offset)).map_err(|e| {
            TaskFlowError::GitSyncFailed(format!("seek pack {:?} failed: {e}", pack_path))
        })?;
        let mut reader = BufReader::new(file);
        let (obj_type, size) = Self::read_pack_entry_header(&mut reader)?;
        Ok((reader, obj_type, size))
    }

    fn read_pack_entry_header(reader: &mut BufReader<fs::File>) -> TaskFlowResult<(u8, u64)> {
        let mut b = [0u8; 1];
        reader
            .read_exact(&mut b)
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("truncated pack header: {e}")))?;
        let obj_type = (b[0] >> 4) & 0x07;
        let mut size = (b[0] & 0x0f) as u64;
        let mut shift = 4u32;
        let mut cont = (b[0] & 0x80) != 0;
        while cont {
            reader.read_exact(&mut b).map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("truncated pack header varint: {e}"))
            })?;
            if shift >= 64 || (shift == 60 && (b[0] & 0x70) != 0) {
                return Err(TaskFlowError::GitSyncFailed(
                    "pack entry header size overflow".into(),
                ));
            }
            size |= ((b[0] & 0x7f) as u64) << shift;
            shift += 7;
            cont = (b[0] & 0x80) != 0;
        }
        Ok((obj_type, size))
    }

    fn read_ofs_delta_back_offset(reader: &mut BufReader<fs::File>) -> TaskFlowResult<u64> {
        let mut b = [0u8; 1];
        reader
            .read_exact(&mut b)
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("truncated OFS_DELTA: {e}")))?;
        let mut back_off = (b[0] & 0x7f) as u64;
        while (b[0] & 0x80) != 0 {
            reader
                .read_exact(&mut b)
                .map_err(|e| TaskFlowError::GitSyncFailed(format!("truncated OFS_DELTA: {e}")))?;
            back_off = back_off
                .checked_add(1)
                .and_then(|v| v.checked_shl(7))
                .map(|v| v | ((b[0] & 0x7f) as u64))
                .ok_or_else(|| TaskFlowError::GitSyncFailed("OFS_DELTA offset overflow".into()))?;
        }
        Ok(back_off)
    }

    fn read_pack_zlib_exact(
        reader: &mut BufReader<fs::File>,
        expected_size: u64,
        max_obj_bytes: usize,
        label: &str,
    ) -> TaskFlowResult<Vec<u8>> {
        if expected_size > max_obj_bytes as u64 {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "packed object {label} size {expected_size} exceeds limit {max_obj_bytes}"
            )));
        }
        let expected = expected_size as usize;
        let mut decoder = ZlibDecoder::new(reader);
        let mut out = Vec::with_capacity(expected.min(64 * 1024));
        decoder
            .by_ref()
            .take(expected_size.saturating_add(1))
            .read_to_end(&mut out)
            .map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("corrupt packed object {label}: {e}"))
            })?;
        if out.len() != expected {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "packed object {label} size mismatch: expected {expected}, got {}",
                out.len()
            )));
        }
        Ok(out)
    }

    fn read_pack_delta_dst_size(reader: &mut BufReader<fs::File>) -> TaskFlowResult<u64> {
        let mut decoder = ZlibDecoder::new(reader);
        let mut hdr = Vec::with_capacity(64);
        let mut chunk = [0u8; 64];
        while hdr.len() < 64 {
            let n = Self::read_retry_eintr(&mut decoder, &mut chunk).map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("corrupt packed delta header: {e}"))
            })?;
            if n == 0 {
                break;
            }
            let take = n.min(64 - hdr.len());
            hdr.extend_from_slice(&chunk[..take]);
        }
        let (_, next_pos) = read_delta_varint(&hdr, 0)?;
        let (dst_size, _) = read_delta_varint(&hdr, next_pos)?;
        Ok(dst_size as u64)
    }

    fn read_packed_object_from_file(
        repo: &Path,
        mut file: fs::File,
        file_len: u64,
        pack_path: &Path,
        mut offset: u64,
        max_obj_bytes: usize,
        depth: usize,
    ) -> TaskFlowResult<(GitObjKind, Vec<u8>)> {
        let mut deltas: Vec<Vec<u8>> = Vec::new();
        let (kind, mut data) = loop {
            if depth + deltas.len() > MAX_PACK_DELTA_DEPTH {
                return Err(TaskFlowError::GitSyncFailed(
                    "pack delta chain depth limit exceeded".into(),
                ));
            }
            let (mut reader, obj_type, size) =
                Self::seek_pack_entry(file, file_len, pack_path, offset)?;
            let label = format!("{}:{}", pack_path.display(), offset);
            match obj_type {
                1..=4 => {
                    let kind = match obj_type {
                        1 => GitObjKind::Commit,
                        2 => GitObjKind::Tree,
                        3 => GitObjKind::Blob,
                        4 => GitObjKind::Tag,
                        _ => unreachable!(),
                    };
                    let base =
                        Self::read_pack_zlib_exact(&mut reader, size, max_obj_bytes, &label)?;
                    break (kind, base);
                }
                6 => {
                    let back_off = Self::read_ofs_delta_back_offset(&mut reader)?;
                    let base_offset = offset.checked_sub(back_off).ok_or_else(|| {
                        TaskFlowError::GitSyncFailed("invalid OFS_DELTA back offset".into())
                    })?;
                    if base_offset < 12 || base_offset >= offset {
                        return Err(TaskFlowError::GitSyncFailed(
                            "OFS_DELTA base offset out of bounds".into(),
                        ));
                    }
                    let delta =
                        Self::read_pack_zlib_exact(&mut reader, size, max_obj_bytes, &label)?;
                    deltas.push(delta);
                    file = reader.into_inner();
                    offset = base_offset;
                }
                7 => {
                    let mut base_oid_raw = [0u8; 20];
                    reader.read_exact(&mut base_oid_raw).map_err(|e| {
                        TaskFlowError::GitSyncFailed(format!("truncated REF_DELTA base oid: {e}"))
                    })?;
                    let base_oid = hex_encode(&base_oid_raw);
                    let delta =
                        Self::read_pack_zlib_exact(&mut reader, size, max_obj_bytes, &label)?;
                    deltas.push(delta);
                    drop(reader);
                    let (kind, base_bytes) = Self::read_object_with_depth(
                        repo,
                        &base_oid,
                        max_obj_bytes,
                        depth + deltas.len(),
                    )?;
                    break (kind, base_bytes);
                }
                other => {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "unsupported packed object type {other}"
                    )));
                }
            }
        };
        for delta in deltas.into_iter().rev() {
            data = apply_git_delta(&data, &delta, max_obj_bytes)?;
        }
        Ok((kind, data))
    }

    fn read_packed_object_header_from_file(
        repo: &Path,
        mut file: fs::File,
        file_len: u64,
        pack_path: &Path,
        mut offset: u64,
        depth: usize,
    ) -> TaskFlowResult<(GitObjKind, u64)> {
        let mut hops = 0usize;
        let mut first_dst_size: Option<u64> = None;
        loop {
            if depth + hops > MAX_PACK_DELTA_DEPTH {
                return Err(TaskFlowError::GitSyncFailed(
                    "pack delta chain depth limit exceeded".into(),
                ));
            }
            let (mut reader, obj_type, size) =
                Self::seek_pack_entry(file, file_len, pack_path, offset)?;
            match obj_type {
                1..=4 => {
                    let kind = match obj_type {
                        1 => GitObjKind::Commit,
                        2 => GitObjKind::Tree,
                        3 => GitObjKind::Blob,
                        4 => GitObjKind::Tag,
                        _ => unreachable!(),
                    };
                    return Ok((kind, first_dst_size.unwrap_or(size)));
                }
                6 => {
                    let back_off = Self::read_ofs_delta_back_offset(&mut reader)?;
                    let base_offset = offset.checked_sub(back_off).ok_or_else(|| {
                        TaskFlowError::GitSyncFailed("invalid OFS_DELTA back offset".into())
                    })?;
                    if base_offset < 12 || base_offset >= offset {
                        return Err(TaskFlowError::GitSyncFailed(
                            "OFS_DELTA base offset out of bounds".into(),
                        ));
                    }
                    if first_dst_size.is_none() {
                        first_dst_size = Some(Self::read_pack_delta_dst_size(&mut reader)?);
                    }
                    file = reader.into_inner();
                    offset = base_offset;
                    hops += 1;
                }
                7 => {
                    let mut base_oid_raw = [0u8; 20];
                    reader.read_exact(&mut base_oid_raw).map_err(|e| {
                        TaskFlowError::GitSyncFailed(format!("truncated REF_DELTA base oid: {e}"))
                    })?;
                    let base_oid = hex_encode(&base_oid_raw);
                    if first_dst_size.is_none() {
                        first_dst_size = Some(Self::read_pack_delta_dst_size(&mut reader)?);
                    }
                    drop(reader);
                    let (kind, _) =
                        Self::read_object_header_with_depth(repo, &base_oid, depth + hops + 1)?;
                    return Ok((kind, first_dst_size.unwrap_or(0)));
                }
                other => {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "unsupported packed object type {other}"
                    )));
                }
            }
        }
    }

    fn read_object_with_depth(
        repo: &Path,
        oid_hex: &str,
        max_obj_bytes: usize,
        depth: usize,
    ) -> TaskFlowResult<(GitObjKind, Vec<u8>)> {
        let path = Self::object_path(repo, oid_hex)?;
        let compressed = 'resolve: {
            for attempt in 0..3 {
                match fs::read(&path) {
                    Ok(bytes) => break 'resolve bytes,
                    Err(e) if is_transient_pack_io_error(&e) => {
                        let locate = Self::locate_packed_object_detailed(repo, oid_hex);
                        if let Some((pack_path, offset)) = locate.found {
                            match Self::open_validated_pack_file(&pack_path) {
                                Ok((file, file_len)) => {
                                    return Self::read_packed_object_from_file(
                                        repo,
                                        file,
                                        file_len,
                                        &pack_path,
                                        offset,
                                        max_obj_bytes,
                                        depth,
                                    );
                                }
                                Err(PackOpenError::Disappeared) if attempt < 2 => continue,
                                Err(PackOpenError::Disappeared) => {
                                    return Err(TaskFlowError::GitSyncFailed(format!(
                                        "pack {:?} disappeared during read of {oid_hex}",
                                        pack_path
                                    )));
                                }
                                Err(PackOpenError::Fatal(err)) => return Err(err),
                            }
                        } else if attempt < 2 && Self::should_retry_pack_miss(repo, &path, &locate)
                        {
                            continue;
                        } else {
                            return Err(TaskFlowError::NotFound(format!(
                                "git object {oid_hex} not found"
                            )));
                        }
                    }
                    Err(e) => return Err(TaskFlowError::Internal(e.to_string())),
                }
            }
            return Err(TaskFlowError::NotFound(format!(
                "git object {oid_hex} not found"
            )));
        };
        let mut decoder = ZlibDecoder::new(&compressed[..]);
        let mut raw = Vec::new();
        decoder.read_to_end(&mut raw).map_err(|e| {
            TaskFlowError::GitSyncFailed(format!("corrupt loose object {oid_hex}: {e}"))
        })?;

        let nul_pos = raw
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| TaskFlowError::GitSyncFailed("invalid loose object header".into()))?;
        let header_str = std::str::from_utf8(&raw[..nul_pos])
            .map_err(|_| TaskFlowError::GitSyncFailed("non-utf8 git object header".into()))?;
        let (kind_str, size_str) = header_str
            .split_once(' ')
            .ok_or_else(|| TaskFlowError::GitSyncFailed("malformed git object header".into()))?;
        let kind = GitObjKind::parse(kind_str).ok_or_else(|| {
            TaskFlowError::GitSyncFailed(format!("unknown git object kind '{kind_str}'"))
        })?;
        let expected_size: usize = size_str
            .parse()
            .map_err(|_| TaskFlowError::GitSyncFailed("invalid git object size".into()))?;
        let content = raw[nul_pos + 1..].to_vec();
        if content.len() != expected_size {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "git object {oid_hex} size mismatch"
            )));
        }
        Ok((kind, content))
    }

    fn read_object_header_with_depth(
        repo: &Path,
        oid_hex: &str,
        depth: usize,
    ) -> TaskFlowResult<(GitObjKind, u64)> {
        let path = Self::object_path(repo, oid_hex)?;
        let file = 'resolve: {
            for attempt in 0..3 {
                match fs::File::open(&path) {
                    Ok(f) => break 'resolve f,
                    Err(e) if is_transient_pack_io_error(&e) => {
                        let locate = Self::locate_packed_object_detailed(repo, oid_hex);
                        if let Some((pack_path, offset)) = locate.found {
                            match Self::open_validated_pack_file(&pack_path) {
                                Ok((file, file_len)) => {
                                    return Self::read_packed_object_header_from_file(
                                        repo, file, file_len, &pack_path, offset, depth,
                                    );
                                }
                                Err(PackOpenError::Disappeared) if attempt < 2 => continue,
                                Err(PackOpenError::Disappeared) => {
                                    return Err(TaskFlowError::GitSyncFailed(format!(
                                        "pack {:?} disappeared during header read of {oid_hex}",
                                        pack_path
                                    )));
                                }
                                Err(PackOpenError::Fatal(err)) => return Err(err),
                            }
                        } else if attempt < 2 && Self::should_retry_pack_miss(repo, &path, &locate)
                        {
                            continue;
                        } else {
                            return Err(TaskFlowError::NotFound(format!(
                                "git object {oid_hex} not found"
                            )));
                        }
                    }
                    Err(e) => return Err(TaskFlowError::Internal(e.to_string())),
                }
            }
            return Err(TaskFlowError::NotFound(format!(
                "git object {oid_hex} not found"
            )));
        };
        let mut decoder = ZlibDecoder::new(std::io::BufReader::new(file));
        let mut hdr = Vec::with_capacity(64);
        let mut chunk = [0u8; 64];
        loop {
            let n = Self::read_retry_eintr(&mut decoder, &mut chunk).map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("corrupt loose object {oid_hex}: {e}"))
            })?;
            if n == 0 {
                return Err(TaskFlowError::GitSyncFailed(
                    "invalid loose object header".into(),
                ));
            }
            hdr.extend_from_slice(&chunk[..n]);
            if let Some(nul_pos) = hdr.iter().position(|&b| b == 0) {
                let header_str = std::str::from_utf8(&hdr[..nul_pos]).map_err(|_| {
                    TaskFlowError::GitSyncFailed("non-utf8 git object header".into())
                })?;
                let (kind_str, size_str) = header_str.split_once(' ').ok_or_else(|| {
                    TaskFlowError::GitSyncFailed("malformed git object header".into())
                })?;
                let kind = GitObjKind::parse(kind_str).ok_or_else(|| {
                    TaskFlowError::GitSyncFailed(format!("unknown git object kind '{kind_str}'"))
                })?;
                let expected_size: u64 = size_str
                    .parse()
                    .map_err(|_| TaskFlowError::GitSyncFailed("invalid git object size".into()))?;
                return Ok((kind, expected_size));
            }
            if hdr.len() > 256 {
                return Err(TaskFlowError::GitSyncFailed(
                    "oversized git object header".into(),
                ));
            }
        }
    }

    fn read_loose_object(repo: &Path, oid_hex: &str) -> TaskFlowResult<(GitObjKind, Vec<u8>)> {
        Self::read_object_with_depth(repo, oid_hex, MAX_PACKED_OBJECT_BYTES, 0)
    }

    fn read_retry_eintr(reader: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            match reader.read(buf) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }

    fn read_loose_object_header(repo: &Path, oid_hex: &str) -> TaskFlowResult<(GitObjKind, u64)> {
        Self::read_object_header_with_depth(repo, oid_hex, 0)
    }

    fn read_commit_entry_bytes(repo: &Path, entry: &CommitFileEntry) -> TaskFlowResult<Vec<u8>> {
        match entry {
            CommitFileEntry::NewBytes(bytes) => Ok(bytes.clone()),
            CommitFileEntry::ExistingOid(oid) => {
                let (kind, data) = Self::read_loose_object(repo, oid)?;
                if kind != GitObjKind::Blob {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "expected blob for {oid}"
                    )));
                }
                Ok(data)
            }
        }
    }

    fn stream_loose_blob_with(
        repo: &Path,
        oid_hex: &str,
        mut on_part: impl FnMut(Option<u64>, &[u8]),
    ) -> TaskFlowResult<()> {
        enum BlobStreamSource {
            Loose(fs::File),
            Packed {
                pack_path: PathBuf,
                offset: u64,
                file: fs::File,
                file_len: u64,
            },
        }

        let path = Self::object_path(repo, oid_hex)?;
        let source = 'resolve: {
            for attempt in 0..3 {
                match fs::File::open(&path) {
                    Ok(f) => break 'resolve BlobStreamSource::Loose(f),
                    Err(e) if is_transient_pack_io_error(&e) => {
                        let locate = Self::locate_packed_object_detailed(repo, oid_hex);
                        if let Some((pack_path, offset)) = locate.found {
                            match Self::open_validated_pack_file(&pack_path) {
                                Ok((file, file_len)) => {
                                    break 'resolve BlobStreamSource::Packed {
                                        pack_path,
                                        offset,
                                        file,
                                        file_len,
                                    };
                                }
                                Err(PackOpenError::Disappeared) if attempt < 2 => continue,
                                Err(PackOpenError::Disappeared) => {
                                    return Err(TaskFlowError::GitSyncFailed(format!(
                                        "pack {:?} disappeared during stream of {oid_hex}",
                                        pack_path
                                    )));
                                }
                                Err(PackOpenError::Fatal(err)) => return Err(err),
                            }
                        } else if attempt < 2 && Self::should_retry_pack_miss(repo, &path, &locate)
                        {
                            continue;
                        } else {
                            return Err(TaskFlowError::NotFound(format!(
                                "git object {oid_hex} not found"
                            )));
                        }
                    }
                    Err(e) => return Err(TaskFlowError::Internal(e.to_string())),
                }
            }
            return Err(TaskFlowError::NotFound(format!(
                "git object {oid_hex} not found"
            )));
        };
        let file = match source {
            BlobStreamSource::Loose(f) => f,
            BlobStreamSource::Packed {
                pack_path,
                offset,
                file: pack_file,
                file_len,
            } => {
                let (reader, obj_type, size) =
                    Self::seek_pack_entry(pack_file, file_len, &pack_path, offset)?;
                if obj_type == 3 {
                    let mut decoder = ZlibDecoder::new(reader);
                    on_part(Some(size), &[]);
                    let mut read_total: u64 = 0;
                    let mut stream_buf = [0u8; 64 * 1024];
                    loop {
                        match Self::read_retry_eintr(&mut decoder, &mut stream_buf) {
                            Ok(0) => break,
                            Ok(n) => {
                                read_total = read_total.saturating_add(n as u64);
                                if read_total > size {
                                    return Err(TaskFlowError::GitSyncFailed(format!(
                                        "packed blob {oid_hex} size mismatch"
                                    )));
                                }
                                on_part(None, &stream_buf[..n]);
                            }
                            Err(e) => {
                                return Err(TaskFlowError::GitSyncFailed(format!(
                                    "corrupt packed blob {oid_hex}: {e}"
                                )));
                            }
                        }
                    }
                    if read_total != size {
                        return Err(TaskFlowError::GitSyncFailed(format!(
                            "packed blob {oid_hex} size mismatch"
                        )));
                    }
                    return Ok(());
                }
                let raw_file = reader.into_inner();
                let (kind, data) = Self::read_packed_object_from_file(
                    repo,
                    raw_file,
                    file_len,
                    &pack_path,
                    offset,
                    MAX_PACKED_OBJECT_BYTES,
                    0,
                )?;
                if kind != GitObjKind::Blob {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "expected blob for {oid_hex}"
                    )));
                }
                on_part(Some(data.len() as u64), &[]);
                for chunk in data.chunks(64 * 1024) {
                    on_part(None, chunk);
                }
                return Ok(());
            }
        };
        let mut decoder = ZlibDecoder::new(std::io::BufReader::new(file));
        let mut hdr = Vec::with_capacity(64);
        let mut chunk = [0u8; 64];
        let (expected_size, remainder_start) = loop {
            let n = Self::read_retry_eintr(&mut decoder, &mut chunk).map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("corrupt loose object {oid_hex}: {e}"))
            })?;
            if n == 0 {
                return Err(TaskFlowError::GitSyncFailed(
                    "invalid loose object header".into(),
                ));
            }
            hdr.extend_from_slice(&chunk[..n]);
            if let Some(nul_pos) = hdr.iter().position(|&b| b == 0) {
                let header_str = std::str::from_utf8(&hdr[..nul_pos]).map_err(|_| {
                    TaskFlowError::GitSyncFailed("non-utf8 git object header".into())
                })?;
                let (kind_str, size_str) = header_str.split_once(' ').ok_or_else(|| {
                    TaskFlowError::GitSyncFailed("malformed git object header".into())
                })?;
                let kind = GitObjKind::parse(kind_str).ok_or_else(|| {
                    TaskFlowError::GitSyncFailed(format!("unknown git object kind '{kind_str}'"))
                })?;
                if kind != GitObjKind::Blob {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "expected blob for {oid_hex}"
                    )));
                }
                let expected_size: u64 = size_str
                    .parse()
                    .map_err(|_| TaskFlowError::GitSyncFailed("invalid git object size".into()))?;
                break (expected_size, nul_pos + 1);
            }
            if hdr.len() > 256 {
                return Err(TaskFlowError::GitSyncFailed(
                    "oversized git object header".into(),
                ));
            }
        };
        on_part(Some(expected_size), &[]);
        let tail = &hdr[remainder_start..];
        let mut read_total: u64 = tail.len() as u64;
        if read_total > expected_size {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "git object {oid_hex} size mismatch"
            )));
        }
        if !tail.is_empty() {
            on_part(None, tail);
        }
        let mut stream_buf = [0u8; 64 * 1024];
        loop {
            match Self::read_retry_eintr(&mut decoder, &mut stream_buf) {
                Ok(0) => break,
                Ok(n) => {
                    read_total = read_total.saturating_add(n as u64);
                    if read_total > expected_size {
                        return Err(TaskFlowError::GitSyncFailed(format!(
                            "git object {oid_hex} size mismatch"
                        )));
                    }
                    on_part(None, &stream_buf[..n]);
                }
                Err(e) => {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "corrupt loose object {oid_hex}: {e}"
                    )));
                }
            }
        }
        if read_total != expected_size {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "git object {oid_hex} size mismatch"
            )));
        }
        Ok(())
    }

    fn stream_loose_blob_sha256(repo: &Path, oid_hex: &str) -> TaskFlowResult<String> {
        let mut hasher = Sha256::new();
        Self::stream_loose_blob_with(repo, oid_hex, |_, chunk| {
            if !chunk.is_empty() {
                hasher.update(chunk);
            }
        })?;
        Ok(hex_encode(&hasher.finalize()))
    }

    fn compute_context_digest_from_entries(
        repo: &Path,
        files: &BTreeMap<String, CommitFileEntry>,
    ) -> TaskFlowResult<String> {
        let mut hasher = Sha256::new();
        for (rel, entry) in files {
            if is_context_digest_excluded_path(rel) {
                continue;
            }
            match entry {
                CommitFileEntry::NewBytes(bytes) => {
                    hasher.update(rel.as_bytes());
                    hasher.update([0u8]);
                    hasher.update((bytes.len() as u64).to_be_bytes());
                    hasher.update([0u8]);
                    hasher.update(bytes);
                }
                CommitFileEntry::ExistingOid(oid) => {
                    Self::stream_loose_blob_with(repo, oid, |maybe_len, chunk| {
                        if let Some(len) = maybe_len {
                            hasher.update(rel.as_bytes());
                            hasher.update([0u8]);
                            hasher.update(len.to_be_bytes());
                            hasher.update([0u8]);
                        }
                        if !chunk.is_empty() {
                            hasher.update(chunk);
                        }
                    })?;
                }
            }
        }
        Ok(hex_encode(&hasher.finalize()))
    }

    fn commit_tree_oid(repo: &Path, commit_oid: &str) -> TaskFlowResult<String> {
        let (kind, data) = Self::read_loose_object(repo, commit_oid)?;
        if kind != GitObjKind::Commit {
            return Err(TaskFlowError::InvalidRequest(format!(
                "object {commit_oid} is not a commit"
            )));
        }
        let text = String::from_utf8_lossy(&data);
        for line in text.lines() {
            if let Some(tree) = line.strip_prefix("tree ") {
                return Ok(tree.trim().to_string());
            }
            if line.is_empty() {
                break;
            }
        }
        Err(TaskFlowError::GitSyncFailed(format!(
            "commit {commit_oid} missing tree header"
        )))
    }

    fn parse_tree_entries(data: &[u8]) -> TaskFlowResult<Vec<(String, String, String)>> {
        let mut out = Vec::new();
        let mut pos = 0usize;
        while pos < data.len() {
            let space_pos = data[pos..]
                .iter()
                .position(|&b| b == b' ')
                .ok_or_else(|| TaskFlowError::GitSyncFailed("malformed git tree mode".into()))?;
            let mode = std::str::from_utf8(&data[pos..pos + space_pos])
                .map_err(|_| TaskFlowError::GitSyncFailed("non-utf8 tree mode".into()))?
                .to_string();
            pos += space_pos + 1;

            let nul_pos = data[pos..]
                .iter()
                .position(|&b| b == 0)
                .ok_or_else(|| TaskFlowError::GitSyncFailed("malformed git tree name".into()))?;
            let name = std::str::from_utf8(&data[pos..pos + nul_pos])
                .map_err(|_| TaskFlowError::GitSyncFailed("non-utf8 tree entry name".into()))?
                .to_string();
            pos += nul_pos + 1;

            if pos + 20 > data.len() {
                return Err(TaskFlowError::GitSyncFailed(
                    "truncated git tree sha1".into(),
                ));
            }
            let oid = hex_encode(&data[pos..pos + 20]);
            pos += 20;
            out.push((mode, name, oid));
        }
        Ok(out)
    }

    fn walk_tree_entries(
        repo: &Path,
        tree_oid: &str,
        prefix: &str,
        out: &mut Vec<ContextFileEntry>,
    ) -> TaskFlowResult<()> {
        let (kind, data) = Self::read_loose_object(repo, tree_oid)?;
        if kind != GitObjKind::Tree {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "expected tree for {tree_oid}"
            )));
        }
        for (mode, name, oid) in Self::parse_tree_entries(&data)? {
            let full_path = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            if mode == "40000" || mode == "040000" {
                Self::walk_tree_entries(repo, &oid, &full_path, out)?;
            } else if let Ok((GitObjKind::Blob, size_bytes)) =
                Self::read_loose_object_header(repo, &oid)
            {
                out.push(ContextFileEntry {
                    path: full_path,
                    size_bytes,
                });
            }
        }
        Ok(())
    }

    fn walk_tree_blobs(
        repo: &Path,
        tree_oid: &str,
        prefix: &str,
        out: &mut Vec<BuiltinGitTreeBlobEntry>,
    ) -> TaskFlowResult<()> {
        let (kind, data) = Self::read_loose_object(repo, tree_oid)?;
        if kind != GitObjKind::Tree {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "expected tree for {tree_oid}"
            )));
        }
        for (mode, name, oid) in Self::parse_tree_entries(&data)? {
            let full_path = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            if mode == "40000" || mode == "040000" {
                Self::walk_tree_blobs(repo, &oid, &full_path, out)?;
            } else if mode == "160000" {
                continue;
            } else if mode == "120000" {
                out.push(BuiltinGitTreeBlobEntry {
                    path: full_path,
                    mode,
                    oid,
                    size_bytes: 0,
                });
            } else if let Ok((GitObjKind::Blob, size_bytes)) =
                Self::read_loose_object_header(repo, &oid)
            {
                out.push(BuiltinGitTreeBlobEntry {
                    path: full_path,
                    mode,
                    oid,
                    size_bytes,
                });
            }
        }
        Ok(())
    }

    fn find_blob_mode_in_tree(
        repo: &Path,
        tree_oid: &str,
        rel_path: &str,
    ) -> TaskFlowResult<Option<(String, Vec<u8>)>> {
        let mut parts = rel_path.splitn(2, '/');
        let head = parts.next().unwrap_or("");
        let rest = parts.next();
        let (kind, data) = Self::read_loose_object(repo, tree_oid)?;
        if kind != GitObjKind::Tree {
            return Ok(None);
        }
        for (mode, name, oid) in Self::parse_tree_entries(&data)? {
            if name == head {
                match rest {
                    Some(sub) => {
                        if mode == "40000" || mode == "040000" {
                            return Self::find_blob_mode_in_tree(repo, &oid, sub);
                        }
                        return Ok(None);
                    }
                    None => {
                        if mode != "40000" && mode != "040000" {
                            let (bkind, bytes) = Self::read_loose_object(repo, &oid)?;
                            if bkind == GitObjKind::Blob {
                                return Ok(Some((mode, bytes)));
                            }
                        }
                        return Ok(None);
                    }
                }
            }
        }
        Ok(None)
    }

    fn find_blob_in_tree(
        repo: &Path,
        tree_oid: &str,
        rel_path: &str,
    ) -> TaskFlowResult<Option<Vec<u8>>> {
        let mut parts = rel_path.splitn(2, '/');
        let head = parts.next().unwrap_or("");
        let rest = parts.next();
        let (kind, data) = Self::read_loose_object(repo, tree_oid)?;
        if kind != GitObjKind::Tree {
            return Ok(None);
        }
        for (mode, name, oid) in Self::parse_tree_entries(&data)? {
            if name == head {
                match rest {
                    Some(sub) => {
                        if mode == "40000" || mode == "040000" {
                            return Self::find_blob_in_tree(repo, &oid, sub);
                        }
                        return Ok(None);
                    }
                    None => {
                        if mode != "40000" && mode != "040000" {
                            let (bkind, bytes) = Self::read_loose_object(repo, &oid)?;
                            if bkind == GitObjKind::Blob {
                                return Ok(Some(bytes));
                            }
                        }
                        return Ok(None);
                    }
                }
            }
        }
        Ok(None)
    }

    fn find_tree_oid(repo: &Path, tree_oid: &str, rel_dir: &str) -> TaskFlowResult<Option<String>> {
        let mut cur_oid = tree_oid.to_string();
        for seg in rel_dir.split('/').filter(|s| !s.is_empty()) {
            let (kind, data) = Self::read_loose_object(repo, &cur_oid)?;
            if kind != GitObjKind::Tree {
                return Ok(None);
            }
            let Some((_, _, child_oid)) = Self::parse_tree_entries(&data)?
                .into_iter()
                .find(|(mode, name, _)| name == seg && (mode == "40000" || mode == "040000"))
            else {
                return Ok(None);
            };
            cur_oid = child_oid;
        }
        Ok(Some(cur_oid))
    }

    fn tree_has_visible_child(repo: &Path, tree_oid: &str, include_hidden: bool) -> bool {
        let Ok((GitObjKind::Tree, data)) = Self::read_loose_object(repo, tree_oid) else {
            return false;
        };
        let Ok(entries) = Self::parse_tree_entries(&data) else {
            return false;
        };
        entries.into_iter().any(|(_, name, _)| {
            !name.eq_ignore_ascii_case(".git") && (include_hidden || !name.starts_with('.'))
        })
    }

    fn collect_reachable_object_oids(
        repo: &Path,
        roots: &[String],
        stop_at: &HashSet<String>,
        cancel_check: impl Fn() -> bool,
    ) -> TaskFlowResult<Vec<String>> {
        let mut excluded = HashSet::new();
        let mut stop_queue: VecDeque<String> = stop_at.iter().cloned().collect();
        let mut step = 0usize;
        while let Some(oid) = stop_queue.pop_front() {
            step = step.wrapping_add(1);
            if step % 64 == 0 && cancel_check() {
                return Err(TaskFlowError::GitSyncFailed(
                    "upload-pack cancelled by client".into(),
                ));
            }
            if !excluded.insert(oid.clone()) {
                continue;
            }
            if let Ok((kind, data)) = Self::read_loose_object(repo, &oid) {
                match kind {
                    GitObjKind::Commit => {
                        let text = String::from_utf8_lossy(&data);
                        for line in text.lines() {
                            if let Some(t) = line.strip_prefix("tree ") {
                                stop_queue.push_back(t.trim().to_string());
                            } else if let Some(p) = line.strip_prefix("parent ") {
                                stop_queue.push_back(p.trim().to_string());
                            } else if line.is_empty() {
                                break;
                            }
                        }
                    }
                    GitObjKind::Tree => {
                        if let Ok(entries) = Self::parse_tree_entries(&data) {
                            for (mode, _, child_oid) in entries {
                                if mode == "40000" || mode == "040000" {
                                    stop_queue.push_back(child_oid);
                                } else if mode != "160000" {
                                    excluded.insert(child_oid);
                                }
                            }
                        }
                    }
                    GitObjKind::Tag => {
                        let text = String::from_utf8_lossy(&data);
                        for line in text.lines() {
                            if let Some(obj) = line.strip_prefix("object ") {
                                stop_queue.push_back(obj.trim().to_string());
                                break;
                            }
                        }
                    }
                    GitObjKind::Blob => {}
                }
            }
        }

        let mut seen = HashSet::new();
        let mut queue: VecDeque<String> = roots.iter().cloned().collect();
        let mut oids = Vec::new();

        while let Some(oid) = queue.pop_front() {
            step = step.wrapping_add(1);
            if step % 64 == 0 && cancel_check() {
                return Err(TaskFlowError::GitSyncFailed(
                    "upload-pack cancelled by client".into(),
                ));
            }
            if excluded.contains(&oid) || !seen.insert(oid.clone()) {
                continue;
            }
            let (kind, data) = Self::read_loose_object(repo, &oid)?;
            match kind {
                GitObjKind::Commit => {
                    let text = String::from_utf8_lossy(&data);
                    for line in text.lines() {
                        if let Some(t) = line.strip_prefix("tree ") {
                            queue.push_back(t.trim().to_string());
                        } else if let Some(p) = line.strip_prefix("parent ") {
                            queue.push_back(p.trim().to_string());
                        } else if line.is_empty() {
                            break;
                        }
                    }
                }
                GitObjKind::Tree => {
                    for (mode, _, child_oid) in Self::parse_tree_entries(&data)? {
                        if mode == "40000" || mode == "040000" {
                            queue.push_back(child_oid);
                        } else if mode != "160000"
                            && !excluded.contains(&child_oid)
                            && seen.insert(child_oid.clone())
                        {
                            oids.push(child_oid);
                        }
                    }
                }
                GitObjKind::Tag => {
                    let text = String::from_utf8_lossy(&data);
                    for line in text.lines() {
                        if let Some(obj) = line.strip_prefix("object ") {
                            queue.push_back(obj.trim().to_string());
                            break;
                        }
                    }
                }
                GitObjKind::Blob => {}
            }
            oids.push(oid);
        }

        Ok(oids)
    }

    fn unpack_packfile_into_repo(
        repo: &Path,
        pack: &[u8],
        max_obj_bytes: usize,
    ) -> TaskFlowResult<usize> {
        if pack.len() < 32 || &pack[..4] != b"PACK" {
            return Err(TaskFlowError::GitSyncFailed("invalid PACK header".into()));
        }
        let version = u32::from_be_bytes(pack[4..8].try_into().unwrap());
        if version != 2 {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "unsupported PACK version {version}"
            )));
        }
        let count = u32::from_be_bytes(pack[8..12].try_into().unwrap()) as usize;

        let body_end = pack.len() - 20;
        let expected_sha = &pack[body_end..];
        let mut hasher = Sha1::new();
        hasher.update(&pack[..body_end]);
        let actual_sha = hasher.finalize();
        if actual_sha.as_slice() != expected_sha {
            return Err(TaskFlowError::GitSyncFailed(
                "PACK trailing SHA-1 checksum mismatch".into(),
            ));
        }

        enum PendingDelta {
            Ofs { base_offset: usize, delta: Vec<u8> },
            Ref { base_oid: String, delta: Vec<u8> },
        }

        let mut offset_to_oid: HashMap<usize, String> = HashMap::with_capacity(count.min(4096));
        let mut base_cache = PackBaseCache::new(8 * 1024 * 1024, 64);
        let mut pending: Vec<(usize, PendingDelta)> = Vec::new();

        let mut pos = 12usize;
        for _ in 0..count {
            if pos >= body_end {
                return Err(TaskFlowError::GitSyncFailed(
                    "unexpected EOF inside PACK".into(),
                ));
            }
            let entry_offset = pos;
            let first = pack[pos];
            pos += 1;
            let obj_type = (first >> 4) & 0x07;
            let mut size = (first & 0x0f) as usize;
            let mut shift = 4usize;
            let mut cont = (first & 0x80) != 0;
            while cont {
                if pos >= body_end {
                    return Err(TaskFlowError::GitSyncFailed(
                        "truncated object header".into(),
                    ));
                }
                if shift >= usize::BITS as usize {
                    return Err(TaskFlowError::GitSyncFailed(
                        "PACK object header size overflow".into(),
                    ));
                }
                let b = pack[pos];
                pos += 1;
                size |= ((b & 0x7f) as usize) << shift;
                shift += 7;
                cont = (b & 0x80) != 0;
            }

            match obj_type {
                1..=4 => {
                    let kind = match obj_type {
                        1 => GitObjKind::Commit,
                        2 => GitObjKind::Tree,
                        3 => GitObjKind::Blob,
                        4 => GitObjKind::Tag,
                        _ => unreachable!(),
                    };
                    let (consumed, data) =
                        inflate_pack_entry(&pack[pos..body_end], size, max_obj_bytes)?;
                    pos += consumed;
                    let oid = Self::write_loose_object(repo, kind, &data)?;
                    offset_to_oid.insert(entry_offset, oid.clone());
                    base_cache.insert(oid, kind, data);
                }
                6 => {
                    // OFS_DELTA negative offset encoding
                    if pos >= body_end {
                        return Err(TaskFlowError::GitSyncFailed("truncated OFS_DELTA".into()));
                    }
                    let mut b = pack[pos];
                    pos += 1;
                    let mut back_off = (b & 0x7f) as usize;
                    while (b & 0x80) != 0 {
                        if pos >= body_end {
                            return Err(TaskFlowError::GitSyncFailed("truncated OFS_DELTA".into()));
                        }
                        b = pack[pos];
                        pos += 1;
                        back_off = back_off
                            .checked_add(1)
                            .and_then(|v| v.checked_shl(7))
                            .map(|v| v | ((b & 0x7f) as usize))
                            .ok_or_else(|| {
                                TaskFlowError::GitSyncFailed("OFS_DELTA offset overflow".into())
                            })?;
                    }
                    let base_offset = entry_offset.checked_sub(back_off).ok_or_else(|| {
                        TaskFlowError::GitSyncFailed("invalid OFS_DELTA back offset".into())
                    })?;
                    let (consumed, delta) =
                        inflate_pack_entry(&pack[pos..body_end], size, max_obj_bytes)?;
                    pos += consumed;
                    pending.push((entry_offset, PendingDelta::Ofs { base_offset, delta }));
                }
                7 => {
                    // REF_DELTA 20-byte base oid
                    if pos + 20 > body_end {
                        return Err(TaskFlowError::GitSyncFailed("truncated REF_DELTA".into()));
                    }
                    let base_oid = hex_encode(&pack[pos..pos + 20]);
                    pos += 20;
                    let (consumed, delta) =
                        inflate_pack_entry(&pack[pos..body_end], size, max_obj_bytes)?;
                    pos += consumed;
                    pending.push((entry_offset, PendingDelta::Ref { base_oid, delta }));
                }
                other => {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "unsupported PACK object type {other}"
                    )));
                }
            }
        }

        while !pending.is_empty() {
            let mut next_pending = Vec::new();
            let mut progressed = false;
            for (entry_offset, item) in pending {
                match &item {
                    PendingDelta::Ofs { base_offset, delta } => {
                        let base_resolved = offset_to_oid
                            .get(base_offset)
                            .cloned()
                            .and_then(|oid| base_cache.get_or_load(repo, &oid));
                        if let Some((kind, base_bytes)) = base_resolved {
                            let data = apply_git_delta(&base_bytes, delta, max_obj_bytes)?;
                            let oid = Self::write_loose_object(repo, kind, &data)?;
                            offset_to_oid.insert(entry_offset, oid.clone());
                            base_cache.insert(oid, kind, data);
                            progressed = true;
                        } else {
                            next_pending.push((entry_offset, item));
                        }
                    }
                    PendingDelta::Ref { base_oid, delta } => {
                        if let Some((kind, base_bytes)) = base_cache.get_or_load(repo, base_oid) {
                            let data = apply_git_delta(&base_bytes, delta, max_obj_bytes)?;
                            let oid = Self::write_loose_object(repo, kind, &data)?;
                            offset_to_oid.insert(entry_offset, oid.clone());
                            base_cache.insert(oid, kind, data);
                            progressed = true;
                        } else {
                            next_pending.push((entry_offset, item));
                        }
                    }
                }
            }
            if !progressed {
                return Err(TaskFlowError::GitSyncFailed(
                    "unresolvable delta chain in PACK".into(),
                ));
            }
            pending = next_pending;
        }

        Ok(count)
    }
}

fn is_transient_pack_io_error(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::NotFound || is_transient_fs_sharing_error(err)
}

enum IdxLookupOutcome {
    Found(u64),
    NotFound,
    TransientError,
}

struct PackLocateOutcome {
    found: Option<(PathBuf, u64)>,
    observed_mutation: bool,
    idx_names: Vec<String>,
}

enum PackOpenError {
    Disappeared,
    Fatal(TaskFlowError),
}

struct BuiltinGitRepackHandle {
    repos_dir: PathBuf,
    locks: Arc<Mutex<HashMap<String, Arc<RwLock<()>>>>>,
    repo_gc_locks: Arc<Mutex<HashMap<String, Arc<RwLock<()>>>>>,
    repack_state: Arc<std::sync::Mutex<HashMap<String, RepackCooldownState>>>,
    repack_inflight: Arc<std::sync::Mutex<HashSet<String>>>,
    repack_cancels: Arc<std::sync::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>>,
}

impl BuiltinGitRepackHandle {
    async fn maybe_repack_repo_with_thresholds(
        &self,
        workspace_id: &str,
        thresholds: GitRepackThresholds,
    ) -> TaskFlowResult<Option<GitRepackReport>> {
        let clean_ws = BuiltinGitService::validate_workspace_id(workspace_id)?.to_string();
        let gc_lock = {
            let mut map = self.repo_gc_locks.lock().await;
            Arc::clone(
                map.entry(clean_ws.clone())
                    .or_insert_with(|| Arc::new(RwLock::new(()))),
            )
        };
        let Ok(_gc_guard) = gc_lock.try_write_owned() else {
            tracing::debug!(
                workspace_id = %clean_ws,
                "skipping builtin-git auto-repack because repo gc lock is busy"
            );
            return Ok(None);
        };
        // Register cancellation handle before probing ws_lock so delete_repo can never miss it.
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        if let Ok(mut cancels) = self.repack_cancels.lock() {
            cancels.insert(clean_ws.clone(), cancel_tx);
        }
        let _cancel_guard = RepackCancelGuard {
            key: clean_ws.clone(),
            cancels: Arc::clone(&self.repack_cancels),
        };
        // Briefly probe ws_lock to avoid starting repack during active foreground I/O,
        // then release immediately so repack never head-of-line blocks foreground requests.
        {
            let ws_lock = {
                let mut map = self.locks.lock().await;
                Arc::clone(
                    map.entry(clean_ws.clone())
                        .or_insert_with(|| Arc::new(RwLock::new(()))),
                )
            };
            if ws_lock.try_write_owned().is_err() {
                tracing::debug!(
                    workspace_id = %clean_ws,
                    "skipping builtin-git auto-repack because repository lock is busy"
                );
                return Ok(None);
            }
        }
        let repo = self.repos_dir.join(format!("{clean_ws}.git"));
        if !repo.join("objects").is_dir() {
            return Ok(None);
        }
        let repo_scan = repo.clone();
        let before = tokio::task::spawn_blocking(move || inspect_git_objects_health(&repo_scan))
            .await
            .map_err(|e| TaskFlowError::Internal(format!("inspect git objects failed: {e}")))?;
        if !before.needs_repack(thresholds) {
            return Ok(None);
        }
        let consolidate_all_packs = before.should_consolidate_packs(thresholds);
        let run_res = BuiltinGitService::run_native_repack(
            &repo,
            consolidate_all_packs,
            BUILTIN_GIT_AUTO_REPACK_TIMEOUT,
            Some(cancel_rx),
        )
        .await;
        match run_res {
            Ok(RepackExecOutcome::Completed) => {
                let repo_after = repo.clone();
                let after =
                    tokio::task::spawn_blocking(move || inspect_git_objects_health(&repo_after))
                        .await
                        .map_err(|e| {
                            TaskFlowError::Internal(format!("inspect git objects failed: {e}"))
                        })?;
                record_repack_cooldown(
                    &self.repack_state,
                    &clean_ws,
                    !after.needs_repack(thresholds),
                    false,
                );
                tracing::info!(
                    workspace_id = %clean_ws,
                    consolidate_all_packs,
                    before_loose_count = before.loose_count,
                    before_loose_bytes = before.loose_bytes,
                    before_pack_count = before.pack_count,
                    before_pack_bytes = before.pack_bytes,
                    after_loose_count = after.loose_count,
                    after_loose_bytes = after.loose_bytes,
                    after_pack_count = after.pack_count,
                    after_pack_bytes = after.pack_bytes,
                    "completed builtin-git auto-repack"
                );
                Ok(Some(GitRepackReport { before, after }))
            }
            Ok(RepackExecOutcome::GitNotFound) => {
                record_repack_cooldown(&self.repack_state, &clean_ws, false, true);
                Ok(None)
            }
            Ok(RepackExecOutcome::Cancelled) => {
                cleanup_orphan_repack_temps(&repo);
                tracing::debug!(
                    workspace_id = %clean_ws,
                    "builtin-git auto-repack cancelled for repository lifecycle operation"
                );
                Ok(None)
            }
            Err(err) => {
                cleanup_orphan_repack_temps(&repo);
                record_repack_cooldown(&self.repack_state, &clean_ws, false, false);
                tracing::warn!(
                    workspace_id = %clean_ws,
                    consolidate_all_packs,
                    error = %err,
                    "builtin-git auto-repack failed"
                );
                Err(err)
            }
        }
    }
}

struct PackBaseCache {
    entries: HashMap<String, (GitObjKind, Vec<u8>)>,
    order: VecDeque<(String, usize)>,
    total_bytes: usize,
    max_bytes: usize,
    max_entries: usize,
}

impl PackBaseCache {
    fn new(max_bytes: usize, max_entries: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            total_bytes: 0,
            max_bytes,
            max_entries,
        }
    }

    fn insert(&mut self, oid: String, kind: GitObjKind, data: Vec<u8>) {
        let len = data.len();
        if self.entries.contains_key(&oid) || len > self.max_bytes / 2 {
            return;
        }
        while !self.order.is_empty()
            && (self.total_bytes + len > self.max_bytes || self.order.len() >= self.max_entries)
        {
            if let Some((old_oid, old_len)) = self.order.pop_front() {
                self.entries.remove(&old_oid);
                self.total_bytes = self.total_bytes.saturating_sub(old_len);
            }
        }
        self.total_bytes += len;
        self.order.push_back((oid.clone(), len));
        self.entries.insert(oid, (kind, data));
    }

    fn get_or_load(&mut self, repo: &Path, oid: &str) -> Option<(GitObjKind, Vec<u8>)> {
        if let Some(hit) = self.entries.get(oid) {
            return Some(hit.clone());
        }
        let loaded = BuiltinGitService::read_loose_object(repo, oid).ok()?;
        self.insert(oid.to_string(), loaded.0, loaded.1.clone());
        Some(loaded)
    }
}

fn sideband_max_chunk_from_caps(caps: &HashSet<String>) -> Option<usize> {
    if caps.contains("side-band-64k") {
        Some(65500)
    } else if caps.contains("side-band") {
        Some(995)
    } else {
        None
    }
}

struct SidebandPackWriter {
    tx: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    hasher: Sha1,
    use_sideband: bool,
    max_chunk: usize,
    buf: Vec<u8>,
}

impl SidebandPackWriter {
    fn new(
        tx: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
        sideband_max_chunk: Option<usize>,
    ) -> Self {
        let max_chunk = sideband_max_chunk
            .map(|m| m.clamp(1, 65500))
            .unwrap_or(65500);
        Self {
            tx,
            hasher: Sha1::new(),
            use_sideband: sideband_max_chunk.is_some(),
            max_chunk,
            buf: Vec::with_capacity(max_chunk),
        }
    }

    fn emit_chunk(&self, slice: &[u8]) -> std::io::Result<()> {
        if slice.is_empty() {
            return Ok(());
        }
        let bytes = if self.use_sideband {
            let mut pkt = Vec::with_capacity(5 + slice.len());
            let total = slice.len() + 5;
            pkt.extend_from_slice(format!("{total:04x}").as_bytes());
            pkt.push(1);
            pkt.extend_from_slice(slice);
            Bytes::from(pkt)
        } else {
            Bytes::copy_from_slice(slice)
        };
        self.tx
            .blocking_send(Ok(bytes))
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "client disconnected"))
    }

    fn push_raw(&mut self, mut data: &[u8], hash: bool) -> std::io::Result<()> {
        if hash {
            self.hasher.update(data);
        }
        while !data.is_empty() {
            if self.buf.is_empty() && data.len() >= self.max_chunk {
                self.emit_chunk(&data[..self.max_chunk])?;
                data = &data[self.max_chunk..];
                continue;
            }
            let take = (self.max_chunk - self.buf.len()).min(data.len());
            self.buf.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.buf.len() >= self.max_chunk {
                self.emit_chunk(&self.buf)?;
                self.buf.clear();
            }
        }
        Ok(())
    }

    fn finish_with_trailer(mut self) -> std::io::Result<()> {
        let trailer = self.hasher.clone().finalize();
        self.push_raw(&trailer, false)?;
        if !self.buf.is_empty() {
            self.emit_chunk(&self.buf)?;
            self.buf.clear();
        }
        if self.use_sideband {
            self.tx
                .blocking_send(Ok(Bytes::from_static(b"0000")))
                .map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::BrokenPipe, "client disconnected")
                })?;
        }
        Ok(())
    }
}

impl Write for SidebandPackWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.push_raw(buf, true)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct RefUpdateCommand {
    old_oid: String,
    new_oid: String,
    refname: String,
}

fn encode_pack_obj_header(out: &mut Vec<u8>, type_id: u8, mut size: usize) {
    let mut b = ((type_id & 0x07) << 4) | ((size & 0x0f) as u8);
    size >>= 4;
    if size > 0 {
        b |= 0x80;
    }
    out.push(b);
    while size > 0 {
        let mut next = (size & 0x7f) as u8;
        size >>= 7;
        if size > 0 {
            next |= 0x80;
        }
        out.push(next);
    }
}

fn inflate_pack_entry(
    input: &[u8],
    expected_size: usize,
    max_obj_bytes: usize,
) -> TaskFlowResult<(usize, Vec<u8>)> {
    if expected_size > max_obj_bytes {
        return Err(TaskFlowError::GitSyncFailed(format!(
            "PACK entry declared size {expected_size} exceeds limit {max_obj_bytes}"
        )));
    }
    let mut decomp = Decompress::new(true);
    let mut out = vec![0u8; expected_size.clamp(64, 64 * 1024)];
    let mut total_out = 0usize;
    let mut total_in = 0usize;

    loop {
        if total_out == out.len() {
            let next_len = out
                .len()
                .saturating_mul(2)
                .min(expected_size.saturating_add(64))
                .max(out.len().saturating_add(64));
            out.resize(next_len, 0);
        }
        let before_in = decomp.total_in();
        let before_out = decomp.total_out();
        let status = decomp
            .decompress(
                &input[total_in..],
                &mut out[total_out..],
                FlushDecompress::None,
            )
            .map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("zlib pack decompress error: {e}"))
            })?;
        let consumed_in = (decomp.total_in() - before_in) as usize;
        let produced_out = (decomp.total_out() - before_out) as usize;
        total_in += consumed_in;
        total_out += produced_out;
        if total_out > expected_size {
            return Err(TaskFlowError::GitSyncFailed(format!(
                "PACK entry exceeded expected size {expected_size}"
            )));
        }
        match status {
            FlateStatus::StreamEnd => {
                out.truncate(total_out);
                if total_out != expected_size {
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "PACK entry size mismatch: expected {expected_size}, got {total_out}"
                    )));
                }
                return Ok((total_in, out));
            }
            FlateStatus::Ok | FlateStatus::BufError => {
                if consumed_in == 0 && produced_out == 0 && total_out < out.len() {
                    return Err(TaskFlowError::GitSyncFailed(
                        "unexpected EOF while inflating PACK entry".into(),
                    ));
                }
            }
        }
    }
}

fn apply_git_delta(base: &[u8], delta: &[u8], max_obj_bytes: usize) -> TaskFlowResult<Vec<u8>> {
    let (src_size, mut pos) = read_delta_varint(delta, 0)?;
    if src_size != base.len() {
        return Err(TaskFlowError::GitSyncFailed(format!(
            "delta base size mismatch: expected {src_size}, got {}",
            base.len()
        )));
    }
    let (dst_size, next_pos) = read_delta_varint(delta, pos)?;
    if dst_size > max_obj_bytes {
        return Err(TaskFlowError::GitSyncFailed(format!(
            "delta result size {dst_size} exceeds limit {max_obj_bytes}"
        )));
    }
    pos = next_pos;

    let mut out = Vec::with_capacity(dst_size.min(64 * 1024));
    while pos < delta.len() {
        let cmd = delta[pos];
        pos += 1;
        if (cmd & 0x80) != 0 {
            let mut copy_off = 0usize;
            let mut copy_len = 0usize;
            if (cmd & 0x01) != 0 {
                copy_off |= *delta.get(pos).ok_or_else(delta_eof)? as usize;
                pos += 1;
            }
            if (cmd & 0x02) != 0 {
                copy_off |= (*delta.get(pos).ok_or_else(delta_eof)? as usize) << 8;
                pos += 1;
            }
            if (cmd & 0x04) != 0 {
                copy_off |= (*delta.get(pos).ok_or_else(delta_eof)? as usize) << 16;
                pos += 1;
            }
            if (cmd & 0x08) != 0 {
                copy_off |= (*delta.get(pos).ok_or_else(delta_eof)? as usize) << 24;
                pos += 1;
            }
            if (cmd & 0x10) != 0 {
                copy_len |= *delta.get(pos).ok_or_else(delta_eof)? as usize;
                pos += 1;
            }
            if (cmd & 0x20) != 0 {
                copy_len |= (*delta.get(pos).ok_or_else(delta_eof)? as usize) << 8;
                pos += 1;
            }
            if (cmd & 0x40) != 0 {
                copy_len |= (*delta.get(pos).ok_or_else(delta_eof)? as usize) << 16;
                pos += 1;
            }
            if copy_len == 0 {
                copy_len = 0x10000;
            }
            let end = copy_off.saturating_add(copy_len);
            if end > base.len() || out.len().saturating_add(copy_len) > dst_size {
                return Err(TaskFlowError::GitSyncFailed(
                    "delta copy out of bounds".into(),
                ));
            }
            out.extend_from_slice(&base[copy_off..end]);
        } else if cmd != 0 {
            let lit_len = cmd as usize;
            if pos + lit_len > delta.len() || out.len().saturating_add(lit_len) > dst_size {
                return Err(delta_eof());
            }
            out.extend_from_slice(&delta[pos..pos + lit_len]);
            pos += lit_len;
        } else {
            return Err(TaskFlowError::GitSyncFailed(
                "invalid 0x00 delta opcode".into(),
            ));
        }
    }

    if out.len() != dst_size {
        return Err(TaskFlowError::GitSyncFailed(format!(
            "delta result size mismatch: expected {dst_size}, got {}",
            out.len()
        )));
    }
    Ok(out)
}

fn delta_eof() -> TaskFlowError {
    TaskFlowError::GitSyncFailed("truncated git delta instruction".into())
}

fn read_delta_varint(buf: &[u8], mut pos: usize) -> TaskFlowResult<(usize, usize)> {
    let mut val = 0usize;
    let mut shift = 0usize;
    loop {
        if shift >= usize::BITS as usize {
            return Err(TaskFlowError::GitSyncFailed("delta varint overflow".into()));
        }
        let b = *buf.get(pos).ok_or_else(delta_eof)?;
        pos += 1;
        val |= ((b & 0x7f) as usize) << shift;
        if (b & 0x80) == 0 {
            return Ok((val, pos));
        }
        shift += 7;
    }
}

fn write_pkt_line(out: &mut Vec<u8>, payload: &[u8]) {
    let total = payload.len() + 4;
    out.extend_from_slice(format!("{total:04x}").as_bytes());
    out.extend_from_slice(payload);
}

enum Pkt<'a> {
    Flush,
    Data(&'a [u8]),
}

fn read_pkt_lines(mut input: &[u8]) -> TaskFlowResult<(Vec<Pkt<'_>>, &[u8])> {
    let mut lines = Vec::new();
    while input.len() >= 4 {
        if input.starts_with(b"PACK") {
            break;
        }
        let len_str = std::str::from_utf8(&input[..4])
            .map_err(|_| TaskFlowError::GitSyncFailed("non-ascii pkt-line length".into()))?;
        let len = u16::from_str_radix(len_str, 16)
            .map_err(|_| TaskFlowError::GitSyncFailed(format!("bad pkt-line len '{len_str}'")))?;
        if len == 0 {
            input = &input[4..];
            lines.push(Pkt::Flush);
            continue;
        }
        if len < 4 || input.len() < len as usize {
            return Err(TaskFlowError::GitSyncFailed("truncated pkt-line".into()));
        }
        let payload = &input[4..len as usize];
        input = &input[len as usize..];
        lines.push(Pkt::Data(payload));
    }
    Ok((lines, input))
}

type ParsedUploadPack = (Vec<String>, HashSet<String>, HashSet<String>, bool);

fn parse_upload_pack_request(payload: &[u8]) -> TaskFlowResult<ParsedUploadPack> {
    let (pkts, _) = read_pkt_lines(payload)?;
    let mut wants = Vec::new();
    let mut haves = HashSet::new();
    let mut caps = HashSet::new();
    let mut saw_done = false;

    for pkt in pkts {
        let Pkt::Data(raw) = pkt else { continue };
        let line = std::str::from_utf8(raw)
            .map_err(|_| TaskFlowError::GitSyncFailed("non-utf8 upload-pack pkt".into()))?
            .trim_end_matches(&['\r', '\n'][..]);
        if let Some(rest) = line.strip_prefix("want ") {
            let mut parts = rest.split_whitespace();
            if let Some(oid) = parts.next() {
                wants.push(oid.to_string());
                if caps.is_empty() {
                    for c in parts {
                        caps.insert(c.to_string());
                    }
                }
            }
        } else if let Some(oid) = line.strip_prefix("have ") {
            haves.insert(oid.trim().to_string());
        } else if line == "done" {
            saw_done = true;
        }
    }

    Ok((wants, haves, caps, saw_done))
}

fn parse_receive_pack_request(
    payload: &[u8],
) -> TaskFlowResult<(Vec<RefUpdateCommand>, HashSet<String>, &[u8])> {
    let mut pos = 0usize;
    let mut commands = Vec::new();
    let mut caps = HashSet::new();

    while pos + 4 <= payload.len() {
        let len_str = std::str::from_utf8(&payload[pos..pos + 4])
            .map_err(|_| TaskFlowError::GitSyncFailed("non-ascii receive-pack len".into()))?;
        let len = u16::from_str_radix(len_str, 16)
            .map_err(|_| TaskFlowError::GitSyncFailed("bad receive-pack len".into()))?;
        if len == 0 {
            pos += 4;
            break;
        }
        if len < 4 || pos + len as usize > payload.len() {
            return Err(TaskFlowError::GitSyncFailed(
                "truncated receive-pack pkt".into(),
            ));
        }
        let raw = &payload[pos + 4..pos + len as usize];
        pos += len as usize;

        let (cmd_bytes, cap_bytes) = if let Some(nul) = raw.iter().position(|&b| b == 0) {
            (&raw[..nul], Some(&raw[nul + 1..]))
        } else {
            (raw, None)
        };
        if let Some(cb) = cap_bytes {
            if let Ok(cap_str) = std::str::from_utf8(cb) {
                for c in cap_str.split_whitespace() {
                    caps.insert(c.to_string());
                }
            }
        }
        let line = std::str::from_utf8(cmd_bytes)
            .map_err(|_| TaskFlowError::GitSyncFailed("non-utf8 ref cmd".into()))?
            .trim_end_matches(&['\r', '\n'][..]);
        let mut parts = line.split_whitespace();
        let old_oid = parts
            .next()
            .ok_or_else(|| TaskFlowError::GitSyncFailed("missing old_oid".into()))?
            .to_string();
        let new_oid = parts
            .next()
            .ok_or_else(|| TaskFlowError::GitSyncFailed("missing new_oid".into()))?
            .to_string();
        let refname = parts
            .next()
            .ok_or_else(|| TaskFlowError::GitSyncFailed("missing refname".into()))?
            .to_string();
        commands.push(RefUpdateCommand {
            old_oid,
            new_oid,
            refname,
        });
    }

    Ok((commands, caps, &payload[pos..]))
}

async fn maybe_gunzip_async(
    headers: &HeaderMap,
    body: Bytes,
    max_bytes: usize,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let is_gzip = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| s.eq_ignore_ascii_case("gzip"));
    if !is_gzip {
        if max_bytes > 0 && body.len() > max_bytes {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                "pack payload exceeds max_pack_size_bytes".into(),
            ));
        }
        return Ok(body.to_vec());
    }
    tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        if max_bytes > 0 {
            let mut dec = MultiGzDecoder::new(&body[..]).take((max_bytes as u64).saturating_add(1));
            dec.read_to_end(&mut out)
                .map_err(|e| (StatusCode::BAD_REQUEST, format!("gzip decode error: {e}")))?;
            if out.len() > max_bytes {
                return Err((
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "pack payload exceeds max_pack_size_bytes".into(),
                ));
            }
        } else {
            let mut dec = MultiGzDecoder::new(&body[..]);
            dec.read_to_end(&mut out)
                .map_err(|e| (StatusCode::BAD_REQUEST, format!("gzip decode error: {e}")))?;
        }
        Ok(out)
    })
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("gunzip task failed: {e}"),
        )
    })?
}

fn extract_auth_token(raw_header: &str) -> Option<String> {
    let trimmed = raw_header.trim();
    if let Some(bearer) = trimmed
        .strip_prefix("Bearer ")
        .or_else(|| trimmed.strip_prefix("bearer "))
    {
        let tok = bearer.trim();
        if !tok.is_empty() {
            return Some(tok.to_string());
        }
    }
    if let Some(basic_b64) = trimmed
        .strip_prefix("Basic ")
        .or_else(|| trimmed.strip_prefix("basic "))
    {
        let decoded = decode_base64(basic_b64.trim())?;
        let text = String::from_utf8(decoded).ok()?;
        if let Some((user, pass)) = text.split_once(':') {
            if !pass.is_empty() {
                return Some(pass.to_string());
            }
            if !user.is_empty() {
                return Some(user.to_string());
            }
        } else if !text.is_empty() {
            return Some(text);
        }
    }
    None
}

fn decode_base64(input: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity((input.len() * 3) / 4);
    let mut buf = 0u32;
    let mut bits = 0u8;
    for b in input.bytes() {
        if b == b'=' || b.is_ascii_whitespace() {
            continue;
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        buf = (buf << 6) | (val as u32);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xff) as u8);
        }
    }
    Some(out)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

pub(crate) fn sha256_hex_bytes(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    hex_encode(&h.finalize())
}

fn hex_decode_oid(oid_hex: &str) -> TaskFlowResult<[u8; 20]> {
    if oid_hex.len() != 40 {
        return Err(TaskFlowError::GitSyncFailed(format!(
            "invalid 40-char oid '{oid_hex}'"
        )));
    }
    let mut out = [0u8; 20];
    for (i, slot) in out.iter_mut().enumerate() {
        let pair = &oid_hex[i * 2..i * 2 + 2];
        *slot = u8::from_str_radix(pair, 16)
            .map_err(|_| TaskFlowError::GitSyncFailed(format!("non-hex oid '{oid_hex}'")))?;
    }
    Ok(out)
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
        || rel == ".taskflow/runtime"
        || rel.starts_with(".taskflow/runtime/")
        || rel == ".taskflow/runtime.staging"
        || rel.starts_with(".taskflow/runtime.staging/")
        || rel == ".taskflow/runtime.old"
        || rel.starts_with(".taskflow/runtime.old/")
        || (rel.starts_with(".taskflow/") && rel.ends_with(".tmp"))
        || is_review_session_file_path(rel)
        || rel == "tmp"
        || rel.starts_with("tmp/")
}

#[cfg(test)]
fn compute_in_memory_context_digest(files: &BTreeMap<String, Vec<u8>>) -> String {
    let mut hasher = Sha256::new();
    for (rel, bytes) in files {
        if is_context_digest_excluded_path(rel) {
            continue;
        }
        hasher.update(rel.as_bytes());
        hasher.update([0u8]);
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update([0u8]);
        hasher.update(bytes);
    }
    hex_encode(&hasher.finalize())
}

fn ok_git_response(content_type: &str, body: Vec<u8>) -> Response {
    let mut resp = Response::new(axum::body::Body::from(body));
    *resp.status_mut() = StatusCode::OK;
    if let Ok(hv) = HeaderValue::from_str(content_type) {
        resp.headers_mut().insert(header::CONTENT_TYPE, hv);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp
}

impl BuiltinGitService {
    fn collect_all_refs_including_packed(repo: &Path) -> TaskFlowResult<BTreeMap<String, String>> {
        let mut refs = BTreeMap::new();
        let packed_path = repo.join("packed-refs");
        if packed_path.is_file() {
            let text = fs::read_to_string(&packed_path)
                .map_err(|e| TaskFlowError::Internal(format!("read packed-refs: {e}")))?;
            for line in text.lines() {
                let trimmed = line.trim();
                if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('^') {
                    continue;
                }
                let Some((oid, refname)) = trimmed.split_once(' ') else {
                    continue;
                };
                let oid = oid.trim();
                let refname = refname.trim();
                if oid.len() == 40
                    && oid.bytes().all(|b| b.is_ascii_hexdigit())
                    && refname.starts_with("refs/")
                    && !refname.contains("..")
                    && !refname.contains('\\')
                    && !refname.contains('\0')
                {
                    refs.insert(refname.to_string(), oid.to_ascii_lowercase());
                }
            }
        }
        // Loose refs override packed-refs per Git semantics.
        for (name, oid) in Self::collect_refs(repo)? {
            refs.insert(name, oid);
        }
        Ok(refs)
    }

    fn read_ref_oid_including_packed(repo: &Path, refname: &str) -> TaskFlowResult<Option<String>> {
        if !refname.starts_with("refs/")
            || refname.contains("..")
            || refname.contains('\\')
            || refname.contains('\0')
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid refname '{refname}'"
            )));
        }
        let loose_path = repo.join(refname);
        if loose_path.is_file() {
            let content = fs::read_to_string(&loose_path)
                .map_err(|e| TaskFlowError::Internal(format!("read ref {refname}: {e}")))?;
            let oid = content.trim();
            if oid.len() == 40 && oid.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Ok(Some(oid.to_ascii_lowercase()));
            }
            return Ok(None);
        }
        Ok(Self::collect_all_refs_including_packed(repo)?
            .get(refname)
            .cloned())
    }

    fn ensure_loose_ref_file(repo: &Path, refname: &str, oid: &str) -> TaskFlowResult<()> {
        if !refname.starts_with("refs/")
            || refname.contains("..")
            || refname.contains('\\')
            || refname.contains('\0')
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid refname '{refname}'"
            )));
        }
        let ref_path = repo.join(refname);
        if let Some(parent_dir) = ref_path.parent() {
            fs::create_dir_all(parent_dir).map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        }
        let tmp_ref = ref_path.with_extension(format!("tmp-{}", Uuid::new_v4().simple()));
        if let Err(e) = fs::write(&tmp_ref, format!("{}\n", oid.trim())) {
            let _ = fs::remove_file(&tmp_ref);
            return Err(TaskFlowError::Internal(e.to_string()));
        }
        atomic_rename_with_retry(&tmp_ref, &ref_path)
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        Ok(())
    }

    fn remove_ref_from_packed_refs(repo: &Path, refname: &str) -> TaskFlowResult<bool> {
        let packed_path = repo.join("packed-refs");
        if !packed_path.is_file() {
            return Ok(false);
        }
        let text = fs::read_to_string(&packed_path)
            .map_err(|e| TaskFlowError::Internal(format!("read packed-refs: {e}")))?;
        let mut kept = Vec::new();
        let mut removed_any = false;
        let mut drop_peeled = false;
        let mut has_entry = false;
        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with('#') || trimmed.is_empty() {
                drop_peeled = false;
                kept.push(line);
                continue;
            }
            if trimmed.starts_with('^') {
                if drop_peeled {
                    continue;
                }
                kept.push(line);
                continue;
            }
            if let Some((_oid, entry_ref)) = trimmed.split_once(' ')
                && entry_ref.trim() == refname
            {
                removed_any = true;
                drop_peeled = true;
                continue;
            }
            drop_peeled = false;
            has_entry = true;
            kept.push(line);
        }
        if !removed_any {
            return Ok(false);
        }
        if !has_entry {
            match fs::remove_file(&packed_path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(TaskFlowError::Internal(format!(
                        "remove empty packed-refs: {e}"
                    )));
                }
            }
            return Ok(true);
        }
        let mut body = kept.join("\n");
        body.push('\n');
        let tmp = packed_path.with_extension(format!("tmp-{}", Uuid::new_v4().simple()));
        if let Err(e) = fs::write(&tmp, body) {
            let _ = fs::remove_file(&tmp);
            return Err(TaskFlowError::Internal(format!(
                "write temp packed-refs: {e}"
            )));
        }
        atomic_rename_with_retry(&tmp, &packed_path)
            .map_err(|e| TaskFlowError::Internal(format!("replace packed-refs: {e}")))?;
        Ok(true)
    }

    fn build_packfile_from_objects(objs: &[(GitObjKind, Vec<u8>)]) -> TaskFlowResult<Vec<u8>> {
        let count = u32::try_from(objs.len()).map_err(|_| {
            TaskFlowError::InvalidRequest("too many git objects for PACK v2".into())
        })?;
        let mut out = Vec::with_capacity(32 + objs.len().saturating_mul(64));
        out.extend_from_slice(b"PACK");
        out.extend_from_slice(&2u32.to_be_bytes());
        out.extend_from_slice(&count.to_be_bytes());
        for (kind, data) in objs {
            encode_pack_obj_header(&mut out, kind.pack_type_id(), data.len());
            let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
            enc.write_all(data)
                .map_err(|e| TaskFlowError::Internal(format!("zlib pack compress: {e}")))?;
            let compressed = enc
                .finish()
                .map_err(|e| TaskFlowError::Internal(format!("zlib pack finish: {e}")))?;
            out.extend_from_slice(&compressed);
        }
        let mut hasher = Sha1::new();
        hasher.update(&out);
        let trailer = hasher.finalize();
        out.extend_from_slice(&trailer);
        Ok(out)
    }

    fn strip_commit_parents_for_snapshot(raw_commit: &[u8]) -> TaskFlowResult<(String, Vec<u8>)> {
        let split_pos = raw_commit
            .windows(2)
            .position(|w| w == b"\n\n")
            .ok_or_else(|| {
                TaskFlowError::GitSyncFailed("malformed commit object missing header break".into())
            })?;
        let header_bytes = &raw_commit[..split_pos];
        let body_bytes = &raw_commit[split_pos + 2..];
        let mut tree_oid: Option<String> = None;
        let mut new_hdr = Vec::with_capacity(header_bytes.len());
        let mut skipping_gpgsig = false;
        for line in header_bytes.split(|&b| b == b'\n') {
            if skipping_gpgsig {
                if line.starts_with(b" ") {
                    continue;
                }
                skipping_gpgsig = false;
            }
            if line.starts_with(b"parent ") {
                continue;
            }
            if line.starts_with(b"gpgsig ") || line.starts_with(b"gpgsig-sha256 ") {
                skipping_gpgsig = true;
                continue;
            }
            if let Some(rest) = line.strip_prefix(b"tree ") {
                let s = std::str::from_utf8(rest).map_err(|_| {
                    TaskFlowError::GitSyncFailed("non-utf8 tree oid in commit".into())
                })?;
                tree_oid = Some(s.trim().to_ascii_lowercase());
            }
            if !new_hdr.is_empty() {
                new_hdr.push(b'\n');
            }
            new_hdr.extend_from_slice(line);
        }
        let tree_oid = tree_oid.ok_or_else(|| {
            TaskFlowError::GitSyncFailed("commit object missing tree header".into())
        })?;
        let mut rebuilt = Vec::with_capacity(new_hdr.len() + 2 + body_bytes.len());
        rebuilt.extend_from_slice(&new_hdr);
        rebuilt.extend_from_slice(b"\n\n");
        rebuilt.extend_from_slice(body_bytes);
        Ok((tree_oid, rebuilt))
    }

    fn git_object_oid(kind: GitObjKind, data: &[u8]) -> String {
        let header = format!("{} {}\0", kind.as_str(), data.len());
        let mut hasher = Sha1::new();
        hasher.update(header.as_bytes());
        hasher.update(data);
        hex_encode(&hasher.finalize())
    }

    fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
        fs::create_dir_all(dst)?;
        for entry in fs::read_dir(src)? {
            let entry = entry?;
            let src_path = entry.path();
            let dst_path = dst.join(entry.file_name());
            let ft = entry.file_type()?;
            if ft.is_dir() {
                Self::copy_dir_recursive(&src_path, &dst_path)?;
            } else if ft.is_file() {
                fs::copy(&src_path, &dst_path)?;
            }
        }
        Ok(())
    }

    /// Exports a workspace bare repo as a PACK v2 buffer + normalized ref metadata for v2.14 portability.
    /// Exports a workspace bare repo as a portability PACK v2 buffer using advertised `HEAD`.
    pub async fn export_portability_pack(
        &self,
        workspace_id: &str,
        default_branch: &str,
        mode: WorkspaceGitHistoryMode,
    ) -> TaskFlowResult<(Vec<u8>, ExportGitRefs)> {
        self.export_portability_pack_with_head(workspace_id, default_branch, None, None, mode)
            .await
    }

    /// Exports a workspace bare repo as a portability PACK v2 buffer anchored on the workspace's
    /// authoritative head branch/commit (falling back to advertised `HEAD` when unspecified).
    pub async fn export_portability_pack_with_head(
        &self,
        workspace_id: &str,
        default_branch: &str,
        preferred_head_branch: Option<&str>,
        preferred_head_commit_sha: Option<&str>,
        mode: WorkspaceGitHistoryMode,
    ) -> TaskFlowResult<(Vec<u8>, ExportGitRefs)> {
        let clean = Self::validate_workspace_id(workspace_id)?.to_string();
        let clean_branch = Self::normalize_default_branch(default_branch);
        let pref_branch = preferred_head_branch
            .map(str::trim)
            .map(|s| s.strip_prefix("refs/heads/").unwrap_or(s))
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let pref_sha = preferred_head_commit_sha
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase())
            .filter(|s| s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit()));
        let ws_lock = self.workspace_lock(&clean).await;
        let guard = ws_lock.read_owned().await;
        let repo = self.repo_path(&clean)?;
        if !Self::bare_repo_initialized(&repo) {
            if let Some(ref sha) = pref_sha {
                return Err(TaskFlowError::GitSyncFailed(format!(
                    "workspace '{clean}' BuiltinGit repo is not initialized on disk for authoritative head commit '{sha}'"
                )));
            }
            let pack = Self::build_packfile_from_objects(&[])?;
            return Ok((
                pack,
                ExportGitRefs {
                    default_branch: clean_branch,
                    ..Default::default()
                },
            ));
        }
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let all_refs = Self::collect_all_refs_including_packed(&repo)?;
            let (adv_ref_opt, adv_oid_opt) = Self::select_advertised_head(&repo, &all_refs);
            let adv_branch = adv_ref_opt
                .as_deref()
                .and_then(|r| r.strip_prefix("refs/heads/"))
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| clean_branch.clone());

            let (selected_branch, orig_head_opt) = if let Some(ref sha) = pref_sha {
                if let Some(ref br) = pref_branch
                    && all_refs
                        .get(&format!("refs/heads/{br}"))
                        .is_some_and(|oid| oid.eq_ignore_ascii_case(sha))
                {
                    (br.clone(), Some(sha.clone()))
                } else {
                    let mut fallback_match: Option<String> = None;
                    let mut ws_match: Option<String> = None;
                    for (refname, oid) in &all_refs {
                        if let Some(br) = refname.strip_prefix("refs/heads/")
                            && oid.eq_ignore_ascii_case(sha)
                        {
                            if br.starts_with("ws/") {
                                ws_match.get_or_insert_with(|| br.to_string());
                            } else {
                                fallback_match.get_or_insert_with(|| br.to_string());
                            }
                        }
                    }
                    if let Some(br) = ws_match.or(fallback_match) {
                        (br, Some(sha.clone()))
                    } else if matches!(
                        Self::read_object_with_depth(&repo, sha, MAX_PACKED_OBJECT_BYTES, 0),
                        Ok((GitObjKind::Commit, _))
                    ) {
                        (pref_branch.clone().unwrap_or(adv_branch), Some(sha.clone()))
                    } else {
                        return Err(TaskFlowError::GitSyncFailed(format!(
                            "workspace '{clean}' authoritative head commit '{sha}' not found in BuiltinGit repo"
                        )));
                    }
                }
            } else if let Some(ref br) = pref_branch
                && let Some(oid) = all_refs.get(&format!("refs/heads/{br}"))
            {
                (br.clone(), Some(oid.clone()))
            } else {
                (adv_branch, adv_oid_opt)
            };

            match mode {
                WorkspaceGitHistoryMode::HeadSnapshot => {
                    let snapshot_branch = if selected_branch.starts_with("ws/") {
                        clean_branch.clone()
                    } else {
                        selected_branch.clone()
                    };
                    let Some(orig_head) = orig_head_opt else {
                        let pack = Self::build_packfile_from_objects(&[])?;
                        return Ok((
                            pack,
                            ExportGitRefs {
                                default_branch: snapshot_branch,
                                ..Default::default()
                            },
                        ));
                    };
                    let (kind, raw_commit) = Self::read_object_with_depth(
                        &repo,
                        &orig_head,
                        MAX_PACKED_OBJECT_BYTES,
                        0,
                    )?;
                    if kind != GitObjKind::Commit {
                        return Err(TaskFlowError::GitSyncFailed(format!(
                            "HEAD object {orig_head} is not a commit"
                        )));
                    }
                    let (tree_oid, root_commit_bytes) =
                        Self::strip_commit_parents_for_snapshot(&raw_commit)?;
                    let packaged_head =
                        Self::git_object_oid(GitObjKind::Commit, &root_commit_bytes);
                    let oids = Self::collect_reachable_object_oids(
                        &repo,
                        &[tree_oid],
                        &HashSet::new(),
                        || false,
                    )?;
                    let mut seen = HashSet::with_capacity(oids.len() + 1);
                    let mut objs = Vec::with_capacity(oids.len() + 1);
                    for oid in oids {
                        if seen.insert(oid.clone()) {
                            objs.push(Self::read_object_with_depth(
                                &repo,
                                &oid,
                                MAX_PACKED_OBJECT_BYTES,
                                0,
                            )?);
                        }
                    }
                    if seen.insert(packaged_head.clone()) {
                        objs.push((GitObjKind::Commit, root_commit_bytes));
                    }
                    let pack = Self::build_packfile_from_objects(&objs)?;
                    let mut branches = BTreeMap::new();
                    branches.insert(
                        format!("refs/heads/{snapshot_branch}"),
                        packaged_head.clone(),
                    );
                    Ok((
                        pack,
                        ExportGitRefs {
                            default_branch: snapshot_branch,
                            original_head_commit_sha: Some(orig_head),
                            packaged_head_commit_sha: Some(packaged_head),
                            branches,
                            tags: BTreeMap::new(),
                        },
                    ))
                }
                WorkspaceGitHistoryMode::FullHistory => {
                    let mut branches = BTreeMap::new();
                    let mut tags = BTreeMap::new();
                    let mut roots_set = HashSet::new();
                    for (name, oid) in &all_refs {
                        if name.starts_with("refs/heads/") {
                            branches.insert(name.clone(), oid.clone());
                            roots_set.insert(oid.clone());
                        } else if name.starts_with("refs/tags/") {
                            tags.insert(name.clone(), oid.clone());
                            roots_set.insert(oid.clone());
                        }
                    }
                    if let Some(ref h) = orig_head_opt {
                        roots_set.insert(h.clone());
                    }
                    if roots_set.is_empty() {
                        let pack = Self::build_packfile_from_objects(&[])?;
                        return Ok((
                            pack,
                            ExportGitRefs {
                                default_branch: clean_branch,
                                ..Default::default()
                            },
                        ));
                    }
                    let roots: Vec<String> = roots_set.into_iter().collect();
                    let oids = Self::collect_reachable_object_oids(
                        &repo,
                        &roots,
                        &HashSet::new(),
                        || false,
                    )?;
                    let mut objs = Vec::with_capacity(oids.len());
                    for oid in oids {
                        objs.push(Self::read_object_with_depth(
                            &repo,
                            &oid,
                            MAX_PACKED_OBJECT_BYTES,
                            0,
                        )?);
                    }
                    let pack = Self::build_packfile_from_objects(&objs)?;
                    let full_default_branch =
                        if branches.contains_key(&format!("refs/heads/{selected_branch}")) {
                            selected_branch
                        } else {
                            clean_branch
                        };
                    Ok((
                        pack,
                        ExportGitRefs {
                            default_branch: full_default_branch,
                            original_head_commit_sha: orig_head_opt.clone(),
                            packaged_head_commit_sha: orig_head_opt,
                            branches,
                            tags,
                        },
                    ))
                }
            }
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("export_portability_pack task failed: {e}")))?
    }

    /// Initializes and unpacks a portability PACK v2 buffer into an isolated staging bare repo dir.
    pub async fn prepare_staged_import_repo(
        &self,
        staging_repo_dir: &Path,
        default_branch: &str,
        pack_bytes: &[u8],
        refs: &ExportGitRefs,
    ) -> TaskFlowResult<()> {
        let clean_branch = Self::normalize_default_branch(default_branch);
        let dir = staging_repo_dir.to_path_buf();
        let pack = pack_bytes.to_vec();
        let refs = refs.clone();
        tokio::task::spawn_blocking(move || {
            let res = (|| -> TaskFlowResult<()> {
                if dir.exists() {
                    fs::remove_dir_all(&dir).map_err(|e| {
                        TaskFlowError::Internal(format!(
                            "clean stale staged repo '{}': {e}",
                            dir.display()
                        ))
                    })?;
                }
                Self::init_bare_repo_on_disk_with_branch(&dir, &clean_branch)?;
                if !pack.is_empty() {
                    Self::unpack_packfile_into_repo(&dir, &pack, MAX_PACKED_OBJECT_BYTES)?;
                }
                for (refname, oid) in &refs.branches {
                    if !refname.starts_with("refs/heads/") {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "invalid branch ref '{refname}' in git/refs.json"
                        )));
                    }
                    if oid.len() != 40 || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "invalid oid '{oid}' for branch '{refname}'"
                        )));
                    }
                    Self::apply_ref_command(
                        &dir,
                        &RefUpdateCommand {
                            old_oid: ZERO_OID.to_string(),
                            new_oid: oid.to_ascii_lowercase(),
                            refname: refname.clone(),
                        },
                    )?;
                }
                for (refname, oid) in &refs.tags {
                    if !refname.starts_with("refs/tags/") {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "invalid tag ref '{refname}' in git/refs.json"
                        )));
                    }
                    if oid.len() != 40 || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "invalid oid '{oid}' for tag '{refname}'"
                        )));
                    }
                    Self::apply_ref_command(
                        &dir,
                        &RefUpdateCommand {
                            old_oid: ZERO_OID.to_string(),
                            new_oid: oid.to_ascii_lowercase(),
                            refname: refname.clone(),
                        },
                    )?;
                }
                let head_ref = format!("refs/heads/{clean_branch}");
                if refs.branches.is_empty() || refs.branches.contains_key(&head_ref) {
                    let head_path = dir.join("HEAD");
                    let tmp_head =
                        head_path.with_extension(format!("tmp-{}", Uuid::new_v4().simple()));
                    fs::write(&tmp_head, format!("ref: {head_ref}\n"))
                        .map_err(|e| TaskFlowError::Internal(format!("write staged HEAD: {e}")))?;
                    atomic_rename_with_retry(&tmp_head, &head_path)
                        .map_err(|e| TaskFlowError::Internal(format!("commit staged HEAD: {e}")))?;
                }
                Ok(())
            })();
            if res.is_err() {
                let _ = fs::remove_dir_all(&dir);
            }
            res
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("prepare_staged_import_repo task failed: {e}"))
        })?
    }

    /// Returns true if `commit_sha` exists as a valid Git commit object in a staged bare repo dir.
    pub async fn staged_repo_contains_commit(
        &self,
        staging_repo_dir: &Path,
        commit_sha: &str,
    ) -> TaskFlowResult<bool> {
        let sha = commit_sha.trim().to_ascii_lowercase();
        if sha.len() != 40 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(false);
        }
        let dir = staging_repo_dir.to_path_buf();
        tokio::task::spawn_blocking(move || {
            matches!(
                Self::read_object_with_depth(&dir, &sha, MAX_PACKED_OBJECT_BYTES, 0),
                Ok((GitObjKind::Commit, _))
            )
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("staged_repo_contains_commit task failed: {e}"))
        })
    }

    /// Atomically moves a prepared staged bare repo into `repos_dir/<workspace_id>`, refusing overwrites.
    pub async fn commit_staged_import_repo(
        &self,
        workspace_id: &str,
        staging_repo_dir: &Path,
    ) -> TaskFlowResult<()> {
        let clean = Self::validate_workspace_id(workspace_id)?.to_string();
        let ws_lock = self.workspace_lock(&clean).await;
        let _guard = ws_lock.write_owned().await;
        let target = self.repo_path(&clean)?;
        if target.exists() {
            return Err(TaskFlowError::Conflict(format!(
                "builtin git repo for workspace '{clean}' already exists"
            )));
        }
        let staged = staging_repo_dir.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let _guard = _guard;
            if !Self::bare_repo_initialized(&staged) {
                return Err(TaskFlowError::InvalidRequest(
                    "staged import repo is not initialized".into(),
                ));
            }
            if target.exists() {
                return Err(TaskFlowError::Conflict(format!(
                    "builtin git repo for workspace '{clean}' already exists"
                )));
            }
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent).map_err(|e| {
                    TaskFlowError::Internal(format!(
                        "create builtin git parent '{}': {e}",
                        parent.display()
                    ))
                })?;
            }
            if atomic_rename_with_retry(&staged, &target).is_ok() {
                return Ok(());
            }
            // Cross-device fallback: copy into sibling temp dir, rename, then remove source.
            let parent = target.parent().unwrap_or_else(|| Path::new("."));
            let tmp_target = parent.join(format!(".{clean}.importing-{}", Uuid::new_v4().simple()));
            let copy_res = Self::copy_dir_recursive(&staged, &tmp_target);
            if let Err(e) = copy_res {
                let _ = fs::remove_dir_all(&tmp_target);
                return Err(TaskFlowError::Internal(format!(
                    "copy staged import repo to '{}': {e}",
                    tmp_target.display()
                )));
            }
            if let Err(e) = atomic_rename_with_retry(&tmp_target, &target) {
                let _ = fs::remove_dir_all(&tmp_target);
                return Err(TaskFlowError::Internal(format!(
                    "finalize staged import repo '{}': {e}",
                    target.display()
                )));
            }
            let _ = fs::remove_dir_all(&staged);
            Ok(())
        })
        .await
        .map_err(|e| {
            TaskFlowError::Internal(format!("commit_staged_import_repo task failed: {e}"))
        })?
    }
}

fn ok_git_stream_response(
    content_type: &str,
    rx: tokio::sync::mpsc::Receiver<Result<Bytes, std::io::Error>>,
) -> Response {
    let mut resp = Response::new(axum::body::Body::from_stream(ReceiverStream::new(rx)));
    *resp.status_mut() = StatusCode::OK;
    if let Ok(hv) = HeaderValue::from_str(content_type) {
        resp.headers_mut().insert(header::CONTENT_TYPE, hv);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp
}

fn unauthorized_git_response(msg: &str) -> Response {
    let mut resp = Response::new(axum::body::Body::from(msg.to_string()));
    *resp.status_mut() = StatusCode::UNAUTHORIZED;
    resp.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Bearer realm=\"taskflow-builtin-git\""),
    );
    resp
}

fn plain_err(status: StatusCode, msg: &str) -> Response {
    let mut resp = Response::new(axum::body::Body::from(msg.to_string()));
    *resp.status_mut() = status;
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        extract::{Path as AxumPath, Query, State},
        routing::{get, post},
    };
    use std::process::Command;

    #[derive(Deserialize)]
    struct InfoRefsQ {
        service: Option<String>,
    }

    async fn info_refs_ep(
        State(git): State<Arc<BuiltinGitService>>,
        AxumPath(ws_repo): AxumPath<String>,
        Query(q): Query<InfoRefsQ>,
        headers: HeaderMap,
    ) -> Response {
        git.handle_info_refs(&ws_repo, q.service.as_deref(), &headers)
            .await
    }

    async fn upload_pack_ep(
        State(git): State<Arc<BuiltinGitService>>,
        AxumPath(ws_repo): AxumPath<String>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        git.handle_upload_pack(&ws_repo, &headers, body).await
    }

    async fn receive_pack_ep(
        State(git): State<Arc<BuiltinGitService>>,
        AxumPath(ws_repo): AxumPath<String>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        git.handle_receive_pack(&ws_repo, &headers, body).await
    }

    #[tokio::test]
    async fn verify_token_for_node_blocks_cross_node_reuse_and_allows_matching_or_recovery() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().to_string_lossy().to_string(),
            keep_recent_epochs: 2,
            default_token_ttl_secs: 300,
            max_pack_size_bytes: 16 * 1024 * 1024,
        })
        .unwrap();
        let tok_node_a = svc
            .issue_scoped_token("WS-NODE-BIND", "node-a", 1, Some(300))
            .await;
        let mut hdr_a = HeaderMap::new();
        hdr_a.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {tok_node_a}")).unwrap(),
        );
        assert!(
            svc.verify_token_for_node("WS-NODE-BIND", &hdr_a, Some("node-a"))
                .await
                .is_ok()
        );
        assert!(
            svc.verify_token_for_node("WS-NODE-BIND", &hdr_a, None)
                .await
                .is_ok()
        );
        let err = svc
            .verify_token_for_node("WS-NODE-BIND", &hdr_a, Some("node-b"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("node-a"));
        assert!(err.to_string().contains("node-b"));

        let tok_recovery = svc
            .issue_scoped_token("WS-NODE-BIND", "recovery", 1, Some(300))
            .await;
        let mut hdr_rec = HeaderMap::new();
        hdr_rec.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {tok_recovery}")).unwrap(),
        );
        assert!(
            svc.verify_token_for_node("WS-NODE-BIND", &hdr_rec, Some("node-b"))
                .await
                .is_ok()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_git_cli_clone_commit_push_fetch_and_token_scoping() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = Arc::new(
            BuiltinGitService::new(BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 1,
                default_token_ttl_secs: 600,
                ..Default::default()
            })
            .unwrap(),
        );
        svc.ensure_repo("WS-GIT-1").await.unwrap();
        svc.ensure_repo("WS-GIT-2").await.unwrap();

        let app = Router::new()
            .route("/git/{ws_repo}/info/refs", get(info_refs_ep))
            .route("/git/{ws_repo}/git-upload-pack", post(upload_pack_ep))
            .route("/git/{ws_repo}/git-receive-pack", post(receive_pack_ep))
            .with_state(Arc::clone(&svc));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tok_ep1 = svc
            .issue_scoped_token("WS-GIT-1", "node-a", 1, Some(300))
            .await;
        let url_ws1 = format!("http://{addr}/git/WS-GIT-1.git");
        let auth_hdr = format!("http.extraHeader=Authorization: Bearer {tok_ep1}");

        let git_no_proxy = || {
            let mut c = Command::new("git");
            c.stdin(std::process::Stdio::null())
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("https_proxy")
                .env_remove("HTTPS_PROXY")
                .env("NO_PROXY", "*")
                .env("no_proxy", "*")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GCM_INTERACTIVE", "never")
                .env("GIT_ASKPASS", "");
            c
        };

        // Unauthorized clone must fail when no token is sent.
        let unauth_out = git_no_proxy()
            .args([
                "clone",
                &url_ws1,
                tmp.path().join("unauth").to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(!unauth_out.status.success());

        // Cross-workspace token must fail!
        let url_ws2 = format!("http://{addr}/git/WS-GIT-2.git");
        let cross_out = git_no_proxy()
            .args([
                "-c",
                &auth_hdr,
                "clone",
                &url_ws2,
                tmp.path().join("cross").to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(!cross_out.status.success());

        // Authorized clone of empty repo WS-GIT-1 -> create commits -> push epoch-1 & main.
        let work_a = tmp.path().join("work-a");
        let clone_a = git_no_proxy()
            .args(["-c", &auth_hdr, "clone", &url_ws1, work_a.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(
            clone_a.status.success(),
            "clone_a stderr: {}",
            String::from_utf8_lossy(&clone_a.stderr)
        );

        for args in [
            vec!["config", "user.name", "TaskFlow"],
            vec!["config", "user.email", "tf@example.local"],
            vec!["config", "core.autocrlf", "false"],
            vec!["checkout", "-b", "ws/WS-GIT-1/epoch-1"],
        ] {
            let st = Command::new("git")
                .args(&args)
                .current_dir(&work_a)
                .status()
                .unwrap();
            assert!(st.success());
        }

        fs::create_dir_all(work_a.join(".taskflow/outcomes")).unwrap();
        fs::write(
            work_a.join(".taskflow/context.json"),
            r#"{"workspace_id":"WS-GIT-1","epoch":1}"#,
        )
        .unwrap();
        fs::write(
            work_a.join(".taskflow/outcomes/TSK-1.json"),
            r#"{"result":"ok"}"#,
        )
        .unwrap();
        let big_text: String = (0..200).map(|i| format!("line-{i:04}-payload\n")).collect();
        fs::write(work_a.join("deliverable.txt"), &big_text).unwrap();

        assert!(
            Command::new("git")
                .args(["add", "-A"])
                .current_dir(&work_a)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["commit", "-m", "epoch 1"])
                .current_dir(&work_a)
                .status()
                .unwrap()
                .success()
        );

        let push_a = git_no_proxy()
            .args(["-c", &auth_hdr, "push", "origin", "ws/WS-GIT-1/epoch-1"])
            .current_dir(&work_a)
            .output()
            .unwrap();
        assert!(
            push_a.status.success(),
            "push_a stderr: {}",
            String::from_utf8_lossy(&push_a.stderr)
        );

        // Second commit producing OFS_DELTA pack -> push epoch-2.
        fs::write(
            work_a.join("deliverable.txt"),
            format!("{big_text}line-0200-delta-update\n"),
        )
        .unwrap();
        assert!(
            Command::new("git")
                .args(["checkout", "-b", "ws/WS-GIT-1/epoch-2"])
                .current_dir(&work_a)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["add", "-A"])
                .current_dir(&work_a)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["commit", "-m", "epoch 2 delta"])
                .current_dir(&work_a)
                .status()
                .unwrap()
                .success()
        );
        let push_delta = git_no_proxy()
            .args(["-c", &auth_hdr, "push", "origin", "ws/WS-GIT-1/epoch-2"])
            .current_dir(&work_a)
            .output()
            .unwrap();
        assert!(
            push_delta.status.success(),
            "push_delta stderr: {}",
            String::from_utf8_lossy(&push_delta.stderr)
        );

        let commit2 = String::from_utf8(
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&work_a)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();

        // Inspect committed files directly via pure-Rust builtin-git reader!
        let files = svc
            .list_files_at_commit("WS-GIT-1", &commit2)
            .await
            .unwrap();
        let paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
        assert!(paths.contains(&".taskflow/context.json"));
        assert!(paths.contains(&".taskflow/outcomes/TSK-1.json"));
        assert!(paths.contains(&"deliverable.txt"));

        let deliv = svc
            .read_file_at_commit("WS-GIT-1", &commit2, "deliverable.txt")
            .await
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&deliv).contains("line-0200-delta-update"));

        // Node B fetches epoch-1 then incremental fetches epoch-2 using a new token!
        let tok_ep2 = svc
            .issue_scoped_token("WS-GIT-1", "node-b", 2, Some(300))
            .await;
        let auth_hdr_b = format!("http.extraHeader=Authorization: Bearer {tok_ep2}");
        let work_b = tmp.path().join("work-b");
        fs::create_dir_all(&work_b).unwrap();
        assert!(
            Command::new("git")
                .args(["init"])
                .current_dir(&work_b)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["remote", "add", "origin", &url_ws1])
                .current_dir(&work_b)
                .status()
                .unwrap()
                .success()
        );
        let fetch_1 = git_no_proxy()
            .args(["-c", &auth_hdr_b, "fetch", "origin", "ws/WS-GIT-1/epoch-1"])
            .current_dir(&work_b)
            .output()
            .unwrap();
        assert!(
            fetch_1.status.success(),
            "fetch_1 stderr: {}",
            String::from_utf8_lossy(&fetch_1.stderr)
        );
        let fetch_2 = git_no_proxy()
            .args(["-c", &auth_hdr_b, "fetch", "origin", "ws/WS-GIT-1/epoch-2"])
            .current_dir(&work_b)
            .output()
            .unwrap();
        assert!(
            fetch_2.status.success(),
            "fetch_2 stderr: {}",
            String::from_utf8_lossy(&fetch_2.stderr)
        );
        assert!(
            Command::new("git")
                .args(["checkout", "FETCH_HEAD"])
                .current_dir(&work_b)
                .status()
                .unwrap()
                .success()
        );
        let b_content = fs::read_to_string(work_b.join("deliverable.txt")).unwrap();
        assert!(b_content.contains("line-0200-delta-update"));

        // Epoch-1 token revocation + old branch pruning.
        svc.revoke_epoch_below("WS-GIT-1", 2).await;
        let revoked_fetch = git_no_proxy()
            .args(["-c", &auth_hdr, "fetch", "origin", "ws/WS-GIT-1/epoch-2"])
            .current_dir(&work_b)
            .output()
            .unwrap();
        assert!(!revoked_fetch.status.success());

        // keep_recent_epochs = 1, current_epoch = 3 -> prunes epoch-1.
        let pruned = svc.prune_old_epochs("WS-GIT-1", 3).await.unwrap();
        assert_eq!(pruned, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn control_commit_workspace_files_fsck_clone_and_digest_parity() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = Arc::new(
            BuiltinGitService::new(BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 1,
                default_token_ttl_secs: 600,
                ..Default::default()
            })
            .unwrap(),
        );
        svc.ensure_repo("WS-SEED-1").await.unwrap();

        // Reserved paths must be rejected.
        let bad_res = svc
            .commit_workspace_files(
                "WS-SEED-1",
                "main",
                None,
                0,
                1,
                "Seed Goal",
                &WorkspaceRetentionPolicy::GoalDeclaredFiles {
                    allow_globs: vec!["docs/**".into()],
                    deny_globs: vec![],
                    max_file_size_bytes: None,
                    total_max_bytes: None,
                    max_file_count: None,
                },
                &[WorkspaceSeedFile {
                    path: "../escape.md".into(),
                    content: "bad".into(),
                }],
                &[],
                "invalid",
            )
            .await;
        assert!(matches!(bad_res, Err(TaskFlowError::InvalidRequest(_))));

        // Initial commit with nested `.md` files & canonical tree ordering test (`doc` vs `doc.md`).
        let policy = WorkspaceRetentionPolicy::GoalDeclaredFiles {
            allow_globs: vec!["docs/**".into(), "doc.md".into()],
            deny_globs: vec![],
            max_file_size_bytes: None,
            total_max_bytes: None,
            max_file_count: None,
        };
        let out1 = svc
            .commit_workspace_files(
                "WS-SEED-1",
                "main",
                None,
                0,
                1,
                "Seed Goal",
                &policy,
                &[
                    WorkspaceSeedFile {
                        path: "docs/design.md".into(),
                        content: "# Design\nHello seed\n".into(),
                    },
                    WorkspaceSeedFile {
                        path: "docs/sub/notes.md".into(),
                        content: "Nested notes\n".into(),
                    },
                    WorkspaceSeedFile {
                        path: "doc.md".into(),
                        content: "Root doc\n".into(),
                    },
                    WorkspaceSeedFile {
                        path: "doc/inside.md".into(),
                        content: "Dir sort test\n".into(),
                    },
                ],
                &[],
                "init seed files",
            )
            .await
            .unwrap();
        assert_eq!(out1.context_revision, 1);

        // Incremental commit: upsert 1 file, delete `doc/inside.md`.
        let out2 = svc
            .commit_workspace_files(
                "WS-SEED-1",
                "main",
                Some(&out1.commit_sha),
                0,
                2,
                "Seed Goal Updated",
                &policy,
                &[WorkspaceSeedFile {
                    path: "docs/addendum.md".into(),
                    content: "Addendum content\n".into(),
                }],
                &["doc/inside.md".into()],
                "update and remove seed file",
            )
            .await
            .unwrap();
        assert_eq!(out2.context_revision, 2);

        // Real git fsck --strict on the bare repository.
        let bare_repo = tmp.path().join("repos").join("WS-SEED-1.git");
        let fsck = Command::new("git")
            .args(["fsck", "--strict"])
            .current_dir(&bare_repo)
            .output()
            .unwrap();
        assert!(
            fsck.status.success(),
            "git fsck failed: {}",
            String::from_utf8_lossy(&fsck.stderr)
        );

        // Serve over HTTP and verify real `git clone` + digest parity with agent `compute_context_digest`.
        let app = Router::new()
            .route("/git/{ws_repo}/info/refs", get(info_refs_ep))
            .route("/git/{ws_repo}/git-upload-pack", post(upload_pack_ep))
            .with_state(Arc::clone(&svc));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tok = svc
            .issue_scoped_token("WS-SEED-1", "node-test", 1, Some(300))
            .await;
        let work_dir = tmp.path().join("cloned-seed");
        let clone_out = Command::new("git")
            .stdin(std::process::Stdio::null())
            .env_remove("http_proxy")
            .env_remove("HTTP_PROXY")
            .env_remove("https_proxy")
            .env_remove("HTTPS_PROXY")
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .args([
                "-c",
                &format!("http.extraHeader=Authorization: Bearer {tok}"),
                "-c",
                "core.autocrlf=false",
                "clone",
                &format!("http://{addr}/git/WS-SEED-1.git"),
                work_dir.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            clone_out.status.success(),
            "clone failed: {}",
            String::from_utf8_lossy(&clone_out.stderr)
        );
        assert!(work_dir.join("docs/design.md").exists());
        assert!(work_dir.join("docs/addendum.md").exists());
        assert!(!work_dir.join("doc/inside.md").exists());

        let agent_digest =
            taskflow_agent_mods::git_workspace::compute_context_digest(&work_dir).unwrap();
        assert_eq!(agent_digest, out2.context_digest_sha256);

        // Regression test 1: File/directory collision (`docs` file when `docs/design.md` exists).
        let collision = svc
            .commit_workspace_files(
                "WS-SEED-1",
                "main",
                Some(&out2.commit_sha),
                0,
                3,
                "Seed Goal",
                &policy,
                &[WorkspaceSeedFile {
                    path: "docs".into(),
                    content: "colliding file".into(),
                }],
                &[],
                "should fail on tree collision",
            )
            .await;
        assert!(matches!(collision, Err(TaskFlowError::InvalidRequest(_))));

        // Regression test 2: Windows-illegal chars, control chars, and reserved device names.
        for bad_path in [
            "docs/bad:name.md",
            "docs/CON.md",
            "docs/sub\nline.md",
            "docs/dir /note.md",
            "docs/trailing.",
        ] {
            let err = svc
                .commit_workspace_files(
                    "WS-SEED-1",
                    "main",
                    None,
                    0,
                    1,
                    "Seed Goal",
                    &policy,
                    &[WorkspaceSeedFile {
                        path: bad_path.into(),
                        content: "x".into(),
                    }],
                    &[],
                    "bad path",
                )
                .await;
            assert!(
                matches!(err, Err(TaskFlowError::InvalidRequest(_))),
                "expected InvalidRequest for '{bad_path}'"
            );
        }

        // Regression test 3: `rollback_branch_ref` restores prior OID and deletes newly created ref.
        svc.rollback_branch_ref("WS-SEED-1", "main", Some(&out1.commit_sha))
            .await
            .unwrap();
        let rolled_ref = fs::read_to_string(bare_repo.join("refs/heads/main")).unwrap();
        assert_eq!(rolled_ref.trim(), out1.commit_sha);

        svc.commit_workspace_files(
            "WS-SEED-1",
            "ephemeral-branch",
            None,
            0,
            1,
            "Temp",
            &policy,
            &[],
            &[],
            "temp branch",
        )
        .await
        .unwrap();
        assert!(bare_repo.join("refs/heads/ephemeral-branch").exists());
        svc.rollback_branch_ref("WS-SEED-1", "ephemeral-branch", None)
            .await
            .unwrap();
        assert!(!bare_repo.join("refs/heads/ephemeral-branch").exists());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_git_cli_clone_succeeds_when_only_epoch_branch_exists_without_main() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = Arc::new(
            BuiltinGitService::new(BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 2,
                default_token_ttl_secs: 600,
                ..Default::default()
            })
            .unwrap(),
        );
        svc.ensure_repo("WS-NO-MAIN").await.unwrap();

        let app = Router::new()
            .route("/git/{ws_repo}/info/refs", get(info_refs_ep))
            .route("/git/{ws_repo}/git-upload-pack", post(upload_pack_ep))
            .route("/git/{ws_repo}/git-receive-pack", post(receive_pack_ep))
            .with_state(Arc::clone(&svc));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tok = svc
            .issue_scoped_token("WS-NO-MAIN", "node-a", 1, Some(300))
            .await;
        let url = format!("http://{addr}/git/WS-NO-MAIN.git");
        let auth_hdr = format!("http.extraHeader=Authorization: Bearer {tok}");

        let git_no_proxy = || {
            let mut c = Command::new("git");
            c.stdin(std::process::Stdio::null())
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("https_proxy")
                .env_remove("HTTPS_PROXY")
                .env("NO_PROXY", "*")
                .env("no_proxy", "*")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GCM_INTERACTIVE", "never")
                .env("GIT_ASKPASS", "");
            c
        };

        // Push ONLY ws/WS-NO-MAIN/epoch-1 (never push refs/heads/main).
        let src_dir = tmp.path().join("src");
        fs::create_dir_all(&src_dir).unwrap();
        for args in [
            vec!["init"],
            vec!["config", "user.name", "TaskFlow"],
            vec!["config", "user.email", "tf@example.local"],
            vec!["checkout", "-b", "ws/WS-NO-MAIN/epoch-1"],
        ] {
            assert!(
                Command::new("git")
                    .args(&args)
                    .current_dir(&src_dir)
                    .status()
                    .unwrap()
                    .success()
            );
        }
        fs::create_dir_all(src_dir.join(".taskflow")).unwrap();
        fs::write(
            src_dir.join(".taskflow/context.json"),
            r#"{"workspace_id":"WS-NO-MAIN","epoch":1}"#,
        )
        .unwrap();
        assert!(
            Command::new("git")
                .args(["add", "-A"])
                .current_dir(&src_dir)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["commit", "-m", "epoch 1 only"])
                .current_dir(&src_dir)
                .status()
                .unwrap()
                .success()
        );
        let expected_sha = String::from_utf8(
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&src_dir)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();
        assert!(
            Command::new("git")
                .args(["remote", "add", "origin", &url])
                .current_dir(&src_dir)
                .status()
                .unwrap()
                .success()
        );
        let push_out = git_no_proxy()
            .args(["-c", &auth_hdr, "push", "origin", "ws/WS-NO-MAIN/epoch-1"])
            .current_dir(&src_dir)
            .output()
            .unwrap();
        assert!(
            push_out.status.success(),
            "push failed: {}",
            String::from_utf8_lossy(&push_out.stderr)
        );

        // Simulate legacy bare repos on disk whose HEAD dangles at refs/heads/main.
        let bare_repo = tmp.path().join("repos").join("WS-NO-MAIN.git");
        fs::write(bare_repo.join("HEAD"), b"ref: refs/heads/main\n").unwrap();

        // Real git clone must succeed without `error: no such remote ref refs/heads/main`.
        let clone_dir = tmp.path().join("cloned");
        let clone_out = git_no_proxy()
            .args([
                "-c",
                &auth_hdr,
                "clone",
                "-c",
                "core.autocrlf=false",
                "--",
                &url,
                clone_dir.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            clone_out.status.success(),
            "clone failed: {}",
            String::from_utf8_lossy(&clone_out.stderr)
        );
        let cloned_sha = String::from_utf8(
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&clone_dir)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();
        assert_eq!(cloned_sha, expected_sha);
        assert!(clone_dir.join(".taskflow/context.json").exists());

        // Verify select_advertised_head ignores tag-only repos and picks highest epoch branch.
        let mut tag_only_refs = BTreeMap::new();
        tag_only_refs.insert("refs/tags/v1.0".to_string(), expected_sha.clone());
        assert_eq!(
            BuiltinGitService::select_advertised_head(&bare_repo, &tag_only_refs),
            (None, None)
        );

        let mut multi_epoch_refs = BTreeMap::new();
        multi_epoch_refs.insert("refs/heads/ws/WS-NO-MAIN/epoch-2".into(), "2".repeat(40));
        multi_epoch_refs.insert("refs/heads/ws/WS-NO-MAIN/epoch-10".into(), "a".repeat(40));
        assert_eq!(
            BuiltinGitService::select_advertised_head(&bare_repo, &multi_epoch_refs),
            (
                Some("refs/heads/ws/WS-NO-MAIN/epoch-10".to_string()),
                Some("a".repeat(40))
            )
        );
    }

    #[tokio::test]
    async fn purge_ephemeral_session_removes_draft_files_and_rejects_main() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            keep_recent_epochs: 2,
            default_token_ttl_secs: 3600,
            max_pack_size_bytes: 256 * 1024 * 1024,
        })
        .unwrap();
        svc.ensure_repo("WS-PURGE-GIT").await.unwrap();

        let src_dir = tmp.path().join("src");
        fs::create_dir_all(src_dir.join(".taskflow/sessions")).unwrap();
        fs::write(
            src_dir.join(".taskflow/sessions/main.meta.json"),
            b"{\"session_key\":\"main\",\"closed\":false}",
        )
        .unwrap();
        fs::write(
            src_dir.join(".taskflow/sessions/draft-xyz123.meta.json"),
            b"{\"session_key\":\"draft-xyz123\",\"closed\":true}",
        )
        .unwrap();
        fs::write(
            src_dir.join(".taskflow/sessions/draft-xyz123.jsonl"),
            b"{\"seq\":1}\n",
        )
        .unwrap();
        fs::write(
            src_dir.join(".taskflow/sessions/draft-xyz123.archive-0001.jsonl"),
            b"{\"seq\":0}\n",
        )
        .unwrap();
        for args in [
            vec!["init", "-b", "main"],
            vec!["config", "user.name", "tester"],
            vec!["config", "user.email", "tester@example.com"],
            vec!["add", "-A"],
            vec!["commit", "-m", "seed sessions"],
        ] {
            assert!(
                Command::new("git")
                    .args(&args)
                    .current_dir(&src_dir)
                    .status()
                    .unwrap()
                    .success()
            );
        }
        let bare = tmp.path().join("repos/WS-PURGE-GIT.git");
        assert!(
            Command::new("git")
                .args([
                    "push",
                    bare.to_str().unwrap(),
                    "HEAD:refs/heads/ws/WS-PURGE-GIT/epoch-1",
                ])
                .current_dir(&src_dir)
                .status()
                .unwrap()
                .success()
        );
        let head_sha = String::from_utf8(
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&src_dir)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();

        let rej = svc
            .mutate_workspace_files_extended(
                "WS-PURGE-GIT",
                "ws/WS-PURGE-GIT/epoch-1",
                Some(&head_sha),
                1,
                2,
                "goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::PurgeEphemeralSession {
                    session_key: "main".into(),
                }],
                "reject main purge",
            )
            .await;
        assert!(matches!(rej, Err(TaskFlowError::InvalidRequest(_))));

        let (out, changed) = svc
            .mutate_workspace_files_extended(
                "WS-PURGE-GIT",
                "ws/WS-PURGE-GIT/epoch-1",
                Some(&head_sha),
                1,
                2,
                "goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::PurgeEphemeralSession {
                    session_key: "draft-xyz123".into(),
                }],
                "purge draft-xyz123",
            )
            .await
            .expect("purge draft-xyz123 must succeed");
        assert_eq!(
            changed,
            vec![
                ".taskflow/sessions/draft-xyz123.archive-0001.jsonl",
                ".taskflow/sessions/draft-xyz123.jsonl",
                ".taskflow/sessions/draft-xyz123.meta.json",
            ]
        );
        assert!(
            svc.read_file_at_commit(
                "WS-PURGE-GIT",
                &out.commit_sha,
                ".taskflow/sessions/draft-xyz123.archive-0001.jsonl"
            )
            .await
            .unwrap()
            .is_none()
        );
        assert!(
            svc.read_file_at_commit(
                "WS-PURGE-GIT",
                &out.commit_sha,
                ".taskflow/sessions/draft-xyz123.meta.json"
            )
            .await
            .unwrap()
            .is_none()
        );
        assert!(
            svc.read_file_at_commit(
                "WS-PURGE-GIT",
                &out.commit_sha,
                ".taskflow/sessions/draft-xyz123.jsonl"
            )
            .await
            .unwrap()
            .is_none()
        );
        assert!(
            svc.read_file_at_commit(
                "WS-PURGE-GIT",
                &out.commit_sha,
                ".taskflow/sessions/main.meta.json"
            )
            .await
            .unwrap()
            .is_some(),
            "main session file must remain intact"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rust_streaming_upload_pack_serves_clone_fetch_and_cancels_cleanly() {
        use axum::body::to_bytes;

        let tmp = tempfile::tempdir().unwrap();
        let svc = Arc::new(
            BuiltinGitService::new(BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 2,
                default_token_ttl_secs: 3600,
                max_pack_size_bytes: 256 * 1024 * 1024,
            })
            .unwrap(),
        );
        svc.ensure_repo("WS-STREAM-1").await.unwrap();

        // Seed multi-file commits with >65KB payload so SidebandPackWriter exercises multi-chunk framing.
        let large_blob = "0123456789abcdef".repeat(6000); // ~96 KiB
        let (c1, _) = svc
            .mutate_workspace_files_extended(
                "WS-STREAM-1",
                "ws/WS-STREAM-1/epoch-1",
                None,
                1,
                1,
                "stream goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[
                    WorkspaceFileOp::Upsert {
                        path: "docs/large.txt".into(),
                        content: large_blob.clone(),
                        base_sha256: None,
                    },
                    WorkspaceFileOp::Upsert {
                        path: "notes/a.txt".into(),
                        content: "v1".into(),
                        base_sha256: None,
                    },
                ],
                "seed commit 1",
            )
            .await
            .unwrap();
        let (c2, _) = svc
            .mutate_workspace_files_extended(
                "WS-STREAM-1",
                "ws/WS-STREAM-1/epoch-2",
                Some(&c1.commit_sha),
                2,
                2,
                "stream goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::Upsert {
                    path: "notes/a.txt".into(),
                    content: "v2".into(),
                    base_sha256: None,
                }],
                "seed commit 2",
            )
            .await
            .unwrap();

        // Start a test Smart HTTP server that bypasses native git and exercises `spawn_rust_upload_pack_stream` directly.
        async fn rust_upload_pack_ep(
            State(git): State<Arc<BuiltinGitService>>,
            AxumPath(ws_repo): AxumPath<String>,
            headers: HeaderMap,
            body: Bytes,
        ) -> Response {
            if let Err(err) = git.verify_token(&ws_repo, &headers).await {
                return unauthorized_git_response(&err.to_string());
            }
            let clean_ws = BuiltinGitService::validate_workspace_id(&ws_repo)
                .unwrap()
                .to_string();
            let payload = maybe_gunzip_async(&headers, body, git.config.max_pack_size_bytes)
                .await
                .unwrap();
            let ws_lock = git.workspace_lock(&clean_ws).await;
            let guard = ws_lock.read_owned().await;
            let repo = git.repo_path(&clean_ws).unwrap();
            let (wants, haves, caps, saw_done) = parse_upload_pack_request(&payload).unwrap();
            if !saw_done || wants.is_empty() {
                let mut resp = Vec::new();
                write_pkt_line(&mut resp, b"NAK\n");
                return ok_git_response("application/x-git-upload-pack-result", resp);
            }
            let sideband_max_chunk = sideband_max_chunk_from_caps(&caps);
            BuiltinGitService::spawn_rust_upload_pack_stream(
                repo,
                wants,
                haves,
                sideband_max_chunk,
                guard,
            )
        }

        let app = Router::new()
            .route("/git/{ws_repo}/info/refs", get(info_refs_ep))
            .route("/git/{ws_repo}/git-upload-pack", post(rust_upload_pack_ep))
            .with_state(svc.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tok = svc
            .issue_scoped_token("WS-STREAM-1", "node-1", 2, Some(300))
            .await;
        let auth_hdr = format!("http.extraHeader=Authorization: Bearer {tok}");
        let url = format!("http://{addr}/git/WS-STREAM-1.git");
        let git_no_proxy = || {
            let mut c = Command::new("git");
            c.stdin(std::process::Stdio::null())
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("https_proxy")
                .env_remove("HTTPS_PROXY")
                .env("NO_PROXY", "*")
                .env("no_proxy", "*")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GCM_INTERACTIVE", "never")
                .env("GIT_ASKPASS", "");
            c
        };

        let clone_dir = tmp.path().join("cloned-rust-stream");
        let clone_out = git_no_proxy()
            .args([
                "-c",
                &auth_hdr,
                "clone",
                "--branch",
                "ws/WS-STREAM-1/epoch-1",
                &url,
                clone_dir.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            clone_out.status.success(),
            "rust stream clone failed: {}",
            String::from_utf8_lossy(&clone_out.stderr)
        );
        assert_eq!(
            fs::read_to_string(clone_dir.join("docs/large.txt")).unwrap(),
            large_blob
        );

        // Incremental fetch of epoch-2 (with epoch-1 as `have`) must succeed and update notes/a.txt.
        let fetch_out = git_no_proxy()
            .args(["-c", &auth_hdr, "fetch", "origin", "ws/WS-STREAM-1/epoch-2"])
            .current_dir(&clone_dir)
            .output()
            .unwrap();
        assert!(
            fetch_out.status.success(),
            "rust stream fetch failed: {}",
            String::from_utf8_lossy(&fetch_out.stderr)
        );
        assert!(
            Command::new("git")
                .args(["checkout", &c2.commit_sha])
                .current_dir(&clone_dir)
                .status()
                .unwrap()
                .success()
        );
        assert_eq!(
            fs::read_to_string(clone_dir.join("notes/a.txt")).unwrap(),
            "v2"
        );

        // Early cancellation: dropping the streaming Body must release ws_lock promptly.
        let repo = svc.repo_path("WS-STREAM-1").unwrap();
        let ws_lock = svc.workspace_lock("WS-STREAM-1").await;
        let guard = ws_lock.clone().read_owned().await;
        let resp = BuiltinGitService::spawn_rust_upload_pack_stream(
            repo,
            vec![c2.commit_sha.clone()],
            HashSet::new(),
            Some(65500),
            guard,
        );
        drop(resp);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), ws_lock.write())
            .await
            .expect("ws_lock must be released promptly when streaming response is dropped");

        // Sanity check full stream bytes and legacy `side-band` (<=1000B pkt-line) framing.
        let guard2 = ws_lock.read_owned().await;
        let resp2 = BuiltinGitService::spawn_rust_upload_pack_stream(
            svc.repo_path("WS-STREAM-1").unwrap(),
            vec![c2.commit_sha],
            HashSet::new(),
            Some(995),
            guard2,
        );
        let bytes = to_bytes(resp2.into_body(), 16 * 1024 * 1024).await.unwrap();
        assert!(bytes.starts_with(b"0008NAK\n"));
        assert!(bytes.ends_with(b"0000"));
        let mut cursor = 8usize;
        while cursor + 4 <= bytes.len() {
            let hdr = std::str::from_utf8(&bytes[cursor..cursor + 4]).unwrap();
            if hdr == "0000" {
                cursor += 4;
                break;
            }
            let pkt_len = usize::from_str_radix(hdr, 16).unwrap();
            assert!(
                pkt_len <= 1000,
                "legacy side-band pkt-line must be <= 1000 bytes, got {pkt_len}"
            );
            assert_eq!(bytes[cursor + 4], 1);
            cursor += pkt_len;
        }
        assert_eq!(cursor, bytes.len());

        server.abort();
    }

    #[tokio::test]
    async fn mutate_workspace_files_inherits_rev0_init_parent_and_rejects_rev1_advance_when_parent_none()
     {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            keep_recent_epochs: 1,
            default_token_ttl_secs: 600,
            ..Default::default()
        })
        .unwrap();
        svc.ensure_repo("WS-PAR").await.unwrap();
        let bare = svc.repo_path("WS-PAR").unwrap();

        let seed = tmp.path().join("seed");
        fs::create_dir_all(seed.join(".taskflow")).unwrap();
        fs::write(seed.join(".gitignore"), "tmp/\n").unwrap();
        let init_ctx = WorkspaceContextFile {
            schema_version: "2.0".to_string(),
            workspace_id: "WS-PAR".to_string(),
            epoch: 1,
            context_revision: 0,
            common_goal: "goal".to_string(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            shared_facts: serde_json::json!({}),
            completed_task_refs: BTreeMap::new(),
            active_execution: None,
            retained_files_hashes: BTreeMap::new(),
            process_data_anchor: None,
            process_data_anchors: Vec::new(),
            updated_at: "2026-12-11T00:00:00Z".to_string(),
        };
        fs::write(
            seed.join(".taskflow/context.json"),
            serde_json::to_vec_pretty(&init_ctx).unwrap(),
        )
        .unwrap();

        let run = |dir: &Path, args: &[&str]| -> String {
            let out = Command::new("git")
                .args(args)
                .current_dir(dir)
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
        run(&seed, &["init"]);
        run(&seed, &["config", "user.name", "TaskFlow Test"]);
        run(&seed, &["config", "user.email", "test@localhost"]);
        run(&seed, &["add", "-A"]);
        run(&seed, &["commit", "-m", "init workspace WS-PAR"]);
        let init_sha = run(&seed, &["rev-parse", "HEAD"]);
        run(
            &seed,
            &[
                "push",
                bare.to_str().unwrap(),
                "HEAD:refs/heads/ws/WS-PAR/epoch-1",
            ],
        );

        let (out, changed) = svc
            .mutate_workspace_files_extended(
                "WS-PAR",
                "ws/WS-PAR/epoch-1",
                None,
                1,
                1,
                "goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::UpsertBytes {
                    path: "subsessions/SUB-1/BRIEF.md".into(),
                    content: b"# Brief\n".to_vec(),
                }],
                "brief",
            )
            .await
            .expect("rev-0 init root commit must be inherited when parent_commit_oid is None");
        assert_eq!(changed, vec!["subsessions/SUB-1/BRIEF.md".to_string()]);
        assert_eq!(out.parent_commit_sha.as_deref(), Some(init_sha.as_str()));
        assert_eq!(out.context_revision, 1);
        let actual_parent = run(&bare, &["rev-parse", "ws/WS-PAR/epoch-1^"]);
        assert_eq!(actual_parent, init_sha);

        let conflict = svc
            .mutate_workspace_files_extended(
                "WS-PAR",
                "ws/WS-PAR/epoch-1",
                None,
                1,
                2,
                "goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::UpsertBytes {
                    path: "subsessions/SUB-2/BRIEF.md".into(),
                    content: b"# Brief 2\n".to_vec(),
                }],
                "brief 2",
            )
            .await
            .unwrap_err();
        assert!(
            matches!(conflict, TaskFlowError::Conflict(_)),
            "expected Conflict when branch is already at rev 1 with parent_commit_oid=None, got {conflict:?}"
        );
        assert_eq!(
            run(&bare, &["rev-parse", "ws/WS-PAR/epoch-1"]),
            out.commit_sha
        );
    }

    #[tokio::test]
    async fn inspect_orphan_branch_advance_validates_strict_ancestry_context_and_rejects_diverged()
    {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            keep_recent_epochs: 1,
            default_token_ttl_secs: 600,
            ..Default::default()
        })
        .unwrap();
        svc.ensure_repo("WS-ORPH").await.unwrap();
        let bare = svc.repo_path("WS-ORPH").unwrap();
        let branch = "ws/WS-ORPH/epoch-1";

        let run = |dir: &Path, args: &[&str]| -> String {
            let out = Command::new("git")
                .args(args)
                .current_dir(dir)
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

        let work = tmp.path().join("work");
        fs::create_dir_all(work.join(".taskflow")).unwrap();
        let write_ctx = |dir: &Path, ws_id: &str, epoch: i64, rev: i64| {
            let ctx = WorkspaceContextFile {
                schema_version: "2.0".to_string(),
                workspace_id: ws_id.to_string(),
                epoch,
                context_revision: rev,
                common_goal: "goal".to_string(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                shared_facts: serde_json::json!({}),
                completed_task_refs: BTreeMap::new(),
                active_execution: None,
                retained_files_hashes: BTreeMap::new(),
                process_data_anchor: None,
                process_data_anchors: Vec::new(),
                updated_at: "2026-12-29T13:00:00Z".to_string(),
            };
            fs::write(
                dir.join(".taskflow/context.json"),
                serde_json::to_vec_pretty(&ctx).unwrap(),
            )
            .unwrap();
        };

        run(&work, &["init"]);
        run(&work, &["config", "user.name", "TaskFlow Test"]);
        run(&work, &["config", "user.email", "test@localhost"]);
        run(&work, &["checkout", "-b", branch]);
        fs::write(work.join("notes.md"), "v1\n").unwrap();
        write_ctx(&work, "WS-ORPH", 1, 1);
        run(&work, &["add", "-A"]);
        run(
            &work,
            &[
                "commit",
                "-m",
                "checkpoint(TASK_OUTCOME): ws=WS-ORPH epoch=1 rev=1",
            ],
        );
        let rev1_sha = run(&work, &["rev-parse", "HEAD"]);
        run(
            &work,
            &[
                "push",
                bare.to_str().unwrap(),
                &format!("HEAD:refs/heads/{branch}"),
            ],
        );

        // Same SHA -> None.
        assert!(
            svc.inspect_orphan_branch_advance("WS-ORPH", branch, 1, Some(&rev1_sha), 1)
                .await
                .unwrap()
                .is_none()
        );

        // Strict descendant with NODE_QUIESCE message -> Some(candidate) with matching digest & timestamp.
        let expected_ts: i64 = 1_767_012_345;
        let expected_date = format!("{expected_ts} +0000");
        fs::write(work.join("notes.md"), "v2\n").unwrap();
        write_ctx(&work, "WS-ORPH", 1, 2);
        run(&work, &["add", "-A"]);
        let out_commit = Command::new("git")
            .args([
                "commit",
                "-m",
                "checkpoint(NODE_QUIESCE): ws=WS-ORPH epoch=1 rev=2",
            ])
            .env("GIT_AUTHOR_DATE", &expected_date)
            .env("GIT_COMMITTER_DATE", &expected_date)
            .current_dir(&work)
            .output()
            .unwrap();
        assert!(
            out_commit.status.success(),
            "git commit failed: {}",
            String::from_utf8_lossy(&out_commit.stderr)
        );
        let rev2_sha = run(&work, &["rev-parse", "HEAD"]);
        run(
            &work,
            &[
                "push",
                bare.to_str().unwrap(),
                &format!("HEAD:refs/heads/{branch}"),
            ],
        );

        let cand = svc
            .inspect_orphan_branch_advance("WS-ORPH", branch, 1, Some(&rev1_sha), 1)
            .await
            .unwrap()
            .expect("strict descendant NODE_QUIESCE commit must be detected");
        assert_eq!(cand.git_branch, branch);
        assert_eq!(cand.commit_sha, rev2_sha);
        assert_eq!(cand.context_revision, 2);
        assert_eq!(cand.commit_reason, CommitReason::NodeQuiesce);
        assert_eq!(cand.commits_ahead, 1);
        assert_eq!(cand.context_digest_sha256.len(), 64);
        assert_eq!(cand.commit_timestamp_unix, Some(expected_ts));

        // Epoch mismatch -> None.
        assert!(
            svc.inspect_orphan_branch_advance("WS-ORPH", branch, 2, Some(&rev1_sha), 1)
                .await
                .unwrap()
                .is_none()
        );
        // Non-increasing context_revision -> None.
        assert!(
            svc.inspect_orphan_branch_advance("WS-ORPH", branch, 1, Some(&rev1_sha), 2)
                .await
                .unwrap()
                .is_none()
        );

        // Diverged branch (rev1 is NOT an ancestor of sibling) -> None.
        let sibling_branch = "ws/WS-ORPH/epoch-1-div";
        let div = tmp.path().join("div");
        fs::create_dir_all(div.join(".taskflow")).unwrap();
        run(&div, &["init"]);
        run(&div, &["config", "user.name", "TaskFlow Test"]);
        run(&div, &["config", "user.email", "test@localhost"]);
        run(&div, &["checkout", "-b", sibling_branch]);
        write_ctx(&div, "WS-ORPH", 1, 3);
        run(&div, &["add", "-A"]);
        run(
            &div,
            &[
                "commit",
                "-m",
                "checkpoint(NODE_QUIESCE): ws=WS-ORPH epoch=1 rev=3",
            ],
        );
        run(
            &div,
            &[
                "push",
                bare.to_str().unwrap(),
                &format!("HEAD:refs/heads/{sibling_branch}"),
            ],
        );
        assert!(
            svc.inspect_orphan_branch_advance("WS-ORPH", sibling_branch, 1, Some(&rev1_sha), 1)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn write_loose_object_is_idempotent_and_atomic_rename_cleans_up_tmp() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo.git");
        std::fs::create_dir_all(repo.join("objects")).unwrap();

        let payload = b"idempotent-loose-object-payload\n";
        let oid1 = BuiltinGitService::write_loose_object(&repo, GitObjKind::Blob, payload).unwrap();
        let oid2 = BuiltinGitService::write_loose_object(&repo, GitObjKind::Blob, payload).unwrap();
        assert_eq!(oid1, oid2);

        let shard_dir = repo.join("objects").join(&oid1[..2]);
        let entries: Vec<String> = std::fs::read_dir(&shard_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(entries, vec![oid1[2..].to_string()]);

        let src_tmp = tmp.path().join("orphan.tmp-1");
        std::fs::write(&src_tmp, b"temp").unwrap();
        let missing_dst = tmp.path().join("no_such_parent").join("target");
        let err = super::atomic_rename_with_retry(&src_tmp, &missing_dst).unwrap_err();
        assert_ne!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert!(
            !src_tmp.exists(),
            "atomic_rename_with_retry must remove temp file after permanent rename error"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn handle_upload_pack_handles_deep_history_and_packed_incremental_fetch() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = Arc::new(
            BuiltinGitService::new(BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 2,
                default_token_ttl_secs: 600,
                ..Default::default()
            })
            .unwrap(),
        );
        svc.ensure_repo("WS-INC-PACK").await.unwrap();

        let branch = "ws/WS-INC-PACK/epoch-1";
        let mut parent_sha: Option<String> = None;
        for rev in 1..=36 {
            let (out, _) = svc
                .mutate_workspace_files_extended(
                    "WS-INC-PACK",
                    branch,
                    parent_sha.as_deref(),
                    1,
                    rev,
                    "deep packed incremental fetch",
                    &WorkspaceRetentionPolicy::ContextOnly,
                    &[WorkspaceFileOp::UpsertBytes {
                        path: format!("notes/rev-{rev}.txt"),
                        content: format!("revision {rev}\n").into_bytes(),
                    }],
                    &format!("commit rev {rev}"),
                )
                .await
                .unwrap();
            parent_sha = Some(out.commit_sha);
        }

        let app = Router::new()
            .route("/git/{ws_repo}/info/refs", get(info_refs_ep))
            .route("/git/{ws_repo}/git-upload-pack", post(upload_pack_ep))
            .with_state(Arc::clone(&svc));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tok = svc
            .issue_scoped_token("WS-INC-PACK", "node-1", 1, Some(300))
            .await;
        let url = format!("http://{addr}/git/WS-INC-PACK.git");
        let auth_hdr = format!("http.extraHeader=Authorization: Bearer {tok}");
        let git_no_proxy = || {
            let mut c = Command::new("git");
            c.stdin(std::process::Stdio::null())
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("https_proxy")
                .env_remove("HTTPS_PROXY")
                .env("NO_PROXY", "*")
                .env("no_proxy", "*")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GCM_INTERACTIVE", "never")
                .env("GIT_ASKPASS", "");
            c
        };

        let clone_dir = tmp.path().join("cloned-deep");
        let clone_out = git_no_proxy()
            .args([
                "-c",
                &auth_hdr,
                "clone",
                "--branch",
                branch,
                &url,
                clone_dir.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            clone_out.status.success(),
            "clone failed: {}",
            String::from_utf8_lossy(&clone_out.stderr)
        );

        // Advance remote past 36 commits and repack all loose objects into packfiles.
        for rev in 37..=38 {
            let (out, _) = svc
                .mutate_workspace_files_extended(
                    "WS-INC-PACK",
                    branch,
                    parent_sha.as_deref(),
                    1,
                    rev,
                    "deep packed incremental fetch",
                    &WorkspaceRetentionPolicy::ContextOnly,
                    &[WorkspaceFileOp::UpsertBytes {
                        path: format!("notes/rev-{rev}.txt"),
                        content: format!("revision {rev}\n").into_bytes(),
                    }],
                    &format!("commit rev {rev}"),
                )
                .await
                .unwrap();
            parent_sha = Some(out.commit_sha);
        }
        let expected_tip = parent_sha.unwrap();
        let bare = svc.repo_path("WS-INC-PACK").unwrap();
        let repack_out = Command::new("git")
            .args(["repack", "-ad"])
            .current_dir(&bare)
            .output()
            .unwrap();
        assert!(
            repack_out.status.success(),
            "repack failed: {}",
            String::from_utf8_lossy(&repack_out.stderr)
        );

        let fetch_spec = format!("+refs/heads/{branch}:refs/remotes/origin/{branch}");
        let fetch_out = git_no_proxy()
            .args(["-c", &auth_hdr, "fetch", "origin", &fetch_spec])
            .current_dir(&clone_dir)
            .output()
            .unwrap();
        assert!(
            fetch_out.status.success(),
            "packed incremental fetch failed: {}",
            String::from_utf8_lossy(&fetch_out.stderr)
        );
        let fetched_sha = String::from_utf8_lossy(
            &Command::new("git")
                .args(["rev-parse", &format!("refs/remotes/origin/{branch}")])
                .current_dir(&clone_dir)
                .output()
                .unwrap()
                .stdout,
        )
        .trim()
        .to_string();
        assert_eq!(fetched_sha, expected_tip);
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rust_upload_pack_fallback_stays_compatible_with_multi_ack_advertisement() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = Arc::new(
            BuiltinGitService::new(BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 2,
                default_token_ttl_secs: 600,
                ..Default::default()
            })
            .unwrap(),
        );
        svc.ensure_repo("WS-FALLBACK").await.unwrap();

        let branch = "ws/WS-FALLBACK/epoch-1";
        let mut parent_sha: Option<String> = None;
        for rev in 1..=3 {
            let (out, _) = svc
                .mutate_workspace_files_extended(
                    "WS-FALLBACK",
                    branch,
                    parent_sha.as_deref(),
                    1,
                    rev,
                    "rust fallback compat",
                    &WorkspaceRetentionPolicy::ContextOnly,
                    &[WorkspaceFileOp::UpsertBytes {
                        path: format!("notes/rev-{rev}.txt"),
                        content: format!("revision {rev}\n").into_bytes(),
                    }],
                    &format!("commit rev {rev}"),
                )
                .await
                .unwrap();
            parent_sha = Some(out.commit_sha);
        }

        async fn rust_fallback_upload_pack_ep(
            State(git): State<Arc<BuiltinGitService>>,
            AxumPath(ws_repo): AxumPath<String>,
            headers: HeaderMap,
            body: Bytes,
        ) -> Response {
            if let Err(err) = git.verify_token(&ws_repo, &headers).await {
                return unauthorized_git_response(&err.to_string());
            }
            let clean_ws = BuiltinGitService::validate_workspace_id(&ws_repo)
                .unwrap()
                .to_string();
            let payload = maybe_gunzip_async(&headers, body, git.config.max_pack_size_bytes)
                .await
                .unwrap();
            let ws_lock = git.workspace_lock(&clean_ws).await;
            let guard = ws_lock.read_owned().await;
            let repo = git.repo_path(&clean_ws).unwrap();
            let (wants, haves, caps, saw_done) = parse_upload_pack_request(&payload).unwrap();
            if wants.is_empty() || !saw_done {
                let mut resp_bytes = Vec::new();
                write_pkt_line(&mut resp_bytes, b"NAK\n");
                return ok_git_response("application/x-git-upload-pack-result", resp_bytes);
            }
            let sideband_max_chunk = sideband_max_chunk_from_caps(&caps);
            BuiltinGitService::spawn_rust_upload_pack_stream(
                repo,
                wants,
                haves,
                sideband_max_chunk,
                guard,
            )
        }

        let app = Router::new()
            .route("/git/{ws_repo}/info/refs", get(info_refs_ep))
            .route(
                "/git/{ws_repo}/git-upload-pack",
                post(rust_fallback_upload_pack_ep),
            )
            .with_state(Arc::clone(&svc));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tok = svc
            .issue_scoped_token("WS-FALLBACK", "node-1", 1, Some(300))
            .await;
        let mut auth_headers = HeaderMap::new();
        auth_headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {tok}")).unwrap(),
        );
        let info_resp = svc
            .handle_info_refs("WS-FALLBACK.git", Some("git-upload-pack"), &auth_headers)
            .await;
        let info_bytes = axum::body::to_bytes(info_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let info_text = String::from_utf8_lossy(&info_bytes);
        assert!(info_text.contains("multi_ack_detailed"));
        assert!(info_text.contains("no-done"));

        let url = format!("http://{addr}/git/WS-FALLBACK.git");
        let auth_hdr = format!("http.extraHeader=Authorization: Bearer {tok}");
        let git_no_proxy = || {
            let mut c = Command::new("git");
            c.stdin(std::process::Stdio::null())
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("https_proxy")
                .env_remove("HTTPS_PROXY")
                .env("NO_PROXY", "*")
                .env("no_proxy", "*")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GCM_INTERACTIVE", "never")
                .env("GIT_ASKPASS", "");
            c
        };

        let clone_dir = tmp.path().join("cloned-fallback");
        let clone_out = git_no_proxy()
            .args([
                "-c",
                &auth_hdr,
                "clone",
                "--branch",
                branch,
                &url,
                clone_dir.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            clone_out.status.success(),
            "fallback clone failed: {}",
            String::from_utf8_lossy(&clone_out.stderr)
        );

        for rev in 4..=5 {
            let (out, _) = svc
                .mutate_workspace_files_extended(
                    "WS-FALLBACK",
                    branch,
                    parent_sha.as_deref(),
                    1,
                    rev,
                    "rust fallback compat",
                    &WorkspaceRetentionPolicy::ContextOnly,
                    &[WorkspaceFileOp::UpsertBytes {
                        path: format!("notes/rev-{rev}.txt"),
                        content: format!("revision {rev}\n").into_bytes(),
                    }],
                    &format!("commit rev {rev}"),
                )
                .await
                .unwrap();
            parent_sha = Some(out.commit_sha);
        }
        let expected_tip = parent_sha.unwrap();

        let fetch_spec = format!("+refs/heads/{branch}:refs/remotes/origin/{branch}");
        let fetch_out = git_no_proxy()
            .args(["-c", &auth_hdr, "fetch", "origin", &fetch_spec])
            .current_dir(&clone_dir)
            .output()
            .unwrap();
        assert!(
            fetch_out.status.success(),
            "fallback incremental fetch failed: {}",
            String::from_utf8_lossy(&fetch_out.stderr)
        );
        let fetched_sha = String::from_utf8_lossy(
            &Command::new("git")
                .args(["rev-parse", &format!("refs/remotes/origin/{branch}")])
                .current_dir(&clone_dir)
                .output()
                .unwrap()
                .stdout,
        )
        .trim()
        .to_string();
        assert_eq!(fetched_sha, expected_tip);
        server.abort();
    }

    #[tokio::test]
    async fn structural_sharing_commit_preserves_untouched_blob_oid_and_digest_parity() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            keep_recent_epochs: 1,
            default_token_ttl_secs: 600,
            ..Default::default()
        })
        .unwrap();
        svc.ensure_repo("WS-STRUCT-1").await.unwrap();
        let repo = svc.repo_path("WS-STRUCT-1").unwrap();
        let branch = "ws/WS-STRUCT-1/epoch-1";

        let big_bytes: Vec<u8> = (0..(256 * 1024)).map(|i| (i % 251) as u8).collect();
        let (out1, _) = svc
            .mutate_workspace_files_extended(
                "WS-STRUCT-1",
                branch,
                None,
                1,
                1,
                "structural sharing goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[
                    WorkspaceFileOp::UpsertBytes {
                        path: "assets/big.bin".into(),
                        content: big_bytes.clone(),
                    },
                    WorkspaceFileOp::UpsertBytes {
                        path: "notes/a.txt".into(),
                        content: b"version-1\n".to_vec(),
                    },
                ],
                "commit rev 1",
            )
            .await
            .unwrap();

        let extract_blob_oids = |commit_sha: &str| -> BTreeMap<String, String> {
            let tree = BuiltinGitService::commit_tree_oid(&repo, commit_sha).unwrap();
            let mut entries = BTreeMap::new();
            let mut modes = BTreeMap::new();
            BuiltinGitService::collect_tree_entries(&repo, &tree, "", &mut entries, &mut modes)
                .unwrap();
            entries
                .into_iter()
                .filter_map(|(p, e)| match e {
                    CommitFileEntry::ExistingOid(oid) => Some((p, oid)),
                    CommitFileEntry::NewBytes(_) => None,
                })
                .collect()
        };

        let oids_rev1 = extract_blob_oids(&out1.commit_sha);
        let big_oid_rev1 = oids_rev1.get("assets/big.bin").cloned().unwrap();

        let (out2, _) = svc
            .mutate_workspace_files_extended(
                "WS-STRUCT-1",
                branch,
                Some(&out1.commit_sha),
                1,
                2,
                "structural sharing goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[
                    WorkspaceFileOp::UpsertBytes {
                        path: "notes/a.txt".into(),
                        content: b"version-2-updated\n".to_vec(),
                    },
                    WorkspaceFileOp::UpsertBytes {
                        path: "drafts/DRF-1/DRAFT.md".into(),
                        content: b"# Draft 1\n".to_vec(),
                    },
                ],
                "commit rev 2",
            )
            .await
            .unwrap();

        let oids_rev2 = extract_blob_oids(&out2.commit_sha);
        assert_eq!(
            oids_rev2.get("assets/big.bin").map(String::as_str),
            Some(big_oid_rev1.as_str()),
            "untouched large blob OID must be reused across commits"
        );

        let tree2 = BuiltinGitService::commit_tree_oid(&repo, &out2.commit_sha).unwrap();
        let mut entries2 = BTreeMap::new();
        let mut modes2 = BTreeMap::new();
        BuiltinGitService::collect_tree_entries(&repo, &tree2, "", &mut entries2, &mut modes2)
            .unwrap();
        let mut full_files = BTreeMap::new();
        for (rel, entry) in entries2 {
            let bytes = BuiltinGitService::read_commit_entry_bytes(&repo, &entry).unwrap();
            full_files.insert(rel, bytes);
        }
        assert_eq!(
            out2.context_digest_sha256,
            compute_in_memory_context_digest(&full_files),
            "streaming context digest must match in-memory byte-for-byte digest"
        );

        let listed = svc
            .list_files_at_commit("WS-STRUCT-1", &out2.commit_sha)
            .await
            .unwrap();
        let big_entry = listed
            .iter()
            .find(|e| e.path == "assets/big.bin")
            .expect("assets/big.bin present in listing");
        assert_eq!(big_entry.size_bytes, big_bytes.len() as u64);
    }

    #[tokio::test]
    async fn maybe_gunzip_rejects_gzip_bomb_over_max_bytes() {
        use flate2::write::GzEncoder;
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(&vec![b'A'; 64 * 1024]).unwrap();
        let compressed = enc.finish().unwrap();
        assert!(compressed.len() < 1024);

        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        let err = super::maybe_gunzip_async(&headers, Bytes::from(compressed), 1024)
            .await
            .unwrap_err();
        assert_eq!(err.0, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn pack_inflate_and_delta_guards_fail_fast_without_hang_or_overflow() {
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
        enc.write_all(b"hello world!").unwrap();
        let full_zlib = enc.finish().unwrap();
        // Strip the 4-byte Adler-32 trailer so total_out hits expected_size=12 without StreamEnd
        let truncated = &full_zlib[..full_zlib.len() - 4];
        let err = super::inflate_pack_entry(truncated, 12, 1024 * 1024).unwrap_err();
        assert!(err.to_string().contains("unexpected EOF"), "{err}");

        let over_varint = vec![0x80u8; 16];
        let err = super::read_delta_varint(&over_varint, 0).unwrap_err();
        assert!(err.to_string().contains("overflow"), "{err}");

        let mut cache = super::BoundedSha256Cache::new(2);
        cache.insert("oid1".into(), "sha1".into());
        cache.insert("oid2".into(), "sha2".into());
        cache.insert("oid3".into(), "sha3".into());
        assert!(cache.get("oid1").is_none());
        assert_eq!(cache.get("oid2").map(String::as_str), Some("sha2"));
        assert_eq!(cache.get("oid3").map(String::as_str), Some("sha3"));
    }

    #[test]
    fn collect_tree_entries_skips_gitlinks_safely() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        BuiltinGitService::init_bare_repo_on_disk(repo).unwrap();
        let blob_oid =
            BuiltinGitService::write_loose_object(repo, GitObjKind::Blob, b"hi").unwrap();
        let decode_hex = |s: &str| -> Vec<u8> {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        };
        let sub_oid_bytes = decode_hex("0123456789abcdef0123456789abcdef01234567");
        let blob_oid_bytes = decode_hex(&blob_oid);

        let mut raw_tree = Vec::new();
        raw_tree.extend_from_slice(b"100644 a.txt\0");
        raw_tree.extend_from_slice(&blob_oid_bytes);
        raw_tree.extend_from_slice(b"160000 submod\0");
        raw_tree.extend_from_slice(&sub_oid_bytes);
        let tree_oid =
            BuiltinGitService::write_loose_object(repo, GitObjKind::Tree, &raw_tree).unwrap();

        let mut files = BTreeMap::new();
        let mut modes = BTreeMap::new();
        BuiltinGitService::collect_tree_entries(repo, &tree_oid, "", &mut files, &mut modes)
            .unwrap();
        assert!(files.contains_key("a.txt"));
        assert!(!files.contains_key("submod"));
    }

    #[tokio::test]
    async fn ensure_repo_defaults_head_to_master_and_preserves_existing_head() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();

        let r_default = svc.ensure_repo("WS-DEF-MASTER").await.unwrap();
        assert_eq!(
            fs::read_to_string(r_default.join("HEAD")).unwrap(),
            "ref: refs/heads/master\n"
        );

        let r_custom = svc
            .ensure_repo_with_branch("WS-CUSTOM-BR", "develop")
            .await
            .unwrap();
        assert_eq!(
            fs::read_to_string(r_custom.join("HEAD")).unwrap(),
            "ref: refs/heads/develop\n"
        );

        let r_sanitized = svc
            .ensure_repo_with_branch("WS-BAD-BR", " ../evil branch ")
            .await
            .unwrap();
        assert_eq!(
            fs::read_to_string(r_sanitized.join("HEAD")).unwrap(),
            "ref: refs/heads/master\n"
        );

        let r_legacy = svc
            .ensure_repo_with_branch("WS-LEGACY-MAIN", "main")
            .await
            .unwrap();
        assert_eq!(
            fs::read_to_string(r_legacy.join("HEAD")).unwrap(),
            "ref: refs/heads/main\n"
        );
        // Re-running ensure_repo must NOT overwrite an existing bare repo's HEAD.
        svc.ensure_repo("WS-LEGACY-MAIN").await.unwrap();
        assert_eq!(
            fs::read_to_string(r_legacy.join("HEAD")).unwrap(),
            "ref: refs/heads/main\n"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn packed_repo_supports_all_object_reads_streaming_mutations_and_ref_delta_pushes() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = Arc::new(
            BuiltinGitService::new(BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                ..Default::default()
            })
            .unwrap(),
        );
        let ws_id = "WS-PACK-READ";
        let branch = "ws/WS-PACK-READ/epoch-1";
        svc.ensure_repo_with_branch(ws_id, branch).await.unwrap();

        let base_chunk = "event=tool_call_payload data=".repeat(3000);
        let mut session_content = String::new();
        let mut parent_sha: Option<String> = None;
        for rev in 1..=8 {
            session_content.push_str(&format!("turn={rev} {base_chunk}\n"));
            let (out, _) = svc
                .mutate_workspace_files_extended(
                    ws_id,
                    branch,
                    parent_sha.as_deref(),
                    1,
                    rev,
                    "packed object read test",
                    &WorkspaceRetentionPolicy::ContextOnly,
                    &[
                        WorkspaceFileOp::UpsertBytes {
                            path: "artifacts/session-sim.jsonl".to_string(),
                            content: session_content.as_bytes().to_vec(),
                        },
                        WorkspaceFileOp::UpsertBytes {
                            path: format!("artifacts/note-{rev}.md"),
                            content: format!("note revision {rev}\n").into_bytes(),
                        },
                    ],
                    &format!("rev {rev}"),
                )
                .await
                .unwrap();
            parent_sha = Some(out.commit_sha);
        }
        let tip_sha = parent_sha.unwrap();
        let bare = svc.repo_path(ws_id).unwrap();

        // Capture expected sha256 & digest while objects are still loose.
        let tree_oid = BuiltinGitService::commit_tree_oid(&bare, &tip_sha).unwrap();
        let mut digest_entries = BTreeMap::new();
        let mut modes = BTreeMap::new();
        BuiltinGitService::collect_tree_entries(
            &bare,
            &tree_oid,
            "",
            &mut digest_entries,
            &mut modes,
        )
        .unwrap();
        let main_jsonl_oid = match &digest_entries["artifacts/session-sim.jsonl"] {
            CommitFileEntry::ExistingOid(oid) => oid.clone(),
            CommitFileEntry::NewBytes(_) => panic!("expected ExistingOid"),
        };
        let sha256_before =
            BuiltinGitService::stream_loose_blob_sha256(&bare, &main_jsonl_oid).unwrap();
        let digest_before =
            BuiltinGitService::compute_context_digest_from_entries(&bare, &digest_entries).unwrap();

        // Repack all objects into a single pack with zero loose objects left.
        let report = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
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

        // 1. list_files_at_commit
        let listed = svc.list_files_at_commit(ws_id, &tip_sha).await.unwrap();
        assert!(
            listed
                .iter()
                .any(|f| f.path == "artifacts/session-sim.jsonl")
        );
        assert!(listed.iter().any(|f| f.path == "artifacts/note-8.md"));

        // 2. list_dir_entries_at_commit (tests packed non-delta & delta header reads)
        let (art_entries, art_total, _) = svc
            .list_dir_entries_at_commit(ws_id, &tip_sha, "artifacts", true, 50, 0)
            .await
            .unwrap();
        assert!(art_total >= 9);
        let sim_entry = art_entries
            .iter()
            .find(|e| e.name == "session-sim.jsonl")
            .expect("expected session-sim.jsonl entry");
        assert_eq!(sim_entry.size_bytes, session_content.len() as u64);

        // 3. read_file_at_commit (across OFS_DELTA/REF_DELTA chain)
        let read_back = svc
            .read_file_at_commit(ws_id, &tip_sha, "artifacts/session-sim.jsonl")
            .await
            .unwrap()
            .expect("expected session-sim.jsonl bytes");
        assert_eq!(read_back, session_content.as_bytes());
        let note_back = svc
            .read_file_at_commit(ws_id, &tip_sha, "artifacts/note-1.md")
            .await
            .unwrap()
            .expect("expected note-1.md bytes");
        assert_eq!(note_back, b"note revision 1\n");

        // 4. stream_loose_blob_sha256 & compute_context_digest_from_entries
        let sha256_after =
            BuiltinGitService::stream_loose_blob_sha256(&bare, &main_jsonl_oid).unwrap();
        let digest_after =
            BuiltinGitService::compute_context_digest_from_entries(&bare, &digest_entries).unwrap();
        assert_eq!(sha256_after, sha256_before);
        assert_eq!(digest_after, digest_before);

        // 5. mutate_workspace_files_extended on top of purely packed parent commit
        let (mut_out, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                branch,
                Some(&tip_sha),
                1,
                9,
                "post-pack mutation",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::UpsertBytes {
                    path: "artifacts/after-pack.md".to_string(),
                    content: b"created on packed base\n".to_vec(),
                }],
                "rev 9 after pack",
            )
            .await
            .unwrap();
        let after_pack_note = svc
            .read_file_at_commit(ws_id, &mut_out.commit_sha, "artifacts/after-pack.md")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_pack_note, b"created on packed base\n");

        // Repack again so the new parent is also fully packed before HTTP push.
        let report2 = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
                GitRepackThresholds {
                    max_loose_bytes: 0,
                    max_loose_count: 1,
                    max_pack_count: 0,
                },
            )
            .await
            .unwrap()
            .expect("expected second repack");
        assert_eq!(report2.after.loose_count, 0);

        // 6. Real git clone + modify large session file + git push (exercises REF_DELTA on packed base).
        let app = Router::new()
            .route("/git/{ws_repo}/info/refs", get(info_refs_ep))
            .route("/git/{ws_repo}/git-upload-pack", post(upload_pack_ep))
            .route("/git/{ws_repo}/git-receive-pack", post(receive_pack_ep))
            .with_state(Arc::clone(&svc));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let tok = svc.issue_scoped_token(ws_id, "node-1", 1, Some(300)).await;
        let url = format!("http://{addr}/git/{ws_id}.git");
        let auth_hdr = format!("http.extraHeader=Authorization: Bearer {tok}");
        let git_no_proxy = || {
            let mut c = Command::new("git");
            c.stdin(std::process::Stdio::null())
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("https_proxy")
                .env_remove("HTTPS_PROXY")
                .env("NO_PROXY", "*")
                .env("no_proxy", "*")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GCM_INTERACTIVE", "never")
                .env("GIT_ASKPASS", "");
            c
        };
        let clone_dir = tmp.path().join("clone");
        let clone_out = git_no_proxy()
            .args([
                "-c",
                &auth_hdr,
                "clone",
                "--branch",
                branch,
                &url,
                clone_dir.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            clone_out.status.success(),
            "clone failed: {}",
            String::from_utf8_lossy(&clone_out.stderr)
        );
        let mut pushed_content = session_content.clone();
        pushed_content.push_str(&format!("turn=10 {base_chunk}\n"));
        fs::write(
            clone_dir.join("artifacts/session-sim.jsonl"),
            &pushed_content,
        )
        .unwrap();
        assert!(
            git_no_proxy()
                .args(["config", "user.email", "t@t.local"])
                .current_dir(&clone_dir)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            git_no_proxy()
                .args(["config", "user.name", "T"])
                .current_dir(&clone_dir)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            git_no_proxy()
                .args(["add", "artifacts/session-sim.jsonl"])
                .current_dir(&clone_dir)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            git_no_proxy()
                .args(["commit", "-m", "turn 10"])
                .current_dir(&clone_dir)
                .status()
                .unwrap()
                .success()
        );
        let pushed_sha = String::from_utf8(
            git_no_proxy()
                .args(["rev-parse", "HEAD"])
                .current_dir(&clone_dir)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();
        let push_out = git_no_proxy()
            .args(["-c", &auth_hdr, "push", "origin", branch])
            .current_dir(&clone_dir)
            .output()
            .unwrap();
        assert!(
            push_out.status.success(),
            "push failed: {}",
            String::from_utf8_lossy(&push_out.stderr)
        );
        let read_pushed = svc
            .read_file_at_commit(ws_id, &pushed_sha, "artifacts/session-sim.jsonl")
            .await
            .unwrap()
            .expect("expected pushed session-sim.jsonl");
        assert_eq!(read_pushed, pushed_content.as_bytes());
        server.abort();
    }

    #[tokio::test]
    async fn auto_repack_respects_thresholds_and_skips_when_lock_busy() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        let ws_id = "WS-REPACK-LOCK";
        let branch = "ws/WS-REPACK-LOCK/epoch-1";
        svc.ensure_repo_with_branch(ws_id, branch).await.unwrap();
        let content_a = "hello\n".repeat(2000).into_bytes();
        let content_b = "world\n".repeat(2000).into_bytes();
        let (c1, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                branch,
                None,
                1,
                1,
                "repack threshold",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::UpsertBytes {
                    path: "notes/a.txt".to_string(),
                    content: content_a.clone(),
                }],
                "init",
            )
            .await
            .unwrap();

        // Below threshold -> Ok(None).
        let below = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
                GitRepackThresholds {
                    max_loose_bytes: u64::MAX,
                    max_loose_count: usize::MAX,
                    max_pack_count: usize::MAX,
                },
            )
            .await
            .unwrap();
        assert!(below.is_none());

        // Read lock held -> try_write_owned skips cleanly without blocking.
        let ws_lock = svc.workspace_lock(ws_id).await;
        let reader_guard = ws_lock.read_owned().await;
        let busy = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
                GitRepackThresholds {
                    max_loose_bytes: 0,
                    max_loose_count: 1,
                    max_pack_count: 0,
                },
            )
            .await
            .unwrap();
        assert!(busy.is_none());
        drop(reader_guard);

        // Unlocked and above threshold -> compacts all loose objects.
        let report = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
                GitRepackThresholds {
                    max_loose_bytes: 0,
                    max_loose_count: 1,
                    max_pack_count: 0,
                },
            )
            .await
            .unwrap()
            .expect("expected repack report");
        assert_eq!(report.after.loose_count, 0);
        assert_eq!(report.after.pack_count, 1);

        // Tier 1 incremental repack adds a second pack without rewriting the existing pack.
        let (c2, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                branch,
                Some(&c1.commit_sha),
                1,
                2,
                "repack threshold",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::UpsertBytes {
                    path: "notes/b.txt".to_string(),
                    content: content_b.clone(),
                }],
                "add b",
            )
            .await
            .unwrap();
        let incremental = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
                GitRepackThresholds {
                    max_loose_bytes: 0,
                    max_loose_count: 1,
                    max_pack_count: 8,
                },
            )
            .await
            .unwrap()
            .expect("expected incremental repack report");
        assert_eq!(incremental.after.loose_count, 0);
        assert_eq!(incremental.after.pack_count, 2);

        // Tier 2 consolidation repack merges packs when pack_count reaches threshold.
        let consolidated = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
                GitRepackThresholds {
                    max_loose_bytes: u64::MAX,
                    max_loose_count: usize::MAX,
                    max_pack_count: 2,
                },
            )
            .await
            .unwrap()
            .expect("expected consolidation repack report");
        assert_eq!(consolidated.after.loose_count, 0);
        assert_eq!(consolidated.after.pack_count, 1);

        assert_eq!(
            svc.read_file_at_commit(ws_id, &c2.commit_sha, "notes/a.txt")
                .await
                .unwrap()
                .as_deref(),
            Some(content_a.as_slice())
        );
        assert_eq!(
            svc.read_file_at_commit(ws_id, &c2.commit_sha, "notes/b.txt")
                .await
                .unwrap()
                .as_deref(),
            Some(content_b.as_slice())
        );
    }

    #[tokio::test]
    async fn repack_temp_dot_prefix_is_ignored_by_health_locator_and_cleaned() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        let ws_id = "WS-DOT-TMP";
        let branch = "ws/WS-DOT-TMP/epoch-1";
        svc.ensure_repo_with_branch(ws_id, branch).await.unwrap();
        let content = "dot-tmp-test\n".repeat(1000).into_bytes();
        let (c1, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                branch,
                None,
                1,
                1,
                "dot tmp",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::UpsertBytes {
                    path: "notes/item.txt".to_string(),
                    content: content.clone(),
                }],
                "init",
            )
            .await
            .unwrap();
        let report = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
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
        let repo = svc.repo_path(ws_id).unwrap();
        let pack_dir = repo.join("objects").join("pack");
        let base_bytes = report.after.pack_bytes;
        let dot_stem = ".tmp-12345-pack-0123456789abcdef0123456789abcdef01234567";
        for ext in ["pack", "idx", "rev", "mtimes"] {
            fs::write(pack_dir.join(format!("{dot_stem}.{ext}")), b"corrupt-temp").unwrap();
        }
        fs::write(pack_dir.join("tmp_pack_legacy"), b"legacy-temp").unwrap();
        fs::write(pack_dir.join("tmp_idx_legacy"), b"legacy-idx").unwrap();

        let health = inspect_git_objects_health(&repo);
        assert_eq!(health.pack_count, 1);
        assert_eq!(health.pack_bytes, base_bytes);

        let tree_oid = BuiltinGitService::commit_tree_oid(&repo, &c1.commit_sha).unwrap();
        let (_, tree_data) = BuiltinGitService::read_loose_object(&repo, &tree_oid).unwrap();
        let notes_oid = BuiltinGitService::parse_tree_entries(&tree_data)
            .unwrap()
            .into_iter()
            .find(|(_, name, _)| name == "notes")
            .unwrap()
            .2;
        let (_, notes_data) = BuiltinGitService::read_loose_object(&repo, &notes_oid).unwrap();
        let blob_oid = BuiltinGitService::parse_tree_entries(&notes_data)
            .unwrap()
            .into_iter()
            .find(|(_, name, _)| name == "item.txt")
            .unwrap()
            .2;
        let (located_pack, _) = BuiltinGitService::locate_packed_object(&repo, &blob_oid)
            .unwrap()
            .expect("expected blob in real pack");
        let located_name = located_pack.file_name().unwrap().to_string_lossy();
        assert!(!located_name.starts_with('.'));
        assert!(located_name.starts_with("pack-"));
        assert_eq!(
            svc.read_file_at_commit(ws_id, &c1.commit_sha, "notes/item.txt")
                .await
                .unwrap()
                .as_deref(),
            Some(content.as_slice())
        );

        cleanup_orphan_repack_temps(&repo);
        for ext in ["pack", "idx", "rev", "mtimes"] {
            assert!(!pack_dir.join(format!("{dot_stem}.{ext}")).exists());
        }
        assert!(!pack_dir.join("tmp_pack_legacy").exists());
        assert!(!pack_dir.join("tmp_idx_legacy").exists());
        assert!(located_pack.exists());
    }

    #[tokio::test]
    async fn auto_repack_decoupled_from_ws_lock_and_kills_process_tree_on_timeout() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        let ws_id = "WS-GC-DECOUPLE";
        let branch = "ws/WS-GC-DECOUPLE/epoch-1";
        svc.ensure_repo_with_branch(ws_id, branch).await.unwrap();
        let (c1, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                branch,
                None,
                1,
                1,
                "decouple",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::UpsertBytes {
                    path: "notes/a.txt".to_string(),
                    content: b"hello".to_vec(),
                }],
                "init",
            )
            .await
            .unwrap();

        let gc_lock = svc.repo_gc_lock(ws_id).await;
        let gc_guard = gc_lock.write_owned().await;
        assert!(svc.workspace_lock(ws_id).await.try_write_owned().is_ok());
        assert_eq!(
            svc.read_file_at_commit(ws_id, &c1.commit_sha, "notes/a.txt")
                .await
                .unwrap()
                .as_deref(),
            Some(b"hello".as_slice())
        );
        let skipped = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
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
            let pf = tmp.path().join("grandchild.pid");
            let mut c = tokio::process::Command::new("sh");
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
            let mut c = tokio::process::Command::new("cmd");
            c.args(["/C", "ping -n 30 127.0.0.1"]);
            c
        };
        let timeout_res =
            run_repack_process_tree(timeout_cmd, Duration::from_millis(500), None).await;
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
            let mut c = tokio::process::Command::new("sh");
            c.args(["-c", "sleep 30"]);
            c
        };
        #[cfg(windows)]
        let cancel_cmd = {
            let mut c = tokio::process::Command::new("cmd");
            c.args(["/C", "ping -n 30 127.0.0.1"]);
            c
        };
        let cancel_started = Instant::now();
        let cancel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            let _ = cancel_tx.send(true);
        });
        let cancel_res =
            run_repack_process_tree(cancel_cmd, Duration::from_secs(15), Some(cancel_rx)).await;
        let _ = cancel_task.await;
        assert!(matches!(cancel_res, Ok(RepackExecOutcome::Cancelled)));
        assert!(cancel_started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn locate_packed_object_detailed_flags_orphan_idx_mutation() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        let ws_id = "WS-ORPHAN-IDX";
        let branch = "ws/WS-ORPHAN-IDX/epoch-1";
        svc.ensure_repo_with_branch(ws_id, branch).await.unwrap();
        let (c1, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                branch,
                None,
                1,
                1,
                "orphan idx",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::UpsertBytes {
                    path: "notes/a.txt".to_string(),
                    content: b"orphan-idx-check".repeat(200),
                }],
                "init",
            )
            .await
            .unwrap();
        let report = svc
            .maybe_repack_repo_with_thresholds(
                ws_id,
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

        let repo = svc.repo_path(ws_id).unwrap();
        let pack_dir = repo.join("objects").join("pack");
        let orphan_name = "pack-deadbeefdeadbeefdeadbeefdeadbeefdeadbeef.idx";
        fs::write(pack_dir.join(orphan_name), b"orphan-idx").unwrap();

        let missing_oid = "11".repeat(20);
        let locate = BuiltinGitService::locate_packed_object_detailed(&repo, &missing_oid);
        assert!(locate.found.is_none());
        assert!(locate.observed_mutation);
        assert!(locate.idx_names.iter().any(|n| n == orphan_name));
        let loose_path = BuiltinGitService::object_path(&repo, &missing_oid).unwrap();
        assert!(BuiltinGitService::should_retry_pack_miss(
            &repo,
            &loose_path,
            &locate
        ));

        let tree_oid = BuiltinGitService::commit_tree_oid(&repo, &c1.commit_sha).unwrap();
        let (_, tree_data) = BuiltinGitService::read_loose_object(&repo, &tree_oid).unwrap();
        let notes_oid = BuiltinGitService::parse_tree_entries(&tree_data)
            .unwrap()
            .into_iter()
            .find(|(_, name, _)| name == "notes")
            .unwrap()
            .2;
        let (_, notes_data) = BuiltinGitService::read_loose_object(&repo, &notes_oid).unwrap();
        let blob_oid = BuiltinGitService::parse_tree_entries(&notes_data)
            .unwrap()
            .into_iter()
            .find(|(_, name, _)| name == "a.txt")
            .unwrap()
            .2;
        assert!(
            BuiltinGitService::locate_packed_object(&repo, &blob_oid)
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn concurrent_repack_consolidation_never_causes_spurious_not_found_on_readers() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        let ws_id = "WS-CONC-REPACK";
        let branch = "ws/WS-CONC-REPACK/epoch-1";
        svc.ensure_repo_with_branch(ws_id, branch).await.unwrap();

        let mut parent: Option<String> = None;
        let mut expected_blobs: Vec<(String, Vec<u8>)> = Vec::new();
        let mut commit_oids: Vec<String> = Vec::new();
        for rev in 1..=6i64 {
            let content = format!("rev-{rev}-payload-").repeat(400).into_bytes();
            let (out, _) = svc
                .mutate_workspace_files_extended(
                    ws_id,
                    branch,
                    parent.as_deref(),
                    1,
                    rev,
                    "concurrent repack",
                    &WorkspaceRetentionPolicy::ContextOnly,
                    &[WorkspaceFileOp::UpsertBytes {
                        path: format!("notes/f{rev}.txt"),
                        content: content.clone(),
                    }],
                    &format!("rev {rev}"),
                )
                .await
                .unwrap();
            let repo = svc.repo_path(ws_id).unwrap();
            let tree_oid = BuiltinGitService::commit_tree_oid(&repo, &out.commit_sha).unwrap();
            let (_, tree_data) = BuiltinGitService::read_loose_object(&repo, &tree_oid).unwrap();
            let notes_oid = BuiltinGitService::parse_tree_entries(&tree_data)
                .unwrap()
                .into_iter()
                .find(|(_, name, _)| name == "notes")
                .unwrap()
                .2;
            let (_, notes_data) = BuiltinGitService::read_loose_object(&repo, &notes_oid).unwrap();
            let target_name = format!("f{rev}.txt");
            let blob_oid = BuiltinGitService::parse_tree_entries(&notes_data)
                .unwrap()
                .into_iter()
                .find(|(_, name, _)| *name == target_name)
                .unwrap()
                .2;
            expected_blobs.push((blob_oid, content));
            commit_oids.push(out.commit_sha.clone());
            parent = Some(out.commit_sha);

            if rev == 3 || rev == 6 {
                let rep = svc
                    .maybe_repack_repo_with_thresholds(
                        ws_id,
                        GitRepackThresholds {
                            max_loose_bytes: 0,
                            max_loose_count: 1,
                            max_pack_count: 100,
                        },
                    )
                    .await
                    .unwrap()
                    .expect("expected incremental repack");
                assert_eq!(rep.after.loose_count, 0);
            }
        }
        let repo = svc.repo_path(ws_id).unwrap();
        assert_eq!(inspect_git_objects_health(&repo).pack_count, 2);

        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut reader_handles = Vec::new();
        for _ in 0..2 {
            let repo_c = repo.clone();
            let blobs_c = expected_blobs.clone();
            let commits_c = commit_oids.clone();
            let done_c = Arc::clone(&done);
            reader_handles.push(std::thread::spawn(move || {
                let mut iterations = 0usize;
                while !done_c.load(Ordering::Relaxed) || iterations < 5 {
                    for (oid, expected) in &blobs_c {
                        let (kind, data) =
                            BuiltinGitService::read_loose_object(&repo_c, oid).unwrap();
                        assert_eq!(kind, GitObjKind::Blob);
                        assert_eq!(&data, expected);

                        let (hkind, hlen) =
                            BuiltinGitService::read_loose_object_header(&repo_c, oid).unwrap();
                        assert_eq!(hkind, GitObjKind::Blob);
                        assert_eq!(hlen, expected.len() as u64);

                        let mut streamed = Vec::with_capacity(expected.len());
                        let mut announced = None;
                        BuiltinGitService::stream_loose_blob_with(&repo_c, oid, |len, chunk| {
                            if let Some(l) = len {
                                announced = Some(l);
                            }
                            if !chunk.is_empty() {
                                streamed.extend_from_slice(chunk);
                            }
                        })
                        .unwrap();
                        assert_eq!(announced, Some(expected.len() as u64));
                        assert_eq!(&streamed, expected);
                    }
                    for coid in &commits_c {
                        let (kind, _) =
                            BuiltinGitService::read_loose_object(&repo_c, coid).unwrap();
                        assert_eq!(kind, GitObjKind::Commit);
                    }
                    iterations += 1;
                }
            }));
        }

        for round in 1..=3i64 {
            let rev = 6 + round;
            let (out, _) = svc
                .mutate_workspace_files_extended(
                    ws_id,
                    branch,
                    parent.as_deref(),
                    1,
                    rev,
                    "concurrent repack",
                    &WorkspaceRetentionPolicy::ContextOnly,
                    &[WorkspaceFileOp::UpsertBytes {
                        path: format!("notes/f{rev}.txt"),
                        content: format!("round-{round}-data-").repeat(400).into_bytes(),
                    }],
                    &format!("rev {rev}"),
                )
                .await
                .unwrap();
            parent = Some(out.commit_sha);
            let _ = svc
                .maybe_repack_repo_with_thresholds(
                    ws_id,
                    GitRepackThresholds {
                        max_loose_bytes: 0,
                        max_loose_count: 1,
                        max_pack_count: 100,
                    },
                )
                .await
                .unwrap();
            let _ = svc
                .maybe_repack_repo_with_thresholds(
                    ws_id,
                    GitRepackThresholds {
                        max_loose_bytes: u64::MAX,
                        max_loose_count: usize::MAX,
                        max_pack_count: 2,
                    },
                )
                .await
                .unwrap();
        }
        done.store(true, Ordering::Relaxed);
        for h in reader_handles {
            h.join()
                .expect("reader thread should succeed without spurious NotFound");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prune_old_session_archives_and_sanitize_context_json() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = Arc::new(
            BuiltinGitService::new(BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 1,
                default_token_ttl_secs: 600,
                ..Default::default()
            })
            .unwrap(),
        );
        let ws_id = "WS-HYGIENE-1";
        let branch = "ws/WS-HYGIENE-1/epoch-1";
        let bare = svc.ensure_repo(ws_id).await.unwrap();

        let seed = tmp.path().join("seed");
        fs::create_dir_all(seed.join(".taskflow/sessions")).unwrap();
        fs::write(seed.join(".taskflow/sessions/main.jsonl"), r#"{"turn":10}"#).unwrap();
        fs::write(
            seed.join(".taskflow/sessions/main.meta.json"),
            r#"{"session":"main"}"#,
        )
        .unwrap();
        for seq in 1..=4u32 {
            fs::write(
                seed.join(format!(".taskflow/sessions/main.archive-{seq:04}.jsonl")),
                format!(r#"{{"chunk":{seq}}}"#),
            )
            .unwrap();
        }
        let init_ctx = WorkspaceContextFile {
            schema_version: "2.0".to_string(),
            workspace_id: ws_id.to_string(),
            epoch: 1,
            context_revision: 1,
            common_goal: "hygiene test".to_string(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            shared_facts: serde_json::json!({
                "recent_deliveries": [
                    {
                        "task_id": "TSK-ERR",
                        "session_key": "main",
                        "turn_count": 63,
                        "summary": "⚠ There was a network issue connecting to the server, please try again.",
                        "goal_alignment": null
                    },
                    {
                        "task_id": "TSK-DUP",
                        "session_key": "main",
                        "turn_count": 64,
                        "summary": "Shipped feature A",
                        "goal_alignment": "PASS"
                    },
                    {
                        "task_id": "TSK-DUP",
                        "session_key": "main",
                        "turn_count": 65,
                        "summary": "Shipped feature A",
                        "goal_alignment": "PASS"
                    },
                    {
                        "task_id": "TSK-PRUNE",
                        "item_id": "ITM-66",
                        "session_key": "main",
                        "turn_count": 66,
                        "updated_at": "2026-12-23T00:00:00Z",
                        "summary": "Manual prune candidate",
                        "goal_alignment": "PASS"
                    },
                    {
                        "task_id": "TSK-KEEP",
                        "session_key": "main",
                        "turn_count": 67,
                        "summary": "Keep this milestone",
                        "goal_alignment": "PASS"
                    }
                ],
                "reclaimed_subsessions": {
                    "SUB-OLD": "2026-12-01T00:00:00Z"
                }
            }),
            completed_task_refs: BTreeMap::new(),
            active_execution: None,
            retained_files_hashes: BTreeMap::new(),
            process_data_anchor: None,
            process_data_anchors: vec![
                taskflow_proto::DataRepoAnchor {
                    repo_id: "active-repo".into(),
                    mount_path: "active-repo".into(),
                    git_repo_url: "https://example.local/active.git".into(),
                    branch: "master".into(),
                    head_sha: Some("11111111".into()),
                },
                taskflow_proto::DataRepoAnchor {
                    repo_id: "stale-repo".into(),
                    mount_path: "stale-repo".into(),
                    git_repo_url: "https://example.local/stale.git".into(),
                    branch: "master".into(),
                    head_sha: Some("22222222".into()),
                },
            ],
            updated_at: "2026-12-23T00:00:00Z".to_string(),
        };
        fs::write(
            seed.join(".taskflow/context.json"),
            serde_json::to_vec_pretty(&init_ctx).unwrap(),
        )
        .unwrap();

        let run = |dir: &Path, args: &[&str]| -> String {
            let out = Command::new("git")
                .args(args)
                .current_dir(dir)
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
        run(&seed, &["init"]);
        run(&seed, &["config", "user.name", "TaskFlow Test"]);
        run(&seed, &["config", "user.email", "test@localhost"]);
        run(&seed, &["add", "-A"]);
        run(&seed, &["commit", "-m", "seed hygiene"]);
        let init_sha = run(&seed, &["rev-parse", "HEAD"]);
        run(
            &seed,
            &[
                "push",
                bare.to_str().unwrap(),
                &format!("HEAD:refs/heads/{branch}"),
            ],
        );

        let prune_key = taskflow_proto::recent_delivery_composite_key(
            "TSK-PRUNE",
            "ITM-66",
            "main",
            66,
            "2026-12-23T00:00:00Z",
        );
        let (out, changed) = svc
            .mutate_workspace_files_extended(
                ws_id,
                branch,
                Some(init_sha.as_str()),
                1,
                2,
                "hygiene test",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[
                    WorkspaceFileOp::PruneOldSessionArchives {
                        keep_latest_per_session: 2,
                    },
                    WorkspaceFileOp::SanitizeContextJson {
                        prune_recent_delivery_keys: vec![prune_key],
                        rebuild_t2_memory: true,
                        keep_active_repo_ids: Some(vec!["active-repo".into()]),
                        prune_reclaimed_subsessions: true,
                    },
                ],
                "chore(context): hygiene",
            )
            .await
            .unwrap();
        assert!(out.pruned_delivery_count >= 2);
        assert!(changed.contains(&".taskflow/sessions/main.archive-0001.jsonl".to_string()));
        assert!(changed.contains(&".taskflow/sessions/main.archive-0002.jsonl".to_string()));

        let files: Vec<String> = svc
            .list_files_at_commit(ws_id, &out.commit_sha)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.path)
            .collect();
        assert!(files.contains(&".taskflow/sessions/main.jsonl".to_string()));
        assert!(files.contains(&".taskflow/sessions/main.meta.json".to_string()));
        assert!(files.contains(&".taskflow/sessions/main.archive-0003.jsonl".to_string()));
        assert!(files.contains(&".taskflow/sessions/main.archive-0004.jsonl".to_string()));
        assert!(!files.contains(&".taskflow/sessions/main.archive-0001.jsonl".to_string()));
        assert!(!files.contains(&".taskflow/sessions/main.archive-0002.jsonl".to_string()));

        let raw_ctx = svc
            .read_file_at_commit(ws_id, &out.commit_sha, ".taskflow/context.json")
            .await
            .unwrap()
            .unwrap();
        let parsed: WorkspaceContextFile = serde_json::from_slice(&raw_ctx).unwrap();
        assert!(parsed.shared_facts.get("reclaimed_subsessions").is_none());
        let dels = parsed
            .shared_facts
            .get("recent_deliveries")
            .and_then(serde_json::Value::as_array)
            .unwrap();
        let task_ids: Vec<&str> = dels
            .iter()
            .filter_map(|d| d.get("task_id").and_then(serde_json::Value::as_str))
            .collect();
        assert_eq!(task_ids, vec!["TSK-DUP", "TSK-KEEP"]);
        assert_eq!(parsed.process_data_anchors.len(), 1);
        assert_eq!(parsed.process_data_anchors[0].repo_id, "active-repo");

        // Second sanitize on an already-clean context.json must be a true no-op without advancing branch ref.
        let (noop_out, noop_changed) = svc
            .mutate_workspace_files_extended(
                ws_id,
                branch,
                Some(out.commit_sha.as_str()),
                1,
                3,
                "hygiene test",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceFileOp::SanitizeContextJson {
                    prune_recent_delivery_keys: Vec::new(),
                    rebuild_t2_memory: true,
                    keep_active_repo_ids: Some(vec!["active-repo".into()]),
                    prune_reclaimed_subsessions: true,
                }],
                "chore(context): noop hygiene",
            )
            .await
            .unwrap();
        assert!(noop_out.no_op);
        assert_eq!(noop_out.pruned_delivery_count, 0);
        assert_eq!(noop_out.commit_sha, out.commit_sha);
        assert!(noop_changed.is_empty());
    }

    #[tokio::test]
    async fn inspect_and_compact_repo_now_succeeds_on_builtin_repo() {
        let dir = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        svc.ensure_repo("WS-GC-NOW").await.unwrap();
        svc.commit_workspace_files(
            "WS-GC-NOW",
            "main",
            None,
            0,
            1,
            "seed gc goal",
            &WorkspaceRetentionPolicy::ContextOnly,
            &[WorkspaceSeedFile {
                path: "README.md".into(),
                content: "hello gc".repeat(64),
            }],
            &[],
            "seed gc",
        )
        .await
        .unwrap();
        let before = svc.inspect_repo_objects_health("WS-GC-NOW").await.unwrap();
        assert!(before.loose_count > 0 || before.pack_count > 0);
        let (b_bytes, a_bytes) = svc.compact_repo_now("WS-GC-NOW").await.unwrap();
        assert!(b_bytes > 0);
        let after = svc.inspect_repo_objects_health("WS-GC-NOW").await.unwrap();
        assert_eq!(a_bytes, after.loose_bytes.saturating_add(after.pack_bytes));
    }

    #[tokio::test]
    async fn portability_pack_head_snapshot_and_full_history_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: dir.path().join("src").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        svc.ensure_repo_with_branch("WS-PORT-SRC", "main")
            .await
            .unwrap();
        let c1 = svc
            .commit_workspace_files(
                "WS-PORT-SRC",
                "main",
                None,
                0,
                1,
                "goal 1",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceSeedFile {
                    path: "README.md".into(),
                    content: "v1".into(),
                }],
                &[],
                "first commit",
            )
            .await
            .unwrap()
            .commit_sha;
        let c2 = svc
            .commit_workspace_files(
                "WS-PORT-SRC",
                "main",
                Some(&c1),
                1,
                2,
                "goal 1",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[
                    WorkspaceSeedFile {
                        path: "README.md".into(),
                        content: "v2".into(),
                    },
                    WorkspaceSeedFile {
                        path: "docs/note.md".into(),
                        content: "hello".into(),
                    },
                ],
                &[],
                "second commit",
            )
            .await
            .unwrap()
            .commit_sha;

        // Add a tag ref to verify full-history preserves tags.
        let src_repo = svc.repo_path("WS-PORT-SRC").unwrap();
        let tag_path = src_repo.join("refs/tags/v1.0.0");
        fs::write(&tag_path, format!("{c1}\n")).unwrap();

        let dst_svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: dir.path().join("dst").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();

        // HeadSnapshot: synthetic root commit, no parent, same tree content
        let (snap_pack, snap_refs) = svc
            .export_portability_pack("WS-PORT-SRC", "main", WorkspaceGitHistoryMode::HeadSnapshot)
            .await
            .unwrap();
        assert_eq!(
            snap_refs.original_head_commit_sha.as_deref(),
            Some(c2.as_str())
        );
        let pkg_head = snap_refs.packaged_head_commit_sha.clone().unwrap();
        assert_ne!(pkg_head, c2);
        assert!(snap_refs.tags.is_empty());

        let snap_stage = dir.path().join("stage-snap");
        dst_svc
            .prepare_staged_import_repo(
                &snap_stage,
                &snap_refs.default_branch,
                &snap_pack,
                &snap_refs,
            )
            .await
            .unwrap();
        dst_svc
            .commit_staged_import_repo("WS-PORT-SNAP", &snap_stage)
            .await
            .unwrap();
        let snap_readme = dst_svc
            .read_file_at_commit("WS-PORT-SNAP", &pkg_head, "README.md")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(String::from_utf8(snap_readme).unwrap(), "v2");
        let snap_repo = dst_svc.repo_path("WS-PORT-SNAP").unwrap();
        let (kind, snap_commit_bytes) = BuiltinGitService::read_object_with_depth(
            &snap_repo,
            &pkg_head,
            MAX_PACKED_OBJECT_BYTES,
            0,
        )
        .unwrap();
        assert_eq!(kind, GitObjKind::Commit);
        assert!(!String::from_utf8_lossy(&snap_commit_bytes).contains("\nparent "));

        // FullHistory: exact commit & tag SHA parity
        let (full_pack, full_refs) = svc
            .export_portability_pack("WS-PORT-SRC", "main", WorkspaceGitHistoryMode::FullHistory)
            .await
            .unwrap();
        assert_eq!(
            full_refs.original_head_commit_sha.as_deref(),
            Some(c2.as_str())
        );
        assert_eq!(
            full_refs.packaged_head_commit_sha.as_deref(),
            Some(c2.as_str())
        );
        assert_eq!(
            full_refs.tags.get("refs/tags/v1.0.0").map(String::as_str),
            Some(c1.as_str())
        );

        let full_stage = dir.path().join("stage-full");
        dst_svc
            .prepare_staged_import_repo(
                &full_stage,
                &full_refs.default_branch,
                &full_pack,
                &full_refs,
            )
            .await
            .unwrap();
        dst_svc
            .commit_staged_import_repo("WS-PORT-FULL", &full_stage)
            .await
            .unwrap();
        assert!(dst_svc.commit_exists("WS-PORT-FULL", &c1).await.unwrap());
        assert!(dst_svc.commit_exists("WS-PORT-FULL", &c2).await.unwrap());
        let full_repo = dst_svc.repo_path("WS-PORT-FULL").unwrap();
        assert_eq!(
            fs::read_to_string(full_repo.join("refs/tags/v1.0.0"))
                .unwrap()
                .trim(),
            c1
        );

        // Refuse overwrite on conflict
        let dup_stage = dir.path().join("stage-dup");
        dst_svc
            .prepare_staged_import_repo(
                &dup_stage,
                &full_refs.default_branch,
                &full_pack,
                &full_refs,
            )
            .await
            .unwrap();
        let conflict = dst_svc
            .commit_staged_import_repo("WS-PORT-FULL", &dup_stage)
            .await;
        assert!(matches!(conflict, Err(TaskFlowError::Conflict(_))));
    }

    #[tokio::test]
    async fn export_portability_pack_with_head_prefers_authoritative_epoch_branch_over_stale_master()
     {
        let dir = tempfile::TempDir::new().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: dir.path().join("src").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        let ws_id = "WS-EPOCH-SRC";
        let epoch_branch = format!("ws/{ws_id}/epoch-1");
        svc.ensure_repo_with_branch(ws_id, "master").await.unwrap();
        let c_master = svc
            .commit_workspace_files(
                ws_id,
                "master",
                None,
                0,
                1,
                "epoch goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceSeedFile {
                    path: "docs/state.md".into(),
                    content: "rev1-master\n".into(),
                }],
                &[],
                "init master rev1",
            )
            .await
            .unwrap()
            .commit_sha;
        let c_epoch = svc
            .commit_workspace_files(
                ws_id,
                &epoch_branch,
                Some(&c_master),
                1,
                2,
                "epoch goal",
                &WorkspaceRetentionPolicy::ContextOnly,
                &[WorkspaceSeedFile {
                    path: "docs/state.md".into(),
                    content: "rev2-epoch\n".into(),
                }],
                &[],
                "checkpoint epoch rev2",
            )
            .await
            .unwrap()
            .commit_sha;

        // FullHistory picks authoritative epoch branch & commit instead of stale master.
        let (full_pack, full_refs) = svc
            .export_portability_pack_with_head(
                ws_id,
                "master",
                Some(&epoch_branch),
                Some(&c_epoch),
                WorkspaceGitHistoryMode::FullHistory,
            )
            .await
            .unwrap();
        assert_eq!(full_refs.default_branch, epoch_branch);
        assert_eq!(
            full_refs.original_head_commit_sha.as_deref(),
            Some(c_epoch.as_str())
        );
        assert_eq!(
            full_refs.packaged_head_commit_sha.as_deref(),
            Some(c_epoch.as_str())
        );
        assert_eq!(
            full_refs
                .branches
                .get("refs/heads/master")
                .map(String::as_str),
            Some(c_master.as_str())
        );
        assert_eq!(
            full_refs
                .branches
                .get(&format!("refs/heads/{epoch_branch}"))
                .map(String::as_str),
            Some(c_epoch.as_str())
        );

        let dst_svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: dir.path().join("dst").to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        let full_stage = dir.path().join("stage-epoch-full");
        dst_svc
            .prepare_staged_import_repo(
                &full_stage,
                &full_refs.default_branch,
                &full_pack,
                &full_refs,
            )
            .await
            .unwrap();
        assert!(
            dst_svc
                .staged_repo_contains_commit(&full_stage, &c_epoch)
                .await
                .unwrap()
        );
        assert!(
            !dst_svc
                .staged_repo_contains_commit(&full_stage, &"d".repeat(40))
                .await
                .unwrap()
        );

        // HeadSnapshot snapshots authoritative epoch commit onto default branch `master`.
        let (snap_pack, snap_refs) = svc
            .export_portability_pack_with_head(
                ws_id,
                "master",
                Some(&epoch_branch),
                Some(&c_epoch),
                WorkspaceGitHistoryMode::HeadSnapshot,
            )
            .await
            .unwrap();
        assert_eq!(snap_refs.default_branch, "master");
        assert_eq!(
            snap_refs.original_head_commit_sha.as_deref(),
            Some(c_epoch.as_str())
        );
        let pkg_head = snap_refs.packaged_head_commit_sha.clone().unwrap();
        assert_ne!(pkg_head, c_master);
        assert_ne!(pkg_head, c_epoch);

        let snap_stage = dir.path().join("stage-epoch-snap");
        dst_svc
            .prepare_staged_import_repo(
                &snap_stage,
                &snap_refs.default_branch,
                &snap_pack,
                &snap_refs,
            )
            .await
            .unwrap();
        dst_svc
            .commit_staged_import_repo("WS-EPOCH-SNAP", &snap_stage)
            .await
            .unwrap();
        let snap_state = dst_svc
            .read_file_at_commit("WS-EPOCH-SNAP", &pkg_head, "docs/state.md")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(String::from_utf8(snap_state).unwrap(), "rev2-epoch\n");
        let snap_repo = dst_svc.repo_path("WS-EPOCH-SNAP").unwrap();
        let (kind, snap_commit_bytes) = BuiltinGitService::read_object_with_depth(
            &snap_repo,
            &pkg_head,
            MAX_PACKED_OBJECT_BYTES,
            0,
        )
        .unwrap();
        assert_eq!(kind, GitObjKind::Commit);
        assert!(!String::from_utf8_lossy(&snap_commit_bytes).contains("\nparent "));

        // Missing authoritative head SHA fails explicitly instead of falling back to stale master.
        let missing = svc
            .export_portability_pack_with_head(
                ws_id,
                "master",
                Some(&epoch_branch),
                Some(&"e".repeat(40)),
                WorkspaceGitHistoryMode::FullHistory,
            )
            .await;
        assert!(matches!(missing, Err(TaskFlowError::GitSyncFailed(_))));

        // [F-03] Uninitialized bare repo with an authoritative head SHA fails explicitly
        // in both FullHistory and HeadSnapshot modes, while None still yields an empty pack.
        let uninit_full = svc
            .export_portability_pack_with_head(
                "WS-UNINIT-REPO",
                "master",
                Some("ws/WS-UNINIT-REPO/epoch-1"),
                Some(&"f".repeat(40)),
                WorkspaceGitHistoryMode::FullHistory,
            )
            .await;
        assert!(matches!(uninit_full, Err(TaskFlowError::GitSyncFailed(_))));
        let uninit_snap = svc
            .export_portability_pack_with_head(
                "WS-UNINIT-REPO",
                "master",
                Some("ws/WS-UNINIT-REPO/epoch-1"),
                Some(&"f".repeat(40)),
                WorkspaceGitHistoryMode::HeadSnapshot,
            )
            .await;
        assert!(matches!(uninit_snap, Err(TaskFlowError::GitSyncFailed(_))));
        let (_empty_pack, empty_refs) = svc
            .export_portability_pack_with_head(
                "WS-UNINIT-REPO",
                "master",
                None,
                None,
                WorkspaceGitHistoryMode::FullHistory,
            )
            .await
            .unwrap();
        assert!(empty_refs.branches.is_empty());
    }

    #[tokio::test]
    async fn squash_branch_history_and_prune_reclaims_removed_large_blob() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = BuiltinGitService::new(BuiltinGitConfig {
            repos_dir: tmp.path().to_string_lossy().to_string(),
            ..Default::default()
        })
        .unwrap();
        let ws_id = "WS-SQUASH-BARE";
        let branch = format!("ws/{ws_id}/epoch-1");
        let old_branch = format!("ws/{ws_id}/epoch-0");
        svc.ensure_repo(ws_id).await.unwrap();
        let policy = WorkspaceRetentionPolicy::default();

        let big_bytes: Vec<u8> = (0..512 * 1024)
            .map(|i| ((i * 37 + 11) % 251) as u8)
            .collect();
        let (c1, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                &branch,
                None,
                1,
                1,
                "goal",
                &policy,
                &[
                    WorkspaceFileOp::UpsertBytes {
                        path: "artifacts/huge.bin".into(),
                        content: big_bytes,
                    },
                    WorkspaceFileOp::Upsert {
                        path: "README.md".into(),
                        content: "keep".to_string(),
                        base_sha256: None,
                    },
                ],
                "add big blob",
            )
            .await
            .unwrap();
        assert!(!svc.commit_has_parents(ws_id, &c1.commit_sha).await.unwrap());

        let (c2, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                &branch,
                Some(&c1.commit_sha),
                1,
                2,
                "goal",
                &policy,
                &[WorkspaceFileOp::Delete {
                    path: "artifacts/huge.bin".into(),
                    recursive: false,
                }],
                "remove big blob",
            )
            .await
            .unwrap();
        assert!(svc.commit_has_parents(ws_id, &c2.commit_sha).await.unwrap());

        // Plant a stale epoch ref pointing to c1 so ordinary gc cannot drop big_bytes.
        let repo_path = svc.repo_path(ws_id).unwrap();
        let old_ref = repo_path.join("refs/heads").join(&old_branch);
        fs::create_dir_all(old_ref.parent().unwrap()).unwrap();
        fs::write(&old_ref, format!("{}\n", c1.commit_sha)).unwrap();

        let sq = svc
            .squash_branch_history_to_root_snapshot(
                ws_id,
                &branch,
                &c2.commit_sha,
                1,
                3,
                "goal",
                &policy,
                "squash root",
            )
            .await
            .unwrap();
        assert!(!svc.commit_has_parents(ws_id, &sq.commit_sha).await.unwrap());
        let readme = svc
            .read_file_at_commit(ws_id, &sq.commit_sha, "README.md")
            .await
            .unwrap();
        assert_eq!(readme.as_deref(), Some(&b"keep"[..]));

        let (before, after) = svc
            .prune_non_active_refs_and_compact_repo(ws_id, &branch)
            .await
            .unwrap();
        assert!(!old_ref.exists(), "old epoch ref must be pruned");
        assert!(
            after < before,
            "expected prune+gc after squash to reclaim history blob: before={before} after={after}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn squash_prune_and_compact_keep_refs_advertisable_for_real_git_fetch_and_push() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = Arc::new(
            BuiltinGitService::new(BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 2,
                default_token_ttl_secs: 600,
                ..Default::default()
            })
            .unwrap(),
        );
        let ws_id = "WS-SQUASH-HTTP";
        let branch = format!("ws/{ws_id}/epoch-1");
        let old_branch = format!("ws/{ws_id}/epoch-0");
        svc.ensure_repo(ws_id).await.unwrap();
        let policy = WorkspaceRetentionPolicy::default();

        let big_bytes: Vec<u8> = (0..512 * 1024)
            .map(|i| ((i * 29 + 7) % 251) as u8)
            .collect();
        let (c1, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                &branch,
                None,
                1,
                1,
                "goal",
                &policy,
                &[
                    WorkspaceFileOp::UpsertBytes {
                        path: "artifacts/big.bin".into(),
                        content: big_bytes,
                    },
                    WorkspaceFileOp::Upsert {
                        path: "README.md".into(),
                        content: "keep".to_string(),
                        base_sha256: None,
                    },
                ],
                "add big",
            )
            .await
            .unwrap();
        let (c2, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                &branch,
                Some(&c1.commit_sha),
                1,
                2,
                "goal",
                &policy,
                &[WorkspaceFileOp::Delete {
                    path: "artifacts/big.bin".into(),
                    recursive: false,
                }],
                "rm big",
            )
            .await
            .unwrap();

        let repo_path = svc.repo_path(ws_id).unwrap();
        let old_ref = repo_path.join("refs/heads").join(&old_branch);
        fs::create_dir_all(old_ref.parent().unwrap()).unwrap();
        fs::write(&old_ref, format!("{}\n", c1.commit_sha)).unwrap();

        let sq = svc
            .squash_branch_history_to_root_snapshot(
                ws_id,
                &branch,
                &c2.commit_sha,
                1,
                3,
                "goal",
                &policy,
                "squash root",
            )
            .await
            .unwrap();
        let _ = svc
            .prune_non_active_refs_and_compact_repo(ws_id, &branch)
            .await
            .unwrap();
        let _ = svc.compact_repo_now(ws_id).await.unwrap();

        let active_loose = repo_path.join("refs/heads").join(&branch);
        assert!(
            active_loose.is_file(),
            "gc.packRefs=false must keep active branch loose ref intact"
        );
        assert_eq!(
            fs::read_to_string(&active_loose).unwrap().trim(),
            sq.commit_sha
        );
        assert!(
            !repo_path.join("packed-refs").exists(),
            "stale packed-refs must be removed during prune_non_active_refs_and_compact_repo"
        );

        let app = Router::new()
            .route("/git/{ws_repo}/info/refs", get(info_refs_ep))
            .route("/git/{ws_repo}/git-upload-pack", post(upload_pack_ep))
            .route("/git/{ws_repo}/git-receive-pack", post(receive_pack_ep))
            .with_state(Arc::clone(&svc));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tok = svc.issue_scoped_token(ws_id, "node-1", 1, Some(300)).await;
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {tok}")).unwrap(),
        );
        let adv_resp = svc
            .handle_info_refs(ws_id, Some("git-upload-pack"), &hdrs)
            .await;
        let adv_bytes = axum::body::to_bytes(adv_resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let adv_text = String::from_utf8_lossy(&adv_bytes);
        assert!(
            adv_text.contains(&sq.commit_sha) && adv_text.contains(&format!("refs/heads/{branch}")),
            "info/refs must advertise active squashed branch, got: {adv_text}"
        );
        assert!(
            !adv_text.contains("capabilities^{}"),
            "info/refs must not advertise an empty repo: {adv_text}"
        );

        let git_no_proxy = || {
            let mut c = tokio::process::Command::new("git");
            c.stdin(std::process::Stdio::null())
                .env_remove("http_proxy")
                .env_remove("HTTP_PROXY")
                .env_remove("https_proxy")
                .env_remove("HTTPS_PROXY")
                .env("NO_PROXY", "*")
                .env("no_proxy", "*")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("GCM_INTERACTIVE", "never")
                .env("GIT_ASKPASS", "");
            c
        };
        let url = format!("http://{addr}/git/{ws_id}.git");
        let auth_hdr = format!("http.extraHeader=Authorization: Bearer {tok}");
        let clone_dir = tmp.path().join("cloned-after-squash");
        let clone_out = git_no_proxy()
            .args([
                "-c",
                &auth_hdr,
                "clone",
                "--branch",
                &branch,
                &url,
                clone_dir.to_str().unwrap(),
            ])
            .output()
            .await
            .unwrap();
        assert!(
            clone_out.status.success(),
            "clone after squash+prune failed: {}",
            String::from_utf8_lossy(&clone_out.stderr)
        );
        assert_eq!(
            fs::read_to_string(clone_dir.join("README.md")).unwrap(),
            "keep"
        );

        fs::write(clone_dir.join("after-squash.txt"), "pushed-ok").unwrap();
        let add_out = git_no_proxy()
            .current_dir(&clone_dir)
            .args(["add", "after-squash.txt"])
            .output()
            .await
            .unwrap();
        assert!(add_out.status.success());
        let commit_out = git_no_proxy()
            .current_dir(&clone_dir)
            .args([
                "-c",
                "user.email=t@l",
                "-c",
                "user.name=t",
                "commit",
                "-m",
                "post squash push",
            ])
            .output()
            .await
            .unwrap();
        assert!(commit_out.status.success());
        let pushed_sha = String::from_utf8_lossy(
            &git_no_proxy()
                .current_dir(&clone_dir)
                .args(["rev-parse", "HEAD"])
                .output()
                .await
                .unwrap()
                .stdout,
        )
        .trim()
        .to_string();
        let push_out = git_no_proxy()
            .current_dir(&clone_dir)
            .args(["-c", &auth_hdr, "push", "origin", &branch])
            .output()
            .await
            .unwrap();
        assert!(
            push_out.status.success(),
            "push after squash+prune failed: {}",
            String::from_utf8_lossy(&push_out.stderr)
        );
        assert_eq!(
            svc.read_file_at_commit(ws_id, &pushed_sha, "after-squash.txt")
                .await
                .unwrap()
                .as_deref(),
            Some(&b"pushed-ok"[..])
        );

        // Packed-refs fallback: simulate external `git pack-refs --all --prune`.
        let pack_out = Command::new("git")
            .current_dir(&repo_path)
            .args(["pack-refs", "--all", "--prune"])
            .output()
            .unwrap();
        assert!(pack_out.status.success());
        assert!(!active_loose.is_file());
        assert!(repo_path.join("packed-refs").is_file());

        let adv_packed = svc
            .handle_info_refs(ws_id, Some("git-upload-pack"), &hdrs)
            .await;
        let adv_packed_bytes = axum::body::to_bytes(adv_packed.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let adv_packed_text = String::from_utf8_lossy(&adv_packed_bytes);
        assert!(
            adv_packed_text.contains(&pushed_sha)
                && adv_packed_text.contains(&format!("refs/heads/{branch}")),
            "info/refs must still advertise packed ref, got: {adv_packed_text}"
        );

        // Control commit with strict CAS must succeed against packed-refs.
        let (c3, _) = svc
            .mutate_workspace_files_extended(
                ws_id,
                &branch,
                Some(&pushed_sha),
                1,
                4,
                "goal",
                &policy,
                &[WorkspaceFileOp::Upsert {
                    path: "from-packed.txt".into(),
                    content: "ok".into(),
                    base_sha256: None,
                }],
                "advance over packed ref",
            )
            .await
            .unwrap();
        assert_eq!(c3.parent_commit_sha.as_deref(), Some(pushed_sha.as_str()));

        // Pack again, then test rollback delete and prune_old_epochs against packed-refs.
        let old_ep_name = format!("refs/heads/ws/{ws_id}/epoch-0");
        fs::create_dir_all(repo_path.join(&old_ep_name).parent().unwrap()).unwrap();
        fs::write(repo_path.join(&old_ep_name), format!("{}\n", c3.commit_sha)).unwrap();
        let pack_out2 = Command::new("git")
            .current_dir(&repo_path)
            .args(["pack-refs", "--all", "--prune"])
            .output()
            .unwrap();
        assert!(pack_out2.status.success());
        assert_eq!(svc.prune_old_epochs(ws_id, 3).await.unwrap(), 1);
        assert!(
            BuiltinGitService::read_ref_oid_including_packed(&repo_path, &old_ep_name)
                .unwrap()
                .is_none()
        );

        // Ref delete command via apply_ref_command must remove packed-only ref.
        let active_refname = format!("refs/heads/{branch}");
        BuiltinGitService::apply_ref_command(
            &repo_path,
            &RefUpdateCommand {
                old_oid: c3.commit_sha.clone(),
                new_oid: ZERO_OID.to_string(),
                refname: active_refname.clone(),
            },
        )
        .unwrap();
        assert!(
            BuiltinGitService::read_ref_oid_including_packed(&repo_path, &active_refname)
                .unwrap()
                .is_none()
        );

        server.abort();
    }
}
