use crate::git_workspace::resolve_workspace_path_contained;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use taskflow_proto::{
    AcpConfigOptionChoice, AcpModelDescriptor, AcpPermissionMode, AcpProviderCapabilities,
    AcpProviderDescriptor, SessionUpdateKind, TaskFlowError, TaskFlowResult,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    sync::{Mutex, RwLock, oneshot},
};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AcpMidTurnAppendMode {
    #[default]
    Unsupported,
    SteeringExtension,
    ConcurrentPrompt,
}

#[derive(Debug, Clone, Default)]
pub struct AcpServerInitInfo {
    pub protocol_version: u64,
    pub server_name: Option<String>,
    pub server_version: Option<String>,
    pub load_session: bool,
    pub resume_session: bool,
    pub close_session: bool,
    pub embedded_context: bool,
    pub prompt_image: bool,
    pub prompt_audio: bool,
    pub mid_turn_append: AcpMidTurnAppendMode,
    pub provider_injection_supported: bool,
    pub default_provider: Option<String>,
    pub providers: Vec<AcpProviderDescriptor>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AcpSessionRuntimeMeta {
    pub model_id: Option<String>,
    pub model_name: Option<String>,
    pub model_config_id: Option<String>,
    pub thought_level: Option<String>,
    pub thought_level_name: Option<String>,
    pub thought_level_config_id: Option<String>,
    pub available_models: Vec<AcpConfigOptionChoice>,
    pub available_thought_levels: Vec<AcpConfigOptionChoice>,
    pub permission_mode_config_id: Option<String>,
    pub current_permission_mode: Option<String>,
    pub available_permission_modes: Vec<AcpConfigOptionChoice>,
    pub provider_config_id: Option<String>,
    pub provider_id: Option<String>,
    pub provider_name: Option<String>,
    pub available_providers: Vec<AcpConfigOptionChoice>,
    pub active_provider_capabilities: Option<AcpProviderCapabilities>,
    pub provider_descriptors: Vec<AcpProviderDescriptor>,
}

impl AcpSessionRuntimeMeta {
    pub fn is_empty(&self) -> bool {
        self.model_id.is_none()
            && self.model_name.is_none()
            && self.model_config_id.is_none()
            && self.thought_level.is_none()
            && self.thought_level_name.is_none()
            && self.thought_level_config_id.is_none()
            && self.available_models.is_empty()
            && self.available_thought_levels.is_empty()
            && self.permission_mode_config_id.is_none()
            && self.current_permission_mode.is_none()
            && self.available_permission_modes.is_empty()
            && self.provider_config_id.is_none()
            && self.provider_id.is_none()
            && self.provider_name.is_none()
            && self.available_providers.is_empty()
            && self.active_provider_capabilities.is_none()
            && self.provider_descriptors.is_empty()
    }

    pub fn merge_fallback_from(&mut self, fallback: &Self) {
        if self.model_id.is_none() {
            self.model_id = fallback.model_id.clone();
            if self.model_name.is_none() {
                self.model_name = fallback.model_name.clone();
            }
        }
        if self.model_config_id.is_none() {
            self.model_config_id = fallback.model_config_id.clone();
        }
        if self.thought_level.is_none() {
            self.thought_level = fallback.thought_level.clone();
            if self.thought_level_name.is_none() {
                self.thought_level_name = fallback.thought_level_name.clone();
            }
        }
        if self.thought_level_config_id.is_none() {
            self.thought_level_config_id = fallback.thought_level_config_id.clone();
        }
        if self.available_models.is_empty() {
            self.available_models = fallback.available_models.clone();
        }
        if self.available_thought_levels.is_empty() {
            self.available_thought_levels = fallback.available_thought_levels.clone();
        }
        if self.permission_mode_config_id.is_none() {
            self.permission_mode_config_id = fallback.permission_mode_config_id.clone();
        }
        if self.current_permission_mode.is_none() {
            self.current_permission_mode = fallback.current_permission_mode.clone();
        }
        if self.available_permission_modes.is_empty() {
            self.available_permission_modes = fallback.available_permission_modes.clone();
        }
        if self.provider_config_id.is_none() {
            self.provider_config_id = fallback.provider_config_id.clone();
        }
        if self.provider_id.is_none() {
            self.provider_id = fallback.provider_id.clone();
            if self.provider_name.is_none() {
                self.provider_name = fallback.provider_name.clone();
            }
        }
        if self.available_providers.is_empty() {
            self.available_providers = fallback.available_providers.clone();
        }
        if self.active_provider_capabilities.is_none() {
            self.active_provider_capabilities = fallback.active_provider_capabilities.clone();
        }
        if self.provider_descriptors.is_empty() {
            self.provider_descriptors = fallback.provider_descriptors.clone();
        }
    }

    pub fn backfill_from_init_info(&mut self, init: &AcpServerInitInfo) {
        if self.provider_descriptors.is_empty() && !init.providers.is_empty() {
            self.provider_descriptors = init.providers.clone();
        }
        if self.provider_id.is_none()
            && let Some(ref dp) = init.default_provider
        {
            self.provider_id = Some(dp.clone());
        }
        if self.active_provider_capabilities.is_none() {
            self.active_provider_capabilities = find_descriptor_capabilities(
                &self.provider_descriptors,
                self.provider_id.as_deref(),
            );
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct AcpSessionOpenResult {
    pub session_id: String,
    pub available_modes: Vec<String>,
    pub runtime_meta: AcpSessionRuntimeMeta,
}

#[derive(Debug, Clone)]
pub struct AcpNotificationEvent {
    pub kind: SessionUpdateKind,
    pub payload: Value,
}

#[derive(Debug, Clone)]
pub struct AcpPermissionPrompt {
    pub interaction_id: String,
    pub message: String,
    pub option_labels: Vec<String>,
    pub default_option: Option<String>,
}

pub type PermissionReplyTx = oneshot::Sender<Option<String>>;
pub type PermissionRequestItem = (
    AcpPermissionPrompt,
    Vec<(String, String)>,
    PermissionReplyTx,
);

pub struct ActiveTurnBridge {
    pub permission_mode: AcpPermissionMode,
    pub allow_always_keys: Arc<Mutex<HashSet<String>>>,
    pub event_tx: tokio::sync::mpsc::UnboundedSender<AcpNotificationEvent>,
    pub stderr_tx: tokio::sync::mpsc::UnboundedSender<String>,
    pub permission_tx: tokio::sync::mpsc::UnboundedSender<PermissionRequestItem>,
}

// Note: keeping callbacks channel-driven avoids async trait crate overhead.
type PendingMap = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, Value>>>>>;
type BridgeSlot = Arc<RwLock<Option<Arc<ActiveTurnBridge>>>>;
type TerminalMap = Arc<Mutex<HashMap<String, Arc<Mutex<ManagedTerminal>>>>>;

struct ManagedTerminal {
    child: Child,
    output: Arc<Mutex<TerminalBuffer>>,
    exit_code: Option<i32>,
    signal: Option<String>,
    exited: bool,
}

struct TerminalBuffer {
    bytes: Vec<u8>,
    max_bytes: usize,
    truncated: bool,
}

impl TerminalBuffer {
    fn new(max_bytes: usize) -> Self {
        Self {
            bytes: Vec::new(),
            max_bytes: max_bytes.clamp(4096, 2 * 1024 * 1024),
            truncated: false,
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        self.bytes.extend_from_slice(chunk);
        if self.bytes.len() > self.max_bytes {
            let drop_len = self.bytes.len() - self.max_bytes;
            self.bytes.drain(..drop_len);
            self.truncated = true;
        }
    }
}

pub type SharedRedactor = Arc<std::sync::RwLock<Arc<crate::runtime_resources::SecretRedactor>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcpPromptTimeoutConfig {
    pub idle_timeout: Duration,
    pub max_total_timeout: Option<Duration>,
    pub cancel_grace: Duration,
}

impl Default for AcpPromptTimeoutConfig {
    fn default() -> Self {
        Self {
            idle_timeout: Duration::from_secs(1800),
            max_total_timeout: Some(Duration::from_secs(21600)),
            cancel_grace: Duration::from_secs(5),
        }
    }
}

impl AcpPromptTimeoutConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(raw) = std::env::var("TASKFLOW_ACP_PROMPT_IDLE_TIMEOUT_SECS")
            && let Ok(secs) = raw.trim().parse::<u64>()
            && secs >= 1
        {
            cfg.idle_timeout = Duration::from_secs(secs);
        }
        if let Ok(raw) = std::env::var("TASKFLOW_ACP_PROMPT_MAX_TIMEOUT_SECS")
            && let Ok(secs) = raw.trim().parse::<u64>()
        {
            cfg.max_total_timeout = if secs == 0 {
                None
            } else {
                Some(Duration::from_secs(secs))
            };
        }
        if let Ok(raw) = std::env::var("TASKFLOW_ACP_PROMPT_CANCEL_GRACE_SECS")
            && let Ok(secs) = raw.trim().parse::<u64>()
            && secs >= 1
        {
            cfg.cancel_grace = Duration::from_secs(secs.clamp(1, 60));
        }
        cfg
    }
}

fn touch_activity(started_at: Instant, last_activity_ms: &AtomicU64) {
    let elapsed_ms = u64::try_from(started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
    last_activity_ms.store(elapsed_ms, Ordering::Release);
}

struct PermissionWaitGuard {
    counter: Arc<AtomicUsize>,
    started_at: Instant,
    last_activity_ms: Arc<AtomicU64>,
}

impl Drop for PermissionWaitGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        touch_activity(self.started_at, &self.last_activity_ms);
    }
}

pub struct AcpProcessClient {
    command: String,
    workspace_dir: PathBuf,
    sandboxed: bool,
    read_only: bool,
    started_at: Instant,
    last_activity_ms: Arc<AtomicU64>,
    waiting_permissions: Arc<AtomicUsize>,
    unhealthy: Arc<AtomicBool>,
    close_session_supported: AtomicBool,
    writer_tx: tokio::sync::mpsc::UnboundedSender<String>,
    next_id: AtomicU64,
    pending: PendingMap,
    bridge: BridgeSlot,
    terminals: TerminalMap,
    redactor: SharedRedactor,
    recent_stderr: Arc<std::sync::Mutex<VecDeque<(String, bool)>>>,
    child: Arc<Mutex<Option<Child>>>,
    reader_task: tokio::task::JoinHandle<()>,
    stderr_task: tokio::task::JoinHandle<()>,
    writer_task: tokio::task::JoinHandle<()>,
}

impl Drop for AcpProcessClient {
    fn drop(&mut self) {
        self.unhealthy.store(true, Ordering::Release);
        self.reader_task.abort();
        self.stderr_task.abort();
        self.writer_task.abort();
        if let Ok(mut guard) = self.child.try_lock()
            && let Some(mut c) = guard.take()
        {
            #[cfg(unix)]
            if let Some(pid) = c.id()
                && pid > 1
            {
                let pgid = format!("-{pid}");
                let _ = std::process::Command::new("kill")
                    .args(["-s", "KILL", "--", &pgid])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
            let _ = c.start_kill();
        }
    }
}

pub fn classify_acp_session_resume_error(err: &TaskFlowError) -> &'static str {
    let low = err.to_string().to_ascii_lowercase();
    if low.contains("timed out") || low.contains("timeout") || low.contains("超时") {
        "timeout"
    } else if low.contains("not found") && low.contains("method")
        || low.contains("-32601")
        || low.contains("not support")
        || low.contains("unsupported")
    {
        "unsupported"
    } else if low.contains("not found")
        || low.contains("unknown session")
        || low.contains("no such session")
        || low.contains("does not exist")
        || low.contains("expired")
        || low.contains("-32004")
    {
        "session_not_found"
    } else if low.contains("broken pipe")
        || low.contains("eof")
        || low.contains("closed")
        || low.contains("exited")
        || low.contains("terminated")
        || low.contains("channel")
    {
        "transport_or_exit"
    } else if low.contains("unauthorized")
        || low.contains("forbidden")
        || low.contains("api key")
        || low.contains("401")
        || low.contains("403")
        || low.contains("auth")
    {
        "auth_or_config"
    } else {
        "other"
    }
}

impl AcpProcessClient {
    pub async fn spawn(
        command: &str,
        args: &[String],
        workspace_dir: &Path,
        env: &BTreeMap<String, String>,
    ) -> TaskFlowResult<Self> {
        Self::spawn_with_mode(
            command,
            args,
            workspace_dir,
            env,
            false,
            false,
            TrustedToolchainEnv::from_process_env(),
        )
        .await
    }

    pub async fn spawn_with_trusted_toolchain_env(
        command: &str,
        args: &[String],
        workspace_dir: &Path,
        env: &BTreeMap<String, String>,
        trusted_toolchain_env: TrustedToolchainEnv,
    ) -> TaskFlowResult<Self> {
        Self::spawn_with_mode(
            command,
            args,
            workspace_dir,
            env,
            false,
            false,
            trusted_toolchain_env,
        )
        .await
    }

    pub async fn spawn_sandboxed(
        command: &str,
        args: &[String],
        workspace_dir: &Path,
        env: &BTreeMap<String, String>,
    ) -> TaskFlowResult<Self> {
        Self::spawn_with_mode(
            command,
            args,
            workspace_dir,
            env,
            true,
            true,
            TrustedToolchainEnv::from_process_env(),
        )
        .await
    }

    pub async fn spawn_read_only(
        command: &str,
        args: &[String],
        workspace_dir: &Path,
        env: &BTreeMap<String, String>,
    ) -> TaskFlowResult<Self> {
        Self::spawn_with_mode(
            command,
            args,
            workspace_dir,
            env,
            false,
            true,
            TrustedToolchainEnv::from_process_env(),
        )
        .await
    }

    pub async fn spawn_read_only_with_trusted_toolchain_env(
        command: &str,
        args: &[String],
        workspace_dir: &Path,
        env: &BTreeMap<String, String>,
        trusted_toolchain_env: TrustedToolchainEnv,
    ) -> TaskFlowResult<Self> {
        Self::spawn_with_mode(
            command,
            args,
            workspace_dir,
            env,
            false,
            true,
            trusted_toolchain_env,
        )
        .await
    }

    async fn spawn_with_mode(
        command: &str,
        args: &[String],
        workspace_dir: &Path,
        env: &BTreeMap<String, String>,
        sandboxed: bool,
        read_only: bool,
        trusted_toolchain_env: TrustedToolchainEnv,
    ) -> TaskFlowResult<Self> {
        let resolved_command =
            crate::host_env::resolve_executable_from_env_map(command, env, Some(workspace_dir))
                .map(|p| p.to_string_lossy().to_string())
                .unwrap_or_else(|| command.to_string());
        let mut cmd = Command::new(&resolved_command);
        cmd.args(args)
            .current_dir(workspace_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if sandboxed {
            cmd.env_clear();
            for key in [
                "PATH",
                "LANG",
                "LC_ALL",
                "TZ",
                "SSL_CERT_FILE",
                "SSL_CERT_DIR",
                "REQUESTS_CA_BUNDLE",
                "NODE_EXTRA_CA_CERTS",
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "NO_PROXY",
                "http_proxy",
                "https_proxy",
                "no_proxy",
                "SYSTEMROOT",
                "PATHEXT",
                "COMSPEC",
            ] {
                if let Ok(val) = std::env::var(key) {
                    cmd.env(key, val);
                }
            }
            for (k, v) in env {
                cmd.env(k, v);
            }
            // Pin sandbox directories LAST so neither derived host_env (e.g. XDG_*) nor caller env
            // can escape the isolated workspace/triage sandbox.
            for dir_key in ["HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME"] {
                cmd.env(dir_key, workspace_dir);
            }
            let tmp_env_dir = env
                .get("TASKFLOW_TMP_DIR")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| workspace_dir.to_path_buf());
            for tmp_key in ["TMPDIR", "TEMP", "TMP"] {
                cmd.env(tmp_key, &tmp_env_dir);
            }
        } else {
            for key in [
                "TASKFLOW_DATA_DIR",
                "TASKFLOW_DATA_LAYOUT",
                "TASKFLOW_DATA_REPOS_FILE",
                "TASKFLOW_DATA_REPO_URL",
                "TASKFLOW_DATA_BRANCH",
                "TASKFLOW_RESOURCES_FILE",
                "TASKFLOW_SSH_CONFIG",
            ] {
                if !env.contains_key(key) {
                    cmd.env_remove(key);
                }
            }
            for key in WORKORCH_LLM_PROVIDER_ENV_KEYS {
                if !env.keys().any(|k| k.eq_ignore_ascii_case(key)) {
                    cmd.env_remove(key);
                }
            }
            for (host_k, _) in std::env::vars_os() {
                if let Some(host_k_str) = host_k.to_str()
                    && WORKORCH_LLM_PROVIDER_ENV_KEYS
                        .iter()
                        .any(|rm| host_k_str.eq_ignore_ascii_case(rm))
                    && !env.keys().any(|k| k.eq_ignore_ascii_case(host_k_str))
                {
                    cmd.env_remove(&host_k);
                }
            }
            for (k, v) in env {
                cmd.env(k, v);
            }
        }
        #[cfg(unix)]
        cmd.process_group(0);
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }

        let mut child = cmd.spawn().map_err(|e| {
            TaskFlowError::Internal(format!("spawn ACP command '{command}' failed: {e}"))
        })?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| TaskFlowError::Internal("ACP child missing stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| TaskFlowError::Internal("ACP child missing stdout".into()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| TaskFlowError::Internal("ACP child missing stderr".into()))?;

        let started_at = Instant::now();
        let last_activity_ms = Arc::new(AtomicU64::new(0));
        let waiting_permissions = Arc::new(AtomicUsize::new(0));
        let unhealthy = Arc::new(AtomicBool::new(false));
        let (writer_tx, mut writer_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let bridge: BridgeSlot = Arc::new(RwLock::new(None));
        let terminals: TerminalMap = Arc::new(Mutex::new(HashMap::new()));
        let redactor: SharedRedactor = Arc::new(std::sync::RwLock::new(Arc::new(
            crate::runtime_resources::SecretRedactor::empty(),
        )));
        let recent_stderr: Arc<std::sync::Mutex<VecDeque<(String, bool)>>> =
            Arc::new(std::sync::Mutex::new(VecDeque::new()));

        let writer_activity = last_activity_ms.clone();
        let writer_task = tokio::spawn(async move {
            let mut stdin = stdin;
            while let Some(line) = writer_rx.recv().await {
                touch_activity(started_at, &writer_activity);
                if stdin.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                if stdin.write_all(b"\n").await.is_err() {
                    break;
                }
                let _ = stdin.flush().await;
            }
        });

        let stderr_bridge = bridge.clone();
        let stderr_activity = last_activity_ms.clone();
        let stderr_ring = recent_stderr.clone();
        let stderr_task = tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                touch_activity(started_at, &stderr_activity);
                let trimmed = line.trim();
                if !trimmed.is_empty()
                    && let Ok(mut g) = stderr_ring.lock()
                {
                    if g.len() >= 16 {
                        g.pop_front();
                    }
                    let mut iter = trimmed.chars();
                    let buffered: String = iter.by_ref().take(4096).collect();
                    let was_truncated = iter.next().is_some();
                    g.push_back((buffered, was_truncated));
                }
                if let Some(ref b) = *stderr_bridge.read().await {
                    let _ = b.stderr_tx.send(line);
                }
            }
        });

        let reader_pending = pending.clone();
        let reader_bridge = bridge.clone();
        let reader_writer = writer_tx.clone();
        let reader_ws_dir = workspace_dir.to_path_buf();
        let reader_env = env.clone();
        let reader_trusted_env = trusted_toolchain_env;
        let reader_terms = terminals.clone();
        let reader_redactor = redactor.clone();
        let reader_activity = last_activity_ms.clone();
        let reader_wait_perms = waiting_permissions.clone();

        let reader_task = tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                touch_activity(started_at, &reader_activity);
                let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                    if let Some(ref b) = *reader_bridge.read().await {
                        let _ = b.stderr_tx.send(format!("[acp non-json] {trimmed}"));
                    }
                    continue;
                };

                let method = msg.get("method").and_then(|v| v.as_str());
                let id_val = msg.get("id").cloned();

                match (method, id_val) {
                    (None, Some(id)) => {
                        if let Some(num_id) = id.as_u64() {
                            if let Some(tx) = reader_pending.lock().await.remove(&num_id) {
                                if let Some(err) = msg.get("error") {
                                    let _ = tx.send(Err(err.clone()));
                                } else {
                                    let res = msg.get("result").cloned().unwrap_or(Value::Null);
                                    let _ = tx.send(Ok(res));
                                }
                            }
                        }
                    }
                    (Some(m), None) => {
                        if m == "session/update" {
                            if let Some(params) = msg.get("params") {
                                if let Some(ev) = parse_session_update(params) {
                                    if let Some(ref b) = *reader_bridge.read().await {
                                        let _ = b.event_tx.send(ev);
                                    }
                                }
                            }
                        }
                    }
                    (Some(m), Some(req_id)) => {
                        let m_owned = m.to_string();
                        let params = msg.get("params").cloned().unwrap_or(Value::Null);
                        let b_slot = reader_bridge.clone();
                        let w_tx = reader_writer.clone();
                        let ws_dir = reader_ws_dir.clone();
                        let env_map = reader_env.clone();
                        let trusted_env = reader_trusted_env.clone();
                        let terms = reader_terms.clone();
                        let red = reader_redactor.clone();
                        let perm_guard = if m_owned == "session/request_permission" {
                            reader_wait_perms.fetch_add(1, Ordering::AcqRel);
                            Some(PermissionWaitGuard {
                                counter: reader_wait_perms.clone(),
                                started_at,
                                last_activity_ms: reader_activity.clone(),
                            })
                        } else {
                            None
                        };
                        tokio::spawn(async move {
                            let _perm_guard = perm_guard;
                            let reply = if sandboxed {
                                Err((
                                    -32001,
                                    "tool, filesystem, terminal and permission operations are disabled in triage sandbox".to_string(),
                                ))
                            } else {
                                handle_server_request_with_mode(
                                    &m_owned,
                                    &params,
                                    &ws_dir,
                                    &env_map,
                                    &trusted_env,
                                    &b_slot,
                                    &terms,
                                    &red,
                                    read_only,
                                )
                                .await
                            };
                            let resp_json = match reply {
                                Ok(result) => json!({
                                    "jsonrpc": "2.0",
                                    "id": req_id,
                                    "result": result,
                                }),
                                Err((code, message)) => json!({
                                    "jsonrpc": "2.0",
                                    "id": req_id,
                                    "error": { "code": code, "message": message },
                                }),
                            };
                            if let Ok(text) = serde_json::to_string(&resp_json) {
                                let _ = w_tx.send(text);
                            }
                        });
                    }
                    _ => {}
                }
            }

            // Fail any in-flight RPC calls cleanly when stdout reaches EOF.
            let mut pend = reader_pending.lock().await;
            for (_, tx) in pend.drain() {
                let _ = tx.send(Err(json!({
                    "code": -32000,
                    "message": "ACP server process exited unexpectedly"
                })));
            }
        });

        Ok(Self {
            command: command.to_string(),
            workspace_dir: workspace_dir.to_path_buf(),
            sandboxed,
            read_only,
            started_at,
            last_activity_ms,
            waiting_permissions,
            unhealthy,
            close_session_supported: AtomicBool::new(false),
            writer_tx,
            next_id: AtomicU64::new(1),
            pending,
            bridge,
            terminals,
            redactor,
            recent_stderr,
            child: Arc::new(Mutex::new(Some(child))),
            reader_task,
            stderr_task,
            writer_task,
        })
    }

    pub fn set_redactor(&self, redactor: Arc<crate::runtime_resources::SecretRedactor>) {
        if let Ok(mut g) = self.redactor.write() {
            *g = redactor;
        }
    }

    pub async fn set_turn_bridge(&self, active: Option<Arc<ActiveTurnBridge>>) {
        *self.bridge.write().await = active;
    }

    pub fn mark_unhealthy(&self) {
        self.unhealthy.store(true, Ordering::Release);
    }

    pub fn is_unhealthy(&self) -> bool {
        self.unhealthy.load(Ordering::Acquire)
    }

    pub async fn is_alive(&self) -> bool {
        if self.is_unhealthy() {
            return false;
        }
        let mut guard = self.child.lock().await;
        match guard.as_mut() {
            Some(c) => matches!(c.try_wait(), Ok(None)),
            None => false,
        }
    }

    pub fn pid(&self) -> Option<u32> {
        self.child
            .try_lock()
            .ok()
            .and_then(|g| g.as_ref().and_then(|c| c.id()))
    }

    fn format_redacted_stderr_tail(&self) -> String {
        let entries: Vec<(String, bool)> = {
            let Ok(g) = self.recent_stderr.lock() else {
                return String::new();
            };
            if g.is_empty() {
                return String::new();
            }
            g.iter().rev().take(8).rev().cloned().collect()
        };
        let redactor = self.redactor.read().unwrap().clone();
        let joined = entries
            .into_iter()
            .map(|(raw, was_truncated)| {
                let first_pass = redactor.redact_truncated_str(&raw, was_truncated);
                let url_masked = redact_url_embedded_credentials(&first_pass);
                url_masked.chars().take(256).collect::<String>()
            })
            .collect::<Vec<_>>()
            .join(" | ");
        let clipped: String = joined.chars().take(600).collect();
        if clipped.trim().is_empty() {
            String::new()
        } else {
            format!("; stderr: {clipped}")
        }
    }

    pub(crate) fn redacted_stderr_tail(&self) -> String {
        self.format_redacted_stderr_tail()
    }

    async fn call(&self, method: &str, params: Value, timeout: Duration) -> TaskFlowResult<Value> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);

        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let text = serde_json::to_string(&payload)
            .map_err(|e| TaskFlowError::Internal(format!("encode ACP request '{method}': {e}")))?;
        if self.writer_tx.send(text).is_err() {
            self.pending.lock().await.remove(&id);
            let tail = self.format_redacted_stderr_tail();
            return Err(TaskFlowError::Internal(format!(
                "ACP process '{}' closed stdin before '{method}'{tail}",
                self.command
            )));
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(res))) => Ok(res),
            Ok(Ok(Err(err_val))) => {
                let code_opt = err_val.get("code").and_then(|v| v.as_i64());
                let raw_msg = err_val
                    .get("message")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    .unwrap_or_else(|| err_val.to_string());
                let msg = redact_url_embedded_credentials(
                    &self.redactor.read().unwrap().redact_str(&raw_msg),
                );
                if code_opt == Some(-32601) && !msg.contains("-32601") {
                    Err(TaskFlowError::Internal(format!(
                        "ACP '{method}' error (-32601): {msg}"
                    )))
                } else {
                    Err(TaskFlowError::Internal(format!(
                        "ACP '{method}' error: {msg}"
                    )))
                }
            }
            Ok(Err(_)) => {
                let tail = self.format_redacted_stderr_tail();
                Err(TaskFlowError::Internal(format!(
                    "ACP '{method}' cancelled unexpectedly{tail}"
                )))
            }
            Err(_) => {
                self.pending.lock().await.remove(&id);
                let tail = self.format_redacted_stderr_tail();
                Err(TaskFlowError::Internal(format!(
                    "ACP '{method}' timed out after {}s{tail}",
                    timeout.as_secs()
                )))
            }
        }
    }

    fn notify(&self, method: &str, params: Value) -> TaskFlowResult<()> {
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        let text = serde_json::to_string(&payload)
            .map_err(|e| TaskFlowError::Internal(format!("encode ACP notify '{method}': {e}")))?;
        self.writer_tx.send(text).map_err(|_| {
            TaskFlowError::Internal(format!(
                "ACP '{}' stdin closed for '{method}'",
                self.command
            ))
        })
    }

    pub async fn initialize(&self) -> TaskFlowResult<AcpServerInitInfo> {
        let caps = if self.sandboxed {
            json!({
                "fs": {
                    "readTextFile": false,
                    "writeTextFile": false
                },
                "terminal": false
            })
        } else if self.read_only {
            json!({
                "fs": {
                    "readTextFile": true,
                    "writeTextFile": false
                },
                "terminal": false
            })
        } else {
            json!({
                "fs": {
                    "readTextFile": true,
                    "writeTextFile": true
                },
                "terminal": true
            })
        };
        let params = json!({
            "protocolVersion": 1,
            "clientCapabilities": caps,
            "clientInfo": {
                "name": "taskflow-agent",
                "version": env!("CARGO_PKG_VERSION")
            }
        });
        let res = self
            .call("initialize", params, Duration::from_secs(15))
            .await?;
        let info = parse_init_info(&res);
        self.close_session_supported
            .store(info.close_session, Ordering::Release);
        Ok(info)
    }

    pub async fn session_new(&self) -> TaskFlowResult<String> {
        self.session_new_detailed().await.map(|r| r.session_id)
    }

    pub async fn session_new_with_modes(&self) -> TaskFlowResult<(String, Vec<String>)> {
        let r = self.session_new_detailed().await?;
        Ok((r.session_id, r.available_modes))
    }

    pub async fn session_new_detailed(&self) -> TaskFlowResult<AcpSessionOpenResult> {
        self.session_new_detailed_with_meta(None).await
    }

    pub async fn session_new_detailed_with_meta(
        &self,
        meta: Option<Value>,
    ) -> TaskFlowResult<AcpSessionOpenResult> {
        let mut params = json!({
            "cwd": self.workspace_dir.to_string_lossy().to_string(),
            "mcpServers": [],
        });
        if let Some(Value::Object(meta_map)) = meta
            && !meta_map.is_empty()
            && let Some(obj) = params.as_object_mut()
        {
            obj.insert("_meta".to_string(), Value::Object(meta_map));
        }
        let res = self
            .call("session/new", params, Duration::from_secs(45))
            .await?;
        let sid = extract_session_id(&res).ok_or_else(|| {
            let safe_res = self.redactor.read().unwrap().redact_str(&res.to_string());
            TaskFlowError::Internal(format!("ACP session/new missing sessionId in {safe_res}"))
        })?;
        let available_modes = extract_available_modes(&res);
        let runtime_meta = extract_session_runtime_meta(&res);
        Ok(AcpSessionOpenResult {
            session_id: sid,
            available_modes,
            runtime_meta,
        })
    }

    pub async fn session_resume_or_load_detailed(
        &self,
        acp_session_id: &str,
        prefer_resume: bool,
        allow_load: bool,
    ) -> TaskFlowResult<AcpSessionOpenResult> {
        self.session_resume_or_load_detailed_with_meta(
            acp_session_id,
            prefer_resume,
            allow_load,
            None,
        )
        .await
    }

    pub async fn session_resume_or_load_detailed_with_meta(
        &self,
        acp_session_id: &str,
        prefer_resume: bool,
        allow_load: bool,
        meta: Option<Value>,
    ) -> TaskFlowResult<AcpSessionOpenResult> {
        let mut params = json!({
            "sessionId": acp_session_id,
            "cwd": self.workspace_dir.to_string_lossy().to_string(),
            "mcpServers": [],
        });
        if let Some(Value::Object(meta_map)) = meta
            && !meta_map.is_empty()
            && let Some(obj) = params.as_object_mut()
        {
            obj.insert("_meta".to_string(), Value::Object(meta_map));
        }
        let mut resume_err: Option<(TaskFlowError, String)> = None;
        if prefer_resume {
            match self
                .call("session/resume", params.clone(), Duration::from_secs(20))
                .await
            {
                Ok(res) => {
                    return Ok(AcpSessionOpenResult {
                        session_id: acp_session_id.to_string(),
                        available_modes: extract_available_modes(&res),
                        runtime_meta: extract_session_runtime_meta(&res),
                    });
                }
                Err(err) => {
                    let error_class = classify_acp_session_resume_error(&err);
                    let safe_err = self.redactor.read().unwrap().redact_str(&err.to_string());
                    tracing::warn!(
                        acp_session_id = %acp_session_id,
                        error_class,
                        will_try_load = allow_load,
                        error = %safe_err,
                        "ACP session/resume failed"
                    );
                    resume_err = Some((err, safe_err));
                }
            }
        }
        if allow_load {
            match self
                .call("session/load", params, Duration::from_secs(20))
                .await
            {
                Ok(res) => {
                    return Ok(AcpSessionOpenResult {
                        session_id: acp_session_id.to_string(),
                        available_modes: extract_available_modes(&res),
                        runtime_meta: extract_session_runtime_meta(&res),
                    });
                }
                Err(load_err) => {
                    let error_class = classify_acp_session_resume_error(&load_err);
                    let safe_load_err = self
                        .redactor
                        .read()
                        .unwrap()
                        .redact_str(&load_err.to_string());
                    tracing::warn!(
                        acp_session_id = %acp_session_id,
                        error_class,
                        error = %safe_load_err,
                        resume_error = ?resume_err.as_ref().map(|(_, s)| s.as_str()),
                        "ACP session/load failed"
                    );
                    return Err(load_err);
                }
            }
        }
        if let Some((err, _)) = resume_err {
            return Err(err);
        }
        Err(TaskFlowError::Internal(
            "ACP server does not support session resume/load".into(),
        ))
    }

    pub async fn session_set_mode(
        &self,
        acp_session_id: &str,
        mode_id: &str,
    ) -> TaskFlowResult<()> {
        let params = json!({
            "sessionId": acp_session_id,
            "modeId": mode_id,
        });
        self.call("session/set_mode", params, Duration::from_secs(10))
            .await?;
        Ok(())
    }

    pub async fn session_set_config_option(
        &self,
        acp_session_id: &str,
        config_id: &str,
        value: &str,
    ) -> TaskFlowResult<Value> {
        let params = json!({
            "sessionId": acp_session_id,
            "configId": config_id,
            "value": value,
        });
        self.call("session/set_config_option", params, Duration::from_secs(15))
            .await
    }

    pub async fn session_set_model(
        &self,
        acp_session_id: &str,
        model_id: &str,
    ) -> TaskFlowResult<Value> {
        let params = json!({
            "sessionId": acp_session_id,
            "modelId": model_id,
        });
        self.call("session/set_model", params, Duration::from_secs(15))
            .await
    }

    pub async fn session_prompt(
        &self,
        acp_session_id: &str,
        prompt_text: &str,
    ) -> TaskFlowResult<String> {
        self.session_prompt_blocks(
            acp_session_id,
            vec![json!({
                "type": "text",
                "text": prompt_text
            })],
        )
        .await
    }

    pub async fn session_steer_blocks(
        &self,
        acp_session_id: &str,
        blocks: Vec<Value>,
        timeout: Duration,
    ) -> TaskFlowResult<Value> {
        let params = json!({
            "sessionId": acp_session_id,
            "prompt": blocks,
        });
        touch_activity(self.started_at, &self.last_activity_ms);
        self.call("_session/steering", params, timeout).await
    }

    pub async fn session_prompt_blocks(
        &self,
        acp_session_id: &str,
        blocks: Vec<Value>,
    ) -> TaskFlowResult<String> {
        let cfg = AcpPromptTimeoutConfig::from_env();
        self.session_prompt_blocks_with_timeouts(
            acp_session_id,
            blocks,
            cfg.idle_timeout,
            cfg.max_total_timeout,
            cfg.cancel_grace,
        )
        .await
    }

    pub async fn session_prompt_blocks_with_timeouts(
        &self,
        acp_session_id: &str,
        blocks: Vec<Value>,
        idle_timeout: Duration,
        max_total_timeout: Option<Duration>,
        cancel_grace: Duration,
    ) -> TaskFlowResult<String> {
        self.session_prompt_blocks_with_timeouts_and_signal(
            acp_session_id,
            blocks,
            idle_timeout,
            max_total_timeout,
            cancel_grace,
            None,
        )
        .await
    }

    pub async fn session_prompt_blocks_with_timeouts_and_signal(
        &self,
        acp_session_id: &str,
        blocks: Vec<Value>,
        idle_timeout: Duration,
        max_total_timeout: Option<Duration>,
        cancel_grace: Duration,
        on_enqueued: Option<oneshot::Sender<()>>,
    ) -> TaskFlowResult<String> {
        let params = json!({
            "sessionId": acp_session_id,
            "prompt": blocks,
        });
        touch_activity(self.started_at, &self.last_activity_ms);
        let prompt_started = Instant::now();
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);

        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "session/prompt",
            "params": params,
        });
        let text = serde_json::to_string(&payload).map_err(|e| {
            TaskFlowError::Internal(format!("encode ACP request 'session/prompt': {e}"))
        })?;
        if self.writer_tx.send(text).is_err() {
            self.pending.lock().await.remove(&id);
            drop(on_enqueued);
            return Err(TaskFlowError::Internal(format!(
                "ACP process '{}' closed stdin before 'session/prompt'",
                self.command
            )));
        }
        if let Some(tx) = on_enqueued {
            let _ = tx.send(());
        }

        let poll_step = (idle_timeout / 4).clamp(Duration::from_millis(25), Duration::from_secs(1));
        tokio::pin!(rx);
        let timeout_reason: String;

        loop {
            tokio::select! {
                res = &mut rx => {
                    match res {
                        Ok(Ok(val)) => {
                            return Ok(val
                                .get("stopReason")
                                .or_else(|| val.get("stop_reason"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("end_turn")
                                .to_string());
                        }
                        Ok(Err(err_val)) => {
                            let raw_msg = err_val
                                .get("message")
                                .and_then(|v| v.as_str())
                                .map(str::to_string)
                                .unwrap_or_else(|| err_val.to_string());
                            let msg = redact_url_embedded_credentials(
                                &self.redactor.read().unwrap().redact_str(&raw_msg),
                            );
                            return Err(TaskFlowError::Internal(format!(
                                "ACP 'session/prompt' error: {msg}"
                            )));
                        }
                        Err(_) => {
                            return Err(TaskFlowError::Internal(
                                "ACP 'session/prompt' cancelled unexpectedly".into(),
                            ));
                        }
                    }
                }
                _ = tokio::time::sleep(poll_step) => {
                    if let Some(max_dur) = max_total_timeout
                        && prompt_started.elapsed() >= max_dur
                    {
                        timeout_reason = format!(
                            "ACP 'session/prompt' exceeded max duration of {}s",
                            max_dur.as_secs()
                        );
                        break;
                    }
                    if self.waiting_permissions.load(Ordering::Acquire) == 0 {
                        let now_ms = u64::try_from(self.started_at.elapsed().as_millis())
                            .unwrap_or(u64::MAX);
                        let last_ms = self.last_activity_ms.load(Ordering::Acquire);
                        let idle_ms = now_ms.saturating_sub(last_ms);
                        if Duration::from_millis(idle_ms) >= idle_timeout {
                            timeout_reason = format!(
                                "ACP 'session/prompt' timed out after {}s of inactivity",
                                idle_timeout.as_secs()
                            );
                            break;
                        }
                    }
                }
            }
        }

        self.mark_unhealthy();
        let _ = self.session_cancel(acp_session_id);
        let _ = tokio::time::timeout(cancel_grace, &mut rx).await;
        self.pending.lock().await.remove(&id);
        self.terminate().await;
        Err(TaskFlowError::Internal(timeout_reason))
    }

    pub fn session_cancel(&self, acp_session_id: &str) -> TaskFlowResult<()> {
        self.notify("session/cancel", json!({ "sessionId": acp_session_id }))
    }

    pub async fn session_close(&self, acp_session_id: &str) -> TaskFlowResult<()> {
        self.call(
            "session/close",
            json!({ "sessionId": acp_session_id }),
            Duration::from_secs(3),
        )
        .await
        .map(|_| ())
    }

    pub async fn session_close_if_supported(&self, acp_session_id: &str) {
        if !self.close_session_supported.load(Ordering::Acquire) || !self.is_alive().await {
            return;
        }
        if let Err(err) = self.session_close(acp_session_id).await {
            tracing::debug!(
                acp_session_id = %acp_session_id,
                error = %err,
                "best-effort ACP session/close failed before process termination"
            );
        }
    }

    pub async fn terminate(&self) {
        self.mark_unhealthy();
        self.set_turn_bridge(None).await;
        let term_handles: Vec<Arc<Mutex<ManagedTerminal>>> = {
            let mut guard = self.terminals.lock().await;
            guard.drain().map(|(_, v)| v).collect()
        };
        for th in term_handles {
            let mut tg = th.lock().await;
            let _ = tg.child.kill().await;
        }
        if let Some(mut c) = self.child.lock().await.take() {
            #[cfg(unix)]
            if let Some(pid) = c.id()
                && pid > 1
            {
                let pgid = format!("-{pid}");
                let _ = Command::new("kill")
                    .args(["-s", "KILL", "--", &pgid])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .await;
            }
            let _ = c.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(2), c.wait()).await;
        }
    }
}

/// Runs a quick bounded `initialize` handshake against a candidate ACP command to discover
/// server metadata and capabilities without keeping the process running.
pub async fn probe_acp_server(
    command: &str,
    args: &[String],
    cwd: &Path,
    env: &BTreeMap<String, String>,
) -> Result<AcpServerInitInfo, String> {
    let client = AcpProcessClient::spawn(command, args, cwd, env)
        .await
        .map_err(|e| e.to_string())?;
    let res = tokio::time::timeout(Duration::from_secs(15), client.initialize()).await;
    client.terminate().await;
    match res {
        Ok(Ok(info)) => Ok(info),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("ACP initialize probe timed out".into()),
    }
}

fn extract_session_id(val: &Value) -> Option<String> {
    val.get("sessionId")
        .or_else(|| val.get("session_id"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn extract_available_modes(val: &Value) -> Vec<String> {
    let Some(arr) = val
        .get("modes")
        .and_then(|m| m.get("availableModes").or_else(|| m.get("available_modes")))
        .and_then(|v| v.as_array())
    else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|m| m.get("id").and_then(|v| v.as_str()).map(str::to_string))
        .collect()
}

fn collect_config_option_choices(options: Option<&Value>, out: &mut Vec<AcpConfigOptionChoice>) {
    let Some(arr) = options.and_then(Value::as_array) else {
        return;
    };
    for item in arr {
        if let Some(val) = item
            .get("value")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let name = item
                .get("name")
                .or_else(|| item.get("label"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(val);
            if !out.iter().any(|c| c.value == val) {
                let description = non_empty_str(item.get("description"));
                out.push(AcpConfigOptionChoice {
                    value: val.to_string(),
                    name: name.to_string(),
                    description,
                });
            }
        }
        if let Some(sub) = item.get("options") {
            collect_config_option_choices(Some(sub), out);
        }
    }
}

fn find_config_option_label(options: Option<&Value>, target_val: &str) -> Option<String> {
    let arr = options.and_then(Value::as_array)?;
    for item in arr {
        if let Some(val) = item.get("value").and_then(Value::as_str)
            && val == target_val
        {
            return item
                .get("name")
                .or_else(|| item.get("label"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
        }
        if let Some(sub) = item.get("options")
            && let Some(found) = find_config_option_label(Some(sub), target_val)
        {
            return Some(found);
        }
    }
    None
}

pub(crate) fn redact_url_embedded_credentials(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    while let Some(rel) = input[i..].find("://") {
        let sep_idx = i + rel + 3;
        out.push_str(&input[i..sep_idx]);
        let rest = &input[sep_idx..];
        let auth_end = rest
            .find(|c: char| {
                c.is_whitespace() || matches!(c, '/' | '?' | '#' | '"' | '\'' | '<' | '>' | '`')
            })
            .unwrap_or(rest.len());
        let auth_slice = &rest[..auth_end];
        if let Some(at_pos) = auth_slice.rfind('@') {
            out.push_str("[REDACTED]@");
            i = sep_idx + at_pos + 1;
        } else {
            i = sep_idx;
        }
    }
    out.push_str(&input[i..]);
    out
}

fn non_empty_str(val: Option<&Value>) -> Option<String> {
    val.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn select_config_option<'a>(
    opts: &'a [Value],
    category: &str,
    fallback_ids: &[&str],
) -> Option<&'a Value> {
    opts.iter()
        .find(|o| {
            o.get("category")
                .and_then(Value::as_str)
                .is_some_and(|c| c.eq_ignore_ascii_case(category))
        })
        .or_else(|| {
            opts.iter().find(|o| {
                o.get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| fallback_ids.iter().any(|f| id.eq_ignore_ascii_case(f)))
            })
        })
}

fn normalize_effort_suffix(raw: &str) -> Option<String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "none" | "low" | "medium" | "high" | "xhigh" | "max" => {
            Some(raw.trim().to_ascii_lowercase())
        }
        "extra" => Some("xhigh".to_string()),
        _ => None,
    }
}

fn resolve_known_agy_display_alias(name: &str) -> Option<&'static str> {
    match name.trim().to_ascii_lowercase().as_str() {
        "orchestrator (neon)" => Some("gemini-pro-orchestrator-neon"),
        "orchestrator (carbon)" => Some("gemini-pro-orchestrator"),
        "orchestrator (argon)" => Some("gemini-pro-orchestrator-argon"),
        "gemini 4 neon" => Some("gemini-4-neon"),
        "gemini 4 carbon" => Some("gemini-4-carbon"),
        "gemini 4 hydrogen" => Some("gemini-4-hydrogen"),
        "claude opus 5.5" => Some("claude-opus-5-5"),
        "claude sonnet 5.5" => Some("claude-sonnet-5-5"),
        _ => None,
    }
}

/// Resolves a configured model string (which may be a concrete ACP option `value` or a
/// human-readable display name such as `"Orchestrator (Neon)"` or `"Gemini 4 Neon (High)"` from
/// `agy` `settings.json`) against the session's advertised `available_models` (with static
/// known `agy` display-name alias fallback when `available_models` is empty).
/// Returns `(resolved_model_id, optional_implied_thought_level)`.
pub fn resolve_acp_model_and_thought_hint(
    raw_model: &str,
    available_models: &[AcpConfigOptionChoice],
) -> (String, Option<String>) {
    let trimmed = raw_model.trim();
    if trimmed.is_empty() {
        return (String::new(), None);
    }
    if let Some(found) = available_models
        .iter()
        .find(|c| c.value.eq_ignore_ascii_case(trimmed) || c.name.eq_ignore_ascii_case(trimmed))
    {
        return (found.value.clone(), None);
    }
    if let Some(alias) = resolve_known_agy_display_alias(trimmed) {
        return (alias.to_string(), None);
    }
    if trimmed.ends_with(')')
        && let Some(open_idx) = trimmed.rfind('(')
    {
        let base = trimmed[..open_idx].trim();
        let eff_raw = trimmed[open_idx + 1..trimmed.len() - 1].trim();
        if let Some(mapped_effort) = normalize_effort_suffix(eff_raw)
            && !base.is_empty()
        {
            if let Some(found) = available_models
                .iter()
                .find(|c| c.value.eq_ignore_ascii_case(base) || c.name.eq_ignore_ascii_case(base))
            {
                return (found.value.clone(), Some(mapped_effort));
            }
            if let Some(alias) = resolve_known_agy_display_alias(base) {
                return (alias.to_string(), Some(mapped_effort));
            }
        }
    }
    (trimmed.to_string(), None)
}

fn parse_provider_capabilities(val: &Value) -> Option<AcpProviderCapabilities> {
    let obj = val.as_object()?;
    let bool_field = |keys: &[&str]| -> bool {
        keys.iter()
            .find_map(|k| obj.get(*k).and_then(Value::as_bool))
            .unwrap_or(false)
    };
    let protocol = obj
        .get("protocol")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    let reasoning_effort = obj
        .get("reasoningEffort")
        .or_else(|| obj.get("reasoning_effort"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let safety_check = non_empty_str(obj.get("safetyCheck").or_else(|| obj.get("safety_check")));
    Some(AcpProviderCapabilities {
        protocol,
        configured: bool_field(&["configured"]),
        streaming: bool_field(&["streaming"]),
        tools: bool_field(&["tools"]),
        image_input: bool_field(&["imageInput", "image_input"]),
        thinking_stream: bool_field(&["thinkingStream", "thinking_stream"]),
        reasoning_effort,
        prompt_cache: bool_field(&["promptCache", "prompt_cache"]),
        strict_tools: bool_field(&["strictTools", "strict_tools"]),
        web_search: bool_field(&["webSearch", "web_search"]),
        read_url: bool_field(&["readURL", "read_url"]),
        auto_title: bool_field(&["autoTitle", "auto_title"]),
        safety_check,
    })
}

fn parse_provider_descriptors(val: &Value) -> Vec<AcpProviderDescriptor> {
    let Some(arr) = val.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let Some(name) = non_empty_str(obj.get("name")) else {
            continue;
        };
        let default_model =
            non_empty_str(obj.get("defaultModel").or_else(|| obj.get("default_model")));
        let models = obj
            .get("models")
            .and_then(Value::as_array)
            .map(|m_arr| {
                m_arr
                    .iter()
                    .filter_map(|m| match m {
                        Value::String(s) => {
                            let id = s.trim();
                            (!id.is_empty()).then(|| AcpModelDescriptor {
                                id: id.to_string(),
                                ..Default::default()
                            })
                        }
                        Value::Object(mo) => {
                            let id = non_empty_str(mo.get("id"))?;
                            let cw = mo
                                .get("contextWindow")
                                .or_else(|| mo.get("context_window"))
                                .and_then(Value::as_u64)
                                .and_then(|v| u32::try_from(v).ok())
                                .filter(|&v| v > 0);
                            let mt = mo
                                .get("maxTokens")
                                .or_else(|| mo.get("max_tokens"))
                                .and_then(Value::as_u64)
                                .and_then(|v| u32::try_from(v).ok())
                                .filter(|&v| v > 0);
                            let re = non_empty_str(
                                mo.get("reasoningEffort")
                                    .or_else(|| mo.get("reasoning_effort")),
                            );
                            Some(AcpModelDescriptor {
                                id,
                                context_window: cw,
                                max_tokens: mt,
                                reasoning_effort: re,
                            })
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let capabilities = obj
            .get("capabilities")
            .and_then(parse_provider_capabilities)
            .unwrap_or_default();
        out.push(AcpProviderDescriptor {
            name,
            default_model,
            models,
            capabilities,
        });
    }
    out
}

fn find_descriptor_capabilities(
    descriptors: &[AcpProviderDescriptor],
    provider_id: Option<&str>,
) -> Option<AcpProviderCapabilities> {
    let pid = provider_id?.trim();
    if pid.is_empty() {
        return None;
    }
    descriptors
        .iter()
        .find(|d| d.name.eq_ignore_ascii_case(pid))
        .map(|d| d.capabilities.clone())
}

pub fn extract_session_runtime_meta(val: &Value) -> AcpSessionRuntimeMeta {
    let mut meta = AcpSessionRuntimeMeta::default();

    if let Some(opts) = val
        .get("configOptions")
        .or_else(|| val.get("config_options"))
        .and_then(Value::as_array)
    {
        if let Some(model_opt) = select_config_option(opts, "model", &["model"]) {
            meta.model_config_id = non_empty_str(model_opt.get("id"));
            collect_config_option_choices(model_opt.get("options"), &mut meta.available_models);
            meta.model_id = non_empty_str(
                model_opt
                    .get("currentValue")
                    .or_else(|| model_opt.get("current_value")),
            );
            if let Some(ref cur) = meta.model_id {
                meta.model_name = find_config_option_label(model_opt.get("options"), cur);
            }
        }
        if let Some(tl_opt) = select_config_option(
            opts,
            "thought_level",
            &["thought_level", "reasoning_effort", "effort"],
        ) {
            meta.thought_level_config_id = non_empty_str(tl_opt.get("id"));
            collect_config_option_choices(
                tl_opt.get("options"),
                &mut meta.available_thought_levels,
            );
            meta.thought_level = non_empty_str(
                tl_opt
                    .get("currentValue")
                    .or_else(|| tl_opt.get("current_value")),
            );
            if let Some(ref cur) = meta.thought_level {
                meta.thought_level_name = find_config_option_label(tl_opt.get("options"), cur);
            }
        }
        if let Some(pm_opt) = select_config_option(opts, "permission_mode", &["permission_mode"]) {
            meta.permission_mode_config_id = non_empty_str(pm_opt.get("id"));
            collect_config_option_choices(
                pm_opt.get("options"),
                &mut meta.available_permission_modes,
            );
            meta.current_permission_mode = non_empty_str(
                pm_opt
                    .get("currentValue")
                    .or_else(|| pm_opt.get("current_value")),
            );
        }
        if let Some(prov_opt) = select_config_option(opts, "provider", &["provider"]) {
            meta.provider_config_id = non_empty_str(prov_opt.get("id"));
            collect_config_option_choices(prov_opt.get("options"), &mut meta.available_providers);
            meta.provider_id = non_empty_str(
                prov_opt
                    .get("currentValue")
                    .or_else(|| prov_opt.get("current_value")),
            );
            if let Some(ref cur) = meta.provider_id {
                meta.provider_name = find_config_option_label(prov_opt.get("options"), cur);
            }
        }
    }

    // Legacy ACP fallback: `models: { currentModelId, availableModels: [{ modelId, name }] }`
    if meta.model_id.is_none()
        && let Some(models_obj) = val.get("models").and_then(Value::as_object)
    {
        meta.model_id = non_empty_str(
            models_obj
                .get("currentModelId")
                .or_else(|| models_obj.get("current_model_id")),
        );
        if let Some(avail) = models_obj
            .get("availableModels")
            .or_else(|| models_obj.get("available_models"))
            .and_then(Value::as_array)
        {
            for m in avail {
                let Some(mid) = m
                    .get("modelId")
                    .or_else(|| m.get("model_id"))
                    .or_else(|| m.get("id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                let mname = non_empty_str(m.get("name").or_else(|| m.get("label")));
                if meta.available_models.iter().all(|c| c.value != mid) {
                    meta.available_models.push(AcpConfigOptionChoice {
                        value: mid.to_string(),
                        name: mname.clone().unwrap_or_else(|| mid.to_string()),
                        description: non_empty_str(m.get("description")),
                    });
                }
                if meta.model_id.as_deref() == Some(mid) && meta.model_name.is_none() {
                    meta.model_name = mname;
                }
            }
        }
    }

    if let Some(meta_obj) = val.get("_meta").or_else(|| val.get("meta")) {
        if meta.provider_id.is_none() {
            meta.provider_id = non_empty_str(
                meta_obj
                    .get("activeProvider")
                    .or_else(|| meta_obj.get("active_provider")),
            );
        }
        if meta.model_id.is_none() {
            meta.model_id = non_empty_str(
                meta_obj
                    .get("activeModel")
                    .or_else(|| meta_obj.get("active_model")),
            );
        }
        if let Some(caps_val) = meta_obj.get("capabilities") {
            meta.active_provider_capabilities = parse_provider_capabilities(caps_val);
        }
        if let Some(provs_val) = meta_obj.get("providers") {
            meta.provider_descriptors = parse_provider_descriptors(provs_val);
        }
    }
    if meta.active_provider_capabilities.is_none() {
        meta.active_provider_capabilities =
            find_descriptor_capabilities(&meta.provider_descriptors, meta.provider_id.as_deref());
    }

    meta
}

/// Applies an ACP `config_option_update` payload onto `meta`, returning `true` if any field changed.
pub fn merge_runtime_meta_from_update(meta: &mut AcpSessionRuntimeMeta, payload: &Value) -> bool {
    let before = meta.clone();
    if payload
        .get("configOptions")
        .or_else(|| payload.get("config_options"))
        .and_then(Value::as_array)
        .is_some()
    {
        let fresh = extract_session_runtime_meta(payload);
        let provider_changed =
            fresh.provider_id.is_some() && fresh.provider_id != before.provider_id;
        // Full `configOptions` snapshot replaces both model and thought_level (so switching to a
        // model without thought_level cleanly clears stale thought_level).
        if fresh.model_id.is_some() {
            meta.model_id = fresh.model_id;
            meta.model_name = fresh.model_name;
        }
        if fresh.model_config_id.is_some() {
            meta.model_config_id = fresh.model_config_id;
        }
        if !fresh.available_models.is_empty() {
            meta.available_models = fresh.available_models;
        }
        meta.thought_level = fresh.thought_level;
        meta.thought_level_name = fresh.thought_level_name;
        meta.thought_level_config_id = fresh.thought_level_config_id;
        meta.available_thought_levels = fresh.available_thought_levels;
        if fresh.permission_mode_config_id.is_some() {
            meta.permission_mode_config_id = fresh.permission_mode_config_id;
        }
        if fresh.current_permission_mode.is_some() {
            meta.current_permission_mode = fresh.current_permission_mode;
        }
        if !fresh.available_permission_modes.is_empty() {
            meta.available_permission_modes = fresh.available_permission_modes;
        }
        if fresh.provider_config_id.is_some() {
            meta.provider_config_id = fresh.provider_config_id;
        }
        if fresh.provider_id.is_some() {
            meta.provider_id = fresh.provider_id;
            meta.provider_name = fresh.provider_name;
        }
        if !fresh.available_providers.is_empty() {
            meta.available_providers = fresh.available_providers;
        }
        let descriptors_updated = !fresh.provider_descriptors.is_empty();
        if descriptors_updated {
            meta.provider_descriptors = fresh.provider_descriptors;
        }
        if fresh.active_provider_capabilities.is_some() {
            meta.active_provider_capabilities = fresh.active_provider_capabilities;
        } else if provider_changed || descriptors_updated {
            meta.active_provider_capabilities = find_descriptor_capabilities(
                &meta.provider_descriptors,
                meta.provider_id.as_deref(),
            );
        }
        return *meta != before;
    }

    // Delta-style update fallback: `{ configId/id/category, currentValue/value, name? }`
    let category = payload
        .get("category")
        .and_then(Value::as_str)
        .unwrap_or("");
    let id = payload
        .get("configId")
        .or_else(|| payload.get("config_id"))
        .or_else(|| payload.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let val = non_empty_str(
        payload
            .get("currentValue")
            .or_else(|| payload.get("current_value"))
            .or_else(|| payload.get("value")),
    );
    let label = non_empty_str(payload.get("name").or_else(|| payload.get("label")));

    if category.eq_ignore_ascii_case("model") || id.eq_ignore_ascii_case("model") {
        if val.is_some() {
            meta.model_id = val;
            meta.model_name = label;
        }
    } else if category.eq_ignore_ascii_case("thought_level")
        || id.eq_ignore_ascii_case("thought_level")
        || id.eq_ignore_ascii_case("reasoning_effort")
        || id.eq_ignore_ascii_case("effort")
    {
        meta.thought_level = val;
        meta.thought_level_name = label;
    } else if (category.eq_ignore_ascii_case("permission_mode")
        || id.eq_ignore_ascii_case("permission_mode"))
        && val.is_some()
    {
        meta.current_permission_mode = val;
    } else if (category.eq_ignore_ascii_case("provider") || id.eq_ignore_ascii_case("provider"))
        && val.is_some()
    {
        meta.provider_id = val;
        meta.provider_name = label;
        meta.active_provider_capabilities =
            find_descriptor_capabilities(&meta.provider_descriptors, meta.provider_id.as_deref());
    }

    if let Some(meta_obj) = payload.get("_meta").or_else(|| payload.get("meta")) {
        if let Some(ap) = non_empty_str(
            meta_obj
                .get("activeProvider")
                .or_else(|| meta_obj.get("active_provider")),
        ) {
            meta.provider_id = Some(ap);
        }
        if let Some(am) = non_empty_str(
            meta_obj
                .get("activeModel")
                .or_else(|| meta_obj.get("active_model")),
        ) {
            meta.model_id = Some(am);
        }
        let mut descriptors_updated = false;
        if let Some(provs_val) = meta_obj.get("providers") {
            let descs = parse_provider_descriptors(provs_val);
            if !descs.is_empty() {
                meta.provider_descriptors = descs;
                descriptors_updated = true;
            }
        }
        if let Some(caps_val) = meta_obj.get("capabilities") {
            meta.active_provider_capabilities = parse_provider_capabilities(caps_val);
        } else if meta.provider_id != before.provider_id
            || descriptors_updated
            || meta.active_provider_capabilities.is_none()
        {
            meta.active_provider_capabilities = find_descriptor_capabilities(
                &meta.provider_descriptors,
                meta.provider_id.as_deref(),
            );
        }
    }

    *meta != before
}

fn parse_init_info(val: &Value) -> AcpServerInitInfo {
    let protocol_version = val
        .get("protocolVersion")
        .and_then(|v| v.as_u64())
        .unwrap_or(1);
    let agent_info = val.get("agentInfo");
    let server_name = agent_info
        .and_then(|a| a.get("name"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let server_version = agent_info
        .and_then(|a| a.get("version"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let caps = val.get("agentCapabilities");
    let load_session = caps
        .and_then(|c| c.get("loadSession").or_else(|| c.get("load_session")))
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
        || caps
            .and_then(|c| c.get("sessionCapabilities"))
            .and_then(|sc| sc.get("load"))
            .is_some();
    let resume_session = caps
        .and_then(|c| {
            c.get("sessionCapabilities")
                .or_else(|| c.get("session_capabilities"))
        })
        .and_then(|sc| sc.get("resume"))
        .is_some();
    let close_session = caps
        .and_then(|c| {
            c.get("sessionCapabilities")
                .or_else(|| c.get("session_capabilities"))
        })
        .and_then(|sc| sc.get("close"))
        .is_some_and(|v| !v.is_null() && *v != Value::Bool(false));
    let prompt_caps = caps.and_then(|c| c.get("promptCapabilities"));
    let embedded_context = prompt_caps
        .and_then(|pc| pc.get("embeddedContext"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let prompt_image = prompt_caps
        .and_then(|pc| pc.get("image"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let prompt_audio = prompt_caps
        .and_then(|pc| pc.get("audio"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let steering_supported = caps
        .and_then(|c| c.get("_meta"))
        .and_then(|m| m.get("steering"))
        .and_then(|s| s.get("supported"))
        .and_then(|v| v.as_bool())
        == Some(true)
        || caps
            .and_then(|c| c.get("steering"))
            .and_then(|s| s.get("supported"))
            .and_then(|v| v.as_bool())
            == Some(true);
    let explicit_concurrent = caps
        .and_then(|c| c.get("_meta"))
        .and_then(|m| m.get("concurrentPrompt"))
        .and_then(|v| v.as_bool());
    let meta_antigravity = caps
        .and_then(|c| c.get("_meta"))
        .and_then(|m| m.get("antigravity"))
        .is_some_and(|v| v.is_object() || v.as_bool() == Some(true));
    let concurrent_prompt_supported = explicit_concurrent.unwrap_or_else(|| {
        meta_antigravity
            || server_name
                .as_deref()
                .is_some_and(|n| n.to_ascii_lowercase().contains("antigravity"))
    });
    let mid_turn_append = if steering_supported {
        AcpMidTurnAppendMode::SteeringExtension
    } else if concurrent_prompt_supported {
        AcpMidTurnAppendMode::ConcurrentPrompt
    } else {
        AcpMidTurnAppendMode::Unsupported
    };

    let caps_meta = caps.and_then(|c| c.get("_meta"));
    let provider_injection_supported = caps_meta
        .and_then(|m| {
            m.get("providerInjection")
                .or_else(|| m.get("provider_injection"))
        })
        .and_then(|p| p.get("supported"))
        .and_then(|v| v.as_bool())
        == Some(true);
    let default_provider = caps_meta.and_then(|m| {
        non_empty_str(
            m.get("defaultProvider")
                .or_else(|| m.get("default_provider")),
        )
    });
    let providers = caps_meta
        .and_then(|m| m.get("providers"))
        .map(parse_provider_descriptors)
        .unwrap_or_default();

    AcpServerInitInfo {
        protocol_version,
        server_name,
        server_version,
        load_session,
        resume_session,
        close_session,
        embedded_context,
        prompt_image,
        prompt_audio,
        mid_turn_append,
        provider_injection_supported,
        default_provider,
        providers,
    }
}

fn parse_session_update(params: &Value) -> Option<AcpNotificationEvent> {
    let update = params.get("update").unwrap_or(params);
    let tag = update
        .get("sessionUpdate")
        .or_else(|| update.get("type"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let kind = match tag {
        "agent_thought_chunk" | "thought" => SessionUpdateKind::AgentThoughtChunk,
        "tool_call" => SessionUpdateKind::ToolCall,
        "tool_call_update" => SessionUpdateKind::ToolCallUpdate,
        "plan" => SessionUpdateKind::Plan,
        "config_option_update" => SessionUpdateKind::ConfigOptionUpdate,
        "current_mode_update"
        | "available_commands_update"
        | "session_info_update"
        | "usage_update" => return None,
        "agent_message_chunk" | "message" | "" => SessionUpdateKind::AgentMessageChunk,
        _ => {
            if update.get("content").is_none() && update.get("text").is_none() {
                return None;
            }
            SessionUpdateKind::AgentMessageChunk
        }
    };
    Some(AcpNotificationEvent {
        kind,
        payload: update.clone(),
    })
}

const MAX_ACP_READ_FILE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_MANAGED_TERMINALS: usize = 32;
pub(crate) const WORKORCH_LLM_PROVIDER_ENV_KEYS: &[&str] = &[
    "WORKORCH_API_KEY",
    "WORKORCH_PROVIDERS_JSON",
    "WORKORCH_PROVIDER",
    "WORKORCH_BASE_URL",
    "WORKORCH_MODEL",
    "WORKORCH_MODELS",
    "WORKORCH_REASONING_EFFORT",
    "WORKORCH_CONTEXT_WINDOW",
    "WORKORCH_MAX_TOKENS",
];
pub(crate) const TERMINAL_STRIPPED_LLM_API_KEYS: &[&str] = &[
    "WORKORCH_API_KEY",
    "WORKORCH_PROVIDERS_JSON",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "DEEPSEEK_API_KEY",
    "GEMINI_API_KEY",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AcpPathRoot {
    Workspace,
    Data,
    Tmp,
}

const TRUSTED_TOOLCHAIN_ENV_KEYS: &[&str] = &[
    "CARGO_HOME",
    "RUSTUP_HOME",
    "GOMODCACHE",
    "GOPATH",
    "GOROOT",
    "HOME",
    "USERPROFILE",
];

#[derive(Debug, Clone)]
pub struct TrustedToolchainEnv {
    vars: BTreeMap<String, String>,
    allow_process_env_fallback: bool,
}

impl TrustedToolchainEnv {
    pub fn from_process_env() -> Self {
        Self {
            vars: BTreeMap::new(),
            allow_process_env_fallback: true,
        }
    }

    pub fn from_host_env_snapshot(snap: &crate::host_env::HostEnvSnapshot) -> Self {
        let mut vars = BTreeMap::new();
        for (k, v) in &snap.inherited_vars {
            let upper = k.to_ascii_uppercase();
            if TRUSTED_TOOLCHAIN_ENV_KEYS.contains(&upper.as_str()) {
                vars.insert(upper, v.trim().to_string());
            }
        }
        Self {
            vars,
            allow_process_env_fallback: true,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test(vars: BTreeMap<String, String>) -> Self {
        let normalized = vars
            .into_iter()
            .filter_map(|(k, v)| {
                let upper = k.to_ascii_uppercase();
                TRUSTED_TOOLCHAIN_ENV_KEYS
                    .contains(&upper.as_str())
                    .then_some((upper, v.trim().to_string()))
            })
            .collect();
        Self {
            vars: normalized,
            allow_process_env_fallback: false,
        }
    }

    fn get(&self, key: &str) -> Option<String> {
        let upper = key.to_ascii_uppercase();
        if let Some(val) = self.vars.get(&upper) {
            let trimmed = val.trim();
            return (!trimmed.is_empty()).then(|| trimmed.to_string());
        }
        if self.allow_process_env_fallback {
            return std::env::var(key)
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
        }
        None
    }
}

fn is_shell_expanded_external_path(trimmed: &str) -> bool {
    if trimmed == "~" || trimmed.starts_with("~/") || trimmed.starts_with("~\\") {
        return true;
    }
    if let Some(rest) = trimmed.strip_prefix('~') {
        let bytes = rest.as_bytes();
        if let Some(&first) = bytes.first()
            && (first.is_ascii_alphabetic() || first == b'_')
        {
            let mut idx = 1;
            while idx < bytes.len()
                && (bytes[idx].is_ascii_alphanumeric() || matches!(bytes[idx], b'_' | b'.' | b'-'))
            {
                idx += 1;
            }
            if idx == bytes.len() || matches!(bytes[idx], b'/' | b'\\') {
                return true;
            }
        }
    }
    if trimmed.starts_with("${") {
        return true;
    }
    if let Some(rest) = trimmed.strip_prefix('$') {
        let bytes = rest.as_bytes();
        if let Some(&first) = bytes.first()
            && (first.is_ascii_alphabetic() || first == b'_')
        {
            let mut idx = 1;
            while idx < bytes.len() && (bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'_') {
                idx += 1;
            }
            if idx == bytes.len() || matches!(bytes[idx], b'/' | b'\\') {
                return true;
            }
        }
    }
    if let Some(rest) = trimmed.strip_prefix('%') {
        let bytes = rest.as_bytes();
        if let Some(&first) = bytes.first()
            && (first.is_ascii_alphabetic() || first == b'_')
        {
            let mut idx = 1;
            while idx < bytes.len() && (bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'_') {
                idx += 1;
            }
            if idx < bytes.len()
                && bytes[idx] == b'%'
                && (idx + 1 == bytes.len() || matches!(bytes[idx + 1], b'/' | b'\\'))
            {
                return true;
            }
        }
    }
    false
}

fn expand_acp_dir_var<'a>(
    trimmed: &'a str,
    ws_dir: &Path,
    ws_env: &BTreeMap<String, String>,
) -> TaskFlowResult<std::borrow::Cow<'a, str>> {
    for var_name in [
        "TASKFLOW_WORKSPACE_DIR",
        "TASKFLOW_DATA_DIR",
        "TASKFLOW_TMP_DIR",
    ] {
        let braced = format!("${{{var_name}}}");
        let bare = format!("${var_name}");
        let rest_opt = trimmed
            .strip_prefix(&braced)
            .or_else(|| trimmed.strip_prefix(&bare));
        if let Some(rest) = rest_opt
            && (rest.is_empty() || rest.starts_with('/') || rest.starts_with('\\'))
        {
            let owned_ws;
            let dir_str = if var_name == "TASKFLOW_WORKSPACE_DIR" {
                owned_ws = ws_dir.to_string_lossy().to_string();
                owned_ws.as_str()
            } else {
                ws_env
                    .get(var_name)
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!("{var_name} is not configured"))
                    })?
            };
            let joined = if rest.is_empty() {
                dir_str.to_string()
            } else {
                format!("{}{}", dir_str.trim_end_matches(['/', '\\']), rest)
            };
            return Ok(std::borrow::Cow::Owned(joined));
        }
    }
    Ok(std::borrow::Cow::Borrowed(trimmed))
}

fn join_expanded_dir_prefix(dir_str: &str, rest: &str) -> Option<String> {
    let base = dir_str.trim();
    if base.is_empty() {
        return None;
    }
    let joined = if rest.is_empty() {
        base.to_string()
    } else {
        format!("{}{}", base.trim_end_matches(['/', '\\']), rest)
    };
    Path::new(&joined).is_absolute().then_some(joined)
}

fn expand_readonly_toolchain_path_var<'a>(
    trimmed: &'a str,
    trusted_env: &TrustedToolchainEnv,
) -> Option<std::borrow::Cow<'a, str>> {
    if trimmed == "~" || trimmed.starts_with("~/") || trimmed.starts_with("~\\") {
        let home = trusted_env
            .get("HOME")
            .or_else(|| trusted_env.get("USERPROFILE"))?;
        let rest = &trimmed[1..];
        return join_expanded_dir_prefix(&home, rest).map(std::borrow::Cow::Owned);
    }
    for var_name in [
        "CARGO_HOME",
        "RUSTUP_HOME",
        "GOMODCACHE",
        "GOPATH",
        "GOROOT",
        "HOME",
        "USERPROFILE",
    ] {
        let braced = format!("${{{var_name}}}");
        let bare = format!("${var_name}");
        let rest_opt = trimmed
            .strip_prefix(&braced)
            .or_else(|| trimmed.strip_prefix(&bare));
        if let Some(rest) = rest_opt
            && (rest.is_empty() || rest.starts_with('/') || rest.starts_with('\\'))
        {
            let raw_val = trusted_env.get(var_name)?;
            let dir_str = if var_name == "GOPATH" {
                std::env::split_paths(&raw_val)
                    .find(|p| !p.as_os_str().is_empty())?
                    .to_string_lossy()
                    .to_string()
            } else {
                raw_val
            };
            return join_expanded_dir_prefix(&dir_str, rest).map(std::borrow::Cow::Owned);
        }
    }
    Path::new(trimmed)
        .is_absolute()
        .then_some(std::borrow::Cow::Borrowed(trimmed))
}

fn is_valid_bare_gomodcache_root(canon_root: &Path) -> bool {
    if canon_root.join("cache").join("download").is_dir() {
        return true;
    }
    canon_root
        .file_name()
        .and_then(|s| s.to_str())
        .is_some_and(|s| s.eq_ignore_ascii_case("mod"))
        && canon_root
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .is_some_and(|s| s.eq_ignore_ascii_case("pkg"))
}

fn has_sensitive_or_system_root(canon_root: &Path) -> bool {
    if canon_root.parent().is_none() {
        return true;
    }
    const BLOCKED_COMPONENTS: &[&str] = &[
        ".taskflow",
        ".ssh",
        ".gnupg",
        ".aws",
        ".kube",
        ".docker",
        ".git",
        ".workdata",
        ".scratch",
    ];
    for comp in canon_root.components() {
        if let std::path::Component::Normal(name) = comp
            && let Some(s) = name.to_str()
            && BLOCKED_COMPONENTS.iter().any(|b| s.eq_ignore_ascii_case(b))
        {
            return true;
        }
    }
    #[cfg(unix)]
    {
        for prefix in ["/etc", "/proc", "/sys", "/dev", "/boot", "/run", "/var/run"] {
            if canon_root.starts_with(prefix) {
                return true;
            }
        }
        for exact in [
            "/usr",
            "/var",
            "/opt",
            "/home",
            "/Users",
            "/tmp",
            "/private/tmp",
            "/private/var",
            "/root",
        ] {
            if canon_root == Path::new(exact) {
                return true;
            }
        }
    }
    #[cfg(windows)]
    {
        if let Ok(sysroot) = std::env::var("SYSTEMROOT") {
            let trimmed = sysroot.trim();
            if !trimmed.is_empty() && canon_root.starts_with(Path::new(trimmed)) {
                return true;
            }
        }
        if canon_root.starts_with(Path::new(r"C:\Windows")) {
            return true;
        }
    }
    false
}

fn collect_readonly_toolchain_cache_roots(
    ws_dir: &Path,
    ws_env: &BTreeMap<String, String>,
    trusted_env: &TrustedToolchainEnv,
) -> Vec<PathBuf> {
    let mut candidates: Vec<(PathBuf, bool)> = Vec::new();
    if let Some(cargo_home) = trusted_env.get("CARGO_HOME") {
        let base = PathBuf::from(cargo_home);
        candidates.push((base.join("registry").join("src"), false));
        candidates.push((base.join("git").join("checkouts"), false));
    }
    if let Some(rustup_home) = trusted_env.get("RUSTUP_HOME") {
        candidates.push((PathBuf::from(rustup_home).join("toolchains"), false));
    }
    if let Some(gomodcache) = trusted_env.get("GOMODCACHE") {
        candidates.push((PathBuf::from(gomodcache), true));
    }
    if let Some(gopath) = trusted_env.get("GOPATH") {
        for entry in std::env::split_paths(&gopath) {
            if !entry.as_os_str().is_empty() {
                candidates.push((entry.join("pkg").join("mod"), false));
            }
        }
    }
    if let Some(goroot) = trusted_env.get("GOROOT") {
        candidates.push((PathBuf::from(goroot).join("src"), false));
    }

    let mut homes: Vec<String> = Vec::new();
    for home_key in ["HOME", "USERPROFILE"] {
        if let Some(h) = trusted_env.get(home_key)
            && !homes.iter().any(|existing| existing == &h)
        {
            homes.push(h);
        }
    }
    for home in &homes {
        let h = PathBuf::from(home);
        candidates.push((h.join(".cargo").join("registry").join("src"), false));
        candidates.push((h.join(".cargo").join("git").join("checkouts"), false));
        candidates.push((h.join(".rustup").join("toolchains"), false));
        candidates.push((h.join("go").join("pkg").join("mod"), false));
    }
    #[cfg(unix)]
    candidates.push((PathBuf::from("/usr/local/go/src"), false));

    let push_canon = |dst: &mut Vec<PathBuf>, raw: &Path| {
        if let Ok(canon) = std::fs::canonicalize(raw) {
            let clean = crate::runtime_resources::strip_win_verbatim(&canon);
            if !dst.iter().any(|existing| existing == &clean) {
                dst.push(clean);
            }
        }
    };

    // Always include real process HOME/USERPROFILE as protected ancestors even in isolated tests.
    let mut protected_ancestors: Vec<PathBuf> = Vec::new();
    for home_key in ["HOME", "USERPROFILE"] {
        if let Ok(real_home) = std::env::var(home_key) {
            let trimmed = real_home.trim();
            if !trimmed.is_empty() {
                push_canon(&mut protected_ancestors, Path::new(trimmed));
            }
        }
    }
    for h in &homes {
        push_canon(&mut protected_ancestors, Path::new(h));
    }

    // Bidirectionally block overlap with workspace/data/tmp dirs and cross-workspace pools.
    let mut no_overlap_dirs: Vec<PathBuf> = Vec::new();
    push_canon(&mut no_overlap_dirs, ws_dir);
    if let Some(ws_parent) = ws_dir.parent()
        && ws_parent
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|s| s.eq_ignore_ascii_case("workspaces"))
    {
        push_canon(&mut no_overlap_dirs, ws_parent);
        if let Some(agent_root) = ws_parent.parent() {
            for sibling in [".workdata", ".scratch"] {
                let sib_path = agent_root.join(sibling);
                if sib_path.exists() {
                    push_canon(&mut no_overlap_dirs, &sib_path);
                }
            }
        }
    }
    if let Some(data_dir_str) = ws_env
        .get("TASKFLOW_DATA_DIR")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let data_dir = Path::new(data_dir_str);
        push_canon(&mut no_overlap_dirs, data_dir);
        if let Some(data_parent) = data_dir.parent()
            && data_parent
                .file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|s| {
                    s.eq_ignore_ascii_case(".workdata") || s.eq_ignore_ascii_case("data_pool")
                })
        {
            push_canon(&mut no_overlap_dirs, data_parent);
        }
    }
    if let Some(tmp_dir_str) = ws_env
        .get("TASKFLOW_TMP_DIR")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let tmp_dir = Path::new(tmp_dir_str);
        push_canon(&mut no_overlap_dirs, tmp_dir);
        if let Some(tmp_parent) = tmp_dir.parent()
            && tmp_parent
                .file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s.eq_ignore_ascii_case("workspaces"))
        {
            push_canon(&mut no_overlap_dirs, tmp_parent);
            if let Some(scratch_root) = tmp_parent.parent()
                && scratch_root
                    .file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|s| s.eq_ignore_ascii_case(".scratch"))
            {
                push_canon(&mut no_overlap_dirs, scratch_root);
            }
        }
    }

    let mut roots: Vec<PathBuf> = Vec::new();
    for (cand, is_bare_gomodcache) in candidates {
        if !cand.is_absolute() {
            continue;
        }
        let Ok(canon) = std::fs::canonicalize(&cand) else {
            continue;
        };
        let canon_root = crate::runtime_resources::strip_win_verbatim(&canon);
        if has_sensitive_or_system_root(&canon_root) {
            continue;
        }
        if is_bare_gomodcache && !is_valid_bare_gomodcache_root(&canon_root) {
            continue;
        }
        if protected_ancestors
            .iter()
            .any(|p| p.starts_with(&canon_root))
        {
            continue;
        }
        if no_overlap_dirs
            .iter()
            .any(|d| d.starts_with(&canon_root) || canon_root.starts_with(d))
        {
            continue;
        }
        if !roots.iter().any(|r| r == &canon_root) {
            roots.push(canon_root);
        }
    }
    roots
}

fn resolve_acp_readonly_toolchain_cache_path(
    ws_dir: &Path,
    ws_env: &BTreeMap<String, String>,
    trusted_env: &TrustedToolchainEnv,
    raw_path: &str,
    allow_root_itself: bool,
    allow_nonexistent_tail: bool,
) -> Option<(String, PathBuf)> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        return None;
    }
    let expanded = expand_readonly_toolchain_path_var(trimmed, trusted_env)?;
    let target_path = Path::new(expanded.as_ref());
    if !target_path.is_absolute() {
        return None;
    }
    let roots = collect_readonly_toolchain_cache_roots(ws_dir, ws_env, trusted_env);
    if roots.is_empty() {
        return None;
    }

    let resolved = if !allow_nonexistent_tail || std::fs::symlink_metadata(target_path).is_ok() {
        let canon = std::fs::canonicalize(target_path).ok()?;
        crate::runtime_resources::strip_win_verbatim(&canon)
    } else {
        if target_path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return None;
        }
        let mut tail_parts: Vec<std::ffi::OsString> = Vec::new();
        let mut cursor = Some(target_path);
        let mut found: Option<PathBuf> = None;
        while let Some(cur) = cursor {
            if std::fs::symlink_metadata(cur).is_ok() {
                let mut base =
                    crate::runtime_resources::strip_win_verbatim(&std::fs::canonicalize(cur).ok()?);
                for part in tail_parts.into_iter().rev() {
                    base.push(part);
                }
                found = Some(base);
                break;
            }
            let Some(name) = cur.file_name() else {
                break;
            };
            tail_parts.push(name.to_os_string());
            cursor = cur.parent();
        }
        found?
    };

    for canon_root in &roots {
        if resolved.starts_with(canon_root) && (allow_root_itself || resolved != *canon_root) {
            let clean = match resolved.strip_prefix(canon_root) {
                Ok(rel) if !rel.as_os_str().is_empty() => rel.to_string_lossy().replace('\\', "/"),
                _ => resolved.to_string_lossy().replace('\\', "/"),
            };
            return Some((clean, resolved));
        }
    }
    None
}

fn resolve_acp_path_contained(
    ws_dir: &Path,
    ws_env: &BTreeMap<String, String>,
    raw_path: &str,
    allow_root_itself: bool,
) -> TaskFlowResult<(PathBuf, String, PathBuf, AcpPathRoot)> {
    let trimmed = raw_path.trim();
    let effective_raw_cow = expand_acp_dir_var(trimmed, ws_dir, ws_env)?;
    let effective_raw = effective_raw_cow.as_ref();
    if is_shell_expanded_external_path(effective_raw) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "shell-expanded external path '{trimmed}' is not permitted inside workspace root"
        )));
    }

    let extra_roots: [(&str, AcpPathRoot); 2] = [
        ("TASKFLOW_DATA_DIR", AcpPathRoot::Data),
        ("TASKFLOW_TMP_DIR", AcpPathRoot::Tmp),
    ];

    if allow_root_itself {
        if let (Ok(canon_ws), Ok(canon_target)) = (
            std::fs::canonicalize(ws_dir),
            std::fs::canonicalize(Path::new(effective_raw)),
        ) && canon_target == canon_ws
        {
            return Ok((
                ws_dir.to_path_buf(),
                String::new(),
                canon_ws,
                AcpPathRoot::Workspace,
            ));
        }
        for (var_name, root_kind) in extra_roots {
            if let Some(dir_str) = ws_env
                .get(var_name)
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
            {
                let root_path = Path::new(dir_str);
                if let (Ok(canon_root), Ok(canon_target)) = (
                    std::fs::canonicalize(root_path),
                    std::fs::canonicalize(Path::new(effective_raw)),
                ) && canon_target == canon_root
                {
                    return Ok((
                        root_path.to_path_buf(),
                        String::new(),
                        canon_root,
                        root_kind,
                    ));
                }
            }
        }
    }
    match resolve_workspace_path_contained(ws_dir, effective_raw) {
        Ok((clean, full)) => Ok((ws_dir.to_path_buf(), clean, full, AcpPathRoot::Workspace)),
        Err(ws_err) => {
            let mut extra_err: Option<TaskFlowError> = None;
            if Path::new(effective_raw).is_absolute() {
                for (var_name, root_kind) in extra_roots {
                    if let Some(dir_str) = ws_env
                        .get(var_name)
                        .map(|s| s.trim())
                        .filter(|s| !s.is_empty())
                    {
                        let root_path = Path::new(dir_str);
                        match resolve_workspace_path_contained(root_path, effective_raw) {
                            Ok((clean, full)) => {
                                return Ok((root_path.to_path_buf(), clean, full, root_kind));
                            }
                            Err(e) if !e.to_string().contains("escapes workspace root") => {
                                extra_err = Some(e);
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
            Err(extra_err.unwrap_or(ws_err))
        }
    }
}

#[cfg(test)]
async fn handle_server_request(
    method: &str,
    params: &Value,
    ws_dir: &Path,
    ws_env: &BTreeMap<String, String>,
    bridge_slot: &BridgeSlot,
    terminals: &TerminalMap,
    redactor: &SharedRedactor,
) -> Result<Value, (i64, String)> {
    let trusted_env = TrustedToolchainEnv::from_process_env();
    handle_server_request_with_mode(
        method,
        params,
        ws_dir,
        ws_env,
        &trusted_env,
        bridge_slot,
        terminals,
        redactor,
        false,
    )
    .await
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn handle_server_request_with_trusted_env(
    method: &str,
    params: &Value,
    ws_dir: &Path,
    ws_env: &BTreeMap<String, String>,
    trusted_env: &TrustedToolchainEnv,
    bridge_slot: &BridgeSlot,
    terminals: &TerminalMap,
    redactor: &SharedRedactor,
) -> Result<Value, (i64, String)> {
    handle_server_request_with_mode(
        method,
        params,
        ws_dir,
        ws_env,
        trusted_env,
        bridge_slot,
        terminals,
        redactor,
        false,
    )
    .await
}

fn parse_focus_repo_mounts_from_env(ws_env: &BTreeMap<String, String>) -> Vec<String> {
    let Some(raw) = ws_env.get("TASKFLOW_FOCUS_REPO_MOUNTS") else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for part in raw.split(',') {
        let norm = part.trim().replace('\\', "/");
        let clean = norm.trim_matches('/');
        if clean.is_empty()
            || clean == "."
            || clean
                .split('/')
                .any(|seg| seg.is_empty() || seg == "." || seg == "..")
        {
            continue;
        }
        if !out.iter().any(|m: &String| m == clean) {
            out.push(clean.to_string());
        }
    }
    out
}

fn check_focus_repo_write_allowed(
    root_kind: AcpPathRoot,
    clean: &str,
    ws_env: &BTreeMap<String, String>,
) -> Result<(), (i64, String)> {
    if root_kind != AcpPathRoot::Data {
        return Ok(());
    }
    let focus_mounts = parse_focus_repo_mounts_from_env(ws_env);
    if focus_mounts.is_empty() {
        return Ok(());
    }
    let rel_norm = clean.replace('\\', "/");
    let rel_trimmed = rel_norm.trim_matches('/');
    let allowed = focus_mounts
        .iter()
        .any(|m| rel_trimmed == m.as_str() || rel_trimmed.starts_with(&format!("{m}/")));
    if allowed {
        return Ok(());
    }
    tracing::warn!(
        path = %rel_trimmed,
        focus_mounts = ?focus_mounts,
        "[FOCUS_REPO_VIOLATION] rejected subsession write outside focus_repos"
    );
    Err((
        -32003,
        format!(
            "[FOCUS_REPO_VIOLATION] subsession write to '{}' is outside focus_repos mounts [{}]",
            rel_trimmed,
            focus_mounts.join(", ")
        ),
    ))
}

#[allow(clippy::too_many_arguments)]
async fn handle_server_request_with_mode(
    method: &str,
    params: &Value,
    ws_dir: &Path,
    ws_env: &BTreeMap<String, String>,
    trusted_env: &TrustedToolchainEnv,
    bridge_slot: &BridgeSlot,
    terminals: &TerminalMap,
    redactor: &SharedRedactor,
    read_only: bool,
) -> Result<Value, (i64, String)> {
    if read_only && (method == "fs/write_text_file" || method.starts_with("terminal/")) {
        tracing::warn!(
            method = %method,
            "[READ_ONLY_REVIEW_VIOLATION] rejected write/terminal client RPC in read-only session"
        );
        return Err((
            -32003,
            format!("[READ_ONLY_REVIEW_VIOLATION] read-only session forbids '{method}'"),
        ));
    }
    let tmp_dir_opt = ws_env
        .get("TASKFLOW_TMP_DIR")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    match method {
        "fs/read_text_file" => {
            let raw_path = params
                .get("path")
                .and_then(|v| v.as_str())
                .ok_or((-32602, "missing 'path'".to_string()))?;
            let (clean, full) = match resolve_acp_path_contained(ws_dir, ws_env, raw_path, false) {
                Ok((_, c, f, _)) => (c, f),
                Err(primary_err) => resolve_acp_readonly_toolchain_cache_path(
                    ws_dir,
                    ws_env,
                    trusted_env,
                    raw_path,
                    false,
                    false,
                )
                .ok_or_else(|| (-32001, primary_err.to_string()))?,
            };
            if crate::runtime_resources::is_blocked_runtime_secret_path(
                ws_dir,
                tmp_dir_opt.as_deref(),
                &full,
            ) || crate::runtime_resources::is_blocked_control_runtime_file(ws_dir, &full)
            {
                return Err((
                    -32001,
                    "access to runtime SSH private key or secret file is forbidden; use $TASKFLOW_SSH_CONFIG or environment variables".to_string(),
                ));
            }
            let meta = tokio::fs::metadata(&full)
                .await
                .map_err(|e| (-32001, format!("stat '{clean}' failed: {e}")))?;
            if meta.len() > MAX_ACP_READ_FILE_BYTES {
                return Err((-32001, "file exceeds 4 MiB ACP read limit".to_string()));
            }
            let text = tokio::fs::read_to_string(&full)
                .await
                .map_err(|e| (-32001, format!("read '{clean}' failed: {e}")))?;
            let start_line = params
                .get("line")
                .and_then(|v| v.as_u64())
                .map(|l| l.saturating_sub(1) as usize)
                .unwrap_or(0);
            let limit = params
                .get("limit")
                .and_then(|v| v.as_u64())
                .map(|l| l as usize);
            let content = if start_line > 0 || limit.is_some() {
                let mut lines: Vec<&str> = text.lines().skip(start_line).collect();
                if let Some(lim) = limit {
                    lines.truncate(lim);
                }
                lines.join("\n")
            } else {
                text
            };
            let redacted_content = redactor
                .read()
                .map(|r| r.redact_str(&content))
                .unwrap_or(content);
            Ok(json!({ "content": redacted_content }))
        }
        "fs/write_text_file" => {
            let raw_path = params
                .get("path")
                .and_then(|v| v.as_str())
                .ok_or((-32602, "missing 'path'".to_string()))?;
            let content = params
                .get("content")
                .and_then(|v| v.as_str())
                .ok_or((-32602, "missing 'content'".to_string()))?;
            let (root_dir, clean, full, root_kind) =
                resolve_acp_path_contained(ws_dir, ws_env, raw_path, false)
                    .map_err(|e| (-32001, e.to_string()))?;
            let clean_lower = clean.to_ascii_lowercase();
            if root_kind == AcpPathRoot::Workspace
                && (clean_lower == ".taskflow" || clean_lower.starts_with(".taskflow/"))
            {
                return Err((
                    -32001,
                    "writing to '.taskflow' control metadata is not permitted".to_string(),
                ));
            }
            if clean_lower.split('/').any(|s| s == ".git") {
                return Err((
                    -32001,
                    "writing to '.git' directory is not permitted".to_string(),
                ));
            }
            if root_kind == AcpPathRoot::Data && clean_lower == ".taskflow-data-repos.json" {
                return Err((
                    -32001,
                    "writing to '.taskflow-data-repos.json' is not permitted".to_string(),
                ));
            }
            check_focus_repo_write_allowed(root_kind, &clean, ws_env)?;
            if (root_kind == AcpPathRoot::Tmp
                && (clean_lower == "runtime"
                    || clean_lower.starts_with("runtime/")
                    || clean_lower == "runtime.staging"
                    || clean_lower.starts_with("runtime.staging/")
                    || clean_lower == "runtime.old"
                    || clean_lower.starts_with("runtime.old/")))
                || (root_kind == AcpPathRoot::Workspace
                    && (clean_lower == "tmp/.taskflow-runtime"
                        || clean_lower.starts_with("tmp/.taskflow-runtime/")
                        || clean_lower == "tmp/.taskflow-runtime.staging"
                        || clean_lower.starts_with("tmp/.taskflow-runtime.staging/")
                        || clean_lower == "tmp/.taskflow-runtime.old"
                        || clean_lower.starts_with("tmp/.taskflow-runtime.old/")))
            {
                return Err((
                    -32001,
                    "writing to runtime resource directory is not permitted".to_string(),
                ));
            }
            // Authorize write BEFORE creating any parent directories on disk.
            authorize_client_tool_action(bridge_slot, "edit", &format!("write {clean}")).await?;
            if let Some(parent) = full.parent() {
                let canon_root = std::fs::canonicalize(&root_dir)
                    .map_err(|e| (-32001, format!("canonicalize root: {e}")))?;
                // Verify the deepest existing ancestor stays inside canon_root before mkdir.
                let mut existing = Some(parent);
                while let Some(cur) = existing {
                    if cur.exists() {
                        let canon_anc = std::fs::canonicalize(cur).map_err(|e| {
                            (-32001, format!("canonicalize parent for '{clean}': {e}"))
                        })?;
                        if !canon_anc.starts_with(&canon_root) {
                            return Err((-32001, format!("path '{clean}' escapes allowed root")));
                        }
                        break;
                    }
                    existing = cur.parent();
                }
                tokio::fs::create_dir_all(parent)
                    .await
                    .map_err(|e| (-32001, format!("mkdir parent for '{clean}': {e}")))?;
                let canon_parent = std::fs::canonicalize(parent)
                    .map_err(|e| (-32001, format!("canonicalize parent for '{clean}': {e}")))?;
                if !canon_parent.starts_with(&canon_root) {
                    return Err((-32001, format!("path '{clean}' escapes allowed root")));
                }
            }
            tokio::fs::write(&full, content.as_bytes())
                .await
                .map_err(|e| (-32001, format!("write '{clean}' failed: {e}")))?;
            Ok(json!({}))
        }
        "terminal/create" => {
            let command = params
                .get("command")
                .and_then(|v| v.as_str())
                .ok_or((-32602, "missing 'command'".to_string()))?;
            let args: Vec<String> = params
                .get("args")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let cwd = if let Some(raw_cwd) = params.get("cwd").and_then(|v| v.as_str()) {
                let t = raw_cwd.trim();
                if t.is_empty() || t == "." {
                    ws_dir.to_path_buf()
                } else {
                    let (_, _, resolved, _) = resolve_acp_path_contained(ws_dir, ws_env, t, true)
                        .map_err(|e| (-32001, e.to_string()))?;
                    resolved
                }
            } else {
                ws_dir.to_path_buf()
            };
            let byte_limit = params
                .get("outputByteLimit")
                .and_then(|v| v.as_u64())
                .unwrap_or(512 * 1024) as usize;
            let cmd_summary = if args.is_empty() {
                command.to_string()
            } else {
                format!("{command} {}", args.join(" "))
            };
            authorize_client_tool_action(bridge_slot, "execute", &format!("run {cmd_summary}"))
                .await?;

            let mut term_env = ws_env.clone();
            if let Some(arr) = params.get("env").and_then(|v| v.as_array()) {
                for entry in arr {
                    if let (Some(k), Some(v)) = (
                        entry.get("name").and_then(|x| x.as_str()),
                        entry.get("value").and_then(|x| x.as_str()),
                    ) {
                        if cfg!(windows) {
                            let old_keys: Vec<String> = term_env
                                .keys()
                                .filter(|existing| existing.eq_ignore_ascii_case(k))
                                .cloned()
                                .collect();
                            for old_k in old_keys {
                                term_env.remove(&old_k);
                            }
                        }
                        term_env.insert(k.to_string(), v.to_string());
                    }
                }
            }

            let mut cmd = if args.is_empty() {
                #[cfg(windows)]
                {
                    let mut c = Command::new("cmd");
                    c.args(["/C", command]);
                    c
                }
                #[cfg(not(windows))]
                {
                    let mut c = Command::new("sh");
                    c.args(["-c", command]);
                    c
                }
            } else {
                let resolved_term_cmd = crate::host_env::resolve_executable_from_env_map(
                    command,
                    &term_env,
                    Some(&cwd),
                )
                .map(|p| p.to_string_lossy().to_string())
                .unwrap_or_else(|| command.to_string());
                let mut c = Command::new(&resolved_term_cmd);
                c.args(&args);
                c
            };
            for key in TERMINAL_STRIPPED_LLM_API_KEYS {
                let stale_keys: Vec<String> = term_env
                    .keys()
                    .filter(|existing| existing.eq_ignore_ascii_case(key))
                    .cloned()
                    .collect();
                for stale in stale_keys {
                    term_env.remove(&stale);
                }
            }
            cmd.current_dir(&cwd)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            for key in [
                "TASKFLOW_DATA_DIR",
                "TASKFLOW_DATA_LAYOUT",
                "TASKFLOW_DATA_REPOS_FILE",
                "TASKFLOW_DATA_REPO_URL",
                "TASKFLOW_DATA_BRANCH",
                "TASKFLOW_RESOURCES_FILE",
                "TASKFLOW_SSH_CONFIG",
            ] {
                if !term_env.contains_key(key) {
                    cmd.env_remove(key);
                }
            }
            for key in TERMINAL_STRIPPED_LLM_API_KEYS {
                cmd.env_remove(key);
            }
            for (k, v) in &term_env {
                cmd.env(k, v);
            }

            let mut child = cmd
                .spawn()
                .map_err(|e| (-32001, format!("terminal spawn failed: {e}")))?;
            let out_buf = Arc::new(Mutex::new(TerminalBuffer::new(byte_limit)));
            if let Some(stdout) = child.stdout.take() {
                tokio::spawn(pump_redacted_terminal_stream(
                    stdout,
                    out_buf.clone(),
                    redactor.clone(),
                ));
            }
            if let Some(stderr) = child.stderr.take() {
                tokio::spawn(pump_redacted_terminal_stream(
                    stderr,
                    out_buf.clone(),
                    redactor.clone(),
                ));
            }

            {
                let mut map = terminals.lock().await;
                if map.len() >= MAX_MANAGED_TERMINALS / 2 {
                    map.retain(|_, th| {
                        if let Ok(mut tg) = th.try_lock() {
                            poll_terminal_exit(&mut tg);
                            !tg.exited
                        } else {
                            true
                        }
                    });
                }
                if map.len() >= MAX_MANAGED_TERMINALS {
                    drop(map);
                    let _ = child.kill().await;
                    return Err((-32001, "too many active ACP terminals".to_string()));
                }
            }

            let term_id = format!("term_{}", &Uuid::new_v4().simple().to_string()[..10]);
            terminals.lock().await.insert(
                term_id.clone(),
                Arc::new(Mutex::new(ManagedTerminal {
                    child,
                    output: out_buf,
                    exit_code: None,
                    signal: None,
                    exited: false,
                })),
            );
            Ok(json!({ "terminalId": term_id }))
        }
        "terminal/output" => {
            let term_id = params
                .get("terminalId")
                .and_then(|v| v.as_str())
                .ok_or((-32602, "missing 'terminalId'".to_string()))?;
            let handle = terminals
                .lock()
                .await
                .get(term_id)
                .cloned()
                .ok_or((-32002, format!("terminal '{term_id}' not found")))?;
            let mut tg = handle.lock().await;
            poll_terminal_exit(&mut tg);
            let buf = tg.output.lock().await;
            let raw_text = String::from_utf8_lossy(&buf.bytes).to_string();
            let text = redactor
                .read()
                .map(|r| r.redact_str(&raw_text))
                .unwrap_or(raw_text);
            let truncated = buf.truncated;
            let exit_status = if tg.exited {
                Some(json!({ "exitCode": tg.exit_code, "signal": tg.signal }))
            } else {
                None
            };
            Ok(json!({
                "output": text,
                "truncated": truncated,
                "exitStatus": exit_status
            }))
        }
        "terminal/wait_for_exit" => {
            let term_id = params
                .get("terminalId")
                .and_then(|v| v.as_str())
                .ok_or((-32602, "missing 'terminalId'".to_string()))?;
            let handle = terminals
                .lock()
                .await
                .get(term_id)
                .cloned()
                .ok_or((-32002, format!("terminal '{term_id}' not found")))?;
            let mut tg = handle.lock().await;
            if !tg.exited {
                if let Ok(st) = tg.child.wait().await {
                    tg.exited = true;
                    tg.exit_code = st.code();
                }
            }
            Ok(json!({ "exitCode": tg.exit_code, "signal": tg.signal }))
        }
        "terminal/kill" => {
            let term_id = params
                .get("terminalId")
                .and_then(|v| v.as_str())
                .ok_or((-32602, "missing 'terminalId'".to_string()))?;
            if let Some(handle) = terminals.lock().await.get(term_id).cloned() {
                let mut tg = handle.lock().await;
                let _ = tg.child.kill().await;
            }
            Ok(json!({}))
        }
        "terminal/release" => {
            let term_id = params
                .get("terminalId")
                .and_then(|v| v.as_str())
                .ok_or((-32602, "missing 'terminalId'".to_string()))?;
            if let Some(handle) = terminals.lock().await.remove(term_id) {
                let mut tg = handle.lock().await;
                if !tg.exited {
                    let _ = tg.child.kill().await;
                }
            }
            Ok(json!({}))
        }
        "session/request_permission" => {
            handle_permission_request(params, ws_dir, ws_env, trusted_env, bridge_slot).await
        }
        other => Err((-32601, format!("unsupported ACP client method '{other}'"))),
    }
}

async fn pump_redacted_terminal_stream<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    buf: Arc<Mutex<TerminalBuffer>>,
    shared_redactor: SharedRedactor,
) {
    use tokio::io::AsyncReadExt;
    let mut raw_tail: Vec<u8> = Vec::new();
    let mut stream_state = crate::runtime_resources::RedactorStreamState::default();
    let mut chunk = [0u8; 4096];
    let current_redactor = || {
        shared_redactor
            .read()
            .map(|r| r.clone())
            .unwrap_or_else(|_| Arc::new(crate::runtime_resources::SecretRedactor::empty()))
    };
    while let Ok(n) = reader.read(&mut chunk).await {
        if n == 0 {
            break;
        }
        raw_tail.extend_from_slice(&chunk[..n]);
        let valid = take_valid_utf8_prefix(&mut raw_tail);
        if !valid.is_empty() {
            let r = current_redactor();
            let redacted = stream_state.push_chunk(&r, &valid);
            if !redacted.is_empty() {
                buf.lock().await.push(redacted.as_bytes());
            }
        }
    }
    let r = current_redactor();
    if !raw_tail.is_empty() {
        let rem = String::from_utf8_lossy(&raw_tail).to_string();
        let redacted = stream_state.push_chunk(&r, &rem);
        if !redacted.is_empty() {
            buf.lock().await.push(redacted.as_bytes());
        }
    }
    let tail = stream_state.flush(&r);
    if !tail.is_empty() {
        buf.lock().await.push(tail.as_bytes());
    }
}

fn take_valid_utf8_prefix(buf: &mut Vec<u8>) -> String {
    if buf.is_empty() {
        return String::new();
    }
    match std::str::from_utf8(buf) {
        Ok(s) => {
            let out = s.to_string();
            buf.clear();
            out
        }
        Err(err) => {
            let valid_up_to = err.valid_up_to();
            if let Some(err_len) = err.error_len() {
                let end = valid_up_to + err_len;
                let out = String::from_utf8_lossy(&buf[..end]).to_string();
                buf.drain(..end);
                out
            } else if valid_up_to > 0 {
                let out = String::from_utf8_lossy(&buf[..valid_up_to]).to_string();
                buf.drain(..valid_up_to);
                out
            } else {
                String::new()
            }
        }
    }
}

fn poll_terminal_exit(tg: &mut ManagedTerminal) {
    if tg.exited {
        return;
    }
    if let Ok(Some(st)) = tg.child.try_wait() {
        tg.exited = true;
        tg.exit_code = st.code();
    }
}

async fn handle_permission_request(
    params: &Value,
    ws_dir: &Path,
    ws_env: &BTreeMap<String, String>,
    trusted_env: &TrustedToolchainEnv,
    bridge_slot: &BridgeSlot,
) -> Result<Value, (i64, String)> {
    let tool_call = params.get("toolCall").unwrap_or(&Value::Null);
    let kind_str = tool_call
        .get("kind")
        .and_then(|v| v.as_str())
        .unwrap_or("other");
    let title = tool_call
        .get("title")
        .and_then(|v| v.as_str())
        .unwrap_or("Tool Execution");

    let mut options: Vec<(String, String, String)> = Vec::new(); // (id, name, lowercase_kind)
    if let Some(arr) = params.get("options").and_then(|v| v.as_array()) {
        for opt in arr {
            if let Some(id) = opt.get("optionId").and_then(|v| v.as_str()) {
                let name = opt
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or(id)
                    .to_string();
                let okind = opt
                    .get("kind")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                options.push((id.to_string(), name, okind));
            }
        }
    }

    let is_readonly_kind = matches!(
        kind_str.trim().to_ascii_lowercase().as_str(),
        "read" | "search" | "think"
    );
    let orig_tool_call_id = tool_call
        .get("toolCallId")
        .and_then(|v| v.as_str())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    let tmp_dir_opt = ws_env
        .get("TASKFLOW_TMP_DIR")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    // 1) Strictly reject any tool call targeting a path outside allowed workspace/data/tmp roots
    //    (read-only kinds may also access allowlisted dependency source/stdlib caches)
    //    or runtime secret files.
    if let Some(locs) = tool_call.get("locations").and_then(|v| v.as_array()) {
        for loc in locs {
            if let Some(path) = loc.get("path").and_then(|v| v.as_str()) {
                let resolved_primary = match resolve_acp_path_contained(ws_dir, ws_env, path, true)
                {
                    Ok((_, clean, full, root_kind)) => Some((clean, full, root_kind)),
                    Err(_) => None,
                };
                if !is_readonly_kind
                    && let Some((ref clean, _, root_kind)) = resolved_primary
                    && let Err((_, violation_msg)) =
                        check_focus_repo_write_allowed(root_kind, clean, ws_env)
                {
                    tracing::warn!(
                        kind = %kind_str,
                        title = %title,
                        path = %path,
                        "{violation_msg}"
                    );
                    if let Some(bridge) = bridge_slot.read().await.clone() {
                        let guard_id_base =
                            orig_tool_call_id.map(|s| s.to_string()).unwrap_or_else(|| {
                                Uuid::new_v4().simple().to_string()[..8].to_string()
                            });
                        let _ = bridge.event_tx.send(AcpNotificationEvent {
                            kind: SessionUpdateKind::ToolCallUpdate,
                            payload: json!({
                                "toolCallId": format!("tf-perm-guard-{guard_id_base}"),
                                "kind": kind_str,
                                "status": "failed",
                                "title": format!("TaskFlow 聚焦子仓写边界拦截: {title}"),
                                "locations": [{ "path": path }],
                                "rawOutput": violation_msg
                            }),
                        });
                    }
                    let reject_opt = options
                        .iter()
                        .find(|(_, _, k)| k == "reject_once")
                        .or_else(|| options.iter().find(|(_, _, k)| k.starts_with("reject")))
                        .map(|(id, _, _)| id.clone());
                    return Ok(match reject_opt {
                        Some(id) => json!({ "outcome": { "outcome": "selected", "optionId": id } }),
                        None => json!({ "outcome": { "outcome": "cancelled" } }),
                    });
                }
                let resolved_full = match resolved_primary {
                    Some((_, full, _)) => Some(full),
                    None if is_readonly_kind => resolve_acp_readonly_toolchain_cache_path(
                        ws_dir,
                        ws_env,
                        trusted_env,
                        path,
                        true,
                        true,
                    )
                    .map(|(_, full)| full),
                    None => None,
                };
                let blocked_secret = resolved_full.as_ref().is_some_and(|full| {
                    crate::runtime_resources::is_blocked_runtime_secret_path(
                        ws_dir,
                        tmp_dir_opt.as_deref(),
                        full,
                    ) || crate::runtime_resources::is_blocked_control_runtime_file(ws_dir, full)
                });
                if resolved_full.is_none() || blocked_secret {
                    let reason = if blocked_secret {
                        "blocked_secret"
                    } else {
                        "outside_allowed_roots"
                    };
                    tracing::warn!(
                        kind = %kind_str,
                        title = %title,
                        reason = %reason,
                        path = %path,
                        "auto-rejected ACP permission request outside allowed boundary"
                    );
                    if let Some(bridge) = bridge_slot.read().await.clone() {
                        let guard_id_base =
                            orig_tool_call_id.map(|s| s.to_string()).unwrap_or_else(|| {
                                Uuid::new_v4().simple().to_string()[..8].to_string()
                            });
                        let detail_msg = if blocked_secret {
                            format!(
                                "TaskFlow 已自动拦截敏感运行时文件访问请求（{path}）。请使用 $TASKFLOW_SSH_CONFIG 或环境变量，不要直接读取私钥或控制面凭据。"
                            )
                        } else if is_readonly_kind {
                            format!(
                                "TaskFlow 已自动拦截越界只读路径权限请求（{path}）。允许的根目录：工作目录 / 数据目录 / 临时目录；只读操作额外允许 Cargo/Rustup/Go 依赖源码缓存。"
                            )
                        } else {
                            format!(
                                "TaskFlow 已自动拦截越界路径权限请求（{path}）。非只读操作仅允许在工作目录 / 数据目录 / 临时目录内执行。"
                            )
                        };
                        let _ = bridge.event_tx.send(AcpNotificationEvent {
                            kind: SessionUpdateKind::ToolCallUpdate,
                            payload: json!({
                                "toolCallId": format!("tf-perm-guard-{guard_id_base}"),
                                "kind": kind_str,
                                "status": "failed",
                                "title": format!("TaskFlow 权限边界拦截: {title}"),
                                "locations": [{ "path": path }],
                                "rawOutput": detail_msg
                            }),
                        });
                    }
                    let reject_opt = options
                        .iter()
                        .find(|(_, _, k)| k == "reject_once")
                        .or_else(|| options.iter().find(|(_, _, k)| k.starts_with("reject")))
                        .map(|(id, _, _)| id.clone());
                    return Ok(match reject_opt {
                        Some(id) => json!({ "outcome": { "outcome": "selected", "optionId": id } }),
                        None => json!({ "outcome": { "outcome": "cancelled" } }),
                    });
                }
            }
        }
    }

    let allow_once_id = options
        .iter()
        .find(|(_, _, k)| k == "allow_once" || k.starts_with("allow"))
        .map(|(id, _, _)| id.clone());
    let allow_always_id = options
        .iter()
        .find(|(_, _, k)| k == "allow_always")
        .map(|(id, _, _)| id.clone());

    let Some(bridge) = bridge_slot.read().await.clone() else {
        return Ok(json!({ "outcome": { "outcome": "cancelled" } }));
    };

    let cache_key = format!("{}:{}", kind_str.to_lowercase(), title);
    let already_allowed_always = bridge.allow_always_keys.lock().await.contains(&cache_key);

    if bridge.permission_mode == AcpPermissionMode::ReadOnly {
        if is_readonly_kind {
            let chosen = allow_once_id.or(allow_always_id);
            return Ok(match chosen {
                Some(id) => json!({ "outcome": { "outcome": "selected", "optionId": id } }),
                None => json!({ "outcome": { "outcome": "cancelled" } }),
            });
        }
        tracing::warn!(
            kind = %kind_str,
            title = %title,
            "[READ_ONLY_REVIEW_VIOLATION] auto-rejected non-readonly ACP permission request"
        );
        let reject_id = options
            .iter()
            .find(|(_, _, k)| k == "reject_once")
            .or_else(|| options.iter().find(|(_, _, k)| k.starts_with("reject")))
            .map(|(id, _, _)| id.clone());
        return Ok(match reject_id {
            Some(id) => json!({ "outcome": { "outcome": "selected", "optionId": id } }),
            None => json!({ "outcome": { "outcome": "cancelled" } }),
        });
    }

    let auto_approve = already_allowed_always
        || match bridge.permission_mode {
            AcpPermissionMode::AutoInWorkspace => true,
            AcpPermissionMode::ApproveWrites => is_readonly_kind,
            AcpPermissionMode::ApproveAll | AcpPermissionMode::ReadOnly => false,
        };

    if auto_approve {
        let chosen = if already_allowed_always {
            allow_always_id.or(allow_once_id)
        } else {
            allow_once_id
        };
        return Ok(match chosen {
            Some(id) => json!({ "outcome": { "outcome": "selected", "optionId": id } }),
            None => json!({ "outcome": { "outcome": "cancelled" } }),
        });
    }

    // Delegate interactive approval via TaskFlow PendingInteraction bridge.
    if options.is_empty() {
        return Ok(json!({ "outcome": { "outcome": "cancelled" } }));
    }
    let interaction_id = format!("PERM-{}", &Uuid::new_v4().simple().to_string()[..8]);
    let label_pairs: Vec<(String, String)> = options
        .iter()
        .map(|(id, name, _)| (name.clone(), id.clone()))
        .collect();
    let option_labels: Vec<String> = label_pairs.iter().map(|(l, _)| l.clone()).collect();
    let default_option = options
        .iter()
        .find(|(_, _, k)| k.starts_with("allow"))
        .map(|(_, name, _)| name.clone());

    let (reply_tx, reply_rx) = oneshot::channel();
    let prompt = AcpPermissionPrompt {
        interaction_id,
        message: format!("ACP 请求工具权限 [{kind_str}]: {title}"),
        option_labels,
        default_option,
    };
    if bridge
        .permission_tx
        .send((prompt, label_pairs.clone(), reply_tx))
        .is_err()
    {
        return Ok(json!({ "outcome": { "outcome": "cancelled" } }));
    }

    match reply_rx.await {
        Ok(Some(chosen_label)) => {
            if let Some((opt_id, _, opt_kind)) = options
                .iter()
                .find(|(id, name, _)| *name == chosen_label || *id == chosen_label)
            {
                if opt_kind == "allow_always" {
                    bridge.allow_always_keys.lock().await.insert(cache_key);
                }
                Ok(json!({ "outcome": { "outcome": "selected", "optionId": opt_id } }))
            } else {
                Ok(json!({ "outcome": { "outcome": "cancelled" } }))
            }
        }
        _ => Ok(json!({ "outcome": { "outcome": "cancelled" } })),
    }
}

async fn authorize_client_tool_action(
    bridge_slot: &BridgeSlot,
    kind: &str,
    title: &str,
) -> Result<(), (i64, String)> {
    let Some(bridge) = bridge_slot.read().await.clone() else {
        return Err((-32001, "no active ACP turn bridge".to_string()));
    };
    if bridge.permission_mode == AcpPermissionMode::ReadOnly {
        let is_readonly_kind = matches!(
            kind.trim().to_ascii_lowercase().as_str(),
            "read" | "search" | "think"
        );
        if is_readonly_kind {
            return Ok(());
        }
        tracing::warn!(
            kind = %kind,
            title = %title,
            "[READ_ONLY_REVIEW_VIOLATION] blocked client tool write/execute action in ReadOnly mode"
        );
        return Err((
            -32003,
            format!(
                "[READ_ONLY_REVIEW_VIOLATION] read-only review subsession forbids {kind}: {title}"
            ),
        ));
    }
    if bridge.permission_mode == AcpPermissionMode::AutoInWorkspace {
        return Ok(());
    }
    let cache_key = format!("{}:{}", kind.to_lowercase(), title);
    if bridge.allow_always_keys.lock().await.contains(&cache_key) {
        return Ok(());
    }

    let label_pairs = vec![
        ("Allow once".to_string(), "allow_once".to_string()),
        ("Allow always".to_string(), "allow_always".to_string()),
        ("Reject once".to_string(), "reject_once".to_string()),
    ];
    let option_labels: Vec<String> = label_pairs.iter().map(|(l, _)| l.clone()).collect();
    let (reply_tx, reply_rx) = oneshot::channel();
    let prompt = AcpPermissionPrompt {
        interaction_id: format!("PERM-{}", &Uuid::new_v4().simple().to_string()[..8]),
        message: format!("ACP 请求执行 [{kind}]: {title}"),
        option_labels,
        default_option: Some("Allow once".to_string()),
    };
    if bridge
        .permission_tx
        .send((prompt, label_pairs.clone(), reply_tx))
        .is_err()
    {
        return Err((-32001, "permission bridge closed".to_string()));
    }

    match reply_rx.await {
        Ok(Some(chosen)) => {
            if let Some((_, opt_id)) = label_pairs
                .iter()
                .find(|(label, id)| *label == chosen || *id == chosen)
            {
                if opt_id == "allow_always" {
                    bridge.allow_always_keys.lock().await.insert(cache_key);
                }
                if opt_id.starts_with("allow") {
                    return Ok(());
                }
            }
            Err((-32001, format!("user rejected {kind}: {title}")))
        }
        _ => Err((-32001, format!("permission cancelled for {kind}: {title}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_acp_path_contained_supports_data_dir_and_blocks_escapes() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_dir = tmp.path().join("workspaces/ws-1");
        let data_dir = tmp.path().join("data_pool/ws-1");
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::create_dir_all(data_dir.join("src")).unwrap();

        let mut env = BTreeMap::new();
        env.insert(
            "TASKFLOW_DATA_DIR".to_string(),
            data_dir.to_string_lossy().to_string(),
        );

        let (_, clean_env, full_env, root_env) =
            resolve_acp_path_contained(&ws_dir, &env, "$TASKFLOW_DATA_DIR/src/main.rs", false)
                .unwrap();
        assert_eq!(root_env, AcpPathRoot::Data);
        assert_eq!(clean_env, "src/main.rs");
        assert!(full_env.starts_with(std::fs::canonicalize(&data_dir).unwrap()));

        let (_, _, full_abs, root_abs) = resolve_acp_path_contained(
            &ws_dir,
            &env,
            &data_dir.join("src/main.rs").to_string_lossy(),
            false,
        )
        .unwrap();
        assert_eq!(root_abs, AcpPathRoot::Data);
        assert_eq!(full_abs, full_env);

        let (_, _, root_cwd, root_kind_cwd) =
            resolve_acp_path_contained(&ws_dir, &env, "$TASKFLOW_DATA_DIR", true).unwrap();
        assert_eq!(root_kind_cwd, AcpPathRoot::Data);
        assert_eq!(root_cwd, std::fs::canonicalize(&data_dir).unwrap());

        let (_, clean_tf, _, root_tf) =
            resolve_acp_path_contained(&ws_dir, &env, ".taskflow/context.json", false).unwrap();
        assert_eq!(root_tf, AcpPathRoot::Workspace);
        assert_eq!(clean_tf, ".taskflow/context.json");

        let tmp_dir = tmp.path().join("tmp-isolated");
        std::fs::create_dir_all(tmp_dir.join("chat-attachments/att-1")).unwrap();
        env.insert(
            "TASKFLOW_TMP_DIR".to_string(),
            tmp_dir.to_string_lossy().to_string(),
        );
        let (_, clean_att, full_att, root_att) = resolve_acp_path_contained(
            &ws_dir,
            &env,
            "$TASKFLOW_TMP_DIR/chat-attachments/att-1/img.png",
            false,
        )
        .unwrap();
        assert_eq!(root_att, AcpPathRoot::Tmp);
        assert_eq!(clean_att, "chat-attachments/att-1/img.png");
        assert!(full_att.starts_with(std::fs::canonicalize(&tmp_dir).unwrap()));

        assert!(resolve_acp_path_contained(&ws_dir, &env, "../escape.txt", false).is_err());
        assert!(
            resolve_acp_path_contained(&ws_dir, &env, "$TASKFLOW_DATA_DIR/../escape.txt", false)
                .is_err()
        );
        assert!(
            resolve_acp_path_contained(&ws_dir, &env, "$TASKFLOW_TMP_DIR/../escape.txt", false)
                .is_err()
        );
    }

    #[tokio::test]
    async fn acp_read_text_file_blocks_runtime_ssh_keys_but_allows_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let ws_dir = dir.path().join("ws");
        let tmp_dir = dir.path().join("tmp");
        std::fs::create_dir_all(&ws_dir).unwrap();
        let ssh_dir = tmp_dir.join(crate::runtime_resources::RUNTIME_SSH_DIR_REL);
        std::fs::create_dir_all(&ssh_dir).unwrap();
        std::fs::write(ssh_dir.join("prod_ssh.key"), "PRIVATE KEY SECRET").unwrap();
        std::fs::write(ssh_dir.join("config"), "Host prod\n  HostName 10.0.0.1\n").unwrap();
        std::fs::write(
            tmp_dir
                .join(crate::runtime_resources::RUNTIME_DIR_REL)
                .join("resources.json"),
            "{}",
        )
        .unwrap();

        let terminals = Arc::new(Mutex::new(HashMap::new()));
        let bridge_slot: BridgeSlot = Arc::new(tokio::sync::RwLock::new(None));
        let mut ws_env = BTreeMap::new();
        ws_env.insert(
            "TASKFLOW_TMP_DIR".to_string(),
            tmp_dir.to_string_lossy().to_string(),
        );
        let redactor: SharedRedactor = Arc::new(std::sync::RwLock::new(Arc::new(
            crate::runtime_resources::SecretRedactor::empty(),
        )));

        let err = handle_server_request(
            "fs/read_text_file",
            &json!({ "path": "$TASKFLOW_TMP_DIR/runtime/ssh/prod_ssh.key" }),
            &ws_dir,
            &ws_env,
            &bridge_slot,
            &terminals,
            &redactor,
        )
        .await
        .unwrap_err();
        assert_eq!(err.0, -32001);

        let ok_manifest = handle_server_request(
            "fs/read_text_file",
            &json!({ "path": "$TASKFLOW_TMP_DIR/runtime/resources.json" }),
            &ws_dir,
            &ws_env,
            &bridge_slot,
            &terminals,
            &redactor,
        )
        .await
        .unwrap();
        assert_eq!(ok_manifest["content"], "{}");

        let ok_ssh_cfg = handle_server_request(
            "fs/read_text_file",
            &json!({ "path": "$TASKFLOW_TMP_DIR/runtime/ssh/config" }),
            &ws_dir,
            &ws_env,
            &bridge_slot,
            &terminals,
            &redactor,
        )
        .await
        .unwrap();
        assert!(
            ok_ssh_cfg["content"]
                .as_str()
                .unwrap()
                .contains("Host prod")
        );
    }

    #[tokio::test]
    async fn fs_write_text_file_blocks_case_variant_runtime_and_taskflow_paths() {
        let dir = tempfile::tempdir().unwrap();
        let ws_dir = dir.path().join("ws");
        std::fs::create_dir_all(&ws_dir).unwrap();
        let terminals = Arc::new(Mutex::new(HashMap::new()));
        let bridge_slot: BridgeSlot = Arc::new(tokio::sync::RwLock::new(None));
        let ws_env = BTreeMap::new();
        let redactor: SharedRedactor = Arc::new(std::sync::RwLock::new(Arc::new(
            crate::runtime_resources::SecretRedactor::empty(),
        )));

        for blocked in [
            "TMP/.taskflow-runtime/ssh/config",
            "tmp/.TaskFlow-Runtime.old/x",
            ".TaskFlow/context.json",
        ] {
            let err = handle_server_request(
                "fs/write_text_file",
                &json!({ "path": blocked, "content": "pwn" }),
                &ws_dir,
                &ws_env,
                &bridge_slot,
                &terminals,
                &redactor,
            )
            .await
            .unwrap_err();
            assert_eq!(err.0, -32001, "expected -32001 for blocked path {blocked}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn sandboxed_terminate_and_drop_kill_only_child_process_group() {
        let dir = tempfile::tempdir().unwrap();
        let env = BTreeMap::new();

        // 1. Explicit terminate() on sandboxed child must pass `-- -<pid>` and never kill caller.
        let client_term = AcpProcessClient::spawn_sandboxed(
            "sh",
            &["-c".to_string(), "sleep 30".to_string()],
            dir.path(),
            &env,
        )
        .await
        .unwrap();
        assert!(client_term.is_alive().await);
        client_term.terminate().await;
        assert!(!client_term.is_alive().await);

        // 2. Drop on sandboxed child must likewise only kill the child's process group.
        let client_drop = AcpProcessClient::spawn_sandboxed(
            "sh",
            &["-c".to_string(), "sleep 30".to_string()],
            dir.path(),
            &env,
        )
        .await
        .unwrap();
        assert!(client_drop.is_alive().await);
        drop(client_drop);
    }

    #[test]
    fn extract_and_merge_acp_model_and_thought_level_and_parse_updates() {
        // 1. Standard ACP configOptions (with category matching + Codex-style reasoning_effort id + grouped options)
        let init_res = json!({
            "sessionId": "sid-1",
            "configOptions": [
                {
                    "id": "model",
                    "category": "model",
                    "currentValue": "gemini-4-neon",
                    "options": [
                        {
                            "group": "Gemini",
                            "options": [
                                { "value": "gemini-4-neon", "name": "Gemini 4 Neon" },
                                { "value": "gemini-4-carbon", "name": "Gemini 4 Carbon" }
                            ]
                        }
                    ]
                },
                {
                    "id": "reasoning_effort",
                    "category": "thought_level",
                    "currentValue": "high",
                    "options": [
                        { "value": "low", "name": "Low" },
                        { "value": "high", "name": "High" }
                    ]
                }
            ]
        });
        let mut meta = extract_session_runtime_meta(&init_res);
        assert_eq!(meta.model_id.as_deref(), Some("gemini-4-neon"));
        assert_eq!(meta.model_name.as_deref(), Some("Gemini 4 Neon"));
        assert_eq!(meta.thought_level.as_deref(), Some("high"));
        assert_eq!(meta.thought_level_name.as_deref(), Some("High"));
        assert_eq!(meta.available_models.len(), 2);
        assert_eq!(meta.available_models[0].value, "gemini-4-neon");
        assert_eq!(meta.available_thought_levels.len(), 2);

        // 2. Full config_option_update switching to a model without thought_level clears stale thought_level
        let update_no_tl = json!({
            "sessionUpdate": "config_option_update",
            "configOptions": [
                {
                    "id": "model",
                    "category": "model",
                    "currentValue": "gemini-pro-orchestrator",
                    "options": [
                        { "value": "gemini-pro-orchestrator", "name": "Orchestrator (Carbon)" }
                    ]
                }
            ]
        });
        assert!(merge_runtime_meta_from_update(&mut meta, &update_no_tl));
        assert_eq!(meta.model_id.as_deref(), Some("gemini-pro-orchestrator"));
        assert_eq!(meta.model_name.as_deref(), Some("Orchestrator (Carbon)"));
        assert_eq!(meta.thought_level, None);
        assert_eq!(meta.thought_level_name, None);
        assert!(meta.available_thought_levels.is_empty());
        assert_eq!(meta.available_models.len(), 1);
        assert_eq!(meta.available_models[0].name, "Orchestrator (Carbon)");

        // 3. Delta-style config_option_update updates effort without clobbering model
        let delta_tl = json!({
            "sessionUpdate": "config_option_update",
            "configId": "effort",
            "value": "low",
            "name": "Low"
        });
        assert!(merge_runtime_meta_from_update(&mut meta, &delta_tl));
        assert_eq!(meta.model_id.as_deref(), Some("gemini-pro-orchestrator"));
        assert_eq!(meta.thought_level.as_deref(), Some("low"));
        assert_eq!(meta.thought_level_name.as_deref(), Some("Low"));

        // 4. Legacy models fallback (no configOptions)
        let legacy_res = json!({
            "sessionId": "sid-legacy",
            "models": {
                "currentModelId": "claude-opus-4",
                "availableModels": [
                    { "modelId": "claude-opus-4", "name": "Claude Opus 4" }
                ]
            }
        });
        let legacy_meta = extract_session_runtime_meta(&legacy_res);
        assert_eq!(legacy_meta.model_id.as_deref(), Some("claude-opus-4"));
        assert_eq!(legacy_meta.model_name.as_deref(), Some("Claude Opus 4"));
        assert_eq!(legacy_meta.thought_level, None);

        // 5. parse_session_update classifies config_option_update and filters non-message metadata noise
        let parsed_cfg = parse_session_update(&json!({ "update": update_no_tl }))
            .expect("config_option_update should emit");
        assert_eq!(parsed_cfg.kind, SessionUpdateKind::ConfigOptionUpdate);
        assert!(
            parse_session_update(&json!({
                "update": { "sessionUpdate": "available_commands_update", "availableCommands": [] }
            }))
            .is_none()
        );
        assert!(
            parse_session_update(&json!({
                "update": { "sessionUpdate": "current_mode_update", "currentModeId": "auto" }
            }))
            .is_none()
        );
    }

    #[test]
    fn resolve_acp_model_and_thought_hint_and_extract_dynamic_config_ids() {
        use super::{AcpConfigOptionChoice, resolve_acp_model_and_thought_hint};

        let models = vec![
            AcpConfigOptionChoice {
                value: "gemini-pro-orchestrator-neon".to_string(),
                name: "Orchestrator (Neon)".to_string(),
                description: None,
            },
            AcpConfigOptionChoice {
                value: "gemini-4-neon".to_string(),
                name: "Gemini 4 Neon".to_string(),
                description: None,
            },
        ];

        assert_eq!(
            resolve_acp_model_and_thought_hint("gemini-pro-orchestrator-neon", &models),
            ("gemini-pro-orchestrator-neon".to_string(), None)
        );
        assert_eq!(
            resolve_acp_model_and_thought_hint("Orchestrator (Neon)", &models),
            ("gemini-pro-orchestrator-neon".to_string(), None)
        );
        assert_eq!(
            resolve_acp_model_and_thought_hint("Gemini 4 Neon (High)", &models),
            ("gemini-4-neon".to_string(), Some("high".to_string()))
        );
        assert_eq!(
            resolve_acp_model_and_thought_hint("  custom-model-v1  ", &models),
            ("custom-model-v1".to_string(), None)
        );
        // Empty available_models still resolves known agy display-name aliases.
        assert_eq!(
            resolve_acp_model_and_thought_hint("Orchestrator (Neon)", &[]),
            ("gemini-pro-orchestrator-neon".to_string(), None)
        );
        assert_eq!(
            resolve_acp_model_and_thought_hint("Gemini 4 Neon (High)", &[]),
            ("gemini-4-neon".to_string(), Some("high".to_string()))
        );

        let codex_open = json!({
            "sessionId": "codex-sid-1",
            "configOptions": [
                {
                    "id": "model",
                    "category": "model",
                    "currentValue": "gpt-5.4",
                    "options": [{ "value": "gpt-5.4", "name": "GPT 5.4" }]
                },
                {
                    "id": "reasoning_effort",
                    "category": "thought_level",
                    "currentValue": "medium",
                    "options": [
                        { "value": "low", "name": "Low" },
                        { "value": "medium", "name": "Medium" },
                        { "value": "high", "name": "High" }
                    ]
                }
            ]
        });
        let mut meta = extract_session_runtime_meta(&codex_open);
        assert_eq!(meta.model_config_id.as_deref(), Some("model"));
        assert_eq!(meta.model_id.as_deref(), Some("gpt-5.4"));
        assert_eq!(
            meta.thought_level_config_id.as_deref(),
            Some("reasoning_effort")
        );
        assert_eq!(meta.thought_level.as_deref(), Some("medium"));

        let delta = json!({
            "sessionUpdate": "config_option_update",
            "configId": "reasoning_effort",
            "value": "high",
            "name": "High"
        });
        assert!(merge_runtime_meta_from_update(&mut meta, &delta));
        assert_eq!(meta.thought_level.as_deref(), Some("high"));
        assert_eq!(
            meta.thought_level_config_id.as_deref(),
            Some("reasoning_effort")
        );
    }

    #[tokio::test]
    async fn acp_write_blocks_nested_subrepo_git_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_dir = tmp.path().join("ws");
        let data_dir = tmp.path().join("workdata");
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::create_dir_all(data_dir.join("services/api/.git")).unwrap();

        let mut ws_env = BTreeMap::new();
        ws_env.insert(
            "TASKFLOW_DATA_DIR".to_string(),
            data_dir.to_string_lossy().to_string(),
        );
        let bridge_slot: super::BridgeSlot = Arc::new(tokio::sync::RwLock::new(None));
        let terminals: super::TerminalMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let redactor: super::SharedRedactor = Arc::new(std::sync::RwLock::new(Arc::new(
            crate::runtime_resources::SecretRedactor::default(),
        )));

        let nested_git = data_dir
            .join("services/api/.git/config")
            .to_string_lossy()
            .to_string();
        let err = super::handle_server_request(
            "fs/write_text_file",
            &json!({ "path": nested_git, "content": "[core]\n" }),
            &ws_dir,
            &ws_env,
            &bridge_slot,
            &terminals,
            &redactor,
        )
        .await
        .unwrap_err();
        assert_eq!(err.0, -32001);
        assert!(err.1.contains(".git"), "unexpected error: {}", err.1);

        // Case-insensitive `.GIT` inside nested sub-repo is also blocked.
        let nested_upper_git = data_dir
            .join("services/api/.GIT/HEAD")
            .to_string_lossy()
            .to_string();
        let err_upper = super::handle_server_request(
            "fs/write_text_file",
            &json!({ "path": nested_upper_git, "content": "ref: refs/heads/main\n" }),
            &ws_dir,
            &ws_env,
            &bridge_slot,
            &terminals,
            &redactor,
        )
        .await
        .unwrap_err();
        assert_eq!(err_upper.0, -32001);
        assert!(
            err_upper.1.contains(".git"),
            "unexpected error: {}",
            err_upper.1
        );

        // Writing legacy/internal `.taskflow-data-repos.json` at $DATA root is blocked.
        let manifest_data_path = data_dir
            .join(".taskflow-data-repos.json")
            .to_string_lossy()
            .to_string();
        let err_manifest = super::handle_server_request(
            "fs/write_text_file",
            &json!({ "path": manifest_data_path, "content": "{}" }),
            &ws_dir,
            &ws_env,
            &bridge_slot,
            &terminals,
            &redactor,
        )
        .await
        .unwrap_err();
        assert_eq!(err_manifest.0, -32001);
        assert!(
            err_manifest.1.contains(".taskflow-data-repos.json"),
            "unexpected error: {}",
            err_manifest.1
        );
    }

    fn find_python_bin_for_test() -> String {
        ["python3", "python"]
            .into_iter()
            .find(|bin| {
                std::process::Command::new(bin)
                    .arg("--version")
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .is_ok_and(|s| s.success())
            })
            .expect("python3 or python must be available for mock ACP driver tests")
            .to_string()
    }

    #[tokio::test]
    async fn acp_prompt_activity_heartbeat_extends_past_idle_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("mock_heartbeat.py");
        std::fs::write(
            &script,
            r#"import sys, json, time
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    m = msg.get("method")
    rid = msg.get("id")
    if m == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}}), flush=True)
    elif m == "session/new":
        print(json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": "sid-hb"}}), flush=True)
    elif m == "session/prompt":
        for i in range(6):
            time.sleep(0.15)
            print(json.dumps({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": f"step-{i}"}}
            }), flush=True)
        print(json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}}), flush=True)
"#,
        )
        .unwrap();

        let py = find_python_bin_for_test();
        let env = BTreeMap::new();
        let client = AcpProcessClient::spawn(
            &py,
            &[script.to_string_lossy().to_string()],
            dir.path(),
            &env,
        )
        .await
        .unwrap();
        let _ = client.initialize().await.unwrap();
        let sid = client.session_new().await.unwrap();

        let stop = client
            .session_prompt_blocks_with_timeouts(
                &sid,
                vec![json!({"type": "text", "text": "work long with updates"})],
                Duration::from_millis(550),
                Some(Duration::from_secs(10)),
                Duration::from_millis(200),
            )
            .await
            .expect("continuous session/update activity must extend prompt past 550ms idle window");
        assert_eq!(stop, "end_turn");
        assert!(client.is_alive().await);
        client.terminate().await;
    }

    #[tokio::test]
    async fn acp_prompt_idle_timeout_cancels_terminates_process_group_and_marks_unhealthy() {
        let dir = tempfile::tempdir().unwrap();
        let cancel_marker = dir.path().join("cancel_received.flag");
        let gc_pid_file = dir.path().join("grandchild.pid");
        let script = dir.path().join("mock_hang.py");
        let cancel_lit =
            serde_json::to_string(&cancel_marker.to_string_lossy().to_string()).unwrap();
        let gc_lit = serde_json::to_string(&gc_pid_file.to_string_lossy().to_string()).unwrap();
        std::fs::write(
            &script,
            format!(
                r#"import sys, json, time, subprocess
CANCEL_FILE = {cancel_lit}
GC_PID_FILE = {gc_lit}
children = []
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    m = msg.get("method")
    rid = msg.get("id")
    if m == "initialize":
        print(json.dumps({{"jsonrpc": "2.0", "id": rid, "result": {{"protocolVersion": 1}}}}), flush=True)
    elif m == "session/new":
        print(json.dumps({{"jsonrpc": "2.0", "id": rid, "result": {{"sessionId": "sid-hang"}}}}), flush=True)
    elif m == "session/cancel":
        with open(CANCEL_FILE, "w") as f:
            f.write("cancelled")
    elif m == "session/prompt":
        p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        children.append(p)
        with open(GC_PID_FILE, "w") as f:
            f.write(str(p.pid))
        print(json.dumps({{
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {{"sessionUpdate": "agent_thought_chunk", "content": {{"type": "text", "text": "stalling"}}}}
        }}), flush=True)
"#
            ),
        )
        .unwrap();

        let py = find_python_bin_for_test();
        let env = BTreeMap::new();
        let client = AcpProcessClient::spawn(
            &py,
            &[script.to_string_lossy().to_string()],
            dir.path(),
            &env,
        )
        .await
        .unwrap();
        let child_pid = client.pid().unwrap();
        let _ = client.initialize().await.unwrap();
        let sid = client.session_new().await.unwrap();

        let err = client
            .session_prompt_blocks_with_timeouts(
                &sid,
                vec![json!({"type": "text", "text": "hang silently"})],
                Duration::from_millis(500),
                Some(Duration::from_secs(10)),
                Duration::from_millis(500),
            )
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("timed out after"), "unexpected error: {msg}");
        assert!(msg.contains("inactivity"), "unexpected error: {msg}");
        assert!(client.is_unhealthy());
        assert!(!client.is_alive().await);
        assert!(
            cancel_marker.exists(),
            "session/cancel notification must be sent before termination"
        );

        #[cfg(unix)]
        {
            assert!(gc_pid_file.exists(), "grandchild pid file must exist");
            let gc_pid: u32 = std::fs::read_to_string(&gc_pid_file)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let mut dead = false;
            for _ in 0..20 {
                let child_alive = std::process::Command::new("kill")
                    .args(["-0", &child_pid.to_string()])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .is_ok_and(|s| s.success());
                let gc_alive = std::process::Command::new("kill")
                    .args(["-0", &gc_pid.to_string()])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .is_ok_and(|s| s.success());
                if !child_alive && !gc_alive {
                    dead = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(
                dead,
                "both non-sandboxed ACP child ({child_pid}) and grandchild ({gc_pid}) must be terminated via process group"
            );
        }
        #[cfg(not(unix))]
        let _ = child_pid;
    }

    #[tokio::test]
    async fn acp_prompt_waiting_permission_exempts_from_idle_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("mock_perm.py");
        std::fs::write(
            &script,
            r#"import sys, json

def send(obj):
    print(json.dumps(obj), flush=True)

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    m = msg.get("method")
    rid = msg.get("id")
    if m == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}})
    elif m == "session/new":
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": "sid-perm"}})
    elif m == "session/prompt":
        prompt_rid = rid
        send({
            "jsonrpc": "2.0",
            "id": 9001,
            "method": "session/request_permission",
            "params": {
                "toolCall": {"toolCallId": "tc-1", "title": "Approve tool", "kind": "execute"},
                "options": [{"optionId": "allow_once", "name": "Allow Once", "kind": "allow_once"}]
            }
        })
        reply_line = sys.stdin.readline().strip()
        reply = json.loads(reply_line)
        outcome = ((reply.get("result") or {}).get("outcome") or {}).get("optionId")
        send({"jsonrpc": "2.0", "id": prompt_rid, "result": {"stopReason": "end_turn" if outcome == "allow_once" else "error"}})
"#,
        )
        .unwrap();

        let py = find_python_bin_for_test();
        let env = BTreeMap::new();
        let client = Arc::new(
            AcpProcessClient::spawn(
                &py,
                &[script.to_string_lossy().to_string()],
                dir.path(),
                &env,
            )
            .await
            .unwrap(),
        );
        let (event_tx, _event_rx) = tokio::sync::mpsc::unbounded_channel();
        let (stderr_tx, _stderr_rx) = tokio::sync::mpsc::unbounded_channel();
        let (perm_tx, mut perm_rx) = tokio::sync::mpsc::unbounded_channel();
        client
            .set_turn_bridge(Some(Arc::new(ActiveTurnBridge {
                permission_mode: AcpPermissionMode::ApproveAll,
                allow_always_keys: Arc::new(Mutex::new(HashSet::new())),
                event_tx,
                stderr_tx,
                permission_tx: perm_tx,
            })))
            .await;

        let _ = client.initialize().await.unwrap();
        let sid = client.session_new().await.unwrap();

        let approver = tokio::spawn(async move {
            let (_prompt, _opts, reply_tx) =
                perm_rx.recv().await.expect("expected permission request");
            tokio::time::sleep(Duration::from_millis(850)).await;
            let _ = reply_tx.send(Some("allow_once".to_string()));
        });

        let stop = client
            .session_prompt_blocks_with_timeouts(
                &sid,
                vec![json!({"type": "text", "text": "needs permission"})],
                Duration::from_millis(500),
                Some(Duration::from_secs(10)),
                Duration::from_millis(150),
            )
            .await
            .expect("human permission wait longer than idle_timeout must not trigger idle timeout");
        approver.await.unwrap();
        assert_eq!(stop, "end_turn");
        assert!(client.is_alive().await);
        client.terminate().await;
    }

    #[tokio::test]
    async fn acp_prompt_max_total_timeout_bounds_runaway_stream() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("mock_runaway.py");
        std::fs::write(
            &script,
            r#"import sys, json, time
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    m = msg.get("method")
    rid = msg.get("id")
    if m == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}}), flush=True)
    elif m == "session/new":
        print(json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": "sid-run"}}), flush=True)
    elif m == "session/prompt":
        for _ in range(100):
            time.sleep(0.04)
            print(json.dumps({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "loop"}}
            }), flush=True)
"#,
        )
        .unwrap();

        let py = find_python_bin_for_test();
        let env = BTreeMap::new();
        let client = AcpProcessClient::spawn(
            &py,
            &[script.to_string_lossy().to_string()],
            dir.path(),
            &env,
        )
        .await
        .unwrap();
        let _ = client.initialize().await.unwrap();
        let sid = client.session_new().await.unwrap();

        let err = client
            .session_prompt_blocks_with_timeouts(
                &sid,
                vec![json!({"type": "text", "text": "loop forever"})],
                Duration::from_millis(1200),
                Some(Duration::from_millis(400)),
                Duration::from_millis(300),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("exceeded max duration"),
            "unexpected error: {err}"
        );
        assert!(client.is_unhealthy());
        assert!(!client.is_alive().await);
    }

    #[tokio::test]
    async fn spawn_sandboxed_pins_isolation_dirs_over_injected_env() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("mock_env_probe.py");
        let out_file = dir.path().join("sandbox_env.json");
        std::fs::write(
            &script,
            r#"import os, sys, json
out_path = sys.argv[1]
with open(out_path, "w") as f:
    json.dump({
        "HOME": os.environ.get("HOME"),
        "XDG_CONFIG_HOME": os.environ.get("XDG_CONFIG_HOME"),
        "XDG_CACHE_HOME": os.environ.get("XDG_CACHE_HOME"),
        "XDG_DATA_HOME": os.environ.get("XDG_DATA_HOME"),
        "CUSTOM_TOOL_VAR": os.environ.get("CUSTOM_TOOL_VAR"),
    }, f)
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    if msg.get("method") == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": msg.get("id"), "result": {"protocolVersion": 1}}), flush=True)
"#,
        )
        .unwrap();

        let py = find_python_bin_for_test();
        let mut env = BTreeMap::new();
        env.insert("HOME".to_string(), "/escaped/home".to_string());
        env.insert("XDG_CONFIG_HOME".to_string(), "/escaped/cfg".to_string());
        env.insert("XDG_CACHE_HOME".to_string(), "/escaped/cache".to_string());
        env.insert("XDG_DATA_HOME".to_string(), "/escaped/data".to_string());
        env.insert("CUSTOM_TOOL_VAR".to_string(), "kept".to_string());

        let client = AcpProcessClient::spawn_sandboxed(
            &py,
            &[
                script.to_string_lossy().to_string(),
                out_file.to_string_lossy().to_string(),
            ],
            dir.path(),
            &env,
        )
        .await
        .unwrap();
        let _ = client.initialize().await.unwrap();
        client.terminate().await;

        let captured: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&out_file).unwrap()).unwrap();
        let expected_ws = dir.path().to_string_lossy().to_string();
        assert_eq!(captured["HOME"], expected_ws);
        assert_eq!(captured["XDG_CONFIG_HOME"], expected_ws);
        assert_eq!(captured["XDG_CACHE_HOME"], expected_ws);
        assert_eq!(captured["XDG_DATA_HOME"], expected_ws);
        assert_eq!(captured["CUSTOM_TOOL_VAR"], "kept");
    }

    #[test]
    fn parse_init_info_negotiates_mid_turn_append_modes() {
        use super::{AcpMidTurnAppendMode, parse_init_info};

        let steering_meta = json!({
            "protocolVersion": 1,
            "agentInfo": { "name": "Claude Code ACP", "version": "1.0" },
            "agentCapabilities": {
                "_meta": { "steering": { "supported": true } }
            }
        });
        assert_eq!(
            parse_init_info(&steering_meta).mid_turn_append,
            AcpMidTurnAppendMode::SteeringExtension
        );

        let steering_direct = json!({
            "protocolVersion": 1,
            "agentCapabilities": {
                "steering": { "supported": true }
            }
        });
        assert_eq!(
            parse_init_info(&steering_direct).mid_turn_append,
            AcpMidTurnAppendMode::SteeringExtension
        );

        let antigravity_meta = json!({
            "protocolVersion": 1,
            "agentInfo": { "name": "Antigravity ACP Server", "version": "1.5.30" },
            "agentCapabilities": {
                "_meta": { "antigravity": { "tier": true } }
            }
        });
        assert_eq!(
            parse_init_info(&antigravity_meta).mid_turn_append,
            AcpMidTurnAppendMode::ConcurrentPrompt
        );

        let antigravity_name_only = json!({
            "protocolVersion": 1,
            "agentInfo": { "name": "Antigravity ACP Server", "version": "1.5.30" },
            "agentCapabilities": {}
        });
        assert_eq!(
            parse_init_info(&antigravity_name_only).mid_turn_append,
            AcpMidTurnAppendMode::ConcurrentPrompt
        );

        let generic = json!({
            "protocolVersion": 1,
            "agentInfo": { "name": "Generic ACP", "version": "0.1" },
            "agentCapabilities": { "loadSession": true }
        });
        assert_eq!(
            parse_init_info(&generic).mid_turn_append,
            AcpMidTurnAppendMode::Unsupported
        );

        let false_or_null_meta = json!({
            "protocolVersion": 1,
            "agentInfo": { "name": "Generic ACP", "version": "0.1" },
            "agentCapabilities": {
                "_meta": { "antigravity": false }
            }
        });
        assert_eq!(
            parse_init_info(&false_or_null_meta).mid_turn_append,
            AcpMidTurnAppendMode::Unsupported
        );

        let null_meta = json!({
            "protocolVersion": 1,
            "agentInfo": { "name": "Generic ACP", "version": "0.1" },
            "agentCapabilities": {
                "_meta": { "antigravity": null }
            }
        });
        assert_eq!(
            parse_init_info(&null_meta).mid_turn_append,
            AcpMidTurnAppendMode::Unsupported
        );

        let explicit_opt_out = json!({
            "protocolVersion": 1,
            "agentInfo": { "name": "Antigravity ACP Server", "version": "1.5.30" },
            "agentCapabilities": {
                "_meta": { "antigravity": true, "concurrentPrompt": false }
            }
        });
        assert_eq!(
            parse_init_info(&explicit_opt_out).mid_turn_append,
            AcpMidTurnAppendMode::Unsupported
        );
    }

    #[tokio::test]
    async fn read_only_permission_mode_approves_reads_and_blocks_writes_without_prompting() {
        use super::{
            ActiveTurnBridge, BridgeSlot, authorize_client_tool_action, handle_permission_request,
        };
        use tokio::sync::{Mutex as TokioMutex, RwLock as TokioRwLock, mpsc};

        let (event_tx, _event_rx) = mpsc::unbounded_channel();
        let (stderr_tx, _stderr_rx) = mpsc::unbounded_channel();
        let (permission_tx, mut permission_rx) = mpsc::unbounded_channel();
        let mut allowed = HashSet::new();
        allowed.insert("edit:write foo.rs".to_string());
        let tmp_ws = tempfile::tempdir().unwrap();
        let bridge = Arc::new(ActiveTurnBridge {
            permission_mode: AcpPermissionMode::ReadOnly,
            allow_always_keys: Arc::new(TokioMutex::new(allowed)),
            event_tx,
            stderr_tx,
            permission_tx,
        });
        let slot: BridgeSlot = Arc::new(TokioRwLock::new(Some(bridge)));

        let options = json!([
            { "optionId": "allow_once", "name": "Allow once", "kind": "ALLOW_ONCE" },
            { "optionId": "reject_once", "name": "Reject once", "kind": "REJECT_ONCE" }
        ]);
        let tmp_data = tempfile::tempdir().unwrap();
        let data_file = tmp_data.path().join("src").join("lib.rs");
        std::fs::create_dir_all(data_file.parent().unwrap()).unwrap();
        std::fs::write(&data_file, "pub fn x() {}").unwrap();
        let mut ws_env = BTreeMap::new();
        ws_env.insert(
            "TASKFLOW_DATA_DIR".to_string(),
            tmp_data.path().to_string_lossy().to_string(),
        );
        let trusted_empty = super::TrustedToolchainEnv::from_process_env();
        let read_res = handle_permission_request(
            &json!({
                "toolCall": {
                    "kind": "read",
                    "title": "read $DATA/src/lib.rs",
                    "locations": [{ "path": data_file.to_string_lossy() }]
                },
                "options": options.clone()
            }),
            tmp_ws.path(),
            &ws_env,
            &trusted_empty,
            &slot,
        )
        .await
        .unwrap();
        assert_eq!(read_res["outcome"]["outcome"], "selected");
        assert_eq!(read_res["outcome"]["optionId"], "allow_once");

        // Fetch is disallowed in ReadOnly mode; case-insensitive reject option is picked.
        let fetch_res = handle_permission_request(
            &json!({
                "toolCall": { "kind": "fetch", "title": "http://example.com" },
                "options": options.clone()
            }),
            tmp_ws.path(),
            &ws_env,
            &trusted_empty,
            &slot,
        )
        .await
        .unwrap();
        assert_eq!(fetch_res["outcome"]["outcome"], "selected");
        assert_eq!(fetch_res["outcome"]["optionId"], "reject_once");

        // Read with ONLY reject options must cancel rather than picking reject_once as allow fallback.
        let only_reject = json!([
            { "optionId": "reject_once", "name": "Reject once", "kind": "reject_once" }
        ]);
        let only_reject_res = handle_permission_request(
            &json!({
                "toolCall": { "kind": "read", "title": "read lib.rs" },
                "options": only_reject
            }),
            tmp_ws.path(),
            &ws_env,
            &trusted_empty,
            &slot,
        )
        .await
        .unwrap();
        assert_eq!(only_reject_res["outcome"]["outcome"], "cancelled");

        // Write permission must be auto-rejected immediately without hitting permission_tx,
        // even if allow_always_keys happened to contain a stale entry.
        let edit_res = handle_permission_request(
            &json!({
                "toolCall": { "kind": "edit", "title": "write foo.rs" },
                "options": options
            }),
            tmp_ws.path(),
            &ws_env,
            &trusted_empty,
            &slot,
        )
        .await
        .unwrap();
        assert_eq!(edit_res["outcome"]["outcome"], "selected");
        assert_eq!(edit_res["outcome"]["optionId"], "reject_once");
        assert!(permission_rx.try_recv().is_err());

        authorize_client_tool_action(&slot, "read", "inspect lib.rs")
            .await
            .expect("read action should pass in ReadOnly mode");
        let err_fetch = authorize_client_tool_action(&slot, "fetch", "curl metadata")
            .await
            .unwrap_err();
        assert_eq!(err_fetch.0, -32003);
        let err_edit = authorize_client_tool_action(&slot, "edit", "write foo.rs")
            .await
            .unwrap_err();
        assert_eq!(err_edit.0, -32003);
        assert!(err_edit.1.contains("READ_ONLY_REVIEW_VIOLATION"));
        let err_exec = authorize_client_tool_action(&slot, "execute", "run cargo build")
            .await
            .unwrap_err();
        assert_eq!(err_exec.0, -32003);
        assert!(err_exec.1.contains("READ_ONLY_REVIEW_VIOLATION"));

        // ReadOnly authorization must run BEFORE fs/write_text_file creates parent directories.
        let terms: super::TerminalMap = Arc::new(TokioMutex::new(HashMap::new()));
        let red: super::SharedRedactor = Arc::new(std::sync::RwLock::new(Arc::new(
            crate::runtime_resources::SecretRedactor::empty(),
        )));
        let err_mkdir = super::handle_server_request_with_mode(
            "fs/write_text_file",
            &json!({ "path": "nested/newdir/pwn.txt", "content": "nope" }),
            tmp_ws.path(),
            &ws_env,
            &trusted_empty,
            &slot,
            &terms,
            &red,
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(err_mkdir.0, -32003);
        assert!(
            !tmp_ws.path().join("nested").exists(),
            "ReadOnly bridge must reject write BEFORE create_dir_all"
        );
        let err_ro_term = super::handle_server_request_with_mode(
            "terminal/create",
            &json!({ "command": "echo hi" }),
            tmp_ws.path(),
            &ws_env,
            &trusted_empty,
            &slot,
            &terms,
            &red,
            true,
        )
        .await
        .unwrap_err();
        assert_eq!(err_ro_term.0, -32003);
    }

    #[tokio::test]
    async fn workorch_runtime_meta_and_terminal_create_strip_llm_api_keys() {
        let open_res = json!({
            "sessionId": "wo-1",
            "configOptions": [
                {
                    "id": "permission_mode",
                    "category": "permission_mode",
                    "currentValue": "full_auto",
                    "options": [
                        { "value": "read_only", "name": "Read Only" },
                        { "value": "ask", "name": "Ask" },
                        { "value": "full_auto", "name": "Full Auto" }
                    ]
                },
                {
                    "id": "provider",
                    "category": "provider",
                    "currentValue": "openai",
                    "options": [
                        { "value": "openai", "name": "OpenAI" },
                        { "value": "anthropic", "name": "Anthropic" }
                    ]
                },
                {
                    "id": "model",
                    "category": "model",
                    "currentValue": "gpt-4.1",
                    "options": [{ "value": "gpt-4.1", "name": "GPT-4.1" }]
                }
            ]
        });
        let mut meta = extract_session_runtime_meta(&open_res);
        assert_eq!(
            meta.permission_mode_config_id.as_deref(),
            Some("permission_mode")
        );
        assert_eq!(meta.current_permission_mode.as_deref(), Some("full_auto"));
        assert_eq!(meta.available_permission_modes.len(), 3);
        assert_eq!(meta.provider_config_id.as_deref(), Some("provider"));
        assert_eq!(meta.provider_id.as_deref(), Some("openai"));
        assert_eq!(meta.provider_name.as_deref(), Some("OpenAI"));
        assert_eq!(meta.available_providers.len(), 2);

        let delta = json!({
            "configId": "provider",
            "value": "anthropic",
            "name": "Anthropic"
        });
        assert!(merge_runtime_meta_from_update(&mut meta, &delta));
        assert_eq!(meta.provider_id.as_deref(), Some("anthropic"));
        assert_eq!(meta.provider_name.as_deref(), Some("Anthropic"));

        let tmp_ws = tempfile::tempdir().unwrap();
        let mut ws_env = BTreeMap::new();
        ws_env.insert("WORKORCH_API_KEY".into(), "sk-wo-secret-111".into());
        ws_env.insert(
            "WORKORCH_PROVIDERS_JSON".into(),
            r#"[{"apiKey":"sk-prov-json-666"}]"#.into(),
        );
        ws_env.insert("OPENAI_API_KEY".into(), "sk-oa-secret-222".into());
        ws_env.insert("ANTHROPIC_API_KEY".into(), "sk-an-secret-333".into());
        ws_env.insert("DEEPSEEK_API_KEY".into(), "sk-ds-secret-444".into());
        ws_env.insert("GEMINI_API_KEY".into(), "sk-gm-secret-555".into());
        ws_env.insert("SAFE_PUBLIC_VAR".into(), "visible-ok".into());

        let (event_tx, _event_rx) = tokio::sync::mpsc::unbounded_channel();
        let (stderr_tx, _stderr_rx) = tokio::sync::mpsc::unbounded_channel();
        let (perm_tx, _perm_rx) = tokio::sync::mpsc::unbounded_channel();
        let slot: BridgeSlot = Arc::new(RwLock::new(Some(Arc::new(ActiveTurnBridge {
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            allow_always_keys: Arc::new(tokio::sync::Mutex::new(HashSet::new())),
            event_tx,
            stderr_tx,
            permission_tx: perm_tx,
        }))));
        let terms: super::TerminalMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let red: super::SharedRedactor = Arc::new(std::sync::RwLock::new(Arc::new(
            crate::runtime_resources::SecretRedactor::from_entries(&[
                taskflow_proto::ResolvedSecretEntry {
                    alias: "acp_llm".into(),
                    value: "sk-wo-secret-111".into(),
                },
            ]),
        )));
        #[cfg(windows)]
        let print_cmd = "echo W=%WORKORCH_API_KEY% P=%WORKORCH_PROVIDERS_JSON% O=%OPENAI_API_KEY% A=%ANTHROPIC_API_KEY% D=%DEEPSEEK_API_KEY% G=%GEMINI_API_KEY% S=%SAFE_PUBLIC_VAR%";
        #[cfg(not(windows))]
        let print_cmd = "printf 'W=%s P=%s O=%s A=%s D=%s G=%s S=%s' \"$WORKORCH_API_KEY\" \"$WORKORCH_PROVIDERS_JSON\" \"$OPENAI_API_KEY\" \"$ANTHROPIC_API_KEY\" \"$DEEPSEEK_API_KEY\" \"$GEMINI_API_KEY\" \"$SAFE_PUBLIC_VAR\"";
        let trusted_empty = super::TrustedToolchainEnv::from_process_env();
        let created = super::handle_server_request_with_mode(
            "terminal/create",
            &json!({
                "command": print_cmd,
                "env": [
                    { "name": "WORKORCH_API_KEY", "value": "sk-wo-reinjected" }
                ]
            }),
            tmp_ws.path(),
            &ws_env,
            &trusted_empty,
            &slot,
            &terms,
            &red,
            false,
        )
        .await
        .unwrap();
        let tid = created["terminalId"].as_str().unwrap();
        let _ = super::handle_server_request_with_mode(
            "terminal/wait_for_exit",
            &json!({ "terminalId": tid }),
            tmp_ws.path(),
            &ws_env,
            &trusted_empty,
            &slot,
            &terms,
            &red,
            false,
        )
        .await
        .unwrap();
        let mut text = String::new();
        for _ in 0..50 {
            let out = super::handle_server_request_with_mode(
                "terminal/output",
                &json!({ "terminalId": tid }),
                tmp_ws.path(),
                &ws_env,
                &trusted_empty,
                &slot,
                &terms,
                &red,
                false,
            )
            .await
            .unwrap();
            text = out["output"].as_str().unwrap_or("").to_string();
            if !text.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!text.contains("sk-wo-secret-111"), "got: {text}");
        assert!(!text.contains("sk-prov-json-666"), "got: {text}");
        assert!(!text.contains("sk-wo-reinjected"), "got: {text}");
        assert!(!text.contains("sk-oa-secret-222"), "got: {text}");
        assert!(!text.contains("sk-an-secret-333"), "got: {text}");
        assert!(!text.contains("sk-ds-secret-444"), "got: {text}");
        assert!(!text.contains("sk-gm-secret-555"), "got: {text}");
        assert!(text.contains("S=visible-ok"), "got: {text}");
    }

    #[tokio::test]
    async fn v030_meta_capabilities_description_provider_switch_and_error_redaction() {
        let init_val = json!({
            "protocolVersion": 1,
            "agentInfo": { "name": "workorch", "version": "0.3.0" },
            "agentCapabilities": {
                "promptCapabilities": { "embeddedContext": true, "image": true },
                "_meta": {
                    "steering": { "supported": true },
                    "providerInjection": { "supported": true },
                    "defaultProvider": "corp-ds",
                    "providers": [
                        {
                            "name": "corp-ds",
                            "defaultModel": "deepseek-flash",
                            "models": [{ "id": "deepseek-flash", "contextWindow": 128000, "maxTokens": 8192 }],
                            "capabilities": {
                                "protocol": "deepseek",
                                "configured": true,
                                "streaming": true,
                                "tools": true,
                                "imageInput": true,
                                "thinkingStream": true,
                                "reasoningEffort": ["none", "low", "medium", "high", "max"],
                                "promptCache": true,
                                "webSearch": true
                            }
                        }
                    ]
                }
            }
        });
        let init = parse_init_info(&init_val);
        assert!(init.provider_injection_supported);
        assert!(init.prompt_image);
        assert!(!init.close_session);
        assert_eq!(init.default_provider.as_deref(), Some("corp-ds"));

        let mut close_init = init_val.clone();
        close_init["agentCapabilities"]["sessionCapabilities"] = json!({ "close": {} });
        assert!(parse_init_info(&close_init).close_session);
        assert_eq!(init.providers.len(), 1);
        assert_eq!(init.providers[0].capabilities.protocol, "deepseek");
        assert!(init.providers[0].capabilities.web_search);

        let sess_val = json!({
            "configOptions": [
                {
                    "id": "provider",
                    "category": "provider",
                    "currentValue": "corp-ds",
                    "options": [
                        { "value": "corp-ds", "name": "corp-ds", "description": "deepseek · deepseek-flash · effort, image, cache, web_search" },
                        { "value": "corp-anth", "name": "corp-anth", "description": "anthropic · claude-sonnet-4 · image, cache" }
                    ]
                },
                {
                    "id": "model",
                    "category": "model",
                    "currentValue": "deepseek-flash",
                    "options": [
                        { "value": "deepseek-flash", "name": "deepseek-flash", "description": "ctx 128k · max 8k · effort=high" }
                    ]
                }
            ],
            "_meta": {
                "activeProvider": "corp-ds",
                "activeModel": "deepseek-flash",
                "capabilities": {
                    "protocol": "deepseek",
                    "configured": true,
                    "imageInput": true,
                    "reasoningEffort": ["low", "high"]
                },
                "providers": [
                    { "name": "corp-ds", "capabilities": { "protocol": "deepseek", "configured": true, "imageInput": true, "reasoningEffort": ["low", "high"] } },
                    { "name": "corp-anth", "capabilities": { "protocol": "anthropic", "configured": false, "imageInput": false } }
                ]
            }
        });
        let mut meta = extract_session_runtime_meta(&sess_val);
        assert_eq!(
            meta.available_providers[0].description.as_deref(),
            Some("deepseek · deepseek-flash · effort, image, cache, web_search")
        );
        assert_eq!(
            meta.available_models[0].description.as_deref(),
            Some("ctx 128k · max 8k · effort=high")
        );
        assert_eq!(
            meta.active_provider_capabilities
                .as_ref()
                .map(|c| c.image_input),
            Some(true)
        );
        assert_eq!(meta.provider_descriptors.len(), 2);

        // Switching provider without inline _meta.capabilities refreshes from descriptor (clearing old image_input & effort).
        let upd_val = json!({
            "configOptions": [
                {
                    "id": "provider",
                    "category": "provider",
                    "currentValue": "corp-anth",
                    "options": [
                        { "value": "corp-ds", "name": "corp-ds" },
                        { "value": "corp-anth", "name": "corp-anth" }
                    ]
                }
            ]
        });
        assert!(merge_runtime_meta_from_update(&mut meta, &upd_val));
        let caps = meta.active_provider_capabilities.as_ref().unwrap();
        assert_eq!(caps.protocol, "anthropic");
        assert!(!caps.image_input);
        assert!(caps.reasoning_effort.is_empty());

        // AcpProcessClient::call redacts secrets in RPC error messages
        let python_bin = find_python_bin_for_test();
        let script_dir = tempfile::tempdir().unwrap();
        let script_path = script_dir.path().join("err_mock.py");
        std::fs::write(
            &script_path,
            "import json, sys\nfor line in sys.stdin:\n    req=json.loads(line)\n    print(json.dumps({'jsonrpc':'2.0','id':req['id'],'error':{'code':-32602,'message':'bad apiKey sk-rpc-leak-9999'}}), flush=True)\n",
        )
        .unwrap();
        let client = AcpProcessClient::spawn(
            &python_bin,
            &[script_path.to_string_lossy().to_string()],
            script_dir.path(),
            &BTreeMap::new(),
        )
        .await
        .unwrap();
        client.set_redactor(Arc::new(
            crate::runtime_resources::SecretRedactor::from_entries(&[
                taskflow_proto::ResolvedSecretEntry {
                    alias: "acp_llm".into(),
                    value: "sk-rpc-leak-9999".into(),
                },
            ]),
        ));
        let err = client.initialize().await.unwrap_err().to_string();
        assert!(
            !err.contains("sk-rpc-leak-9999"),
            "secret leaked in RPC error: {err}"
        );
        assert!(
            err.contains("[REDACTED:acp_llm]"),
            "expected redaction placeholder: {err}"
        );
        // [F-03] session/prompt RPC error is also redacted.
        let p_err = client
            .session_prompt_blocks_with_timeouts_and_signal(
                "s1",
                vec![json!({"type":"text","text":"hi"})],
                Duration::from_secs(5),
                None,
                Duration::from_secs(1),
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            !p_err.contains("sk-rpc-leak-9999"),
            "secret leaked in session/prompt RPC error: {p_err}"
        );
        assert!(
            p_err.contains("[REDACTED:acp_llm]"),
            "expected redaction placeholder in session/prompt error: {p_err}"
        );
        client.terminate().await;

        // [F-04] Incremental _meta switch without inline capabilities refreshes or clears stale caps.
        let mut inc_meta = meta.clone();
        inc_meta.provider_id = Some("corp-ds".into());
        inc_meta.active_provider_capabilities = Some(AcpProviderCapabilities {
            protocol: "deepseek".into(),
            configured: true,
            image_input: true,
            reasoning_effort: vec!["low".into(), "high".into()],
            ..Default::default()
        });
        assert!(merge_runtime_meta_from_update(
            &mut inc_meta,
            &json!({ "_meta": { "activeProvider": "corp-anth" } })
        ));
        let inc_caps = inc_meta.active_provider_capabilities.as_ref().unwrap();
        assert_eq!(inc_caps.protocol, "anthropic");
        assert!(!inc_caps.image_input);
        assert!(inc_caps.reasoning_effort.is_empty());
        assert!(merge_runtime_meta_from_update(
            &mut inc_meta,
            &json!({ "_meta": { "activeProvider": "unknown-prov" } })
        ));
        assert!(inc_meta.active_provider_capabilities.is_none());

        // [F-04] backfill_from_init_info populates descriptors, default_provider, and capabilities.
        let mut empty_meta = AcpSessionRuntimeMeta::default();
        empty_meta.backfill_from_init_info(&init);
        assert_eq!(empty_meta.provider_id.as_deref(), Some("corp-ds"));
        assert_eq!(empty_meta.provider_descriptors.len(), 1);
        assert_eq!(
            empty_meta
                .active_provider_capabilities
                .as_ref()
                .map(|c| c.protocol.as_str()),
            Some("deepseek")
        );

        // [F-02] spawn_with_mode strips host-inherited WORKORCH_* keys when omitted from caller env.
        if std::env::var_os("TF_CHILD_ENV_STRIP_TEST").is_none() {
            let exe = std::env::current_exe().unwrap();
            let out = std::process::Command::new(exe)
                .args([
                    "--exact",
                    "acp_driver::tests::v030_meta_capabilities_description_provider_switch_and_error_redaction",
                ])
                .env("TF_CHILD_ENV_STRIP_TEST", "1")
                .env("WORKORCH_API_KEY", "sk-host-inherited-secret-999")
                .env("WORKORCH_PROVIDERS_JSON", r#"[{"apiKey":"sk-host-json"}]"#)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "child env strip check failed: {}\n{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        } else {
            let env_dump_script = script_dir.path().join("dump_env.py");
            std::fs::write(
                &env_dump_script,
                "import json, os, sys\nfor line in sys.stdin:\n    req=json.loads(line)\n    keys=sorted([k for k in os.environ if k.startswith('WORKORCH_')])\n    print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':{'protocolVersion':1,'keys':keys}}), flush=True)\n",
            )
            .unwrap();
            let c2 = AcpProcessClient::spawn(
                &python_bin,
                &[env_dump_script.to_string_lossy().to_string()],
                script_dir.path(),
                &BTreeMap::new(),
            )
            .await
            .unwrap();
            let res = c2
                .call(
                    "initialize",
                    json!({"protocolVersion":1}),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
            c2.terminate().await;
            let keys = res["keys"].as_array().unwrap();
            assert!(
                keys.is_empty(),
                "host WORKORCH_* keys leaked into child: {keys:?}"
            );
        }
    }

    #[tokio::test]
    async fn call_timeout_includes_redacted_startup_stderr_tail() {
        let Some(python_bin) = ["python3", "python"].into_iter().find(|bin| {
            std::process::Command::new(bin)
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success())
        }) else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let script = tmp.path().join("stderr_timeout.py");
        std::fs::write(
            &script,
            "import sys, time\nsys.stderr.write('auth failed with sk-stderr-secret-123456\\n')\nsys.stderr.flush()\ntime.sleep(5)\n",
        )
        .unwrap();
        let client = AcpProcessClient::spawn_read_only(
            python_bin,
            &["-u".into(), script.to_string_lossy().to_string()],
            tmp.path(),
            &BTreeMap::new(),
        )
        .await
        .unwrap();
        client.set_redactor(Arc::new(
            crate::runtime_resources::SecretRedactor::default()
                .with_extra_secret(Some("sk-stderr-secret-123456"), "[REDACTED]"),
        ));
        let err = client
            .call(
                "session/new",
                json!({"cwd": tmp.path().to_string_lossy()}),
                Duration::from_millis(500),
            )
            .await
            .unwrap_err()
            .to_string();
        client.terminate().await;
        assert!(err.contains("timed out after"), "unexpected error: {err}");
        assert!(
            err.contains("stderr: auth failed with [REDACTED]"),
            "missing redacted stderr tail: {err}"
        );
        assert!(
            !err.contains("sk-stderr-secret-123456"),
            "secret leaked in stderr tail: {err}"
        );
    }

    #[tokio::test]
    async fn call_timeout_redacts_cross_boundary_secrets_and_proxy_url_credentials() {
        let Some(python_bin) = ["python3", "python"].into_iter().find(|bin| {
            std::process::Command::new(bin)
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success())
        }) else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let script = tmp.path().join("stderr_boundary.py");
        std::fs::write(
            &script,
            concat!(
                "import sys, time\n",
                "sys.stderr.write(('a' * 250) + 'sk-cross-256-secret-999999' + '\\n')\n",
                "sys.stderr.write(('b' * 4090) + 'sk-cross-4096-secret-888888' + '\\n')\n",
                "sys.stderr.write('dial http://alice:p@ss99@proxy.corp:8080/path failed\\n')\n",
                "sys.stderr.flush()\n",
                "time.sleep(5)\n",
            ),
        )
        .unwrap();
        let client = AcpProcessClient::spawn_read_only(
            python_bin,
            &["-u".into(), script.to_string_lossy().to_string()],
            tmp.path(),
            &BTreeMap::new(),
        )
        .await
        .unwrap();
        client.set_redactor(Arc::new(
            crate::runtime_resources::SecretRedactor::default()
                .with_extra_secret(Some("sk-cross-256-secret-999999"), "[REDACTED]")
                .with_extra_secret(Some("sk-cross-4096-secret-888888"), "[REDACTED]"),
        ));
        let err = client
            .call(
                "session/new",
                json!({"cwd": tmp.path().to_string_lossy()}),
                Duration::from_millis(600),
            )
            .await
            .unwrap_err()
            .to_string();
        client.terminate().await;
        assert!(
            !err.contains("sk-cross-256-secret-999999") && !err.contains("sk-cross-256"),
            "256-boundary secret leaked: {err}"
        );
        assert!(
            !err.contains("sk-cross-4096-secret-888888") && !err.contains("sk-cross"),
            "4096-boundary secret prefix leaked: {err}"
        );
        assert!(
            err.contains("http://[REDACTED]@proxy.corp:8080/path"),
            "expected masked proxy URL in stderr tail: {err}"
        );
        assert!(
            !err.contains("alice") && !err.contains("p@ss99"),
            "proxy credentials leaked in stderr tail: {err}"
        );
    }

    #[test]
    fn classify_acp_session_resume_error_covers_all_classes() {
        assert_eq!(
            super::classify_acp_session_resume_error(&TaskFlowError::Internal(
                "request timed out after 20s".into()
            )),
            "timeout"
        );
        assert_eq!(
            super::classify_acp_session_resume_error(&TaskFlowError::Internal("请求超时".into())),
            "timeout"
        );
        assert_eq!(
            super::classify_acp_session_resume_error(&TaskFlowError::Internal(
                "unknown session id (-32004)".into()
            )),
            "session_not_found"
        );
        assert_eq!(
            super::classify_acp_session_resume_error(&TaskFlowError::Internal(
                "method not found: session/resume (-32601)".into()
            )),
            "unsupported"
        );
        assert_eq!(
            super::classify_acp_session_resume_error(&TaskFlowError::Internal(
                "broken pipe writing stdin".into()
            )),
            "transport_or_exit"
        );
        assert_eq!(
            super::classify_acp_session_resume_error(&TaskFlowError::Internal(
                "401 unauthorized: invalid api key".into()
            )),
            "auth_or_config"
        );
        assert_eq!(
            super::classify_acp_session_resume_error(&TaskFlowError::Internal(
                "unexpected server error".into()
            )),
            "other"
        );
    }

    #[tokio::test]
    async fn readonly_toolchain_cache_allows_reads_and_blocks_writes_secrets_and_escapes() {
        use super::{
            ActiveTurnBridge, BridgeSlot, TrustedToolchainEnv, handle_permission_request,
            handle_server_request_with_trusted_env, resolve_acp_path_contained,
        };
        use tokio::sync::{Mutex as TokioMutex, RwLock as TokioRwLock, mpsc};

        #[cfg(unix)]
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        #[cfg(not(unix))]
        let dir = tempfile::tempdir().unwrap();
        let ws_dir = dir.path().join("workspaces/ws-1");
        let sibling_ws_mod = dir.path().join("workspaces/ws-other/pkg/mod");
        let data_dir = dir.path().join(".workdata/ws-1");
        let sibling_data_mod = dir.path().join(".workdata/ws-other/pkg/mod");
        let tmp_dir = dir.path().join(".scratch/workspaces/ws-1");
        let sibling_tmp_mod = dir.path().join(".scratch/workspaces/ws-other/pkg/mod");
        let home_dir = dir.path().join("home");
        let cargo_home = dir.path().join("cargo-home");
        let home_cargo_src =
            home_dir.join(".cargo/registry/src/index.crates.io-test/home-crate/src/lib.rs");
        let rustup_home = dir.path().join("rustup-home");
        let gomodcache = dir.path().join("gomodcache");
        let gopath = dir.path().join("gopath");
        let goroot = dir.path().join("goroot");
        let outside_dir = dir.path().join("outside");
        let sensitive_gomod = outside_dir.join(".ssh/cache/download");

        let cargo_src = cargo_home
            .join("registry/src/index.crates.io-test/windows-service-0.8.1/src/service.rs");
        let cargo_git = cargo_home.join("git/checkouts/foo-123/rev/src/lib.rs");
        let cargo_creds = cargo_home.join("credentials.toml");
        let cargo_cfg = cargo_home.join("config.toml");
        let rustup_std = rustup_home.join("toolchains/stable/lib/rustlib/src/lib.rs");
        let gomod_file = gomodcache.join("example.com/pkg@v1.0.0/mod.go");
        let gopath_file = gopath.join("pkg/mod/example.com/other@v1.0.0/other.go");
        let goroot_file = goroot.join("src/fmt/print.go");
        let ssh_key = home_dir.join(".ssh/id_rsa");
        let home_secret = home_dir.join("secret.txt");
        let outside_secret = outside_dir.join("secret.txt");
        let ws_nested_mod = ws_dir.join("pkg/mod");
        let tmp_nested_mod = tmp_dir.join("pkg/mod");
        let sensitive_gomod_file = outside_dir.join(".ssh/leak.txt");

        for d in [
            &ws_dir,
            &data_dir,
            &tmp_dir,
            &outside_dir,
            &sibling_ws_mod,
            &sibling_data_mod,
            &sibling_tmp_mod,
            &ws_nested_mod,
            &tmp_nested_mod,
            &sensitive_gomod,
            &gomodcache.join("cache/download"),
        ] {
            std::fs::create_dir_all(d).unwrap();
        }
        for f in [
            &cargo_src,
            &cargo_git,
            &cargo_creds,
            &cargo_cfg,
            &home_cargo_src,
            &rustup_std,
            &gomod_file,
            &gopath_file,
            &goroot_file,
            &ssh_key,
            &home_secret,
            &outside_secret,
            &sensitive_gomod_file,
        ] {
            std::fs::create_dir_all(f.parent().unwrap()).unwrap();
        }
        std::fs::write(&cargo_src, "pub struct Service;\nSECRET_VAL").unwrap();
        std::fs::write(&cargo_git, "pub fn git_crate() {}").unwrap();
        std::fs::write(&cargo_creds, "token = \"cargo-secret\"").unwrap();
        std::fs::write(&cargo_cfg, "[registries]").unwrap();
        std::fs::write(&home_cargo_src, "pub fn home_crate() {}").unwrap();
        std::fs::write(&rustup_std, "pub mod std {}").unwrap();
        std::fs::write(&gomod_file, "package pkg").unwrap();
        std::fs::write(&gopath_file, "package other").unwrap();
        std::fs::write(&goroot_file, "package fmt").unwrap();
        std::fs::write(&ssh_key, "SSH PRIVATE KEY").unwrap();
        std::fs::write(&home_secret, "HOME SECRET").unwrap();
        std::fs::write(&outside_secret, "OUTSIDE SECRET").unwrap();
        std::fs::write(&sensitive_gomod_file, "SENSITIVE").unwrap();
        std::fs::write(sibling_ws_mod.join("s.go"), "package s").unwrap();
        std::fs::write(sibling_data_mod.join("d.go"), "package d").unwrap();
        std::fs::write(sibling_tmp_mod.join("t.go"), "package t").unwrap();
        std::fs::write(ws_nested_mod.join("w.go"), "package w").unwrap();
        std::fs::write(tmp_nested_mod.join("x.go"), "package x").unwrap();

        #[cfg(unix)]
        let (evil_symlink, dangling_symlink) = {
            let evil = cargo_home.join("registry/src/evil_link");
            let dangling = cargo_home.join("registry/src/dangling_link");
            std::os::unix::fs::symlink(&outside_secret, &evil).unwrap();
            std::os::unix::fs::symlink(outside_dir.join("missing.txt"), &dangling).unwrap();
            (evil, dangling)
        };

        let mut ws_env = BTreeMap::new();
        ws_env.insert(
            "TASKFLOW_DATA_DIR".into(),
            data_dir.to_string_lossy().to_string(),
        );
        ws_env.insert(
            "TASKFLOW_TMP_DIR".into(),
            tmp_dir.to_string_lossy().to_string(),
        );
        let mut trusted_vars = BTreeMap::new();
        trusted_vars.insert("HOME".into(), home_dir.to_string_lossy().to_string());
        trusted_vars.insert("USERPROFILE".into(), String::new());
        trusted_vars.insert(
            "CARGO_HOME".into(),
            cargo_home.to_string_lossy().to_string(),
        );
        trusted_vars.insert(
            "RUSTUP_HOME".into(),
            rustup_home.to_string_lossy().to_string(),
        );
        trusted_vars.insert(
            "GOMODCACHE".into(),
            gomodcache.to_string_lossy().to_string(),
        );
        trusted_vars.insert("GOPATH".into(), gopath.to_string_lossy().to_string());
        trusted_vars.insert("GOROOT".into(), goroot.to_string_lossy().to_string());
        let trusted_env = TrustedToolchainEnv::for_test(trusted_vars.clone());

        // [F-01] resolve_acp_path_contained must reject shell-expanded ~ / $VAR / %VAR% paths
        // instead of treating them as workspace-relative paths.
        for shell_path in [
            "~/.ssh/id_rsa",
            "~/.bashrc",
            "~root/.ssh/id_rsa",
            "$HOME/.ssh/id_rsa",
            "${CARGO_HOME}/credentials.toml",
            "$CARGO_HOME/registry/src/index.crates.io-test/windows-service-0.8.1/src/service.rs",
            "%USERPROFILE%\\.ssh\\id_rsa",
        ] {
            assert!(
                resolve_acp_path_contained(&ws_dir, &ws_env, shell_path, false).is_err(),
                "must reject shell-expanded path as workspace-relative: {shell_path}"
            );
        }
        assert!(
            resolve_acp_path_contained(
                &ws_dir,
                &ws_env,
                "$TASKFLOW_WORKSPACE_DIR/README.md",
                false
            )
            .is_ok(),
            "TASKFLOW_WORKSPACE_DIR should still resolve inside workspace"
        );

        let terminals = Arc::new(Mutex::new(HashMap::new()));
        let redactor: SharedRedactor = Arc::new(std::sync::RwLock::new(Arc::new(
            crate::runtime_resources::SecretRedactor::from_entries(&[
                taskflow_proto::ResolvedSecretEntry {
                    alias: "dep_secret".into(),
                    value: "SECRET_VAL".into(),
                },
            ]),
        )));
        let options = json!([
            { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" },
            { "optionId": "reject_always", "name": "Reject always", "kind": "reject_always" },
            { "optionId": "reject_once", "name": "Reject once", "kind": "reject_once" }
        ]);

        // Test both AutoInWorkspace and ReadOnly permission modes approve read/search on allowlisted caches,
        // including $CARGO_HOME/..., ~/.cargo/..., and $HOME/.cargo/...
        for mode in [
            AcpPermissionMode::AutoInWorkspace,
            AcpPermissionMode::ReadOnly,
        ] {
            let (event_tx, mut event_rx) = mpsc::unbounded_channel();
            let (stderr_tx, _stderr_rx) = mpsc::unbounded_channel();
            let (permission_tx, _permission_rx) = mpsc::unbounded_channel();
            let bridge = Arc::new(ActiveTurnBridge {
                permission_mode: mode,
                allow_always_keys: Arc::new(TokioMutex::new(HashSet::new())),
                event_tx,
                stderr_tx,
                permission_tx,
            });
            let slot: BridgeSlot = Arc::new(TokioRwLock::new(Some(bridge)));

            for (kind, allowed_path) in [
                ("read", cargo_src.to_string_lossy().to_string()),
                ("search", cargo_git.to_string_lossy().to_string()),
                ("read", rustup_std.to_string_lossy().to_string()),
                ("read", gomod_file.to_string_lossy().to_string()),
                ("read", gopath_file.to_string_lossy().to_string()),
                ("read", goroot_file.to_string_lossy().to_string()),
                (
                    "read",
                    "$CARGO_HOME/registry/src/index.crates.io-test/windows-service-0.8.1/src/service.rs"
                        .to_string(),
                ),
                (
                    "read",
                    "~/.cargo/registry/src/index.crates.io-test/home-crate/src/lib.rs".to_string(),
                ),
                (
                    "read",
                    "$HOME/.cargo/registry/src/index.crates.io-test/home-crate/src/lib.rs"
                        .to_string(),
                ),
            ] {
                let res = handle_permission_request(
                    &json!({
                        "toolCall": {
                            "toolCallId": "tc-ok",
                            "kind": kind,
                            "title": "read dep",
                            "locations": [{ "path": allowed_path }]
                        },
                        "options": options.clone()
                    }),
                    &ws_dir,
                    &ws_env,
                    &trusted_env,
                    &slot,
                )
                .await
                .unwrap();
                assert_eq!(
                    res["outcome"]["optionId"], "allow_once",
                    "mode={mode:?} kind={kind} path={allowed_path}"
                );
            }
            assert!(
                event_rx.try_recv().is_err(),
                "no guard event on allowed read"
            );
        }

        // fs/read_text_file succeeds via absolute, $CARGO_HOME, and ~/.cargo paths with redaction intact.
        let slot_rw: BridgeSlot = Arc::new(TokioRwLock::new(None));
        for read_path in [
            cargo_src.to_string_lossy().to_string(),
            "$CARGO_HOME/registry/src/index.crates.io-test/windows-service-0.8.1/src/service.rs"
                .to_string(),
        ] {
            let read_ok = handle_server_request_with_trusted_env(
                "fs/read_text_file",
                &json!({ "path": read_path }),
                &ws_dir,
                &ws_env,
                &trusted_env,
                &slot_rw,
                &terminals,
                &redactor,
            )
            .await
            .unwrap();
            let read_txt = read_ok["content"].as_str().unwrap();
            assert!(read_txt.contains("pub struct Service;"));
            assert!(
                !read_txt.contains("SECRET_VAL"),
                "redactor must run on toolchain cache reads"
            );
        }
        let home_read_ok = handle_server_request_with_trusted_env(
            "fs/read_text_file",
            &json!({ "path": "~/.cargo/registry/src/index.crates.io-test/home-crate/src/lib.rs" }),
            &ws_dir,
            &ws_env,
            &trusted_env,
            &slot_rw,
            &terminals,
            &redactor,
        )
        .await
        .unwrap();
        assert!(
            home_read_ok["content"]
                .as_str()
                .unwrap()
                .contains("home_crate")
        );

        for write_path in [
            cargo_src.to_string_lossy().to_string(),
            "~/.bashrc".to_string(),
            "$CARGO_HOME/credentials.toml".to_string(),
        ] {
            let write_err = handle_server_request_with_trusted_env(
                "fs/write_text_file",
                &json!({ "path": write_path, "content": "hacked" }),
                &ws_dir,
                &ws_env,
                &trusted_env,
                &slot_rw,
                &terminals,
                &redactor,
            )
            .await
            .unwrap_err();
            assert_eq!(write_err.0, -32001, "write must fail for {write_path}");
        }

        // Non-readonly edit/execute, shell-expanded secret paths, bare CARGO_HOME files, traversal, and symlinks
        // must be rejected with reject_once and emit diagnostic ToolCallUpdate on bridge.event_tx.
        let (event_tx, mut event_rx) = mpsc::unbounded_channel();
        let (stderr_tx, _stderr_rx) = mpsc::unbounded_channel();
        let (permission_tx, _permission_rx) = mpsc::unbounded_channel();
        let slot_diag: BridgeSlot = Arc::new(TokioRwLock::new(Some(Arc::new(ActiveTurnBridge {
            permission_mode: AcpPermissionMode::AutoInWorkspace,
            allow_always_keys: Arc::new(TokioMutex::new(HashSet::new())),
            event_tx,
            stderr_tx,
            permission_tx,
        }))));

        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut blocked_cases: Vec<(&str, String)> = vec![
            ("edit", cargo_src.to_string_lossy().to_string()),
            ("execute", cargo_src.to_string_lossy().to_string()),
            ("edit", "~/.bashrc".to_string()),
            ("execute", "$HOME/.ssh/id_rsa".to_string()),
            ("read", "~/.ssh/id_rsa".to_string()),
            ("read", "~/.bashrc".to_string()),
            ("read", "$HOME/.ssh/id_rsa".to_string()),
            ("read", "$CARGO_HOME/credentials.toml".to_string()),
            ("read", cargo_creds.to_string_lossy().to_string()),
            ("read", cargo_cfg.to_string_lossy().to_string()),
            ("read", ssh_key.to_string_lossy().to_string()),
            (
                "read",
                format!(
                    "{}/registry/src/../../credentials.toml",
                    cargo_home.to_string_lossy()
                ),
            ),
            (
                "read",
                format!(
                    "{}/registry/src/../nonexistent/credentials.toml",
                    cargo_home.to_string_lossy()
                ),
            ),
            ("read", outside_secret.to_string_lossy().to_string()),
        ];
        #[cfg(unix)]
        {
            blocked_cases.push(("read", evil_symlink.to_string_lossy().to_string()));
            blocked_cases.push(("read", dangling_symlink.to_string_lossy().to_string()));
        }

        for (idx, (kind, blocked_path)) in blocked_cases.into_iter().enumerate() {
            let orig_id = format!("tc-blk-{idx}");
            let res = handle_permission_request(
                &json!({
                    "toolCall": {
                        "toolCallId": orig_id,
                        "kind": kind,
                        "title": "blocked op",
                        "locations": [{ "path": blocked_path }]
                    },
                    "options": options.clone()
                }),
                &ws_dir,
                &ws_env,
                &trusted_env,
                &slot_diag,
            )
            .await
            .unwrap();
            assert_eq!(
                res["outcome"]["outcome"], "selected",
                "kind={kind} path={blocked_path}"
            );
            assert_eq!(
                res["outcome"]["optionId"], "reject_once",
                "must prefer reject_once over reject_always for {blocked_path}"
            );
            let ev = event_rx
                .try_recv()
                .expect("must emit diagnostic ToolCallUpdate");
            assert_eq!(ev.kind, SessionUpdateKind::ToolCallUpdate);
            assert_eq!(ev.payload["toolCallId"], format!("tf-perm-guard-{orig_id}"));
            assert_eq!(ev.payload["status"], "failed");
            assert!(
                ev.payload["title"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("TaskFlow 权限边界拦截")
            );

            if kind == "read" {
                let err = handle_server_request_with_trusted_env(
                    "fs/read_text_file",
                    &json!({ "path": blocked_path }),
                    &ws_dir,
                    &ws_env,
                    &trusted_env,
                    &slot_rw,
                    &terminals,
                    &redactor,
                )
                .await
                .unwrap_err();
                assert_eq!(
                    err.0, -32001,
                    "fs/read_text_file must reject {blocked_path}"
                );
            }
        }

        // [F-02] Poisoned ws_env toolchain variables MUST be completely ignored when trusted_env is clean.
        let mut poisoned_ws_env = ws_env.clone();
        poisoned_ws_env.insert(
            "GOMODCACHE".into(),
            outside_dir.to_string_lossy().to_string(),
        );
        poisoned_ws_env.insert(
            "CARGO_HOME".into(),
            outside_dir.to_string_lossy().to_string(),
        );
        poisoned_ws_env.insert("HOME".into(), outside_dir.to_string_lossy().to_string());
        let poison_res = handle_permission_request(
            &json!({
                "toolCall": {
                    "toolCallId": "tc-poison-ws-env",
                    "kind": "read",
                    "title": "read poisoned outside",
                    "locations": [{ "path": outside_secret.to_string_lossy() }]
                },
                "options": options.clone()
            }),
            &ws_dir,
            &poisoned_ws_env,
            &trusted_env,
            &slot_diag,
        )
        .await
        .unwrap();
        assert_eq!(poison_res["outcome"]["optionId"], "reject_once");
        let _ = event_rx
            .try_recv()
            .expect("diagnostic event for poisoned ws_env");
        let poison_read = handle_server_request_with_trusted_env(
            "fs/read_text_file",
            &json!({ "path": outside_secret.to_string_lossy() }),
            &ws_dir,
            &poisoned_ws_env,
            &trusted_env,
            &slot_rw,
            &terminals,
            &redactor,
        )
        .await
        .unwrap_err();
        assert_eq!(poison_read.0, -32001);

        // [F-02] Misconfigured bare GOMODCACHE (HOME, arbitrary outside_dir, sensitive .ssh, sibling ws/data/tmp)
        // must ALL be rejected even inside trusted_env.
        for (label, bad_root, probe_file) in [
            ("home", home_dir.clone(), home_secret.clone()),
            ("bare_outside", outside_dir.clone(), outside_secret.clone()),
            (
                "sensitive_ssh",
                outside_dir.join(".ssh"),
                sensitive_gomod_file.clone(),
            ),
            (
                "sibling_ws",
                sibling_ws_mod.clone(),
                sibling_ws_mod.join("s.go"),
            ),
            (
                "sibling_data",
                sibling_data_mod.clone(),
                sibling_data_mod.join("d.go"),
            ),
            (
                "sibling_tmp",
                sibling_tmp_mod.clone(),
                sibling_tmp_mod.join("t.go"),
            ),
        ] {
            let mut bad_vars = trusted_vars.clone();
            bad_vars.insert("GOMODCACHE".into(), bad_root.to_string_lossy().to_string());
            let bad_trusted = TrustedToolchainEnv::for_test(bad_vars);
            let bad_res = handle_permission_request(
                &json!({
                    "toolCall": {
                        "toolCallId": format!("tc-bad-{label}"),
                        "kind": "read",
                        "title": "bad gomodcache",
                        "locations": [{ "path": probe_file.to_string_lossy() }]
                    },
                    "options": options.clone()
                }),
                &ws_dir,
                &ws_env,
                &bad_trusted,
                &slot_diag,
            )
            .await
            .unwrap();
            assert_eq!(
                bad_res["outcome"]["optionId"], "reject_once",
                "must reject bad GOMODCACHE case {label}"
            );
            let _ = event_rx
                .try_recv()
                .expect("diagnostic event for bad GOMODCACHE");
            let bad_read = handle_server_request_with_trusted_env(
                "fs/read_text_file",
                &json!({ "path": probe_file.to_string_lossy() }),
                &ws_dir,
                &ws_env,
                &bad_trusted,
                &slot_rw,
                &terminals,
                &redactor,
            )
            .await
            .unwrap_err();
            assert_eq!(
                bad_read.0, -32001,
                "fs/read_text_file must reject bad GOMODCACHE case {label}"
            );
        }

        // [F-02] Also verify intra-workspace/tmp overlap candidate roots are excluded from allowlist.
        let mut overlap_vars = trusted_vars;
        overlap_vars.insert("GOPATH".into(), ws_dir.to_string_lossy().to_string());
        let overlap_trusted = TrustedToolchainEnv::for_test(overlap_vars);
        let overlap_roots =
            super::collect_readonly_toolchain_cache_roots(&ws_dir, &ws_env, &overlap_trusted);
        assert!(
            !overlap_roots.iter().any(|r| r.starts_with(&ws_dir)),
            "toolchain cache roots must never overlap workspace dir"
        );
        assert!(
            !overlap_roots.iter().any(|r| r.starts_with(&tmp_dir)),
            "toolchain cache roots must never overlap tmp dir"
        );
    }

    #[tokio::test]
    async fn focus_repo_mounts_blocks_out_of_scope_writes_without_mkdir_and_allows_reads() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_dir = tmp.path().join("ws");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::create_dir_all(data_dir.join("repo-a")).unwrap();
        std::fs::create_dir_all(data_dir.join("repo-b")).unwrap();
        std::fs::write(data_dir.join("repo-b").join("existing.txt"), "sibling-read").unwrap();

        let mut ws_env = BTreeMap::new();
        ws_env.insert(
            "TASKFLOW_DATA_DIR".to_string(),
            data_dir.to_string_lossy().to_string(),
        );
        ws_env.insert(
            "TASKFLOW_FOCUS_REPO_MOUNTS".to_string(),
            "repo-a".to_string(),
        );
        let (perm_tx, _perm_rx) = tokio::sync::mpsc::unbounded_channel();
        let (ev_tx, _ev_rx) = tokio::sync::mpsc::unbounded_channel();
        let (err_tx, _err_rx) = tokio::sync::mpsc::unbounded_channel();
        let slot: super::BridgeSlot = Arc::new(tokio::sync::RwLock::new(Some(Arc::new(
            super::ActiveTurnBridge {
                permission_mode: AcpPermissionMode::AutoInWorkspace,
                allow_always_keys: Arc::new(tokio::sync::Mutex::new(
                    std::collections::HashSet::new(),
                )),
                event_tx: ev_tx,
                stderr_tx: err_tx,
                permission_tx: perm_tx,
            },
        ))));
        let terms: super::TerminalMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let red: super::SharedRedactor = Arc::new(std::sync::RwLock::new(Arc::new(
            crate::runtime_resources::SecretRedactor::empty(),
        )));
        let trusted_empty = TrustedToolchainEnv::for_test(BTreeMap::new());

        // Write inside repo-a succeeds
        super::handle_server_request_with_mode(
            "fs/write_text_file",
            &json!({
                "path": data_dir.join("repo-a").join("ok.txt").to_string_lossy(),
                "content": "allowed"
            }),
            &ws_dir,
            &ws_env,
            &trusted_empty,
            &slot,
            &terms,
            &red,
            false,
        )
        .await
        .expect("write inside focus repo-a must succeed");
        assert_eq!(
            std::fs::read_to_string(data_dir.join("repo-a").join("ok.txt")).unwrap(),
            "allowed"
        );

        // Write outside focus_repos (repo-b/newdir) fails BEFORE create_dir_all
        let err = super::handle_server_request_with_mode(
            "fs/write_text_file",
            &json!({
                "path": data_dir.join("repo-b").join("newdir").join("blocked.txt").to_string_lossy(),
                "content": "nope"
            }),
            &ws_dir,
            &ws_env,
            &trusted_empty,
            &slot,
            &terms,
            &red,
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(err.0, -32003);
        assert!(err.1.contains("[FOCUS_REPO_VIOLATION]"));
        assert!(!data_dir.join("repo-b").join("newdir").exists());

        // Read outside focus_repos remains allowed
        let read_out = super::handle_server_request_with_mode(
            "fs/read_text_file",
            &json!({ "path": data_dir.join("repo-b").join("existing.txt").to_string_lossy() }),
            &ws_dir,
            &ws_env,
            &trusted_empty,
            &slot,
            &terms,
            &red,
            false,
        )
        .await
        .expect("read of sibling repo-b must remain allowed");
        assert_eq!(read_out["content"], "sibling-read");

        // Write inside workspace dir remains allowed
        super::handle_server_request_with_mode(
            "fs/write_text_file",
            &json!({ "path": "notes.md", "content": "ws-ok" }),
            &ws_dir,
            &ws_env,
            &trusted_empty,
            &slot,
            &terms,
            &red,
            false,
        )
        .await
        .expect("write inside workspace dir must remain allowed");
    }

    #[tokio::test]
    async fn focus_repo_mounts_blocks_permission_request_writes_and_allows_reads() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_dir = tmp.path().join("ws");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::create_dir_all(data_dir.join("repo-a")).unwrap();
        std::fs::create_dir_all(data_dir.join("repo-b")).unwrap();
        std::fs::write(data_dir.join("repo-b").join("existing.txt"), "ok").unwrap();

        let mut ws_env = BTreeMap::new();
        ws_env.insert(
            "TASKFLOW_DATA_DIR".to_string(),
            data_dir.to_string_lossy().to_string(),
        );
        ws_env.insert(
            "TASKFLOW_FOCUS_REPO_MOUNTS".to_string(),
            "repo-a".to_string(),
        );
        let (perm_tx, _perm_rx) = tokio::sync::mpsc::unbounded_channel();
        let (ev_tx, mut ev_rx) = tokio::sync::mpsc::unbounded_channel();
        let (err_tx, _err_rx) = tokio::sync::mpsc::unbounded_channel();
        let slot: super::BridgeSlot = Arc::new(tokio::sync::RwLock::new(Some(Arc::new(
            super::ActiveTurnBridge {
                permission_mode: AcpPermissionMode::AutoInWorkspace,
                allow_always_keys: Arc::new(tokio::sync::Mutex::new(
                    std::collections::HashSet::new(),
                )),
                event_tx: ev_tx,
                stderr_tx: err_tx,
                permission_tx: perm_tx,
            },
        ))));
        let trusted_empty = TrustedToolchainEnv::for_test(BTreeMap::new());
        let options_with_reject = json!([
            { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" },
            { "optionId": "reject_once", "name": "Reject", "kind": "reject_once" }
        ]);
        let options_no_reject = json!([
            { "optionId": "allow_once", "name": "Allow", "kind": "allow_once" }
        ]);

        // edit, delete, move targeting repo-b must be rejected with ToolCallUpdate [FOCUS_REPO_VIOLATION]
        let blocked_path = data_dir.join("repo-b").join("secret.rs");
        for kind in ["edit", "delete", "move"] {
            let res = super::handle_permission_request(
                &json!({
                    "toolCall": {
                        "toolCallId": format!("tc-{kind}"),
                        "kind": kind,
                        "title": format!("{kind} repo-b"),
                        "locations": [{ "path": blocked_path.to_string_lossy() }]
                    },
                    "options": options_with_reject
                }),
                &ws_dir,
                &ws_env,
                &trusted_empty,
                &slot,
            )
            .await
            .unwrap();
            assert_eq!(res["outcome"]["optionId"], "reject_once");
            let ev = ev_rx.try_recv().expect("must emit ToolCallUpdate warning");
            assert_eq!(ev.kind, SessionUpdateKind::ToolCallUpdate);
            assert!(
                ev.payload["rawOutput"]
                    .as_str()
                    .unwrap_or("")
                    .contains("[FOCUS_REPO_VIOLATION]")
            );
        }

        // Without reject option, outcome falls back to cancelled
        let cancelled = super::handle_permission_request(
            &json!({
                "toolCall": {
                    "toolCallId": "tc-no-reject",
                    "kind": "edit",
                    "title": "edit repo-b",
                    "locations": [{ "path": blocked_path.to_string_lossy() }]
                },
                "options": options_no_reject
            }),
            &ws_dir,
            &ws_env,
            &trusted_empty,
            &slot,
        )
        .await
        .unwrap();
        assert_eq!(cancelled["outcome"]["outcome"], "cancelled");

        // edit inside repo-a must be allowed
        let ok_edit = super::handle_permission_request(
            &json!({
                "toolCall": {
                    "toolCallId": "tc-ok-edit",
                    "kind": "edit",
                    "title": "edit repo-a",
                    "locations": [{ "path": data_dir.join("repo-a").join("ok.rs").to_string_lossy() }]
                },
                "options": options_with_reject
            }),
            &ws_dir,
            &ws_env,
            &trusted_empty,
            &slot,
        )
        .await
        .unwrap();
        assert_eq!(ok_edit["outcome"]["optionId"], "allow_once");

        // read inside repo-b must remain allowed
        let ok_read = super::handle_permission_request(
            &json!({
                "toolCall": {
                    "toolCallId": "tc-ok-read",
                    "kind": "read",
                    "title": "read repo-b",
                    "locations": [{ "path": data_dir.join("repo-b").join("existing.txt").to_string_lossy() }]
                },
                "options": options_with_reject
            }),
            &ws_dir,
            &ws_env,
            &trusted_empty,
            &slot,
        )
        .await
        .unwrap();
        assert_eq!(ok_read["outcome"]["optionId"], "allow_once");
    }
}
