use crate::messages::{WorkspaceGcMsg, WorkspacePrefetchMsg, reply_result};
use chrono::Utc;
use modorch::{prelude::*, *};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use taskflow_proto::{
    CommitReason, GcWorkspaceResponse, MigrationMode, PrefetchRequest, PrefetchResponse,
    TaskFlowError, TaskFlowResult, WorkspaceStateFile,
    topics::{AGENT_WORKSPACE_GC, AGENT_WORKSPACE_PREFETCH},
};
use tokio::{process::Command, sync::Mutex};

#[derive(Debug, Clone, Deserialize)]
pub struct GitWorkspaceConfig {
    #[serde(default = "default_workspace_root")]
    pub workspace_root: String,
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
            git_user_name: default_git_user_name(),
            git_user_email: default_git_user_email(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CheckoutOutput {
    pub workspace_dir: PathBuf,
    pub git_branch: String,
    pub checked_out_sha: String,
    pub existing_state: Option<WorkspaceStateFile>,
}

#[derive(Debug, Clone)]
pub struct CommitPushOutput {
    pub git_branch: String,
    pub git_commit_sha: String,
    pub workspace_stats: Value,
    pub state_file: WorkspaceStateFile,
}

pub struct GitWorkspaceService {
    workspace_root: PathBuf,
    git_user_name: String,
    git_user_email: String,
    task_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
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
        Self {
            workspace_root,
            git_user_name: cfg.git_user_name.clone(),
            git_user_email: cfg.git_user_email.clone(),
            task_locks: Mutex::new(HashMap::new()),
        }
    }

    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }

    pub fn epoch_dir(&self, task_id: &str, epoch: i64) -> PathBuf {
        self.workspace_root
            .join(task_id)
            .join(format!("epoch-{epoch}"))
    }

    fn cache_dir(&self, task_id: &str) -> PathBuf {
        self.workspace_root.join(".cache").join(task_id)
    }

    async fn lock_for_task(&self, task_id: &str) -> Arc<Mutex<()>> {
        let mut map = self.task_locks.lock().await;
        map.entry(task_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn git_auth_env(git_repo_url: &str, token: Option<&str>) -> Vec<(&'static str, String)> {
        if let Some(tok) = token {
            if !tok.is_empty()
                && (git_repo_url.starts_with("http://") || git_repo_url.starts_with("https://"))
            {
                return vec![
                    ("GIT_CONFIG_COUNT", "1".to_string()),
                    ("GIT_CONFIG_KEY_0", "http.extraheader".to_string()),
                    ("GIT_CONFIG_VALUE_0", format!("Authorization: Bearer {tok}")),
                ];
            }
        }
        Vec::new()
    }

    async fn run_git(
        &self,
        cwd: &Path,
        extra_env: &[(&str, String)],
        args: &[&str],
    ) -> TaskFlowResult<String> {
        let mut cmd = Command::new("git");
        cmd.current_dir(cwd);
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

    pub async fn prefetch(&self, req: &PrefetchRequest) -> TaskFlowResult<PrefetchResponse> {
        let started = Instant::now();
        let lock = self.lock_for_task(&req.task_id).await;
        let _guard = lock.lock().await;

        let cache = self.cache_dir(&req.task_id);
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
        // Try partial clone blobless fetch first per design Section 5.2, fall back to full fetch.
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

        Ok(PrefetchResponse {
            task_id: req.task_id.clone(),
            fetched_sha: sha,
            duration_ms: started.elapsed().as_millis() as u64,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn checkout(
        &self,
        task_id: &str,
        git_repo_url: &str,
        new_epoch: i64,
        checkout_sha: Option<&str>,
        git_base_ref: &str,
        mode: MigrationMode,
        scoped_git_token: Option<&str>,
    ) -> TaskFlowResult<CheckoutOutput> {
        let lock = self.lock_for_task(task_id).await;
        let _guard = lock.lock().await;

        let dir = self.epoch_dir(task_id, new_epoch);
        if dir.exists() {
            tokio::fs::remove_dir_all(&dir).await.map_err(|e| {
                TaskFlowError::GitSyncFailed(format!("clean existing epoch dir failed: {e}"))
            })?;
        }
        tokio::fs::create_dir_all(&dir)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(format!("create epoch dir failed: {e}")))?;

        let auth = Self::git_auth_env(git_repo_url, scoped_git_token);
        let dir_str = dir.to_string_lossy().to_string();
        let cache = self.cache_dir(task_id);

        if cache.join("HEAD").exists() && mode != MigrationMode::ColdRestart {
            let cache_str = cache.to_string_lossy().to_string();
            let _ = self
                .run_git(
                    self.workspace_root(),
                    &auth,
                    &[
                        "clone",
                        "--reference-if-able",
                        &cache_str,
                        git_repo_url,
                        &dir_str,
                    ],
                )
                .await;
        }
        if !dir.join(".git").exists() {
            let parent = dir.parent().unwrap_or(&self.workspace_root);
            self.run_git(parent, &auth, &["clone", git_repo_url, &dir_str])
                .await?;
        }

        self.run_git(&dir, &[], &["config", "user.name", &self.git_user_name])
            .await?;
        self.run_git(&dir, &[], &["config", "user.email", &self.git_user_email])
            .await?;

        let branch = format!("task/{task_id}/epoch-{new_epoch}");
        if mode != MigrationMode::ColdRestart {
            if let Some(sha) = checkout_sha.filter(|s| !s.is_empty()) {
                // Fetch all task epoch branches and tags in case commit is on an epoch branch.
                let _ = self
                    .run_git(
                        &dir,
                        &auth,
                        &["fetch", "origin", "+refs/heads/*:refs/remotes/origin/*"],
                    )
                    .await;
                self.run_git(&dir, &[], &["checkout", "-B", &branch, sha])
                    .await?;
            } else {
                let target_ref = format!("origin/{git_base_ref}");
                if self
                    .run_git(&dir, &[], &["checkout", "-B", &branch, &target_ref])
                    .await
                    .is_err()
                {
                    self.run_git(&dir, &[], &["checkout", "-B", &branch, git_base_ref])
                        .await?;
                }
            }
        } else {
            let target_ref = format!("origin/{git_base_ref}");
            if self
                .run_git(&dir, &[], &["checkout", "-B", &branch, &target_ref])
                .await
                .is_err()
            {
                self.run_git(&dir, &[], &["checkout", "-B", &branch, git_base_ref])
                    .await?;
            }
        }

        Self::ensure_taskflow_layout(&dir).await?;
        let checked_out_sha = self.run_git(&dir, &[], &["rev-parse", "HEAD"]).await?;
        let existing_state = Self::read_state_file(&dir).await.ok();

        Ok(CheckoutOutput {
            workspace_dir: dir,
            git_branch: branch,
            checked_out_sha,
            existing_state,
        })
    }

    pub async fn ensure_taskflow_layout(dir: &Path) -> TaskFlowResult<()> {
        tokio::fs::create_dir_all(dir.join(".taskflow"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        tokio::fs::create_dir_all(dir.join("artifacts"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;

        let gitignore_path = dir.join(".gitignore");
        let required_lines = [".taskflow/runtime.lock", "target/", "tmp_cache/", "*.log"];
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

    pub async fn read_state_file(dir: &Path) -> TaskFlowResult<WorkspaceStateFile> {
        let path = dir.join(".taskflow/state.json");
        let content = tokio::fs::read_to_string(&path).await.map_err(|e| {
            TaskFlowError::NotFound(format!("state.json not found at {:?}: {e}", path))
        })?;
        serde_json::from_str(&content).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("invalid .taskflow/state.json: {e}"))
        })
    }

    pub async fn write_state_file_atomic(
        dir: &Path,
        state: &WorkspaceStateFile,
    ) -> TaskFlowResult<()> {
        tokio::fs::create_dir_all(dir.join(".taskflow"))
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        let final_path = dir.join(".taskflow/state.json");
        let tmp_path = dir.join(".taskflow/state.json.tmp");
        let bytes =
            serde_json::to_vec_pretty(state).map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        tokio::fs::write(&tmp_path, &bytes)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        tokio::fs::rename(&tmp_path, &final_path)
            .await
            .map_err(|e| TaskFlowError::GitSyncFailed(e.to_string()))?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn commit_push(
        &self,
        task_id: &str,
        epoch: i64,
        state_seq: i64,
        default_progress_pct: u8,
        default_stage_name: &str,
        default_cursor: Value,
        reason: CommitReason,
        git_repo_url: &str,
        scoped_git_token: Option<&str>,
    ) -> TaskFlowResult<CommitPushOutput> {
        let lock = self.lock_for_task(task_id).await;
        let _guard = lock.lock().await;

        let dir = self.epoch_dir(task_id, epoch);
        Self::ensure_taskflow_layout(&dir).await?;

        // Respect any state.json written by the supervised worker process, updating epoch/seq/saved_at.
        let mut state_file = match Self::read_state_file(&dir).await {
            Ok(mut existing) => {
                existing.task_id = task_id.to_string();
                existing.epoch = epoch;
                existing.state_seq = state_seq;
                existing.saved_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
                existing
            }
            Err(_) => WorkspaceStateFile {
                schema_version: "1.0".to_string(),
                task_id: task_id.to_string(),
                epoch,
                state_seq,
                stage_name: default_stage_name.to_string(),
                progress_pct: default_progress_pct,
                session_cursor: default_cursor,
                context_variables: json!({}),
                saved_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            },
        };
        if reason == CommitReason::FinalComplete {
            state_file.progress_pct = 100;
            if state_file.stage_name.trim().is_empty() {
                state_file.stage_name = "completed".to_string();
            }
        } else {
            state_file.progress_pct = state_file.progress_pct.min(100);
        }
        Self::write_state_file_atomic(&dir, &state_file).await?;

        self.run_git(&dir, &[], &["add", "-A"]).await?;
        let dirty = self.run_git(&dir, &[], &["status", "--porcelain"]).await?;
        if !dirty.trim().is_empty() {
            let msg = format!(
                "safepoint: epoch={} seq={} prog={}%",
                epoch, state_seq, state_file.progress_pct
            );
            self.run_git(&dir, &[], &["commit", "-m", &msg]).await?;
        }

        let sha = self.run_git(&dir, &[], &["rev-parse", "HEAD"]).await?;
        let branch = format!("task/{task_id}/epoch-{epoch}");
        let refspec = format!("HEAD:refs/heads/{branch}");
        let auth = Self::git_auth_env(git_repo_url, scoped_git_token);
        self.run_git(&dir, &auth, &["push", "origin", &refspec])
            .await?;

        let workspace_stats = Self::collect_workspace_stats(&dir).await;
        Ok(CommitPushOutput {
            git_branch: branch,
            git_commit_sha: sha,
            workspace_stats,
            state_file,
        })
    }

    pub async fn reset_clean(
        &self,
        task_id: &str,
        epoch: i64,
        head_sha: &str,
    ) -> TaskFlowResult<()> {
        let lock = self.lock_for_task(task_id).await;
        let _guard = lock.lock().await;
        let dir = self.epoch_dir(task_id, epoch);
        if !dir.exists() {
            return Err(TaskFlowError::NotFound(format!(
                "workspace {:?} not found",
                dir
            )));
        }
        self.run_git(&dir, &[], &["reset", "--hard", head_sha])
            .await?;
        self.run_git(&dir, &[], &["clean", "-fd"]).await?;
        Ok(())
    }

    pub async fn remove_epoch_dir(&self, task_id: &str, obsolete_epoch: i64) -> TaskFlowResult<()> {
        let lock = self.lock_for_task(task_id).await;
        let _guard = lock.lock().await;
        let dir = self.epoch_dir(task_id, obsolete_epoch);
        if dir.exists() {
            tokio::fs::remove_dir_all(&dir)
                .await
                .map_err(|e| TaskFlowError::Internal(format!("gc remove {:?} failed: {e}", dir)))?;
        }
        Ok(())
    }

    async fn collect_workspace_stats(dir: &Path) -> Value {
        let mut files: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut stack = vec![dir.to_path_buf()];
        while let Some(curr) = stack.pop() {
            let Ok(mut rd) = tokio::fs::read_dir(&curr).await else {
                continue;
            };
            while let Ok(Some(entry)) = rd.next_entry().await {
                let name = entry.file_name();
                if name == ".git" {
                    continue;
                }
                let path = entry.path();
                if let Ok(meta) = entry.metadata().await {
                    if meta.is_dir() {
                        stack.push(path);
                    } else {
                        files += 1;
                        total_bytes += meta.len();
                    }
                }
            }
        }
        json!({
            "file_count": files,
            "total_bytes": total_bytes,
        })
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
        tokio::fs::create_dir_all(&self.config.workspace_root)
            .await
            .map_err(|e| {
                FrameworkError::InvalidConfig(format!("failed creating workspace_root: {e}"))
            })?;
        self.service = Some(Arc::new(GitWorkspaceService::new(&self.config)));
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
                let task_id = msg.0.task_id.clone();
                let epoch = msg.0.obsolete_epoch;
                let delay = Duration::from_secs(msg.0.retain_secs);
                if delay.is_zero() {
                    let _ = svc.remove_epoch_dir(&task_id, epoch).await;
                } else {
                    let _ = self.tasks.delay(
                        delay,
                        Arc::new(move |_cancel| {
                            let svc = svc.clone();
                            let task_id = task_id.clone();
                            Box::pin(async move {
                                let _ = svc.remove_epoch_dir(&task_id, epoch).await;
                                Ok(())
                            })
                        }),
                    );
                }
                reply_result(Ok(GcWorkspaceResponse {
                    scheduled: true,
                    task_id: msg.0.task_id.clone(),
                    obsolete_epoch: msg.0.obsolete_epoch,
                }))
            }
            other => Err(FrameworkError::Unroutable(other.to_string())),
        }
    }
}
