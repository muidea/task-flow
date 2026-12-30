//! v2.14 Rev.2 Phase 1 — Offline Workspace Portability (`.tfws.tar.gz`).
//!
//! Coordinates preflight checks, scrubbed bundle export, streaming bounded upload/inspect,
//! 3-storage atomic import (SQLite + BuiltinGit + draft_attachments), cancellation, audit logs,
//! and expired staging cleanup. Strictly Admin-authenticated at the HTTP layer.

use crate::agent_transport::AgentTransport;
use crate::builtin_git::BuiltinGitService;
use crate::control_http::{AppHttpError, HttpState, check_admin_auth};
use crate::draft_triage::collect_catalog_redaction_secrets;
use crate::portability_archive::{
    PortabilityBundleWriter, extract_portability_bundle_safely, hex_lower,
    validate_archive_rel_path,
};
use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chrono::{Duration as ChronoDuration, Utc};
use futures_util::StreamExt;
use modorch::ServiceHandle;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use taskflow_proto::{
    DataRepoRuntimeState, DataRepoSyncPolicy, ExportBundleManifest, ExportGitRefs, GitRepoSource,
    MigratedOutMeta, NodeAdminStatus, NodeHealthStatus, PORTABILITY_BUNDLE_SCHEMA_VERSION,
    PORTABILITY_MAX_BUNDLE_BYTES, PORTABILITY_MAX_ENTRIES, PORTABILITY_MAX_UNCOMPRESSED_BYTES,
    PortabilityDepAction, PortabilityDependencyKind, PushDataRepoRequest, PushDataRepoResponse,
    QuiesceWorkspaceRequest, QuiesceWorkspaceResponse, TaskFlowError, TaskFlowResult, Workspace,
    WorkspaceDependencyManifest, WorkspaceExportMode, WorkspaceExportPreflightRequest,
    WorkspaceExportPreflightResponse, WorkspaceExportRequest, WorkspaceGitHistoryMode,
    WorkspaceImportApplyRequest, WorkspaceImportApplyResponse, WorkspaceImportInspectResponse,
    WorkspaceListQuery, WorkspacePortabilityAudit, WorkspaceStatus,
};
use taskflow_storage::{
    AttachmentCopyPlan, TaskFlowRepo, WorkspacePortabilitySnapshot,
    portability_repo::{
        reconcile_authoritative_dependencies_from_snapshot, scrub_snapshot_secrets,
    },
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

const STAGING_TTL_HOURS: i64 = 24;
const ORPHAN_TEMP_TTL_SECS: u64 = 3600;
const EXPORT_PAUSE_WAIT_TIMEOUT: Duration = Duration::from_secs(60);
const EXPORT_PDS_PUSH_TIMEOUT: Duration = Duration::from_secs(150);

pub(crate) struct TempPathGuard {
    path: Option<PathBuf>,
}

impl TempPathGuard {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    pub(crate) fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempPathGuard {
    fn drop(&mut self) {
        if let Some(p) = self.path.take() {
            let _ = fs::remove_file(&p);
        }
    }
}

pub(crate) struct BuiltExportBundle {
    pub(crate) path: PathBuf,
    pub(crate) bundle_sha256: String,
    pub(crate) bundle_size: u64,
    pub(crate) redaction_hits: u64,
    pub(crate) exported_at: String,
    pub(crate) temp_guard: TempPathGuard,
}

#[derive(Clone)]
pub(crate) struct PortabilityCoordinator {
    repo_handle: ServiceHandle<TaskFlowRepo>,
    git_handle: ServiceHandle<BuiltinGitService>,
    transport: AgentTransport,
    control_advertise_url: Option<String>,
    draft_attachments_dir: PathBuf,
    staging_root: PathBuf,
    admin_api_token: String,
    cluster_token: String,
}

impl PortabilityCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        repo_handle: ServiceHandle<TaskFlowRepo>,
        git_handle: ServiceHandle<BuiltinGitService>,
        transport: AgentTransport,
        control_advertise_url: Option<String>,
        draft_attachments_dir: PathBuf,
        admin_api_token: String,
        cluster_token: String,
    ) -> Self {
        let staging_root = draft_attachments_dir
            .parent()
            .unwrap_or(&draft_attachments_dir)
            .join("portability-staging");
        Self {
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            draft_attachments_dir,
            staging_root,
            admin_api_token,
            cluster_token,
        }
    }

    fn safe_staging_subdir(&self, rel: &str) -> TaskFlowResult<PathBuf> {
        let clean = validate_archive_rel_path(rel)?;
        if clean.contains('/') {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid staging dir name '{rel}'"
            )));
        }
        Ok(self.staging_root.join(clean))
    }

    fn short_id(prefix: &str) -> String {
        let raw = Uuid::new_v4().simple().to_string();
        format!("{prefix}-{}", raw[..10].to_ascii_uppercase())
    }

    fn ws_pds_layout_mode(ws: &Workspace) -> Option<String> {
        ws.process_data_store.as_ref().map(|pds| {
            if pds.is_multi_repo() {
                "MULTI_REPO".to_string()
            } else {
                "SINGLE_REPO".to_string()
            }
        })
    }

    fn pds_writable_repos_dirty_summary(ws: &Workspace) -> (bool, String) {
        let Some(ref pds) = ws.process_data_store else {
            return (true, "未配置数据仓库（PDS）".to_string());
        };
        if pds.is_multi_repo() {
            let mut dirty = Vec::new();
            for r in pds.effective_repos() {
                if r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                    continue;
                }
                let st = ws
                    .data_repos_state
                    .iter()
                    .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id));
                let dc = st.map(|s| s.dirty_count).unwrap_or(0);
                if dc > 0 {
                    dirty.push(format!("{} (dirty={dc})", r.repo_id));
                }
            }
            if dirty.is_empty() {
                (true, "所有可写数据仓当前无未提交改动".to_string())
            } else {
                (
                    false,
                    format!("存在未提交改动的可写数据仓：{}", dirty.join(", ")),
                )
            }
        } else if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
            (true, "只读数据仓（READ_ONLY_PULL）免推送校验".to_string())
        } else if ws.data_repo_dirty_count > 0 {
            (
                false,
                format!("数据仓存在 {} 处未提交改动", ws.data_repo_dirty_count),
            )
        } else {
            (true, "数据仓当前干净".to_string())
        }
    }

    async fn collect_all_redaction_secrets(
        &self,
        repo: &TaskFlowRepo,
        source_secrets: &[String],
    ) -> Vec<String> {
        let mut secrets = source_secrets.to_vec();
        if let Ok(all_ws) = repo.list_workspaces(&WorkspaceListQuery::default()).await {
            secrets.extend(collect_catalog_redaction_secrets(repo, &all_ws).await);
        }
        if self.admin_api_token.trim().chars().count() >= 4 {
            secrets.push(self.admin_api_token.trim().to_string());
        }
        if self.cluster_token.trim().chars().count() >= 4 {
            secrets.push(self.cluster_token.trim().to_string());
        }
        secrets.retain(|s| s.trim().chars().count() >= 4);
        secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        secrets.dedup();
        secrets
    }

    async fn estimate_attachment_bytes(&self, snapshot: &WorkspacePortabilitySnapshot) -> u64 {
        let att_root = self.draft_attachments_dir.clone();
        let rels: Vec<(String, u64)> = snapshot
            .draft_attachments
            .iter()
            .map(|row| {
                let rel = row
                    .get("storage_rel_path")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let sz = row.get("size_bytes").and_then(|v| v.as_u64()).unwrap_or(0);
                (rel, sz)
            })
            .collect();
        tokio::task::spawn_blocking(move || {
            let mut total = 0u64;
            for (rel, fallback_sz) in rels {
                if !rel.is_empty()
                    && let Ok(clean) = validate_archive_rel_path(&rel)
                    && let Ok(m) = fs::metadata(att_root.join(clean))
                {
                    total = total.saturating_add(m.len());
                } else {
                    total = total.saturating_add(fallback_sz);
                }
            }
            total
        })
        .await
        .unwrap_or(0)
    }

    async fn wait_existing_pause_quiescing(
        &self,
        repo: &TaskFlowRepo,
        ws_id: &str,
    ) -> TaskFlowResult<()> {
        let deadline = tokio::time::Instant::now() + EXPORT_PAUSE_WAIT_TIMEOUT;
        loop {
            let ws = repo.get_workspace(ws_id).await?;
            let Some(ref node_id) = ws.assigned_node_id else {
                return Ok(());
            };
            if !repo.is_workspace_pause_quiescing_any(node_id, ws_id) {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{ws_id}' is still pause-quiescing on node '{node_id}'; retry shortly"
                )));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Synchronously quiesces a bound Agent runtime via `/agent/v1/workspaces/{ws_id}/quiesce`,
    /// waiting for final Git checkpoint & data-repo flush before snapshotting (F-01).
    /// Returns `Ok(true)` if the Agent returned 404 (already unloaded), `Ok(false)` on 2xx quiesce.
    async fn quiesce_workspace_sync(
        &self,
        repo: &TaskFlowRepo,
        ws: &Workspace,
        node_id: &str,
    ) -> TaskFlowResult<bool> {
        let effective_adv = self
            .transport
            .resolve_control_base_for_node(self.control_advertise_url.as_deref(), node_id)
            .await;
        let (repo_url, _, raw_tok) = crate::state_ledger::resolve_git_activation_source_async(
            Some(&self.git_handle),
            &ws.git_source,
            &ws.workspace_id,
            node_id,
            ws.current_epoch,
            effective_adv.as_deref(),
        )
        .await;
        let scoped_tok =
            crate::resource_sync::resolve_external_git_token(repo, &ws.git_source, raw_tok).await;
        let resolved_pds = crate::resource_sync::resolve_workspace_pds_for_agent(
            repo,
            ws.process_data_store.as_ref(),
        )
        .await;
        let q_req = QuiesceWorkspaceRequest {
            workspace_id: ws.workspace_id.clone(),
            work_dir: Some(ws.work_dir.clone()),
            epoch: ws.current_epoch,
            instance_token: ws.instance_token.clone().unwrap_or_default(),
            retention_policy: ws.retention_policy.clone(),
            git_repo_url: repo_url,
            scoped_git_token: scoped_tok,
            timeout_sec: EXPORT_PAUSE_WAIT_TIMEOUT.as_secs(),
            reason: Some("pre-export migrate quiesce (v2.14 portability)".to_string()),
            process_data_store: resolved_pds,
        };
        let url_path = format!("/agent/v1/workspaces/{}/quiesce", ws.workspace_id);
        let resp = self
            .transport
            .post_json(
                node_id,
                &url_path,
                &q_req,
                Some(EXPORT_PAUSE_WAIT_TIMEOUT + Duration::from_secs(30)),
            )
            .await
            .map_err(|e| {
                TaskFlowError::Conflict(format!(
                    "cannot migrate workspace '{}': synchronous quiesce on node '{node_id}' failed: {e}",
                    ws.workspace_id
                ))
            })?;
        let status = resp.status();
        let bytes = resp.bytes().await.map_err(|e| {
            TaskFlowError::Conflict(format!(
                "cannot migrate workspace '{}': failed reading quiesce response from node '{node_id}': {e}",
                ws.workspace_id
            ))
        })?;
        if status == StatusCode::NOT_FOUND {
            return Ok(true);
        }
        if !status.is_success() {
            let text = String::from_utf8_lossy(&bytes);
            return Err(TaskFlowError::Conflict(format!(
                "cannot migrate workspace '{}': node '{node_id}' quiesce returned {status}: {text}",
                ws.workspace_id
            )));
        }
        let q_resp: QuiesceWorkspaceResponse = serde_json::from_slice(&bytes).map_err(|e| {
            TaskFlowError::Conflict(format!(
                "cannot migrate workspace '{}': invalid quiesce response from node '{node_id}': {e}",
                ws.workspace_id
            ))
        })?;
        if !q_resp.sealed_data_repos.is_empty() || q_resp.data_repo_branch.is_some() {
            let merged_states: Vec<DataRepoRuntimeState> = q_resp
                .sealed_data_repos
                .iter()
                .map(|sr| {
                    let prev_st = ws
                        .data_repos_state
                        .iter()
                        .find(|s| s.repo_id.eq_ignore_ascii_case(&sr.repo_id));
                    DataRepoRuntimeState {
                        repo_id: sr.repo_id.clone(),
                        mount_path: sr.mount_path.clone(),
                        branch: sr
                            .branch
                            .clone()
                            .or_else(|| prev_st.and_then(|p| p.branch.clone())),
                        head_sha: sr
                            .commit_sha
                            .clone()
                            .or_else(|| prev_st.and_then(|p| p.head_sha.clone())),
                        dirty_count: sr.dirty_count,
                        disk_used_mb: prev_st.map(|p| p.disk_used_mb).unwrap_or(0),
                        archive_warning: if !sr.skipped_read_only
                            && matches!(
                                sr.sync_policy,
                                DataRepoSyncPolicy::AutoCommitPush
                                    | DataRepoSyncPolicy::RequireCleanAndPush
                            ) {
                            None
                        } else {
                            prev_st.and_then(|p| p.archive_warning.clone())
                        },
                    }
                })
                .collect();
            let merged_dirty_total = merged_states
                .iter()
                .fold(0u32, |acc, s| acc.saturating_add(s.dirty_count));
            repo.update_workspace_data_repos_state(
                &ws.workspace_id,
                None,
                q_resp.data_repo_branch.as_deref(),
                q_resp.final_data_commit_sha.as_deref(),
                merged_dirty_total,
                ws.data_disk_used_mb,
                (!merged_states.is_empty()).then_some(merged_states.as_slice()),
            )
            .await?;
        }
        Ok(false)
    }

    async fn enforce_migrate_pds_gate(
        &self,
        repo: &TaskFlowRepo,
        ws: &Workspace,
        agent_quiesce_unloaded: bool,
    ) -> TaskFlowResult<()> {
        let Some(ref pds) = ws.process_data_store else {
            return Ok(());
        };
        let writable_repos: Vec<_> = if pds.is_multi_repo() {
            pds.effective_repos()
                .into_iter()
                .filter(|r| r.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
                .collect()
        } else if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
            return Ok(());
        } else {
            Vec::new()
        };
        if pds.is_multi_repo() && writable_repos.is_empty() {
            return Ok(());
        }

        if agent_quiesce_unloaded {
            let (clean, msg) = Self::pds_writable_repos_dirty_summary(ws);
            if !clean {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot migrate workspace '{}': agent runtime already unloaded and {msg}",
                    ws.workspace_id
                )));
            }
            return Ok(());
        }

        let Some(node_id) = ws.assigned_node_id.as_deref() else {
            let (clean, msg) = Self::pds_writable_repos_dirty_summary(ws);
            if !clean {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot migrate workspace '{}': {msg}",
                    ws.workspace_id
                )));
            }
            return Ok(());
        };

        let node_online = match repo.get_node(node_id).await {
            Ok(nv) => {
                nv.node.admin_status == NodeAdminStatus::Online
                    && nv.node.health_status == NodeHealthStatus::Healthy
                    && self.transport.is_node_schedulable_transport(&nv.node).await
            }
            Err(_) => false,
        };

        if !node_online {
            let (clean, msg) = Self::pds_writable_repos_dirty_summary(ws);
            if !clean {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot migrate workspace '{}': assigned node '{node_id}' is offline and {msg}",
                    ws.workspace_id
                )));
            }
            return Ok(());
        }

        let resolved_pds = crate::resource_sync::resolve_workspace_pds_for_agent(repo, Some(pds))
            .await
            .unwrap_or_else(|| pds.clone());
        let push_req = PushDataRepoRequest {
            workspace_id: ws.workspace_id.clone(),
            work_dir: Some(ws.work_dir.clone()),
            epoch: ws.current_epoch,
            instance_token: ws.instance_token.clone().unwrap_or_default(),
            process_data_store: resolved_pds,
            message: Some("pre-export portability flush (v2.14)".to_string()),
            repo_id: None,
            enforce_sync_policy: true,
        };
        let url_path = format!("/agent/v1/workspaces/{}/data-repo/push", ws.workspace_id);
        let resp = self
            .transport
            .post_json(node_id, &url_path, &push_req, Some(EXPORT_PDS_PUSH_TIMEOUT))
            .await
            .map_err(|e| e.into_taskflow_error("pre-export data-repo push failed"))?;
        let status = resp.status();
        let bytes = resp.bytes().await.map_err(|e| {
            TaskFlowError::Internal(format!("read pre-export data-repo push response: {e}"))
        })?;
        if !status.is_success() {
            let text = String::from_utf8_lossy(&bytes).to_string();
            return Err(TaskFlowError::Conflict(format!(
                "pre-export data-repo push failed ({status}): {text}"
            )));
        }
        let parsed: PushDataRepoResponse = serde_json::from_slice(&bytes).map_err(|e| {
            TaskFlowError::Internal(format!("decode pre-export data-repo push response: {e}"))
        })?;

        let mut blocked = Vec::new();
        if pds.is_multi_repo() {
            for op in &parsed.results {
                let pol = pds
                    .effective_repos()
                    .into_iter()
                    .find(|r| r.repo_id.eq_ignore_ascii_case(&op.repo_id))
                    .map(|r| r.sync_policy)
                    .unwrap_or(DataRepoSyncPolicy::AutoCommitPush);
                let is_ro =
                    pol == DataRepoSyncPolicy::ReadOnlyPull || op.status == "SKIPPED_READ_ONLY";
                if matches!(op.status.as_str(), "FAILED" | "ERROR")
                    || (!is_ro && op.dirty_count > 0)
                {
                    let detail = op
                        .message
                        .as_deref()
                        .filter(|m| !m.trim().is_empty())
                        .unwrap_or(op.status.as_str());
                    blocked.push(format!(
                        "{} (dirty={}, status={}, {detail})",
                        op.repo_id, op.dirty_count, op.status
                    ));
                }
            }
            if blocked.is_empty() && parsed.failed_count > 0 {
                blocked.push(format!(
                    "{} repositories failed pre-export push",
                    parsed.failed_count
                ));
            }
        } else if parsed.failed_count > 0 || parsed.dirty_count > 0 {
            blocked.push(format!(
                "data repo push incomplete (failed={}, dirty={})",
                parsed.failed_count, parsed.dirty_count
            ));
        }

        if !blocked.is_empty() {
            return Err(TaskFlowError::Conflict(format!(
                "cannot migrate workspace '{}': writable data repos not clean/pushed: {}",
                ws.workspace_id,
                blocked.join("; ")
            )));
        }
        Ok(())
    }

    pub(crate) async fn preflight_export(
        &self,
        ws_id: &str,
        req: WorkspaceExportPreflightRequest,
    ) -> TaskFlowResult<WorkspaceExportPreflightResponse> {
        let lease = self
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let git = self
            .git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(ws_id).await?;
        let (snapshot, dep_manifest, _, downstream_consumers_count) =
            lease.export_workspace_portability_data(ws_id).await?;

        let snap_bytes = serde_json::to_vec(&snapshot)
            .map(|v| v.len() as u64)
            .unwrap_or(0);
        let dep_bytes = serde_json::to_vec(&dep_manifest)
            .map(|v| v.len() as u64)
            .unwrap_or(0);
        let att_bytes = self.estimate_attachment_bytes(&snapshot).await;
        let git_bytes = git
            .inspect_repo_objects_health(ws_id)
            .await
            .map(|h| h.loose_bytes.saturating_add(h.pack_bytes))
            .unwrap_or(0);
        let estimated_bundle_bytes = snap_bytes
            .saturating_add(dep_bytes)
            .saturating_add(att_bytes)
            .saturating_add(git_bytes);

        let (pds_writable_clean, pds_check_message) = Self::pds_writable_repos_dirty_summary(&ws);
        let mut blockers = Vec::new();
        let mut warnings = Vec::new();

        if req.export_mode == WorkspaceExportMode::Migrate {
            match ws.status {
                WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput => {
                    blockers.push(format!(
                        "工作区当前处于 {} 状态；迁出前请先暂停，或在导出时勾选自动暂停",
                        ws.status.as_str()
                    ));
                }
                WorkspaceStatus::Migrating => {
                    blockers.push("工作区正在执行节点迁移，无法同时导出迁出".to_string());
                }
                _ => {}
            }
            if !pds_writable_clean {
                warnings.push(format!(
                    "{pds_check_message}（执行迁出时将尝试自动推送校验；MANUAL_PUSH_ONLY 仓需先手动推送）"
                ));
            }
            if downstream_consumers_count > 0 {
                warnings.push(format!(
                    "有 {downstream_consumers_count} 个下游工作区依赖该工作区的共享上下文导出；迁出后源工作区保留为暂停态，目标侧导入后导出默认处于关闭状态"
                ));
            }
        } else if matches!(
            ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
        ) {
            warnings.push(
                "当前为活跃态克隆导出（CLONE），仅捕获快照时刻状态且不暂停源工作区".to_string(),
            );
        }

        if let Some(ref note) = dep_manifest.source_exports_downstream_note {
            warnings.push(note.clone());
        }

        if !dep_manifest.items.is_empty() {
            let req_creds = dep_manifest
                .items
                .iter()
                .filter(|d| d.required_for_activation)
                .count();
            if req_creds > 0 {
                warnings.push(format!(
                    "检测到 {req_creds} 项激活必需的凭证引用；导入包不包含任何明文密钥，需在目标集群重新绑定"
                ));
            }
        }

        Ok(WorkspaceExportPreflightResponse {
            workspace_id: ws.workspace_id,
            workspace_status: ws.status.as_str().to_string(),
            estimated_bundle_bytes,
            pds_writable_clean,
            pds_check_message,
            dependencies: dep_manifest.items,
            downstream_consumers_count,
            warnings,
            blockers,
        })
    }

    pub(crate) async fn prepare_migrate_source_quiesce_and_pds(
        &self,
        lease: &TaskFlowRepo,
        ws_id: &str,
        auto_pause: bool,
    ) -> TaskFlowResult<(Workspace, bool, bool)> {
        let mut ws = lease.get_workspace(ws_id).await?;
        if ws.status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{ws_id}' is currently MIGRATING"
            )));
        }

        if matches!(
            ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
        ) && !auto_pause
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{ws_id}' is {}; pause first or pass auto_pause=true",
                ws.status.as_str()
            )));
        }

        let mut agent_isolated = true;
        let mut node_quiesced = false;
        let mut agent_quiesce_unloaded = false;
        if let Some(node_id) = ws.assigned_node_id.clone() {
            if lease.is_workspace_pause_quiescing_any(&node_id, ws_id) {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{ws_id}' is still pause-quiescing on node '{node_id}'; retry shortly"
                )));
            }
            let node_opt = lease.get_node(&node_id).await.ok();
            match node_opt {
                None => {
                    agent_isolated = true;
                }
                Some(ref nv) if taskflow_proto::is_sim_endpoint(&nv.node.endpoint) => {
                    agent_isolated = true;
                }
                Some(ref nv)
                    if nv.node.admin_status == NodeAdminStatus::Online
                        && nv.node.health_status != NodeHealthStatus::Unreachable
                        && self.transport.is_tunnel_connected(&node_id).await =>
                {
                    let _pq_guard = lease.enter_workspace_pause_quiescing(&node_id, ws_id);
                    agent_quiesce_unloaded =
                        self.quiesce_workspace_sync(lease, &ws, &node_id).await?;
                    node_quiesced = true;
                    agent_isolated = true;
                }
                Some(_) => {
                    if matches!(
                        ws.status,
                        WorkspaceStatus::Active
                            | WorkspaceStatus::AwaitingInput
                            | WorkspaceStatus::Idle
                            | WorkspaceStatus::Blocked
                    ) {
                        return Err(TaskFlowError::Conflict(format!(
                            "cannot migrate workspace '{ws_id}': assigned node '{node_id}' is offline and runtime isolation cannot be confirmed"
                        )));
                    }
                    // Already PAUSED/COMPLETED on an offline real node: keep assigned_node_id
                    // and instance_token intact until the node confirms isolation.
                    agent_isolated = false;
                }
            }
            ws = lease.get_workspace(ws_id).await?;
        }
        if let Ok(gl) = self.git_handle.acquire() {
            match crate::state_ledger::reconcile_orphan_builtin_git_head_if_needed(
                lease,
                &gl,
                &ws,
                None,
                crate::state_ledger::ReconcileTrigger::ReattachOrOffline,
            )
            .await
            {
                Ok(Some(reconciled)) => ws = reconciled,
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %ws.workspace_id,
                        error = %err,
                        "orphan BuiltinGit head reconcile failed before portability export; continuing with current ledger"
                    );
                }
            }
        }
        self.enforce_migrate_pds_gate(lease, &ws, agent_quiesce_unloaded)
            .await?;
        ws = lease.get_workspace(ws_id).await?;
        Ok((ws, agent_isolated, node_quiesced))
    }

    pub(crate) async fn build_export_bundle_artifact(
        &self,
        ws_id: &str,
        export_mode: WorkspaceExportMode,
        git_history_mode: WorkspaceGitHistoryMode,
    ) -> TaskFlowResult<BuiltExportBundle> {
        let lease = self
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let git = self
            .git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let mut ws = lease.get_workspace(ws_id).await?;
        if export_mode == WorkspaceExportMode::Clone && ws.status != WorkspaceStatus::Migrating {
            let has_live_online_agent = match ws.assigned_node_id.as_deref() {
                Some(node_id) => match lease.get_node(node_id).await.ok() {
                    Some(ref nv) => {
                        !taskflow_proto::is_sim_endpoint(&nv.node.endpoint)
                            && nv.node.admin_status == NodeAdminStatus::Online
                            && nv.node.health_status != NodeHealthStatus::Unreachable
                            && self.transport.is_tunnel_connected(node_id).await
                    }
                    None => false,
                },
                None => false,
            };
            let trigger =
                if matches!(
                    ws.status,
                    WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
                ) || (matches!(ws.status, WorkspaceStatus::Idle | WorkspaceStatus::Blocked)
                    && has_live_online_agent)
                {
                    crate::state_ledger::ReconcileTrigger::ConcurrentWriteRetry
                } else {
                    crate::state_ledger::ReconcileTrigger::ReattachOrOffline
                };
            match crate::state_ledger::reconcile_orphan_builtin_git_head_if_needed(
                &lease, &git, &ws, None, trigger,
            )
            .await
            {
                Ok(Some(reconciled)) => ws = reconciled,
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %ws.workspace_id,
                        error = %err,
                        "orphan BuiltinGit head reconcile failed before clone export; continuing with current ledger"
                    );
                }
            }
        }
        let (mut snapshot, mut dep_manifest, source_secrets, _) =
            lease.export_workspace_portability_data(ws_id).await?;
        let secrets = self
            .collect_all_redaction_secrets(&lease, &source_secrets)
            .await;
        let redaction_hits = scrub_snapshot_secrets(&mut snapshot, &mut dep_manifest, &secrets);

        let effective_git_source: GitRepoSource = snapshot
            .workspace
            .get("git_source_json")
            .and_then(serde_json::Value::as_str)
            .and_then(|raw| serde_json::from_str::<GitRepoSource>(raw).ok())
            .unwrap_or_else(|| ws.git_source.clone());
        let default_branch = {
            let base_ref = match &effective_git_source {
                GitRepoSource::BuiltinManaged { base_ref }
                | GitRepoSource::External { base_ref, .. } => base_ref.as_str(),
            };
            let trimmed = base_ref.trim();
            if trimmed.is_empty() {
                "master".to_string()
            } else {
                trimmed.to_string()
            }
        };
        let (head_branch, head_commit_sha) =
            extract_export_head_anchor_from_snapshot(&snapshot, ws_id, ws.current_epoch);
        let (pack_bytes, git_refs) =
            if matches!(effective_git_source, GitRepoSource::BuiltinManaged { .. }) {
                git.export_portability_pack_with_head(
                    ws_id,
                    &default_branch,
                    head_branch.as_deref(),
                    head_commit_sha.as_deref(),
                    git_history_mode,
                )
                .await?
            } else {
                (
                    Vec::new(),
                    ExportGitRefs {
                        default_branch: default_branch.clone(),
                        ..Default::default()
                    },
                )
            };

        let now_str = Utc::now().to_rfc3339();
        let origin_ws_name = snapshot
            .workspace
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or(&ws.name)
            .to_string();
        let origin_owner_group = snapshot
            .workspace
            .get("owner_group")
            .and_then(|v| v.as_str())
            .unwrap_or(&ws.owner_group)
            .to_string();
        let git_source_kind = match effective_git_source {
            GitRepoSource::BuiltinManaged { .. } => "BUILTIN",
            GitRepoSource::External { .. } => "EXTERNAL",
        }
        .to_string();
        let manifest = ExportBundleManifest {
            bundle_schema_version: PORTABILITY_BUNDLE_SCHEMA_VERSION,
            min_taskflow_version: env!("CARGO_PKG_VERSION").to_string(),
            source_taskflow_version: env!("CARGO_PKG_VERSION").to_string(),
            exported_at: now_str.clone(),
            export_mode,
            git_history_mode,
            origin_workspace_id: ws.workspace_id.clone(),
            origin_workspace_name: origin_ws_name,
            origin_owner_group,
            git_source_kind,
            pds_layout_mode: Self::ws_pds_layout_mode(&ws),
            counts: snapshot.counts(),
            redaction_hits,
            bundle_digest_sha256: String::new(),
        };

        let exports_dir = self.staging_root.join("exports");
        let bundle_path = exports_dir.join(format!("exp-{}.tfws.tar.gz", Uuid::new_v4().simple()));
        let temp_guard = TempPathGuard::new(bundle_path.clone());
        let att_root = self.draft_attachments_dir.clone();
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)
            .map_err(|e| TaskFlowError::Internal(format!("serialize manifest: {e}")))?;
        let dep_bytes = serde_json::to_vec_pretty(&dep_manifest)
            .map_err(|e| TaskFlowError::Internal(format!("serialize dependency manifest: {e}")))?;
        let snap_bytes = serde_json::to_vec(&snapshot)
            .map_err(|e| TaskFlowError::Internal(format!("serialize snapshot: {e}")))?;
        let refs_bytes = serde_json::to_vec_pretty(&git_refs)
            .map_err(|e| TaskFlowError::Internal(format!("serialize git refs: {e}")))?;

        let att_rels: Vec<String> = snapshot
            .draft_attachments
            .iter()
            .filter_map(|r| r.get("storage_rel_path").and_then(|v| v.as_str()))
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();

        let bundle_path_bg = bundle_path.clone();
        let (bundle_sha256, bundle_size) =
            tokio::task::spawn_blocking(move || -> TaskFlowResult<(String, u64)> {
                let mut writer = PortabilityBundleWriter::create(&bundle_path_bg)?;
                writer.add_bytes("manifest.json", &manifest_bytes)?;
                writer.add_bytes("dependency_manifest.json", &dep_bytes)?;
                writer.add_bytes("workspace_snapshot.json", &snap_bytes)?;
                writer.add_bytes("git/repo.pack", &pack_bytes)?;
                writer.add_bytes("git/refs.json", &refs_bytes)?;
                for rel in att_rels {
                    let clean = validate_archive_rel_path(&rel)?;
                    let src = att_root.join(&clean);
                    if !src.is_file() {
                        return Err(TaskFlowError::NotFound(format!(
                            "draft attachment file missing on disk: '{clean}'"
                        )));
                    }
                    writer.add_file(&format!("attachments/{clean}"), &src)?;
                }
                writer.finish()
            })
            .await
            .map_err(|e| TaskFlowError::Internal(format!("bundle build task failed: {e}")))??;

        Ok(BuiltExportBundle {
            path: bundle_path,
            bundle_sha256,
            bundle_size,
            redaction_hits,
            exported_at: now_str,
            temp_guard,
        })
    }

    pub(crate) async fn wait_existing_pause_quiescing_public(
        &self,
        lease: &TaskFlowRepo,
        ws_id: &str,
    ) -> TaskFlowResult<()> {
        self.wait_existing_pause_quiescing(lease, ws_id).await
    }

    pub(crate) async fn execute_export(
        &self,
        ws_id: &str,
        req: WorkspaceExportRequest,
    ) -> TaskFlowResult<Response> {
        let lease = self
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

        // For MIGRATE exports, drain any in-flight async pause_quiescing BEFORE acquiring
        // workspace_dispatch_lock (avoids AB-BA deadlock with state_ledger's async pause task).
        if req.export_mode == WorkspaceExportMode::Migrate {
            self.wait_existing_pause_quiescing(&lease, ws_id).await?;
        }
        let _dispatch_guard = if req.export_mode == WorkspaceExportMode::Migrate {
            Some(lease.acquire_workspace_dispatch_lock(ws_id).await)
        } else {
            None
        };

        let (ws, agent_isolated) = if req.export_mode == WorkspaceExportMode::Migrate {
            let (ws, iso, _node_quiesced) = self
                .prepare_migrate_source_quiesce_and_pds(&lease, ws_id, req.auto_pause)
                .await?;
            (ws, iso)
        } else {
            let ws = lease.get_workspace(ws_id).await?;
            if ws.status == WorkspaceStatus::Migrating {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{ws_id}' is currently MIGRATING"
                )));
            }
            (ws, true)
        };

        let mut built = self
            .build_export_bundle_artifact(ws_id, req.export_mode, req.git_history_mode)
            .await?;
        let now_str = built.exported_at.clone();
        let bundle_sha256 = built.bundle_sha256.clone();
        let bundle_size = built.bundle_size;
        let redaction_hits = built.redaction_hits;

        if req.export_mode == WorkspaceExportMode::Migrate {
            let meta = MigratedOutMeta {
                mode: WorkspaceExportMode::Migrate,
                migrated_at: now_str.clone(),
                target_cluster_label: req
                    .target_cluster_label
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
                target_workspace_id: None,
                bundle_digest_sha256: Some(bundle_sha256.clone()),
                transfer_channel: "OFFLINE_BUNDLE".to_string(),
            };
            lease
                .mark_workspace_migrated_out(ws_id, ws.version, ws.status, agent_isolated, &meta)
                .await?;
        }

        let audit = WorkspacePortabilityAudit {
            audit_id: Self::short_id("PAUD"),
            direction: "EXPORT".to_string(),
            channel: "OFFLINE_BUNDLE".to_string(),
            workspace_id: ws.workspace_id.clone(),
            origin_workspace_id: ws.workspace_id.clone(),
            export_mode: req.export_mode.as_str().to_string(),
            git_history_mode: req.git_history_mode.as_str().to_string(),
            bundle_sha256: Some(bundle_sha256.clone()),
            redaction_hits,
            id_remap_json: "{}".to_string(),
            dependency_mapping_json: "[]".to_string(),
            result_status: "SUCCEEDED".to_string(),
            error_message: None,
            created_at: now_str,
        };
        if let Err(err) = lease.insert_portability_audit(&audit).await {
            tracing::warn!(error = %err, workspace_id = ws_id, "failed inserting export portability audit");
        }

        let bundle_path = built.path.clone();
        let mut file = tokio::fs::File::open(&bundle_path)
            .await
            .map_err(|e| TaskFlowError::Internal(format!("reopen bundle for stream: {e}")))?;
        built.temp_guard.disarm();
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(8);
        tokio::spawn(async move {
            let _cleanup = TempPathGuard::new(bundle_path);
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                match file.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx
                            .send(Ok(Bytes::copy_from_slice(&buf[..n])))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err)).await;
                        break;
                    }
                }
            }
        });
        let filename = format!(
            "{}-{}.tfws.tar.gz",
            ws.workspace_id,
            req.export_mode.as_str().to_ascii_lowercase()
        );
        let mut resp = Response::new(Body::from_stream(ReceiverStream::new(rx)));
        *resp.status_mut() = StatusCode::OK;
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/gzip"),
        );
        if let Ok(hv) = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\"")) {
            resp.headers_mut().insert(header::CONTENT_DISPOSITION, hv);
        }
        if let Ok(hv) = HeaderValue::from_str(&bundle_sha256) {
            resp.headers_mut().insert("x-taskflow-bundle-sha256", hv);
        }
        if let Ok(hv) = HeaderValue::from_str(&bundle_size.to_string()) {
            resp.headers_mut().insert(header::CONTENT_LENGTH, hv);
        }
        resp.headers_mut().insert(
            "x-taskflow-redaction-hits",
            HeaderValue::from_str(&redaction_hits.to_string())
                .unwrap_or_else(|_| HeaderValue::from_static("0")),
        );
        Ok(resp)
    }

    pub(crate) async fn inspect_import(
        &self,
        body: Body,
    ) -> TaskFlowResult<WorkspaceImportInspectResponse> {
        let uploads_dir = self.staging_root.join("uploads");
        tokio::fs::create_dir_all(&uploads_dir)
            .await
            .map_err(|e| TaskFlowError::Internal(format!("create portability uploads dir: {e}")))?;
        let upload_path = uploads_dir.join(format!("up-{}.tfws.tar.gz", Uuid::new_v4().simple()));
        let _upload_guard = TempPathGuard::new(upload_path.clone());

        let mut out_file = tokio::fs::File::create(&upload_path)
            .await
            .map_err(|e| TaskFlowError::Internal(format!("create upload temp bundle: {e}")))?;
        let mut hasher = Sha256::new();
        let mut received = 0u64;
        let mut stream = body.into_data_stream();
        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res.map_err(|e| {
                TaskFlowError::InvalidRequest(format!("failed reading import bundle body: {e}"))
            })?;
            received = received.saturating_add(chunk.len() as u64);
            if received > PORTABILITY_MAX_BUNDLE_BYTES {
                return Err(TaskFlowError::PayloadTooLarge(format!(
                    "import bundle exceeds max size limit ({PORTABILITY_MAX_BUNDLE_BYTES} bytes)"
                )));
            }
            hasher.update(&chunk);
            out_file
                .write_all(&chunk)
                .await
                .map_err(|e| TaskFlowError::Internal(format!("write upload temp bundle: {e}")))?;
        }
        out_file
            .flush()
            .await
            .map_err(|e| TaskFlowError::Internal(format!("flush upload temp bundle: {e}")))?;
        drop(out_file);
        if received == 0 {
            return Err(TaskFlowError::InvalidRequest(
                "import bundle body is empty".into(),
            ));
        }
        let bundle_sha256 = hex_lower(&hasher.finalize());

        let staging_id = Self::short_id("STG");
        let staging_dir = self.staging_root.join(&staging_id);
        let upload_bg = upload_path.clone();
        let staging_bg = staging_dir.clone();
        tokio::task::spawn_blocking(move || {
            extract_portability_bundle_safely(
                &upload_bg,
                &staging_bg,
                PORTABILITY_MAX_UNCOMPRESSED_BYTES,
                PORTABILITY_MAX_ENTRIES,
            )
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("extract bundle task failed: {e}")))??;

        let staging_parse = staging_dir.clone();
        let parse_res = tokio::task::spawn_blocking(move || {
            let res: TaskFlowResult<(
                ExportBundleManifest,
                WorkspaceDependencyManifest,
                WorkspacePortabilitySnapshot,
            )> = (|| {
                let manifest_raw =
                    fs::read_to_string(staging_parse.join("manifest.json")).map_err(|_| {
                        TaskFlowError::InvalidRequest("bundle missing manifest.json".into())
                    })?;
                let dep_raw = fs::read_to_string(staging_parse.join("dependency_manifest.json"))
                    .map_err(|_| {
                        TaskFlowError::InvalidRequest(
                            "bundle missing dependency_manifest.json".into(),
                        )
                    })?;
                let snap_raw = fs::read_to_string(staging_parse.join("workspace_snapshot.json"))
                    .map_err(|_| {
                        TaskFlowError::InvalidRequest(
                            "bundle missing workspace_snapshot.json".into(),
                        )
                    })?;
                if !staging_parse.join("git/repo.pack").is_file() {
                    return Err(TaskFlowError::InvalidRequest(
                        "bundle missing git/repo.pack".into(),
                    ));
                }
                if !staging_parse.join("git/refs.json").is_file() {
                    return Err(TaskFlowError::InvalidRequest(
                        "bundle missing git/refs.json".into(),
                    ));
                }
                let manifest: ExportBundleManifest =
                    serde_json::from_str(&manifest_raw).map_err(|e| {
                        TaskFlowError::InvalidRequest(format!("invalid manifest.json: {e}"))
                    })?;
                if manifest.bundle_schema_version > PORTABILITY_BUNDLE_SCHEMA_VERSION {
                    return Err(TaskFlowError::Conflict(format!(
                        "unsupported future bundle_schema_version {} (max supported: {PORTABILITY_BUNDLE_SCHEMA_VERSION})",
                        manifest.bundle_schema_version
                    )));
                }
                let dep_manifest: WorkspaceDependencyManifest = serde_json::from_str(&dep_raw)
                    .map_err(|e| {
                        TaskFlowError::InvalidRequest(format!(
                            "invalid dependency_manifest.json: {e}"
                        ))
                    })?;
                let snapshot: WorkspacePortabilitySnapshot = serde_json::from_str(&snap_raw)
                    .map_err(|e| {
                        TaskFlowError::InvalidRequest(format!(
                            "invalid workspace_snapshot.json: {e}"
                        ))
                    })?;
                let _refs: ExportGitRefs = serde_json::from_str(
                    &fs::read_to_string(staging_parse.join("git/refs.json")).map_err(|_| {
                        TaskFlowError::InvalidRequest("bundle unreadable git/refs.json".into())
                    })?,
                )
                .map_err(|e| {
                    TaskFlowError::InvalidRequest(format!("invalid git/refs.json: {e}"))
                })?;
                let dep_manifest =
                    reconcile_authoritative_dependencies_from_snapshot(&snapshot, &dep_manifest)?;
                Ok((manifest, dep_manifest, snapshot))
            })();
            if res.is_err() {
                let _ = fs::remove_dir_all(&staging_parse);
            }
            res
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("parse bundle task failed: {e}")))?;

        let (mut manifest, dep_manifest, snapshot) = parse_res?;
        manifest.bundle_digest_sha256 = bundle_sha256.clone();

        let lease = self
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let (ws_conflict, conflicting_ids) = match lease.check_import_id_conflicts(&snapshot).await
        {
            Ok(v) => v,
            Err(e) => {
                let dir_rm = staging_dir.clone();
                let _ = tokio::task::spawn_blocking(move || fs::remove_dir_all(&dir_rm)).await;
                return Err(e);
            }
        };

        let mut warnings = Vec::new();
        let mut blockers = Vec::new();
        if ws_conflict || !conflicting_ids.is_empty() {
            warnings.push(format!(
                "检测到 {} 处 ID 冲突；请使用 REMAP_IDS 策略导入，或清理目标侧冲突后使用 KEEP_IDS",
                conflicting_ids.len()
            ));
        }
        if let Some(profile_id) = snapshot
            .workspace
            .get("default_acp_profile")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && let Ok(nodes) = lease.list_nodes().await
        {
            let available = nodes.iter().any(|nv| {
                nv.node
                    .host_info
                    .agent_profiles
                    .iter()
                    .any(|ap| ap.id.eq_ignore_ascii_case(profile_id) && ap.available)
            });
            if !available {
                warnings.push(format!(
                    "目标集群当前没有可用的 ACP Profile '{profile_id}'；导入后可在工作区配置中重新选择"
                ));
            }
        }
        let req_creds = dep_manifest
            .items
            .iter()
            .filter(|d| d.required_for_activation)
            .count();
        if req_creds > 0 {
            warnings.push(format!(
                "该工作区有 {req_creds} 项激活必需凭证需在导入时重新绑定（REBIND），否则默认阻止导入或需勾选暂不绑定并禁止启动"
            ));
        }
        if let Some(ref note) = dep_manifest.source_exports_downstream_note {
            warnings.push(note.clone());
        }
        if manifest.bundle_schema_version == 0 {
            blockers.push("bundle_schema_version 无效（为 0）".to_string());
        }

        let expires_at = (Utc::now() + ChronoDuration::hours(STAGING_TTL_HOURS)).to_rfc3339();
        let manifest_json = serde_json::to_string(&manifest)
            .map_err(|e| TaskFlowError::Internal(format!("serialize manifest_json: {e}")))?;
        let dep_json = serde_json::to_string(&dep_manifest)
            .map_err(|e| TaskFlowError::Internal(format!("serialize dep_manifest_json: {e}")))?;
        {
            let dir_rm = staging_dir.clone();
            if let Err(err) = lease
                .create_import_staging(
                    &staging_id,
                    &staging_id,
                    &bundle_sha256,
                    &manifest.origin_workspace_id,
                    manifest.export_mode.as_str(),
                    &manifest_json,
                    &dep_json,
                    &expires_at,
                )
                .await
            {
                let _ = tokio::task::spawn_blocking(move || fs::remove_dir_all(&dir_rm)).await;
                return Err(err);
            }
        }

        Ok(WorkspaceImportInspectResponse {
            staging_id,
            expires_at,
            manifest,
            workspace_id_conflict: ws_conflict,
            conflicting_ids,
            dependencies: dep_manifest.items,
            warnings,
            blockers,
        })
    }

    pub(crate) async fn apply_import(
        &self,
        staging_id: &str,
        req: WorkspaceImportApplyRequest,
    ) -> TaskFlowResult<WorkspaceImportApplyResponse> {
        self.apply_import_with_channel(staging_id, req, "OFFLINE_BUNDLE")
            .await
    }

    pub(crate) async fn apply_import_with_channel(
        &self,
        staging_id: &str,
        req: WorkspaceImportApplyRequest,
        channel: &str,
    ) -> TaskFlowResult<WorkspaceImportApplyResponse> {
        let lease = self
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let git = self
            .git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

        let staging = lease.get_import_staging(staging_id).await?.ok_or_else(|| {
            TaskFlowError::NotFound(format!("import staging '{staging_id}' not found"))
        })?;
        if staging.status != "INSPECTED" {
            return Err(TaskFlowError::Conflict(format!(
                "import staging '{staging_id}' is in status '{}' and cannot be applied",
                staging.status
            )));
        }
        let claimed = lease.try_claim_import_staging_applying(staging_id).await?;
        if !claimed {
            return Err(TaskFlowError::Conflict(format!(
                "import staging '{staging_id}' is already being applied"
            )));
        }

        let staging_dir = match self.safe_staging_subdir(&staging.staging_dir_rel) {
            Ok(d) => d,
            Err(e) => {
                let _ = lease
                    .finish_import_staging(staging_id, "FAILED", None)
                    .await;
                return Err(e);
            }
        };

        let staging_manifest_json = staging.manifest_json.clone();
        let staging_dep_json = staging.dependency_manifest_json.clone();
        let staging_load_dir = staging_dir.clone();
        let load_res = tokio::task::spawn_blocking(move || {
            let manifest: ExportBundleManifest = serde_json::from_str(&staging_manifest_json)
                .map_err(|e| TaskFlowError::Internal(format!("parse staging manifest: {e}")))?;
            let dep_manifest: WorkspaceDependencyManifest = serde_json::from_str(&staging_dep_json)
                .map_err(|e| {
                    TaskFlowError::Internal(format!("parse staging dependency manifest: {e}"))
                })?;
            let snap_raw = fs::read_to_string(staging_load_dir.join("workspace_snapshot.json"))
                .map_err(|e| TaskFlowError::Internal(format!("read staging snapshot: {e}")))?;
            let snapshot: WorkspacePortabilitySnapshot = serde_json::from_str(&snap_raw)
                .map_err(|e| TaskFlowError::Internal(format!("parse staging snapshot: {e}")))?;
            let refs_raw = fs::read_to_string(staging_load_dir.join("git/refs.json"))
                .map_err(|e| TaskFlowError::Internal(format!("read staging git refs: {e}")))?;
            let git_refs: ExportGitRefs = serde_json::from_str(&refs_raw)
                .map_err(|e| TaskFlowError::Internal(format!("parse staging git refs: {e}")))?;
            let pack_bytes = fs::read(staging_load_dir.join("git/repo.pack"))
                .map_err(|e| TaskFlowError::Internal(format!("read staging git pack: {e}")))?;
            // Pre-validate attachment files exist in staging bundle before touching DB or target dirs.
            for row in &snapshot.draft_attachments {
                if let Some(rel) = row.get("storage_rel_path").and_then(|v| v.as_str())
                    && !rel.is_empty()
                {
                    let clean = validate_archive_rel_path(rel)?;
                    if !staging_load_dir.join("attachments").join(&clean).is_file() {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "bundle missing attachment file 'attachments/{clean}'"
                        )));
                    }
                }
            }
            Ok::<_, TaskFlowError>((manifest, dep_manifest, snapshot, git_refs, pack_bytes))
        })
        .await
        .map_err(|e| TaskFlowError::Internal(format!("load staging task failed: {e}")))?;

        let (manifest, dep_manifest, snapshot, git_refs, pack_bytes) = match load_res {
            Ok(v) => v,
            Err(e) => {
                let _ = lease
                    .finish_import_staging(staging_id, "FAILED", None)
                    .await;
                return Err(e);
            }
        };

        let default_branch = if git_refs.default_branch.trim().is_empty() {
            "master"
        } else {
            git_refs.default_branch.trim()
        };

        // Step 1: Preflight conflicts, authoritative deps, REBIND targets, and compute
        // deterministic target IDs & attachment copy plans BEFORE mutating disk media (F-04).
        let plan = match lease
            .preflight_import_apply_plan(&snapshot, &dep_manifest, &req)
            .await
        {
            Ok(p) => p,
            Err(err) => {
                let next_status = match err {
                    TaskFlowError::Conflict(_) | TaskFlowError::InvalidRequest(_) => "INSPECTED",
                    _ => "FAILED",
                };
                let _ = lease
                    .finish_import_staging(staging_id, next_status, None)
                    .await;
                return Err(err);
            }
        };

        // Step 2 (Disk A): ONLY for BUILTIN_MANAGED repos, prepare and commit bare repo BEFORE SQLite
        // commit so AutoScheduler/HTTP never observe a workspace missing its Git repo (F-04).
        let mut effective_git_refs = git_refs.clone();
        let staged_repo_dir = staging_dir.join("repo-staged.git");
        let mut committed_git_repo = false;
        if plan.is_builtin_git {
            if let Err(err) = git
                .prepare_staged_import_repo(
                    &staged_repo_dir,
                    default_branch,
                    &pack_bytes,
                    &git_refs,
                )
                .await
            {
                let rm_dir = staged_repo_dir.clone();
                let _ = tokio::task::spawn_blocking(move || fs::remove_dir_all(&rm_dir)).await;
                let _ = lease
                    .finish_import_staging(staging_id, "FAILED", None)
                    .await;
                self.record_import_failure_audit(
                    &lease,
                    &plan.target_ws_id,
                    &manifest,
                    &staging,
                    &err,
                )
                .await;
                return Err(err);
            }

            let snapshot_head_sha = snapshot
                .workspace
                .get("head_commit_sha")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let pkg_sha_opt = effective_git_refs
                .packaged_head_commit_sha
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let orig_sha_opt = git_refs
                .original_head_commit_sha
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let head_verify_err: Option<TaskFlowError> = match manifest.git_history_mode {
                WorkspaceGitHistoryMode::FullHistory => {
                    if let Some(snap_sha) = snapshot_head_sha {
                        match git
                            .staged_repo_contains_commit(&staged_repo_dir, snap_sha)
                            .await
                        {
                            Ok(true) => {
                                if pkg_sha_opt
                                    .as_deref()
                                    .is_some_and(|p| !p.eq_ignore_ascii_case(snap_sha))
                                {
                                    tracing::warn!(
                                        workspace_id = %plan.target_ws_id,
                                        snapshot_head = %snap_sha,
                                        packaged_head = ?pkg_sha_opt,
                                        "preserving snapshot authoritative head_commit_sha over legacy FULL_HISTORY git/refs.json"
                                    );
                                }
                                effective_git_refs.packaged_head_commit_sha =
                                    Some(snap_sha.to_string());
                                None
                            }
                            Ok(false) => Some(TaskFlowError::InvalidRequest(format!(
                                "FULL_HISTORY bundle is missing authoritative head commit '{snap_sha}' in git/repo.pack"
                            ))),
                            Err(err) => Some(err),
                        }
                    } else if let Some(ref pkg_sha) = pkg_sha_opt {
                        match git
                            .staged_repo_contains_commit(&staged_repo_dir, pkg_sha)
                            .await
                        {
                            Ok(true) => None,
                            Ok(false) => Some(TaskFlowError::InvalidRequest(format!(
                                "FULL_HISTORY bundle is missing packaged head commit '{pkg_sha}' in git/repo.pack"
                            ))),
                            Err(err) => Some(err),
                        }
                    } else {
                        None
                    }
                }
                WorkspaceGitHistoryMode::HeadSnapshot => {
                    if let Some(snap_sha) = snapshot_head_sha {
                        match orig_sha_opt {
                            None => Some(TaskFlowError::InvalidRequest(format!(
                                "HEAD_SNAPSHOT bundle is missing original_head_commit_sha for workspace authoritative head '{snap_sha}'; upgrade source node or re-export with FULL_HISTORY"
                            ))),
                            Some(orig_sha) if !orig_sha.eq_ignore_ascii_case(snap_sha) => {
                                Some(TaskFlowError::InvalidRequest(format!(
                                    "HEAD_SNAPSHOT bundle snapshotted commit '{orig_sha}' instead of workspace authoritative head '{snap_sha}'; upgrade source node or re-export with FULL_HISTORY"
                                )))
                            }
                            Some(_) => match pkg_sha_opt {
                                None => Some(TaskFlowError::InvalidRequest(format!(
                                    "HEAD_SNAPSHOT bundle is missing packaged_head_commit_sha for workspace authoritative head '{snap_sha}'"
                                ))),
                                Some(ref pkg_sha) => match git
                                    .staged_repo_contains_commit(&staged_repo_dir, pkg_sha)
                                    .await
                                {
                                    Ok(true) => None,
                                    Ok(false) => Some(TaskFlowError::InvalidRequest(format!(
                                        "HEAD_SNAPSHOT bundle is missing packaged head commit '{pkg_sha}' in git/repo.pack"
                                    ))),
                                    Err(err) => Some(err),
                                },
                            },
                        }
                    } else if let Some(ref pkg_sha) = pkg_sha_opt {
                        match git
                            .staged_repo_contains_commit(&staged_repo_dir, pkg_sha)
                            .await
                        {
                            Ok(true) => None,
                            Ok(false) => Some(TaskFlowError::InvalidRequest(format!(
                                "HEAD_SNAPSHOT bundle is missing packaged head commit '{pkg_sha}' in git/repo.pack"
                            ))),
                            Err(err) => Some(err),
                        }
                    } else {
                        None
                    }
                }
            };
            if let Some(err) = head_verify_err {
                let rm_dir = staged_repo_dir.clone();
                let _ = tokio::task::spawn_blocking(move || fs::remove_dir_all(&rm_dir)).await;
                let _ = lease
                    .finish_import_staging(staging_id, "FAILED", None)
                    .await;
                self.record_import_failure_audit(
                    &lease,
                    &plan.target_ws_id,
                    &manifest,
                    &staging,
                    &err,
                )
                .await;
                return Err(err);
            }

            if let Err(err) = git
                .commit_staged_import_repo(&plan.target_ws_id, &staged_repo_dir)
                .await
            {
                let rm_dir = staged_repo_dir.clone();
                let _ = tokio::task::spawn_blocking(move || fs::remove_dir_all(&rm_dir)).await;
                let _ = lease
                    .finish_import_staging(staging_id, "FAILED", None)
                    .await;
                self.record_import_failure_audit(
                    &lease,
                    &plan.target_ws_id,
                    &manifest,
                    &staging,
                    &err,
                )
                .await;
                return Err(err);
            }
            committed_git_repo = true;
        }

        // Step 3 (Disk B): Stage & commit attachments via spawn_blocking BEFORE SQLite commit.
        let att_stage_dir = self
            .draft_attachments_dir
            .join(format!(".importing-{staging_id}"));
        let bundle_att_dir = staging_dir.join("attachments");
        let att_stage_bg = att_stage_dir.clone();
        let final_att_root = self.draft_attachments_dir.clone();
        let att_plans_bg = plan.att_plans.clone();
        let att_commit_res =
            tokio::task::spawn_blocking(move || -> TaskFlowResult<Vec<PathBuf>> {
                Self::stage_attachment_files(&bundle_att_dir, &att_stage_bg, &att_plans_bg)?;
                Self::commit_staged_attachment_files(&att_stage_bg, &final_att_root, &att_plans_bg)
            })
            .await
            .map_err(|e| TaskFlowError::Internal(format!("attachment commit task failed: {e}")));

        let committed_att_paths = match att_commit_res {
            Ok(Ok(paths)) => paths,
            Ok(Err(err)) | Err(err) => {
                let rm_stage = att_stage_dir.clone();
                let _ = tokio::task::spawn_blocking(move || fs::remove_dir_all(&rm_stage)).await;
                if committed_git_repo {
                    let _ = git.delete_repo(&plan.target_ws_id).await;
                }
                let _ = lease
                    .finish_import_staging(staging_id, "FAILED", None)
                    .await;
                self.record_import_failure_audit(
                    &lease,
                    &plan.target_ws_id,
                    &manifest,
                    &staging,
                    &err,
                )
                .await;
                return Err(err);
            }
        };

        // Step 4 (SQLite LAST): Workspace only becomes visible to AutoScheduler/HTTP once all
        // disk media (BuiltinGit if applicable + draft attachments) are already committed.
        let (mut ws, id_remap, pending_creds, _att_plans, warnings) = match lease
            .apply_workspace_portability_import_atomic(
                &snapshot,
                &dep_manifest,
                &effective_git_refs,
                &req,
                Some(&plan),
                false,
            )
            .await
        {
            Ok(v) => v,
            Err(err) => {
                let rm_stage = att_stage_dir.clone();
                let rm_root = self.draft_attachments_dir.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    Self::remove_committed_attachment_files(&committed_att_paths, &rm_root);
                    let _ = fs::remove_dir_all(&rm_stage);
                })
                .await;
                if committed_git_repo {
                    let _ = git.delete_repo(&plan.target_ws_id).await;
                }
                let next_status = match err {
                    TaskFlowError::Conflict(_) | TaskFlowError::InvalidRequest(_) => "INSPECTED",
                    _ => "FAILED",
                };
                let _ = lease
                    .finish_import_staging(staging_id, next_status, None)
                    .await;
                self.record_import_failure_audit(
                    &lease,
                    &plan.target_ws_id,
                    &manifest,
                    &staging,
                    &err,
                )
                .await;
                return Err(err);
            }
        };

        // Recompute shared_context_digest if any shared-context binding was rebound (F-07).
        let has_sc_rebind = req.dependency_mappings.iter().any(|m| {
            m.action == PortabilityDepAction::Rebind
                && dep_manifest.items.iter().any(|d| {
                    d.dep_key == m.dep_key
                        && matches!(
                            d.kind,
                            Some(
                                PortabilityDependencyKind::SharedKnowledgePack
                                    | PortabilityDependencyKind::UpstreamWorkspaceExport
                            )
                        )
                })
        });
        if has_sc_rebind {
            match crate::shared_context_sync::resolve_workspace_shared_context(
                &lease,
                Some(&*git),
                &ws,
                None,
            )
            .await
            {
                Ok(eval) => {
                    if let Err(err) = lease
                        .set_workspace_shared_context_digest(
                            &ws.workspace_id,
                            eval.payload.bundle_digest.as_deref(),
                        )
                        .await
                    {
                        tracing::warn!(error = %err, workspace_id = %ws.workspace_id, "failed persisting recomputed shared_context_digest after import");
                    } else if let Ok(refreshed) = lease.get_workspace(&ws.workspace_id).await {
                        ws = refreshed;
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, workspace_id = %ws.workspace_id, "failed recomputing shared_context_digest after import");
                }
            }
        }

        // Finalize staging cleanup & audit record via spawn_blocking.
        let rm_att_stage = att_stage_dir.clone();
        let rm_staging_dir = staging_dir.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = fs::remove_dir_all(&rm_att_stage);
            let _ = fs::remove_dir_all(&rm_staging_dir);
        })
        .await;
        if let Err(err) = lease
            .finish_import_staging(staging_id, "APPLIED", Some(&ws.workspace_id))
            .await
        {
            tracing::warn!(error = %err, staging_id, "failed marking import staging APPLIED");
        }

        let audit_id = Self::short_id("PAUD");
        let audit = WorkspacePortabilityAudit {
            audit_id: audit_id.clone(),
            direction: "IMPORT".to_string(),
            channel: channel.to_string(),
            workspace_id: ws.workspace_id.clone(),
            origin_workspace_id: manifest.origin_workspace_id.clone(),
            export_mode: manifest.export_mode.as_str().to_string(),
            git_history_mode: manifest.git_history_mode.as_str().to_string(),
            bundle_sha256: Some(staging.bundle_sha256.clone()),
            redaction_hits: manifest.redaction_hits,
            id_remap_json: serde_json::to_string(&id_remap).unwrap_or_else(|_| "{}".into()),
            dependency_mapping_json: serde_json::to_string(&req.dependency_mappings)
                .unwrap_or_else(|_| "[]".into()),
            result_status: "SUCCEEDED".to_string(),
            error_message: None,
            created_at: Utc::now().to_rfc3339(),
        };
        if let Err(err) = lease.insert_portability_audit(&audit).await {
            tracing::warn!(error = %err, workspace_id = ws.workspace_id, "failed inserting import portability audit");
        }

        Ok(WorkspaceImportApplyResponse {
            workspace: ws,
            id_remap,
            warnings,
            pending_required_credentials: pending_creds,
            audit_id,
        })
    }

    async fn record_import_failure_audit(
        &self,
        lease: &TaskFlowRepo,
        ws_id: &str,
        manifest: &ExportBundleManifest,
        staging: &taskflow_storage::PortabilityImportStagingRow,
        err: &TaskFlowError,
    ) {
        let audit = WorkspacePortabilityAudit {
            audit_id: Self::short_id("PAUD"),
            direction: "IMPORT".to_string(),
            channel: "OFFLINE_BUNDLE".to_string(),
            workspace_id: ws_id.to_string(),
            origin_workspace_id: manifest.origin_workspace_id.clone(),
            export_mode: manifest.export_mode.as_str().to_string(),
            git_history_mode: manifest.git_history_mode.as_str().to_string(),
            bundle_sha256: Some(staging.bundle_sha256.clone()),
            redaction_hits: manifest.redaction_hits,
            id_remap_json: "{}".to_string(),
            dependency_mapping_json: "[]".to_string(),
            result_status: "FAILED_ROLLED_BACK".to_string(),
            error_message: Some(err.to_string()),
            created_at: Utc::now().to_rfc3339(),
        };
        let _ = lease.insert_portability_audit(&audit).await;
    }

    fn stage_attachment_files(
        bundle_att_root: &Path,
        stage_dir: &Path,
        plans: &[AttachmentCopyPlan],
    ) -> TaskFlowResult<()> {
        if plans.is_empty() {
            return Ok(());
        }
        fs::create_dir_all(stage_dir)
            .map_err(|e| TaskFlowError::Internal(format!("create attachment staging dir: {e}")))?;
        for plan in plans {
            let old_rel = validate_archive_rel_path(&plan.old_storage_rel_path)?;
            let new_rel = validate_archive_rel_path(&plan.new_storage_rel_path)?;
            let src = bundle_att_root.join(&old_rel);
            let dst = stage_dir.join(&new_rel);
            if let Some(parent) = dst.parent() {
                fs::create_dir_all(parent).map_err(|e| {
                    TaskFlowError::Internal(format!("create attachment staging parent: {e}"))
                })?;
            }
            let mut src_f = File::open(&src).map_err(|e| {
                TaskFlowError::Internal(format!("open staged bundle attachment '{old_rel}': {e}"))
            })?;
            let mut dst_f = File::create(&dst).map_err(|e| {
                TaskFlowError::Internal(format!("create temp attachment '{new_rel}': {e}"))
            })?;
            std::io::copy(&mut src_f, &mut dst_f).map_err(|e| {
                TaskFlowError::Internal(format!("copy attachment '{old_rel}': {e}"))
            })?;
            dst_f.flush().map_err(|e| {
                TaskFlowError::Internal(format!("flush temp attachment '{new_rel}': {e}"))
            })?;
        }
        Ok(())
    }

    fn remove_committed_attachment_files(paths: &[PathBuf], final_root: &Path) {
        for p in paths {
            let _ = fs::remove_file(p);
            if let Some(parent) = p.parent()
                && parent != final_root
                && fs::read_dir(parent)
                    .map(|mut d| d.next().is_none())
                    .unwrap_or(false)
            {
                let _ = fs::remove_dir(parent);
            }
        }
    }

    fn commit_staged_attachment_files(
        stage_dir: &Path,
        final_root: &Path,
        plans: &[AttachmentCopyPlan],
    ) -> TaskFlowResult<Vec<PathBuf>> {
        if plans.is_empty() {
            return Ok(Vec::new());
        }
        let mut committed: Vec<PathBuf> = Vec::with_capacity(plans.len());
        let res = (|| -> TaskFlowResult<()> {
            for plan in plans {
                let new_rel = validate_archive_rel_path(&plan.new_storage_rel_path)?;
                let src = stage_dir.join(&new_rel);
                let dst = final_root.join(&new_rel);
                if dst.exists() {
                    return Err(TaskFlowError::Conflict(format!(
                        "draft attachment destination already exists: '{new_rel}'"
                    )));
                }
                if let Some(parent) = dst.parent() {
                    fs::create_dir_all(parent).map_err(|e| {
                        TaskFlowError::Internal(format!("create attachment dir: {e}"))
                    })?;
                }
                if fs::rename(&src, &dst).is_err() {
                    fs::copy(&src, &dst).map_err(|e| {
                        TaskFlowError::Internal(format!(
                            "copy attachment to final '{new_rel}': {e}"
                        ))
                    })?;
                    let _ = fs::remove_file(&src);
                }
                committed.push(dst);
            }
            Ok(())
        })();
        if let Err(err) = res {
            Self::remove_committed_attachment_files(&committed, final_root);
            return Err(err);
        }
        Ok(committed)
    }

    pub(crate) async fn cancel_import_staging(&self, staging_id: &str) -> TaskFlowResult<()> {
        let lease = self
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        if let Some(row) = lease.get_import_staging(staging_id).await?
            && row.status == "APPLYING"
        {
            return Err(TaskFlowError::Conflict(format!(
                "cannot cancel import staging '{staging_id}' while APPLYING"
            )));
        }
        if let Some(rel) = lease.delete_import_staging(staging_id).await?
            && let Ok(dir) = self.safe_staging_subdir(&rel)
        {
            let _ = tokio::task::spawn_blocking(move || fs::remove_dir_all(&dir)).await;
        }
        Ok(())
    }

    pub(crate) async fn recover_orphaned_applying_stagings_on_startup(&self) -> usize {
        let lease = match self.repo_handle.acquire() {
            Ok(l) => l,
            Err(err) => {
                tracing::warn!(error = %err, "portability startup recovery could not acquire repo");
                return 0;
            }
        };
        let dirs = match lease.recover_orphaned_applying_import_stagings().await {
            Ok(d) => d,
            Err(err) => {
                tracing::warn!(error = %err, "portability recover_orphaned_applying_import_stagings failed");
                return 0;
            }
        };
        let count = dirs.len();
        let staging_root = self.staging_root.clone();
        let att_root = self.draft_attachments_dir.clone();
        let _ = tokio::task::spawn_blocking(move || {
            for rel in dirs {
                if let Ok(clean) = validate_archive_rel_path(&rel)
                    && !clean.contains('/')
                {
                    let dir = staging_root.join(&clean);
                    if dir.exists()
                        && let Err(err) = fs::remove_dir_all(&dir)
                    {
                        tracing::warn!(error = %err, dir = %dir.display(), "failed removing orphaned APPLYING staging dir");
                    }
                    let att_tmp = att_root.join(format!(".importing-{clean}"));
                    if att_tmp.exists() {
                        let _ = fs::remove_dir_all(&att_tmp);
                    }
                }
            }
        })
        .await;
        count
    }

    pub(crate) async fn list_audits(
        &self,
        ws_id: &str,
    ) -> TaskFlowResult<Vec<WorkspacePortabilityAudit>> {
        let lease = self
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.list_portability_audits(ws_id).await
    }

    pub(crate) async fn sweep_expired_stagings_once(&self) {
        let lease = match self.repo_handle.acquire() {
            Ok(l) => l,
            Err(err) => {
                tracing::warn!(error = %err, "portability staging sweeper could not acquire repo");
                return;
            }
        };
        sweep_expired_import_stagings_at_root(
            &lease,
            &self.staging_root,
            &self.draft_attachments_dir,
        )
        .await;
    }
}

pub async fn sweep_expired_import_stagings_at_root(
    repo: &TaskFlowRepo,
    staging_root: &Path,
    draft_attachments_dir: &Path,
) {
    let now_iso = Utc::now().to_rfc3339();
    let dirs = match repo.purge_expired_import_stagings(&now_iso).await {
        Ok(d) => d,
        Err(err) => {
            tracing::warn!(error = %err, "portability purge_expired_import_stagings failed");
            Vec::new()
        }
    };
    let staging_root_bg = staging_root.to_path_buf();
    let att_root_bg = draft_attachments_dir.to_path_buf();
    let _ = tokio::task::spawn_blocking(move || {
        for rel in dirs {
            if let Ok(clean) = validate_archive_rel_path(&rel)
                && !clean.contains('/')
            {
                let dir = staging_root_bg.join(&clean);
                if dir.exists()
                    && let Err(err) = fs::remove_dir_all(&dir)
                {
                    tracing::warn!(error = %err, dir = %dir.display(), "failed removing expired import staging dir");
                }
                let att_tmp = att_root_bg.join(format!(".importing-{clean}"));
                if att_tmp.exists() {
                    let _ = fs::remove_dir_all(&att_tmp);
                }
            }
        }
        let cutoff = SystemTime::now()
            .checked_sub(Duration::from_secs(ORPHAN_TEMP_TTL_SECS))
            .unwrap_or(SystemTime::UNIX_EPOCH);
        for sub in ["uploads", "exports"] {
            let dir = staging_root_bg.join(sub);
            if let Ok(entries) = fs::read_dir(&dir) {
                for entry in entries.flatten() {
                    let p = entry.path();
                    if let Ok(meta) = entry.metadata()
                        && meta.is_file()
                        && meta.modified().map(|m| m < cutoff).unwrap_or(false)
                    {
                        let _ = fs::remove_file(&p);
                    }
                }
            }
        }
        if let Ok(entries) = fs::read_dir(&att_root_bg) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                if let Some(s) = name.to_str()
                    && s.starts_with(".importing-")
                    && let Ok(meta) = entry.metadata()
                    && meta.is_dir()
                    && meta.modified().map(|m| m < cutoff).unwrap_or(false)
                {
                    let _ = fs::remove_dir_all(entry.path());
                }
            }
        }
    })
    .await;
}

// ============================================================================
// Admin-only HTTP handlers (never accepts orchestrator tokens)
// ============================================================================

pub(crate) async fn post_workspace_export_preflight(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(req): Json<WorkspaceExportPreflightRequest>,
) -> Result<Json<WorkspaceExportPreflightResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(s.portability.preflight_export(&ws_id, req).await?))
}

pub(crate) async fn post_workspace_export(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
    Json(req): Json<WorkspaceExportRequest>,
) -> Result<Response, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(s.portability.execute_export(&ws_id, req).await?)
}

pub(crate) async fn post_workspace_import_inspect(
    State(s): State<HttpState>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<WorkspaceImportInspectResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(s.portability.inspect_import(body).await?))
}

pub(crate) async fn post_workspace_import_apply(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(staging_id): AxumPath<String>,
    Json(req): Json<WorkspaceImportApplyRequest>,
) -> Result<Json<WorkspaceImportApplyResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    Ok(Json(s.portability.apply_import(&staging_id, req).await?))
}

pub(crate) async fn delete_workspace_import_staging(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(staging_id): AxumPath<String>,
) -> Result<impl IntoResponse, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    s.portability.cancel_import_staging(&staging_id).await?;
    Ok((
        StatusCode::OK,
        Json(serde_json::json!({ "ok": true, "staging_id": staging_id })),
    ))
}

pub(crate) async fn get_workspace_portability_audits(
    State(s): State<HttpState>,
    headers: HeaderMap,
    AxumPath(ws_id): AxumPath<String>,
) -> Result<Json<BTreeMap<String, Vec<WorkspacePortabilityAudit>>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let audits = s.portability.list_audits(&ws_id).await?;
    let mut map = BTreeMap::new();
    map.insert("audits".to_string(), audits);
    Ok(Json(map))
}

// Keep unused imports suppressed cleanly? Ensure Arc is used or removed.
#[allow(dead_code)]
fn _assert_send_sync() {
    fn assert_ss<T: Send + Sync>() {}
    assert_ss::<Arc<PortabilityCoordinator>>();
}

fn extract_export_head_anchor_from_snapshot(
    snapshot: &taskflow_storage::WorkspacePortabilitySnapshot,
    fallback_ws_id: &str,
    fallback_current_epoch: i64,
) -> (Option<String>, Option<String>) {
    let head_commit_sha = snapshot
        .workspace
        .get("head_commit_sha")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let head_state_id = snapshot
        .workspace
        .get("head_state_id")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let head_branch = snapshot
        .authoritative_workspace_states
        .iter()
        .find(|row| {
            head_state_id.is_some_and(|hid| {
                row.get("state_id")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|sid| sid.trim() == hid)
            })
        })
        .or_else(|| {
            head_commit_sha.as_deref().and_then(|sha| {
                snapshot.authoritative_workspace_states.iter().find(|row| {
                    row.get("git_commit_sha")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|cs| cs.trim().eq_ignore_ascii_case(sha))
                })
            })
        })
        .or_else(|| {
            snapshot
                .authoritative_workspace_states
                .iter()
                .max_by_key(|row| {
                    let ep = row
                        .get("epoch")
                        .and_then(serde_json::Value::as_i64)
                        .unwrap_or(0);
                    let rev = row
                        .get("context_revision")
                        .and_then(serde_json::Value::as_i64)
                        .unwrap_or(0);
                    (ep, rev)
                })
        })
        .and_then(|row| {
            row.get("git_branch")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .or_else(|| {
            (fallback_current_epoch > 0)
                .then(|| format!("ws/{fallback_ws_id}/epoch-{fallback_current_epoch}"))
        });
    (head_branch, head_commit_sha)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn f01_extract_export_head_anchor_uses_snapshot_over_stale_ws() {
        let c_old = "1111111111111111111111111111111111111111";
        let c_new = "2222222222222222222222222222222222222222";
        let mut ws_row = BTreeMap::new();
        ws_row.insert("head_commit_sha".to_string(), json!(c_new));
        ws_row.insert("head_state_id".to_string(), json!("st-new"));
        ws_row.insert("current_epoch".to_string(), json!(0));

        let mut st_old = BTreeMap::new();
        st_old.insert("state_id".to_string(), json!("st-old"));
        st_old.insert("epoch".to_string(), json!(1));
        st_old.insert("context_revision".to_string(), json!(1));
        st_old.insert("git_branch".to_string(), json!("ws/WS-CONC/epoch-1"));
        st_old.insert("git_commit_sha".to_string(), json!(c_old));

        let mut st_new = BTreeMap::new();
        st_new.insert("state_id".to_string(), json!("st-new"));
        st_new.insert("epoch".to_string(), json!(2));
        st_new.insert("context_revision".to_string(), json!(2));
        st_new.insert("git_branch".to_string(), json!("ws/WS-CONC/epoch-2"));
        st_new.insert("git_commit_sha".to_string(), json!(c_new));

        let snap = taskflow_storage::WorkspacePortabilitySnapshot {
            workspace: ws_row.clone(),
            authoritative_workspace_states: vec![st_old, st_new],
            ..Default::default()
        };
        let (branch, sha) = extract_export_head_anchor_from_snapshot(&snap, "WS-CONC", 1);
        assert_eq!(branch.as_deref(), Some("ws/WS-CONC/epoch-2"));
        assert_eq!(sha.as_deref(), Some(c_new));

        // When authoritative_workspace_states is empty, fall back to ws.current_epoch.
        let empty_snap = taskflow_storage::WorkspacePortabilitySnapshot {
            workspace: ws_row,
            ..Default::default()
        };
        let (fallback_br, fallback_sha) =
            extract_export_head_anchor_from_snapshot(&empty_snap, "WS-CONC", 1);
        assert_eq!(fallback_br.as_deref(), Some("ws/WS-CONC/epoch-1"));
        assert_eq!(fallback_sha.as_deref(), Some(c_new));
    }
}
