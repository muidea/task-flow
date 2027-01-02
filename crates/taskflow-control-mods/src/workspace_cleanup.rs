use axum::body::Bytes;
use chrono::{SecondsFormat, Utc};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;
use taskflow_proto::{
    CleanWorkspaceTmpResponse, CommitReason, CompactWorkspaceGitRequest, DraftStatus,
    GitRepoSource, ManagedSubsessionStatus, NodeAdminStatus, NodeHealthStatus, TaskFlowError,
    Workspace, WorkspaceCleanupCategoryKind, WorkspaceFileTreeResponse, WorkspaceStatus,
    WorkspaceStorageCleanupApplyRequest, WorkspaceStorageCleanupApplyResponse,
    WorkspaceStorageCleanupCategory, WorkspaceStorageCleanupPreviewResponse,
    WorkspaceTmpStatsResponse,
};

use crate::builtin_git::WorkspaceFileOp;
use crate::context_refresh::{
    is_archive_move_eligible_path, is_ignored_scan_path, is_locked_or_dir_locked, is_path_tracked,
    is_t3_archive_candidate, is_valid_archive_move_target, is_valid_safe_manifest_path,
    normalize_manifest_rel_key, normalize_scan_rel_path, track_manifest_entry,
};
use crate::control_http::{
    AgentFetchOutcome, AppHttpError, HttpState, commit_context_refresh_files_and_patch_metadata,
    fetch_agent_json_with_fallback, resolve_workspace_file_target,
};

const MAX_SAMPLE_PATHS: usize = 5;
const KEEP_SESSION_ARCHIVE_CHUNKS: usize = 2;
const COMPACT_GIT_MIN_BYTES: u64 = 128 * 1024 * 1024;
const SQUASH_GIT_HISTORY_MIN_BYTES: u64 = 256 * 1024 * 1024;
const COMPACT_GIT_MIN_LOOSE_COUNT: usize = 1000;
const COMPACT_GIT_MIN_PACK_COUNT: usize = 6;
const COMPACT_WORKSPACE_GIT_RPC_TIMEOUT: Duration = Duration::from_secs(130);

#[derive(Debug, Default)]
struct CleanupPlan {
    tmp_files: usize,
    tmp_bytes: u64,
    tmp_cache_bytes: u64,
    draft_attachment_dirs: Vec<(String, Vec<String>, u64)>,
    completed_draft_dirs: Vec<(String, usize, u64)>,
    archive_moves: Vec<(String, String, u64)>,
    orphan_subsession_dirs: Vec<(String, usize, u64)>,
    old_session_archives: Vec<(String, u64)>,
    git_objects_bytes: u64,
    git_needs_compact: bool,
    git_can_squash_history: bool,
    git_squash_node_retry_only: bool,
}

fn push_sample(samples: &mut Vec<String>, path: String) {
    if samples.len() < MAX_SAMPLE_PATHS && !samples.contains(&path) {
        samples.push(path);
    }
}

fn build_protected_path_sets(ws: &Workspace) -> (HashSet<String>, Vec<String>, HashSet<String>) {
    let mut protected_norms = HashSet::new();
    let mut protected_prefixes = Vec::new();
    let mut locked_set = HashSet::new();
    if let Some(ref m) = ws.context_manifest {
        for p in m
            .tier0_charter_files
            .iter()
            .chain(m.tier2_index_files.iter())
            .chain(
                m.feature_context_map
                    .iter()
                    .flat_map(|f| f.spec_files.iter()),
            )
            .chain(m.locked_paths.iter())
        {
            track_manifest_entry(p, &mut protected_norms, &mut protected_prefixes);
        }
        for p in &m.locked_paths {
            let norm = normalize_manifest_rel_key(p);
            if !norm.is_empty() {
                locked_set.insert(norm);
            }
        }
    }
    (protected_norms, protected_prefixes, locked_set)
}

#[allow(clippy::too_many_arguments)]
fn build_cleanup_plan(
    ws: &Workspace,
    ws_files: &BTreeMap<String, u64>,
    terminal_draft_statuses: &HashMap<String, DraftStatus>,
    active_subsession_ids: Option<&HashSet<String>>,
    builtin_session_archives: &[(String, u64)],
    tmp_files: usize,
    tmp_bytes: u64,
    tmp_cache_bytes: u64,
) -> CleanupPlan {
    let (protected_norms, protected_prefixes, locked_set) = build_protected_path_sets(ws);
    let completed_draft_ids: HashSet<String> = terminal_draft_statuses
        .iter()
        .filter(|(_, st)| matches!(st, DraftStatus::Completed | DraftStatus::Archived))
        .map(|(k, _)| k.clone())
        .collect();

    let mut plan = CleanupPlan {
        tmp_files,
        tmp_bytes,
        tmp_cache_bytes,
        old_session_archives: builtin_session_archives.to_vec(),
        ..Default::default()
    };

    // Completed/Archived draft directories under drafts/DRF-*
    let mut draft_files_map: BTreeMap<String, (String, Vec<(String, u64)>)> = BTreeMap::new();
    for (p, &sz) in ws_files {
        let norm = normalize_scan_rel_path(p);
        let low = norm.to_ascii_lowercase();
        if let Some(rest) = low.strip_prefix("drafts/")
            && let Some((dir_seg, _)) = rest.split_once('/')
            && dir_seg.starts_with("drf-")
        {
            let orig_seg = &norm["drafts/".len().."drafts/".len() + dir_seg.len()];
            let upper = orig_seg.to_ascii_uppercase();
            if matches!(
                terminal_draft_statuses.get(&upper),
                Some(DraftStatus::Completed | DraftStatus::Archived)
            ) {
                draft_files_map
                    .entry(upper)
                    .or_insert_with(|| (orig_seg.to_string(), Vec::new()))
                    .1
                    .push((norm, sz));
            }
        }
    }

    for (_drf_upper, (orig_seg, entries)) in draft_files_map {
        let dir_rel = format!("drafts/{orig_seg}");
        if is_locked_or_dir_locked(&dir_rel, &locked_set)
            || entries
                .iter()
                .any(|(p, _)| is_path_tracked(p, &protected_norms, &protected_prefixes))
        {
            continue;
        }
        let att_files: Vec<(String, u64)> = entries
            .iter()
            .filter(|(p, _)| {
                let l = p.to_ascii_lowercase();
                !l.ends_with(".md") && !l.ends_with(".markdown")
            })
            .cloned()
            .collect();
        if !att_files.is_empty() {
            let att_bytes: u64 = att_files.iter().map(|(_, sz)| *sz).sum();
            let att_paths: Vec<String> = att_files.into_iter().map(|(p, _)| p).collect();
            plan.draft_attachment_dirs
                .push((dir_rel.clone(), att_paths, att_bytes));
        }
        let total_bytes: u64 = entries.iter().map(|(_, sz)| *sz).sum();
        plan.completed_draft_dirs
            .push((dir_rel, entries.len(), total_bytes));
    }

    // Scattered historical prototypes/reports directly under artifacts/ or docs/
    let mut seen_archive_targets = HashSet::new();
    let existing_keys: HashSet<String> = ws_files
        .keys()
        .map(|k| normalize_manifest_rel_key(k))
        .collect();
    for (p, &sz) in ws_files {
        let norm = normalize_scan_rel_path(p);
        if !is_archive_move_eligible_path(&norm)
            || is_locked_or_dir_locked(&norm, &locked_set)
            || is_path_tracked(&norm, &protected_norms, &protected_prefixes)
        {
            continue;
        }
        if is_t3_archive_candidate(&norm, &completed_draft_ids).is_none() {
            continue;
        }
        let Some(base_name) = norm.rsplit('/').next().filter(|s| !s.is_empty()) else {
            continue;
        };
        let target = format!("artifacts/archive/{base_name}");
        let target_key = normalize_manifest_rel_key(&target);
        if existing_keys.contains(&target_key)
            || !is_valid_archive_move_target(&norm, &target)
            || !seen_archive_targets.insert(target_key)
        {
            continue;
        }
        plan.archive_moves.push((norm, target, sz));
    }

    // Orphan subsessions/sub-* directories (skipped fail-closed when active query failed)
    if let Some(active_subs) = active_subsession_ids {
        let mut sub_dirs: BTreeMap<String, Vec<(String, u64)>> = BTreeMap::new();
        for (p, &sz) in ws_files {
            let norm = normalize_scan_rel_path(p);
            let low = norm.to_ascii_lowercase();
            if let Some(rest) = low.strip_prefix("subsessions/")
                && let Some((sub_seg, _)) = rest.split_once('/')
                && sub_seg.starts_with("sub-")
            {
                let orig_seg = &norm["subsessions/".len().."subsessions/".len() + sub_seg.len()];
                let upper = orig_seg.to_ascii_uppercase();
                if !active_subs.contains(&upper) {
                    sub_dirs
                        .entry(orig_seg.to_string())
                        .or_default()
                        .push((norm, sz));
                }
            }
        }
        for (sub_seg, entries) in sub_dirs {
            let rel = format!("subsessions/{sub_seg}");
            if !is_locked_or_dir_locked(&rel, &locked_set)
                && !entries
                    .iter()
                    .any(|(p, _)| is_path_tracked(p, &protected_norms, &protected_prefixes))
            {
                let cnt = entries.len();
                let bytes: u64 = entries.iter().map(|(_, sz)| *sz).sum();
                plan.orphan_subsession_dirs.push((rel, cnt, bytes));
            }
        }
    }

    plan
}

fn plan_to_categories(
    plan: &CleanupPlan,
    can_live: bool,
    can_apply_ws_ops: bool,
    can_squash_history_live: bool,
    ws_blocked_reason: Option<&str>,
) -> Vec<WorkspaceStorageCleanupCategory> {
    let mut out = Vec::new();
    let ws_reason = (!can_apply_ws_ops).then(|| {
        ws_blocked_reason
            .unwrap_or("当前工作区状态不允许执行文件清理")
            .to_string()
    });

    if plan.tmp_files > 0 || plan.tmp_cache_bytes > 0 {
        let tmp_blocked = (!can_live).then(|| "承载节点离线或未绑定，暂无法清理 $TMP_DIR".into());
        out.push(WorkspaceStorageCleanupCategory {
            kind: WorkspaceCleanupCategoryKind::CleanTmpDir,
            label: "临时目录 ($TMP_DIR)".into(),
            description: "清理临时目录残留文件；可选同时清理托管工具缓存".into(),
            item_count: usize::from(plan.tmp_files > 0) + usize::from(plan.tmp_cache_bytes > 0),
            file_count: plan.tmp_files,
            total_bytes: plan.tmp_bytes,
            destructive: false,
            can_apply: can_live,
            blocked_reason: tmp_blocked,
            sample_paths: vec!["$TMP_DIR".into()],
            cache_bytes: plan.tmp_cache_bytes,
        });
    }

    if !plan.draft_attachment_dirs.is_empty() {
        let mut samples = Vec::new();
        let mut file_count = 0usize;
        let mut total_bytes = 0u64;
        for (dir, files, bytes) in &plan.draft_attachment_dirs {
            file_count += files.len();
            total_bytes = total_bytes.saturating_add(*bytes);
            push_sample(&mut samples, dir.clone());
        }
        out.push(WorkspaceStorageCleanupCategory {
            kind: WorkspaceCleanupCategoryKind::DeleteDraftAttachments,
            label: "已结单草案二进制附件".into(),
            description: "仅删除已完成/已归档草案目录下的非 Markdown 附件，保留 DRAFT.md 留痕"
                .into(),
            item_count: plan.draft_attachment_dirs.len(),
            file_count,
            total_bytes,
            destructive: true,
            can_apply: can_apply_ws_ops,
            blocked_reason: ws_reason.clone(),
            sample_paths: samples,
            cache_bytes: 0,
        });
    }

    if !plan.completed_draft_dirs.is_empty() {
        let mut samples = Vec::new();
        let mut file_count = 0usize;
        let mut total_bytes = 0u64;
        for (dir, cnt, bytes) in &plan.completed_draft_dirs {
            file_count += *cnt;
            total_bytes = total_bytes.saturating_add(*bytes);
            push_sample(&mut samples, dir.clone());
        }
        out.push(WorkspaceStorageCleanupCategory {
            kind: WorkspaceCleanupCategoryKind::DeleteCompletedDraftDirs,
            label: "已结单历史草案目录".into(),
            description: "删除已完成/已归档的 drafts/DRF-* 整个目录（BuiltinGit 历史仍可回溯）"
                .into(),
            item_count: plan.completed_draft_dirs.len(),
            file_count,
            total_bytes,
            destructive: true,
            can_apply: can_apply_ws_ops,
            blocked_reason: ws_reason.clone(),
            sample_paths: samples,
            cache_bytes: 0,
        });
    }

    if !plan.archive_moves.is_empty() {
        let mut samples = Vec::new();
        let mut total_bytes = 0u64;
        for (from, to, bytes) in &plan.archive_moves {
            total_bytes = total_bytes.saturating_add(*bytes);
            push_sample(&mut samples, format!("{from} -> {to}"));
        }
        out.push(WorkspaceStorageCleanupCategory {
            kind: WorkspaceCleanupCategoryKind::ArchiveScatteredT3Files,
            label: "散落历史报告/原型归档".into(),
            description:
                "将 artifacts/ 或 docs/ 根目录的旧报告与静态 HTML 原型移入 artifacts/archive/"
                    .into(),
            item_count: plan.archive_moves.len(),
            file_count: plan.archive_moves.len(),
            total_bytes,
            destructive: false,
            can_apply: can_apply_ws_ops,
            blocked_reason: ws_reason.clone(),
            sample_paths: samples,
            cache_bytes: 0,
        });
    }

    if !plan.orphan_subsession_dirs.is_empty() {
        let mut samples = Vec::new();
        let mut file_count = 0usize;
        let mut total_bytes = 0u64;
        for (dir, cnt, bytes) in &plan.orphan_subsession_dirs {
            file_count += *cnt;
            total_bytes = total_bytes.saturating_add(*bytes);
            push_sample(&mut samples, dir.clone());
        }
        out.push(WorkspaceStorageCleanupCategory {
            kind: WorkspaceCleanupCategoryKind::DeleteOrphanSubsessions,
            label: "孤儿子会话目录".into(),
            description: "删除无活跃记录的 subsessions/sub-* 遗留目录（BuiltinGit 历史仍可回溯）"
                .into(),
            item_count: plan.orphan_subsession_dirs.len(),
            file_count,
            total_bytes,
            destructive: true,
            can_apply: can_apply_ws_ops,
            blocked_reason: ws_reason.clone(),
            sample_paths: samples,
            cache_bytes: 0,
        });
    }

    if !plan.old_session_archives.is_empty() {
        let mut samples = Vec::new();
        let mut total_bytes = 0u64;
        for (rel, bytes) in &plan.old_session_archives {
            total_bytes = total_bytes.saturating_add(*bytes);
            push_sample(&mut samples, rel.clone());
        }
        out.push(WorkspaceStorageCleanupCategory {
            kind: WorkspaceCleanupCategoryKind::PruneOldSessionArchives,
            label: "旧会话归档分卷".into(),
            description: "单会话归档分卷超过 2 卷时裁剪最旧只读分卷（保留最新 2 卷及活跃会话）"
                .into(),
            item_count: plan.old_session_archives.len(),
            file_count: plan.old_session_archives.len(),
            total_bytes,
            destructive: false,
            can_apply: can_apply_ws_ops,
            blocked_reason: ws_reason.clone(),
            sample_paths: samples,
            cache_bytes: 0,
        });
    }

    if plan.git_needs_compact {
        out.push(WorkspaceStorageCleanupCategory {
            kind: WorkspaceCleanupCategoryKind::CompactWorkspaceGit,
            label: "压缩工作区 Git 仓库 (git gc)".into(),
            description: "在空闲态下执行 `git gc --prune=now` 压缩 BuiltinGit 裸仓与节点工作区 .git 对象库（不丢失任何提交历史）".into(),
            item_count: 1,
            file_count: 1,
            total_bytes: plan.git_objects_bytes,
            destructive: false,
            can_apply: can_apply_ws_ops,
            blocked_reason: ws_reason.clone(),
            sample_paths: vec![".git/objects".into()],
            cache_bytes: 0,
        });
    }

    if plan.git_can_squash_history {
        let squash_blocked = if !can_apply_ws_ops {
            ws_reason
        } else if !can_squash_history_live {
            Some("承载节点离线，历史压实需节点在线同步重置本地 .git".into())
        } else {
            None
        };
        let (label, description) = if plan.git_squash_node_retry_only {
            (
                "重试压实节点本地 Git 历史（同步根快照）".into(),
                "控制面已是单提交根快照，但节点本地 .git 尚未完成同步或仍存在大体积历史包；执行后将把节点工作区安全切换至控制面根快照并运行 git gc --prune=now".into(),
            )
        } else {
            (
                "压实工作区 Git 历史（重建根快照）".into(),
                "保留当前 HEAD 全量文件与产物，丢弃旧提交历史并清理非活跃分支/ref 后执行 git gc --prune=now，用于回收历史可达的大体积会话日志包".into(),
            )
        };
        out.push(WorkspaceStorageCleanupCategory {
            kind: WorkspaceCleanupCategoryKind::SquashWorkspaceGitHistory,
            label,
            description,
            item_count: 1,
            file_count: 1,
            total_bytes: plan.git_objects_bytes,
            destructive: true,
            can_apply: can_apply_ws_ops && can_squash_history_live,
            blocked_reason: squash_blocked,
            sample_paths: vec![".git/objects/pack".into()],
            cache_bytes: 0,
        });
    }

    out
}

async fn collect_ws_cleanup_inputs(
    s: &HttpState,
    ws: &Workspace,
    node: Option<&taskflow_proto::WorkerNodeView>,
    can_live: bool,
    force_git_head_only: bool,
    warnings: &mut Vec<String>,
) -> Result<(BTreeMap<String, u64>, String, Vec<(String, u64)>), AppHttpError> {
    let is_builtin_git = matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. });
    let mut ws_files = BTreeMap::new();
    let mut scan_source = "EMPTY".to_string();
    let mut builtin_session_archives = Vec::new();

    if !force_git_head_only
        && can_live
        && let Some(n) = node
    {
        let url_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
        let query = vec![
            ("scope", "workspace".to_string()),
            ("recursive", "true".to_string()),
            ("include_hidden", "false".to_string()),
            ("hide_ignored", "true".to_string()),
            ("work_dir", ws.work_dir.clone()),
            ("limit", "2000".to_string()),
        ];
        if let AgentFetchOutcome::Ok(tree) = fetch_agent_json_with_fallback::<
            WorkspaceFileTreeResponse,
        >(s, &n.node.node_id, &url_path, &query, true)
        .await
        {
            scan_source = "LIVE_NODE".to_string();
            for ent in tree.entries {
                let norm = normalize_scan_rel_path(&ent.path);
                if !ent.is_dir && !norm.is_empty() && !is_ignored_scan_path(&norm) {
                    ws_files.insert(norm, ent.size_bytes);
                }
            }
            if tree.truncated {
                warnings.push("在线工作区文件树已达扫描上限，部分目录可能未纳入统计。".into());
            }
        }
    }

    if is_builtin_git
        && let Ok(gl) = s.git_handle.acquire()
        && let Some(ref sha) = ws.head_commit_sha
    {
        match gl.list_files_at_commit(&ws.workspace_id, sha).await {
            Ok(list) => {
                if scan_source != "LIVE_NODE" {
                    scan_source = "GIT_SNAPSHOT".to_string();
                    for ent in list.iter() {
                        let norm = normalize_scan_rel_path(&ent.path);
                        if !norm.is_empty() && !is_ignored_scan_path(&norm) {
                            ws_files.insert(norm, ent.size_bytes);
                        }
                    }
                }
                let mut by_session: BTreeMap<String, Vec<(u32, String, u64)>> = BTreeMap::new();
                for ent in list {
                    if let Some(fname) = ent.path.strip_prefix(".taskflow/sessions/")
                        && let Some((base, seq)) =
                            taskflow_proto::parse_session_archive_filename(fname)
                    {
                        by_session.entry(base.to_string()).or_default().push((
                            seq,
                            ent.path,
                            ent.size_bytes,
                        ));
                    }
                }
                for (_base, mut chunks) in by_session {
                    chunks.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
                    for (_seq, rel, sz) in chunks.into_iter().skip(KEEP_SESSION_ARCHIVE_CHUNKS) {
                        builtin_session_archives.push((rel, sz));
                    }
                }
            }
            Err(err) if force_git_head_only => return Err(err.into()),
            Err(err) => {
                warnings.push(format!("读取 BuiltinGit 快照失败：{err}"));
            }
        }
    }

    Ok((ws_files, scan_source, builtin_session_archives))
}

async fn evaluate_ws_file_ops_gate(
    s: &HttpState,
    ws: &Workspace,
    warnings: &mut Vec<String>,
) -> (bool, Option<String>) {
    let is_builtin_git = matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. });
    if !is_builtin_git {
        return (
            false,
            Some("外部 Git 工作区不支持控制面原子文件清理（仍可清理 $TMP_DIR）".into()),
        );
    }
    if !matches!(
        ws.status,
        WorkspaceStatus::Idle | WorkspaceStatus::Unbound | WorkspaceStatus::Completed
    ) {
        return (
            false,
            Some(format!(
                "工作区当前状态为 {}，仅在 IDLE / UNBOUND / COMPLETED 空闲态允许执行文件清理",
                ws.status.as_str()
            )),
        );
    }
    let lease = match s.repo_handle.acquire() {
        Ok(l) => l,
        Err(err) => {
            warnings.push(format!("暂时无法核验活跃执行项状态：{err}"));
            return (
                false,
                Some("无法查询工作区活跃执行项状态，已安全禁用文件清理".into()),
            );
        }
    };
    match lease.list_workspace_items(&ws.workspace_id).await {
        Ok(items) if items.iter().any(|it| it.is_blocking_serial_dispatch()) => (
            false,
            Some("工作区存在活跃阻塞执行项，暂不允许执行文件清理".into()),
        ),
        Ok(_) => (true, None),
        Err(err) => {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                error = %err,
                "list_workspace_items failed during storage cleanup preview; disabling file ops fail-closed"
            );
            warnings.push("暂时无法核验工作区活跃执行项状态，已安全禁用文件清理。".into());
            (
                false,
                Some("无法查询工作区活跃执行项状态，已安全禁用文件清理".into()),
            )
        }
    }
}

async fn fetch_active_subsession_ids(
    lease: &taskflow_storage::TaskFlowRepo,
    ws_id: &str,
    fail_closed_err: bool,
    warnings: &mut Vec<String>,
) -> Result<Option<HashSet<String>>, AppHttpError> {
    match lease.list_workspace_managed_subsessions(ws_id).await {
        Ok(subs) => Ok(Some(
            subs.into_iter()
                .filter(|sub| {
                    !matches!(
                        sub.status,
                        ManagedSubsessionStatus::Accepted
                            | ManagedSubsessionStatus::Cancelled
                            | ManagedSubsessionStatus::Destroyed
                            | ManagedSubsessionStatus::Failed
                    )
                })
                .map(|sub| sub.subsession_id.to_ascii_uppercase())
                .collect(),
        )),
        Err(err) if fail_closed_err => Err(err.into()),
        Err(err) => {
            tracing::warn!(
                workspace_id = %ws_id,
                error = %err,
                "list_workspace_managed_subsessions failed during storage cleanup preview; skipping orphan subsession scan fail-closed"
            );
            warnings.push("无法查询活跃子会话状态，已跳过孤儿子会话目录清理扫描。".into());
            Ok(None)
        }
    }
}

pub(crate) async fn preview_workspace_storage_cleanup(
    s: &HttpState,
    ws_id: &str,
) -> Result<WorkspaceStorageCleanupPreviewResponse, AppHttpError> {
    let (ws, node, can_live) = resolve_workspace_file_target(s, ws_id).await?;
    let mut warnings = Vec::new();
    let (can_apply_ws_ops, ws_blocked_reason) =
        evaluate_ws_file_ops_gate(s, &ws, &mut warnings).await;

    let (mut tmp_files, mut tmp_bytes, mut tmp_cache_bytes) = (0usize, 0u64, 0u64);
    if can_live && let Some(ref n) = node {
        let stats_path = format!("/agent/v1/workspaces/{}/tmp/stats", ws.workspace_id);
        let stats_q = vec![("work_dir", ws.work_dir.clone())];
        if let Ok(AgentFetchOutcome::Ok(st)) = tokio::time::timeout(
            Duration::from_secs(2),
            fetch_agent_json_with_fallback::<WorkspaceTmpStatsResponse>(
                s,
                &n.node.node_id,
                &stats_path,
                &stats_q,
                true,
            ),
        )
        .await
        {
            tmp_files = st.file_count as usize;
            tmp_bytes = st.total_bytes;
            tmp_cache_bytes = st.cache_bytes;
        }
    }

    let (ws_files, scan_source, builtin_session_archives) =
        collect_ws_cleanup_inputs(s, &ws, node.as_ref(), can_live, false, &mut warnings).await?;

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let linked_drafts = lease
        .list_workspace_linked_drafts(&ws.workspace_id)
        .await
        .unwrap_or_default();
    let mut terminal_draft_statuses = HashMap::new();
    for d in linked_drafts {
        if matches!(d.status, DraftStatus::Completed | DraftStatus::Archived) {
            terminal_draft_statuses.insert(d.draft_id.to_ascii_uppercase(), d.status);
        }
    }
    let active_subs =
        fetch_active_subsession_ids(&lease, &ws.workspace_id, false, &mut warnings).await?;
    let cached_git_dir_bytes = lease
        .get_workspace_diagnostic_snapshot(&ws.workspace_id)
        .await
        .ok()
        .flatten()
        .and_then(|snap| snap.git_dir_bytes)
        .unwrap_or(0);
    drop(lease);

    let mut plan = build_cleanup_plan(
        &ws,
        &ws_files,
        &terminal_draft_statuses,
        active_subs.as_ref(),
        &builtin_session_archives,
        tmp_files,
        tmp_bytes,
        tmp_cache_bytes,
    );
    let mut snapshot_git_bytes = None;
    if matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. })
        && let Ok(gl) = s.git_handle.acquire()
        && let Ok(health) = gl.inspect_repo_objects_health(&ws.workspace_id).await
    {
        let total = health.loose_bytes.saturating_add(health.pack_bytes);
        let has_bound_node = ws.assigned_node_id.is_some() && ws.current_epoch > 0;
        let (squash_control_eligible, retry_pending) = if let Some(ref sha) = ws.head_commit_sha {
            let has_parents =
                matches!(gl.commit_has_parents(&ws.workspace_id, sha).await, Ok(true));
            let control_ok =
                has_parents && total.max(cached_git_dir_bytes) >= SQUASH_GIT_HISTORY_MIN_BYTES;
            let retry_ok = !has_parents
                && has_bound_node
                && (ws.node_synced_commit_sha.as_deref() != Some(sha.as_str())
                    || cached_git_dir_bytes >= SQUASH_GIT_HISTORY_MIN_BYTES);
            (control_ok, retry_ok)
        } else {
            (false, false)
        };
        plan.git_objects_bytes = if retry_pending || squash_control_eligible {
            total.max(cached_git_dir_bytes)
        } else {
            total
        };
        plan.git_needs_compact = total >= COMPACT_GIT_MIN_BYTES
            || health.loose_count >= COMPACT_GIT_MIN_LOOSE_COUNT
            || health.pack_count >= COMPACT_GIT_MIN_PACK_COUNT;
        plan.git_can_squash_history = squash_control_eligible || retry_pending;
        plan.git_squash_node_retry_only = retry_pending;
        snapshot_git_bytes = if retry_pending {
            None
        } else if has_bound_node {
            Some(total.max(cached_git_dir_bytes))
        } else {
            Some(total)
        };
    }
    let can_squash_history_live =
        ws.assigned_node_id.is_none() || ws.current_epoch <= 0 || can_live;
    let categories = plan_to_categories(
        &plan,
        can_live,
        can_apply_ws_ops,
        can_squash_history_live,
        ws_blocked_reason.as_deref(),
    );
    if (can_live || snapshot_git_bytes.is_some())
        && let Ok(lease) = s.repo_handle.acquire()
        && let Err(err) = lease
            .merge_workspace_diagnostic_snapshot(
                &ws.workspace_id,
                can_live.then_some(tmp_bytes),
                snapshot_git_bytes,
                None,
            )
            .await
    {
        tracing::warn!(
            workspace_id = %ws.workspace_id,
            error = %err,
            "failed caching storage cleanup diagnostic snapshot"
        );
    }

    Ok(WorkspaceStorageCleanupPreviewResponse {
        workspace_id: ws.workspace_id,
        metadata_version: ws.metadata_version.max(1),
        workspace_status: ws.status,
        scan_source,
        can_apply_workspace_file_ops: can_apply_ws_ops,
        workspace_file_ops_blocked_reason: ws_blocked_reason,
        categories,
        warnings,
        scanned_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    })
}

pub(crate) async fn apply_workspace_storage_cleanup(
    s: &HttpState,
    ws_id: &str,
    req: WorkspaceStorageCleanupApplyRequest,
) -> Result<WorkspaceStorageCleanupApplyResponse, AppHttpError> {
    if req.categories.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "at least one cleanup category must be selected".into(),
        )
        .into());
    }
    let selected: HashSet<WorkspaceCleanupCategoryKind> = req.categories.iter().copied().collect();
    let wants_clean_tmp = selected.contains(&WorkspaceCleanupCategoryKind::CleanTmpDir);
    let wants_ws_ops = selected
        .iter()
        .any(|k| *k != WorkspaceCleanupCategoryKind::CleanTmpDir);

    let (mut cur_ws, node, can_live) = resolve_workspace_file_target(s, ws_id).await?;
    if let Some(exp_ver) = req.expected_metadata_version
        && exp_ver != cur_ws.metadata_version
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{ws_id}' metadata_version changed concurrently (expected v{exp_ver}, current v{})",
            cur_ws.metadata_version
        ))
        .into());
    }

    let mut warnings = Vec::new();
    let mut cleaned_files_count = 0usize;
    let mut archived_files_count = 0usize;
    let mut git_reclaimed_bytes = 0u64;
    let mut workspace_commit_sha = None;

    if wants_ws_ops {
        let repo_for_lock = {
            s.repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?
                .clone()
        };
        let _dispatch_guard = repo_for_lock.acquire_workspace_dispatch_lock(ws_id).await;
        drop(repo_for_lock);

        let (linked_drafts, active_subs) = {
            let lease = s
                .repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            cur_ws = lease.get_workspace(ws_id).await?;
            if let Some(exp_ver) = req.expected_metadata_version
                && exp_ver != cur_ws.metadata_version
            {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{ws_id}' metadata_version changed concurrently (expected v{exp_ver}, current v{})",
                    cur_ws.metadata_version
                ))
                .into());
            }
            let is_builtin_git = matches!(cur_ws.git_source, GitRepoSource::BuiltinManaged { .. });
            if !is_builtin_git {
                return Err(TaskFlowError::InvalidRequest(
                    "workspace file cleanup requires a BUILTIN_MANAGED workspace".into(),
                )
                .into());
            }
            if !matches!(
                cur_ws.status,
                WorkspaceStatus::Idle | WorkspaceStatus::Unbound | WorkspaceStatus::Completed
            ) {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{ws_id}' is in status {}; file cleanup is only allowed in IDLE/UNBOUND/COMPLETED",
                    cur_ws.status.as_str()
                ))
                .into());
            }
            let has_blocking = lease
                .list_workspace_items(&cur_ws.workspace_id)
                .await?
                .into_iter()
                .any(|it| it.is_blocking_serial_dispatch());
            if has_blocking {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{ws_id}' has an active blocking execution item; retry when idle"
                ))
                .into());
            }
            let linked_drafts = lease
                .list_workspace_linked_drafts(&cur_ws.workspace_id)
                .await?;
            let active_subs =
                if selected.contains(&WorkspaceCleanupCategoryKind::DeleteOrphanSubsessions) {
                    fetch_active_subsession_ids(&lease, &cur_ws.workspace_id, true, &mut warnings)
                        .await?
                } else {
                    None
                };
            (linked_drafts, active_subs)
        };

        let (ws_files, _scan_src, builtin_session_archives) =
            collect_ws_cleanup_inputs(s, &cur_ws, node.as_ref(), can_live, true, &mut warnings)
                .await?;
        let mut terminal_draft_statuses = HashMap::new();
        for d in linked_drafts {
            if matches!(d.status, DraftStatus::Completed | DraftStatus::Archived) {
                terminal_draft_statuses.insert(d.draft_id.to_ascii_uppercase(), d.status);
            }
        }

        let plan = build_cleanup_plan(
            &cur_ws,
            &ws_files,
            &terminal_draft_statuses,
            active_subs.as_ref(),
            &builtin_session_archives,
            0,
            0,
            0,
        );

        let mut ops = Vec::new();
        let deleting_completed_dirs =
            selected.contains(&WorkspaceCleanupCategoryKind::DeleteCompletedDraftDirs);

        if selected.contains(&WorkspaceCleanupCategoryKind::ArchiveScatteredT3Files) {
            for (from_path, to_path, _) in plan.archive_moves {
                if !is_valid_safe_manifest_path(&from_path)
                    || !is_valid_archive_move_target(&from_path, &to_path)
                {
                    continue;
                }
                ops.push(WorkspaceFileOp::Rename { from_path, to_path });
                archived_files_count += 1;
            }
        }

        if selected.contains(&WorkspaceCleanupCategoryKind::DeleteDraftAttachments)
            && !deleting_completed_dirs
        {
            for (_dir, files, _) in plan.draft_attachment_dirs {
                for path in files {
                    ops.push(WorkspaceFileOp::Delete {
                        path,
                        recursive: false,
                    });
                    cleaned_files_count += 1;
                }
            }
        }

        if deleting_completed_dirs {
            for (dir, _, _) in plan.completed_draft_dirs {
                ops.push(WorkspaceFileOp::Delete {
                    path: dir,
                    recursive: true,
                });
                cleaned_files_count += 1;
            }
        }

        if selected.contains(&WorkspaceCleanupCategoryKind::DeleteOrphanSubsessions) {
            for (dir, _, _) in plan.orphan_subsession_dirs {
                ops.push(WorkspaceFileOp::Delete {
                    path: dir,
                    recursive: true,
                });
                cleaned_files_count += 1;
            }
        }

        if selected.contains(&WorkspaceCleanupCategoryKind::PruneOldSessionArchives)
            && !plan.old_session_archives.is_empty()
        {
            ops.push(WorkspaceFileOp::PruneOldSessionArchives {
                keep_latest_per_session: KEEP_SESSION_ARCHIVE_CHUNKS,
            });
            cleaned_files_count += plan.old_session_archives.len();
        }

        let ran_file_ops = !ops.is_empty();
        let mut file_ops_sync_failed = false;
        if ran_file_ops {
            let auto_dispatch = matches!(
                cur_ws.status,
                WorkspaceStatus::Idle | WorkspaceStatus::Completed
            );
            let existing_manifest = cur_ws.context_manifest.clone();
            let (patched, commit_outcome) = commit_context_refresh_files_and_patch_metadata(
                s,
                ws_id,
                ops,
                cur_ws.head_commit_sha.as_deref(),
                "chore(storage): apply grouped workspace storage cleanup",
                auto_dispatch,
                req.expected_metadata_version,
                None,
                existing_manifest,
            )
            .await?;
            cur_ws = patched;
            if let Some(outcome) = commit_outcome {
                workspace_commit_sha = Some(outcome.commit_sha.clone());
                if !outcome.conflicts.is_empty() || outcome.pending_sync {
                    file_ops_sync_failed = true;
                    warnings.push(format!(
                        "已完成原子清理提交（{}），节点文件同步状态：{}",
                        &outcome.commit_sha[..outcome.commit_sha.len().min(8)],
                        if outcome.message.trim().is_empty() {
                            "pending_sync / conflicts".to_string()
                        } else {
                            outcome.message
                        }
                    ));
                }
            }
        }

        let wants_squash_git =
            selected.contains(&WorkspaceCleanupCategoryKind::SquashWorkspaceGitHistory);
        if wants_squash_git {
            let needs_live_node = cur_ws.assigned_node_id.is_some() && cur_ws.current_epoch > 0;
            if needs_live_node && file_ops_sync_failed {
                warnings.push(
                    "前置文件清理提交尚未同步至节点，已跳过本次历史压实；请先完成同步后再执行"
                        .into(),
                );
            } else {
                let old_head_sha = cur_ws.head_commit_sha.clone().ok_or_else(|| {
                    TaskFlowError::Conflict(format!(
                        "workspace '{ws_id}' has no HEAD commit to squash"
                    ))
                })?;
                if needs_live_node && !can_live {
                    return Err(TaskFlowError::Conflict(format!(
                    "workspace '{ws_id}' assigned node is offline; git history squash requires live node sync"
                ))
                .into());
                }
                let base_ref = match &cur_ws.git_source {
                    GitRepoSource::BuiltinManaged { base_ref } => base_ref.clone(),
                    GitRepoSource::External { .. } => {
                        return Err(TaskFlowError::InvalidRequest(
                            "git history squash requires a BUILTIN_MANAGED workspace".into(),
                        )
                        .into());
                    }
                };
                let branch = if cur_ws.current_epoch > 0 {
                    format!("ws/{}/epoch-{}", cur_ws.workspace_id, cur_ws.current_epoch)
                } else {
                    let lease = s
                        .repo_handle
                        .acquire()
                        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                    lease
                        .list_workspace_states(&cur_ws.workspace_id)
                        .await
                        .ok()
                        .and_then(|states| states.into_iter().next())
                        .map(|st| st.git_branch)
                        .filter(|b| !b.is_empty())
                        .unwrap_or(base_ref)
                };
                let gl = s
                    .git_handle
                    .acquire()
                    .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                let control_has_parents = gl
                    .commit_has_parents(&cur_ws.workspace_id, &old_head_sha)
                    .await?;
                let (target_commit_sha, expected_old_head_for_agent) = if control_has_parents {
                    if needs_live_node
                        && !ran_file_ops
                        && cur_ws.node_synced_commit_sha.is_some()
                        && cur_ws.node_synced_commit_sha.as_deref() != Some(old_head_sha.as_str())
                    {
                        return Err(TaskFlowError::Conflict(format!(
                            "workspace '{ws_id}' node HEAD is out of sync with control plane; sync before squashing git history"
                        ))
                        .into());
                    }
                    let sq_out = gl
                        .squash_branch_history_to_root_snapshot(
                            &cur_ws.workspace_id,
                            &branch,
                            &old_head_sha,
                            cur_ws.current_epoch,
                            cur_ws.context_revision + 1,
                            &cur_ws.common_goal,
                            &cur_ws.retention_policy,
                            "chore(storage): squash workspace git history to root snapshot",
                        )
                        .await?;
                    let updated_ws = {
                        let lease = s
                            .repo_handle
                            .acquire()
                            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                        match lease
                            .record_workspace_file_commit_and_patch_metadata(
                                &cur_ws.workspace_id,
                                cur_ws.current_epoch,
                                Some(&old_head_sha),
                                sq_out.context_revision,
                                &sq_out.git_branch,
                                &sq_out.commit_sha,
                                &sq_out.context_digest_sha256,
                                CommitReason::ManualEdit,
                                None,
                                None,
                                None,
                            )
                            .await
                        {
                            Ok(w) => w,
                            Err(db_err) => {
                                let _ = gl
                                    .rollback_branch_ref_if_matches(
                                        &cur_ws.workspace_id,
                                        &sq_out.git_branch,
                                        &sq_out.commit_sha,
                                        Some(&old_head_sha),
                                    )
                                    .await;
                                return Err(db_err.into());
                            }
                        }
                    };
                    cur_ws = updated_ws;
                    workspace_commit_sha = Some(sq_out.commit_sha.clone());
                    match gl
                        .prune_non_active_refs_and_compact_repo(&cur_ws.workspace_id, &branch)
                        .await
                    {
                        Ok((before, after)) => {
                            git_reclaimed_bytes =
                                git_reclaimed_bytes.saturating_add(before.saturating_sub(after));
                            if !needs_live_node
                                && let Ok(lease) = s.repo_handle.acquire()
                                && let Err(err) = lease
                                    .merge_workspace_diagnostic_snapshot(
                                        &cur_ws.workspace_id,
                                        None,
                                        Some(after),
                                        None,
                                    )
                                    .await
                            {
                                tracing::warn!(
                                    workspace_id = %cur_ws.workspace_id,
                                    error = %err,
                                    "failed updating diagnostic snapshot after control squash"
                                );
                                warnings.push(format!("更新诊断快照失败：{err}"));
                            }
                        }
                        Err(err) => {
                            warnings.push(format!("压实后清理 BuiltinGit 旧引用/gc 失败：{err}"));
                        }
                    }
                    (sq_out.commit_sha, Some(old_head_sha))
                } else {
                    if !needs_live_node {
                        match gl
                            .prune_non_active_refs_and_compact_repo(&cur_ws.workspace_id, &branch)
                            .await
                        {
                            Ok((before, after)) => {
                                git_reclaimed_bytes = git_reclaimed_bytes
                                    .saturating_add(before.saturating_sub(after));
                                if let Ok(lease) = s.repo_handle.acquire()
                                    && let Err(err) = lease
                                        .merge_workspace_diagnostic_snapshot(
                                            &cur_ws.workspace_id,
                                            None,
                                            Some(after),
                                            None,
                                        )
                                        .await
                                {
                                    tracing::warn!(
                                        workspace_id = %cur_ws.workspace_id,
                                        error = %err,
                                        "failed updating diagnostic snapshot after root prune"
                                    );
                                    warnings.push(format!("更新诊断快照失败：{err}"));
                                }
                            }
                            Err(err) => {
                                warnings.push(format!("清理 BuiltinGit 旧引用/gc 失败：{err}"));
                            }
                        }
                    }
                    (old_head_sha, cur_ws.node_synced_commit_sha.clone())
                };
                if can_live
                    && matches!(
                        cur_ws.status,
                        WorkspaceStatus::Idle | WorkspaceStatus::Completed
                    )
                    && let Some(ref n) = node
                {
                    let effective_adv = s
                        .transport
                        .resolve_control_base_for_node(
                            s.control_advertise_url.as_deref(),
                            &n.node.node_id,
                        )
                        .await;
                    let repo_url =
                        gl.resolve_git_repo_url(&cur_ws.workspace_id, effective_adv.as_deref());
                    let scoped_tok = gl
                        .issue_scoped_token(
                            &cur_ws.workspace_id,
                            &n.node.node_id,
                            cur_ws.current_epoch,
                            None,
                        )
                        .await;
                    let rpc_body = serde_json::to_vec(&CompactWorkspaceGitRequest {
                        squash_to_commit_sha: Some(target_commit_sha.clone()),
                        expected_old_head_sha: expected_old_head_for_agent,
                        branch: Some(branch),
                        git_repo_url: Some(repo_url),
                        scoped_git_token: Some(scoped_tok),
                    })
                    .unwrap_or_default();
                    let url_path =
                        format!("/agent/v1/workspaces/{}/git/compact", cur_ws.workspace_id);
                    let qp = vec![("work_dir", cur_ws.work_dir.as_str())];
                    match s
                        .transport
                        .send_request(
                            &n.node.node_id,
                            reqwest::Method::POST,
                            &url_path,
                            &qp,
                            &[(reqwest::header::CONTENT_TYPE.as_str(), "application/json")],
                            Bytes::from(rpc_body),
                            Some(COMPACT_WORKSPACE_GIT_RPC_TIMEOUT),
                            false,
                        )
                        .await
                    {
                        Ok(resp) if resp.status().is_success() => {
                            let parsed = match resp.bytes().await {
                                Ok(bytes) => serde_json::from_slice::<Value>(&bytes)
                                    .map_err(|e| format!("解析响应 JSON 失败：{e}")),
                                Err(e) => Err(format!("读取响应体失败：{e}")),
                            };
                            match parsed {
                                Ok(v) => {
                                    let synced_ok = v
                                        .get("synced_commit_sha")
                                        .and_then(Value::as_str)
                                        .map(str::trim)
                                        .is_some_and(|s| {
                                            s.eq_ignore_ascii_case(&target_commit_sha)
                                        });
                                    if !synced_ok {
                                        warnings.push(
                                            "控制面历史已压实，但节点未返回匹配的 synced_commit_sha（可能为旧版 Agent 或本地同步未完成），已保留未同步状态；请升级节点或稍后重试压实"
                                                .into(),
                                        );
                                    } else {
                                        if let Some(freed) =
                                            v.get("freed_bytes").and_then(Value::as_u64)
                                        {
                                            git_reclaimed_bytes =
                                                git_reclaimed_bytes.saturating_add(freed);
                                        }
                                        match s.repo_handle.acquire() {
                                            Ok(lease) => {
                                                if let Err(err) = lease
                                                    .mark_workspace_node_synced(
                                                        &cur_ws.workspace_id,
                                                        &target_commit_sha,
                                                    )
                                                    .await
                                                {
                                                    tracing::warn!(
                                                        workspace_id = %cur_ws.workspace_id,
                                                        commit_sha = %target_commit_sha,
                                                        error = %err,
                                                        "failed recording node_synced_commit_sha after git squash"
                                                    );
                                                    warnings.push(format!(
                                                        "节点已完成压实同步，但写入 node_synced_commit_sha 失败：{err}"
                                                    ));
                                                }
                                                if let Some(after) =
                                                    v.get("after_bytes").and_then(Value::as_u64)
                                                    && let Err(err) = lease
                                                        .merge_workspace_diagnostic_snapshot(
                                                            &cur_ws.workspace_id,
                                                            None,
                                                            Some(after),
                                                            None,
                                                        )
                                                        .await
                                                {
                                                    tracing::warn!(
                                                        workspace_id = %cur_ws.workspace_id,
                                                        error = %err,
                                                        "failed updating git_dir_bytes snapshot after node squash"
                                                    );
                                                    warnings.push(format!(
                                                        "节点已完成压实同步，但更新 git_dir_bytes 诊断快照失败：{err}"
                                                    ));
                                                }
                                            }
                                            Err(err) => {
                                                tracing::warn!(
                                                    workspace_id = %cur_ws.workspace_id,
                                                    error = %err,
                                                    "failed acquiring repo handle to record node squash sync"
                                                );
                                                warnings.push(format!(
                                                    "节点已完成压实同步，但获取存储句柄失败：{err}"
                                                ));
                                            }
                                        }
                                    }
                                }
                                Err(err) => {
                                    warnings.push(format!(
                                        "控制面历史已压实，但无法校验节点 synced_commit_sha（{err}），已保留未同步状态；请稍后重试压实"
                                    ));
                                }
                            }
                        }
                        Ok(resp) => {
                            let status = resp.status();
                            let body = resp.bytes().await.unwrap_or_default();
                            let msg = serde_json::from_slice::<Value>(&body)
                                .ok()
                                .and_then(|v| {
                                    v.get("message").and_then(Value::as_str).map(str::to_string)
                                })
                                .unwrap_or_else(|| format!("HTTP {status}"));
                            warnings.push(format!(
                                "控制面历史已压实，但节点本地 .git 同步压实未成功（{msg}）；可通过存储清理重试节点压实"
                            ));
                        }
                        Err(err) => {
                            warnings.push(format!(
                                "控制面历史已压实，但节点本地 .git 同步压实请求失败（{err}）；可通过存储清理重试节点压实"
                            ));
                        }
                    }
                }
            }
        }

        if selected.contains(&WorkspaceCleanupCategoryKind::CompactWorkspaceGit)
            && !wants_squash_git
        {
            match s.git_handle.acquire() {
                Ok(gl) => match gl.compact_repo_now(ws_id).await {
                    Ok((before, after)) => {
                        git_reclaimed_bytes =
                            git_reclaimed_bytes.saturating_add(before.saturating_sub(after));
                    }
                    Err(err) => {
                        warnings.push(format!("压缩控制面 BuiltinGit 仓库失败：{err}"));
                    }
                },
                Err(err) => {
                    warnings.push(format!("获取 BuiltinGit 服务失败，跳过仓库压缩：{err}"));
                }
            }
            if can_live
                && matches!(
                    cur_ws.status,
                    WorkspaceStatus::Idle | WorkspaceStatus::Completed
                )
                && let Some(ref n) = node
            {
                let url_path = format!("/agent/v1/workspaces/{}/git/compact", cur_ws.workspace_id);
                let qp = vec![("work_dir", cur_ws.work_dir.as_str())];
                match s
                    .transport
                    .send_request(
                        &n.node.node_id,
                        reqwest::Method::POST,
                        &url_path,
                        &qp,
                        &[],
                        Bytes::new(),
                        Some(COMPACT_WORKSPACE_GIT_RPC_TIMEOUT),
                        false,
                    )
                    .await
                {
                    Ok(resp) if resp.status().is_success() => {
                        if let Ok(bytes) = resp.bytes().await
                            && let Ok(v) = serde_json::from_slice::<Value>(&bytes)
                        {
                            if let Some(freed) = v.get("freed_bytes").and_then(Value::as_u64) {
                                git_reclaimed_bytes = git_reclaimed_bytes.saturating_add(freed);
                            }
                            if let Some(after) = v.get("after_bytes").and_then(Value::as_u64)
                                && let Ok(lease) = s.repo_handle.acquire()
                                && let Err(err) = lease
                                    .merge_workspace_diagnostic_snapshot(
                                        &cur_ws.workspace_id,
                                        None,
                                        Some(after),
                                        None,
                                    )
                                    .await
                            {
                                tracing::warn!(
                                    workspace_id = %cur_ws.workspace_id,
                                    error = %err,
                                    "failed updating git_dir_bytes snapshot after node compact"
                                );
                                warnings.push(format!("更新 git_dir_bytes 诊断快照失败：{err}"));
                            }
                        }
                    }
                    Ok(resp) => {
                        let status = resp.status();
                        warnings.push(format!("压缩节点本地 .git 未成功：HTTP {status}"));
                    }
                    Err(err) => {
                        warnings.push(format!("压缩节点本地 .git 请求失败：{err}"));
                    }
                }
            }
        }
    }

    let mut tmp_reclaimed_files = 0usize;
    let mut tmp_reclaimed_bytes = 0u64;
    if wants_clean_tmp {
        let candidate_node_id = {
            let lease = s
                .repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            if !wants_ws_ops {
                cur_ws = lease.get_workspace(ws_id).await?;
            }
            if !matches!(
                cur_ws.status,
                WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
            ) && cur_ws.current_epoch > 0
                && let Some(ref node_id) = cur_ws.assigned_node_id
                && let Ok(n_view) = lease.get_node(node_id).await
                && n_view.node.admin_status != NodeAdminStatus::Offline
                && n_view.node.health_status == NodeHealthStatus::Healthy
                && !n_view.node.endpoint.trim().is_empty()
                && !taskflow_proto::is_sim_endpoint(&n_view.node.endpoint)
            {
                Some(node_id.clone())
            } else {
                None
            }
        };
        let online_node_target = match candidate_node_id {
            Some(node_id) if s.transport.is_tunnel_connected(&node_id).await => Some(node_id),
            _ => None,
        };
        if let Some(ref target_node_id) = online_node_target {
            let url_path = format!("/agent/v1/workspaces/{}/tmp/clean", cur_ws.workspace_id);
            let mut qp = vec![("work_dir", cur_ws.work_dir.as_str())];
            if req.include_tmp_caches {
                qp.push(("include_caches", "true"));
            }
            match s
                .transport
                .send_request(
                    target_node_id,
                    reqwest::Method::POST,
                    &url_path,
                    &qp,
                    &[],
                    Bytes::new(),
                    None,
                    false,
                )
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(bytes) = resp.bytes().await
                        && let Ok(parsed) =
                            serde_json::from_slice::<CleanWorkspaceTmpResponse>(&bytes)
                    {
                        tmp_reclaimed_files = parsed.removed_files as usize;
                        tmp_reclaimed_bytes = parsed.freed_bytes;
                        if let Ok(lease) = s.repo_handle.acquire() {
                            let _ = lease
                                .merge_workspace_diagnostic_snapshot(
                                    &cur_ws.workspace_id,
                                    Some(parsed.remaining_bytes),
                                    None,
                                    None,
                                )
                                .await;
                        }
                    }
                }
                Ok(resp) => {
                    let status = resp.status();
                    let body = resp.bytes().await.unwrap_or_default();
                    let msg = serde_json::from_slice::<Value>(&body)
                        .ok()
                        .and_then(|v| v.get("message").and_then(Value::as_str).map(str::to_string))
                        .unwrap_or_else(|| format!("HTTP {status}"));
                    warnings.push(format!("清理临时目录未成功：{msg}"));
                }
                Err(err) => {
                    warnings.push(format!("清理临时目录请求失败：{err}"));
                }
            }
        } else {
            warnings.push("工作区当前未在线，临时目录清理需在节点在线后执行。".into());
        }
    }

    if let Ok(lease) = s.repo_handle.acquire() {
        let _ = lease
            .update_workspace_harvest_audit(&cur_ws.workspace_id, None)
            .await;
    }

    Ok(WorkspaceStorageCleanupApplyResponse {
        workspace_id: cur_ws.workspace_id,
        metadata_version: cur_ws.metadata_version.max(1),
        cleaned_files_count,
        archived_files_count,
        tmp_reclaimed_files,
        tmp_reclaimed_bytes,
        git_reclaimed_bytes,
        workspace_commit_sha,
        warnings,
        applied_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{FeatureContextEntry, WorkspaceContextManifest};

    fn dummy_ws(manifest: Option<WorkspaceContextManifest>) -> Workspace {
        Workspace {
            workspace_id: "WS-CLEAN-1".into(),
            name: "Cleanup Test".into(),
            work_dir: "ws-clean-1".into(),
            owner_group: "core".into(),
            common_goal: "test".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Idle,
            assigned_node_id: None,
            current_epoch: 1,
            instance_token: None,
            context_revision: 1,
            head_state_id: None,
            head_commit_sha: None,
            context_digest_sha256: None,
            process_data_store: None,
            active_data_dir: None,
            data_repo_branch: None,
            data_repo_head_sha: None,
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: vec![],
            node_synced_commit_sha: None,
            resource_bundle_digest: None,
            node_synced_resource_digest: None,
            shared_context_digest: None,
            node_synced_shared_context_digest: None,
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            active_task_id: None,
            active_item_id: None,
            pending_interaction: None,
            last_error: None,
            runtime_seq: 0,
            metadata_version: 1,
            context_manifest: manifest,
            governance_policy_revision: 0,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            last_reviewed_commits: BTreeMap::new(),
            auto_review_override: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            activating: false,
            pending_transition: None,
            version: 1,
            created_at: "2026-12-25T00:00:00Z".into(),
            updated_at: "2026-12-25T00:00:00Z".into(),
        }
    }

    #[test]
    fn cleanup_plan_protects_active_manifest_and_non_terminal_drafts_and_skips_collisions() {
        let manifest = WorkspaceContextManifest {
            tier0_charter_files: vec!["artifacts/report_t0.md".into()],
            tier2_index_files: vec!["README.md".into()],
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "ui".into(),
                spec_files: vec!["artifacts/proto_keep.html".into()],
                ..Default::default()
            }],
            locked_paths: vec!["drafts/DRF-LOCKED".into()],
            ..Default::default()
        };
        let ws = dummy_ws(Some(manifest));

        let mut ws_files = BTreeMap::new();
        ws_files.insert("artifacts/report_t0.md".into(), 100);
        ws_files.insert("artifacts/proto_keep.html".into(), 200);
        ws_files.insert("artifacts/report_old.md".into(), 300);
        ws_files.insert("artifacts/report_collision.md".into(), 400);
        ws_files.insert("artifacts/archive/report_collision.md".into(), 400);
        ws_files.insert("drafts/DRF-DONE/DRAFT.md".into(), 120);
        ws_files.insert("drafts/DRF-DONE/shot.png".into(), 5000);
        ws_files.insert("drafts/DRF-ACTIVE/DRAFT.md".into(), 120);
        ws_files.insert("drafts/DRF-ACTIVE/shot.png".into(), 5000);
        ws_files.insert("drafts/DRF-LOCKED/DRAFT.md".into(), 120);
        ws_files.insert("drafts/DRF-LOCKED/shot.png".into(), 5000);
        ws_files.insert("subsessions/SUB-ACTIVE/BRIEF.md".into(), 90);
        ws_files.insert("subsessions/SUB-ORPHAN/BRIEF.md".into(), 90);

        let mut terminal_drafts = HashMap::new();
        terminal_drafts.insert("DRF-DONE".into(), DraftStatus::Completed);
        terminal_drafts.insert("DRF-LOCKED".into(), DraftStatus::Completed);

        let mut active_subs = HashSet::new();
        active_subs.insert("SUB-ACTIVE".into());

        let plan = build_cleanup_plan(
            &ws,
            &ws_files,
            &terminal_drafts,
            Some(&active_subs),
            &[(".taskflow/sessions/main.archive-0001.jsonl".into(), 1024)],
            2,
            2048,
            4096,
        );

        assert_eq!(plan.archive_moves.len(), 1);
        assert_eq!(plan.archive_moves[0].0, "artifacts/report_old.md");
        assert_eq!(plan.draft_attachment_dirs.len(), 1);
        assert_eq!(plan.draft_attachment_dirs[0].0, "drafts/DRF-DONE");
        assert_eq!(plan.completed_draft_dirs.len(), 1);
        assert_eq!(plan.completed_draft_dirs[0].0, "drafts/DRF-DONE");
        assert_eq!(plan.orphan_subsession_dirs.len(), 1);
        assert_eq!(plan.orphan_subsession_dirs[0].0, "subsessions/SUB-ORPHAN");

        // When active_subsession_ids is None (query failed), orphan subsession scan skips fail-closed.
        let plan_fc = build_cleanup_plan(&ws, &ws_files, &terminal_drafts, None, &[], 0, 0, 0);
        assert!(plan_fc.orphan_subsession_dirs.is_empty());

        let cats = plan_to_categories(&plan, true, true, true, None);
        assert_eq!(cats.len(), 6);
        assert_eq!(cats[0].kind, WorkspaceCleanupCategoryKind::CleanTmpDir);
        assert_eq!(cats[0].cache_bytes, 4096);
    }

    #[test]
    fn categories_gate_external_repo_file_ops_while_keeping_tmp_clean_enabled() {
        let plan = CleanupPlan {
            tmp_files: 1,
            tmp_bytes: 512,
            tmp_cache_bytes: 0,
            completed_draft_dirs: vec![("drafts/DRF-DONE".into(), 2, 1024)],
            ..Default::default()
        };
        let cats = plan_to_categories(&plan, true, false, true, Some("外部仓库禁止清理"));
        let tmp_cat = cats
            .iter()
            .find(|c| c.kind == WorkspaceCleanupCategoryKind::CleanTmpDir)
            .unwrap();
        let drf_cat = cats
            .iter()
            .find(|c| c.kind == WorkspaceCleanupCategoryKind::DeleteCompletedDraftDirs)
            .unwrap();
        assert!(tmp_cat.can_apply);
        assert!(!drf_cat.can_apply);
        assert_eq!(drf_cat.blocked_reason.as_deref(), Some("外部仓库禁止清理"));
    }

    #[test]
    fn rcy_f04_orphan_subsession_with_tracked_child_file_is_preserved() {
        let manifest = WorkspaceContextManifest {
            tier0_charter_files: vec!["subsessions/SUB-TRACKED/NOTES.md".into()],
            ..Default::default()
        };
        let ws = dummy_ws(Some(manifest));
        let mut ws_files = BTreeMap::new();
        ws_files.insert("subsessions/SUB-TRACKED/BRIEF.md".into(), 100);
        ws_files.insert("subsessions/SUB-TRACKED/NOTES.md".into(), 200);
        ws_files.insert("subsessions/SUB-ORPHAN/BRIEF.md".into(), 100);
        let active_subs = HashSet::new();
        let plan = build_cleanup_plan(
            &ws,
            &ws_files,
            &HashMap::new(),
            Some(&active_subs),
            &[],
            0,
            0,
            0,
        );
        assert_eq!(plan.orphan_subsession_dirs.len(), 1);
        assert_eq!(plan.orphan_subsession_dirs[0].0, "subsessions/SUB-ORPHAN");
    }

    #[test]
    fn compact_workspace_git_category_is_non_destructive_and_respects_idle_gate() {
        let plan = CleanupPlan {
            git_objects_bytes: COMPACT_GIT_MIN_BYTES + 1024,
            git_needs_compact: true,
            ..Default::default()
        };

        let blocked = plan_to_categories(&plan, true, false, true, Some("工作区处于 ACTIVE 状态"));
        assert_eq!(blocked.len(), 1);
        assert_eq!(
            blocked[0].kind,
            WorkspaceCleanupCategoryKind::CompactWorkspaceGit
        );
        assert!(!blocked[0].destructive);
        assert!(!blocked[0].can_apply);
        assert_eq!(
            blocked[0].blocked_reason.as_deref(),
            Some("工作区处于 ACTIVE 状态")
        );

        let allowed = plan_to_categories(&plan, true, true, true, None);
        assert_eq!(allowed.len(), 1);
        assert!(allowed[0].can_apply);
        assert_eq!(allowed[0].total_bytes, COMPACT_GIT_MIN_BYTES + 1024);
        assert!(
            COMPACT_WORKSPACE_GIT_RPC_TIMEOUT > Duration::from_secs(120),
            "control /git/compact RPC timeout must exceed Agent-side 120s budget"
        );
    }

    #[test]
    fn squash_workspace_git_history_category_is_destructive_and_gates_offline_node() {
        let plan = CleanupPlan {
            git_objects_bytes: SQUASH_GIT_HISTORY_MIN_BYTES + 1024,
            git_needs_compact: true,
            git_can_squash_history: true,
            ..Default::default()
        };
        let offline = plan_to_categories(&plan, false, true, false, None);
        let sq_off = offline
            .iter()
            .find(|c| c.kind == WorkspaceCleanupCategoryKind::SquashWorkspaceGitHistory)
            .unwrap();
        assert!(sq_off.destructive);
        assert!(!sq_off.can_apply);
        assert!(
            sq_off
                .blocked_reason
                .as_deref()
                .unwrap()
                .contains("节点离线")
        );

        let online = plan_to_categories(&plan, true, true, true, None);
        let sq_on = online
            .iter()
            .find(|c| c.kind == WorkspaceCleanupCategoryKind::SquashWorkspaceGitHistory)
            .unwrap();
        assert!(sq_on.destructive);
        assert!(sq_on.can_apply);

        let retry_plan = CleanupPlan {
            git_objects_bytes: SQUASH_GIT_HISTORY_MIN_BYTES + 2048,
            git_can_squash_history: true,
            git_squash_node_retry_only: true,
            ..Default::default()
        };
        let retry_cats = plan_to_categories(&retry_plan, true, true, true, None);
        let sq_retry = retry_cats
            .iter()
            .find(|c| c.kind == WorkspaceCleanupCategoryKind::SquashWorkspaceGitHistory)
            .unwrap();
        assert!(sq_retry.label.contains("重试压实节点"));
        assert!(sq_retry.can_apply);
        let retry_offline = plan_to_categories(&retry_plan, false, true, false, None);
        let sq_retry_off = retry_offline
            .iter()
            .find(|c| c.kind == WorkspaceCleanupCategoryKind::SquashWorkspaceGitHistory)
            .unwrap();
        assert!(!sq_retry_off.can_apply);
    }
}
