use chrono::Utc;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use taskflow_proto::{
    ContextRefreshApplyRequest, ContextRefreshApplyResponse, ContextRefreshDeliveryCandidate,
    ContextRefreshFeatureSuggestion, ContextRefreshFileSignal, ContextRefreshPreviewRequest,
    ContextRefreshPreviewResponse, ContextTierWeights, DraftStatus, FeatureContextEntry,
    GitRepoSource, NodeAdminStatus, NodeHealthStatus, PatchWorkspaceRequest, TaskFlowError,
    Workspace, WorkspaceContextFile, WorkspaceContextManifest, WorkspaceFileTreeResponse,
    WorkspaceStatus, recent_delivery_composite_key,
};

use crate::builtin_git::WorkspaceFileOp;
use crate::control_http::{
    AgentFetchOutcome, AppHttpError, HttpState, commit_and_maybe_dispatch_workspace_files,
    fetch_agent_json_with_fallback, resolve_workspace_file_target,
    send_workspace_metadata_sync_to_endpoint_ex,
};
use crate::draft_triage::{inspect_llm_endpoint_availability, invoke_llm_api};

fn is_ignored_scan_path(path: &str) -> bool {
    let lower = path.trim().replace('\\', "/").to_ascii_lowercase();
    lower.is_empty()
        || lower == ".git"
        || lower.starts_with(".git/")
        || lower == ".taskflow"
        || lower.starts_with(".taskflow/")
        || lower == "tmp"
        || lower.starts_with("tmp/")
        || lower == ".gitignore"
}

fn is_locked_or_dir_locked(path: &str, locked_set: &HashSet<String>) -> bool {
    let clean = path
        .trim()
        .replace('\\', "/")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    locked_set.contains(&clean)
        || locked_set
            .iter()
            .any(|l| !l.is_empty() && clean.starts_with(&format!("{l}/")))
}

fn is_valid_safe_manifest_path(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.chars().any(|c| c.is_control())
        || trimmed.chars().count() > 256
    {
        return false;
    }
    let clean = trimmed.replace('\\', "/");
    !clean.starts_with('/')
        && clean.chars().nth(1) != Some(':')
        && !clean.split('/').any(|s| s == "..")
}

fn is_t0_charter_candidate(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    let file_name = lower.rsplit('/').next().unwrap_or(&lower);
    if !lower.ends_with(".md") && !lower.ends_with(".markdown") {
        return false;
    }
    if lower.starts_with("drafts/") {
        return false;
    }
    file_name == "agents.md"
        || file_name == "claude.md"
        || file_name.contains("invariant")
        || file_name.contains("charter")
        || file_name.contains("constitution")
        || file_name.contains("product_spec")
}

fn is_t2_index_candidate(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    let file_name = lower.rsplit('/').next().unwrap_or(&lower);
    if !lower.ends_with(".md") && !lower.ends_with(".markdown") {
        return false;
    }
    if lower.starts_with("drafts/") {
        return false;
    }
    file_name == "readme.md"
        || file_name.contains("checklist")
        || file_name.contains("delivery_status")
        || file_name.contains("roadmap")
        || file_name == "status.md"
}

fn is_t3_archive_candidate(path: &str, completed_draft_ids: &HashSet<String>) -> Option<String> {
    let lower = path.to_ascii_lowercase();
    let file_name = lower.rsplit('/').next().unwrap_or(&lower);
    if let Some(rest) = lower.strip_prefix("drafts/") {
        let dir_id = rest.split('/').next().unwrap_or("");
        if let Some(drf) = dir_id.strip_prefix("drf-").filter(|s| !s.is_empty()) {
            let upper = format!("DRF-{}", drf.to_ascii_uppercase());
            if completed_draft_ids.contains(&upper) {
                return Some("关联草案已人工验收结单，建议归档至 T3（零自动注入）".into());
            }
        }
    }
    if (lower.starts_with("artifacts/report_") || file_name.starts_with("report_"))
        && lower.ends_with(".md")
    {
        return Some("历史排查/评审报告，建议归档至 T3".into());
    }
    if lower.ends_with(".html") || lower.ends_with(".htm") {
        return Some("静态交互原型文件，建议归档至 T3".into());
    }
    None
}

fn is_design_or_unassigned_doc(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    (lower.ends_with(".md") || lower.ends_with(".markdown"))
        && !lower.starts_with("drafts/")
        && !lower.starts_with("subsessions/")
}

fn guess_best_feature_for_doc<'a>(
    doc_path: &str,
    features: &'a [FeatureContextEntry],
) -> Option<&'a FeatureContextEntry> {
    let lower = doc_path.to_ascii_lowercase();
    let mut best: Option<(usize, &FeatureContextEntry)> = None;
    for f in features {
        let mut score = 0usize;
        let fk = f.feature_key.trim().to_ascii_lowercase();
        if !fk.is_empty() && lower.contains(&fk) {
            score += 5;
        }
        for kw in &f.match_keywords {
            let k = kw.trim().to_ascii_lowercase();
            if k.len() >= 2 && lower.contains(&k) {
                score += 2;
            }
        }
        if score > 0 && best.is_none_or(|(b, _)| score > b) {
            best = Some((score, f));
        }
    }
    best.map(|(_, f)| f)
}

fn check_path_exists_with_data(
    path: &str,
    ws_files: &BTreeMap<String, u64>,
    data_files: &BTreeMap<String, u64>,
    data_probed: bool,
    pds_enabled: bool,
) -> (bool, u64, bool) {
    let trimmed = path.trim().trim_end_matches('/');
    if let Some(&sz) = ws_files.get(trimmed) {
        return (true, sz, false);
    }
    let dir_prefix = format!("{trimmed}/");
    if ws_files.keys().any(|k| k.starts_with(&dir_prefix)) {
        return (true, 0, false);
    }
    if let Some(&sz) = data_files.get(trimmed) {
        return (true, sz, false);
    }
    if data_files.keys().any(|k| k.starts_with(&dir_prefix)) {
        return (true, 0, false);
    }
    // If data repo is enabled but unreachable offline, avoid falsely flagging `docs/` paths as hard dead links.
    let unverified_data = !data_probed && pds_enabled && trimmed.starts_with("docs/");
    (false, 0, unverified_data)
}

pub(crate) async fn preview_workspace_context_refresh(
    s: &HttpState,
    ws_id: &str,
    req: ContextRefreshPreviewRequest,
) -> Result<ContextRefreshPreviewResponse, AppHttpError> {
    let (ws, node, can_live) = resolve_workspace_file_target(s, ws_id).await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let tasks = lease.list_work_tasks(ws_id).await.unwrap_or_default();
    let linked_drafts = lease
        .list_workspace_linked_drafts(ws_id)
        .await
        .unwrap_or_default();
    let completed_draft_ids: HashSet<String> = linked_drafts
        .iter()
        .filter(|d| d.status == DraftStatus::Completed)
        .map(|d| d.draft_id.to_ascii_uppercase())
        .collect();

    let mut warnings = Vec::new();
    let mut ws_files: BTreeMap<String, u64> = BTreeMap::new();
    let mut scan_source = "EMPTY".to_string();

    if can_live && let Some(ref n) = node {
        let url_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
        let query = vec![
            ("scope", "workspace".to_string()),
            ("recursive", "true".to_string()),
            ("include_hidden", "false".to_string()),
            ("work_dir", ws.work_dir.clone()),
            ("limit", "500".to_string()),
        ];
        match fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
            s,
            &n.node.endpoint,
            &url_path,
            &query,
            true,
        )
        .await
        {
            AgentFetchOutcome::Ok(tree) => {
                scan_source = "LIVE_NODE".to_string();
                for ent in tree.entries {
                    if !ent.is_dir && !is_ignored_scan_path(&ent.path) {
                        ws_files.insert(ent.path, ent.size_bytes);
                    }
                }
            }
            AgentFetchOutcome::Fallback(reason) => {
                warnings.push(format!("在线节点目录扫描回退至 Git 快照：{reason}"));
            }
            AgentFetchOutcome::Fatal(err) => return Err(err),
        }
    }

    let mut context_json: Option<WorkspaceContextFile> = None;
    if let Ok(gl) = s.git_handle.acquire()
        && let Some(ref sha) = ws.head_commit_sha
    {
        if scan_source != "LIVE_NODE"
            && let Ok(list) = gl.list_files_at_commit(&ws.workspace_id, sha).await
        {
            scan_source = "GIT_SNAPSHOT".to_string();
            for ent in list {
                if !is_ignored_scan_path(&ent.path) {
                    ws_files.insert(ent.path, ent.size_bytes);
                }
            }
        }
        if let Ok(Some(ctx_bytes)) = gl
            .read_file_at_commit(&ws.workspace_id, sha, ".taskflow/context.json")
            .await
        {
            context_json = serde_json::from_slice(&ctx_bytes).ok();
        }
    }

    if scan_source == "GIT_SNAPSHOT" {
        warnings.push("工作区当前离线或未绑定在线节点，已基于 BuiltinGit 最新快照盘点。".into());
    } else if scan_source == "EMPTY" {
        warnings.push("当前工作区尚无文件提交快照，可先确认目标并补充文档/红线约束。".into());
    }

    // Best-effort data repo scan when live
    let pds_enabled = ws.process_data_store.as_ref().is_some_and(|c| c.enabled);
    let mut data_files: BTreeMap<String, u64> = BTreeMap::new();
    let mut data_hotspots = Vec::new();
    let mut data_probed = false;
    if req.include_data_repo_signals
        && pds_enabled
        && can_live
        && let Some(ref n) = node
    {
        let url_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
        let root_query = vec![
            ("scope", "data".to_string()),
            ("dir", String::new()),
            ("recursive", "false".to_string()),
            ("include_hidden", "false".to_string()),
            ("work_dir", ws.work_dir.clone()),
            ("limit", "100".to_string()),
        ];
        if let AgentFetchOutcome::Ok(root_tree) =
            fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
                s,
                &n.node.endpoint,
                &url_path,
                &root_query,
                true,
            )
            .await
        {
            data_probed = true;
            for ent in root_tree.entries {
                if !is_ignored_scan_path(&ent.path) {
                    if ent.is_dir
                        && matches!(
                            ent.name.as_str(),
                            "crates" | "frontend" | "docs" | "scripts" | "src" | "apps"
                        )
                    {
                        data_hotspots.push(format!("{}/", ent.path.trim_end_matches('/')));
                    } else if !ent.is_dir {
                        data_files.insert(ent.path.clone(), ent.size_bytes);
                        if matches!(ent.name.as_str(), "Cargo.toml" | "package.json") {
                            data_hotspots.push(ent.name);
                        }
                    }
                }
            }
            let docs_query = vec![
                ("scope", "data".to_string()),
                ("dir", "docs".to_string()),
                ("recursive", "true".to_string()),
                ("include_hidden", "false".to_string()),
                ("work_dir", ws.work_dir.clone()),
                ("limit", "200".to_string()),
            ];
            if let AgentFetchOutcome::Ok(docs_tree) =
                fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
                    s,
                    &n.node.endpoint,
                    &url_path,
                    &docs_query,
                    true,
                )
                .await
            {
                for ent in docs_tree.entries {
                    if !ent.is_dir && !is_ignored_scan_path(&ent.path) {
                        data_files.insert(ent.path, ent.size_bytes);
                    }
                }
            }
        }
    } else if req.include_data_repo_signals && pds_enabled && !can_live {
        warnings.push(
            "过程数据目录仅在线时可实时读取，已保留既有 data_repo docs 引用不误判死链。".into(),
        );
    }

    let current_manifest = ws.context_manifest.clone().unwrap_or_default();
    let mut proposed_manifest = current_manifest.clone();

    let locked_set: HashSet<String> = current_manifest
        .locked_paths
        .iter()
        .map(|p| {
            p.trim()
                .replace('\\', "/")
                .trim_end_matches('/')
                .to_ascii_lowercase()
        })
        .filter(|s| !s.is_empty())
        .collect();

    // 1. Collect T2 recent_deliveries candidates and flag duplicates/blanks for pruning
    let mut recent_deliveries = Vec::new();
    if let Some(ref ctx) = context_json
        && let Some(arr) = ctx
            .shared_facts
            .get("recent_deliveries")
            .and_then(Value::as_array)
    {
        let mut latest_idx_for_pair: HashMap<(String, String), usize> = HashMap::new();
        for (idx, item) in arr.iter().enumerate() {
            let tid = item
                .get("task_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            let sum = item
                .get("summary")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            latest_idx_for_pair.insert((tid, sum), idx);
        }
        for (idx, item) in arr.iter().enumerate() {
            let task_id = item
                .get("task_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let item_id = item
                .get("item_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let session_key = item
                .get("session_key")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let turn_count_u64 = item.get("turn_count").and_then(Value::as_u64).unwrap_or(0);
            let turn_count = u32::try_from(turn_count_u64).unwrap_or(u32::MAX);
            let summary = item
                .get("summary")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let updated_at = item
                .get("updated_at")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let key = recent_delivery_composite_key(
                &task_id,
                &item_id,
                &session_key,
                turn_count_u64,
                &updated_at,
            );
            let trimmed_sum = summary.trim();
            let pair = (task_id.trim().to_ascii_lowercase(), trimmed_sum.to_string());
            let is_blank = trimmed_sum.is_empty();
            let is_dup_older = !is_blank && latest_idx_for_pair.get(&pair) != Some(&idx);
            let (suggested_prune, reason) = if is_blank {
                (true, Some("空摘要无效记忆".into()))
            } else if is_dup_older {
                (
                    true,
                    Some("已被同一任务更新交付摘要覆盖（重复记忆）".into()),
                )
            } else {
                (false, None)
            };
            recent_deliveries.push(ContextRefreshDeliveryCandidate {
                key,
                task_id,
                item_id,
                session_key,
                turn_count,
                summary,
                updated_at,
                suggested_prune,
                reason,
            });
        }
    }

    // 2. Track referenced paths to prevent double-suggesting
    let mut tracked_paths: HashSet<String> = HashSet::new();

    // 3. T0 analysis (never auto-remove existing valid T0 paths)
    let mut tier0_signals = Vec::new();
    let mut next_tier0 = Vec::new();
    for p in &current_manifest.tier0_charter_files {
        tracked_paths.insert(p.to_ascii_lowercase());
        let (exists, size_bytes, unverified_data) =
            check_path_exists_with_data(p, &ws_files, &data_files, data_probed, pds_enabled);
        let locked = is_locked_or_dir_locked(p, &locked_set);
        let effective_exists = exists || unverified_data;
        if effective_exists || locked {
            next_tier0.push(p.clone());
        }
        let status = if effective_exists { "KEEP" } else { "STALE" };
        let reason = if exists {
            "既有 T0 宪法文档，有效保留".into()
        } else if unverified_data {
            "数据仓文档（节点离线未验证盘面），默认保留".into()
        } else if locked {
            "路径当前缺失，但已锁定受保护".into()
        } else {
            "文件在当前盘面不存在（死链待清理）".into()
        };
        tier0_signals.push(ContextRefreshFileSignal {
            path: p.clone(),
            exists: effective_exists,
            size_bytes,
            suggested_tier: "T0".into(),
            status: status.into(),
            locked,
            reason,
            suggested_feature_key: None,
        });
    }
    for (path, &sz) in ws_files.iter().chain(data_files.iter()) {
        if tracked_paths.contains(&path.to_ascii_lowercase()) || next_tier0.len() >= 32 {
            continue;
        }
        if is_t0_charter_candidate(path) {
            tracked_paths.insert(path.to_ascii_lowercase());
            next_tier0.push(path.clone());
            tier0_signals.push(ContextRefreshFileSignal {
                path: path.clone(),
                exists: true,
                size_bytes: sz,
                suggested_tier: "T0".into(),
                status: "SUGGESTED".into(),
                locked: false,
                reason: "盘面识别为核心规范/宪法契约文档，建议纳入 T0".into(),
                suggested_feature_key: None,
            });
        }
    }
    proposed_manifest.tier0_charter_files = next_tier0;

    // 4. T1 feature analysis & dynamic activity weights
    let recent_text_haystack = {
        let mut buf = String::new();
        for t in tasks.iter().take(20) {
            buf.push_str(&t.name);
            buf.push('\n');
            buf.push_str(&t.goal_description);
            buf.push('\n');
        }
        for d in linked_drafts.iter().take(20) {
            if let Some(ref title) = d.title {
                buf.push_str(title);
                buf.push('\n');
            }
        }
        if let Some(ref focus) = req.focus_hint {
            buf.push_str(focus);
            buf.push('\n');
        }
        buf.to_ascii_lowercase()
    };

    let mut feature_suggestions = Vec::new();
    for entry in &mut proposed_manifest.feature_context_map {
        let base_weight = entry.weight.clamp(1, 100);
        let hits = entry
            .match_keywords
            .iter()
            .filter(|kw| {
                let k = kw.trim().to_ascii_lowercase();
                !k.is_empty() && recent_text_haystack.contains(&k)
            })
            .count();

        let (suggested_weight, trend) = if entry.locked {
            (base_weight, "🔒 权重已锁定".to_string())
        } else if hits >= 2 {
            let boosted = base_weight.max(85).saturating_add(5).min(95);
            (boosted, format!("↑ 近期命中 {hits} 项任务/草案关键词"))
        } else if hits == 1 {
            (base_weight.clamp(75, 90), "→ 近期活跃".to_string())
        } else if !tasks.is_empty() && base_weight > 70 {
            (
                base_weight.saturating_sub(10).max(65),
                "↓ 近期任务未命中".to_string(),
            )
        } else {
            (base_weight, "→ 保持权重".to_string())
        };
        entry.weight = suggested_weight;

        let mut kept_specs = Vec::new();
        let mut stale_spec_files = Vec::new();
        for sp in &entry.spec_files {
            tracked_paths.insert(sp.to_ascii_lowercase());
            let (exists, _, unverified_data) =
                check_path_exists_with_data(sp, &ws_files, &data_files, data_probed, pds_enabled);
            if exists || unverified_data || is_locked_or_dir_locked(sp, &locked_set) {
                kept_specs.push(sp.clone());
            } else {
                stale_spec_files.push(sp.clone());
            }
        }
        entry.spec_files = kept_specs;
        let missing_guard = entry.test_commands.is_empty();
        feature_suggestions.push(ContextRefreshFeatureSuggestion {
            entry: entry.clone(),
            base_weight,
            trend,
            suggested_spec_files: Vec::new(),
            stale_spec_files,
            suggested_keywords: Vec::new(),
            missing_guard,
        });
    }

    // 5. T2 index analysis
    let mut tier2_signals = Vec::new();
    let mut next_tier2 = Vec::new();
    for p in &current_manifest.tier2_index_files {
        tracked_paths.insert(p.to_ascii_lowercase());
        let (exists, size_bytes, unverified_data) =
            check_path_exists_with_data(p, &ws_files, &data_files, data_probed, pds_enabled);
        let locked = is_locked_or_dir_locked(p, &locked_set);
        let effective_exists = exists || unverified_data;
        if effective_exists || locked {
            next_tier2.push(p.clone());
        }
        tier2_signals.push(ContextRefreshFileSignal {
            path: p.clone(),
            exists: effective_exists,
            size_bytes,
            suggested_tier: "T2".into(),
            status: if effective_exists { "KEEP" } else { "STALE" }.into(),
            locked,
            reason: if effective_exists {
                "既有 T2 活跃记忆索引文档".into()
            } else {
                "文件在当前盘面不存在（死链待清理）".into()
            },
            suggested_feature_key: None,
        });
    }
    for (path, &sz) in ws_files.iter().chain(data_files.iter()) {
        if tracked_paths.contains(&path.to_ascii_lowercase()) || next_tier2.len() >= 32 {
            continue;
        }
        if is_t2_index_candidate(path) {
            tracked_paths.insert(path.to_ascii_lowercase());
            next_tier2.push(path.clone());
            tier2_signals.push(ContextRefreshFileSignal {
                path: path.clone(),
                exists: true,
                size_bytes: sz,
                suggested_tier: "T2".into(),
                status: "SUGGESTED".into(),
                locked: false,
                reason: "盘面识别为总览/台账/路线图索引文档，建议纳入 T2".into(),
                suggested_feature_key: None,
            });
        }
    }
    proposed_manifest.tier2_index_files = next_tier2;

    // 6. T3 explicit archive analysis + unassigned docs
    let mut tier3_signals = Vec::new();
    let mut next_tier3 = Vec::new();
    let mut seen_t3 = BTreeSet::new();
    for p in &current_manifest.tier3_archive_files {
        let norm = p.trim().trim_end_matches('/').to_ascii_lowercase();
        tracked_paths.insert(norm.clone());
        tracked_paths.insert(p.trim().to_ascii_lowercase());
        if seen_t3.insert(norm) {
            let (exists, size_bytes, unverified_data) =
                check_path_exists_with_data(p, &ws_files, &data_files, data_probed, pds_enabled);
            let effective_exists = exists || unverified_data;
            let locked = is_locked_or_dir_locked(p, &locked_set);
            if effective_exists || locked {
                next_tier3.push(p.clone());
            }
            tier3_signals.push(ContextRefreshFileSignal {
                path: p.clone(),
                exists: effective_exists,
                size_bytes,
                suggested_tier: "T3".into(),
                status: if effective_exists { "KEEP" } else { "STALE" }.into(),
                locked,
                reason: "已显式归档 T3（后续刷新不自动提权）".into(),
                suggested_feature_key: None,
            });
        }
    }

    // Group completed draft folders once rather than emitting every file under drafts/DRF-xxx/
    let mut draft_dirs_added: HashSet<String> = HashSet::new();
    let mut unassigned_docs = Vec::new();
    for (path, &sz) in ws_files.iter().chain(data_files.iter()) {
        if tracked_paths.contains(&path.to_ascii_lowercase()) {
            continue;
        }
        let lower = path.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("drafts/")
            && let Some(seg) = rest.split('/').next()
            && seg.starts_with("drf-")
        {
            let dir_rel = format!(
                "drafts/{}/",
                &path["drafts/".len().."drafts/".len() + seg.len()]
            );
            if !draft_dirs_added.insert(dir_rel.to_ascii_lowercase()) {
                continue;
            }
            if let Some(reason) = is_t3_archive_candidate(path, &completed_draft_ids) {
                let norm = dir_rel.trim_end_matches('/').to_ascii_lowercase();
                if seen_t3.insert(norm) && next_tier3.len() < 64 {
                    next_tier3.push(dir_rel.clone());
                    tier3_signals.push(ContextRefreshFileSignal {
                        path: dir_rel,
                        exists: true,
                        size_bytes: sz,
                        suggested_tier: "T3".into(),
                        status: "SUGGESTED".into(),
                        locked: false,
                        reason,
                        suggested_feature_key: None,
                    });
                }
            }
            continue;
        }

        if let Some(reason) = is_t3_archive_candidate(path, &completed_draft_ids) {
            let norm = path.to_ascii_lowercase();
            if !is_locked_or_dir_locked(path, &locked_set)
                && seen_t3.insert(norm)
                && next_tier3.len() < 64
            {
                next_tier3.push(path.clone());
                tier3_signals.push(ContextRefreshFileSignal {
                    path: path.clone(),
                    exists: true,
                    size_bytes: sz,
                    suggested_tier: "T3".into(),
                    status: "SUGGESTED".into(),
                    locked: false,
                    reason,
                    suggested_feature_key: None,
                });
            }
            continue;
        }

        if is_design_or_unassigned_doc(path) && unassigned_docs.len() < 40 {
            let matched_feat =
                guess_best_feature_for_doc(path, &proposed_manifest.feature_context_map);
            let reason = if let Some(f) = matched_feat {
                format!("新增/未分级文档，建议归入 T1 特性 `{}`", f.feature_key)
            } else {
                "新增/未分级 Markdown 文档，请确认归属特性或归档 T3".into()
            };
            unassigned_docs.push(ContextRefreshFileSignal {
                path: path.clone(),
                exists: true,
                size_bytes: sz,
                suggested_tier: if matched_feat.is_some() {
                    "T1"
                } else {
                    "UNASSIGNED"
                }
                .into(),
                status: "UNASSIGNED".into(),
                locked: false,
                reason,
                suggested_feature_key: matched_feat.map(|f| f.feature_key.clone()),
            });
        }
    }
    proposed_manifest.tier3_archive_files = next_tier3;

    // 7. Optional LLM semantic refinement when requested and configured
    let mut effective_mode = "RULE".to_string();
    let (llm_available, llm_endpoint_label) = inspect_llm_endpoint_availability(&lease).await;
    if req.mode.trim().eq_ignore_ascii_case("LLM") {
        if !llm_available {
            warnings.push("未配置或不可用的共享 LLM 端点，已自动使用规则快扫结果。".into());
        } else if let Ok(settings) = lease.get_draft_triage_settings().await {
            match run_llm_semantic_refinement(
                &lease,
                &settings,
                &ws,
                req.focus_hint.as_deref(),
                &proposed_manifest,
                &unassigned_docs,
                &feature_suggestions,
            )
            .await
            {
                Ok(llm_patch) => {
                    effective_mode = "LLM".to_string();
                    apply_validated_llm_refinement(
                        llm_patch,
                        &ws_files,
                        &data_files,
                        &locked_set,
                        &mut proposed_manifest,
                        &mut feature_suggestions,
                        &mut unassigned_docs,
                    );
                }
                Err(err) => {
                    warnings.push(format!("共享 LLM 语义整理失败，已回退规则快扫结果：{err}"));
                }
            }
        }
    }

    let workspace_file_candidates: Vec<String> = ws_files
        .keys()
        .chain(data_files.keys())
        .filter(|p| {
            let l = p.to_ascii_lowercase();
            l.ends_with(".md") || l.ends_with(".markdown") || l.ends_with(".txt")
        })
        .take(200)
        .cloned()
        .collect();

    Ok(ContextRefreshPreviewResponse {
        workspace_id: ws.workspace_id,
        metadata_version: ws.metadata_version.max(1),
        workspace_status: ws.status,
        scan_source,
        effective_mode,
        llm_available,
        llm_endpoint_label,
        data_repo_branch: ws.data_repo_branch,
        data_repo_head_sha: ws.data_repo_head_sha,
        data_hotspots,
        common_goal: ws.common_goal,
        current_manifest,
        proposed_manifest,
        tier0_signals,
        feature_suggestions,
        unassigned_docs,
        tier2_signals,
        tier3_signals,
        recent_deliveries,
        workspace_file_candidates,
        warnings,
        scanned_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    })
}

async fn run_llm_semantic_refinement(
    repo: &taskflow_storage::TaskFlowRepo,
    settings: &taskflow_proto::DraftTriageSettings,
    ws: &Workspace,
    focus_hint: Option<&str>,
    proposed: &WorkspaceContextManifest,
    unassigned_docs: &[ContextRefreshFileSignal],
    feature_suggestions: &[ContextRefreshFeatureSuggestion],
) -> taskflow_proto::TaskFlowResult<Value> {
    let sys = "你是 TaskFlow 上下文治理助手。仅返回严格 JSON 对象，包含可选字段：\
\"feature_updates\": [{\"feature_key\": str, \"weight\": 1..100, \"add_keywords\": [str]}],\
\"doc_assignments\": [{\"path\": str, \"tier\": \"T0\"|\"T1\"|\"T2\"|\"T3\", \"feature_key\": str|null, \"reason\": str}]。\
禁止删除已有 T0 或 locked_paths 文档。";
    let user = json!({
        "workspace_id": ws.workspace_id,
        "common_goal": ws.common_goal,
        "focus_hint": focus_hint.unwrap_or(""),
        "locked_paths": proposed.locked_paths,
        "features": feature_suggestions.iter().map(|fs| json!({
            "feature_key": fs.entry.feature_key,
            "weight": fs.entry.weight,
            "locked": fs.entry.locked,
            "keywords_count": fs.entry.match_keywords.len(),
            "trend": fs.trend,
        })).collect::<Vec<_>>(),
        "unassigned_docs": unassigned_docs.iter().take(25).map(|d| &d.path).collect::<Vec<_>>(),
    });
    invoke_llm_api(repo, settings, sys, &user.to_string()).await
}

fn apply_validated_llm_refinement(
    patch: Value,
    ws_files: &BTreeMap<String, u64>,
    data_files: &BTreeMap<String, u64>,
    locked_set: &HashSet<String>,
    manifest: &mut WorkspaceContextManifest,
    feature_suggestions: &mut [ContextRefreshFeatureSuggestion],
    unassigned_docs: &mut [ContextRefreshFileSignal],
) {
    if let Some(updates) = patch.get("feature_updates").and_then(Value::as_array) {
        for upd in updates {
            let Some(fk) = upd
                .get("feature_key")
                .and_then(Value::as_str)
                .map(str::trim)
            else {
                continue;
            };
            let Some(feat) = manifest
                .feature_context_map
                .iter_mut()
                .find(|f| f.feature_key.eq_ignore_ascii_case(fk))
            else {
                continue;
            };
            if !feat.locked
                && let Some(w) = upd.get("weight").and_then(Value::as_u64)
                && (1..=100).contains(&w)
            {
                feat.weight = w as u8;
            }
            if let Some(fs) = feature_suggestions
                .iter_mut()
                .find(|s| s.entry.feature_key.eq_ignore_ascii_case(fk))
            {
                fs.entry.weight = feat.weight;
                if let Some(kws) = upd.get("add_keywords").and_then(Value::as_array) {
                    for k in kws {
                        if let Some(kw) = k.as_str().map(str::trim).filter(|s| !s.is_empty())
                            && kw.chars().count() <= 48
                            && !kw.chars().any(|c| c.is_control())
                            && !feat
                                .match_keywords
                                .iter()
                                .any(|existing| existing.eq_ignore_ascii_case(kw))
                            && !fs
                                .suggested_keywords
                                .iter()
                                .any(|existing| existing.eq_ignore_ascii_case(kw))
                        {
                            fs.suggested_keywords.push(kw.to_string());
                        }
                    }
                }
            }
        }
    }

    if let Some(assigns) = patch.get("doc_assignments").and_then(Value::as_array) {
        for a in assigns {
            let Some(path) = a.get("path").and_then(Value::as_str).map(str::trim) else {
                continue;
            };
            if !is_valid_safe_manifest_path(path)
                || is_locked_or_dir_locked(path, locked_set)
                || (!ws_files.contains_key(path) && !data_files.contains_key(path))
            {
                continue;
            }
            let tier = a
                .get("tier")
                .and_then(Value::as_str)
                .unwrap_or("UNASSIGNED")
                .trim()
                .to_ascii_uppercase();
            if !matches!(tier.as_str(), "T0" | "T1" | "T2" | "T3") {
                continue;
            }
            if let Some(doc) = unassigned_docs.iter_mut().find(|d| d.path == path) {
                doc.suggested_tier = tier;
                doc.suggested_feature_key = a
                    .get("feature_key")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string);
                if let Some(reason) = a.get("reason").and_then(Value::as_str).map(str::trim)
                    && !reason.is_empty()
                {
                    doc.reason = format!("LLM 语义建议：{reason}");
                }
            }
        }
    }
}

pub(crate) async fn apply_workspace_context_refresh(
    s: &HttpState,
    ws_id: &str,
    req: ContextRefreshApplyRequest,
) -> Result<ContextRefreshApplyResponse, AppHttpError> {
    let now_str = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let mut warnings = Vec::new();
    let mut updated = if req.reanchor_only {
        lease.bump_workspace_metadata_version(ws_id).await?
    } else {
        let cur_ws = lease.get_workspace(ws_id).await?;
        let mut manifest = req
            .context_manifest
            .clone()
            .or(cur_ws.context_manifest.clone())
            .unwrap_or_default();
        manifest.last_refreshed_at = Some(now_str.clone());
        let mode_label = req
            .refresh_mode
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("MANUAL")
            .to_ascii_uppercase();
        manifest.last_refresh_mode = Some(mode_label);
        if manifest.tier_weights == ContextTierWeights::default()
            && cur_ws
                .context_manifest
                .as_ref()
                .is_some_and(|m| m.tier_weights != ContextTierWeights::default())
            && req.context_manifest.is_none()
        {
            manifest.tier_weights = cur_ws
                .context_manifest
                .as_ref()
                .map(|m| m.tier_weights)
                .unwrap_or_default();
        }
        lease
            .patch_workspace(
                ws_id,
                PatchWorkspaceRequest {
                    common_goal: req.common_goal.clone(),
                    context_manifest: Some(manifest),
                    ..Default::default()
                },
            )
            .await?
    };

    let mut starter_charter_written = false;
    if req.create_starter_charter && !req.reanchor_only {
        let can_write_starter =
            matches!(
                updated.status,
                WorkspaceStatus::Unbound | WorkspaceStatus::Idle | WorkspaceStatus::Completed
            ) && matches!(updated.git_source, GitRepoSource::BuiltinManaged { .. });
        if !can_write_starter {
            warnings.push(
                "仅支持 BuiltinGit 工作区在空闲/未绑定状态生成初始 artifacts/charter.md，已安全跳过文件写入。"
                    .into(),
            );
        } else {
            let already_exists = if let Ok(gl) = s.git_handle.acquire()
                && let Some(ref sha) = updated.head_commit_sha
            {
                gl.read_file_at_commit(&updated.workspace_id, sha, "artifacts/charter.md")
                    .await
                    .ok()
                    .flatten()
                    .is_some()
            } else {
                false
            };
            if already_exists {
                warnings.push("工作区已存在 artifacts/charter.md，未覆盖现有内容。".into());
            } else {
                let notes = updated
                    .context_manifest
                    .as_ref()
                    .map(|m| m.charter_notes.clone())
                    .unwrap_or_default();
                let mut content = format!(
                    "# 工作区核心宪法与开发边界（{}）\n\n## 全局目标\n\n{}\n\n## 核心红线与补充约束\n\n",
                    updated.name, updated.common_goal
                );
                if notes.is_empty() {
                    content.push_str("- 严禁未经核验擅自修改 T0 核心架构与安全不变量。\n");
                } else {
                    for n in &notes {
                        content.push_str(&format!("- {}\n", n.trim()));
                    }
                }
                let auto_dispatch = matches!(
                    updated.status,
                    WorkspaceStatus::Idle | WorkspaceStatus::Completed
                );
                match commit_and_maybe_dispatch_workspace_files(
                    s,
                    &updated.workspace_id,
                    vec![WorkspaceFileOp::Upsert {
                        path: "artifacts/charter.md".into(),
                        content,
                        base_sha256: None,
                    }],
                    updated.head_commit_sha.as_deref(),
                    "docs(t0): initialize workspace starter charter via context refresh wizard",
                    auto_dispatch,
                )
                .await
                {
                    Ok(mut_resp) => {
                        updated = mut_resp.workspace;
                        starter_charter_written = true;
                        let mut manifest = updated.context_manifest.clone().unwrap_or_default();
                        if !manifest
                            .tier0_charter_files
                            .iter()
                            .any(|p| p == "artifacts/charter.md")
                            && manifest.tier0_charter_files.len() < 32
                        {
                            manifest
                                .tier0_charter_files
                                .push("artifacts/charter.md".to_string());
                            if let Ok(next_ws) = lease
                                .patch_workspace(
                                    &updated.workspace_id,
                                    PatchWorkspaceRequest {
                                        context_manifest: Some(manifest),
                                        ..Default::default()
                                    },
                                )
                                .await
                            {
                                updated = next_ws;
                            }
                        }
                    }
                    Err(AppHttpError(err)) => {
                        warnings.push(format!("生成 artifacts/charter.md 已安全跳过：{err}"));
                    }
                }
            }
        }
    }

    let online_node_ep = if !matches!(
        updated.status,
        WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
    ) && updated.current_epoch > 0
        && let Some(ref node_id) = updated.assigned_node_id
        && let Ok(node) = lease.get_node(node_id).await
        && node.node.admin_status == NodeAdminStatus::Online
        && node.node.health_status == NodeHealthStatus::Healthy
        && !node.node.endpoint.trim().is_empty()
        && !node.node.endpoint.starts_with("sim://")
    {
        Some(node.node.endpoint)
    } else {
        None
    };

    let (agent_sync_status, checkpoint_triggered, reanchor_scheduled, pruned_delivery_count) =
        if let Some(ref ep) = online_node_ep {
            if let Some(sync_resp) = send_workspace_metadata_sync_to_endpoint_ex(
                &s.int_http,
                &s.cluster_token,
                ep,
                &updated,
                req.force_reanchor,
                req.rebuild_t2_memory,
                req.prune_recent_delivery_keys,
            )
            .await
            {
                let status_str = if sync_resp.checkpoint_triggered {
                    "SYNCED_AND_CHECKPOINTED"
                } else {
                    "SYNCED_DEFERRED_CHECKPOINT"
                };
                (
                    status_str.to_string(),
                    sync_resp.checkpoint_triggered,
                    sync_resp.reanchor_scheduled,
                    sync_resp.pruned_delivery_count,
                )
            } else {
                warnings.push("热同步在线计算节点未成功，已持久化至 Control，将在节点恢复或下次心跳自动拉齐。".into());
                ("SYNC_FAILED_DEFERRED".to_string(), false, false, 0)
            }
        } else {
            if !req.prune_recent_delivery_keys.is_empty() || req.rebuild_t2_memory {
                warnings.push("工作区当前未在活跃在线态，已保存新分级权重配置；T2 记忆去重可在工作区激活在线后执行。".into());
            }
            ("DEFERRED_UNTIL_ACTIVE".to_string(), false, false, 0)
        };

    Ok(ContextRefreshApplyResponse {
        metadata_version: updated.metadata_version.max(1),
        workspace: updated,
        agent_sync_status,
        checkpoint_triggered,
        reanchor_scheduled,
        pruned_delivery_count,
        starter_charter_written,
        warnings,
        applied_at: now_str,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rule_classifiers_and_llm_merge_respect_locked_and_safe_paths() {
        let completed: HashSet<String> = ["DRF-20261212-DONE".to_string()].into_iter().collect();
        assert!(is_t0_charter_candidate(
            "artifacts/product_spec_and_ui_invariants.md"
        ));
        assert!(is_t0_charter_candidate("AGENTS.md"));
        assert!(!is_t0_charter_candidate("drafts/DRF-1/charter.md"));
        assert!(is_t2_index_candidate("README.md"));
        assert!(is_t2_index_candidate(
            "artifacts/delivery_status_and_release_checklist.md"
        ));
        assert!(is_t3_archive_candidate("drafts/DRF-20261212-DONE/DRAFT.md", &completed).is_some());
        assert!(is_t3_archive_candidate("artifacts/report_audit.md", &completed).is_some());
        assert!(is_t3_archive_candidate("artifacts/proto.html", &completed).is_some());

        let ws_files: BTreeMap<String, u64> = [
            ("docs/design_wizard.md".to_string(), 1024),
            ("artifacts/locked_doc.md".to_string(), 512),
        ]
        .into_iter()
        .collect();
        let data_files = BTreeMap::new();
        let locked_set: HashSet<String> = ["artifacts/locked_doc.md".to_string()]
            .into_iter()
            .collect();
        let mut manifest = WorkspaceContextManifest {
            feature_context_map: vec![
                FeatureContextEntry {
                    feature_key: "wizard".into(),
                    weight: 80,
                    locked: false,
                    ..Default::default()
                },
                FeatureContextEntry {
                    feature_key: "locked-feat".into(),
                    weight: 70,
                    locked: true,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut feature_suggestions = vec![
            ContextRefreshFeatureSuggestion {
                entry: manifest.feature_context_map[0].clone(),
                base_weight: 80,
                ..Default::default()
            },
            ContextRefreshFeatureSuggestion {
                entry: manifest.feature_context_map[1].clone(),
                base_weight: 70,
                ..Default::default()
            },
        ];
        let mut unassigned = vec![
            ContextRefreshFileSignal {
                path: "docs/design_wizard.md".into(),
                exists: true,
                size_bytes: 1024,
                suggested_tier: "UNASSIGNED".into(),
                status: "UNASSIGNED".into(),
                ..Default::default()
            },
            ContextRefreshFileSignal {
                path: "artifacts/locked_doc.md".into(),
                exists: true,
                size_bytes: 512,
                suggested_tier: "T0".into(),
                status: "KEEP".into(),
                locked: true,
                ..Default::default()
            },
        ];
        let llm_patch = json!({
            "feature_updates": [
                { "feature_key": "wizard", "weight": 94, "add_keywords": ["向导", "context-refresh"] },
                { "feature_key": "locked-feat", "weight": 99, "add_keywords": ["ok"] }
            ],
            "doc_assignments": [
                { "path": "docs/design_wizard.md", "tier": "T1", "feature_key": "wizard", "reason": "核心设计" },
                { "path": "artifacts/locked_doc.md", "tier": "T3", "reason": "禁止覆盖锁定" },
                { "path": "../escape.md", "tier": "T0", "reason": "越界路径拒绝" }
            ]
        });
        apply_validated_llm_refinement(
            llm_patch,
            &ws_files,
            &data_files,
            &locked_set,
            &mut manifest,
            &mut feature_suggestions,
            &mut unassigned,
        );
        assert_eq!(manifest.feature_context_map[0].weight, 94);
        assert_eq!(manifest.feature_context_map[1].weight, 70);
        assert_eq!(
            feature_suggestions[0].suggested_keywords,
            vec!["向导".to_string(), "context-refresh".to_string()]
        );
        assert_eq!(unassigned[0].suggested_tier, "T1");
        assert_eq!(
            unassigned[0].suggested_feature_key.as_deref(),
            Some("wizard")
        );
        assert_eq!(unassigned[1].suggested_tier, "T0");
    }
}
