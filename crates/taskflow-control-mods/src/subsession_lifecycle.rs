use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use modorch::ServiceHandle;
use serde_json::{Value, json};
use taskflow_proto::{
    AcpPermissionMode, CommitReason, DraftDispatchMode, DraftEntry, DraftStatus,
    ExecuteWorkspaceItemRequest, ExecutionDriverMode, GitRepoSource, ManagedSubsessionStatus,
    NodeAdminStatus, NodeHealthStatus, PatchTaskItemRequest, ReclaimWorkspaceSubsessionsResponse,
    SessionMode, SubsessionReclaimStatus, TaskFlowError, TaskFlowResult, TaskItem, TaskItemAction,
    TaskItemStatus, UpdateRole, WorkspaceInputAck, WorkspaceInputCommand, WorkspaceInputPayload,
    WorkspaceManagedSubsession, WorkspaceStatus, is_ephemeral_subsession_key,
    is_review_subsession_key, sanitize_session_key,
};

fn is_non_review_ephemeral_subsession_key(sk: &str) -> bool {
    is_ephemeral_subsession_key(sk) && !is_review_subsession_key(sk)
}
use taskflow_storage::TaskFlowRepo;
use tokio::sync::{Mutex, OwnedMutexGuard};
use uuid::Uuid;

use crate::agent_transport::AgentTransport;
use crate::builtin_git::{BuiltinGitService, WorkspaceFileOp};
use crate::messages::{WorkspaceReclaimSubsessionsMsg, decode_agent_http_error};
use crate::state_ledger::{
    DispatchAttempt, WorkspaceDispatchLocks, dispatch_next_runnable_item_unlocked,
    reactivate_fenced_workspace, resolve_git_activation_source_async,
    sync_pending_workspace_edits_if_needed, sync_pending_workspace_resources_if_needed,
};

pub(crate) type WorkspaceReclaimLocks = Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>;

async fn acquire_workspace_reclaim_lock(
    locks: &WorkspaceReclaimLocks,
    workspace_id: &str,
    wait_if_inflight: bool,
) -> Option<OwnedMutexGuard<()>> {
    let ws_lock = {
        let mut map = locks.lock().await;
        map.entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    };
    if wait_if_inflight {
        tokio::time::timeout(std::time::Duration::from_secs(30), ws_lock.lock_owned())
            .await
            .ok()
    } else {
        ws_lock.try_lock_owned().ok()
    }
}

fn clip_preview(text: &str, max_chars: usize) -> String {
    let trimmed = text.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let mut out: String = trimmed.chars().take(max_chars).collect();
    out.push_str("...");
    out
}

pub(crate) fn extract_outcome_preview(val: Option<&Value>) -> Option<String> {
    let v = val?;
    if let Some(s) = v
        .get("turn_harvest")
        .and_then(|th| th.get("summary"))
        .and_then(Value::as_str)
    {
        let clean = s.trim();
        if !clean.is_empty() {
            return Some(clip_preview(clean, 500));
        }
    }
    for key in ["response_preview", "summary", "message", "output_preview"] {
        if let Some(s) = v.get(key).and_then(Value::as_str) {
            let clean = s.trim();
            if !clean.is_empty() {
                return Some(clip_preview(clean, 500));
            }
        }
    }
    None
}

pub(crate) fn extract_outcome_turn_id(val: Option<&Value>) -> Option<String> {
    val?.get("turn_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub(crate) fn is_session_lifecycle_close_outcome(val: Option<&Value>) -> bool {
    val.and_then(|v| v.get("status"))
        .and_then(Value::as_str)
        .is_some_and(|st| {
            matches!(
                st,
                "closed_session" | "completed_session" | "destroyed_session" | "reclaimed_session"
            )
        })
}

fn make_clear_target_ex(d: &DraftEntry) -> taskflow_storage::DeliveryMdClearTargetEx {
    taskflow_storage::DeliveryMdClearTargetEx {
        base: taskflow_storage::DeliveryMdClearTarget {
            draft_id: d.draft_id.clone(),
            delivered_commit_sha: d.delivered_commit_sha.clone(),
            delivered_release_tag: d.delivered_release_tag.clone(),
            delivery_sync_note: d.delivery_sync_note.clone(),
        },
        delivered_commits_json: (!d.delivered_commits.is_empty())
            .then(|| serde_json::to_string(&d.delivered_commits).ok())
            .flatten(),
    }
}

fn reclaim_status_label(status: Option<SubsessionReclaimStatus>) -> &'static str {
    match status {
        None | Some(SubsessionReclaimStatus::Active) => "ACTIVE",
        Some(SubsessionReclaimStatus::PendingMainReclaim) => "PENDING_MAIN_RECLAIM",
        Some(SubsessionReclaimStatus::MainReclaiming) => "MAIN_RECLAIMING",
        Some(SubsessionReclaimStatus::Reclaimed) => "RECLAIMED",
        Some(SubsessionReclaimStatus::Destroyed) => "DESTROYED",
        Some(SubsessionReclaimStatus::ReclaimFailed) => "RECLAIM_FAILED",
    }
}

/// Builds a transient `system_context` block informing the `"main"` session of active or
/// pending-reclamation sub-sessions (`sub-*` managed subsessions & legacy `draft-*`).
pub(crate) async fn build_workspace_subsession_status_context(
    lease: &TaskFlowRepo,
    workspace_id: &str,
) -> TaskFlowResult<Option<String>> {
    let drafts = lease
        .list_workspace_active_subsession_drafts(workspace_id)
        .await?;
    let managed = lease
        .list_workspace_managed_subsessions(workspace_id)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|s| !matches!(s.status, ManagedSubsessionStatus::Destroyed))
        .collect::<Vec<_>>();
    if drafts.is_empty() && managed.is_empty() {
        return Ok(None);
    }

    let items = lease
        .list_workspace_items(workspace_id)
        .await
        .unwrap_or_default();
    let item_map: HashMap<String, _> = items
        .into_iter()
        .map(|it| (it.item_id.clone(), it))
        .collect();

    let mut lines = vec![
        "[TaskFlow 派生子会话状态自动感知]".to_string(),
        "以下为当前 workspace 尚未销毁的子会话状态与产物位置（完成后经 `main` 验收后自动销毁）："
            .to_string(),
    ];

    for sub in managed {
        let it_opt = item_map.get(&sub.item_id);
        let item_status = it_opt
            .map(|it| format!("{:?}", it.status))
            .unwrap_or_else(|| "Unknown".to_string());
        let preview = it_opt
            .and_then(|it| extract_outcome_preview(it.structured_outcome.as_ref()))
            .or_else(|| sub.review_note.as_deref().map(|n| clip_preview(n, 300)))
            .unwrap_or_else(|| "暂无摘要".to_string());
        lines.push(format!(
            "- subsession_id={} | title=\"{}\" | session_key={} | task_id={} | item_id={} | sub_status={} | item_status={} | rework_count={} | brief=subsessions/{}/BRIEF.md | outcome_file=.taskflow/outcomes/{}.json | preview=\"{}\"",
            sub.subsession_id,
            clip_preview(&sub.title, 80).replace('"', "'"),
            sub.session_key,
            sub.task_id,
            sub.item_id,
            sub.status.as_str(),
            item_status,
            sub.rework_count,
            sub.subsession_id,
            sub.task_id,
            preview.replace('\n', " ").replace('"', "'"),
        ));
    }

    for d in drafts {
        let sk = d
            .dispatched_session_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("-");
        let task_id = d
            .dispatched_task_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("-");
        let item_opt = d
            .dispatched_item_id
            .as_deref()
            .and_then(|id| item_map.get(id));
        let item_status = item_opt
            .map(|it| format!("{:?}", it.status))
            .unwrap_or_else(|| "Unknown".to_string());
        let exec_stage = d
            .execution
            .as_ref()
            .map(|e| e.summary_state.as_str())
            .unwrap_or("Unknown");
        let outcome_path = d
            .dispatched_task_id
            .as_deref()
            .map(|tid| format!(".taskflow/outcomes/{tid}.json"))
            .unwrap_or_else(|| "-".to_string());
        let preview = item_opt
            .and_then(|it| extract_outcome_preview(it.structured_outcome.as_ref()))
            .or_else(|| {
                d.execution
                    .as_ref()
                    .and_then(|e| e.outcome_preview.as_deref())
                    .map(|s| clip_preview(s, 300))
            })
            .unwrap_or_else(|| "暂无摘要".to_string());

        lines.push(format!(
            "- draft_id={} | title=\"{}\" | session_key={} | task_id={} | reclaim_status={} | item_status={} | exec_stage={} | draft_md=drafts/{}/DRAFT.md | outcome_file={} | preview=\"{}\"",
            d.draft_id,
            clip_preview(d.title.as_deref().unwrap_or(&d.draft_id), 80).replace('"', "'"),
            sk,
            task_id,
            reclaim_status_label(d.subsession_reclaim_status),
            item_status,
            exec_stage,
            d.draft_id,
            outcome_path,
            preview.replace('\n', " ").replace('"', "'"),
        ));
    }

    Ok(Some(lines.join("\n")))
}

/// Builds the prompt for the automatic `"main"` deliverable verification, organization,
/// and context reclamation turn. Never embeds `draft.raw_content` verbatim.
pub(crate) async fn build_main_subsession_reclaim_prompt(
    lease: &TaskFlowRepo,
    workspace_id: &str,
    drafts: &[DraftEntry],
) -> String {
    let items = lease
        .list_workspace_items(workspace_id)
        .await
        .unwrap_or_default();
    let item_map: HashMap<String, _> = items
        .into_iter()
        .map(|it| (it.item_id.clone(), it))
        .collect();

    let mut sections = vec![
        "以下临时派生子会话（`draft-*`）已完成对应草案任务执行，现自动触发主会话（main）进行产物验收、工作区整理与上下文管理回收：".to_string(),
    ];

    for d in drafts {
        let sk = d
            .dispatched_session_key
            .as_deref()
            .unwrap_or("draft-unknown");
        let task_id = d.dispatched_task_id.as_deref().unwrap_or("-");
        let item_id = d.dispatched_item_id.as_deref().unwrap_or("-");
        let item_opt = d
            .dispatched_item_id
            .as_deref()
            .and_then(|id| item_map.get(id));
        let outcome_preview = item_opt
            .and_then(|it| extract_outcome_preview(it.structured_outcome.as_ref()))
            .or_else(|| {
                d.execution
                    .as_ref()
                    .and_then(|e| e.outcome_preview.as_deref())
                    .map(|s| clip_preview(s, 400))
            })
            .unwrap_or_else(|| "请读取 outcome JSON 与工作区文件核对执行产物".to_string());
        let review_info = d
            .last_review_status
            .as_deref()
            .map(|s| {
                let note = d
                    .last_review_note
                    .as_deref()
                    .map(|n| clip_preview(n, 200))
                    .unwrap_or_default();
                format!("last_review={s} {note}")
            })
            .unwrap_or_else(|| "last_review=NONE".to_string());

        sections.push(format!(
            "\n### 派生草案 {}\n- 标题：{}\n- 临时子会话：{}\n- 关联任务/执行项：{} / {}\n- 草案文档路径：`drafts/{}/DRAFT.md`\n- 执行结果文件：`.taskflow/outcomes/{}.json`\n- 核验状态：{}\n- 产出摘要：{}",
            d.draft_id,
            clip_preview(d.title.as_deref().unwrap_or(&d.draft_id), 100),
            sk,
            task_id,
            item_id,
            d.draft_id,
            task_id,
            review_info,
            outcome_preview.replace('\n', " "),
        ));
    }

    sections.push(
        "\n请执行以下验收与整理动作：\n\
         1. 核对上述派生任务的产出文档、代码/数据变更与 `.taskflow/outcomes/<task_id>.json` 结果是否完整、符合目标，确认是否存在遗留问题或未闭环事项；\n\
         2. 整理需要沉淀到工作区权威文档或后续待办中的关键结论与路径清单，确保工作区上下文保持整洁；\n\
         3. 输出简洁明确的验收与上下文回收总结。本轮完成后，系统将自动销毁对应的临时 `draft-*` 子会话（保留主会话 `main` 与回收摘要）。"
            .to_string(),
    );

    sections.join("\n")
}

fn build_reclaim_record_json(d: &DraftEntry, reason: &str) -> Value {
    json!({
        "draft_id": d.draft_id,
        "title": d.title.as_deref().map(|t| clip_preview(t, 120)),
        "session_key": d.dispatched_session_key,
        "task_id": d.dispatched_task_id,
        "item_id": d.dispatched_item_id,
        "main_review_item_id": d.main_review_item_id,
        "main_review_summary": d.main_review_summary.as_deref().map(|s| clip_preview(s, 400)),
        "reclaimed_at": d.subsession_reclaimed_at,
        "destroyed_reason": reason,
    })
}

/// Physically destroys an ephemeral `draft-*` sub-session (runtime, Agent disk `.taskflow/sessions/`,
/// and Git HEAD / BuiltinGit), records compact metadata in `.taskflow/context.json` when online,
/// completes lingering `SessionIdle` items for that session, and updates `draft_entries` to `DESTROYED`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn destroy_ephemeral_draft_subsession(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    workspace_id: &str,
    session_key: &str,
    draft_id: Option<&str>,
    reclaim_record: Option<Value>,
    mark_all_by_session_key: bool,
) -> TaskFlowResult<bool> {
    let clean_sk = sanitize_session_key(session_key);
    if !is_non_review_ephemeral_subsession_key(&clean_sk) {
        return Ok(false);
    }

    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(workspace_id).await?;

    let mut online_target: Option<String> = None;
    if let Some(ref node_id) = ws.assigned_node_id
        && !matches!(
            ws.status,
            WorkspaceStatus::Unbound | WorkspaceStatus::Migrating
        )
        && let Ok(nv) = lease.get_node(node_id).await
        && !nv.node.endpoint.trim().is_empty()
        && !taskflow_proto::is_sim_endpoint(&nv.node.endpoint)
        && nv.node.admin_status != NodeAdminStatus::Offline
        && nv.node.health_status != NodeHealthStatus::Unreachable
        && transport.is_tunnel_connected(node_id).await
    {
        online_target = Some(node_id.clone());
    }

    let mut need_offline_git_purge = online_target.is_none();
    if let Some(target_node_id) = online_target {
        let cmd = WorkspaceInputCommand {
            expected_epoch: ws.current_epoch,
            idempotency_key: format!(
                "purge-sub-{}-{}-{}",
                ws.workspace_id,
                clean_sk,
                Uuid::new_v4().simple()
            ),
            payload: WorkspaceInputPayload::CloseSession {
                session_key: clean_sk.clone(),
                purge: true,
                reclaim_record,
            },
        };
        let input_path = format!("/agent/v1/workspaces/{}/input", ws.workspace_id);
        let resp = transport
            .post_json(&target_node_id, &input_path, &cmd, None)
            .await
            .map_err(|e| {
                TaskFlowError::GitSyncFailed(format!(
                    "agent CloseSession node {target_node_id} {input_path} failed: {e}"
                ))
            })?;
        let st = resp.status();
        if st.is_success() {
            let _: Result<WorkspaceInputAck, _> = resp.json().await;
            need_offline_git_purge = false;
        } else if st.as_u16() == 404 {
            need_offline_git_purge = true;
        } else {
            let body = resp.text().await.unwrap_or_default();
            return Err(decode_agent_http_error(
                st,
                &body,
                format!(
                    "agent CloseSession purge node {target_node_id} {input_path} returned {st}: {body}"
                ),
            ));
        }
    }

    if need_offline_git_purge
        && let Some(gh) = git_handle
        && let Ok(gl) = gh.acquire()
    {
        purge_ephemeral_session_offline_in_builtin_git(&lease, &gl, &ws.workspace_id, &clean_sk)
            .await?;
    }

    let _ = lease
        .complete_session_idle_items_for_session(&ws.workspace_id, &clean_sk)
        .await;

    if let Some(did) = draft_id {
        let _ = lease
            .mark_draft_subsession_destroyed(did, Some(&clean_sk))
            .await?;
    }
    if mark_all_by_session_key {
        let _ = lease
            .mark_draft_subsession_destroyed_by_session_key(&ws.workspace_id, &clean_sk)
            .await?;
    }

    lease
        .emit_workspace_subsessions_updated(&ws.workspace_id)
        .await;

    Ok(true)
}

async fn purge_ephemeral_session_offline_in_builtin_git(
    lease: &TaskFlowRepo,
    gl: &BuiltinGitService,
    workspace_id: &str,
    clean_sk: &str,
) -> TaskFlowResult<()> {
    let meta_rel = format!(".taskflow/sessions/{clean_sk}.meta.json");
    let jsonl_rel = format!(".taskflow/sessions/{clean_sk}.jsonl");
    const MAX_PURGE_ATTEMPTS: u64 = 8;
    for attempt in 0..MAX_PURGE_ATTEMPTS {
        let ws_cur = lease.get_workspace(workspace_id).await?;
        let GitRepoSource::BuiltinManaged { ref base_ref } = ws_cur.git_source else {
            break;
        };
        if ws_cur.status == WorkspaceStatus::Migrating {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is currently migrating; cannot purge ephemeral session",
                ws_cur.workspace_id
            )));
        }
        let Some(ref head_sha) = ws_cur.head_commit_sha else {
            break;
        };
        let has_meta = gl
            .read_file_at_commit(&ws_cur.workspace_id, head_sha, &meta_rel)
            .await?
            .is_some();
        let has_jsonl = gl
            .read_file_at_commit(&ws_cur.workspace_id, head_sha, &jsonl_rel)
            .await?
            .is_some();
        let mut has_archive = false;
        if !has_meta && !has_jsonl {
            let mut offset = 0usize;
            loop {
                match gl
                    .list_dir_entries_at_commit(
                        &ws_cur.workspace_id,
                        head_sha,
                        ".taskflow/sessions",
                        true,
                        1000,
                        offset,
                    )
                    .await
                {
                    Ok((entries, _, has_more)) => {
                        if entries.iter().any(|e| {
                            !e.is_dir
                                && taskflow_proto::parse_session_archive_filename(&e.name)
                                    .is_some_and(|(base, _)| base == clean_sk)
                        }) {
                            has_archive = true;
                            break;
                        }
                        if !has_more || entries.is_empty() {
                            break;
                        }
                        offset += entries.len();
                    }
                    Err(TaskFlowError::NotFound(_)) => break,
                    Err(err) => return Err(err),
                }
            }
        }
        if !has_meta && !has_jsonl && !has_archive {
            break;
        }
        let target_branch = lease
            .list_workspace_states(&ws_cur.workspace_id)
            .await
            .ok()
            .and_then(|states| states.into_iter().next())
            .map(|s| s.git_branch)
            .filter(|b| !b.is_empty())
            .unwrap_or_else(|| {
                if ws_cur.current_epoch > 0 {
                    format!("ws/{}/epoch-{}", ws_cur.workspace_id, ws_cur.current_epoch)
                } else {
                    base_ref.clone()
                }
            });
        let (out, changed_paths) = match gl
            .mutate_workspace_files_extended(
                &ws_cur.workspace_id,
                &target_branch,
                Some(head_sha.as_str()),
                ws_cur.current_epoch,
                ws_cur.context_revision + 1,
                &ws_cur.common_goal,
                &ws_cur.retention_policy,
                &[WorkspaceFileOp::PurgeEphemeralSession {
                    session_key: clean_sk.to_string(),
                }],
                &format!("chore(taskflow): purge ephemeral sub-session {clean_sk}"),
            )
            .await
        {
            Ok(v) => v,
            Err(TaskFlowError::Conflict(msg)) if attempt + 1 < MAX_PURGE_ATTEMPTS => {
                if msg.contains("concurrent branch advance")
                    && attempt >= 2
                    && matches!(
                        crate::state_ledger::reconcile_orphan_builtin_git_head_if_needed(
                            lease,
                            gl,
                            &ws_cur,
                            Some(&target_branch),
                            crate::state_ledger::ReconcileTrigger::ConcurrentWriteRetry,
                        )
                        .await,
                        Ok(Some(_))
                    )
                {
                    continue;
                }
                tokio::time::sleep(std::time::Duration::from_millis(
                    ((attempt + 1) * 50).min(300),
                ))
                .await;
                continue;
            }
            Err(err) => return Err(err),
        };
        if changed_paths.is_empty() {
            let _ = gl
                .rollback_branch_ref_if_matches(
                    &ws_cur.workspace_id,
                    &out.git_branch,
                    &out.commit_sha,
                    out.parent_commit_sha.as_deref(),
                )
                .await;
            break;
        }
        match lease
            .record_workspace_file_commit(
                &ws_cur.workspace_id,
                ws_cur.current_epoch,
                Some(head_sha.as_str()),
                out.context_revision,
                &out.git_branch,
                &out.commit_sha,
                &out.context_digest_sha256,
                CommitReason::PeriodicSafepoint,
            )
            .await
        {
            Ok(_) => break,
            Err(err) => {
                let _ = gl
                    .rollback_branch_ref_if_matches(
                        &ws_cur.workspace_id,
                        &out.git_branch,
                        &out.commit_sha,
                        out.parent_commit_sha.as_deref(),
                    )
                    .await;
                if matches!(err, TaskFlowError::Conflict(_)) && attempt + 1 < MAX_PURGE_ATTEMPTS {
                    tokio::time::sleep(std::time::Duration::from_millis(
                        ((attempt + 1) * 50).min(300),
                    ))
                    .await;
                    continue;
                }
                return Err(err);
            }
        }
    }
    Ok(())
}

async fn reconcile_main_reclaiming_drafts(lease: &TaskFlowRepo, workspace_id: &str) {
    let active_drafts = match lease
        .list_workspace_active_subsession_drafts(workspace_id)
        .await
    {
        Ok(list) => list,
        Err(_) => return,
    };
    let reclaiming: Vec<DraftEntry> = active_drafts
        .into_iter()
        .filter(|d| d.subsession_reclaim_status == Some(SubsessionReclaimStatus::MainReclaiming))
        .collect();
    if reclaiming.is_empty() {
        return;
    }

    let mut missing_item_draft_ids = Vec::new();
    let mut drafts_by_main_id: HashMap<String, Vec<DraftEntry>> = HashMap::new();
    for d in reclaiming {
        if let Some(ref mid) = d.main_review_item_id {
            drafts_by_main_id.entry(mid.clone()).or_default().push(d);
        } else {
            missing_item_draft_ids.push(d.draft_id);
        }
    }
    if !missing_item_draft_ids.is_empty() {
        let _ = lease
            .rollback_main_reclaim_to_pending(&missing_item_draft_ids)
            .await;
    }

    let mut main_item_running = false;
    for (mid, group) in drafts_by_main_id {
        match lease.get_task_item(&mid).await {
            Ok(mitem) => {
                if matches!(
                    mitem.status,
                    TaskItemStatus::SessionIdle | TaskItemStatus::Completed
                ) {
                    if mitem.is_blocking_serial_dispatch() {
                        main_item_running = true;
                        continue;
                    }
                    let reported_turn_id =
                        extract_outcome_turn_id(mitem.structured_outcome.as_ref());
                    let has_v25_harvest = mitem
                        .structured_outcome
                        .as_ref()
                        .and_then(|v| v.get("turn_harvest"))
                        .is_some();
                    let is_close_outcome =
                        is_session_lifecycle_close_outcome(mitem.structured_outcome.as_ref());
                    let is_legacy_pre_v25_outcome = reported_turn_id.is_none()
                        && mitem.structured_outcome.is_some()
                        && !has_v25_harvest
                        && !is_close_outcome;
                    let all_group_legacy = group.iter().all(|d| d.main_review_turn_id.is_none());
                    let turn_id_matches = !all_group_legacy
                        && reported_turn_id.as_deref().is_some_and(|tid| {
                            group
                                .iter()
                                .any(|d| d.main_review_turn_id.as_deref() == Some(tid))
                        });
                    let latest_draft_updated_at = group
                        .iter()
                        .map(|d| d.updated_at.as_str())
                        .max()
                        .unwrap_or("");
                    let legacy_time_eligible = (mitem.status == TaskItemStatus::Completed
                        && mitem.updated_at.as_str() >= latest_draft_updated_at)
                        || (mitem.status == TaskItemStatus::SessionIdle
                            && mitem.updated_at.as_str() > latest_draft_updated_at);
                    let preview = extract_outcome_preview(mitem.structured_outcome.as_ref());

                    if turn_id_matches {
                        let _ = lease
                            .complete_main_subsession_reclaim(
                                workspace_id,
                                &mid,
                                reported_turn_id.as_deref(),
                                preview.as_deref(),
                            )
                            .await;
                        if mitem.status == TaskItemStatus::Completed {
                            let unmatched_ids: Vec<String> = group
                                .iter()
                                .filter(|d| {
                                    d.main_review_turn_id.as_deref() != reported_turn_id.as_deref()
                                })
                                .map(|d| d.draft_id.clone())
                                .collect();
                            if !unmatched_ids.is_empty() {
                                let _ =
                                    lease.rollback_main_reclaim_to_pending(&unmatched_ids).await;
                            }
                        }
                    } else if all_group_legacy && reported_turn_id.is_none() && !is_close_outcome {
                        if mitem.status == TaskItemStatus::Completed
                            || mitem.updated_at.as_str() > latest_draft_updated_at
                        {
                            let _ = lease
                                .complete_main_subsession_reclaim(
                                    workspace_id,
                                    &mid,
                                    None,
                                    preview.as_deref(),
                                )
                                .await;
                        }
                    } else if is_legacy_pre_v25_outcome && legacy_time_eligible {
                        let draft_ids: Vec<String> =
                            group.iter().map(|d| d.draft_id.clone()).collect();
                        let _ = lease
                            .complete_main_subsession_reclaim_for_draft_ids(
                                workspace_id,
                                &mid,
                                &draft_ids,
                                preview.as_deref(),
                            )
                            .await;
                    } else if mitem.status == TaskItemStatus::Completed {
                        let draft_ids: Vec<String> =
                            group.iter().map(|d| d.draft_id.clone()).collect();
                        let _ = lease.rollback_main_reclaim_to_pending(&draft_ids).await;
                    }
                } else if matches!(
                    mitem.status,
                    TaskItemStatus::Failed | TaskItemStatus::Skipped
                ) {
                    let note = mitem
                        .last_error
                        .as_deref()
                        .unwrap_or("main review item failed");
                    let _ = lease
                        .fail_main_subsession_reclaim(workspace_id, &mid, note)
                        .await;
                } else if matches!(
                    mitem.status,
                    TaskItemStatus::Running
                        | TaskItemStatus::AwaitingInput
                        | TaskItemStatus::Ready
                        | TaskItemStatus::Pending
                ) {
                    main_item_running = true;
                }
            }
            Err(TaskFlowError::NotFound(_)) => {
                let ids: Vec<String> = group.into_iter().map(|d| d.draft_id).collect();
                let _ = lease.rollback_main_reclaim_to_pending(&ids).await;
            }
            Err(_) => {
                main_item_running = true;
            }
        }
    }

    if !main_item_running {
        let _ = lease
            .recover_stale_main_reclaiming_drafts(workspace_id, 600)
            .await;
    }
}

async fn reconcile_reviewing_managed_subsessions(lease: &TaskFlowRepo, workspace_id: &str) {
    let Ok(subs) = lease.list_workspace_managed_subsessions(workspace_id).await else {
        return;
    };
    for sub in subs {
        if sub.status != ManagedSubsessionStatus::Reviewing {
            continue;
        }
        let still_active = match sub.review_item_id.as_deref() {
            Some(rid) if !rid.trim().is_empty() => match lease.get_task_item(rid).await {
                Ok(it) => {
                    matches!(
                        it.status,
                        TaskItemStatus::Pending
                            | TaskItemStatus::Ready
                            | TaskItemStatus::Running
                            | TaskItemStatus::AwaitingInput
                    ) || it.is_blocking_serial_dispatch()
                }
                Err(TaskFlowError::NotFound(_)) => false,
                Err(_) => true,
            },
            _ => false,
        };
        if !still_active {
            let _ = lease
                .mark_managed_subsession_pending_review(
                    workspace_id,
                    &sub.subsession_id,
                    &sub.item_id,
                    None,
                )
                .await;
        }
    }
}

pub(crate) async fn rollback_reviewing_managed_subsessions_for_review_item(
    lease: &TaskFlowRepo,
    workspace_id: &str,
    review_item_id: &str,
    note: Option<&str>,
) -> bool {
    let Ok(subs) = lease.list_workspace_managed_subsessions(workspace_id).await else {
        return false;
    };
    let mut rolled_back = false;
    for sub in subs {
        if sub.status == ManagedSubsessionStatus::Reviewing
            && sub.review_item_id.as_deref() == Some(review_item_id)
            && lease
                .mark_managed_subsession_pending_review(
                    workspace_id,
                    &sub.subsession_id,
                    &sub.item_id,
                    note,
                )
                .await
                .unwrap_or(false)
        {
            rolled_back = true;
        }
    }
    rolled_back
}

async fn reconcile_terminal_managed_subsessions(lease: &TaskFlowRepo, workspace_id: &str) -> bool {
    let Ok(subs) = lease.list_workspace_managed_subsessions(workspace_id).await else {
        return false;
    };
    let mut promoted = false;
    for sub in subs {
        if !matches!(
            sub.status,
            ManagedSubsessionStatus::Pending
                | ManagedSubsessionStatus::Running
                | ManagedSubsessionStatus::ReworkRequested
        ) {
            continue;
        }
        let Ok(it) = lease.get_task_item(&sub.item_id).await else {
            continue;
        };
        if matches!(
            it.status,
            TaskItemStatus::Completed | TaskItemStatus::Failed | TaskItemStatus::Skipped
        ) && lease
            .promote_managed_subsession_to_pending_review(
                workspace_id,
                &sub.subsession_id,
                &sub.item_id,
                it.last_error.as_deref(),
            )
            .await
            .unwrap_or(false)
        {
            promoted = true;
        }
    }
    promoted
}

async fn collect_orphan_git_subsession_keys(
    lease: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    workspace_id: &str,
) -> Vec<String> {
    let gl = git_handle.and_then(|gh| gh.acquire().ok());
    collect_orphan_git_subsession_keys_with_git(lease, gl.as_deref(), workspace_id).await
}

async fn collect_orphan_git_subsession_keys_with_git(
    lease: &TaskFlowRepo,
    git: Option<&BuiltinGitService>,
    workspace_id: &str,
) -> Vec<String> {
    let Ok(ws) = lease.get_workspace(workspace_id).await else {
        return Vec::new();
    };

    let active_drafts = lease
        .list_workspace_active_subsession_drafts(workspace_id)
        .await
        .unwrap_or_default();
    let mut keep_keys: HashSet<String> = active_drafts
        .into_iter()
        .filter_map(|d| d.dispatched_session_key)
        .map(|sk| sanitize_session_key(&sk))
        .filter(|sk| is_non_review_ephemeral_subsession_key(sk))
        .collect();

    if let Ok(managed_subs) = lease.list_workspace_managed_subsessions(workspace_id).await {
        for sub in managed_subs {
            if !matches!(
                sub.status,
                ManagedSubsessionStatus::Destroyed
                    | ManagedSubsessionStatus::Accepted
                    | ManagedSubsessionStatus::Cancelled
            ) {
                keep_keys.insert(sanitize_session_key(&sub.session_key));
            }
        }
    }

    let mut candidates = BTreeSet::new();
    if let Ok(ws_items) = lease.list_workspace_items(workspace_id).await {
        let mut idle_ephemeral = Vec::new();
        for it in ws_items {
            if let Some(cfg) = it.acp_driver_config()
                && let Some(sk) = cfg.session_key
            {
                let clean = sanitize_session_key(&sk);
                if !is_non_review_ephemeral_subsession_key(&clean) {
                    continue;
                }
                if matches!(
                    it.status,
                    TaskItemStatus::Running
                        | TaskItemStatus::AwaitingInput
                        | TaskItemStatus::Ready
                        | TaskItemStatus::Pending
                ) || it.is_blocking_serial_dispatch()
                {
                    keep_keys.insert(clean);
                } else if it.status == TaskItemStatus::SessionIdle {
                    idle_ephemeral.push(clean);
                }
            }
        }
        for clean in idle_ephemeral {
            if !keep_keys.contains(&clean) {
                candidates.insert(clean);
            }
        }
    }

    if let GitRepoSource::BuiltinManaged { .. } = ws.git_source
        && let Some(ref head_sha) = ws.head_commit_sha
        && let Some(gl) = git
        && let Ok(files) = gl.list_files_at_commit(workspace_id, head_sha).await
    {
        for entry in files {
            let Some(rest) = entry.path.strip_prefix(".taskflow/sessions/") else {
                continue;
            };
            if let Some(raw) = taskflow_proto::session_key_from_session_filename(rest) {
                let clean = sanitize_session_key(raw);
                if is_non_review_ephemeral_subsession_key(&clean) && !keep_keys.contains(&clean) {
                    candidates.insert(clean);
                }
            }
        }
    }
    candidates.into_iter().collect()
}

/// Core sub-session reclamation, `"main"` verification/reclaim trigger, and physical purge loop.
const RECLAIM_CLOSURE_WAIT_INTERACTIVE: std::time::Duration = std::time::Duration::from_secs(15);
const RECLAIM_CLOSURE_WAIT_BACKGROUND: std::time::Duration = std::time::Duration::from_millis(3000);

fn reclaim_closure_wait_timeout(wait_if_inflight: bool) -> std::time::Duration {
    if wait_if_inflight {
        RECLAIM_CLOSURE_WAIT_INTERACTIVE
    } else {
        RECLAIM_CLOSURE_WAIT_BACKGROUND
    }
}

/// Safe to call from `state-ledger` directly (never calls back onto `state-ledger`'s own EventHub lane).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reclaim_workspace_subsessions_inner(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    inflight_reclaims: &WorkspaceReclaimLocks,
    _dispatch_locks: &WorkspaceDispatchLocks,
    msg: WorkspaceReclaimSubsessionsMsg,
) -> TaskFlowResult<ReclaimWorkspaceSubsessionsResponse> {
    let Some(_guard) =
        acquire_workspace_reclaim_lock(inflight_reclaims, &msg.workspace_id, msg.wait_if_inflight)
            .await
    else {
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys: Vec::new(),
            main_review_item_id: None,
            status: "INFLIGHT".to_string(),
        });
    };

    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let closure_wait = reclaim_closure_wait_timeout(msg.wait_if_inflight);
    let _ = lease
        .wait_workspace_post_turn_closure_clear(&msg.workspace_id, closure_wait)
        .await;
    if lease.is_workspace_post_turn_closure_in_flight(&msg.workspace_id)
        || lease
            .get_blocking_review_cycle(&msg.workspace_id)
            .await
            .ok()
            .flatten()
            .is_some()
    {
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys: Vec::new(),
            main_review_item_id: None,
            status: "DEFERRED_REVIEW_BARRIER".to_string(),
        });
    }

    reconcile_main_reclaiming_drafts(&lease, &msg.workspace_id).await;
    reconcile_reviewing_managed_subsessions(&lease, &msg.workspace_id).await;
    let promoted_terminal_subs =
        reconcile_terminal_managed_subsessions(&lease, &msg.workspace_id).await;

    let mut swept_keys_set = BTreeSet::new();
    let active_drafts = lease
        .list_workspace_active_subsession_drafts(&msg.workspace_id)
        .await
        .unwrap_or_default();
    let destroyable = lease
        .list_drafts_needing_subsession_destroy(&msg.workspace_id)
        .await
        .unwrap_or_default();

    for d in destroyable {
        let Some(ref raw_sk) = d.dispatched_session_key else {
            continue;
        };
        let clean_sk = sanitize_session_key(raw_sk);
        if !is_non_review_ephemeral_subsession_key(&clean_sk) {
            continue;
        }
        let shared_active = active_drafts.iter().any(|other| {
            other.draft_id != d.draft_id
                && other.status == DraftStatus::Dispatched
                && other
                    .dispatched_session_key
                    .as_deref()
                    .map(sanitize_session_key)
                    .as_deref()
                    == Some(clean_sk.as_str())
                && matches!(
                    other.subsession_reclaim_status,
                    None | Some(SubsessionReclaimStatus::Active)
                        | Some(SubsessionReclaimStatus::PendingMainReclaim)
                        | Some(SubsessionReclaimStatus::MainReclaiming)
                )
        });
        if shared_active {
            continue;
        }
        let reason = match d.subsession_reclaim_status {
            Some(SubsessionReclaimStatus::Reclaimed) => "main_reclaimed",
            _ => "terminal_draft_cleanup",
        };
        let rec = build_reclaim_record_json(&d, reason);
        match destroy_ephemeral_draft_subsession(
            repo_handle,
            git_handle,
            transport,
            &msg.workspace_id,
            &clean_sk,
            Some(&d.draft_id),
            Some(rec),
            false,
        )
        .await
        {
            Ok(true) => {
                swept_keys_set.insert(clean_sk);
            }
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(
                    workspace_id = %msg.workspace_id,
                    draft_id = %d.draft_id,
                    session_key = %clean_sk,
                    error = %err,
                    "ephemeral draft sub-session physical purge failed; will retry"
                );
            }
        }
    }

    if let Ok(managed_subs) = lease
        .list_workspace_managed_subsessions(&msg.workspace_id)
        .await
    {
        for sub in managed_subs {
            if !matches!(
                sub.status,
                ManagedSubsessionStatus::Accepted | ManagedSubsessionStatus::Cancelled
            ) {
                continue;
            }
            let clean_sk = sanitize_session_key(&sub.session_key);
            if !is_non_review_ephemeral_subsession_key(&clean_sk) {
                continue;
            }
            let (decision_str, reason_str) = if sub.status == ManagedSubsessionStatus::Cancelled {
                ("CANCEL", "main_cancelled")
            } else {
                ("ACCEPT", "main_accepted")
            };
            let rec = serde_json::json!({
                "subsession_id": sub.subsession_id,
                "title": sub.title,
                "session_key": clean_sk,
                "decision": decision_str,
                "note": sub.review_note,
                "destroyed_reason": reason_str,
            });
            match destroy_ephemeral_draft_subsession(
                repo_handle,
                git_handle,
                transport,
                &msg.workspace_id,
                &clean_sk,
                None,
                Some(rec),
                false,
            )
            .await
            {
                Ok(_) => {
                    if let Err(err) = lease
                        .mark_managed_subsession_destroyed(&msg.workspace_id, &sub.subsession_id)
                        .await
                    {
                        tracing::warn!(
                            workspace_id = %msg.workspace_id,
                            subsession_id = %sub.subsession_id,
                            error = %err,
                            "mark_managed_subsession_destroyed failed after sweep purge"
                        );
                    } else {
                        swept_keys_set.insert(clean_sk);
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %msg.workspace_id,
                        subsession_id = %sub.subsession_id,
                        session_key = %clean_sk,
                        error = %err,
                        "uncleaned managed subsession purge failed; will retry"
                    );
                }
            }
        }
    }

    if msg.sweep_legacy_closed {
        let orphan_keys =
            collect_orphan_git_subsession_keys(&lease, git_handle, &msg.workspace_id).await;
        for orphan_sk in orphan_keys {
            match destroy_ephemeral_draft_subsession(
                repo_handle,
                git_handle,
                transport,
                &msg.workspace_id,
                &orphan_sk,
                None,
                None,
                true,
            )
            .await
            {
                Ok(true) => {
                    swept_keys_set.insert(orphan_sk);
                }
                Ok(false) => {}
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %msg.workspace_id,
                        session_key = %orphan_sk,
                        error = %err,
                        "orphan ephemeral sub-session purge failed"
                    );
                }
            }
        }
    }

    if msg.include_idle_acp_sessions {
        let current_active = lease
            .list_workspace_active_subsession_drafts(&msg.workspace_id)
            .await
            .unwrap_or_default();
        for d in current_active {
            if d.status == DraftStatus::Dispatched
                && d.dispatched_mode == Some(DraftDispatchMode::AcpTurn)
                && matches!(
                    d.subsession_reclaim_status,
                    None | Some(SubsessionReclaimStatus::Active)
                        | Some(SubsessionReclaimStatus::ReclaimFailed)
                )
                && let Some(ref item_id) = d.dispatched_item_id
                && let Ok(it) = lease.get_task_item(item_id).await
                && (it.status == TaskItemStatus::Completed
                    || (it.status == TaskItemStatus::SessionIdle && it.is_multiturn_acp()))
            {
                let _ = lease
                    .mark_draft_subsession_pending_reclaim(&d.draft_id, item_id)
                    .await;
            }
        }
    }

    let swept_destroyed_session_keys: Vec<String> = swept_keys_set.into_iter().collect();
    if promoted_terminal_subs || !swept_destroyed_session_keys.is_empty() {
        lease
            .emit_workspace_subsessions_updated(&msg.workspace_id)
            .await;
    }
    if msg.destroy_only {
        let status = if swept_destroyed_session_keys.is_empty() {
            "NOOP"
        } else {
            "SWEPT_ONLY"
        };
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys,
            main_review_item_id: None,
            status: status.to_string(),
        });
    }

    let mut pending = lease
        .list_workspace_subsessions_for_reclaim(&msg.workspace_id)
        .await?;
    if let Some(ref filter_ids) = msg.draft_ids {
        let filter_set: HashSet<&str> = filter_ids.iter().map(|s| s.trim()).collect();
        pending.retain(|d| filter_set.contains(d.draft_id.as_str()));
    }
    if pending.is_empty() {
        if !msg.destroy_only
            && msg.draft_ids.is_none()
            && let Some(review_item_id) =
                Box::pin(trigger_main_review_for_managed_subsessions_locked(
                    repo_handle,
                    git_handle,
                    transport,
                    control_advertise_url,
                    &msg.workspace_id,
                ))
                .await
        {
            return Ok(ReclaimWorkspaceSubsessionsResponse {
                workspace_id: msg.workspace_id,
                triggered_main_reclaim_draft_ids: Vec::new(),
                swept_destroyed_session_keys,
                main_review_item_id: Some(review_item_id),
                status: "MANAGED_SUBSESSION_REVIEW_TRIGGERED".to_string(),
            });
        }
        let status = if swept_destroyed_session_keys.is_empty() {
            "NOOP"
        } else {
            "SWEPT_ONLY"
        };
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys,
            main_review_item_id: None,
            status: status.to_string(),
        });
    }

    let ws = lease.get_workspace(&msg.workspace_id).await?;
    if !matches!(
        ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::Completed
    ) {
        if ws.status == WorkspaceStatus::Blocked
            && !msg.destroy_only
            && msg.draft_ids.is_none()
            && let Some(review_item_id) =
                Box::pin(trigger_main_review_for_managed_subsessions_locked(
                    repo_handle,
                    git_handle,
                    transport,
                    control_advertise_url,
                    &msg.workspace_id,
                ))
                .await
        {
            return Ok(ReclaimWorkspaceSubsessionsResponse {
                workspace_id: msg.workspace_id,
                triggered_main_reclaim_draft_ids: Vec::new(),
                swept_destroyed_session_keys,
                main_review_item_id: Some(review_item_id),
                status: "MANAGED_SUBSESSION_REVIEW_TRIGGERED".to_string(),
            });
        }
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys,
            main_review_item_id: None,
            status: "DEFERRED_WORKSPACE_STATE".to_string(),
        });
    }

    let Some(ref node_id) = ws.assigned_node_id else {
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys,
            main_review_item_id: None,
            status: "DEFERRED_UNBOUND".to_string(),
        });
    };
    if lease
        .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
        .await
        .ok()
        .flatten()
        .is_some()
    {
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys,
            main_review_item_id: None,
            status: "DEFERRED_NODE_UPGRADING".to_string(),
        });
    }
    let node_view = match lease.get_node(node_id).await {
        Ok(nv) => nv,
        Err(_) => {
            return Ok(ReclaimWorkspaceSubsessionsResponse {
                workspace_id: msg.workspace_id,
                triggered_main_reclaim_draft_ids: Vec::new(),
                swept_destroyed_session_keys,
                main_review_item_id: None,
                status: "DEFERRED_NO_HEALTHY_NODE".to_string(),
            });
        }
    };
    let ep = node_view.node.endpoint.trim();
    if ep.is_empty()
        || taskflow_proto::is_sim_endpoint(ep)
        || node_view.node.admin_status == NodeAdminStatus::Offline
        || node_view.node.health_status != NodeHealthStatus::Healthy
        || !transport.is_tunnel_connected(node_id).await
    {
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys,
            main_review_item_id: None,
            status: "DEFERRED_NO_HEALTHY_NODE".to_string(),
        });
    }

    let ws_items = lease.list_workspace_items(&msg.workspace_id).await?;
    let has_queued_main_turn = ws_items.iter().any(|it| {
        it.driver_mode == ExecutionDriverMode::AcpAgent
            && matches!(it.status, TaskItemStatus::Pending | TaskItemStatus::Ready)
            && it.depends_on.is_empty()
            && it.acp_driver_config().is_some_and(|c| {
                c.session_key.as_deref().unwrap_or("main") == "main"
                    && c.session_mode == SessionMode::MultiTurn
            })
    });
    let has_queued_turns = lease
        .has_workspace_queued_turns(&msg.workspace_id, false, true)
        .await
        .unwrap_or(false);
    if has_queued_main_turn
        || has_queued_turns
        || ws_items.iter().any(|it| it.is_blocking_serial_dispatch())
    {
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys,
            main_review_item_id: None,
            status: "DEFERRED_WORKSPACE_BUSY".to_string(),
        });
    }

    let claimed = lease
        .claim_pending_main_reclaim_drafts(&msg.workspace_id, msg.draft_ids.as_deref())
        .await?;
    if claimed.is_empty() {
        let status = if swept_destroyed_session_keys.is_empty() {
            "NOOP"
        } else {
            "SWEPT_ONLY"
        };
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys,
            main_review_item_id: None,
            status: status.to_string(),
        });
    }
    let claimed_ids: Vec<String> = claimed.iter().map(|d| d.draft_id.clone()).collect();

    let preferred_draft_profile = if crate::control_http::find_latest_main_acp_item(&ws_items)
        .is_none()
        && ws
            .default_acp_profile
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
    {
        claimed.iter().find_map(|d| {
            d.dispatched_item_id
                .as_deref()
                .and_then(|iid| ws_items.iter().find(|it| it.item_id == iid))
                .and_then(|it| it.acp_driver_config().map(|c| c.agent_profile))
                .filter(|s| !s.trim().is_empty())
        })
    } else {
        None
    };
    let agent_profile =
        match crate::control_http::resolve_and_validate_fallback_acp_profile_for_node(
            &lease,
            transport,
            &ws,
            &ws_items,
            preferred_draft_profile.as_deref(),
        )
        .await
        {
            Ok(p) => p,
            Err(_) => match preferred_draft_profile {
                Some(p) => p,
                None => {
                    crate::control_http::resolve_latest_main_acp_profile(
                        &lease,
                        Some(&ws),
                        &ws_items,
                    )
                    .await
                }
            },
        };

    let prompt = build_main_subsession_reclaim_prompt(&lease, &msg.workspace_id, &claimed).await;
    let sys_ctx = build_workspace_subsession_status_context(&lease, &msg.workspace_id)
        .await
        .ok()
        .flatten();

    let review_turn_id = format!("trv_{}", Uuid::new_v4().simple());
    let (_dispatch_guard, eval_in_flight) = lease
        .acquire_workspace_dispatch_lock_after_post_turn_closure(&msg.workspace_id, closure_wait)
        .await;

    if eval_in_flight
        || lease.is_workspace_post_turn_closure_in_flight(&msg.workspace_id)
        || lease
            .get_blocking_review_cycle(&msg.workspace_id)
            .await
            .ok()
            .flatten()
            .is_some()
    {
        let _ = lease.rollback_main_reclaim_to_pending(&claimed_ids).await;
        return Ok(ReclaimWorkspaceSubsessionsResponse {
            workspace_id: msg.workspace_id,
            triggered_main_reclaim_draft_ids: Vec::new(),
            swept_destroyed_session_keys,
            main_review_item_id: None,
            status: "DEFERRED_REVIEW_BARRIER".to_string(),
        });
    }

    let (task, item, reused_idle) = match lease
        .ensure_session_turn_item_with_context(
            &msg.workspace_id,
            "main",
            &agent_profile,
            AcpPermissionMode::AutoInWorkspace,
            &prompt,
            None,
            None,
            &[],
            sys_ctx.as_deref(),
            Some(&review_turn_id),
        )
        .await
    {
        Ok(res) => res,
        Err(TaskFlowError::Conflict(_)) => {
            let _ = lease.rollback_main_reclaim_to_pending(&claimed_ids).await;
            return Ok(ReclaimWorkspaceSubsessionsResponse {
                workspace_id: msg.workspace_id,
                triggered_main_reclaim_draft_ids: Vec::new(),
                swept_destroyed_session_keys,
                main_review_item_id: None,
                status: "DEFERRED_WORKSPACE_BUSY".to_string(),
            });
        }
        Err(err) => {
            let _ = lease.rollback_main_reclaim_to_pending(&claimed_ids).await;
            return Err(err);
        }
    };

    let created_new_item = !reused_idle && !ws_items.iter().any(|it| it.item_id == item.item_id);

    // Persist `main_review_item_id` and `main_review_turn_id` BEFORE calling Agent so fast
    // mock-ACP commits never race.
    if let Err(err) = lease
        .set_drafts_main_review_item_id(&claimed_ids, &item.item_id, Some(&review_turn_id))
        .await
    {
        if created_new_item {
            let _ = lease.delete_task_item(&item.item_id).await;
        }
        let _ = lease.rollback_main_reclaim_to_pending(&claimed_ids).await;
        return Err(err);
    }

    let wake_res = Box::pin(dispatch_prepared_main_turn_unlocked(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        &msg.workspace_id,
        node_id,
        ep,
        &task,
        &item,
        reused_idle,
        &agent_profile,
        &prompt,
        sys_ctx.as_deref(),
        "main-reclaim",
        Some(&review_turn_id),
        false,
    ))
    .await;

    match wake_res {
        Ok(MainWakeOutcome::Dispatched(review_item_id)) => {
            lease
                .emit_workspace_subsessions_updated(&msg.workspace_id)
                .await;
            Ok(ReclaimWorkspaceSubsessionsResponse {
                workspace_id: msg.workspace_id,
                triggered_main_reclaim_draft_ids: claimed_ids,
                swept_destroyed_session_keys,
                main_review_item_id: Some(review_item_id),
                status: "MAIN_RECLAIM_TRIGGERED".to_string(),
            })
        }
        Ok(MainWakeOutcome::Deferred(defer_status)) => {
            if created_new_item && defer_status == "DEFERRED_WORKSPACE_BUSY" {
                let _ = lease.delete_task_item(&item.item_id).await;
            }
            let _ = lease.rollback_main_reclaim_to_pending(&claimed_ids).await;
            Ok(ReclaimWorkspaceSubsessionsResponse {
                workspace_id: msg.workspace_id,
                triggered_main_reclaim_draft_ids: Vec::new(),
                swept_destroyed_session_keys,
                main_review_item_id: None,
                status: defer_status.to_string(),
            })
        }
        Err(err) => {
            if created_new_item && !reused_idle {
                let _ = lease.delete_task_item(&item.item_id).await;
            }
            let _ = lease.rollback_main_reclaim_to_pending(&claimed_ids).await;
            Err(err)
        }
    }
}

enum MainWakeOutcome {
    Dispatched(String),
    Deferred(&'static str),
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_prepared_main_turn_unlocked(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    node_id: &str,
    ep: &str,
    task: &taskflow_proto::WorkTask,
    item: &taskflow_proto::TaskItem,
    reused_idle: bool,
    agent_profile: &str,
    prompt: &str,
    sys_ctx: Option<&str>,
    idem_prefix: &str,
    turn_id: Option<&str>,
    allow_blocked: bool,
) -> TaskFlowResult<MainWakeOutcome> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let mut cfg = item.acp_driver_config().unwrap_or_default();
    cfg.session_key = Some("main".to_string());
    cfg.prompt = prompt.to_string();
    cfg.system_context = sys_ctx.map(str::to_string);
    cfg.turn_id = turn_id.map(str::to_string);
    cfg.guard_auto_fix = None;
    cfg.review_auto_fix = None;

    if reused_idle {
        if taskflow_proto::is_sim_endpoint(ep) {
            return Ok(MainWakeOutcome::Deferred("DEFERRED_NO_HEALTHY_NODE"));
        }
        let ws_latest = lease.get_workspace(workspace_id).await?;
        let has_blocking = lease
            .list_workspace_items(workspace_id)
            .await
            .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
            .unwrap_or(true);
        let ws_status_ok = matches!(
            ws_latest.status,
            WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::Completed
        ) || (allow_blocked && ws_latest.status == WorkspaceStatus::Blocked);
        if ws_latest.assigned_node_id.as_deref() != Some(node_id) || !ws_status_ok || has_blocking {
            return Ok(MainWakeOutcome::Deferred("DEFERRED_WORKSPACE_BUSY"));
        }

        let prev_cfg = item.driver_config.clone();
        let prev_exec = item.exec_command.clone();
        let prev_profile = cfg.agent_profile.trim().to_string();
        let target_profile = agent_profile.trim();
        let profile_changed =
            !target_profile.is_empty() && !prev_profile.eq_ignore_ascii_case(target_profile);
        let profile_differs = !target_profile.is_empty() && prev_profile != target_profile;
        if profile_changed {
            cfg.agent_profile = target_profile.to_string();
            cfg.model = None;
            cfg.thought_level = None;
            if crate::control_http::workspace_defaults_match_target_profile(
                &lease,
                &ws_latest,
                target_profile,
                Some(node_id),
            )
            .await
            {
                cfg.model = ws_latest
                    .default_acp_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .map(str::to_string);
                let is_orch_model = cfg
                    .model
                    .as_deref()
                    .is_some_and(|m| m.to_ascii_lowercase().contains("orchestrator"));
                if !is_orch_model {
                    cfg.thought_level = ws_latest
                        .default_acp_thought_level
                        .as_deref()
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                        .map(str::to_string);
                }
            }
        } else if profile_differs {
            cfg.agent_profile = target_profile.to_string();
        }

        let updated_item = lease
            .patch_task_item(
                &item.item_id,
                PatchTaskItemRequest {
                    driver_config: serde_json::to_value(&cfg).ok(),
                    exec_command: Some(prompt.to_string()),
                    step_index: None,
                    depends_on: None,
                    name: None,
                    driver_mode: None,
                    quiesce_hook_cmd: None,
                    env_overrides: None,
                    resumable: None,
                    cross_platform: None,
                },
            )
            .await?;

        sync_pending_workspace_edits_if_needed(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            &ws_latest,
            ep,
        )
        .await;
        sync_pending_workspace_resources_if_needed(repo_handle, transport, &ws_latest, ep).await;

        let marked_running_seq = lease
            .mark_session_idle_item_running_seq_with_options(
                workspace_id,
                &updated_item.item_id,
                allow_blocked,
            )
            .await
            .ok()
            .flatten();

        let need_exec_fallback = if profile_differs {
            // `WorkspaceInputPayload::SendTurn` does not carry `agent_profile`; bypass it so
            // Agent executes `updated_item` with the newly validated profile via `/items/execute`.
            true
        } else {
            let cmd = WorkspaceInputCommand {
                expected_epoch: ws_latest.current_epoch,
                idempotency_key: format!(
                    "{idem_prefix}-{}-{}",
                    ws_latest.workspace_id,
                    Uuid::new_v4().simple()
                ),
                payload: WorkspaceInputPayload::SendTurn {
                    session_key: "main".to_string(),
                    item_id: Some(updated_item.item_id.clone()),
                    prompt: prompt.to_string(),
                    model: cfg.model.clone(),
                    thought_level: cfg.thought_level.clone(),
                    attachments: Vec::new(),
                    system_context: sys_ctx.map(str::to_string),
                    turn_id: turn_id.map(str::to_string),
                    guard_auto_fix: None,
                    review_auto_fix: None,
                },
            };
            let input_path = format!("/agent/v1/workspaces/{}/input", ws_latest.workspace_id);
            let input_res = transport.post_json(node_id, &input_path, &cmd, None).await;

            match input_res {
                Ok(resp) if resp.status().is_success() => false,
                Ok(resp) => {
                    let st = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    let err = decode_agent_http_error(
                        st,
                        &body,
                        format!("agent SendTurn node {node_id} {input_path} returned {st}: {body}"),
                    );
                    match &err {
                        TaskFlowError::Conflict(_) | TaskFlowError::NotFound(_) => true,
                        TaskFlowError::EpochFenced(m)
                            if m.contains("no active") || m.contains("not hosted") =>
                        {
                            true
                        }
                        _ => {
                            if marked_running_seq.is_some() {
                                let _ = lease
                                    .revert_running_item_to_session_idle_with_seq(
                                        workspace_id,
                                        &updated_item.item_id,
                                        marked_running_seq,
                                    )
                                    .await;
                            }
                            let _ = lease
                                .restore_session_idle_item_after_failed_turn(
                                    workspace_id,
                                    &updated_item.item_id,
                                    prev_cfg.clone(),
                                    prev_exec.clone(),
                                )
                                .await;
                            return Err(err);
                        }
                    }
                }
                Err(e) => {
                    if marked_running_seq.is_some() {
                        let _ = lease
                            .revert_running_item_to_session_idle_with_seq(
                                workspace_id,
                                &updated_item.item_id,
                                marked_running_seq,
                            )
                            .await;
                    }
                    let _ = lease
                        .restore_session_idle_item_after_failed_turn(
                            workspace_id,
                            &updated_item.item_id,
                            prev_cfg.clone(),
                            prev_exec.clone(),
                        )
                        .await;
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "agent SendTurn node {node_id} {input_path} failed: {e}"
                    )));
                }
            }
        };

        if need_exec_fallback {
            let mut exec_item = updated_item.clone();
            if marked_running_seq.is_some() {
                exec_item.status = TaskItemStatus::Running;
            }
            let exec_path = format!(
                "/agent/v1/workspaces/{}/items/execute",
                ws_latest.workspace_id
            );
            let exec_req = ExecuteWorkspaceItemRequest {
                epoch: ws_latest.current_epoch,
                instance_token: ws_latest.instance_token.clone().unwrap_or_default(),
                task: task.clone(),
                item: exec_item,
            };
            match transport
                .post_json(node_id, &exec_path, &exec_req, None)
                .await
            {
                Ok(resp) if resp.status().is_success() => {}
                Ok(resp) if resp.status().as_u16() == 404 => {
                    let _ = lease
                        .apply_task_item_action(&updated_item.item_id, TaskItemAction::Pause, None)
                        .await;
                    let _ = lease
                        .apply_task_item_action(&updated_item.item_id, TaskItemAction::Resume, None)
                        .await;
                    let effective_adv = transport
                        .resolve_control_base_for_node(control_advertise_url, node_id)
                        .await;
                    let (repo_url, base_ref, scoped_tok) = resolve_git_activation_source_async(
                        git_handle,
                        &ws_latest.git_source,
                        &ws_latest.workspace_id,
                        node_id,
                        ws_latest.current_epoch,
                        effective_adv.as_deref(),
                    )
                    .await;
                    let reactivated = reactivate_fenced_workspace(
                        repo_handle,
                        git_handle,
                        transport,
                        effective_adv.as_deref(),
                        ep,
                        &ws_latest.workspace_id,
                        node_id,
                        ws_latest.current_epoch,
                        ws_latest.instance_token.as_deref(),
                        repo_url,
                        base_ref,
                        scoped_tok,
                        Some(&updated_item.item_id),
                    )
                    .await?;
                    if !reactivated {
                        if marked_running_seq.is_some() {
                            let _ = lease
                                .revert_running_item_to_session_idle_with_seq(
                                    workspace_id,
                                    &updated_item.item_id,
                                    marked_running_seq,
                                )
                                .await;
                        }
                        let _ = lease
                            .restore_session_idle_item_after_failed_turn(
                                workspace_id,
                                &updated_item.item_id,
                                prev_cfg.clone(),
                                prev_exec.clone(),
                            )
                            .await;
                        return Ok(MainWakeOutcome::Deferred(
                            "workspace drifted during reactivation",
                        ));
                    }
                }
                Ok(resp) => {
                    let st = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    if marked_running_seq.is_some() {
                        let _ = lease
                            .revert_running_item_to_session_idle_with_seq(
                                workspace_id,
                                &updated_item.item_id,
                                marked_running_seq,
                            )
                            .await;
                    }
                    let _ = lease
                        .restore_session_idle_item_after_failed_turn(
                            workspace_id,
                            &updated_item.item_id,
                            prev_cfg.clone(),
                            prev_exec.clone(),
                        )
                        .await;
                    return Err(decode_agent_http_error(
                        st,
                        &body,
                        format!("agent execute node {node_id} {exec_path} returned {st}: {body}"),
                    ));
                }
                Err(e) => {
                    if marked_running_seq.is_some() {
                        let _ = lease
                            .revert_running_item_to_session_idle_with_seq(
                                workspace_id,
                                &updated_item.item_id,
                                marked_running_seq,
                            )
                            .await;
                    }
                    let _ = lease
                        .restore_session_idle_item_after_failed_turn(
                            workspace_id,
                            &updated_item.item_id,
                            prev_cfg.clone(),
                            prev_exec.clone(),
                        )
                        .await;
                    return Err(TaskFlowError::GitSyncFailed(format!(
                        "agent execute node {node_id} {exec_path} failed: {e}"
                    )));
                }
            }
        }
        return Ok(MainWakeOutcome::Dispatched(updated_item.item_id));
    }

    if !reused_idle {
        let ws_latest = lease.get_workspace(workspace_id).await?;
        let has_blocking = lease
            .list_workspace_items(workspace_id)
            .await
            .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
            .unwrap_or(true);
        let ws_status_ok = matches!(
            ws_latest.status,
            WorkspaceStatus::Active | WorkspaceStatus::Idle | WorkspaceStatus::Completed
        ) || (allow_blocked && ws_latest.status == WorkspaceStatus::Blocked);
        if ws_latest.assigned_node_id.as_deref() != Some(node_id) || !ws_status_ok || has_blocking {
            return Ok(MainWakeOutcome::Deferred("DEFERRED_WORKSPACE_BUSY"));
        }
    } else {
        unreachable!("reused_idle returns above")
    }

    match dispatch_next_runnable_item_unlocked(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        workspace_id,
        Some(&item.item_id),
        true,
    )
    .await?
    {
        DispatchAttempt::Dispatched => Ok(MainWakeOutcome::Dispatched(item.item_id.clone())),
        DispatchAttempt::Busy | DispatchAttempt::IdleOrSkipped => {
            Ok(MainWakeOutcome::Deferred("DEFERRED_WORKSPACE_BUSY"))
        }
    }
}

pub(crate) enum BestEffortCommitOutcome {
    Committed,
    NoChanges,
    Deferred,
}

fn sanitize_single_line(s: &str) -> String {
    s.replace("\r\n", " ").replace(['\r', '\n'], " ")
}

/// Commits workspace file operations to `BuiltinManaged` Git with bounded CAS retries on
/// `head_commit_sha` and dispatches sync to the hosted Agent if online and idle.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit_and_sync_workspace_ops_best_effort(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    ops: Vec<WorkspaceFileOp>,
    commit_message: &str,
    notify_agent: bool,
) -> TaskFlowResult<BestEffortCommitOutcome> {
    if ops.is_empty() {
        return Ok(BestEffortCommitOutcome::NoChanges);
    }
    let Some(gh) = git_handle else {
        return Ok(BestEffortCommitOutcome::Deferred);
    };
    let gl = gh
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    const MAX_ATTEMPTS: u64 = 10;
    let mut final_commit_sha = None;
    let mut final_ws = None;
    for attempt in 0..MAX_ATTEMPTS {
        let ws = lease.get_workspace(workspace_id).await?;
        let GitRepoSource::BuiltinManaged { ref base_ref } = ws.git_source else {
            return Ok(BestEffortCommitOutcome::Deferred);
        };
        if ws.status == WorkspaceStatus::Migrating {
            return Ok(BestEffortCommitOutcome::Deferred);
        }
        let branch = if ws.current_epoch > 0 {
            format!("ws/{}/epoch-{}", ws.workspace_id, ws.current_epoch)
        } else {
            base_ref.clone()
        };
        let prev_oid = ws.head_commit_sha.clone();
        let new_rev = ws.context_revision + 1;
        let (out, changed_paths) = match gl
            .mutate_workspace_files_extended(
                &ws.workspace_id,
                &branch,
                prev_oid.as_deref(),
                ws.current_epoch,
                new_rev,
                &ws.common_goal,
                &ws.retention_policy,
                &ops,
                commit_message,
            )
            .await
        {
            Ok(v) => v,
            Err(TaskFlowError::Conflict(msg)) if attempt + 1 < MAX_ATTEMPTS => {
                if msg.contains("concurrent branch advance")
                    && attempt >= 2
                    && matches!(
                        crate::state_ledger::reconcile_orphan_builtin_git_head_if_needed(
                            &lease,
                            &gl,
                            &ws,
                            Some(&branch),
                            crate::state_ledger::ReconcileTrigger::ConcurrentWriteRetry,
                        )
                        .await,
                        Ok(Some(_))
                    )
                {
                    continue;
                }
                tokio::time::sleep(std::time::Duration::from_millis(
                    ((attempt + 1) * 50).min(300),
                ))
                .await;
                continue;
            }
            Err(err) => return Err(err),
        };
        if changed_paths.is_empty() {
            let _ = gl
                .rollback_branch_ref_if_matches(
                    &ws.workspace_id,
                    &out.git_branch,
                    &out.commit_sha,
                    out.parent_commit_sha.as_deref(),
                )
                .await;
            return Ok(BestEffortCommitOutcome::NoChanges);
        }
        match lease
            .record_workspace_file_commit(
                &ws.workspace_id,
                ws.current_epoch,
                prev_oid.as_deref(),
                out.context_revision,
                &out.git_branch,
                &out.commit_sha,
                &out.context_digest_sha256,
                CommitReason::PeriodicSafepoint,
            )
            .await
        {
            Ok(updated_ws) => {
                final_commit_sha = Some(out.commit_sha);
                final_ws = Some(updated_ws);
                break;
            }
            Err(TaskFlowError::Conflict(_)) if attempt + 1 < MAX_ATTEMPTS => {
                let _ = gl
                    .rollback_branch_ref_if_matches(
                        &ws.workspace_id,
                        &out.git_branch,
                        &out.commit_sha,
                        out.parent_commit_sha.as_deref(),
                    )
                    .await;
                tokio::time::sleep(std::time::Duration::from_millis(
                    ((attempt + 1) * 50).min(300),
                ))
                .await;
                continue;
            }
            Err(err) => {
                let _ = gl
                    .rollback_branch_ref_if_matches(
                        &ws.workspace_id,
                        &out.git_branch,
                        &out.commit_sha,
                        out.parent_commit_sha.as_deref(),
                    )
                    .await;
                return Err(err);
            }
        }
    }

    if notify_agent
        && let Some(ref updated_ws) = final_ws
        && !matches!(
            updated_ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput | WorkspaceStatus::Migrating
        )
        && !lease
            .list_workspace_items(&updated_ws.workspace_id)
            .await
            .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
            .unwrap_or(true)
        && let Some(ref node_id) = updated_ws.assigned_node_id
        && let Ok(nv) = lease.get_node(node_id).await
        && nv.node.admin_status != NodeAdminStatus::Offline
        && nv.node.health_status == NodeHealthStatus::Healthy
    {
        sync_pending_workspace_edits_if_needed(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            updated_ws,
            &nv.node.endpoint,
        )
        .await;
    }

    match final_commit_sha {
        Some(_sha) => Ok(BestEffortCommitOutcome::Committed),
        None => Ok(BestEffortCommitOutcome::Deferred),
    }
}

fn upsert_draft_status_block(existing: &str, block: &str) -> String {
    const START: &str = "<!-- taskflow:execution-status:start -->";
    const END: &str = "<!-- taskflow:execution-status:end -->";
    let fenced = format!("{START}\n{block}\n{END}");
    if let Some(start_idx) = existing.find(START)
        && let Some(end_rel) = existing[start_idx..].find(END)
    {
        let end_idx = start_idx + end_rel + END.len();
        let mut out = String::with_capacity(existing.len() + fenced.len());
        out.push_str(&existing[..start_idx]);
        out.push_str(&fenced);
        out.push_str(&existing[end_idx..]);
        return out;
    }
    let mut out = existing.trim_end().to_string();
    if !out.is_empty() {
        out.push_str("\n\n");
    }
    out.push_str(&fenced);
    out.push('\n');
    out
}

fn strip_status_timestamp_line(markdown: &str) -> String {
    markdown
        .lines()
        .filter(|line| !line.trim_start().starts_with("- 更新时间："))
        .collect::<Vec<_>>()
        .join("\n")
}

fn extract_turn_harvest_record(
    item_opt: Option<&taskflow_proto::TaskItem>,
    structured_outcome: Option<&Value>,
) -> Option<taskflow_proto::TurnHarvestRecord> {
    if let Some(th) = item_opt.and_then(|it| it.turn_harvest.as_ref()) {
        return Some(th.clone());
    }
    structured_outcome
        .and_then(|v| v.get("turn_harvest"))
        .and_then(|v| serde_json::from_value::<taskflow_proto::TurnHarvestRecord>(v.clone()).ok())
}

#[allow(clippy::too_many_arguments)]
fn build_draft_execution_status_block(
    ws: &taskflow_proto::Workspace,
    draft: &DraftEntry,
    trigger_item_id: &str,
    item_status: TaskItemStatus,
    turn_harvest: Option<&taskflow_proto::TurnHarvestRecord>,
    preview: &str,
    item_error: Option<&str>,
) -> String {
    let task_id = draft
        .dispatched_task_id
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("-");
    let session_key = draft.dispatched_session_key.as_deref().unwrap_or("main");
    let data_branch = ws.data_repo_branch.as_deref().unwrap_or("-");
    let data_sha = ws.data_repo_head_sha.as_deref().unwrap_or("-");
    let format_commits_map = |m: &std::collections::BTreeMap<String, String>| -> String {
        m.iter()
            .map(|(k, v)| format!("{}={}", sanitize_single_line(k), sanitize_single_line(v)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let delivery_line = if draft.delivered_commit_sha.is_some()
        || !draft.delivered_commits.is_empty()
        || draft.delivered_release_tag.is_some()
    {
        let commit_disp = if !draft.delivered_commits.is_empty() {
            format_commits_map(&draft.delivered_commits)
        } else {
            sanitize_single_line(draft.delivered_commit_sha.as_deref().unwrap_or("-"))
        };
        format!(
            "- 交付版本：commit={} | release={}\n",
            commit_disp,
            sanitize_single_line(draft.delivered_release_tag.as_deref().unwrap_or("-")),
        )
    } else if data_sha != "-" {
        format!(
            "- 交付状态：待 sync-delivery-state 绑定交付版本（当前数据仓库 HEAD `{data_sha}`）\n"
        )
    } else {
        String::new()
    };
    let multi_repo_branch_line = if ws
        .process_data_store
        .as_ref()
        .is_some_and(|p| p.is_multi_repo())
        && !ws.data_repos_state.is_empty()
    {
        let parts: Vec<String> = ws
            .data_repos_state
            .iter()
            .map(|s| {
                let b = s.branch.as_deref().unwrap_or("-");
                let h = s
                    .head_sha
                    .as_deref()
                    .map(|sha| &sha[..sha.len().min(10)])
                    .unwrap_or("-");
                format!("{}=`{b}`@`{h}`", sanitize_single_line(&s.repo_id))
            })
            .collect();
        format!("- 多仓数据目录快照：{}\n", parts.join(" · "))
    } else {
        String::new()
    };
    let delivery_note_line = draft
        .delivery_sync_note
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            format!(
                "- 交付备注：{}\n",
                clip_preview(&sanitize_single_line(s), 500)
            )
        })
        .unwrap_or_default();

    let harvest_lines = if let Some(th) = turn_harvest {
        let mut buf = String::new();
        if let Some(ref ga) = th.goal_alignment {
            let ga_clean = sanitize_single_line(ga.trim());
            if !ga_clean.trim().is_empty() {
                buf.push_str(&format!("- 目标对齐：{}\n", ga_clean.trim()));
            }
        }
        if !th.deliverables.workspace_docs.is_empty() {
            let docs: Vec<String> = th
                .deliverables
                .workspace_docs
                .iter()
                .take(8)
                .map(|s| sanitize_single_line(s))
                .collect();
            buf.push_str(&format!("- 更新文档：{}\n", docs.join(", ")));
        }
        if th.deliverables.data_repo_commit.is_some()
            || !th.deliverables.data_repo_commits.is_empty()
            || th.deliverables.release_tag.is_some()
        {
            let c_disp = if !th.deliverables.data_repo_commits.is_empty() {
                format_commits_map(&th.deliverables.data_repo_commits)
            } else {
                sanitize_single_line(th.deliverables.data_repo_commit.as_deref().unwrap_or("-"))
            };
            buf.push_str(&format!(
                "- Harvest 声明交付：commit={} | release={}\n",
                c_disp,
                sanitize_single_line(th.deliverables.release_tag.as_deref().unwrap_or("-")),
            ));
        }
        if !th.verification.is_empty() {
            let checks: Vec<String> = th
                .verification
                .iter()
                .take(8)
                .map(|s| sanitize_single_line(s))
                .collect();
            buf.push_str(&format!("- 门禁验证：{}\n", checks.join(", ")));
        }
        if !th.open_items.is_empty() {
            let open: Vec<String> = th
                .open_items
                .iter()
                .take(6)
                .map(|s| sanitize_single_line(s))
                .collect();
            buf.push_str(&format!("- 未完项：{}\n", open.join("；")));
        }
        buf
    } else {
        String::new()
    };

    let err_line = item_error
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            format!(
                "- 最近错误：{}\n",
                clip_preview(&sanitize_single_line(s), 300)
            )
        })
        .unwrap_or_default();
    let effective_preview = if !preview.trim().is_empty() {
        preview.trim()
    } else if let Some(th) = turn_harvest {
        th.summary.trim()
    } else {
        ""
    };
    let preview_line = if effective_preview.is_empty() {
        String::new()
    } else {
        format!(
            "- 产出摘要：{}\n",
            clip_preview(&sanitize_single_line(effective_preview), 500)
        )
    };
    let now = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    format!(
        "## 最新执行状态\n\
         - 执行项状态：{item_status:?}\n\
         - 任务 / 执行项：{task_id} / {trigger_item_id}\n\
         - 会话通道：{session_key}\n\
         - Outcome 记录：`.taskflow/outcomes/{task_id}.json`\n\
         - 数据仓库分支 / Commit：`{data_branch}` @ `{data_sha}`\n\
         {multi_repo_branch_line}{delivery_line}{delivery_note_line}{harvest_lines}{err_line}{preview_line}- 更新时间：{now}"
    )
}

fn patch_delivery_lines_in_existing_status_block(
    existing: &str,
    draft: &DraftEntry,
) -> Option<String> {
    const START: &str = "<!-- taskflow:execution-status:start -->";
    const END: &str = "<!-- taskflow:execution-status:end -->";
    let start_idx = existing.find(START)?;
    let inner_start = start_idx + START.len();
    let end_rel = existing[inner_start..].find(END)?;
    let end_idx = inner_start + end_rel;
    let inner = existing[inner_start..end_idx].trim_matches(|c| c == '\r' || c == '\n');

    let commit_disp = if !draft.delivered_commits.is_empty() {
        draft
            .delivered_commits
            .iter()
            .map(|(k, v)| format!("{}={}", sanitize_single_line(k), sanitize_single_line(v)))
            .collect::<Vec<_>>()
            .join(", ")
    } else {
        sanitize_single_line(draft.delivered_commit_sha.as_deref().unwrap_or("-"))
    };
    let delivery_line = format!(
        "- 交付版本：commit={} | release={}",
        commit_disp,
        sanitize_single_line(draft.delivered_release_tag.as_deref().unwrap_or("-")),
    );
    let note_line = draft
        .delivery_sync_note
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            format!(
                "- 交付备注：{}",
                clip_preview(&sanitize_single_line(s), 500)
            )
        });
    let now_line = format!(
        "- 更新时间：{}",
        chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ")
    );

    let mut kept = Vec::new();
    for line in inner.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("- 交付版本：")
            || trimmed.starts_with("- 交付状态：")
            || trimmed.starts_with("- 交付备注：")
            || trimmed.starts_with("- 更新时间：")
        {
            continue;
        }
        kept.push(line.to_string());
    }

    let insert_pos = kept
        .iter()
        .position(|l| l.trim_start().starts_with("- 数据仓库分支 / Commit："))
        .map(|idx| idx + 1)
        .unwrap_or(kept.len());
    let mut new_inner_lines = Vec::with_capacity(kept.len() + 3);
    new_inner_lines.extend(kept[..insert_pos].iter().cloned());
    new_inner_lines.push(delivery_line);
    if let Some(nl) = note_line {
        new_inner_lines.push(nl);
    }
    new_inner_lines.extend(kept[insert_pos..].iter().cloned());
    new_inner_lines.push(now_line);

    let mut out = String::with_capacity(existing.len() + 256);
    out.push_str(&existing[..inner_start]);
    out.push('\n');
    out.push_str(&new_inner_lines.join("\n"));
    out.push('\n');
    out.push_str(&existing[end_idx..]);
    Some(out)
}

/// Refreshes `drafts/<DRF-ID>/DRAFT.md` with structured post-task execution status, outcome path,
/// structured turn harvest details, and data-repo commit SHA whenever a draft-linked task item finishes.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn refresh_draft_handover_status_if_linked(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    _dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    trigger_item_id: &str,
    item_status: TaskItemStatus,
    structured_outcome: Option<&Value>,
    item_error: Option<&str>,
) {
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };
    let Some(gh) = git_handle else {
        return;
    };
    let Ok(gl) = gh.acquire() else {
        return;
    };
    let _dispatch_guard = lease.acquire_workspace_dispatch_lock(workspace_id).await;
    let Ok(Some(mut draft)) = lease
        .find_dispatched_draft_by_item(workspace_id, trigger_item_id)
        .await
    else {
        return;
    };
    let Ok(ws) = lease.get_workspace(workspace_id).await else {
        return;
    };
    let GitRepoSource::BuiltinManaged { .. } = ws.git_source else {
        return;
    };
    let Some(ref head_sha) = ws.head_commit_sha else {
        return;
    };
    let md_path = format!("drafts/{}/DRAFT.md", draft.draft_id);
    let Ok(Some(raw_bytes)) = gl
        .read_file_at_commit(workspace_id, head_sha, &md_path)
        .await
    else {
        return;
    };
    drop(gl);
    let existing = String::from_utf8_lossy(&raw_bytes).to_string();

    let item_opt = lease.get_task_item(trigger_item_id).await.ok();
    if draft.dispatched_task_id.is_none()
        && let Some(ref it) = item_opt
    {
        draft.dispatched_task_id = Some(it.task_id.clone());
    }
    let preview = extract_outcome_preview(structured_outcome)
        .or_else(|| {
            item_opt
                .as_ref()
                .and_then(|it| extract_outcome_preview(it.structured_outcome.as_ref()))
        })
        .unwrap_or_default();
    let turn_harvest = extract_turn_harvest_record(item_opt.as_ref(), structured_outcome);
    let clear_target = draft
        .delivery_md_pending
        .then(|| make_clear_target_ex(&draft));
    let status_block = build_draft_execution_status_block(
        &ws,
        &draft,
        trigger_item_id,
        item_status,
        turn_harvest.as_ref(),
        &preview,
        item_error,
    );
    let updated = upsert_draft_status_block(&existing, &status_block);
    if strip_status_timestamp_line(&updated) == strip_status_timestamp_line(&existing) {
        if let Some(ct) = clear_target {
            let _ = lease
                .clear_drafts_delivery_md_pending_cas_ex(workspace_id, &[ct])
                .await;
        }
        return;
    }

    match commit_and_sync_workspace_ops_best_effort(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        workspace_id,
        vec![WorkspaceFileOp::UpsertBytes {
            path: md_path,
            content: updated.into_bytes(),
        }],
        &format!("chore(taskflow): refresh draft {} status", draft.draft_id),
        true,
    )
    .await
    {
        Ok(BestEffortCommitOutcome::Committed | BestEffortCommitOutcome::NoChanges) => {
            if let Some(ct) = clear_target {
                let _ = lease
                    .clear_drafts_delivery_md_pending_cas_ex(workspace_id, &[ct])
                    .await;
            }
        }
        Ok(BestEffortCommitOutcome::Deferred) => {}
        Err(err) => {
            tracing::warn!(
                workspace_id = %workspace_id,
                draft_id = %draft.draft_id,
                error = %err,
                "best-effort DRAFT.md post-task refresh failed"
            );
        }
    }
}

/// Atomically records optional delivery metadata and flushes DB-recorded delivery state
/// (`delivered_commit_sha` / `delivered_release_tag`) back into workspace `drafts/<DRF-ID>/DRAFT.md`
/// in one batch commit when workspace is not busy.
/// Returns `(updated_ids, flushed_ids, deferred)`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn flush_pending_delivery_markdown_for_workspace(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    _dispatch_locks: &crate::state_ledger::WorkspaceDispatchLocks,
    workspace_id: &str,
    draft_ids: Option<&[String]>,
    mutation: Option<&crate::messages::DeliveryStateMutation>,
) -> TaskFlowResult<(Vec<String>, Vec<String>, bool)> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    if mutation.is_none()
        && draft_ids.is_none()
        && lease
            .list_workspace_drafts_pending_delivery_md_flush(workspace_id)
            .await?
            .is_empty()
    {
        return Ok((Vec::new(), Vec::new(), false));
    }

    let _dispatch_guard = lease.acquire_workspace_dispatch_lock(workspace_id).await;
    if let Some(mut_req) = mutation {
        let Some(target_ids_slice) = draft_ids.filter(|ids| !ids.is_empty()) else {
            return Ok((Vec::new(), Vec::new(), false));
        };
        let cas_guard = (mut_req.only_if_unbound
            || mut_req.expected_item_id.is_some()
            || mut_req.expected_followup_count.is_some()
            || mut_req.expected_reopen_count.is_some())
        .then(|| taskflow_storage::DeliveryStateCasGuard {
            only_if_unbound: mut_req.only_if_unbound,
            expected_item_id: mut_req.expected_item_id.clone(),
            expected_followup_count: mut_req.expected_followup_count,
            expected_reopen_count: mut_req.expected_reopen_count,
        });
        let updated_drafts = lease
            .record_drafts_delivery_state_with_cas(
                workspace_id,
                target_ids_slice,
                mut_req.commit_sha.as_deref(),
                (!mut_req.commit_shas.is_empty()).then_some(&mut_req.commit_shas),
                mut_req.release_tag.as_deref(),
                mut_req.note.as_deref(),
                cas_guard.as_ref(),
            )
            .await?;
        let updated_ids: Vec<String> = updated_drafts.into_iter().map(|d| d.draft_id).collect();
        if updated_ids.is_empty() {
            return Ok((Vec::new(), Vec::new(), false));
        }
        match flush_pending_delivery_markdown_locked(
            &lease,
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            workspace_id,
            Some(&updated_ids),
        )
        .await
        {
            Ok((flushed_ids, deferred)) => Ok((updated_ids, flushed_ids, deferred)),
            Err(err) => {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    error = %err,
                    "sync-delivery-state deferred DRAFT.md flush after DB commit"
                );
                Ok((updated_ids, Vec::new(), true))
            }
        }
    } else {
        let (flushed_ids, deferred) = flush_pending_delivery_markdown_locked(
            &lease,
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            workspace_id,
            draft_ids,
        )
        .await?;
        Ok((Vec::new(), flushed_ids, deferred))
    }
}

#[allow(clippy::too_many_arguments)]
async fn flush_pending_delivery_markdown_locked(
    lease: &TaskFlowRepo,
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    draft_ids: Option<&[String]>,
) -> TaskFlowResult<(Vec<String>, bool)> {
    let ws = lease.get_workspace(workspace_id).await?;
    let is_ws_busy = matches!(
        ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput | WorkspaceStatus::Migrating
    ) || lease
        .list_workspace_items(workspace_id)
        .await
        .map(|items| items.into_iter().any(|it| it.is_blocking_serial_dispatch()))
        .unwrap_or(true);
    if is_ws_busy {
        return Ok((Vec::new(), true));
    }

    let candidates = if draft_ids.is_none() {
        lease
            .list_workspace_drafts_pending_delivery_md_flush(workspace_id)
            .await?
    } else {
        lease
            .list_workspace_drafts_for_delivery_sync(workspace_id, draft_ids)
            .await?
    };
    if candidates.is_empty() {
        return Ok((Vec::new(), false));
    }

    let GitRepoSource::BuiltinManaged { .. } = ws.git_source else {
        let clear_targets: Vec<taskflow_storage::DeliveryMdClearTargetEx> =
            candidates.iter().map(make_clear_target_ex).collect();
        let _ = lease
            .clear_drafts_delivery_md_pending_cas_ex(workspace_id, &clear_targets)
            .await;
        return Ok((Vec::new(), false));
    };
    let Some(ref head_sha) = ws.head_commit_sha else {
        return Ok((Vec::new(), true));
    };
    let Some(gh) = git_handle else {
        return Ok((Vec::new(), true));
    };
    let gl = gh
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let mut ops = Vec::new();
    let mut flushed_ids = Vec::new();
    let mut processed_targets: Vec<taskflow_storage::DeliveryMdClearTargetEx> = Vec::new();

    for mut draft in candidates {
        let clear_target = make_clear_target_ex(&draft);
        if draft.delivered_commit_sha.is_none()
            && draft.delivered_commits.is_empty()
            && draft.delivered_release_tag.is_none()
        {
            processed_targets.push(clear_target);
            continue;
        }
        let md_path = format!("drafts/{}/DRAFT.md", draft.draft_id);
        let raw_opt = gl
            .read_file_at_commit(workspace_id, head_sha, &md_path)
            .await?;
        let Some(raw_bytes) = raw_opt else {
            processed_targets.push(clear_target);
            continue;
        };
        let existing = String::from_utf8_lossy(&raw_bytes).to_string();
        let updated = if let Some(patched) =
            patch_delivery_lines_in_existing_status_block(&existing, &draft)
        {
            patched
        } else {
            let trigger_item_id = draft
                .dispatched_item_id
                .clone()
                .unwrap_or_else(|| "-".to_string());
            let item_opt = if trigger_item_id != "-" {
                lease.get_task_item(&trigger_item_id).await.ok()
            } else {
                None
            };
            if draft.dispatched_task_id.is_none()
                && let Some(ref it) = item_opt
            {
                draft.dispatched_task_id = Some(it.task_id.clone());
            }
            let item_status = item_opt
                .as_ref()
                .map(|it| it.status)
                .unwrap_or(TaskItemStatus::Completed);
            let item_error = item_opt.as_ref().and_then(|it| it.last_error.clone());
            let preview = item_opt
                .as_ref()
                .and_then(|it| extract_outcome_preview(it.structured_outcome.as_ref()))
                .unwrap_or_default();
            let turn_harvest = extract_turn_harvest_record(
                item_opt.as_ref(),
                item_opt
                    .as_ref()
                    .and_then(|it| it.structured_outcome.as_ref()),
            );
            let status_block = build_draft_execution_status_block(
                &ws,
                &draft,
                &trigger_item_id,
                item_status,
                turn_harvest.as_ref(),
                &preview,
                item_error.as_deref(),
            );
            upsert_draft_status_block(&existing, &status_block)
        };
        processed_targets.push(clear_target);
        if strip_status_timestamp_line(&updated) == strip_status_timestamp_line(&existing) {
            continue;
        }
        flushed_ids.push(draft.draft_id.clone());
        ops.push(WorkspaceFileOp::UpsertBytes {
            path: md_path,
            content: updated.into_bytes(),
        });
    }
    drop(gl);

    if ops.is_empty() {
        let _ = lease
            .clear_drafts_delivery_md_pending_cas_ex(workspace_id, &processed_targets)
            .await;
        return Ok((Vec::new(), false));
    }

    // Re-verify DB draft rows right before committing DRAFT.md so concurrent reopen/rebind
    // cannot publish stale delivery markdown or clear a newer pending update.
    let target_ids: Vec<String> = processed_targets
        .iter()
        .map(|t| t.base.draft_id.clone())
        .collect();
    let fresh_map: HashMap<String, DraftEntry> = lease
        .list_workspace_drafts_for_delivery_sync(workspace_id, Some(&target_ids))
        .await?
        .into_iter()
        .map(|d| (d.draft_id.clone(), d))
        .collect();
    let mut verified_targets = Vec::with_capacity(processed_targets.len());
    let mut verified_ids_set = HashSet::new();
    for target in processed_targets {
        if let Some(fresh) = fresh_map.get(&target.base.draft_id)
            && fresh.delivery_md_pending
            && make_clear_target_ex(fresh) == target
        {
            verified_ids_set.insert(target.base.draft_id.clone());
            verified_targets.push(target);
        }
    }
    let mut verified_ops = Vec::with_capacity(ops.len());
    let mut verified_flushed_ids = Vec::with_capacity(flushed_ids.len());
    for (did, op) in flushed_ids.into_iter().zip(ops) {
        if verified_ids_set.contains(&did) {
            verified_flushed_ids.push(did);
            verified_ops.push(op);
        }
    }
    if verified_ops.is_empty() {
        if !verified_targets.is_empty() {
            let _ = lease
                .clear_drafts_delivery_md_pending_cas_ex(workspace_id, &verified_targets)
                .await;
        }
        return Ok((Vec::new(), false));
    }

    let commit_outcome = commit_and_sync_workspace_ops_best_effort(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        workspace_id,
        verified_ops,
        &format!(
            "chore(taskflow): sync delivery status for {} drafts",
            verified_flushed_ids.len()
        ),
        true,
    )
    .await?;
    match commit_outcome {
        BestEffortCommitOutcome::Deferred => Ok((Vec::new(), true)),
        BestEffortCommitOutcome::NoChanges => {
            let _ = lease
                .clear_drafts_delivery_md_pending_cas_ex(workspace_id, &verified_targets)
                .await;
            Ok((Vec::new(), false))
        }
        BestEffortCommitOutcome::Committed => {
            let _ = lease
                .clear_drafts_delivery_md_pending_cas_ex(workspace_id, &verified_targets)
                .await;
            Ok((verified_flushed_ids, false))
        }
    }
}

fn build_managed_subsession_review_prompt(
    sub: &WorkspaceManagedSubsession,
    item_opt: Option<&taskflow_proto::TaskItem>,
    ws: &taskflow_proto::Workspace,
) -> String {
    let item_status = item_opt
        .map(|it| format!("{:?}", it.status))
        .unwrap_or_else(|| "UNKNOWN".to_string());
    let last_error = item_opt
        .and_then(|it| it.last_error.as_deref())
        .or(sub.review_note.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let outcome_preview = item_opt
        .and_then(|it| extract_outcome_preview(it.structured_outcome.as_ref()))
        .unwrap_or_else(|| {
            "请读取 `.taskflow/outcomes/<task_id>.json` 与工作区/数据目录产物核对详情".to_string()
        });
    let data_branch = ws.data_repo_branch.as_deref().unwrap_or("-");
    let data_sha = ws.data_repo_head_sha.as_deref().unwrap_or("-");
    let repo_summary_line = if ws.data_repos_state.is_empty() {
        format!("- 数据仓库当前分支 / Commit：`{data_branch}` @ `{data_sha}`")
    } else {
        let focus_lower: HashSet<String> = sub
            .focus_repos
            .iter()
            .map(|r| r.trim().to_ascii_lowercase())
            .collect();
        let mut entries = Vec::new();
        for st in &ws.data_repos_state {
            let is_focus = focus_lower.contains(&st.repo_id.to_ascii_lowercase());
            if focus_lower.is_empty() || is_focus || st.dirty_count > 0 {
                let br = st.branch.as_deref().unwrap_or("-");
                let sha = st
                    .head_sha
                    .as_deref()
                    .map(|s| s.chars().take(7).collect::<String>())
                    .unwrap_or_else(|| "-".to_string());
                let dirty_tag = if st.dirty_count > 0 {
                    format!("(dirty={})", st.dirty_count)
                } else {
                    String::new()
                };
                entries.push(format!("`{}@{br}@{sha}{dirty_tag}`", st.repo_id));
            }
        }
        format!(
            "- 多仓快照（共 {} 个子仓）：{}",
            ws.data_repos_state.len(),
            if entries.is_empty() {
                "全部干净".to_string()
            } else {
                entries.join(", ")
            }
        )
    };
    let mut prompt = format!(
        "[TaskFlow 受控子会话验收通知]\n\
         你创建并委托的隔离子会话已完成本轮执行，请立即对其成果进行验收决策：\n\
         - 子会话 ID：`{}`\n\
         - 标题：{}\n\
         - 目标：{}\n\
         - 会话通道：`{}`（当前返工次数：{}）\n\
         - 关联任务 / 执行项：`{}` / `{}`（执行状态：`{}`）\n\
         - 任务说明文件：`subsessions/{}/BRIEF.md`\n\
         - 执行结果文件：`.taskflow/outcomes/{}.json`\n\
         {}\n\
         - 产出摘要：{}",
        sub.subsession_id,
        sub.title,
        sub.goal,
        sub.session_key,
        sub.rework_count,
        sub.task_id,
        sub.item_id,
        item_status,
        sub.subsession_id,
        sub.task_id,
        repo_summary_line,
        outcome_preview.replace('\n', " "),
    );
    if !sub.focus_repos.is_empty() {
        prompt.push_str(&format!("\n- 聚焦子仓：`{}`", sub.focus_repos.join("`, `")));
        let focus_lower: HashSet<String> = sub
            .focus_repos
            .iter()
            .map(|r| r.trim().to_ascii_lowercase())
            .collect();
        let dirty_out_of_scope: Vec<String> = ws
            .data_repos_state
            .iter()
            .filter(|st| {
                st.dirty_count > 0 && !focus_lower.contains(&st.repo_id.to_ascii_lowercase())
            })
            .map(|st| format!("{} (dirty={})", st.repo_id, st.dirty_count))
            .collect();
        let mut out_of_scope_files: Vec<String> = Vec::new();
        if let Some(ref pds) = ws.process_data_store
            && pds.enabled
            && pds.is_multi_repo()
            && let Some(outcome) = item_opt.and_then(|it| it.structured_outcome.as_ref())
        {
            let eff_repos = pds.effective_repos();
            for field in ["turn_changed_files", "changed_files"] {
                if let Some(arr) = outcome.get(field).and_then(Value::as_array) {
                    for v in arr {
                        if let Some(raw_p) = v.as_str() {
                            let norm = raw_p
                                .trim()
                                .replace('\\', "/")
                                .trim_start_matches("./")
                                .trim_start_matches('/')
                                .to_string();
                            if norm.is_empty() {
                                continue;
                            }
                            if let Some(matched_repo) = eff_repos.iter().find(|r| {
                                let mp = r
                                    .mount_path
                                    .trim()
                                    .replace('\\', "/")
                                    .trim_matches('/')
                                    .to_string();
                                !mp.is_empty()
                                    && mp != "."
                                    && (norm == mp || norm.starts_with(&format!("{mp}/")))
                            }) && !focus_lower
                                .contains(&matched_repo.repo_id.to_ascii_lowercase())
                                && out_of_scope_files.len() < 8
                                && !out_of_scope_files.iter().any(|x| x == &norm)
                            {
                                out_of_scope_files
                                    .push(format!("{} [{}]", norm, matched_repo.repo_id));
                            }
                        }
                    }
                }
            }
        }
        if !dirty_out_of_scope.is_empty() || !out_of_scope_files.is_empty() {
            prompt.push_str("\n\n⚠️ [越界修改告警] 检测到超出 `focus_repos` 白名单的改动，请重点核查并决定 `REWORK` 或 `CANCEL`：");
            if !dirty_out_of_scope.is_empty() {
                prompt.push_str(&format!(
                    "\n  - 非目标脏仓：{}",
                    dirty_out_of_scope.join(", ")
                ));
            }
            if !out_of_scope_files.is_empty() {
                prompt.push_str(&format!(
                    "\n  - 越界变更文件（最多展示 8 条）：{}",
                    out_of_scope_files.join(", ")
                ));
            }
        }
    }
    if let Some(err) = last_error {
        prompt.push_str(&format!("\n- 执行异常信息：{}", clip_preview(err, 400)));
    }
    prompt.push_str(&format!(
        "\n\n请核对实际产出后调用受控接口完成闭环决策：\n\
         - 验收通过并销毁子会话：`POST $TASKFLOW_CONTROL_API_URL/api/v1/workspaces/$TASKFLOW_WORKSPACE_ID/subsessions/{}/review`（Header: `Authorization: Bearer $TASKFLOW_ORCHESTRATOR_TOKEN`，Body: `{{\"decision\":\"ACCEPT\",\"note\":\"验收通过结论\"}}`）\n\
         - 退回子会话继续收口：`POST $TASKFLOW_CONTROL_API_URL/api/v1/workspaces/$TASKFLOW_WORKSPACE_ID/subsessions/{}/review`（Body: `{{\"decision\":\"REWORK\",\"note\":\"遗留问题说明\",\"rework_instruction\":\"具体修复与收口要求\"}}`）\n\
         - 作废并销毁子会话：`POST $TASKFLOW_CONTROL_API_URL/api/v1/workspaces/$TASKFLOW_WORKSPACE_ID/subsessions/{}/review`（Body: `{{\"decision\":\"CANCEL\",\"note\":\"作废原因\"}}`）",
        sub.subsession_id, sub.subsession_id, sub.subsession_id,
    ));
    prompt
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn trigger_main_review_for_managed_subsessions(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    inflight_reclaims: &WorkspaceReclaimLocks,
    _dispatch_locks: &WorkspaceDispatchLocks,
    workspace_id: &str,
) {
    let Some(_guard) = acquire_workspace_reclaim_lock(inflight_reclaims, workspace_id, true).await
    else {
        return;
    };
    let _ = Box::pin(trigger_main_review_for_managed_subsessions_locked(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        workspace_id,
    ))
    .await;
}

fn is_main_acp_item(it: &TaskItem) -> bool {
    it.driver_mode == ExecutionDriverMode::AcpAgent
        && it.acp_driver_config().is_none_or(|c| {
            sanitize_session_key(c.session_key.as_deref().unwrap_or("main")) == "main"
        })
}

fn has_blocking_non_subsession_failure(
    ws_items: &[TaskItem],
    active_managed_item_ids: &HashSet<&str>,
) -> bool {
    ws_items.iter().any(|it| {
        it.status == TaskItemStatus::Failed
            && (is_main_acp_item(it) || !active_managed_item_ids.contains(it.item_id.as_str()))
    })
}

async fn trigger_main_review_for_managed_subsessions_locked(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
) -> Option<String> {
    let Ok(lease) = repo_handle.acquire() else {
        return None;
    };
    let _ = lease
        .wait_workspace_post_turn_closure_clear(
            workspace_id,
            std::time::Duration::from_millis(1500),
        )
        .await;
    if lease.is_workspace_post_turn_closure_in_flight(workspace_id)
        || lease
            .get_blocking_review_cycle(workspace_id)
            .await
            .ok()
            .flatten()
            .is_some()
    {
        return None;
    }
    let pending = lease
        .list_pending_review_managed_subsessions(workspace_id)
        .await
        .unwrap_or_default();
    if pending.is_empty() {
        return None;
    }

    let Ok(ws) = lease.get_workspace(workspace_id).await else {
        return None;
    };
    if matches!(
        ws.status,
        WorkspaceStatus::Unbound | WorkspaceStatus::Migrating | WorkspaceStatus::Paused
    ) {
        return None;
    }
    let node_id = ws.assigned_node_id.clone()?;
    if lease
        .get_active_blocking_upgrade_job(UpdateRole::Agent, &node_id)
        .await
        .ok()
        .flatten()
        .is_some()
    {
        return None;
    }
    let Ok(node_view) = lease.get_node(&node_id).await else {
        return None;
    };
    let ep = node_view.node.endpoint.trim();
    if ep.is_empty()
        || taskflow_proto::is_sim_endpoint(ep)
        || node_view.node.admin_status == NodeAdminStatus::Offline
        || node_view.node.health_status != NodeHealthStatus::Healthy
        || !transport.is_tunnel_connected(&node_id).await
    {
        return None;
    }

    let ws_items = lease
        .list_workspace_items(workspace_id)
        .await
        .unwrap_or_default();
    if ws_items.iter().any(|it| it.is_blocking_serial_dispatch()) {
        return None;
    }
    if ws.status == WorkspaceStatus::Blocked {
        let all_managed_subs = lease
            .list_workspace_managed_subsessions(workspace_id)
            .await
            .unwrap_or_default();
        let active_managed_item_ids: HashSet<&str> = all_managed_subs
            .iter()
            .filter(|s| {
                !matches!(
                    s.status,
                    ManagedSubsessionStatus::Accepted
                        | ManagedSubsessionStatus::Cancelled
                        | ManagedSubsessionStatus::Destroyed
                )
            })
            .map(|s| s.item_id.as_str())
            .collect();
        if has_blocking_non_subsession_failure(&ws_items, &active_managed_item_ids) {
            return None;
        }
    }
    let mut terminal: Vec<_> = pending
        .into_iter()
        .filter_map(|cand| {
            let it = ws_items.iter().find(|it| it.item_id == cand.item_id)?;
            if matches!(
                it.status,
                TaskItemStatus::Completed | TaskItemStatus::Failed | TaskItemStatus::Skipped
            ) {
                Some((cand, it.clone()))
            } else {
                None
            }
        })
        .collect();
    let (sub, sub_item) = if ws.status == WorkspaceStatus::Blocked {
        terminal
            .iter()
            .position(|(_, it)| it.status == TaskItemStatus::Failed)
            .map(|idx| terminal.remove(idx))
    } else {
        terminal.into_iter().next()
    }?;

    let agent_profile =
        match crate::control_http::resolve_and_validate_fallback_acp_profile_for_node(
            &lease, transport, &ws, &ws_items, None,
        )
        .await
        {
            Ok(p) => p,
            Err(_) => {
                crate::control_http::resolve_latest_main_acp_profile(&lease, Some(&ws), &ws_items)
                    .await
            }
        };

    let prompt = build_managed_subsession_review_prompt(&sub, Some(&sub_item), &ws);
    let sys_ctx = build_workspace_subsession_status_context(&lease, workspace_id)
        .await
        .ok()
        .flatten();

    let (_dispatch_guard, eval_in_flight) = lease
        .acquire_workspace_dispatch_lock_after_post_turn_closure(
            workspace_id,
            std::time::Duration::from_millis(1500),
        )
        .await;
    if eval_in_flight
        || lease.is_workspace_post_turn_closure_in_flight(workspace_id)
        || lease
            .get_blocking_review_cycle(workspace_id)
            .await
            .ok()
            .flatten()
            .is_some()
    {
        return None;
    }

    let ws_after_lock = lease.get_workspace(workspace_id).await.ok()?;
    if matches!(
        ws_after_lock.status,
        WorkspaceStatus::Unbound | WorkspaceStatus::Migrating | WorkspaceStatus::Paused
    ) {
        return None;
    }
    let ws_items_after_lock = lease.list_workspace_items(workspace_id).await.ok()?;
    if ws_items_after_lock
        .iter()
        .any(|it| it.is_blocking_serial_dispatch())
    {
        return None;
    }
    let all_managed_subs_after = lease
        .list_workspace_managed_subsessions(workspace_id)
        .await
        .unwrap_or_default();
    let active_managed_ids_after: HashSet<&str> = all_managed_subs_after
        .iter()
        .filter(|s| {
            !matches!(
                s.status,
                ManagedSubsessionStatus::Accepted
                    | ManagedSubsessionStatus::Cancelled
                    | ManagedSubsessionStatus::Destroyed
            )
        })
        .map(|s| s.item_id.as_str())
        .collect();
    let sub_item_failed = ws_items_after_lock
        .iter()
        .any(|it| it.item_id == sub.item_id && it.status == TaskItemStatus::Failed);
    let non_sub_failed_after =
        has_blocking_non_subsession_failure(&ws_items_after_lock, &active_managed_ids_after);
    if ws_after_lock.status == WorkspaceStatus::Blocked
        && (non_sub_failed_after || !sub_item_failed)
    {
        return None;
    }
    let allow_blocked = ws_after_lock.status == WorkspaceStatus::Blocked
        && sub_item_failed
        && !non_sub_failed_after;

    let Ok((task, item, reused_idle)) = lease
        .ensure_session_turn_item_with_context(
            workspace_id,
            "main",
            &agent_profile,
            AcpPermissionMode::AutoInWorkspace,
            &prompt,
            None,
            None,
            &[],
            sys_ctx.as_deref(),
            None,
        )
        .await
    else {
        return None;
    };
    let created_new_item = !reused_idle
        && !ws_items_after_lock
            .iter()
            .any(|it| it.item_id == item.item_id);

    if let Ok(false) = lease
        .mark_managed_subsession_reviewing(workspace_id, &sub.subsession_id, &item.item_id)
        .await
    {
        if created_new_item {
            let _ = lease.delete_task_item(&item.item_id).await;
        }
        return None;
    }

    let wake_res = Box::pin(dispatch_prepared_main_turn_unlocked(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        workspace_id,
        &node_id,
        ep,
        &task,
        &item,
        reused_idle,
        &agent_profile,
        &prompt,
        sys_ctx.as_deref(),
        "sub-review",
        None,
        allow_blocked,
    ))
    .await;

    match wake_res {
        Ok(MainWakeOutcome::Dispatched(review_item_id)) => {
            lease.emit_workspace_subsessions_updated(workspace_id).await;
            Some(review_item_id)
        }
        Ok(MainWakeOutcome::Deferred(_)) | Err(_) => {
            if created_new_item {
                let _ = lease.delete_task_item(&item.item_id).await;
            }
            let _ = lease
                .mark_managed_subsession_pending_review(
                    workspace_id,
                    &sub.subsession_id,
                    &sub.item_id,
                    None,
                )
                .await;
            None
        }
    }
}

async fn draft_task_has_remaining_work(lease: &TaskFlowRepo, draft: &DraftEntry) -> bool {
    let Some(ref task_id) = draft.dispatched_task_id else {
        return false;
    };
    let Ok(items) = lease.list_task_items(task_id).await else {
        return false;
    };
    items
        .into_iter()
        .any(|it| !it.status.is_satisfied_dependency())
}

/// Handles post-`CONTROL_WORKSPACES_STATE_COMMIT` sub-session lifecycle transitions:
/// - Completes or fails `MAIN_RECLAIMING` drafts when `"main"`'s review turn finishes, then purges.
/// - Marks completed derived `WORK_TASK` `draft-*` drafts `PENDING_MAIN_RECLAIM` and triggers `"main"`.
/// - When an interactive `"main"` session goes `SessionIdle`, checks for waiting `PENDING_MAIN_RECLAIM`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_post_commit_subsession_lifecycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    inflight_reclaims: &WorkspaceReclaimLocks,
    dispatch_locks: &WorkspaceDispatchLocks,
    workspace_id: &str,
    trigger_item_id: &str,
    item_status: TaskItemStatus,
    structured_outcome: Option<&Value>,
    item_error: Option<&str>,
    reclaimed_main_review: bool,
    skip_managed_sub_auto_wake: bool,
) {
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };

    if let Ok(Some(sub)) = lease
        .find_managed_subsession_by_item_id(workspace_id, trigger_item_id)
        .await
        && matches!(
            item_status,
            TaskItemStatus::Completed | TaskItemStatus::Failed | TaskItemStatus::Skipped
        )
    {
        match sub.status {
            ManagedSubsessionStatus::Pending
            | ManagedSubsessionStatus::Running
            | ManagedSubsessionStatus::ReworkRequested
            | ManagedSubsessionStatus::Failed => {
                let promoted = lease
                    .promote_managed_subsession_to_pending_review(
                        workspace_id,
                        &sub.subsession_id,
                        trigger_item_id,
                        item_error,
                    )
                    .await
                    .unwrap_or(false);
                if promoted {
                    lease.emit_workspace_subsessions_updated(workspace_id).await;
                }
                Box::pin(trigger_main_review_for_managed_subsessions(
                    repo_handle,
                    git_handle,
                    transport,
                    control_advertise_url,
                    inflight_reclaims,
                    dispatch_locks,
                    workspace_id,
                ))
                .await;
            }
            ManagedSubsessionStatus::PendingMainReview => {
                Box::pin(trigger_main_review_for_managed_subsessions(
                    repo_handle,
                    git_handle,
                    transport,
                    control_advertise_url,
                    inflight_reclaims,
                    dispatch_locks,
                    workspace_id,
                ))
                .await;
            }
            ManagedSubsessionStatus::Reviewing
            | ManagedSubsessionStatus::Accepted
            | ManagedSubsessionStatus::Cancelled
            | ManagedSubsessionStatus::Destroyed => {}
        }
        return;
    }

    if matches!(
        item_status,
        TaskItemStatus::Failed | TaskItemStatus::Skipped
    ) {
        let _ = rollback_reviewing_managed_subsessions_for_review_item(
            &lease,
            workspace_id,
            trigger_item_id,
            item_error,
        )
        .await;
        return;
    }

    if !matches!(
        item_status,
        TaskItemStatus::Completed | TaskItemStatus::SessionIdle
    ) {
        return;
    }

    if !skip_managed_sub_auto_wake
        && !lease
            .list_pending_review_managed_subsessions(workspace_id)
            .await
            .unwrap_or_default()
            .is_empty()
    {
        Box::pin(trigger_main_review_for_managed_subsessions(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            inflight_reclaims,
            dispatch_locks,
            workspace_id,
        ))
        .await;
    }

    let mut should_reclaim = reclaimed_main_review;

    let was_explicitly_destroyed = structured_outcome
        .and_then(|v| v.get("status"))
        .and_then(Value::as_str)
        == Some("destroyed_session");
    if was_explicitly_destroyed
        && let Some(sk) = structured_outcome
            .and_then(|v| v.get("session_key"))
            .and_then(Value::as_str)
            .filter(|s| is_non_review_ephemeral_subsession_key(s))
    {
        let _ = lease
            .mark_draft_subsession_destroyed_by_session_key(workspace_id, sk)
            .await;
    }

    if !was_explicitly_destroyed
        && item_status == TaskItemStatus::Completed
        && let Ok(Some(draft)) = lease
            .find_dispatched_draft_by_item(workspace_id, trigger_item_id)
            .await
        && draft
            .dispatched_session_key
            .as_deref()
            .is_some_and(is_non_review_ephemeral_subsession_key)
        && !draft_task_has_remaining_work(&lease, &draft).await
        && matches!(
            lease
                .mark_draft_subsession_pending_reclaim(&draft.draft_id, trigger_item_id)
                .await,
            Ok(true)
        )
    {
        should_reclaim = true;
    }

    if !should_reclaim
        && lease
            .list_workspace_subsessions_for_reclaim(workspace_id)
            .await
            .is_ok_and(|list| !list.is_empty())
    {
        should_reclaim = true;
    }

    if !should_reclaim
        && lease
            .list_drafts_needing_subsession_destroy(workspace_id)
            .await
            .is_ok_and(|list| !list.is_empty())
    {
        should_reclaim = true;
    }

    if !should_reclaim
        && lease
            .list_workspace_active_subsession_drafts(workspace_id)
            .await
            .is_ok_and(|list| {
                list.iter().any(|d| {
                    d.subsession_reclaim_status == Some(SubsessionReclaimStatus::MainReclaiming)
                })
            })
    {
        should_reclaim = true;
    }

    if !should_reclaim
        && lease
            .list_workspace_managed_subsessions(workspace_id)
            .await
            .is_ok_and(|list| {
                list.iter().any(|s| {
                    matches!(
                        s.status,
                        ManagedSubsessionStatus::Accepted | ManagedSubsessionStatus::Cancelled
                    )
                })
            })
    {
        should_reclaim = true;
    }

    if should_reclaim {
        let _ = Box::pin(reclaim_workspace_subsessions_inner(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            inflight_reclaims,
            dispatch_locks,
            WorkspaceReclaimSubsessionsMsg {
                workspace_id: workspace_id.to_string(),
                draft_ids: None,
                include_idle_acp_sessions: false,
                sweep_legacy_closed: false,
                destroy_only: false,
                wait_if_inflight: true,
            },
        ))
        .await;
    }
}

/// Handles `CONTROL_WORKSPACES_REPORT` item status transitions (e.g. idle-reaped ACP `draft-*`
/// sessions or failed `main` review items reported outside `STATE_COMMIT`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_report_item_status_subsession_lifecycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    inflight_reclaims: &WorkspaceReclaimLocks,
    dispatch_locks: &WorkspaceDispatchLocks,
    workspace_id: &str,
    active_item_id: &str,
    item_status: TaskItemStatus,
    last_error: Option<&str>,
) {
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };

    if matches!(
        item_status,
        TaskItemStatus::Failed | TaskItemStatus::Skipped
    ) {
        if let Ok(Some(sub)) = lease
            .find_managed_subsession_by_item_id(workspace_id, active_item_id)
            .await
        {
            match sub.status {
                ManagedSubsessionStatus::Pending
                | ManagedSubsessionStatus::Running
                | ManagedSubsessionStatus::ReworkRequested
                | ManagedSubsessionStatus::Failed => {
                    let promoted = lease
                        .promote_managed_subsession_to_pending_review(
                            workspace_id,
                            &sub.subsession_id,
                            active_item_id,
                            last_error,
                        )
                        .await
                        .unwrap_or(false);
                    if promoted {
                        lease.emit_workspace_subsessions_updated(workspace_id).await;
                    }
                    Box::pin(trigger_main_review_for_managed_subsessions(
                        repo_handle,
                        git_handle,
                        transport,
                        control_advertise_url,
                        inflight_reclaims,
                        dispatch_locks,
                        workspace_id,
                    ))
                    .await;
                }
                ManagedSubsessionStatus::PendingMainReview => {
                    Box::pin(trigger_main_review_for_managed_subsessions(
                        repo_handle,
                        git_handle,
                        transport,
                        control_advertise_url,
                        inflight_reclaims,
                        dispatch_locks,
                        workspace_id,
                    ))
                    .await;
                }
                ManagedSubsessionStatus::Reviewing
                | ManagedSubsessionStatus::Accepted
                | ManagedSubsessionStatus::Cancelled
                | ManagedSubsessionStatus::Destroyed => {}
            }
            return;
        }
        let note = last_error
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("main review/reclaim turn failed or was skipped");
        let _ = lease
            .fail_main_subsession_reclaim(workspace_id, active_item_id, note)
            .await;
        let _ = rollback_reviewing_managed_subsessions_for_review_item(
            &lease,
            workspace_id,
            active_item_id,
            Some(note),
        )
        .await;
        return;
    }

    if item_status != TaskItemStatus::Completed {
        return;
    }

    let (summary, turn_id) = match lease.get_task_item(active_item_id).await {
        Ok(it) => (
            extract_outcome_preview(it.structured_outcome.as_ref()),
            extract_outcome_turn_id(it.structured_outcome.as_ref()),
        ),
        Err(_) => (None, None),
    };

    let mut should_reclaim = lease
        .complete_main_subsession_reclaim(
            workspace_id,
            active_item_id,
            turn_id.as_deref(),
            summary.as_deref(),
        )
        .await
        .is_ok_and(|list| !list.is_empty());
    let _ = rollback_reviewing_managed_subsessions_for_review_item(
        &lease,
        workspace_id,
        active_item_id,
        None,
    )
    .await;

    if !should_reclaim
        && lease
            .list_workspace_active_subsession_drafts(workspace_id)
            .await
            .is_ok_and(|list| {
                list.iter().any(|d| {
                    matches!(
                        d.subsession_reclaim_status,
                        Some(SubsessionReclaimStatus::Reclaimed)
                            | Some(SubsessionReclaimStatus::PendingMainReclaim)
                            | Some(SubsessionReclaimStatus::MainReclaiming)
                    )
                })
            })
    {
        should_reclaim = true;
    }

    if !should_reclaim
        && lease
            .list_workspace_managed_subsessions(workspace_id)
            .await
            .is_ok_and(|list| {
                list.iter().any(|s| {
                    matches!(
                        s.status,
                        ManagedSubsessionStatus::Accepted | ManagedSubsessionStatus::Cancelled
                    )
                })
            })
    {
        should_reclaim = true;
    }

    // Only promote `AcpTurn` drafts here (when idle-reaped by Agent); `WorkTask` drafts are
    // handled in `STATE_COMMIT` after `maybe_auto_review_and_followup_draft`.
    if let Ok(Some(draft)) = lease
        .find_dispatched_draft_by_item(workspace_id, active_item_id)
        .await
        && draft.dispatched_mode == Some(DraftDispatchMode::AcpTurn)
        && draft
            .dispatched_session_key
            .as_deref()
            .is_some_and(is_non_review_ephemeral_subsession_key)
        && matches!(
            lease
                .mark_draft_subsession_pending_reclaim(&draft.draft_id, active_item_id)
                .await,
            Ok(true)
        )
    {
        should_reclaim = true;
    }

    if should_reclaim {
        let _ = Box::pin(reclaim_workspace_subsessions_inner(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            inflight_reclaims,
            dispatch_locks,
            WorkspaceReclaimSubsessionsMsg {
                workspace_id: workspace_id.to_string(),
                draft_ids: None,
                include_idle_acp_sessions: false,
                sweep_legacy_closed: false,
                destroy_only: false,
                wait_if_inflight: true,
            },
        ))
        .await;
    }
}

fn sanitize_delivery_sha(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if (7..=40).contains(&trimmed.len()) && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(trimmed.to_ascii_lowercase())
    } else {
        None
    }
}

/// Computes automatic delivery commit binding metadata when an archived `$DATA` commit
/// advances beyond a `DISPATCHED` draft's baseline. Strictly preserves `DraftStatus::Dispatched`
/// and refuses to overwrite already-bound delivery metadata.
pub(crate) fn compute_auto_draft_delivery_mutation(
    ws: &taskflow_proto::Workspace,
    draft: &DraftEntry,
    item: &taskflow_proto::TaskItem,
    req_data_repo_commit_sha: Option<&str>,
    req_data_repos_snapshot: &[taskflow_proto::DataRepoAnchor],
    req_structured_outcome: Option<&Value>,
    p2_as_info: bool,
) -> Option<crate::messages::DeliveryStateMutation> {
    if draft.status != DraftStatus::Dispatched {
        return None;
    }
    let item_terminal = item.status == TaskItemStatus::Completed
        || (item.status == TaskItemStatus::SessionIdle && item.is_multiturn_acp());
    if !item_terminal {
        return None;
    }
    let has_bound_commit = draft
        .delivered_commit_sha
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    let has_bound_tag = draft
        .delivered_release_tag
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());
    if has_bound_commit || !draft.delivered_commits.is_empty() || has_bound_tag {
        return None;
    }
    if draft.last_review_status.as_deref() == Some("GAPS_FOUND") {
        return None;
    }
    if item.guard_runs.iter().any(|g| {
        g.enforcement == taskflow_proto::GuardEnforcementMode::Required
            && matches!(
                g.status,
                taskflow_proto::GuardRunStatus::Failed
                    | taskflow_proto::GuardRunStatus::TimedOut
                    | taskflow_proto::GuardRunStatus::Error
            )
    }) {
        return None;
    }
    if let Some(ref th) = item.turn_harvest {
        let ga = taskflow_proto::reconcile_harvest_goal_alignment(
            th.goal_alignment.as_deref(),
            th.review_verdict.as_deref(),
            th.severity_counts,
        );
        if matches!(ga.as_deref(), Some("BLOCKED" | "PARTIAL")) {
            return None;
        }
        if th
            .review_verdict
            .as_deref()
            .map(str::trim)
            .is_some_and(|v| {
                v.eq_ignore_ascii_case("BLOCKED") || v.eq_ignore_ascii_case("NEEDS_FIX")
            })
        {
            return None;
        }
        if th.severity_counts.is_some_and(|sc| sc.p0 > 0 || sc.p1 > 0) {
            return None;
        }
        let non_empty_open: Vec<String> = th
            .open_items
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !taskflow_proto::filter_harvest_open_items(
            non_empty_open,
            p2_as_info,
            ga.as_deref(),
            th.review_verdict.as_deref(),
            th.severity_counts,
        )
        .is_empty()
        {
            return None;
        }
    }
    let has_archive_warning = [req_structured_outcome, item.structured_outcome.as_ref()]
        .into_iter()
        .flatten()
        .any(|v| {
            v.get("data_repo_archive_warning")
                .and_then(Value::as_str)
                .map(str::trim)
                .is_some_and(|s| !s.is_empty())
        });
    if has_archive_warning {
        return None;
    }
    let dirty_source = [req_structured_outcome, item.structured_outcome.as_ref()]
        .into_iter()
        .flatten()
        .find(|v| {
            v.get("data_repo_dirty_repos").is_some() || v.get("data_repo_dirty_count").is_some()
        });
    let pds = ws.process_data_store.as_ref().filter(|p| p.enabled)?;

    if pds.is_multi_repo() {
        let effective_repos = pds.effective_repos();
        let writable_repos: HashMap<String, String> = effective_repos
            .iter()
            .filter(|r| r.sync_policy != taskflow_proto::DataRepoSyncPolicy::ReadOnlyPull)
            .map(|r| (r.repo_id.trim().to_ascii_lowercase(), r.repo_id.clone()))
            .collect();
        if writable_repos.is_empty() {
            return None;
        }
        if let Some(ds) = dirty_source {
            if let Some(dirty_map) = ds.get("data_repo_dirty_repos").and_then(Value::as_object) {
                let writable_dirty = dirty_map.iter().any(|(rid, val)| {
                    writable_repos.contains_key(&rid.trim().to_ascii_lowercase())
                        && val.as_u64().unwrap_or(0) > 0
                });
                if writable_dirty {
                    return None;
                }
            } else if ds
                .get("data_repo_dirty_count")
                .and_then(Value::as_u64)
                .is_some_and(|c| c > 0)
            {
                return None;
            }
        }
        let mut observed_heads: HashMap<String, String> = HashMap::new();
        let mut record_head = |rid: &str, sha_opt: Option<&str>| {
            let key = rid.trim().to_ascii_lowercase();
            let Some(canonical_rid) = writable_repos.get(&key) else {
                return;
            };
            if observed_heads.contains_key(canonical_rid) {
                return;
            }
            if let Some(clean_sha) = sanitize_delivery_sha(sha_opt) {
                observed_heads.insert(canonical_rid.clone(), clean_sha);
            }
        };
        for anchor in req_data_repos_snapshot {
            record_head(&anchor.repo_id, anchor.head_sha.as_deref());
        }
        for outcome in [req_structured_outcome, item.structured_outcome.as_ref()]
            .into_iter()
            .flatten()
        {
            if let Some(arr) = outcome.get("data_repos_snapshot").and_then(Value::as_array) {
                for entry in arr {
                    let rid = entry.get("repo_id").and_then(Value::as_str).unwrap_or("");
                    let sha = entry.get("head_sha").and_then(Value::as_str);
                    record_head(rid, sha);
                }
            }
        }
        for outcome in [req_structured_outcome, item.structured_outcome.as_ref()]
            .into_iter()
            .flatten()
        {
            if let Some(obj) = outcome.get("data_repo_heads").and_then(Value::as_object) {
                for (rid, val) in obj {
                    record_head(rid, val.as_str());
                }
            }
        }

        let mut advanced_commits: BTreeMap<String, String> = BTreeMap::new();
        for (canonical_rid, cur_sha) in observed_heads {
            let Some(base_sha) = draft
                .dispatched_data_repo_heads
                .iter()
                .find(|(k, _)| k.trim().eq_ignore_ascii_case(&canonical_rid))
                .and_then(|(_, v)| sanitize_delivery_sha(Some(v.as_str())))
            else {
                continue;
            };
            if !crate::control_http::same_git_commit_sha(&base_sha, &cur_sha) {
                advanced_commits.insert(canonical_rid, cur_sha);
            }
        }
        if advanced_commits.is_empty() {
            return None;
        }
        let primary_id = effective_repos
            .iter()
            .find(|r| r.role == taskflow_proto::DataRepoRole::Primary)
            .or_else(|| effective_repos.first())
            .map(|r| r.repo_id.as_str());
        let primary_sha = primary_id
            .and_then(|pid| {
                advanced_commits
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(pid))
                    .map(|(_, v)| v.clone())
            })
            .or_else(|| advanced_commits.values().next().cloned());
        return Some(crate::messages::DeliveryStateMutation {
            commit_sha: primary_sha,
            commit_shas: advanced_commits,
            release_tag: None,
            note: Some("自动归档提交绑定（保持 DISPATCHED 待人工终验）".into()),
            only_if_unbound: true,
            expected_item_id: Some(item.item_id.clone()),
            expected_followup_count: Some(draft.followup_count),
            expected_reopen_count: Some(draft.reopen_count),
        });
    }

    if pds.sync_policy == taskflow_proto::DataRepoSyncPolicy::ReadOnlyPull {
        return None;
    }
    if dirty_source
        .and_then(|ds| ds.get("data_repo_dirty_count"))
        .and_then(Value::as_u64)
        .is_some_and(|c| c > 0)
    {
        return None;
    }
    let base_sha = sanitize_delivery_sha(draft.dispatched_data_repo_head_sha.as_deref())?;
    let cur_sha = sanitize_delivery_sha(req_data_repo_commit_sha)
        .or_else(|| {
            sanitize_delivery_sha(
                req_structured_outcome
                    .and_then(|v| v.get("data_repo_head_sha"))
                    .and_then(Value::as_str),
            )
        })
        .or_else(|| {
            sanitize_delivery_sha(
                item.structured_outcome
                    .as_ref()
                    .and_then(|v| v.get("data_repo_head_sha"))
                    .and_then(Value::as_str),
            )
        })?;
    if crate::control_http::same_git_commit_sha(&base_sha, &cur_sha) {
        return None;
    }
    Some(crate::messages::DeliveryStateMutation {
        commit_sha: Some(cur_sha),
        commit_shas: BTreeMap::new(),
        release_tag: None,
        note: Some("自动归档提交绑定（保持 DISPATCHED 待人工终验）".into()),
        only_if_unbound: true,
        expected_item_id: Some(item.item_id.clone()),
        expected_followup_count: Some(draft.followup_count),
        expected_reopen_count: Some(draft.reopen_count),
    })
}

pub(crate) async fn collect_auto_draft_delivery_bindings_with_repo(
    lease: &TaskFlowRepo,
    workspace_id: &str,
    trigger_item_id: &str,
    reclaimed_main_review: bool,
    req_data_repo_commit_sha: Option<&str>,
    req_data_repos_snapshot: &[taskflow_proto::DataRepoAnchor],
    req_structured_outcome: Option<&Value>,
) -> Vec<(String, crate::messages::DeliveryStateMutation)> {
    let Ok(ws) = lease.get_workspace(workspace_id).await else {
        return Vec::new();
    };
    let Ok(item) = lease.get_task_item(trigger_item_id).await else {
        return Vec::new();
    };
    let p2_as_info = lease
        .compile_effective_governance_policy(workspace_id)
        .await
        .ok()
        .flatten()
        .is_some_and(|p| p.review_policy.p2_as_info);
    let drafts = lease
        .list_workspace_drafts_for_delivery_sync(workspace_id, None)
        .await
        .unwrap_or_default();
    let mut bindings = Vec::new();
    for d in drafts {
        if d.status != DraftStatus::Dispatched {
            continue;
        }
        if d.dispatched_item_id.as_deref() != Some(trigger_item_id) {
            continue;
        }
        if d.dispatched_mode != Some(DraftDispatchMode::AcpTurn)
            && draft_task_has_remaining_work(lease, &d).await
        {
            continue;
        }
        if d.dispatched_mode == Some(DraftDispatchMode::AcpTurn) {
            let is_ephemeral = d.subsession_reclaim_status.is_some()
                || d.dispatched_session_key
                    .as_deref()
                    .is_some_and(is_non_review_ephemeral_subsession_key);
            if !is_ephemeral {
                if reclaimed_main_review {
                    continue;
                }
                let did_low = d.draft_id.trim().to_ascii_lowercase();
                let in_scope = item
                    .turn_harvest
                    .as_ref()
                    .and_then(|th| th.scope.as_deref())
                    .is_some_and(|sc| sc.to_ascii_lowercase().contains(&did_low));
                if !in_scope {
                    continue;
                }
            }
        }
        if let Some(mutation) = compute_auto_draft_delivery_mutation(
            &ws,
            &d,
            &item,
            req_data_repo_commit_sha,
            req_data_repos_snapshot,
            req_structured_outcome,
            p2_as_info,
        ) {
            bindings.push((d.draft_id, mutation));
        }
    }
    bindings
}

pub(crate) async fn apply_auto_draft_delivery_bindings_in_db(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    workspace_id: &str,
    trigger_item_id: &str,
    reclaimed_main_review: bool,
    req_data_repo_commit_sha: Option<&str>,
    req_data_repos_snapshot: &[taskflow_proto::DataRepoAnchor],
    req_structured_outcome: Option<&Value>,
) -> Vec<String> {
    let Ok(lease) = repo_handle.acquire() else {
        return Vec::new();
    };
    apply_auto_draft_delivery_bindings_in_db_with_repo(
        &lease,
        workspace_id,
        trigger_item_id,
        reclaimed_main_review,
        req_data_repo_commit_sha,
        req_data_repos_snapshot,
        req_structured_outcome,
    )
    .await
}

pub(crate) async fn apply_auto_draft_delivery_bindings_in_db_with_repo(
    lease: &TaskFlowRepo,
    workspace_id: &str,
    trigger_item_id: &str,
    reclaimed_main_review: bool,
    req_data_repo_commit_sha: Option<&str>,
    req_data_repos_snapshot: &[taskflow_proto::DataRepoAnchor],
    req_structured_outcome: Option<&Value>,
) -> Vec<String> {
    let bindings = collect_auto_draft_delivery_bindings_with_repo(
        lease,
        workspace_id,
        trigger_item_id,
        reclaimed_main_review,
        req_data_repo_commit_sha,
        req_data_repos_snapshot,
        req_structured_outcome,
    )
    .await;
    if bindings.is_empty() {
        return Vec::new();
    }
    let _dispatch_guard = lease.acquire_workspace_dispatch_lock(workspace_id).await;
    let mut updated_ids = Vec::new();
    for (draft_id, mutation) in bindings {
        let cas_guard = taskflow_storage::DeliveryStateCasGuard {
            only_if_unbound: mutation.only_if_unbound,
            expected_item_id: mutation.expected_item_id.clone(),
            expected_followup_count: mutation.expected_followup_count,
            expected_reopen_count: mutation.expected_reopen_count,
        };
        if let Ok(rows) = lease
            .record_drafts_delivery_state_with_cas(
                workspace_id,
                std::slice::from_ref(&draft_id),
                mutation.commit_sha.as_deref(),
                (!mutation.commit_shas.is_empty()).then_some(&mutation.commit_shas),
                mutation.release_tag.as_deref(),
                mutation.note.as_deref(),
                Some(&cas_guard),
            )
            .await
        {
            updated_ids.extend(rows.into_iter().map(|d| d.draft_id));
        }
    }
    updated_ids
}

#[cfg(test)]
mod tests {
    use super::compute_auto_draft_delivery_mutation;
    use serde_json::json;
    use std::collections::BTreeMap;
    use taskflow_proto::{
        DataRepoAnchor, DataRepoConfig, DataRepoRole, DataRepoSyncPolicy, DataStoreLayoutMode,
        DraftDispatchMode, DraftEntry, DraftSource, DraftStatus, DraftTriageStatus,
        ExecutionDriverMode, GitRepoSource, InteractionTimeoutPolicy, ProcessDataStoreConfig,
        TaskItem, TaskItemStatus, TaskPriority, TurnHarvestRecord, Workspace,
        WorkspaceRetentionPolicy, WorkspaceStatus,
    };

    fn mk_ws(pds: Option<ProcessDataStoreConfig>) -> Workspace {
        Workspace {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: "WS-TEST".into(),
            name: "test".into(),
            work_dir: "WS-TEST".into(),
            owner_group: "core".into(),
            common_goal: String::new(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 128,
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
            process_data_store: pds,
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
            default_acp_model: None,
            default_acp_thought_level: None,
            active_task_id: None,
            active_item_id: None,
            pending_interaction: None,
            last_error: None,
            runtime_seq: 0,
            metadata_version: 1,
            context_manifest: None,
            governance_policy_revision: 1,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            activating: false,
            pending_transition: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            version: 1,
            created_at: "2026-12-17T00:00:00Z".into(),
            updated_at: "2026-12-17T00:00:00Z".into(),
            last_reviewed_commits: Default::default(),
            auto_review_override: None,
        }
    }

    fn mk_draft() -> DraftEntry {
        DraftEntry {
            draft_id: "DRF-TEST-1".into(),
            raw_content: "test".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            status: DraftStatus::Dispatched,
            title: None,
            organized_summary: None,
            action_items: vec![],
            action_items_done: vec![],
            domain: None,
            kind: None,
            tags: vec![],
            priority: None,
            user_locked_fields: vec![],
            triage_status: DraftTriageStatus::Done,
            triage_provider: None,
            triage_error: None,
            triaged_at: None,
            matched_workspace_id: Some("WS-TEST".into()),
            match_confidence: None,
            match_reason: None,
            match_candidates: vec![],
            suggested_dispatch_mode: None,
            matched_catalog_rev: 1,
            match_stale: false,
            merged_from_ids: vec![],
            merged_into_draft_id: None,
            dispatched_mode: Some(DraftDispatchMode::WorkTask),
            dispatched_workspace_id: Some("WS-TEST".into()),
            dispatched_task_id: Some("TSK-1".into()),
            dispatched_item_id: Some("ITM-1".into()),
            dispatched_session_key: Some("main".into()),
            dispatched_commit_sha: None,
            dispatched_data_repo_head_sha: Some("aaaa1111".into()),
            dispatched_data_repo_heads: BTreeMap::new(),
            dispatched_at: None,
            dispatch_history: vec![],
            completed_at: None,
            completed_by: None,
            resolution_summary: None,
            reopen_count: 0,
            followup_count: 0,
            last_review_status: None,
            last_review_note: None,
            last_reviewed_at: None,
            subsession_reclaim_status: None,
            subsession_reclaimed_at: None,
            subsession_destroyed_at: None,
            main_review_item_id: None,
            main_review_turn_id: None,
            main_review_summary: None,
            delivered_commit_sha: None,
            delivered_commits: BTreeMap::new(),
            delivered_release_tag: None,
            delivery_md_pending: false,
            delivery_sync_note: None,
            execution: None,
            submit_notice: None,
            origin: None,
            attachments: vec![],
            created_at: "2026-12-17T00:00:00Z".into(),
            updated_at: "2026-12-17T00:00:00Z".into(),
        }
    }

    fn mk_item() -> TaskItem {
        TaskItem {
            item_id: "ITM-1".into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-TEST".into(),
            step_index: 1,
            depends_on: vec![],
            name: "test item".into(),
            exec_type: "ACP_AGENT".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: None,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: false,
            status: TaskItemStatus::Completed,
            progress_pct: 100,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-17T00:00:00Z".into(),
            completed_at: None,
        }
    }

    #[test]
    fn compute_auto_draft_delivery_mutation_covers_single_and_multi_repo_guards() {
        let ws_single = mk_ws(Some(ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            ..Default::default()
        }));
        let draft = mk_draft();
        let item = mk_item();

        // 1. Single-root advance produces only_if_unbound mutation with primary SHA
        let m1 = compute_auto_draft_delivery_mutation(
            &ws_single,
            &draft,
            &item,
            Some("bbbb2222"),
            &[],
            None,
            false,
        )
        .expect("single-root SHA advance must bind");
        assert_eq!(m1.commit_sha.as_deref(), Some("bbbb2222"));
        assert!(m1.commit_shas.is_empty());
        assert!(m1.release_tag.is_none());
        assert!(m1.only_if_unbound);

        // 2. Unchanged SHA (case-insensitive) -> None
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &item,
                Some("AAAA1111"),
                &[],
                None,
                false,
            )
            .is_none()
        );

        // 3. Already bound commit or release_tag -> None
        let mut bound_draft = draft.clone();
        bound_draft.delivered_commit_sha = Some("cccc3333".into());
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &bound_draft,
                &item,
                Some("bbbb2222"),
                &[],
                None,
                false,
            )
            .is_none()
        );

        // 4. COMPLETED draft or GAPS_FOUND or BLOCKED -> None
        let mut completed_draft = draft.clone();
        completed_draft.status = DraftStatus::Completed;
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &completed_draft,
                &item,
                Some("bbbb2222"),
                &[],
                None,
                false,
            )
            .is_none()
        );
        let mut gaps_draft = draft.clone();
        gaps_draft.last_review_status = Some("GAPS_FOUND".into());
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &gaps_draft,
                &item,
                Some("bbbb2222"),
                &[],
                None,
                false,
            )
            .is_none()
        );
        let mut blocked_item = item.clone();
        blocked_item.turn_harvest = Some(TurnHarvestRecord {
            goal_alignment: Some("BLOCKED".into()),
            ..Default::default()
        });
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &blocked_item,
                Some("bbbb2222"),
                &[],
                None,
                false,
            )
            .is_none()
        );

        // 5. Single-root READ_ONLY_PULL -> None
        let ws_ro = mk_ws(Some(ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
            ..Default::default()
        }));
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_ro,
                &draft,
                &item,
                Some("bbbb2222"),
                &[],
                None,
                false,
            )
            .is_none()
        );

        // 6. Multi-repo excludes READ_ONLY_PULL and binds advanced writable repos only
        let ws_multi = mk_ws(Some(ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "app-main".into(),
                    mount_path: "app-main".into(),
                    role: DataRepoRole::Primary,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "svc-b".into(),
                    mount_path: "services/svc-b".into(),
                    role: DataRepoRole::Component,
                    sync_policy: DataRepoSyncPolicy::ManualPushOnly,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "ro-dep".into(),
                    mount_path: "deps/ro".into(),
                    role: DataRepoRole::Dependency,
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }));
        let mut multi_draft = mk_draft();
        multi_draft.dispatched_data_repo_head_sha = None;
        multi_draft.dispatched_data_repo_heads = BTreeMap::from([
            ("app-main".into(), "1111aaaa".into()),
            ("svc-b".into(), "2222bbbb".into()),
            ("ro-dep".into(), "3333cccc".into()),
        ]);
        let anchors = vec![
            DataRepoAnchor {
                repo_id: "app-main".into(),
                mount_path: "app-main".into(),
                git_repo_url: String::new(),
                branch: "master".into(),
                head_sha: Some("1111aaaa".into()),
            },
            DataRepoAnchor {
                repo_id: "svc-b".into(),
                mount_path: "services/svc-b".into(),
                git_repo_url: String::new(),
                branch: "master".into(),
                head_sha: Some("9999ffff".into()),
            },
            DataRepoAnchor {
                repo_id: "ro-dep".into(),
                mount_path: "deps/ro".into(),
                git_repo_url: String::new(),
                branch: "master".into(),
                head_sha: Some("8888eeee".into()),
            },
        ];
        let outcome = json!({"data_repo_heads": {"ro-dep": "8888eeee", "svc-b": "9999ffff"}});
        let m_multi = compute_auto_draft_delivery_mutation(
            &ws_multi,
            &multi_draft,
            &item,
            None,
            &anchors,
            Some(&outcome),
            false,
        )
        .expect("multi-repo writable advance must bind");
        assert_eq!(m_multi.commit_sha.as_deref(), Some("9999ffff"));
        assert_eq!(
            m_multi.commit_shas,
            BTreeMap::from([("svc-b".into(), "9999ffff".into())])
        );
        assert!(!m_multi.commit_shas.contains_key("ro-dep"));
        assert!(!m_multi.commit_shas.contains_key("app-main"));
        assert!(m_multi.only_if_unbound);
    }

    #[test]
    fn compute_auto_draft_delivery_mutation_enforces_dirty_guard_and_harvest_gates() {
        let ws_single = mk_ws(Some(ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            sync_policy: DataRepoSyncPolicy::ManualPushOnly,
            ..Default::default()
        }));
        let draft = mk_draft();
        let base_item = mk_item();

        // 1. Clean ManualPushOnly commit binds with CAS fields and lowercase SHA
        let clean_outcome = json!({
            "data_repo_head_sha": "BBBB2222",
            "data_repo_dirty_count": 0
        });
        let bound = compute_auto_draft_delivery_mutation(
            &ws_single,
            &draft,
            &base_item,
            None,
            &[],
            Some(&clean_outcome),
            false,
        )
        .expect("clean ManualPushOnly commit must auto-bind");
        assert_eq!(bound.commit_sha.as_deref(), Some("bbbb2222"));
        assert_eq!(bound.expected_item_id.as_deref(), Some("ITM-1"));
        assert_eq!(bound.expected_followup_count, Some(0));
        assert_eq!(bound.expected_reopen_count, Some(0));

        // 2. Dirty single-root or archive_warning must block auto-bind
        let dirty_outcome = json!({
            "data_repo_head_sha": "bbbb2222",
            "data_repo_dirty_count": 2
        });
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &base_item,
                Some("bbbb2222"),
                &[],
                Some(&dirty_outcome),
                false,
            )
            .is_none()
        );
        let warn_outcome = json!({
            "data_repo_head_sha": "bbbb2222",
            "data_repo_dirty_count": 0,
            "data_repo_archive_warning": "push rejected"
        });
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &base_item,
                Some("bbbb2222"),
                &[],
                Some(&warn_outcome),
                false,
            )
            .is_none()
        );

        // 3. Running item, REQUIRED guard fail, PARTIAL, NEEDS_FIX, p0/p1, blocking open_items all block
        let mut running_item = base_item.clone();
        running_item.status = TaskItemStatus::Running;
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &running_item,
                Some("bbbb2222"),
                &[],
                Some(&clean_outcome),
                false,
            )
            .is_none()
        );
        let mut guard_fail_item = base_item.clone();
        guard_fail_item.guard_runs = vec![taskflow_proto::GuardRunEvidence {
            rule_id: "rust-clippy".into(),
            rule_name: "clippy".into(),
            source_profile_slug: "rust".into(),
            enforcement: taskflow_proto::GuardEnforcementMode::Required,
            status: taskflow_proto::GuardRunStatus::Failed,
            exit_code: Some(1),
            duration_ms: 10,
            matched_files: vec![],
            repo_id: None,
            output_tail_redacted: String::new(),
            executed_at: String::new(),
            rule_fingerprint: None,
            skip_reason: None,
        }];
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &guard_fail_item,
                Some("bbbb2222"),
                &[],
                Some(&clean_outcome),
                false,
            )
            .is_none()
        );
        let mut partial_item = base_item.clone();
        partial_item.turn_harvest = Some(TurnHarvestRecord {
            goal_alignment: Some("PARTIAL".into()),
            ..Default::default()
        });
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &partial_item,
                Some("bbbb2222"),
                &[],
                Some(&clean_outcome),
                false,
            )
            .is_none()
        );
        let mut needs_fix_item = base_item.clone();
        needs_fix_item.turn_harvest = Some(TurnHarvestRecord {
            goal_alignment: Some("PASS".into()),
            review_verdict: Some("NEEDS_FIX".into()),
            ..Default::default()
        });
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &needs_fix_item,
                Some("bbbb2222"),
                &[],
                Some(&clean_outcome),
                false,
            )
            .is_none()
        );
        let mut p1_item = base_item.clone();
        p1_item.turn_harvest = Some(TurnHarvestRecord {
            goal_alignment: Some("PASS".into()),
            severity_counts: Some(taskflow_proto::ReviewSeverityCounts {
                p0: 0,
                p1: 1,
                p2: 0,
            }),
            ..Default::default()
        });
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &p1_item,
                Some("bbbb2222"),
                &[],
                Some(&clean_outcome),
                false,
            )
            .is_none()
        );
        let mut p2_open_item = base_item.clone();
        p2_open_item.turn_harvest = Some(TurnHarvestRecord {
            goal_alignment: Some("PASS".into()),
            open_items: vec!["[P2] minor polish".into()],
            ..Default::default()
        });
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &p2_open_item,
                Some("bbbb2222"),
                &[],
                Some(&clean_outcome),
                false,
            )
            .is_none()
        );
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &draft,
                &p2_open_item,
                Some("bbbb2222"),
                &[],
                Some(&clean_outcome),
                true,
            )
            .is_some(),
            "P2 open_items must not block when p2_as_info=true"
        );

        // 4. Short prefix matching 40-char baseline must NOT count as advance
        let mut full_base_draft = draft.clone();
        full_base_draft.dispatched_data_repo_head_sha =
            Some("abcdef1234567890abcdef1234567890abcdef12".into());
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_single,
                &full_base_draft,
                &base_item,
                Some("abcdef1"),
                &[],
                None,
                false,
            )
            .is_none()
        );

        // 5. Multi-repo ignores ReadOnlyPull dirty count while blocking dirty writable repo
        let ws_multi = mk_ws(Some(ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "app-main".into(),
                    mount_path: "app-main".into(),
                    role: DataRepoRole::Primary,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "ro-dep".into(),
                    mount_path: "deps/ro".into(),
                    role: DataRepoRole::Dependency,
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }));
        let mut multi_draft = mk_draft();
        multi_draft.dispatched_data_repo_head_sha = None;
        multi_draft.dispatched_data_repo_heads =
            BTreeMap::from([("app-main".into(), "1111aaaa".into())]);
        let anchors = vec![DataRepoAnchor {
            repo_id: "app-main".into(),
            mount_path: "app-main".into(),
            git_repo_url: String::new(),
            branch: "master".into(),
            head_sha: Some("2222bbbb".into()),
        }];
        let ro_only_dirty = json!({
            "data_repo_dirty_count": 3,
            "data_repo_dirty_repos": {"app-main": 0, "ro-dep": 3}
        });
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_multi,
                &multi_draft,
                &base_item,
                None,
                &anchors,
                Some(&ro_only_dirty),
                false,
            )
            .is_some(),
            "dirty ReadOnlyPull repo must not block clean writable auto-bind"
        );
        let writable_dirty = json!({
            "data_repo_dirty_count": 1,
            "data_repo_dirty_repos": {"app-main": 1, "ro-dep": 0}
        });
        assert!(
            compute_auto_draft_delivery_mutation(
                &ws_multi,
                &multi_draft,
                &base_item,
                None,
                &anchors,
                Some(&writable_dirty),
                false,
            )
            .is_none(),
            "dirty writable repo must block auto-bind"
        );

        // 6. reclaimed_session is recognized as a lifecycle close outcome
        assert!(super::is_session_lifecycle_close_outcome(Some(&json!({
            "status": "reclaimed_session"
        }))));
    }

    #[tokio::test]
    async fn collect_and_apply_auto_draft_delivery_bindings_enforce_isolation_and_cas() {
        let repo = taskflow_storage::TaskFlowRepo::connect("sqlite::memory:")
            .await
            .unwrap();
        repo.upsert_node(taskflow_proto::CreateNodeRequest {
            node_id: Some("node-autobind-1".into()),
            name: "AutoBind Node".into(),
            endpoint: "sim://node-autobind-1".into(),
            zone: "AZ-1".into(),
            capability_tags: vec!["acp:agy".into()],
            max_slots: 4,
            disk_total_mb: 10000,
            disk_used_mb: 100,
            host_info: None,
        })
        .await
        .unwrap();
        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            git_repo_url: "https://example.invalid/data.git".into(),
            work_branch: Some("master".into()),
            ..Default::default()
        };
        let (ws, _) = repo
            .create_workspace(
                taskflow_proto::CreateWorkspaceRequest {
                    workspace_id: None,
                    name: "AutoBind Isolation".into(),
                    owner_group: "dev".into(),
                    common_goal: "verify isolation".into(),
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
                    assigned_node_id: None,
                    work_dir: None,
                    seed_files: vec![],
                    process_data_store: Some(pds),
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap();
        let ord = repo
            .create_migration_order(
                &ws.workspace_id,
                &taskflow_proto::MigrateWorkspaceRequest {
                    target_node_id: Some("node-autobind-1".into()),
                    mode: taskflow_proto::MigrationMode::LiveCheckpoint,
                    operator: "test".into(),
                    reason: "bind".into(),
                    force_takeover: false,
                },
            )
            .await
            .unwrap();
        let (ws, _) = repo
            .atomic_handover_epoch(
                &ws.workspace_id,
                &ord.order_id,
                Some("node-autobind-1"),
                WorkspaceStatus::Idle,
            )
            .await
            .unwrap();
        let tok = ws.instance_token.clone().unwrap();

        #[allow(clippy::too_many_arguments)]
        async fn commit_item(
            repo: &taskflow_storage::TaskFlowRepo,
            ws_id: &str,
            epoch: i64,
            tok: &str,
            rev: i64,
            seq: u64,
            tid: &str,
            iid: &str,
            status: TaskItemStatus,
            outcome: serde_json::Value,
        ) {
            repo.commit_authoritative_state(
                ws_id,
                taskflow_proto::CommitWorkspaceStateRequest {
                    epoch,
                    context_revision: rev,
                    instance_token: tok.to_string(),
                    git_branch: "ws/autobind/epoch-1".into(),
                    git_commit_sha: format!("{rev:040x}"),
                    context_digest_sha256: format!("{rev:064x}"),
                    trigger_task_id: Some(tid.to_string()),
                    trigger_item_id: Some(iid.to_string()),
                    active_item_cursor: Default::default(),
                    purged_ephemeral_count: 0,
                    purged_ephemeral_paths: vec![],
                    committed_by_node: Some("node-autobind-1".into()),
                    commit_reason: if status == TaskItemStatus::SessionIdle {
                        taskflow_proto::CommitReason::IdleSuspend
                    } else {
                        taskflow_proto::CommitReason::TaskOutcome
                    },
                    item_status: Some(status),
                    item_progress_pct: Some(100),
                    structured_outcome: Some(outcome),
                    guard_runs: vec![],
                    item_error: None,
                    data_repo_branch: None,
                    data_repo_commit_sha: None,
                    data_repos_snapshot: vec![],
                    runtime_seq: seq,
                    item_status_already_reported: false,
                    turn_changed_files: vec![],
                    data_repo_dirty_count: None,
                    data_repos_state: Vec::new(),
                    turn_telemetry: None,
                    diagnostic_snapshot: None,
                    data_repo_export_snapshots: Vec::new(),
                },
            )
            .await
            .unwrap();
        }

        // Case 1: Multi-step WorkTask blocks auto-bind until remaining steps finish & requires exact dispatched_item_id.
        let wt = repo
            .create_work_task(
                &ws.workspace_id,
                taskflow_proto::CreateWorkTaskRequest {
                    task_id: Some("TSK-WT-AUTO".into()),
                    seq_order: None,
                    name: "Multi-step WT".into(),
                    goal_description: "test".into(),
                    priority: taskflow_proto::TaskPriority::P2,
                    task_params: json!({}),
                },
            )
            .await
            .unwrap();
        let it1 = repo
            .create_task_item(
                &ws.workspace_id,
                &wt.task_id,
                taskflow_proto::CreateTaskItemRequest {
                    item_id: Some("ITM-WT-1".into()),
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "step1".into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: Some(json!({"prompt": "step 1"})),
                    exec_command: String::new(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let it2 = repo
            .create_task_item(
                &ws.workspace_id,
                &wt.task_id,
                taskflow_proto::CreateTaskItemRequest {
                    item_id: Some("ITM-WT-2".into()),
                    step_index: Some(2),
                    depends_on: vec![it1.item_id.clone()],
                    name: "step2".into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: Some(json!({"prompt": "step 2"})),
                    exec_command: String::new(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let d_wt = repo
            .create_draft(taskflow_storage::CreateDraftRecord {
                raw_content: "wt draft".into(),
                source: taskflow_proto::DraftSource::WebQuick,
                ..Default::default()
            })
            .await
            .unwrap();
        repo.mark_draft_dispatched(taskflow_storage::DraftDispatchRecord {
            draft_id: d_wt.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::WorkTask,
            workspace_id: ws.workspace_id.clone(),
            task_id: Some(wt.task_id.clone()),
            item_id: Some(it1.item_id.clone()),
            session_key: None,
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
        repo.backfill_draft_dispatched_data_sha_if_missing(
            &ws.workspace_id,
            &it1.item_id,
            "1111aaaa",
        )
        .await
        .unwrap();
        commit_item(
            &repo,
            &ws.workspace_id,
            ws.current_epoch,
            &tok,
            1,
            1,
            &wt.task_id,
            &it1.item_id,
            TaskItemStatus::Completed,
            json!({"ok": true}),
        )
        .await;
        assert!(
            super::collect_auto_draft_delivery_bindings_with_repo(
                &repo,
                &ws.workspace_id,
                &it1.item_id,
                false,
                Some("2222bbbb"),
                &[],
                None,
            )
            .await
            .is_empty(),
            "WorkTask with remaining Pending step2 must not auto-bind on step1 completion"
        );
        commit_item(
            &repo,
            &ws.workspace_id,
            ws.current_epoch,
            &tok,
            2,
            2,
            &wt.task_id,
            &it2.item_id,
            TaskItemStatus::Completed,
            json!({"ok": true}),
        )
        .await;
        assert!(
            super::collect_auto_draft_delivery_bindings_with_repo(
                &repo,
                &ws.workspace_id,
                &it2.item_id,
                false,
                Some("2222bbbb"),
                &[],
                None,
            )
            .await
            .is_empty(),
            "item2 that is not draft.dispatched_item_id must not bind via task_id fallback"
        );
        let bound_wt = super::apply_auto_draft_delivery_bindings_in_db_with_repo(
            &repo,
            &ws.workspace_id,
            &it1.item_id,
            false,
            Some("2222bbbb"),
            &[],
            None,
        )
        .await;
        assert_eq!(bound_wt, vec![d_wt.draft_id.clone()]);

        // Case 2: Shared main AcpTurn requires !reclaimed_main_review and draft_id in harvest.scope.
        let wt_main = repo
            .create_work_task(
                &ws.workspace_id,
                taskflow_proto::CreateWorkTaskRequest {
                    task_id: Some("TSK-MAIN-AUTO".into()),
                    seq_order: None,
                    name: "Main ACP".into(),
                    goal_description: "test".into(),
                    priority: taskflow_proto::TaskPriority::P2,
                    task_params: json!({}),
                },
            )
            .await
            .unwrap();
        let it_main = repo
            .create_task_item(
                &ws.workspace_id,
                &wt_main.task_id,
                taskflow_proto::CreateTaskItemRequest {
                    item_id: Some("ITM-MAIN-1".into()),
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "main turn".into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: Some(
                        json!({"session_key": "main", "session_mode": "MULTI_TURN", "prompt": "main turn"}),
                    ),
                    exec_command: String::new(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let d_main = repo
            .create_draft(taskflow_storage::CreateDraftRecord {
                raw_content: "main acp draft".into(),
                source: taskflow_proto::DraftSource::WebQuick,
                ..Default::default()
            })
            .await
            .unwrap();
        repo.mark_draft_dispatched(taskflow_storage::DraftDispatchRecord {
            draft_id: d_main.draft_id.clone(),
            dispatched_mode: DraftDispatchMode::AcpTurn,
            workspace_id: ws.workspace_id.clone(),
            task_id: Some(wt_main.task_id.clone()),
            item_id: Some(it_main.item_id.clone()),
            session_key: Some("main".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();
        repo.backfill_draft_dispatched_data_sha_if_missing(
            &ws.workspace_id,
            &it_main.item_id,
            "1111aaaa",
        )
        .await
        .unwrap();
        commit_item(
            &repo,
            &ws.workspace_id,
            ws.current_epoch,
            &tok,
            3,
            3,
            &wt_main.task_id,
            &it_main.item_id,
            TaskItemStatus::SessionIdle,
            json!({
                "turn_harvest": {
                    "scope": "unrelated chat turn",
                    "goal_alignment": "PASS",
                    "summary": "unrelated",
                    "deliverables": {},
                    "verification": [],
                    "open_items": [],
                    "source_kind": "STRUCTURED_BLOCK"
                }
            }),
        )
        .await;
        assert!(
            super::collect_auto_draft_delivery_bindings_with_repo(
                &repo,
                &ws.workspace_id,
                &it_main.item_id,
                false,
                Some("3333cccc"),
                &[],
                None,
            )
            .await
            .is_empty(),
            "shared main turn whose harvest.scope omits draft_id must not bind"
        );
        commit_item(
            &repo,
            &ws.workspace_id,
            ws.current_epoch,
            &tok,
            4,
            4,
            &wt_main.task_id,
            &it_main.item_id,
            TaskItemStatus::SessionIdle,
            json!({
                "turn_harvest": {
                    "scope": format!("completed {}", d_main.draft_id),
                    "goal_alignment": "PASS",
                    "summary": "delivered",
                    "deliverables": {},
                    "verification": [],
                    "open_items": [],
                    "source_kind": "STRUCTURED_BLOCK"
                }
            }),
        )
        .await;
        assert!(
            super::collect_auto_draft_delivery_bindings_with_repo(
                &repo,
                &ws.workspace_id,
                &it_main.item_id,
                true,
                Some("3333cccc"),
                &[],
                None,
            )
            .await
            .is_empty(),
            "reclaimed_main_review turn must not auto-bind unrelated main draft"
        );
        let bound_main = super::apply_auto_draft_delivery_bindings_in_db_with_repo(
            &repo,
            &ws.workspace_id,
            &it_main.item_id,
            false,
            Some("3333cccc"),
            &[],
            None,
        )
        .await;
        assert_eq!(bound_main, vec![d_main.draft_id.clone()]);
        let fetched_main = repo.get_draft(&d_main.draft_id).await.unwrap();
        assert_eq!(fetched_main.status, DraftStatus::Dispatched);
        assert_eq!(
            fetched_main.delivered_commit_sha.as_deref(),
            Some("3333cccc")
        );
        assert!(fetched_main.delivery_md_pending);
    }

    #[tokio::test]
    async fn orphan_scan_and_offline_git_purge_handle_archive_chunks_correctly() {
        use std::process::Command;

        let tmp = tempfile::tempdir().unwrap();
        let repo = taskflow_storage::TaskFlowRepo::connect("sqlite::memory:")
            .await
            .unwrap();
        let git =
            crate::builtin_git::BuiltinGitService::new(crate::builtin_git::BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 2,
                default_token_ttl_secs: 3600,
                max_pack_size_bytes: 256 * 1024 * 1024,
            })
            .unwrap();

        let (ws, _) = repo
            .create_workspace(
                taskflow_proto::CreateWorkspaceRequest {
                    workspace_id: Some("WS-ORPHAN-ARCH".into()),
                    name: "Orphan Archive Test".into(),
                    owner_group: "dev".into(),
                    common_goal: "verify orphan archive scan and offline purge".into(),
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
                    assigned_node_id: None,
                    work_dir: None,
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap();
        git.ensure_repo(&ws.workspace_id).await.unwrap();

        let src_dir = tmp.path().join("seed");
        std::fs::create_dir_all(src_dir.join(".taskflow/sessions")).unwrap();
        std::fs::write(
            src_dir.join(".taskflow/sessions/main.meta.json"),
            b"{\"session_key\":\"main\",\"closed\":false}",
        )
        .unwrap();
        std::fs::write(
            src_dir.join(".taskflow/sessions/draft-live.meta.json"),
            b"{\"session_key\":\"draft-live\",\"closed\":false}",
        )
        .unwrap();
        std::fs::write(
            src_dir.join(".taskflow/sessions/draft-live.jsonl"),
            b"{\"seq\":2}\n",
        )
        .unwrap();
        std::fs::write(
            src_dir.join(".taskflow/sessions/draft-live.archive-0001.jsonl"),
            b"{\"seq\":1}\n",
        )
        .unwrap();
        std::fs::write(
            src_dir.join(".taskflow/sessions/draft-archonly.archive-0001.jsonl"),
            b"{\"seq\":1}\n",
        )
        .unwrap();
        for args in [
            vec!["init", "-b", "master"],
            vec!["config", "user.name", "tester"],
            vec!["config", "user.email", "tester@example.com"],
            vec!["add", "-A"],
            vec!["commit", "-m", "seed archive sessions"],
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
        let bare = tmp
            .path()
            .join("repos")
            .join(format!("{}.git", ws.workspace_id));
        assert!(
            Command::new("git")
                .args(["push", bare.to_str().unwrap(), "HEAD:refs/heads/master",])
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

        repo.record_workspace_file_commit(
            &ws.workspace_id,
            0,
            None,
            1,
            "master",
            &head_sha,
            &"a".repeat(64),
            taskflow_proto::CommitReason::PeriodicSafepoint,
        )
        .await
        .unwrap();

        let d_live = repo
            .create_draft(taskflow_storage::CreateDraftRecord {
                raw_content: "active draft".into(),
                source: taskflow_proto::DraftSource::WebQuick,
                ..Default::default()
            })
            .await
            .unwrap();
        repo.mark_draft_dispatched(taskflow_storage::DraftDispatchRecord {
            draft_id: d_live.draft_id,
            dispatched_mode: DraftDispatchMode::AcpTurn,
            workspace_id: ws.workspace_id.clone(),
            task_id: None,
            item_id: None,
            session_key: Some("draft-live".into()),
            commit_sha: None,
            attachment_updates: vec![],
        })
        .await
        .unwrap();

        // Active draft with archive chunk must NOT be reported as orphan (nor mangled key),
        // while archive-only orphan draft-archonly MUST be detected cleanly.
        let orphans =
            super::collect_orphan_git_subsession_keys_with_git(&repo, Some(&git), &ws.workspace_id)
                .await;
        assert_eq!(orphans, vec!["draft-archonly".to_string()]);

        // Offline BuiltinGit purge must detect and delete archive-only residual chunk.
        super::purge_ephemeral_session_offline_in_builtin_git(
            &repo,
            &git,
            &ws.workspace_id,
            "draft-archonly",
        )
        .await
        .unwrap();

        let ws_after = repo.get_workspace(&ws.workspace_id).await.unwrap();
        let new_head = ws_after.head_commit_sha.unwrap();
        assert_ne!(new_head, head_sha);
        let remaining: std::collections::BTreeSet<String> = git
            .list_files_at_commit(&ws.workspace_id, &new_head)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.path)
            .collect();
        assert!(!remaining.contains(".taskflow/sessions/draft-archonly.archive-0001.jsonl"));
        assert!(remaining.contains(".taskflow/sessions/draft-live.meta.json"));
        assert!(remaining.contains(".taskflow/sessions/draft-live.jsonl"));
        assert!(remaining.contains(".taskflow/sessions/draft-live.archive-0001.jsonl"));
        assert!(remaining.contains(".taskflow/sessions/main.meta.json"));
    }

    #[tokio::test]
    async fn reclaim_closure_wait_timeout_scales_for_interactive_wait_and_wakes_promptly() {
        assert_eq!(
            super::reclaim_closure_wait_timeout(true),
            std::time::Duration::from_secs(15)
        );
        assert_eq!(
            super::reclaim_closure_wait_timeout(false),
            std::time::Duration::from_millis(3000)
        );

        let repo = taskflow_storage::TaskFlowRepo::connect("sqlite::memory:")
            .await
            .unwrap();
        let ws_id = "WS-RECLAIM-WAIT";
        assert!(repo.mark_pre_checkpoint_settlement(
            ws_id,
            Some("item-1"),
            1,
            1,
            std::time::Duration::from_secs(45),
        ));
        let repo_clear = repo.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            repo_clear.clear_pre_checkpoint_settlement_if_matching(ws_id, Some("item-1"), Some(1));
        });
        let started = std::time::Instant::now();
        let cleared = repo
            .wait_workspace_post_turn_closure_clear(
                ws_id,
                super::reclaim_closure_wait_timeout(true),
            )
            .await;
        assert!(cleared);
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
    }

    #[test]
    fn managed_subsession_review_prompt_reports_multirepo_scope_violation_and_cancel() {
        let mut ws = mk_ws(Some(ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                taskflow_proto::DataRepoConfig {
                    repo_id: "repo-a".into(),
                    mount_path: "repo-a".into(),
                    enabled: true,
                    ..Default::default()
                },
                taskflow_proto::DataRepoConfig {
                    repo_id: "repo-b".into(),
                    mount_path: "repo-b".into(),
                    enabled: true,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }));
        ws.workspace_id = "WS-MR".into();
        ws.data_repos_state = vec![
            taskflow_proto::DataRepoRuntimeState {
                repo_id: "repo-a".into(),
                mount_path: "repo-a".into(),
                branch: Some("main".into()),
                head_sha: Some("1111111abcdef".into()),
                dirty_count: 1,
                ..Default::default()
            },
            taskflow_proto::DataRepoRuntimeState {
                repo_id: "repo-b".into(),
                mount_path: "repo-b".into(),
                branch: Some("main".into()),
                head_sha: Some("2222222abcdef".into()),
                dirty_count: 2,
                ..Default::default()
            },
        ];
        let sub = taskflow_proto::WorkspaceManagedSubsession {
            subsession_id: "SUB-MR1".into(),
            workspace_id: "WS-MR".into(),
            session_key: "sub-mr1".into(),
            parent_session_key: "main".into(),
            title: "Slice A".into(),
            goal: "Update repo-a".into(),
            context_brief: "".into(),
            context_files: vec![],
            focus_repos: vec!["repo-a".into()],
            task_id: "TSK-1".into(),
            item_id: "ITM-1".into(),
            status: taskflow_proto::ManagedSubsessionStatus::PendingMainReview,
            review_item_id: None,
            review_decision: None,
            review_note: None,
            rework_count: 0,
            created_at: "2027-01-01T00:00:00Z".into(),
            updated_at: "2027-01-01T00:00:00Z".into(),
            destroyed_at: None,
            agent_profile: None,
            model: None,
            thought_level: None,
            last_activity_at: None,
            live_turn_count: None,
            live_event_count: None,
        };
        let mut item = mk_item();
        item.structured_outcome = Some(json!({
            "response_preview": "done",
            "turn_changed_files": ["repo-b/src/main.rs"]
        }));
        let prompt = super::build_managed_subsession_review_prompt(&sub, Some(&item), &ws);
        assert!(prompt.contains("repo-a@main@1111111(dirty=1)"));
        assert!(prompt.contains("repo-b@main@2222222(dirty=2)"));
        assert!(prompt.contains("⚠️ [越界修改告警]"));
        assert!(prompt.contains("repo-b/src/main.rs [repo-b]"));
        assert!(prompt.contains("\"decision\":\"CANCEL\""));
    }

    #[tokio::test]
    async fn post_commit_and_report_replay_preserve_reviewing_subsession_and_review_item_id() {
        use crate::agent_transport::AgentTransport;
        use crate::agent_tunnel::AgentTunnelHub;
        use crate::state_ledger::WorkspaceDispatchLocks;
        use crate::subsession_lifecycle::WorkspaceReclaimLocks;
        use modorch::{prelude::*, *};
        use std::sync::{Arc, OnceLock};
        use taskflow_proto::ManagedSubsessionStatus;
        use taskflow_storage::TaskFlowRepo;

        struct TestInit(Arc<TaskFlowRepo>, Arc<AgentTunnelHub>);
        struct TestInitFactory(Arc<TaskFlowRepo>, Arc<AgentTunnelHub>);
        impl InitiatorFactory for TestInitFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                ComponentDescriptor::new(ComponentRef::initiator("sub-test-init"))
            }
            fn create(&self, _cfg: &ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
                Ok(Box::new(TestInit(self.0.clone(), self.1.clone())))
            }
        }
        #[async_trait]
        impl Lifecycle for TestInit {}
        #[async_trait]
        impl Initiator for TestInit {
            fn descriptor(&self) -> ComponentDescriptor {
                TestInitFactory(self.0.clone(), self.1.clone()).descriptor()
            }
            fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
                publisher.publish("repo", self.0.clone())?;
                publisher.publish("hub", self.1.clone())
            }
        }

        type CapSlot = Arc<OnceLock<(ServiceHandle<TaskFlowRepo>, ServiceHandle<AgentTunnelHub>)>>;
        struct CapMod(CapSlot);
        struct CapModFactory(CapSlot);
        impl ModuleFactory for CapModFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                let mut d = ComponentDescriptor::new(ComponentRef::module("sub-test-cap"));
                d.requires = vec![ComponentRef::initiator("sub-test-init")];
                d
            }
            fn create(&self, _cfg: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
                Ok(Box::new(CapMod(self.0.clone())))
            }
        }
        #[async_trait]
        impl Lifecycle for CapMod {
            async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
                let r = ctx
                    .services
                    .get::<TaskFlowRepo>(&ComponentRef::initiator("sub-test-init"), "repo")?;
                let h = ctx
                    .services
                    .get::<AgentTunnelHub>(&ComponentRef::initiator("sub-test-init"), "hub")?;
                let _ = self.0.set((r, h));
                Ok(())
            }
        }
        #[async_trait]
        impl Module for CapMod {
            fn descriptor(&self) -> ComponentDescriptor {
                CapModFactory(self.0.clone()).descriptor()
            }
        }

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let hub = Arc::new(AgentTunnelHub::new());
        let cap_slot: CapSlot = Arc::new(OnceLock::new());
        let mut builder = ApplicationBuilder::new("sub-replay-guard-test");
        builder
            .register_initiator(TestInitFactory(Arc::new(repo.clone()), hub))
            .unwrap()
            .register_module(CapModFactory(cap_slot.clone()))
            .unwrap();
        let mut sel = ComponentSelection::new();
        sel.configure(ComponentRef::initiator("sub-test-init"), json!({}));
        sel.configure(ComponentRef::module("sub-test-cap"), json!({}));
        let app = builder
            .selection(sel)
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        let (repo_handle, hub_handle) = cap_slot.get().unwrap().clone();
        let transport = AgentTransport::new(hub_handle, "tok".to_string());
        let inflight_reclaims = WorkspaceReclaimLocks::default();
        let dispatch_locks = WorkspaceDispatchLocks::default();

        let (ws, _) = repo
            .create_workspace(
                taskflow_proto::CreateWorkspaceRequest {
                    workspace_id: None,
                    name: "replay-guard-ws".into(),
                    owner_group: "qa".into(),
                    common_goal: "preserve REVIEWING on replay".into(),
                    retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "main".into(),
                    },
                    default_input_timeout: Default::default(),
                    allow_auto_plan_mutation: false,
                    priority: taskflow_proto::TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 128,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
                    work_dir: None,
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_profile: None,
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap();
        let task = repo
            .create_work_task(
                &ws.workspace_id,
                taskflow_proto::CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: Some(1),
                    name: "Sub".into(),
                    goal_description: "sub".into(),
                    priority: taskflow_proto::TaskPriority::P2,
                    task_params: json!({}),
                },
            )
            .await
            .unwrap();
        let item = repo
            .create_task_item(
                &ws.workspace_id,
                &task.task_id,
                taskflow_proto::CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "Sub Item".into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
                    driver_config: Some(json!({
                        "agent_profile": "agy",
                        "session_key": "sub-replay1",
                        "session_mode": "SINGLE_TURN",
                        "prompt": "work",
                    })),
                    exec_command: String::new(),
                    quiesce_hook_cmd: None,
                    env_overrides: Default::default(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        repo.create_managed_subsession(taskflow_storage::CreateManagedSubsessionRecord {
            subsession_id: "SUB-REPLAY1".into(),
            workspace_id: ws.workspace_id.clone(),
            session_key: "sub-replay1".into(),
            parent_session_key: "main".into(),
            title: "Sub Replay".into(),
            goal: "goal".into(),
            context_brief: String::new(),
            context_files: vec![],
            focus_repos: vec![],
            task_id: task.task_id,
            item_id: item.item_id.clone(),
        })
        .await
        .unwrap();
        assert!(
            repo.mark_managed_subsession_running(&ws.workspace_id, "SUB-REPLAY1")
                .await
                .unwrap()
        );
        assert!(
            repo.promote_managed_subsession_to_pending_review(
                &ws.workspace_id,
                "SUB-REPLAY1",
                &item.item_id,
                None,
            )
            .await
            .unwrap()
        );
        assert!(
            repo.mark_managed_subsession_reviewing(
                &ws.workspace_id,
                "SUB-REPLAY1",
                "ITM-MAIN-REV",
            )
            .await
            .unwrap()
        );

        super::handle_post_commit_subsession_lifecycle(
            &repo_handle,
            None,
            &transport,
            None,
            &inflight_reclaims,
            &dispatch_locks,
            &ws.workspace_id,
            &item.item_id,
            TaskItemStatus::Completed,
            None,
            None,
            false,
            false,
        )
        .await;
        let after_commit = repo
            .get_managed_subsession(&ws.workspace_id, "SUB-REPLAY1")
            .await
            .unwrap();
        assert_eq!(after_commit.status, ManagedSubsessionStatus::Reviewing);
        assert_eq!(after_commit.review_item_id.as_deref(), Some("ITM-MAIN-REV"));

        super::handle_report_item_status_subsession_lifecycle(
            &repo_handle,
            None,
            &transport,
            None,
            &inflight_reclaims,
            &dispatch_locks,
            &ws.workspace_id,
            &item.item_id,
            TaskItemStatus::Failed,
            Some("late report"),
        )
        .await;
        let after_report = repo
            .get_managed_subsession(&ws.workspace_id, "SUB-REPLAY1")
            .await
            .unwrap();
        assert_eq!(after_report.status, ManagedSubsessionStatus::Reviewing);
        assert_eq!(after_report.review_item_id.as_deref(), Some("ITM-MAIN-REV"));

        let _ = app.shutdown_checked(ShutdownOptions::default()).await;
    }
}
