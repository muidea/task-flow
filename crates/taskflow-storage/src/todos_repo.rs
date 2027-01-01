use crate::drafts_repo::list_dispatched_awaiting_review_drafts_in_conn;
#[cfg(test)]
use crate::repo::now_utc_str;
use crate::repo::{TaskFlowRepo, db_err, now_utc_ms_str, parse_utc};
use sqlx::FromRow;
use std::collections::{BTreeMap, HashMap};
use taskflow_proto::{
    ControlTodoItem, ListControlTodosResponse, MAX_OPEN_PERSISTED_TODOS_PER_WORKSPACE,
    MAX_TODO_OPTION_BYTES, MAX_TODO_OPTIONS, MAX_TODO_RESOLUTION_NOTE_BYTES,
    MAX_TODO_SUMMARY_BYTES, MAX_TODO_TITLE_BYTES, TaskFlowError, TaskFlowResult, TaskPriority,
    TodoCreatedBy, TodoKind, TodoResolutionKind, TodoSourceLayer, TodoStatus, Workspace,
    WorkspaceListQuery, WorkspaceStatus, WorkspaceTodoRecord, is_review_subsession_key,
    sanitize_session_key, truncate_utf8_bytes,
};

#[derive(Debug, Clone)]
pub struct CreateWorkspaceTodoInput {
    pub workspace_id: String,
    pub kind: TodoKind,
    pub priority: TaskPriority,
    pub title: String,
    pub summary: String,
    pub options: Vec<String>,
    pub session_key: String,
    pub task_id: Option<String>,
    pub item_id: Option<String>,
    pub turn_index: Option<u32>,
    pub draft_id: Option<String>,
    pub dedup_key: String,
    pub created_by: TodoCreatedBy,
}

#[derive(Debug, Clone)]
pub struct UpsertWorkspaceTodoOutcome {
    pub record: WorkspaceTodoRecord,
    pub created: bool,
    pub superseded_ids: Vec<String>,
}

const TODO_SELECT: &str = r#"
    SELECT todo_id, workspace_id, kind, status, priority, title, summary,
           options_json, session_key, task_id, item_id, turn_index, draft_id,
           dedup_key, created_by, resolution_kind, resolution_note,
           created_at, updated_at, resolved_at
    FROM workspace_todos
"#;

#[derive(FromRow)]
struct WorkspaceTodoRow {
    todo_id: String,
    workspace_id: String,
    kind: String,
    status: String,
    priority: String,
    title: String,
    summary: String,
    options_json: String,
    session_key: String,
    task_id: Option<String>,
    item_id: Option<String>,
    turn_index: Option<i64>,
    draft_id: Option<String>,
    dedup_key: String,
    created_by: String,
    resolution_kind: Option<String>,
    resolution_note: Option<String>,
    created_at: String,
    updated_at: String,
    resolved_at: Option<String>,
}

#[derive(FromRow)]
struct AwaitingHumanReviewRow {
    cycle_id: String,
    workspace_id: String,
    source_task_id: String,
    source_item_id: String,
    source_session_key: String,
    source_draft_id: Option<String>,
    escalation_reason: Option<String>,
    last_summary: Option<String>,
    last_p0_count: i64,
    last_p1_count: i64,
    last_p2_count: i64,
    barrier_released: i64,
    created_at: String,
    updated_at: String,
}

#[derive(FromRow)]
struct ReviewCycleOrderingRow {
    cycle_id: String,
    status: String,
    barrier_released: i64,
    created_at: String,
    rowid: i64,
}

fn clean_review_todo_detail(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(brace_pos) = trimmed.find('{')
        && let Ok(serde_json::Value::Object(map)) =
            serde_json::from_str::<serde_json::Value>(&trimmed[brace_pos..])
        && let Some(msg) = map
            .get("message")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        let prefix = trimmed[..brace_pos]
            .trim_end()
            .trim_end_matches(':')
            .trim_end();
        return if prefix.is_empty() {
            msg.to_string()
        } else {
            format!("{prefix}: {msg}")
        };
    }
    trimmed.to_string()
}

fn parse_priority(raw: &str) -> TaskPriority {
    match raw.trim().to_ascii_uppercase().as_str() {
        "P0" => TaskPriority::P0,
        "P1" => TaskPriority::P1,
        "P3" => TaskPriority::P3,
        _ => TaskPriority::P2,
    }
}

fn priority_as_str(p: TaskPriority) -> &'static str {
    match p {
        TaskPriority::P0 => "P0",
        TaskPriority::P1 => "P1",
        TaskPriority::P2 => "P2",
        TaskPriority::P3 => "P3",
    }
}

fn priority_rank(p: TaskPriority) -> u8 {
    match p {
        TaskPriority::P0 => 0,
        TaskPriority::P1 => 1,
        TaskPriority::P2 => 2,
        TaskPriority::P3 => 3,
    }
}

fn status_sort_rank(s: TodoStatus) -> u8 {
    if s == TodoStatus::Open { 0 } else { 1 }
}

fn row_to_record(r: WorkspaceTodoRow) -> WorkspaceTodoRecord {
    let options: Vec<String> = serde_json::from_str(&r.options_json).unwrap_or_default();
    WorkspaceTodoRecord {
        todo_id: r.todo_id,
        workspace_id: r.workspace_id,
        kind: TodoKind::parse(&r.kind).unwrap_or(TodoKind::ManualFollowup),
        status: TodoStatus::parse(&r.status).unwrap_or(TodoStatus::Open),
        priority: parse_priority(&r.priority),
        title: r.title,
        summary: r.summary,
        options,
        session_key: r.session_key,
        task_id: r.task_id,
        item_id: r.item_id,
        turn_index: r
            .turn_index
            .and_then(|n| if n >= 0 { u32::try_from(n).ok() } else { None }),
        draft_id: r.draft_id,
        dedup_key: r.dedup_key,
        created_by: TodoCreatedBy::parse(&r.created_by).unwrap_or(TodoCreatedBy::AdminUi),
        resolution_kind: r
            .resolution_kind
            .as_deref()
            .and_then(TodoResolutionKind::parse),
        resolution_note: r.resolution_note,
        created_at: r.created_at,
        updated_at: r.updated_at,
        resolved_at: r.resolved_at,
    }
}

fn record_to_control_item(rec: WorkspaceTodoRecord, ws: Option<&Workspace>) -> ControlTodoItem {
    ControlTodoItem {
        todo_id: rec.todo_id,
        workspace_name: ws
            .map(|w| w.name.clone())
            .unwrap_or_else(|| rec.workspace_id.clone()),
        workspace_status: ws.map(|w| w.status).unwrap_or(WorkspaceStatus::Unbound),
        workspace_id: rec.workspace_id,
        source_layer: TodoSourceLayer::Persisted,
        kind: rec.kind,
        status: rec.status,
        priority: rec.priority,
        title: rec.title,
        summary: rec.summary,
        options: rec.options,
        session_key: Some(rec.session_key),
        task_id: rec.task_id,
        item_id: rec.item_id,
        turn_index: rec.turn_index,
        draft_id: rec.draft_id,
        review_cycle_id: None,
        interaction_id: None,
        created_by: Some(rec.created_by),
        resolution_kind: rec.resolution_kind,
        resolution_note: rec.resolution_note,
        created_at: rec.created_at,
        updated_at: rec.updated_at,
        resolved_at: rec.resolved_at,
    }
}

fn sanitize_options(options: Vec<String>) -> Vec<String> {
    options
        .into_iter()
        .map(|s| truncate_utf8_bytes(s.trim(), MAX_TODO_OPTION_BYTES))
        .filter(|s| !s.is_empty())
        .take(MAX_TODO_OPTIONS)
        .collect()
}

fn new_todo_id() -> String {
    let hex = uuid::Uuid::new_v4().simple().to_string();
    format!("TD-{}", hex[..10].to_ascii_uppercase())
}

impl TaskFlowRepo {
    pub async fn create_or_dedup_workspace_todo(
        &self,
        input: CreateWorkspaceTodoInput,
    ) -> TaskFlowResult<UpsertWorkspaceTodoOutcome> {
        self.create_or_dedup_workspace_todo_with_origin(input, false)
            .await
    }

    pub async fn create_or_dedup_workspace_todo_with_origin(
        &self,
        input: CreateWorkspaceTodoInput,
        auto_created: bool,
    ) -> TaskFlowResult<UpsertWorkspaceTodoOutcome> {
        if !input.kind.is_persisted_kind() {
            return Err(TaskFlowError::InvalidRequest(format!(
                "todo kind '{}' is derived and cannot be persisted",
                input.kind.as_str()
            )));
        }
        let clean_title = truncate_utf8_bytes(input.title.trim(), MAX_TODO_TITLE_BYTES);
        if clean_title.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "todo title must not be empty".to_string(),
            ));
        }
        let clean_session = sanitize_session_key(&input.session_key);
        if is_review_subsession_key(&clean_session) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "review subsession '{clean_session}' cannot create workspace todos"
            )));
        }
        let clean_dedup = truncate_utf8_bytes(input.dedup_key.trim(), 256);
        if clean_dedup.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "todo dedup_key must not be empty".to_string(),
            ));
        }
        let clean_summary = truncate_utf8_bytes(input.summary.trim(), MAX_TODO_SUMMARY_BYTES);
        let clean_options = sanitize_options(input.options);
        let options_json = serde_json::to_string(&clean_options)
            .map_err(|e| TaskFlowError::Internal(format!("serialize todo options: {e}")))?;

        let mut tx = self.begin_write().await?;

        let ws_exists: Option<(String,)> =
            sqlx::query_as("SELECT workspace_id FROM workspaces WHERE workspace_id = ?")
                .bind(&input.workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if ws_exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "workspace '{}' not found",
                input.workspace_id
            )));
        }

        let existing: Option<WorkspaceTodoRow> = sqlx::query_as(&format!(
            "{TODO_SELECT} WHERE workspace_id = ? AND session_key = ? AND dedup_key = ? AND status = 'OPEN' LIMIT 1"
        ))
        .bind(&input.workspace_id)
        .bind(&clean_session)
        .bind(&clean_dedup)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some(row) = existing {
            tx.commit().await.map_err(db_err)?;
            return Ok(UpsertWorkspaceTodoOutcome {
                record: row_to_record(row),
                created: false,
                superseded_ids: Vec::new(),
            });
        }

        let now = now_utc_ms_str();
        let mut superseded_ids = Vec::new();
        if input.kind.is_soft_auto_resolvable() {
            let old_soft: Vec<(String,)> = sqlx::query_as(
                r#"
                SELECT todo_id FROM workspace_todos
                WHERE workspace_id = ? AND session_key = ? AND status = 'OPEN'
                  AND kind IN ('PLAN_CONFIRM', 'INFO_SUPPLEMENT')
                "#,
            )
            .bind(&input.workspace_id)
            .bind(&clean_session)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;
            if !old_soft.is_empty() {
                sqlx::query(
                    r#"
                    UPDATE workspace_todos
                    SET status = 'SUPERSEDED',
                        resolution_kind = 'AUTO_SUPERSEDED',
                        updated_at = ?,
                        resolved_at = ?
                    WHERE workspace_id = ? AND session_key = ? AND status = 'OPEN'
                      AND kind IN ('PLAN_CONFIRM', 'INFO_SUPPLEMENT')
                    "#,
                )
                .bind(&now)
                .bind(&now)
                .bind(&input.workspace_id)
                .bind(&clean_session)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                superseded_ids = old_soft.into_iter().map(|(id,)| id).collect();
            }
        }

        let open_count: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM workspace_todos WHERE workspace_id = ? AND status = 'OPEN'",
        )
        .bind(&input.workspace_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        if open_count.0 >= MAX_OPEN_PERSISTED_TODOS_PER_WORKSPACE as i64 {
            let overflow = open_count.0 - MAX_OPEN_PERSISTED_TODOS_PER_WORKSPACE as i64 + 1;
            let oldest_soft: Vec<(String,)> = sqlx::query_as(
                r#"
                SELECT todo_id FROM workspace_todos
                WHERE workspace_id = ? AND status = 'OPEN'
                  AND kind IN ('PLAN_CONFIRM', 'INFO_SUPPLEMENT')
                ORDER BY created_at ASC, todo_id ASC
                LIMIT ?
                "#,
            )
            .bind(&input.workspace_id)
            .bind(overflow)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;
            for (old_id,) in &oldest_soft {
                sqlx::query(
                    r#"
                    UPDATE workspace_todos
                    SET status = 'SUPERSEDED',
                        resolution_kind = 'AUTO_SUPERSEDED',
                        updated_at = ?,
                        resolved_at = ?
                    WHERE todo_id = ? AND status = 'OPEN'
                    "#,
                )
                .bind(&now)
                .bind(&now)
                .bind(old_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                superseded_ids.push(old_id.clone());
            }
            let remaining: (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM workspace_todos WHERE workspace_id = ? AND status = 'OPEN'",
            )
            .bind(&input.workspace_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
            if remaining.0 >= MAX_OPEN_PERSISTED_TODOS_PER_WORKSPACE as i64 {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{}' reached open persisted todo limit ({MAX_OPEN_PERSISTED_TODOS_PER_WORKSPACE})",
                    input.workspace_id
                )));
            }
        }

        let todo_id = new_todo_id();
        let turn_index_i64 = input.turn_index.map(i64::from);
        sqlx::query(
            r#"
            INSERT INTO workspace_todos (
                todo_id, workspace_id, kind, status, priority, title, summary,
                options_json, session_key, task_id, item_id, turn_index, draft_id,
                dedup_key, created_by, auto_created, resolution_kind, resolution_note,
                created_at, updated_at, resolved_at
            ) VALUES (?, ?, ?, 'OPEN', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, NULL)
            "#,
        )
        .bind(&todo_id)
        .bind(&input.workspace_id)
        .bind(input.kind.as_str())
        .bind(priority_as_str(input.priority))
        .bind(&clean_title)
        .bind(&clean_summary)
        .bind(&options_json)
        .bind(&clean_session)
        .bind(&input.task_id)
        .bind(&input.item_id)
        .bind(turn_index_i64)
        .bind(&input.draft_id)
        .bind(&clean_dedup)
        .bind(input.created_by.as_str())
        .bind(i64::from(auto_created))
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let inserted: WorkspaceTodoRow =
            sqlx::query_as(&format!("{TODO_SELECT} WHERE todo_id = ?"))
                .bind(&todo_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;

        Ok(UpsertWorkspaceTodoOutcome {
            record: row_to_record(inserted),
            created: true,
            superseded_ids,
        })
    }

    pub async fn auto_resolve_session_soft_todos_on_user_turn(
        &self,
        workspace_id: &str,
        session_key: &str,
        user_turn_submitted_at: &str,
    ) -> TaskFlowResult<Vec<String>> {
        let clean_session = sanitize_session_key(session_key);
        if is_review_subsession_key(&clean_session) {
            return Ok(Vec::new());
        }
        let mut tx = self.begin_write().await?;
        let rows: Vec<(String, String)> = sqlx::query_as(
            r#"
            SELECT todo_id, created_at FROM workspace_todos
            WHERE workspace_id = ? AND session_key = ? AND status = 'OPEN'
              AND kind IN ('PLAN_CONFIRM', 'INFO_SUPPLEMENT')
            "#,
        )
        .bind(workspace_id)
        .bind(&clean_session)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let submitted_dt = parse_utc(user_turn_submitted_at);
        let matched_ids: Vec<String> = rows
            .into_iter()
            .filter(
                |(_, created_at)| match (parse_utc(created_at), submitted_dt) {
                    (Some(todo_dt), Some(sub_dt)) => todo_dt <= sub_dt,
                    _ => created_at.as_str() <= user_turn_submitted_at,
                },
            )
            .map(|(id, _)| id)
            .collect();
        if matched_ids.is_empty() {
            tx.commit().await.map_err(db_err)?;
            return Ok(Vec::new());
        }
        let now = now_utc_ms_str();
        for todo_id in &matched_ids {
            sqlx::query(
                r#"
                UPDATE workspace_todos
                SET status = 'RESOLVED',
                    resolution_kind = 'AUTO_ON_USER_TURN',
                    updated_at = ?,
                    resolved_at = ?
                WHERE workspace_id = ? AND todo_id = ? AND status = 'OPEN'
                "#,
            )
            .bind(&now)
            .bind(&now)
            .bind(workspace_id)
            .bind(todo_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(matched_ids)
    }

    pub async fn transition_workspace_todo_status(
        &self,
        workspace_id: &str,
        todo_id: &str,
        next_status: TodoStatus,
        resolution_kind: TodoResolutionKind,
        note: Option<String>,
    ) -> TaskFlowResult<WorkspaceTodoRecord> {
        if todo_id.starts_with("derived:") {
            return Err(TaskFlowError::InvalidRequest(
                "derived todo items cannot be resolved or dismissed manually".to_string(),
            ));
        }
        let clean_note = note
            .map(|s| truncate_utf8_bytes(s.trim(), MAX_TODO_RESOLUTION_NOTE_BYTES))
            .filter(|s| !s.is_empty());

        let mut tx = self.begin_write().await?;
        let existing: Option<WorkspaceTodoRow> = sqlx::query_as(&format!(
            "{TODO_SELECT} WHERE workspace_id = ? AND todo_id = ?"
        ))
        .bind(workspace_id)
        .bind(todo_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(row) = existing else {
            return Err(TaskFlowError::NotFound(format!(
                "todo '{todo_id}' not found in workspace '{workspace_id}'"
            )));
        };
        let cur_status = TodoStatus::parse(&row.status).unwrap_or(TodoStatus::Open);
        if cur_status != TodoStatus::Open {
            return Err(TaskFlowError::Conflict(format!(
                "todo '{todo_id}' is already in status '{}'",
                cur_status.as_str()
            )));
        }
        let now = now_utc_ms_str();
        sqlx::query(
            r#"
            UPDATE workspace_todos
            SET status = ?,
                resolution_kind = ?,
                resolution_note = ?,
                updated_at = ?,
                resolved_at = ?
            WHERE workspace_id = ? AND todo_id = ? AND status = 'OPEN'
            "#,
        )
        .bind(next_status.as_str())
        .bind(resolution_kind.as_str())
        .bind(&clean_note)
        .bind(&now)
        .bind(&now)
        .bind(workspace_id)
        .bind(todo_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let updated: WorkspaceTodoRow = sqlx::query_as(&format!(
            "{TODO_SELECT} WHERE workspace_id = ? AND todo_id = ?"
        ))
        .bind(workspace_id)
        .bind(todo_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(row_to_record(updated))
    }

    async fn collect_derived_open_todos(
        &self,
        workspaces: &[Workspace],
        ws_map: &HashMap<&str, &Workspace>,
        workspace_id_filter: Option<&str>,
    ) -> TaskFlowResult<Vec<ControlTodoItem>> {
        let mut derived = Vec::new();

        for ws in workspaces {
            if let Some(target_ws) = workspace_id_filter
                && ws.workspace_id != target_ws
            {
                continue;
            }
            if ws.status == WorkspaceStatus::AwaitingInput || ws.pending_interaction.is_some() {
                let interaction_id = ws
                    .pending_interaction
                    .as_ref()
                    .map(|p| p.interaction_id.clone());
                let ref_id = interaction_id.as_deref().unwrap_or(&ws.workspace_id);
                let title = ws
                    .pending_interaction
                    .as_ref()
                    .map(|p| p.prompt_message.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| format!("工作区 {} 等待交互或审批输入", ws.name));
                let summary = ws
                    .pending_interaction
                    .as_ref()
                    .map(|p| {
                        let kind_label = match p.prompt_kind {
                            taskflow_proto::InteractionPromptKind::FreeText { .. } => "文本输入",
                            taskflow_proto::InteractionPromptKind::ConfirmChoice { .. } => {
                                "选项确认"
                            }
                            taskflow_proto::InteractionPromptKind::StructuredParams { .. } => {
                                "结构化参数"
                            }
                            taskflow_proto::InteractionPromptKind::ApproveProposedItems {
                                ..
                            } => "审批待办项",
                        };
                        format!("请求类型：{kind_label} · 请前往控制台审批或输入响应")
                    })
                    .unwrap_or_else(|| "请前往控制台响应当前等待中的交互请求。".to_string());
                let ts = ws
                    .pending_interaction
                    .as_ref()
                    .map(|p| p.requested_at.clone())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| ws.updated_at.clone());
                derived.push(ControlTodoItem {
                    todo_id: format!("derived:AWAITING_INPUT:{ref_id}"),
                    workspace_id: ws.workspace_id.clone(),
                    workspace_name: ws.name.clone(),
                    workspace_status: ws.status,
                    source_layer: TodoSourceLayer::Derived,
                    kind: TodoKind::AwaitingInput,
                    status: TodoStatus::Open,
                    priority: TaskPriority::P0,
                    title: truncate_utf8_bytes(&title, MAX_TODO_TITLE_BYTES),
                    summary: truncate_utf8_bytes(&summary, MAX_TODO_SUMMARY_BYTES),
                    options: Vec::new(),
                    session_key: None,
                    task_id: None,
                    item_id: ws.active_item_id.clone(),
                    turn_index: None,
                    draft_id: None,
                    review_cycle_id: None,
                    interaction_id,
                    created_by: None,
                    resolution_kind: None,
                    resolution_note: None,
                    created_at: ts.clone(),
                    updated_at: ts,
                    resolved_at: None,
                });
            }

            if ws.status == WorkspaceStatus::Blocked {
                let reason = ws
                    .last_error
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("工作区进入 BLOCKED 状态，请前往控制台排查并重试恢复。");
                derived.push(ControlTodoItem {
                    todo_id: format!("derived:WORKSPACE_BLOCKED:{}", ws.workspace_id),
                    workspace_id: ws.workspace_id.clone(),
                    workspace_name: ws.name.clone(),
                    workspace_status: ws.status,
                    source_layer: TodoSourceLayer::Derived,
                    kind: TodoKind::WorkspaceBlocked,
                    status: TodoStatus::Open,
                    priority: TaskPriority::P1,
                    title: truncate_utf8_bytes(
                        &format!("工作区 {} 处于阻塞状态需排查", ws.name),
                        MAX_TODO_TITLE_BYTES,
                    ),
                    summary: truncate_utf8_bytes(reason, MAX_TODO_SUMMARY_BYTES),
                    options: Vec::new(),
                    session_key: None,
                    task_id: None,
                    item_id: ws.active_item_id.clone(),
                    turn_index: None,
                    draft_id: None,
                    review_cycle_id: None,
                    interaction_id: None,
                    created_by: None,
                    resolution_kind: None,
                    resolution_note: None,
                    created_at: ws.updated_at.clone(),
                    updated_at: ws.updated_at.clone(),
                    resolved_at: None,
                });
            }
        }

        let review_rows: Vec<AwaitingHumanReviewRow> = if let Some(target_ws) = workspace_id_filter
        {
            sqlx::query_as(
                r#"
                SELECT cycle_id, workspace_id, source_task_id, source_item_id,
                       source_session_key, source_draft_id, escalation_reason, last_summary,
                       last_p0_count, last_p1_count, last_p2_count, barrier_released,
                       created_at, updated_at
                FROM workspace_review_cycles
                WHERE status = 'AWAITING_HUMAN' AND workspace_id = ?
                ORDER BY updated_at DESC
                "#,
            )
            .bind(target_ws)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query_as(
                r#"
                SELECT cycle_id, workspace_id, source_task_id, source_item_id,
                       source_session_key, source_draft_id, escalation_reason, last_summary,
                       last_p0_count, last_p1_count, last_p2_count, barrier_released,
                       created_at, updated_at
                FROM workspace_review_cycles
                WHERE status = 'AWAITING_HUMAN'
                ORDER BY updated_at DESC
                "#,
            )
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?
        };
        let mut deferred_ws_ids = std::collections::HashSet::new();
        for rr in &review_rows {
            if rr.barrier_released != 0 {
                deferred_ws_ids.insert(rr.workspace_id.clone());
            }
        }
        let mut actionable_deferred_by_ws: HashMap<String, String> = HashMap::new();
        for ws_id in deferred_ws_ids {
            let ws_cycles: Vec<ReviewCycleOrderingRow> = sqlx::query_as(
                r#"
                SELECT cycle_id, status, barrier_released, created_at, rowid
                FROM workspace_review_cycles
                WHERE workspace_id = ?
                "#,
            )
            .bind(&ws_id)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
            let has_blocking = ws_cycles.iter().any(|c| {
                matches!(
                    c.status.as_str(),
                    "PENDING_REVIEW"
                        | "REVIEWING"
                        | "PENDING_REMEDIATE"
                        | "REMEDIATING"
                        | "REVERIFYING"
                ) || (c.status == "AWAITING_HUMAN" && c.barrier_released == 0)
            });
            if has_blocking {
                continue;
            }
            if let Some(latest) = ws_cycles.into_iter().max_by(|a, b| {
                let cmp_ts = match (parse_utc(&a.created_at), parse_utc(&b.created_at)) {
                    (Some(ta), Some(tb)) => ta.cmp(&tb),
                    _ => a.created_at.cmp(&b.created_at),
                };
                cmp_ts.then_with(|| a.rowid.cmp(&b.rowid))
            }) {
                actionable_deferred_by_ws.insert(ws_id, latest.cycle_id);
            }
        }
        for rr in review_rows {
            if rr.barrier_released != 0
                && actionable_deferred_by_ws
                    .get(rr.workspace_id.as_str())
                    .map(String::as_str)
                    != Some(rr.cycle_id.as_str())
            {
                continue;
            }
            let ws_opt = ws_map.get(rr.workspace_id.as_str()).copied();
            let barrier_hint = if rr.barrier_released != 0 {
                "已释放队列屏障，仍待人工裁决"
            } else {
                "评审屏障保护中，待人工裁决"
            };
            let title = format!(
                "独立评审 {} 待裁决（P0={} P1={} P2={}）",
                rr.cycle_id, rr.last_p0_count, rr.last_p1_count, rr.last_p2_count
            );
            let raw_detail = rr
                .last_summary
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    rr.escalation_reason
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                });
            let summary = match raw_detail.map(clean_review_todo_detail) {
                Some(clean) if !clean.is_empty() => format!("{barrier_hint} · {clean}"),
                _ => barrier_hint.to_string(),
            };
            derived.push(ControlTodoItem {
                todo_id: format!("derived:REVIEW_AWAITING_HUMAN:{}", rr.cycle_id),
                workspace_name: ws_opt
                    .map(|w| w.name.clone())
                    .unwrap_or_else(|| rr.workspace_id.clone()),
                workspace_status: ws_opt.map(|w| w.status).unwrap_or(WorkspaceStatus::Idle),
                workspace_id: rr.workspace_id,
                source_layer: TodoSourceLayer::Derived,
                kind: TodoKind::ReviewAwaitingHuman,
                status: TodoStatus::Open,
                priority: TaskPriority::P1,
                title: truncate_utf8_bytes(&title, MAX_TODO_TITLE_BYTES),
                summary: truncate_utf8_bytes(&summary, MAX_TODO_SUMMARY_BYTES),
                options: Vec::new(),
                session_key: Some(rr.source_session_key),
                task_id: Some(rr.source_task_id),
                item_id: Some(rr.source_item_id),
                turn_index: None,
                draft_id: rr.source_draft_id,
                review_cycle_id: Some(rr.cycle_id),
                interaction_id: None,
                created_by: None,
                resolution_kind: None,
                resolution_note: None,
                created_at: rr.created_at,
                updated_at: rr.updated_at,
                resolved_at: None,
            });
        }

        let mut conn = self.pool.acquire().await.map_err(db_err)?;
        let awaiting_drafts = list_dispatched_awaiting_review_drafts_in_conn(&mut conn).await?;
        drop(conn);
        for dr in awaiting_drafts {
            if let Some(target_ws) = workspace_id_filter
                && dr.workspace_id != target_ws
            {
                continue;
            }
            let ws_opt = ws_map.get(dr.workspace_id.as_str()).copied();
            let (title, summary) = if !dr.title.trim().is_empty() {
                (
                    dr.title.trim().to_string(),
                    format!("草案 {} 底层任务已停稳，需人工终验结单", dr.draft_id),
                )
            } else {
                (
                    format!("草案 {} 待人工终验结单", dr.draft_id),
                    "底层任务已停稳，需人工终验结单".to_string(),
                )
            };
            derived.push(ControlTodoItem {
                todo_id: format!("derived:DRAFT_AWAITING_REVIEW:{}", dr.draft_id),
                workspace_name: ws_opt
                    .map(|w| w.name.clone())
                    .unwrap_or_else(|| dr.workspace_id.clone()),
                workspace_status: ws_opt.map(|w| w.status).unwrap_or(WorkspaceStatus::Idle),
                workspace_id: dr.workspace_id,
                source_layer: TodoSourceLayer::Derived,
                kind: TodoKind::DraftAwaitingReview,
                status: TodoStatus::Open,
                priority: TaskPriority::P2,
                title: truncate_utf8_bytes(&title, MAX_TODO_TITLE_BYTES),
                summary: truncate_utf8_bytes(&summary, MAX_TODO_SUMMARY_BYTES),
                options: Vec::new(),
                session_key: dr.session_key,
                task_id: dr.task_id,
                item_id: dr.item_id,
                turn_index: None,
                draft_id: Some(dr.draft_id),
                review_cycle_id: None,
                interaction_id: None,
                created_by: None,
                resolution_kind: None,
                resolution_note: None,
                created_at: dr.created_at,
                updated_at: dr.updated_at,
                resolved_at: None,
            });
        }

        Ok(derived)
    }

    pub async fn list_control_todos(
        &self,
        workspace_id: Option<&str>,
        status_filter: Option<TodoStatus>,
        kind_filter: Option<TodoKind>,
        include_derived: bool,
        limit: usize,
    ) -> TaskFlowResult<ListControlTodosResponse> {
        let workspaces = self
            .list_workspaces(&WorkspaceListQuery {
                status: None,
                priority: None,
                node_id: None,
                q: None,
            })
            .await?;
        let ws_map: HashMap<&str, &Workspace> = workspaces
            .iter()
            .map(|w| (w.workspace_id.as_str(), w))
            .collect();

        let persisted_rows: Vec<WorkspaceTodoRow> = if let Some(target_ws) = workspace_id {
            sqlx::query_as(&format!(
                "{TODO_SELECT} WHERE workspace_id = ? ORDER BY updated_at DESC"
            ))
            .bind(target_ws)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query_as(&format!("{TODO_SELECT} ORDER BY updated_at DESC"))
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?
        };

        let mut all_items: Vec<ControlTodoItem> = persisted_rows
            .into_iter()
            .map(|r| {
                let rec = row_to_record(r);
                let ws_opt = ws_map.get(rec.workspace_id.as_str()).copied();
                record_to_control_item(rec, ws_opt)
            })
            .collect();

        if include_derived {
            let derived = self
                .collect_derived_open_todos(&workspaces, &ws_map, workspace_id)
                .await?;
            all_items.extend(derived);
        }

        let mut open_total = 0i64;
        let mut by_workspace_counts: BTreeMap<String, i64> = BTreeMap::new();
        let mut by_kind_counts: BTreeMap<String, i64> = BTreeMap::new();
        for item in &all_items {
            if item.status == TodoStatus::Open {
                open_total += 1;
                *by_workspace_counts
                    .entry(item.workspace_id.clone())
                    .or_insert(0) += 1;
                *by_kind_counts
                    .entry(item.kind.as_str().to_string())
                    .or_insert(0) += 1;
            }
        }

        let mut filtered: Vec<ControlTodoItem> = all_items
            .into_iter()
            .filter(|item| {
                if let Some(st) = status_filter
                    && item.status != st
                {
                    return false;
                }
                if let Some(k) = kind_filter
                    && item.kind != k
                {
                    return false;
                }
                true
            })
            .collect();

        filtered.sort_by(|a, b| {
            status_sort_rank(a.status)
                .cmp(&status_sort_rank(b.status))
                .then_with(|| {
                    if a.status == TodoStatus::Open {
                        priority_rank(a.priority)
                            .cmp(&priority_rank(b.priority))
                            .then_with(|| a.created_at.cmp(&b.created_at))
                            .then_with(|| a.todo_id.cmp(&b.todo_id))
                    } else {
                        b.updated_at
                            .cmp(&a.updated_at)
                            .then_with(|| a.todo_id.cmp(&b.todo_id))
                    }
                })
        });
        let capped = limit.clamp(1, 500);
        filtered.truncate(capped);

        Ok(ListControlTodosResponse {
            items: filtered,
            open_total,
            by_workspace_counts,
            by_kind_counts,
        })
    }

    pub async fn count_open_todos_summary(&self) -> TaskFlowResult<(i64, BTreeMap<String, i64>)> {
        let mut by_ws: BTreeMap<String, i64> = BTreeMap::new();
        let mut total = 0i64;

        let persisted_counts: Vec<(String, i64)> = sqlx::query_as(
            "SELECT workspace_id, COUNT(*) FROM workspace_todos WHERE status = 'OPEN' GROUP BY workspace_id",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        for (ws_id, cnt) in persisted_counts {
            total += cnt;
            *by_ws.entry(ws_id).or_insert(0) += cnt;
        }

        let workspaces = self
            .list_workspaces(&WorkspaceListQuery {
                status: None,
                priority: None,
                node_id: None,
                q: None,
            })
            .await?;
        let ws_map: HashMap<&str, &Workspace> = workspaces
            .iter()
            .map(|w| (w.workspace_id.as_str(), w))
            .collect();
        let derived = self
            .collect_derived_open_todos(&workspaces, &ws_map, None)
            .await?;
        for item in derived {
            total += 1;
            *by_ws.entry(item.workspace_id).or_insert(0) += 1;
        }

        Ok((total, by_ws))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drafts_repo::CreateDraftRecord;
    use taskflow_proto::{
        CreateTaskItemRequest, CreateWorkTaskRequest, CreateWorkspaceRequest, DraftKind,
        DraftSource, ExecutionDriverMode, GitRepoSource, InteractionPromptKind,
        InteractionTimeoutPolicy, PendingInteraction, ReportWorkspaceStatusRequest,
        ReviewTriggerTier, TaskItemStatus, WorkspaceReviewCycle, WorkspaceReviewCycleStatus,
        WorkspaceReviewSourceKind,
    };

    async fn setup_repo_with_ws() -> (TaskFlowRepo, Workspace, Workspace) {
        let repo = TaskFlowRepo::connect("sqlite::memory:")
            .await
            .expect("connect memory db");
        let (ws_a, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: None,
                    name: "WS Alpha".into(),
                    owner_group: "default".into(),
                    common_goal: "goal a".into(),
                    retention_policy: Default::default(),
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "main".into(),
                    },
                    default_input_timeout: InteractionTimeoutPolicy::default(),
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P1,
                    required_slots: 1,
                    disk_quota_mb: 1024,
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
        let (ws_b, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: None,
                    name: "WS Beta".into(),
                    owner_group: "default".into(),
                    common_goal: "goal b".into(),
                    retention_policy: Default::default(),
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "main".into(),
                    },
                    default_input_timeout: InteractionTimeoutPolicy::default(),
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 1024,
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
        (repo, ws_a, ws_b)
    }

    #[tokio::test]
    async fn todos_repo_dedup_supersede_auto_resolve_limit_and_cascade() {
        let (repo, ws_a, _ws_b) = setup_repo_with_ws().await;

        // 1. Reject derived kinds & review subsession keys.
        assert!(matches!(
            repo.create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
                workspace_id: ws_a.workspace_id.clone(),
                kind: TodoKind::AwaitingInput,
                priority: TaskPriority::P0,
                title: "bad".into(),
                summary: String::new(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: None,
                draft_id: None,
                dedup_key: "k1".into(),
                created_by: TodoCreatedBy::AdminUi,
            })
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        assert!(matches!(
            repo.create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
                workspace_id: ws_a.workspace_id.clone(),
                kind: TodoKind::PlanConfirm,
                priority: TaskPriority::P1,
                title: "bad review session".into(),
                summary: String::new(),
                options: vec![],
                session_key: "review-cyc1-r1".into(),
                task_id: None,
                item_id: None,
                turn_index: None,
                draft_id: None,
                dedup_key: "k2".into(),
                created_by: TodoCreatedBy::TurnHarvest,
            })
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));

        // 2. Create soft todo + idempotent dedup.
        let first = repo
            .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
                workspace_id: ws_a.workspace_id.clone(),
                kind: TodoKind::PlanConfirm,
                priority: TaskPriority::P1,
                title: "Confirm Plan A/B".into(),
                summary: "choose A or B".into(),
                options: vec!["A".into(), "B".into()],
                session_key: "main".into(),
                task_id: Some("TSK-1".into()),
                item_id: Some("ITM-1".into()),
                turn_index: Some(10),
                draft_id: None,
                dedup_key: "harvest:ITM-1:10".into(),
                created_by: TodoCreatedBy::TurnHarvest,
            })
            .await
            .unwrap();
        assert!(first.created);
        let dedup = repo
            .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
                workspace_id: ws_a.workspace_id.clone(),
                kind: TodoKind::PlanConfirm,
                priority: TaskPriority::P1,
                title: "Confirm Plan A/B duplicate".into(),
                summary: String::new(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: Some(10),
                draft_id: None,
                dedup_key: "harvest:ITM-1:10".into(),
                created_by: TodoCreatedBy::TurnHarvest,
            })
            .await
            .unwrap();
        assert!(!dedup.created);
        assert_eq!(dedup.record.todo_id, first.record.todo_id);

        // 3. MANUAL_FOLLOWUP survives both AUTO_SUPERSEDED and AUTO_ON_USER_TURN.
        let manual = repo
            .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
                workspace_id: ws_a.workspace_id.clone(),
                kind: TodoKind::ManualFollowup,
                priority: TaskPriority::P2,
                title: "Manual reminder".into(),
                summary: String::new(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: Some(10),
                draft_id: None,
                dedup_key: "manual-1".into(),
                created_by: TodoCreatedBy::AdminUi,
            })
            .await
            .unwrap();
        assert!(manual.created);

        // 4. Newer soft todo supersedes prior soft todo only.
        let second = repo
            .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
                workspace_id: ws_a.workspace_id.clone(),
                kind: TodoKind::InfoSupplement,
                priority: TaskPriority::P1,
                title: "Provide env URL".into(),
                summary: String::new(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: Some(11),
                draft_id: None,
                dedup_key: "harvest:ITM-1:11".into(),
                created_by: TodoCreatedBy::TurnHarvest,
            })
            .await
            .unwrap();
        assert!(second.created);
        assert_eq!(second.superseded_ids, vec![first.record.todo_id.clone()]);

        // 5. Auto-resolve respects user_turn_submitted_at and skips MANUAL_FOLLOWUP.
        let none_resolved = repo
            .auto_resolve_session_soft_todos_on_user_turn(
                &ws_a.workspace_id,
                "main",
                "1999-01-01T00:00:00Z",
            )
            .await
            .unwrap();
        assert!(none_resolved.is_empty());

        let resolved = repo
            .auto_resolve_session_soft_todos_on_user_turn(
                &ws_a.workspace_id,
                "main",
                &now_utc_ms_str(),
            )
            .await
            .unwrap();
        assert_eq!(resolved, vec![second.record.todo_id.clone()]);

        // Manual todo is still OPEN.
        let open = repo
            .list_control_todos(
                Some(&ws_a.workspace_id),
                Some(TodoStatus::Open),
                None,
                true,
                50,
            )
            .await
            .unwrap();
        assert_eq!(open.open_total, 1);
        assert_eq!(open.items[0].todo_id, manual.record.todo_id);

        // 6. Derived resolve rejected.
        assert!(matches!(
            repo.transition_workspace_todo_status(
                &ws_a.workspace_id,
                "derived:DRAFT_AWAITING_REVIEW:DRF-1",
                TodoStatus::Dismissed,
                TodoResolutionKind::ManualDismiss,
                None,
            )
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));

        // 7. Enforce 32 OPEN persisted limit (oldest soft auto-superseded, manual hits conflict at 32).
        for i in 1..32 {
            repo.create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
                workspace_id: ws_a.workspace_id.clone(),
                kind: TodoKind::ManualFollowup,
                priority: TaskPriority::P3,
                title: format!("Manual {i}"),
                summary: String::new(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: None,
                draft_id: None,
                dedup_key: format!("m-{i}"),
                created_by: TodoCreatedBy::AdminUi,
            })
            .await
            .unwrap();
        }
        assert!(matches!(
            repo.create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
                workspace_id: ws_a.workspace_id.clone(),
                kind: TodoKind::ManualFollowup,
                priority: TaskPriority::P3,
                title: "Overflow".into(),
                summary: String::new(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: None,
                draft_id: None,
                dedup_key: "m-overflow".into(),
                created_by: TodoCreatedBy::AdminUi,
            })
            .await,
            Err(TaskFlowError::Conflict(_))
        ));

        // 8. Deleting workspace cascades all workspace_todos rows.
        repo.delete_workspace(&ws_a.workspace_id).await.unwrap();
        let after_del = repo
            .list_control_todos(Some(&ws_a.workspace_id), None, None, false, 50)
            .await
            .unwrap();
        assert!(after_del.items.is_empty());
    }

    async fn bind_ws_to_node(repo: &TaskFlowRepo, ws_id: &str) -> Workspace {
        let _ = repo
            .upsert_node(taskflow_proto::CreateNodeRequest {
                node_id: Some("node-a".into()),
                name: "Node A".into(),
                endpoint: "http://127.0.0.1:9001".into(),
                zone: "AZ-1".into(),
                capability_tags: vec![],
                max_slots: 8,
                disk_total_mb: 50000,
                disk_used_mb: 1000,
                host_info: None,
            })
            .await
            .unwrap();
        let order = repo
            .create_migration_order(
                ws_id,
                &taskflow_proto::MigrateWorkspaceRequest {
                    target_node_id: Some("node-a".into()),
                    mode: taskflow_proto::MigrationMode::LiveCheckpoint,
                    operator: "admin".into(),
                    reason: "test bind".into(),
                    force_takeover: false,
                },
            )
            .await
            .unwrap();
        let (ws, _) = repo
            .atomic_handover_epoch(
                ws_id,
                &order.order_id,
                Some("node-a"),
                WorkspaceStatus::Active,
            )
            .await
            .unwrap();
        repo.update_migration_phase(
            &order.order_id,
            taskflow_proto::MigrationPhase::Succeeded,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        ws
    }

    #[tokio::test]
    async fn todos_repo_projects_all_four_derived_signals_and_overview_counts() {
        let (repo, ws_a, ws_b) = setup_repo_with_ws().await;
        let ws_a = bind_ws_to_node(&repo, &ws_a.workspace_id).await;
        let ws_b = bind_ws_to_node(&repo, &ws_b.workspace_id).await;

        // 1. AWAITING_INPUT on ws_a.
        let tok_a = ws_a.instance_token.clone().unwrap_or_default();
        let tok_b = ws_b.instance_token.clone().unwrap_or_default();
        let interaction = PendingInteraction {
            interaction_id: "INT-101".into(),
            workspace_id: ws_a.workspace_id.clone(),
            task_id: "TSK-INT".into(),
            item_id: "ITM-INT".into(),
            prompt_message: "Approve deploy?".into(),
            prompt_kind: InteractionPromptKind::ConfirmChoice {
                options: vec!["yes".into(), "no".into()],
                default_option: None,
            },
            timeout_policy: InteractionTimeoutPolicy::default(),
            requested_at: now_utc_str(),
            deadline_at: None,
        };
        let _ = repo
            .report_workspace_status_checked(
                &ws_a.workspace_id,
                ReportWorkspaceStatusRequest {
                    epoch: ws_a.current_epoch,
                    instance_token: tok_a,
                    status: Some(WorkspaceStatus::AwaitingInput),
                    active_task_id: None,
                    active_item_id: None,
                    item_status: None,
                    item_progress_pct: Some(50),
                    pending_interaction: Some(interaction),
                    clear_pending_interaction: false,
                    last_error: None,
                    disk_quota_exceeded: false,
                    runtime_seq: 1,
                    pre_checkpoint: false,
                },
            )
            .await
            .unwrap();

        // 2. BLOCKED on ws_b (via real Failed item rollup).
        let task_b = repo
            .create_work_task(
                &ws_b.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: Some(1),
                    name: "Task B".into(),
                    goal_description: String::new(),
                    priority: TaskPriority::P1,
                    task_params: serde_json::json!({}),
                },
            )
            .await
            .unwrap();
        let item_b = repo
            .create_task_item(
                &ws_b.workspace_id,
                &task_b.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "Item B".into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: None,
                    exec_command: "run item B".into(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let (ws_b_after, _) = repo
            .report_workspace_status_checked(
                &ws_b.workspace_id,
                ReportWorkspaceStatusRequest {
                    epoch: ws_b.current_epoch,
                    instance_token: tok_b,
                    status: Some(WorkspaceStatus::Blocked),
                    active_task_id: Some(task_b.task_id),
                    active_item_id: Some(item_b.item_id),
                    item_status: Some(TaskItemStatus::Failed),
                    item_progress_pct: Some(10),
                    pending_interaction: None,
                    clear_pending_interaction: true,
                    last_error: Some("guard limit reached".into()),
                    disk_quota_exceeded: false,
                    runtime_seq: 1,
                    pre_checkpoint: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(ws_b_after.status, WorkspaceStatus::Blocked);

        // 3. REVIEW_AWAITING_HUMAN on ws_a.
        let task = repo
            .create_work_task(
                &ws_a.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: Some(1),
                    name: "Task A".into(),
                    goal_description: String::new(),
                    priority: TaskPriority::P1,
                    task_params: serde_json::json!({}),
                },
            )
            .await
            .unwrap();
        let item = repo
            .create_task_item(
                &ws_a.workspace_id,
                &task.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "Item A".into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: None,
                    exec_command: "run item A".into(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let now = now_utc_str();
        let cyc = WorkspaceReviewCycle {
            cycle_id: "RCY-TEST-1".into(),
            workspace_id: ws_a.workspace_id.clone(),
            source_kind: WorkspaceReviewSourceKind::WorkTask,
            source_task_id: task.task_id.clone(),
            source_item_id: item.item_id.clone(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::PendingReview,
            trigger_tier: ReviewTriggerTier::Tier1,
            trigger_reasons: vec!["code_change".into()],
            review_base_commits: BTreeMap::new(),
            review_target_commits: BTreeMap::new(),
            dirty_fingerprint_before: Some("fp1".into()),
            current_review_item_id: None,
            current_review_session_key: None,
            current_remediate_item_id: None,
            remediate_round: 0,
            max_remediate_rounds: 1,
            total_auto_rounds_used: 0,
            max_total_auto_rounds: 1,
            last_verdict: None,
            last_p0_count: 0,
            last_p1_count: 0,
            last_p2_count: 0,
            initial_p0_count: 0,
            initial_p1_count: 0,
            initial_p2_count: 0,
            round_metrics: Vec::new(),
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: ws_a.current_epoch,
            context_revision: ws_a.context_revision,
            created_at: now.clone(),
            updated_at: now,
            finished_at: None,
        };
        repo.create_review_cycle_if_clear(&cyc).await.unwrap();
        repo.mark_review_cycle_awaiting_human_from(
            &ws_a.workspace_id,
            &cyc.cycle_id,
            &[WorkspaceReviewCycleStatus::PendingReview],
            "needs decision",
            None,
            0,
            1,
            0,
            vec![],
        )
        .await
        .unwrap();

        // 4. DRAFT_AWAITING_REVIEW on ws_a (completed task/item linked to DISPATCHED draft).
        sqlx::query("UPDATE task_items SET status = ? WHERE item_id = ?")
            .bind(TaskItemStatus::Completed.as_str())
            .bind(&item.item_id)
            .execute(&repo.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE work_tasks SET status = 'COMPLETED' WHERE task_id = ?")
            .bind(&task.task_id)
            .execute(&repo.pool)
            .await
            .unwrap();
        let draft = repo
            .create_draft(CreateDraftRecord {
                draft_id: None,
                raw_content: "draft awaiting review".into(),
                source: DraftSource::WebQuick,
                source_token_id: None,
                external_ref: None,
                title: Some("Draft A".into()),
                domain: None,
                kind: Some(DraftKind::Todo),
                tags: vec![],
                priority: Some(TaskPriority::P2),
                matched_workspace_id: None,
                match_confidence: None,
                match_reason: None,
                match_candidates: vec![],
                matched_catalog_rev: None,
                initial_locked_fields: None,
                origin: None,
            })
            .await
            .unwrap();
        sqlx::query(
            r#"
            UPDATE draft_entries
            SET status = 'DISPATCHED',
                dispatched_workspace_id = ?,
                dispatched_task_id = ?,
                dispatched_item_id = ?,
                dispatched_session_key = 'main'
            WHERE draft_id = ?
            "#,
        )
        .bind(&ws_a.workspace_id)
        .bind(&task.task_id)
        .bind(&item.item_id)
        .bind(&draft.draft_id)
        .execute(&repo.pool)
        .await
        .unwrap();

        let resp = repo
            .list_control_todos(None, Some(TodoStatus::Open), None, true, 50)
            .await
            .unwrap();
        assert_eq!(
            resp.open_total,
            4,
            "got items: {:?}",
            resp.items
                .iter()
                .map(|i| (i.workspace_id.as_str(), i.kind.as_str(), i.todo_id.as_str()))
                .collect::<Vec<_>>()
        );
        assert_eq!(resp.by_workspace_counts.get(&ws_a.workspace_id), Some(&3));
        assert_eq!(resp.by_workspace_counts.get(&ws_b.workspace_id), Some(&1));
        assert_eq!(resp.items[0].kind, TodoKind::AwaitingInput);
        assert_eq!(resp.items[0].priority, TaskPriority::P0);

        let ov = repo.get_overview(Default::default()).await.unwrap();
        assert_eq!(ov.open_todos_total, 4);
        assert_eq!(ov.open_todos_by_workspace.get(&ws_a.workspace_id), Some(&3));
        assert_eq!(ov.open_todos_by_workspace.get(&ws_b.workspace_id), Some(&1));
    }

    #[tokio::test]
    async fn todos_and_queued_turns_use_ms_utc_and_compare_exact_datetime() {
        let (repo, ws_a, _ws_b) = setup_repo_with_ws().await;

        let created = repo
            .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
                workspace_id: ws_a.workspace_id.clone(),
                kind: TodoKind::PlanConfirm,
                priority: TaskPriority::P1,
                title: "Sub-second precision".into(),
                summary: String::new(),
                options: vec![],
                session_key: "main".into(),
                task_id: None,
                item_id: None,
                turn_index: Some(1),
                draft_id: None,
                dedup_key: "ms-test-1".into(),
                created_by: TodoCreatedBy::TurnHarvest,
            })
            .await
            .unwrap()
            .record;
        assert!(
            created.created_at.ends_with('Z') && created.created_at.contains('.'),
            "expected millisecond RFC3339 todo.created_at, got {}",
            created.created_at
        );

        let (qt, _) = repo
            .enqueue_workspace_queued_turn(
                &ws_a.workspace_id,
                crate::repo::EnqueueWorkspaceQueuedTurnInput {
                    session_key: "main".into(),
                    agent_profile: "agy".into(),
                    permission_mode: taskflow_proto::AcpPermissionMode::AutoInWorkspace,
                    prompt: "queued follow-up".into(),
                    model: None,
                    thought_level: None,
                    target_node_id: None,
                    attachments: vec![],
                    idempotency_key: None,
                    urgent: false,
                },
            )
            .await
            .unwrap();
        assert!(
            qt.created_at.ends_with('Z') && qt.created_at.contains('.'),
            "expected millisecond RFC3339 queued_turn.created_at, got {}",
            qt.created_at
        );

        sqlx::query("UPDATE workspace_todos SET created_at = ? WHERE todo_id = ?")
            .bind("2026-12-23T10:00:00.400Z")
            .bind(&created.todo_id)
            .execute(&repo.pool)
            .await
            .unwrap();

        // Same second, earlier millisecond must NOT resolve the todo.
        assert!(
            repo.auto_resolve_session_soft_todos_on_user_turn(
                &ws_a.workspace_id,
                "main",
                "2026-12-23T10:00:00.100Z",
            )
            .await
            .unwrap()
            .is_empty()
        );
        // Legacy second-precision timestamp (10:00:00Z == .000Z < .400Z) must NOT resolve either.
        assert!(
            repo.auto_resolve_session_soft_todos_on_user_turn(
                &ws_a.workspace_id,
                "main",
                "2026-12-23T10:00:00Z",
            )
            .await
            .unwrap()
            .is_empty()
        );
        // Exact same millisecond resolves the todo.
        let resolved = repo
            .auto_resolve_session_soft_todos_on_user_turn(
                &ws_a.workspace_id,
                "main",
                "2026-12-23T10:00:00.400Z",
            )
            .await
            .unwrap();
        assert_eq!(resolved, vec![created.todo_id]);
    }

    #[tokio::test]
    async fn derived_review_filters_superseded_deferred_cycles_and_formats_titles() {
        let (repo, ws_a, ws_b) = setup_repo_with_ws().await;
        let task_a = repo
            .create_work_task(
                &ws_a.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: Some(1),
                    name: "Task A".into(),
                    goal_description: String::new(),
                    priority: TaskPriority::P1,
                    task_params: serde_json::json!({}),
                },
            )
            .await
            .unwrap();
        let item_a = repo
            .create_task_item(
                &ws_a.workspace_id,
                &task_a.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "Item A".into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: None,
                    exec_command: "run A".into(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();

        let make_cycle =
            |ws_id: &str, cycle_id: &str, task_id: &str, item_id: &str, created_at: &str| {
                WorkspaceReviewCycle {
                    cycle_id: cycle_id.into(),
                    workspace_id: ws_id.into(),
                    source_kind: WorkspaceReviewSourceKind::WorkTask,
                    source_task_id: task_id.into(),
                    source_item_id: item_id.into(),
                    source_session_key: "main".into(),
                    source_draft_id: None,
                    status: WorkspaceReviewCycleStatus::PendingReview,
                    trigger_tier: ReviewTriggerTier::Tier1,
                    trigger_reasons: vec!["code_change".into()],
                    review_base_commits: BTreeMap::new(),
                    review_target_commits: BTreeMap::new(),
                    dirty_fingerprint_before: Some("fp".into()),
                    current_review_item_id: None,
                    current_review_session_key: None,
                    current_remediate_item_id: None,
                    remediate_round: 0,
                    max_remediate_rounds: 1,
                    total_auto_rounds_used: 0,
                    max_total_auto_rounds: 1,
                    last_verdict: None,
                    last_p0_count: 0,
                    last_p1_count: 0,
                    last_p2_count: 0,
                    initial_p0_count: 0,
                    initial_p1_count: 0,
                    initial_p2_count: 0,
                    round_metrics: Vec::new(),
                    findings: vec![],
                    escalation_reason: None,
                    last_summary: None,
                    supplemental_notes: vec![],
                    finding_decisions: vec![],
                    barrier_released: false,
                    expected_epoch: 0,
                    context_revision: 0,
                    created_at: created_at.into(),
                    updated_at: created_at.into(),
                    finished_at: None,
                }
            };

        // Deferred cycle with mixed RFC3339 format + embedded JSON error detail; superseded by newer PASSED cycle.
        let old_def = make_cycle(
            &ws_a.workspace_id,
            "RCY-OLD-DEF",
            &task_a.task_id,
            &item_a.item_id,
            "2026-12-17T16:19:36.921653800+00:00",
        );
        repo.create_review_cycle_if_clear(&old_def).await.unwrap();
        repo.mark_review_cycle_awaiting_human_from(
            &ws_a.workspace_id,
            &old_def.cycle_id,
            &[WorkspaceReviewCycleStatus::PendingReview],
            "发送自动收口轮失败 (409 Conflict): {\"code\":\"ERR_CONFLICT\",\"message\":\"conflict: no active item\"}",
            None,
            0,
            2,
            3,
            vec![],
        )
        .await
        .unwrap();
        repo.release_review_cycle_barrier(&ws_a.workspace_id, &old_def.cycle_id)
            .await
            .unwrap();

        // While RCY-OLD-DEF is the latest cycle on ws_a, it MUST be projected with cleaned JSON message.
        let before_pass = repo
            .list_control_todos(
                Some(&ws_a.workspace_id),
                Some(TodoStatus::Open),
                None,
                true,
                50,
            )
            .await
            .unwrap();
        assert_eq!(before_pass.open_total, 1);
        assert_eq!(
            before_pass.items[0].review_cycle_id.as_deref(),
            Some("RCY-OLD-DEF")
        );
        assert!(!before_pass.items[0].summary.contains("{\"code\""));
        assert!(
            before_pass.items[0]
                .summary
                .contains("conflict: no active item")
        );

        // Add newer PASSED cycle using 'Z' format (mixed RFC3339).
        let newer_pass = make_cycle(
            &ws_a.workspace_id,
            "RCY-NEW-PASS",
            &task_a.task_id,
            &item_a.item_id,
            "2026-12-24T01:00:00Z",
        );
        repo.create_review_cycle_if_clear(&newer_pass)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE workspace_review_cycles SET status = 'PASSED', barrier_released = 1 WHERE cycle_id = ?",
        )
        .bind(&newer_pass.cycle_id)
        .execute(&repo.pool)
        .await
        .unwrap();

        let after_pass = repo
            .list_control_todos(
                Some(&ws_a.workspace_id),
                Some(TodoStatus::Open),
                None,
                true,
                50,
            )
            .await
            .unwrap();
        assert_eq!(after_pass.open_total, 0);
        let (sum_total, sum_by_ws) = repo.count_open_todos_summary().await.unwrap();
        assert_eq!(sum_total, 0);
        assert!(!sum_by_ws.contains_key(&ws_a.workspace_id));

        // On ws_b, an older deferred cycle is excluded while a blocking cycle (barrier_released=false) stays projected.
        let task_b = repo
            .create_work_task(
                &ws_b.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: Some(1),
                    name: "Task B".into(),
                    goal_description: String::new(),
                    priority: TaskPriority::P1,
                    task_params: serde_json::json!({}),
                },
            )
            .await
            .unwrap();
        let item_b = repo
            .create_task_item(
                &ws_b.workspace_id,
                &task_b.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "Item B".into(),
                    exec_type: "PROCESS".into(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: None,
                    exec_command: "run B".into(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    resumable: true,
                    cross_platform: true,
                },
            )
            .await
            .unwrap();
        let b_def = make_cycle(
            &ws_b.workspace_id,
            "RCY-B-DEF",
            &task_b.task_id,
            &item_b.item_id,
            "2026-12-23T01:00:00Z",
        );
        repo.create_review_cycle_if_clear(&b_def).await.unwrap();
        repo.mark_review_cycle_awaiting_human_from(
            &ws_b.workspace_id,
            &b_def.cycle_id,
            &[WorkspaceReviewCycleStatus::PendingReview],
            "old deferred",
            None,
            0,
            1,
            0,
            vec![],
        )
        .await
        .unwrap();
        repo.release_review_cycle_barrier(&ws_b.workspace_id, &b_def.cycle_id)
            .await
            .unwrap();

        let b_blk = make_cycle(
            &ws_b.workspace_id,
            "RCY-B-BLK",
            &task_b.task_id,
            &item_b.item_id,
            "2026-12-22T01:00:00Z", // even if older timestamp, blocking always wins!
        );
        repo.create_review_cycle_if_clear(&b_blk).await.unwrap();
        repo.mark_review_cycle_awaiting_human_from(
            &ws_b.workspace_id,
            &b_blk.cycle_id,
            &[WorkspaceReviewCycleStatus::PendingReview],
            " ",
            None,
            0,
            1,
            0,
            vec![],
        )
        .await
        .unwrap();

        let ws_b_todos = repo
            .list_control_todos(
                Some(&ws_b.workspace_id),
                Some(TodoStatus::Open),
                None,
                true,
                50,
            )
            .await
            .unwrap();
        assert_eq!(ws_b_todos.open_total, 1);
        assert_eq!(
            ws_b_todos.items[0].review_cycle_id.as_deref(),
            Some("RCY-B-BLK")
        );
        // Empty detail must not duplicate barrier_hint.
        assert_eq!(ws_b_todos.items[0].summary, "评审屏障保护中，待人工裁决");

        // DRAFT_AWAITING_REVIEW promotes non-empty business title and falls back when empty.
        sqlx::query("UPDATE task_items SET status = ? WHERE item_id = ?")
            .bind(TaskItemStatus::Completed.as_str())
            .bind(&item_a.item_id)
            .execute(&repo.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE work_tasks SET status = 'COMPLETED' WHERE task_id = ?")
            .bind(&task_a.task_id)
            .execute(&repo.pool)
            .await
            .unwrap();
        let d_named = repo
            .create_draft(CreateDraftRecord {
                draft_id: None,
                raw_content: "named".into(),
                source: DraftSource::WebQuick,
                source_token_id: None,
                external_ref: None,
                title: Some("修复总览待办标题".into()),
                domain: None,
                kind: Some(DraftKind::Todo),
                tags: vec![],
                priority: Some(TaskPriority::P2),
                matched_workspace_id: None,
                match_confidence: None,
                match_reason: None,
                match_candidates: vec![],
                matched_catalog_rev: None,
                initial_locked_fields: None,
                origin: None,
            })
            .await
            .unwrap();
        let d_empty = repo
            .create_draft(CreateDraftRecord {
                draft_id: None,
                raw_content: "empty".into(),
                source: DraftSource::WebQuick,
                source_token_id: None,
                external_ref: None,
                title: None,
                domain: None,
                kind: Some(DraftKind::Todo),
                tags: vec![],
                priority: Some(TaskPriority::P2),
                matched_workspace_id: None,
                match_confidence: None,
                match_reason: None,
                match_candidates: vec![],
                matched_catalog_rev: None,
                initial_locked_fields: None,
                origin: None,
            })
            .await
            .unwrap();
        for did in [&d_named.draft_id, &d_empty.draft_id] {
            sqlx::query(
                r#"
                UPDATE draft_entries
                SET status = 'DISPATCHED',
                    dispatched_workspace_id = ?,
                    dispatched_task_id = ?,
                    dispatched_item_id = ?,
                    dispatched_session_key = 'main'
                WHERE draft_id = ?
                "#,
            )
            .bind(&ws_a.workspace_id)
            .bind(&task_a.task_id)
            .bind(&item_a.item_id)
            .bind(did)
            .execute(&repo.pool)
            .await
            .unwrap();
        }
        sqlx::query("UPDATE draft_entries SET title = '   ' WHERE draft_id = ?")
            .bind(&d_empty.draft_id)
            .execute(&repo.pool)
            .await
            .unwrap();
        let draft_todos = repo
            .list_control_todos(
                Some(&ws_a.workspace_id),
                Some(TodoStatus::Open),
                Some(TodoKind::DraftAwaitingReview),
                true,
                50,
            )
            .await
            .unwrap();
        let named_it = draft_todos
            .items
            .iter()
            .find(|i| i.draft_id.as_deref() == Some(&d_named.draft_id))
            .unwrap();
        assert_eq!(named_it.title, "修复总览待办标题");
        assert!(named_it.summary.contains(&d_named.draft_id));
        let empty_it = draft_todos
            .items
            .iter()
            .find(|i| i.draft_id.as_deref() == Some(&d_empty.draft_id))
            .unwrap();
        assert_eq!(
            empty_it.title,
            format!("草案 {} 待人工终验结单", d_empty.draft_id)
        );
        assert_eq!(empty_it.summary, "底层任务已停稳，需人工终验结单");

        assert_eq!(clean_review_todo_detail("普通原因文本"), "普通原因文本");
        assert_eq!(
            clean_review_todo_detail("err: {\"code\":\"ERR_X\",\"message\":\"bad\"}"),
            "err: bad"
        );
    }
}
