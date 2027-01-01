use crate::context_refresh::sanitize_excerpt_inline_secrets;
use crate::control_http::{AppHttpError, HttpState, check_admin_auth};
use crate::review_orchestrator::load_workspace_redaction_secrets;
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use taskflow_proto::{
    CreateWorkspaceTodoRequest, ListControlTodosResponse, MAX_TODO_OPTION_BYTES, MAX_TODO_OPTIONS,
    MAX_TODO_RESOLUTION_NOTE_BYTES, MAX_TODO_SUMMARY_BYTES, MAX_TODO_TITLE_BYTES, TaskFlowError,
    TaskPriority, TodoCreatedBy, TodoKind, TodoResolutionKind, TodoSourceLayer, TodoStatus,
    UpdateWorkspaceTodoStatusRequest, UpdateWorkspaceTodoStatusResponse, WorkspaceTodoRecord,
    is_review_subsession_key, sanitize_session_key, truncate_utf8_bytes,
};
use taskflow_storage::{CreateWorkspaceTodoInput, TaskFlowRepo, crypto::ORCHESTRATOR_TOKEN_PREFIX};

#[derive(Debug, Deserialize, Default)]
pub(crate) struct ListControlTodosQuery {
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub include_derived: Option<bool>,
    #[serde(default)]
    pub limit: Option<usize>,
}

pub(crate) async fn load_workspace_todo_redaction_secrets(
    repo: &TaskFlowRepo,
    workspace_id: &str,
) -> Vec<String> {
    let mut secrets = load_workspace_redaction_secrets(repo, workspace_id).await;
    let orch_tok = repo.derive_orchestrator_token(workspace_id);
    if !orch_tok.is_empty() && !secrets.iter().any(|s| s == &orch_tok) {
        secrets.push(orch_tok);
    }
    secrets
}

pub(crate) async fn redact_todo_fields(
    repo: &TaskFlowRepo,
    workspace_id: &str,
    title: &str,
    summary: &str,
    options: &[String],
) -> (String, String, Vec<String>) {
    let secrets = load_workspace_todo_redaction_secrets(repo, workspace_id).await;
    redact_todo_fields_with_secrets(&secrets, title, summary, options)
}

fn redact_todo_fields_with_secrets(
    secrets: &[String],
    title: &str,
    summary: &str,
    options: &[String],
) -> (String, String, Vec<String>) {
    let clean_title = truncate_utf8_bytes(
        sanitize_excerpt_inline_secrets(title, secrets).trim(),
        MAX_TODO_TITLE_BYTES,
    );
    let clean_summary = truncate_utf8_bytes(
        sanitize_excerpt_inline_secrets(summary, secrets).trim(),
        MAX_TODO_SUMMARY_BYTES,
    );
    let clean_options = options
        .iter()
        .take(MAX_TODO_OPTIONS)
        .map(|s| {
            truncate_utf8_bytes(
                sanitize_excerpt_inline_secrets(s, secrets).trim(),
                MAX_TODO_OPTION_BYTES,
            )
        })
        .filter(|s| !s.is_empty())
        .collect();
    (clean_title, clean_summary, clean_options)
}

pub(crate) fn check_admin_or_scoped_orchestrator_auth(
    s: &HttpState,
    headers: &HeaderMap,
    workspace_id: &str,
) -> Result<TodoCreatedBy, AppHttpError> {
    if headers.contains_key("X-TaskFlow-Orchestrator-Token") {
        let candidate = headers
            .get("X-TaskFlow-Orchestrator-Token")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .unwrap_or("");
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        if !candidate.is_empty() && lease.verify_orchestrator_token(workspace_id, candidate) {
            return Ok(TodoCreatedBy::OrchestratorApi);
        }
        return Err(TaskFlowError::Forbidden(
            "orchestrator token is not authorized for this workspace".to_string(),
        )
        .into());
    }

    let bearer_tok: Option<&str> = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| {
            let Ok(raw) = v.to_str() else {
                return Some("");
            };
            let mut parts = raw.split_whitespace();
            let scheme = parts.next()?;
            if !scheme.eq_ignore_ascii_case("bearer") {
                return None;
            }
            let tok = match (parts.next(), parts.next()) {
                (Some(t), None) => t,
                _ => "",
            };
            Some(tok)
        });

    // Fail-closed whenever an orchestrator token is explicitly supplied, or when
    // open local mode receives any explicit Authorization: Bearer header.
    let orchestrator_bearer = bearer_tok.is_some_and(|tok| {
        s.admin_api_token.is_empty()
            || tok
                .to_ascii_lowercase()
                .starts_with(ORCHESTRATOR_TOKEN_PREFIX)
    });
    if orchestrator_bearer {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let candidate = bearer_tok.unwrap_or("");
        if !candidate.is_empty() && lease.verify_orchestrator_token(workspace_id, candidate) {
            return Ok(TodoCreatedBy::OrchestratorApi);
        }
        return Err(TaskFlowError::Forbidden(
            "orchestrator token is not authorized for this workspace".to_string(),
        )
        .into());
    }

    check_admin_auth(s, headers)?;
    Ok(TodoCreatedBy::AdminUi)
}

fn default_dedup_key(kind: TodoKind, session_key: &str, title: &str, summary: &str) -> String {
    if kind == TodoKind::ManualFollowup {
        return format!("manual-{}", uuid::Uuid::new_v4().simple());
    }
    let mut hasher = Sha256::new();
    hasher.update(kind.as_str().as_bytes());
    hasher.update(b"|");
    hasher.update(session_key.as_bytes());
    hasher.update(b"|");
    hasher.update(title.as_bytes());
    hasher.update(b"|");
    hasher.update(summary.as_bytes());
    let digest = hasher.finalize();
    let hex: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("api:{session_key}:{}:{hex}", kind.as_str())
}

pub(crate) async fn list_control_todos(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<ListControlTodosQuery>,
) -> Result<Json<ListControlTodosResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let ws_filter = q
        .workspace_id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty() && !v.eq_ignore_ascii_case("ALL"));

    let status_filter = match q.status.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
        None => Some(TodoStatus::Open),
        Some(raw) if raw.eq_ignore_ascii_case("ALL") => None,
        Some(raw) => Some(TodoStatus::parse(raw).ok_or_else(|| {
            TaskFlowError::InvalidRequest(format!("invalid todo status filter '{raw}'"))
        })?),
    };

    let kind_filter = match q.kind.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
        None => None,
        Some(raw) if raw.eq_ignore_ascii_case("ALL") => None,
        Some(raw) => Some(TodoKind::parse(raw).ok_or_else(|| {
            TaskFlowError::InvalidRequest(format!("invalid todo kind filter '{raw}'"))
        })?),
    };

    let include_derived = q.include_derived.unwrap_or(true);
    let limit = q.limit.unwrap_or(100);

    let mut resp = lease
        .list_control_todos(
            ws_filter,
            status_filter,
            kind_filter,
            include_derived,
            limit,
        )
        .await?;

    // Redact derived item title/summary against each workspace's secret set before returning.
    let mut secrets_cache: HashMap<String, Vec<String>> = HashMap::new();
    for item in &mut resp.items {
        if item.source_layer == TodoSourceLayer::Derived {
            let secrets = if let Some(cached) = secrets_cache.get(&item.workspace_id) {
                cached
            } else {
                let loaded =
                    load_workspace_todo_redaction_secrets(&lease, &item.workspace_id).await;
                secrets_cache
                    .entry(item.workspace_id.clone())
                    .or_insert(loaded)
            };
            let (t, sum, _) =
                redact_todo_fields_with_secrets(secrets, &item.title, &item.summary, &[]);
            item.title = t;
            item.summary = sum;
        }
    }

    Ok(Json(resp))
}

pub(crate) async fn create_workspace_todo(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<CreateWorkspaceTodoRequest>,
) -> Result<(StatusCode, Json<WorkspaceTodoRecord>), AppHttpError> {
    let created_by = check_admin_or_scoped_orchestrator_auth(&s, &headers, &ws_id)?;
    if !req.kind.is_persisted_kind() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "todo kind '{}' is derived and cannot be created manually",
            req.kind.as_str()
        ))
        .into());
    }
    if req.kind == TodoKind::ManualFollowup && created_by == TodoCreatedBy::OrchestratorApi {
        return Err(TaskFlowError::Forbidden(
            "MANUAL_FOLLOWUP todos can only be created by an admin user".to_string(),
        )
        .into());
    }
    let session_key = sanitize_session_key(req.session_key.as_deref().unwrap_or("main"));
    if is_review_subsession_key(&session_key) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "review subsession '{session_key}' cannot create workspace todos"
        ))
        .into());
    }

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (title, summary, options) =
        redact_todo_fields(&lease, &ws_id, &req.title, &req.summary, &req.options).await;
    if title.is_empty() {
        return Err(
            TaskFlowError::InvalidRequest("todo title must not be empty".to_string()).into(),
        );
    }
    let dedup_key = req
        .dedup_key
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| default_dedup_key(req.kind, &session_key, &title, &summary));

    let priority = req.priority.unwrap_or(match req.kind {
        TodoKind::PlanConfirm | TodoKind::InfoSupplement => TaskPriority::P1,
        _ => TaskPriority::P2,
    });

    let outcome = lease
        .create_or_dedup_workspace_todo(CreateWorkspaceTodoInput {
            workspace_id: ws_id,
            kind: req.kind,
            priority,
            title,
            summary,
            options,
            session_key,
            task_id: req.task_id,
            item_id: req.item_id,
            turn_index: req.turn_index,
            draft_id: req.draft_id,
            dedup_key,
            created_by,
        })
        .await?;

    let status = if outcome.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(outcome.record)))
}

async fn update_workspace_todo_status_inner(
    s: HttpState,
    headers: HeaderMap,
    ws_id: String,
    todo_id: String,
    req: UpdateWorkspaceTodoStatusRequest,
    next_status: TodoStatus,
    resolution_kind: TodoResolutionKind,
) -> Result<Json<UpdateWorkspaceTodoStatusResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let clean_note = if let Some(raw_note) = req.note.as_deref() {
        let secrets = load_workspace_todo_redaction_secrets(&lease, &ws_id).await;
        let redacted = sanitize_excerpt_inline_secrets(raw_note, &secrets);
        let truncated = truncate_utf8_bytes(redacted.trim(), MAX_TODO_RESOLUTION_NOTE_BYTES);
        if truncated.is_empty() {
            None
        } else {
            Some(truncated)
        }
    } else {
        None
    };

    let updated = lease
        .transition_workspace_todo_status(
            &ws_id,
            &todo_id,
            next_status,
            resolution_kind,
            clean_note,
        )
        .await?;
    let ws = lease.get_workspace(&ws_id).await.ok();
    let (open_total, _) = lease.count_open_todos_summary().await?;

    let todo = taskflow_proto::ControlTodoItem {
        todo_id: updated.todo_id,
        workspace_name: ws
            .as_ref()
            .map(|w| w.name.clone())
            .unwrap_or_else(|| updated.workspace_id.clone()),
        workspace_status: ws
            .as_ref()
            .map(|w| w.status)
            .unwrap_or(taskflow_proto::WorkspaceStatus::Unbound),
        workspace_id: updated.workspace_id,
        source_layer: TodoSourceLayer::Persisted,
        kind: updated.kind,
        status: updated.status,
        priority: updated.priority,
        title: updated.title,
        summary: updated.summary,
        options: updated.options,
        session_key: Some(updated.session_key),
        task_id: updated.task_id,
        item_id: updated.item_id,
        turn_index: updated.turn_index,
        draft_id: updated.draft_id,
        review_cycle_id: None,
        interaction_id: None,
        created_by: Some(updated.created_by),
        resolution_kind: updated.resolution_kind,
        resolution_note: updated.resolution_note,
        created_at: updated.created_at,
        updated_at: updated.updated_at,
        resolved_at: updated.resolved_at,
    };

    Ok(Json(UpdateWorkspaceTodoStatusResponse { todo, open_total }))
}

pub(crate) async fn resolve_workspace_todo(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, todo_id)): Path<(String, String)>,
    body: Option<Json<UpdateWorkspaceTodoStatusRequest>>,
) -> Result<Json<UpdateWorkspaceTodoStatusResponse>, AppHttpError> {
    update_workspace_todo_status_inner(
        s,
        headers,
        ws_id,
        todo_id,
        body.map(|b| b.0).unwrap_or_default(),
        TodoStatus::Resolved,
        TodoResolutionKind::ManualResolve,
    )
    .await
}

pub(crate) async fn dismiss_workspace_todo(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((ws_id, todo_id)): Path<(String, String)>,
    body: Option<Json<UpdateWorkspaceTodoStatusRequest>>,
) -> Result<Json<UpdateWorkspaceTodoStatusResponse>, AppHttpError> {
    update_workspace_todo_status_inner(
        s,
        headers,
        ws_id,
        todo_id,
        body.map(|b| b.0).unwrap_or_default(),
        TodoStatus::Dismissed,
        TodoResolutionKind::ManualDismiss,
    )
    .await
}
