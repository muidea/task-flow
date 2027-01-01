use crate::{
    builtin_git::WorkspaceFileOp,
    control_http::{
        AppHttpError, HttpState, check_admin_auth, commit_and_maybe_dispatch_workspace_files,
        execute_prepared_workspace_turn, notify_task_item_created_preferring,
        prepare_workspace_turn_preflight,
    },
    draft_triage::{
        execute_draft_triage_with_context, parse_draft_directives, run_l1_rules_triage,
        test_triage_settings,
    },
    hosting_proxy::{HOSTING_PROXY_INPUT, ProxyInputMsg},
    messages::{
        TaskItemActionMsg, WorkspaceDispatchNextMsg, WorkspaceSchedulableEvent, decode_reply,
    },
    state_ledger::CONTROL_WORKSPACES_DISPATCH_NEXT,
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
    routing::{get, patch, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use chrono::{DateTime, Utc};
use modorch::{ComponentRef, Destination, MessageOptions, PublishPolicy, ServiceHandle};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    path::Path as FsPath,
    sync::Arc,
    time::Duration,
};
use taskflow_proto::{
    AttachmentHandoverStatus, BatchDraftActionRequest, BatchDraftActionResponse,
    BatchDraftSkippedItem, CompleteDraftRequest, CreateDraftIngestTokenRequest,
    CreateDraftIngestTokenResponse, CreateDraftRequest, CreateTaskItemRequest,
    CreateWorkTaskRequest, DispatchDraftRequest, DispatchDraftResponse, DraftAttachment,
    DraftBatchAction, DraftCleanupPreviewResponse, DraftCleanupRequest, DraftCleanupResponse,
    DraftCleanupSettings, DraftDispatchAudit, DraftDispatchConsistencyReport, DraftDispatchMode,
    DraftDomain, DraftEntry, DraftKind, DraftListQuery, DraftListResponse, DraftMatchCandidate,
    DraftSource, DraftStatus, DraftTriageSettings, ExecutionDriverMode, FollowupDraftRequest,
    FollowupDraftResponse, GitRepoSource, IngestDraftRequest, IngestDraftResponse,
    MergeDraftsRequest, NodeHealthStatus, PatchDraftIngestTokenRequest, PatchDraftRequest,
    PatchTaskItemRequest, RematchDraftsMode, RematchDraftsRequest, RematchDraftsResponse,
    ReopenDraftRequest, RerouteDraftRequest, RerouteDraftResponse, RetriageDraftRequest,
    SubmitWorkspaceTurnRequest, SubsessionReclaimStatus, TaskFlowError, TaskFlowResult,
    TaskItemAction, TaskItemActionRequest, TaskItemStatus, TaskPriority,
    TestDraftTriageSettingsResponse, TriggerDraftResponse, UpdateDraftCleanupSettingsRequest,
    UpdateDraftTriageSettingsRequest, UpdateRole, Workspace, WorkspaceInputAck,
    WorkspaceInputCommand, WorkspaceInputPayload, WorkspaceListQuery, WorkspaceStatus,
    build_content_disposition_attachment, is_ephemeral_draft_session_key,
    sanitize_attachment_filename,
    topics::{CONTROL_ITEMS_ACTION, WORKSPACE_SCHEDULABLE},
};
use taskflow_storage::{
    AtomicAcpTurnDraftDispatch, AtomicDraftFollowupInput, AtomicWorkTaskDraftDispatch,
    AttachmentHandoverUpdate, CreateDraftRecord, DraftDispatchRecord, MAX_DRAFT_ATTACHMENTS_COUNT,
    MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64, MAX_DRAFT_RAW_CONTENT_BYTES, NewDraftAttachmentRecord,
    TaskFlowRepo,
};
use tokio::sync::Mutex;
use uuid::Uuid;

const MAX_ATTACHMENT_BYTES: usize = 20 * 1024 * 1024;
const MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES: usize = MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64 as usize;
const MAX_DRAFT_BODY_LIMIT: usize = 64 * 1024 * 1024;
const MAX_INGEST_INFLIGHT_PER_TOKEN: usize = 4;

pub(crate) fn draft_routes() -> Router<HttpState> {
    Router::new()
        .route(
            "/api/v1/drafts",
            get(list_drafts)
                .post(create_draft)
                .layer(DefaultBodyLimit::max(MAX_DRAFT_BODY_LIMIT)),
        )
        .route(
            "/api/v1/drafts/triage-settings",
            get(get_triage_settings).put(put_triage_settings),
        )
        .route(
            "/api/v1/drafts/triage-settings/test",
            post(post_test_triage),
        )
        .route(
            "/api/v1/drafts/ingest-tokens",
            get(list_ingest_tokens).post(create_ingest_token),
        )
        .route(
            "/api/v1/drafts/ingest-tokens/{token_id}",
            patch(patch_ingest_token).delete(delete_ingest_token),
        )
        .route(
            "/api/v1/drafts/ingest-tokens/{token_id}/rotate",
            post(rotate_ingest_token),
        )
        .route("/api/v1/drafts/merge", post(merge_drafts))
        .route("/api/v1/drafts/batch", post(batch_draft_action))
        .route("/api/v1/drafts/rematch", post(rematch_drafts))
        .route("/api/v1/drafts/consistency", get(get_draft_consistency))
        .route(
            "/api/v1/drafts/consistency/reconcile",
            post(reconcile_draft_consistency),
        )
        .route(
            "/api/v1/drafts/cleanup/preview",
            post(preview_cleanup_drafts),
        )
        .route("/api/v1/drafts/cleanup", post(execute_cleanup_drafts))
        .route(
            "/api/v1/drafts/cleanup-settings",
            get(get_cleanup_settings).put(put_cleanup_settings),
        )
        .route(
            "/api/v1/drafts/{draft_id}",
            get(get_draft).patch(patch_draft).delete(delete_draft),
        )
        .route("/api/v1/drafts/{draft_id}/triage", post(retriage_draft))
        .route("/api/v1/drafts/{draft_id}/dispatch", post(dispatch_draft))
        .route("/api/v1/drafts/{draft_id}/reroute", post(reroute_draft))
        .route("/api/v1/drafts/{draft_id}/trigger", post(trigger_draft))
        .route("/api/v1/drafts/{draft_id}/followup", post(followup_draft))
        .route("/api/v1/drafts/{draft_id}/complete", post(complete_draft))
        .route("/api/v1/drafts/{draft_id}/reopen", post(reopen_draft))
        .route(
            "/api/v1/drafts/{draft_id}/attachments",
            post(upload_draft_attachments).layer(DefaultBodyLimit::max(MAX_DRAFT_BODY_LIMIT)),
        )
        .route(
            "/api/v1/drafts/{draft_id}/attachments/{att_id}",
            get(download_or_preview_attachment).delete(delete_draft_attachment),
        )
        .route(
            "/api/v1/ingest/drafts",
            post(ingest_external_draft).layer(DefaultBodyLimit::max(MAX_DRAFT_BODY_LIMIT)),
        )
}

pub(crate) struct DispatchDraftGuard {
    set: Arc<Mutex<HashSet<String>>>,
    draft_id: String,
}

impl DispatchDraftGuard {
    async fn acquire(set: Arc<Mutex<HashSet<String>>>, draft_id: &str) -> TaskFlowResult<Self> {
        let mut g = set.lock().await;
        if !g.insert(draft_id.to_string()) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{draft_id}' dispatch is already in progress"
            )));
        }
        drop(g);
        Ok(Self {
            set,
            draft_id: draft_id.to_string(),
        })
    }
}

impl Drop for DispatchDraftGuard {
    fn drop(&mut self) {
        if let Ok(mut g) = self.set.try_lock() {
            g.remove(&self.draft_id);
        } else {
            let set = self.set.clone();
            let draft_id = self.draft_id.clone();
            tokio::spawn(async move {
                set.lock().await.remove(&draft_id);
            });
        }
    }
}

pub(crate) async fn acquire_sorted_draft_guards(
    set: Arc<Mutex<HashSet<String>>>,
    draft_ids: &[String],
) -> TaskFlowResult<Vec<DispatchDraftGuard>> {
    let mut ids: Vec<String> = draft_ids
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    ids.sort();
    ids.dedup();

    let mut g = set.lock().await;
    for id in &ids {
        if g.contains(id) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{id}' dispatch is already in progress"
            )));
        }
    }
    for id in &ids {
        g.insert(id.clone());
    }
    drop(g);

    Ok(ids
        .into_iter()
        .map(|draft_id| DispatchDraftGuard {
            set: set.clone(),
            draft_id,
        })
        .collect())
}

struct IngestInflightGuard {
    map: Arc<Mutex<HashMap<String, usize>>>,
    token_id: String,
}

impl IngestInflightGuard {
    async fn acquire(
        map: Arc<Mutex<HashMap<String, usize>>>,
        token_id: &str,
    ) -> TaskFlowResult<Self> {
        let mut g = map.lock().await;
        let cur = g.get(token_id).copied().unwrap_or(0);
        if cur >= MAX_INGEST_INFLIGHT_PER_TOKEN {
            return Err(TaskFlowError::Conflict(format!(
                "too many concurrent ingest requests for token '{token_id}'"
            )));
        }
        g.insert(token_id.to_string(), cur + 1);
        drop(g);
        Ok(Self {
            map,
            token_id: token_id.to_string(),
        })
    }
}

impl Drop for IngestInflightGuard {
    fn drop(&mut self) {
        let decrement = |g: &mut HashMap<String, usize>, id: &str| {
            if let Some(v) = g.get_mut(id) {
                if *v <= 1 {
                    g.remove(id);
                } else {
                    *v -= 1;
                }
            }
        };
        if let Ok(mut g) = self.map.try_lock() {
            decrement(&mut g, &self.token_id);
        } else {
            let map = self.map.clone();
            let token_id = self.token_id.clone();
            tokio::spawn(async move {
                let mut g = map.lock().await;
                if let Some(v) = g.get_mut(&token_id) {
                    if *v <= 1 {
                        g.remove(&token_id);
                    } else {
                        *v -= 1;
                    }
                }
            });
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct ParsedMultipartForm {
    pub(crate) fields: HashMap<String, String>,
    pub(crate) files: Vec<MultipartFilePart>,
}

#[derive(Debug, Clone)]
pub(crate) struct MultipartFilePart {
    pub(crate) filename: String,
    pub(crate) content_type: String,
    pub(crate) data: Vec<u8>,
}

fn find_subslice(hay: &[u8], needle: &[u8], start: usize) -> Option<usize> {
    if needle.is_empty() || start + needle.len() > hay.len() {
        return None;
    }
    hay[start..]
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|pos| start + pos)
}

fn split_header_params_unquoted(input: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let bytes = input.as_bytes();
    let mut start = 0usize;
    let mut in_quotes = false;
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_quotes = false;
            }
        } else if b == b'"' {
            in_quotes = true;
        } else if b == b';' {
            parts.push(&input[start..i]);
            start = i + 1;
        }
    }
    parts.push(&input[start..]);
    parts
}

fn unquote_param_value(raw: &str) -> String {
    let t = raw.trim();
    if t.len() >= 2 && t.starts_with('"') && t.ends_with('"') {
        let inner = &t[1..t.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\'
                && let Some(next) = chars.next()
            {
                out.push(next);
            } else {
                out.push(c);
            }
        }
        out
    } else {
        t.to_string()
    }
}

fn decode_rfc5987_value(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let encoded = if let Some((_, rest)) = trimmed.split_once("''") {
        rest
    } else {
        trimmed
    };
    let mut bytes = Vec::with_capacity(encoded.len());
    let b = encoded.as_bytes();
    let mut i = 0usize;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Ok(hex) = std::str::from_utf8(&b[i + 1..i + 3])
            && let Ok(val) = u8::from_str_radix(hex, 16)
        {
            bytes.push(val);
            i += 3;
            continue;
        }
        bytes.push(b[i]);
        i += 1;
    }
    String::from_utf8(bytes).ok()
}

fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    for param in split_header_params_unquoted(content_type)
        .into_iter()
        .skip(1)
    {
        let p = param.trim();
        if let Some((k, v)) = p.split_once('=')
            && k.trim().eq_ignore_ascii_case("boundary")
        {
            let cleaned = unquote_param_value(v).trim().to_string();
            if !cleaned.is_empty() && cleaned.len() <= 128 {
                return Some(cleaned);
            }
        }
    }
    None
}

fn parse_disposition_params(header_val: &str) -> (Option<String>, Option<String>, bool) {
    let mut field_name = None;
    let mut filename = None;
    let mut filename_ext = None;
    let mut had_filename = false;

    for part in split_header_params_unquoted(header_val).into_iter().skip(1) {
        let p = part.trim();
        if let Some((k, v)) = p.split_once('=') {
            let key = k.trim();
            if key.eq_ignore_ascii_case("name") {
                field_name = Some(unquote_param_value(v));
            } else if key.eq_ignore_ascii_case("filename") {
                had_filename = true;
                filename = Some(unquote_param_value(v));
            } else if key.eq_ignore_ascii_case("filename*") {
                had_filename = true;
                if let Some(decoded) = decode_rfc5987_value(v) {
                    filename_ext = Some(decoded);
                }
            }
        }
    }

    let chosen_filename = filename_ext
        .filter(|s| !s.is_empty())
        .or_else(|| filename.filter(|s| !s.is_empty()));
    (field_name, chosen_filename, had_filename)
}

/// Find the next valid RFC 7578 boundary delimiter match at or after `from`.
/// Returns `(delim_start_index, preceding_newline_len)`.
fn find_valid_boundary(
    body: &[u8],
    delimiter: &[u8],
    from: usize,
    is_first: bool,
) -> Option<(usize, usize)> {
    let mut cursor = from;
    while let Some(pos) = find_subslice(body, delimiter, cursor) {
        let pre_len = if is_first && pos == 0 {
            0usize
        } else if pos >= 2 && &body[pos - 2..pos] == b"\r\n" {
            2usize
        } else if pos >= 1 && body[pos - 1] == b'\n' {
            1usize
        } else {
            cursor = pos + 1;
            continue;
        };

        let mut after = pos + delimiter.len();
        if body[after..].starts_with(b"--") {
            return Some((pos, pre_len));
        }
        while after < body.len() && matches!(body[after], b' ' | b'\t') {
            after += 1;
        }
        if body[after..].starts_with(b"\r\n") || body[after..].starts_with(b"\n") {
            return Some((pos, pre_len));
        }
        cursor = pos + 1;
    }
    None
}

/// Pure-Rust RFC 7578 `multipart/form-data` parser requiring zero extra crate dependencies.
pub(crate) fn parse_multipart_form_data(
    content_type: &str,
    body: &[u8],
) -> TaskFlowResult<ParsedMultipartForm> {
    let boundary = extract_multipart_boundary(content_type).ok_or_else(|| {
        TaskFlowError::InvalidRequest("missing multipart boundary in Content-Type".into())
    })?;
    let delimiter = format!("--{boundary}").into_bytes();
    let mut form = ParsedMultipartForm::default();

    let (mut pos, _) = find_valid_boundary(body, &delimiter, 0, true).ok_or_else(|| {
        TaskFlowError::InvalidRequest("invalid multipart payload: boundary not found".into())
    })?;

    loop {
        let after_delim = pos + delimiter.len();
        if body[after_delim..].starts_with(b"--") {
            break;
        }
        let mut line_scan = after_delim;
        while line_scan < body.len() && matches!(body[line_scan], b' ' | b'\t') {
            line_scan += 1;
        }
        let part_start = if body[line_scan..].starts_with(b"\r\n") {
            line_scan + 2
        } else if body[line_scan..].starts_with(b"\n") {
            line_scan + 1
        } else {
            return Err(TaskFlowError::InvalidRequest(
                "malformed multipart part separator".into(),
            ));
        };

        let (next_delim, pre_nl_len) = find_valid_boundary(body, &delimiter, part_start, false)
            .ok_or_else(|| TaskFlowError::InvalidRequest("unterminated multipart body".into()))?;
        let part_end = next_delim.saturating_sub(pre_nl_len);
        if part_end < part_start {
            return Err(TaskFlowError::InvalidRequest(
                "malformed multipart part boundary".into(),
            ));
        }
        let raw_part = &body[part_start..part_end];

        let crlf_sep = find_subslice(raw_part, b"\r\n\r\n", 0).map(|i| (i, 4usize));
        let lf_sep = find_subslice(raw_part, b"\n\n", 0).map(|i| (i, 2usize));
        let (sep, sep_len) = match (crlf_sep, lf_sep) {
            (Some(a), Some(b)) => {
                if a.0 <= b.0 {
                    a
                } else {
                    b
                }
            }
            (Some(a), None) => a,
            (None, Some(b)) => b,
            (None, None) => {
                return Err(TaskFlowError::InvalidRequest(
                    "malformed multipart headers".into(),
                ));
            }
        };
        let hdr_bytes = &raw_part[..sep];
        let data_bytes = &raw_part[sep + sep_len..];

        let hdr_text = std::str::from_utf8(hdr_bytes).map_err(|_| {
            TaskFlowError::InvalidRequest("multipart headers are not valid UTF-8".into())
        })?;
        let mut field_name: Option<String> = None;
        let mut filename: Option<String> = None;
        let mut had_filename = false;
        let mut part_ct = "application/octet-stream".to_string();

        for line in hdr_text.lines() {
            let line = line.trim_end_matches('\r');
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case("content-disposition") {
                    let (n, f, hf) = parse_disposition_params(v);
                    field_name = n;
                    filename = f;
                    had_filename = hf;
                } else if k.trim().eq_ignore_ascii_case("content-type") {
                    let ct = v.trim();
                    if !ct.is_empty() {
                        part_ct = ct.to_string();
                    }
                }
            }
        }

        if had_filename {
            if let Some(fname) = filename {
                if form.files.len() >= MAX_DRAFT_ATTACHMENTS_COUNT {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "too many multipart attachments (max {MAX_DRAFT_ATTACHMENTS_COUNT})"
                    )));
                }
                form.files.push(MultipartFilePart {
                    filename: sanitize_attachment_filename(&fname),
                    content_type: part_ct,
                    data: data_bytes.to_vec(),
                });
            } else if !data_bytes.is_empty() {
                if form.files.len() >= MAX_DRAFT_ATTACHMENTS_COUNT {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "too many multipart attachments (max {MAX_DRAFT_ATTACHMENTS_COUNT})"
                    )));
                }
                form.files.push(MultipartFilePart {
                    filename: "attachment.bin".to_string(),
                    content_type: part_ct,
                    data: data_bytes.to_vec(),
                });
            }
        } else if let Some(name) = field_name {
            let text = String::from_utf8_lossy(data_bytes).into_owned();
            form.fields.insert(name, text);
        }

        pos = next_delim;
    }

    Ok(form)
}

fn sha256_hex_bytes(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    let d = h.finalize();
    d.iter().map(|b| format!("{b:02x}")).collect()
}

fn is_valid_mime_token(mime_base: &str) -> bool {
    let Some((major, minor)) = mime_base.split_once('/') else {
        return false;
    };
    let valid_part = |s: &str| {
        !s.is_empty()
            && s.len() <= 64
            && s.bytes().all(|b| {
                b.is_ascii_alphanumeric()
                    || matches!(
                        b,
                        b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
                    )
            })
    };
    valid_part(major) && valid_part(minor) && HeaderValue::from_str(mime_base).is_ok()
}

fn is_active_dangerous_mime(mime_base: &str) -> bool {
    matches!(
        mime_base,
        "text/html"
            | "application/xhtml+xml"
            | "image/svg+xml"
            | "text/xml"
            | "application/xml"
            | "text/javascript"
            | "application/javascript"
    )
}

fn infer_safe_mime_type(provided: &str, filename: &str) -> String {
    let clean = provided
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !clean.is_empty() && clean != "application/octet-stream" && is_valid_mime_token(&clean) {
        if is_active_dangerous_mime(&clean) {
            return "application/octet-stream".to_string();
        }
        return clean;
    }
    let ext = FsPath::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "txt" | "log" | "md" => "text/plain; charset=utf-8",
        "json" => "application/json",
        "csv" => "text/csv",
        _ => "application/octet-stream",
    }
    .to_string()
}

fn validate_raw_content_bounds(raw_content: &str) -> TaskFlowResult<()> {
    if raw_content.len() > MAX_DRAFT_RAW_CONTENT_BYTES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "draft raw_content exceeds {} KiB limit",
            MAX_DRAFT_RAW_CONTENT_BYTES / 1024
        )));
    }
    Ok(())
}

fn prevalidate_uploaded_attachments(
    existing_count: usize,
    existing_total_bytes: usize,
    files: &[MultipartFilePart],
) -> TaskFlowResult<()> {
    if existing_count.saturating_add(files.len()) > MAX_DRAFT_ATTACHMENTS_COUNT {
        return Err(TaskFlowError::InvalidRequest(format!(
            "draft exceeds maximum {MAX_DRAFT_ATTACHMENTS_COUNT} attachments"
        )));
    }
    let mut running_total = existing_total_bytes;
    for f in files {
        if f.data.len() > MAX_ATTACHMENT_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "attachment '{}' exceeds {} MiB limit",
                f.filename,
                MAX_ATTACHMENT_BYTES / (1024 * 1024)
            )));
        }
        running_total = running_total.saturating_add(f.data.len());
        if running_total > MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "draft total attachments exceed {} MiB limit",
                MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES / (1024 * 1024)
            )));
        }
    }
    Ok(())
}

fn store_attachment_bytes_on_disk(
    base_dir: &FsPath,
    draft_id: &str,
    attachment_id: &str,
    bytes: &[u8],
) -> TaskFlowResult<String> {
    let clean_draft = sanitize_attachment_filename(draft_id);
    let clean_att = sanitize_attachment_filename(attachment_id);
    let rel = format!("{clean_draft}/{clean_att}");
    let draft_dir = base_dir.join(&clean_draft);
    std::fs::create_dir_all(&draft_dir)
        .map_err(|e| TaskFlowError::Internal(format!("create draft attachment dir failed: {e}")))?;
    let target = draft_dir.join(&clean_att);
    std::fs::write(&target, bytes)
        .map_err(|e| TaskFlowError::Internal(format!("write draft attachment failed: {e}")))?;
    Ok(rel)
}

fn remove_local_attachments(base_dir: &FsPath, rel_paths: &[String]) {
    let mut dirs = HashSet::new();
    for rel in rel_paths {
        let p = base_dir.join(rel);
        let _ = std::fs::remove_file(&p);
        if let Some(parent) = p.parent() {
            dirs.insert(parent.to_path_buf());
        }
    }
    for dir in dirs {
        if dir != base_dir {
            let _ = std::fs::remove_dir(&dir);
        }
    }
}

fn stage_copied_attachments(base_dir: &FsPath, pairs: &[(String, String)]) -> TaskFlowResult<()> {
    let mut created_dsts: Vec<String> = Vec::with_capacity(pairs.len());
    for (src_rel, dst_rel) in pairs {
        let src = base_dir.join(src_rel);
        if !src.exists() {
            remove_local_attachments(base_dir, &created_dsts);
            return Err(TaskFlowError::Internal(format!(
                "source draft attachment file '{src_rel}' is missing on disk"
            )));
        }
        let dst = base_dir.join(dst_rel);
        if let Some(parent) = dst.parent()
            && let Err(e) = std::fs::create_dir_all(parent)
        {
            remove_local_attachments(base_dir, &created_dsts);
            return Err(TaskFlowError::Internal(format!(
                "create merged attachment dir failed: {e}"
            )));
        }
        if let Err(e) = std::fs::copy(&src, &dst) {
            remove_local_attachments(base_dir, &created_dsts);
            return Err(TaskFlowError::Internal(format!(
                "copy merged attachment failed: {e}"
            )));
        }
        created_dsts.push(dst_rel.clone());
    }
    Ok(())
}

async fn save_uploaded_attachments(
    s: &HttpState,
    draft_id: &str,
    existing_count: usize,
    existing_total_bytes: usize,
    files: Vec<MultipartFilePart>,
) -> TaskFlowResult<Vec<DraftAttachment>> {
    prevalidate_uploaded_attachments(existing_count, existing_total_bytes, &files)?;

    let mut saved: Vec<DraftAttachment> = Vec::with_capacity(files.len());
    let mut written_rels: Vec<String> = Vec::with_capacity(files.len());
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    for f in files {
        let att_id = format!(
            "ATT-{}",
            Uuid::new_v4().simple().to_string()[..8].to_ascii_uppercase()
        );
        let safe_name = sanitize_attachment_filename(&f.filename);
        let mime_type = infer_safe_mime_type(&f.content_type, &safe_name);
        let sha256 = sha256_hex_bytes(&f.data);
        let size_bytes = f.data.len() as u64;
        let rel = match store_attachment_bytes_on_disk(
            &s.draft_attachments_dir,
            draft_id,
            &att_id,
            &f.data,
        ) {
            Ok(r) => {
                written_rels.push(r.clone());
                r
            }
            Err(e) => {
                for old in &saved {
                    let _ = lease
                        .delete_draft_attachment(draft_id, &old.attachment_id)
                        .await;
                }
                remove_local_attachments(&s.draft_attachments_dir, &written_rels);
                return Err(e);
            }
        };
        match lease
            .add_draft_attachment(NewDraftAttachmentRecord {
                attachment_id: Some(att_id),
                draft_id: draft_id.to_string(),
                original_filename: safe_name,
                mime_type,
                size_bytes,
                sha256,
                storage_rel_path: rel,
            })
            .await
        {
            Ok(att) => saved.push(att),
            Err(e) => {
                for old in &saved {
                    let _ = lease
                        .delete_draft_attachment(draft_id, &old.attachment_id)
                        .await;
                }
                remove_local_attachments(&s.draft_attachments_dir, &written_rels);
                return Err(e);
            }
        }
    }
    Ok(saved)
}

fn parse_tags_field(raw: &str) -> Vec<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if trimmed.starts_with('[')
        && let Ok(v) = serde_json::from_str::<Vec<String>>(trimmed)
    {
        return v;
    }
    trimmed
        .split([',', '，'])
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn build_draft_handover_markdown(
    draft: &DraftEntry,
    handover_files: &[(String, String)],
) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "# [{}] {}\n\n",
        draft.draft_id,
        draft.title.as_deref().unwrap_or("临时草案交接")
    ));
    out.push_str(&format!(
        "- 来源: `{}`\n- 领域 / 类型: `{}` / `{}`\n- 优先级: `{}`\n",
        draft.source.as_str(),
        draft.domain.map(|d| d.as_str()).unwrap_or("WORK"),
        draft.kind.map(|k| k.as_str()).unwrap_or("NOTE"),
        draft.priority.map(|p| p.as_str()).unwrap_or("P2"),
    ));
    if !draft.tags.is_empty() {
        out.push_str(&format!("- 标签: {}\n", draft.tags.join(", ")));
    }
    if let Some(provider) = draft.triage_provider {
        out.push_str(&format!("- 整理引擎: `{}`\n", provider.as_str()));
    }
    if let Some(ref ext) = draft.external_ref {
        out.push_str(&format!("- 外部参考号: `{ext}`\n"));
    }
    out.push('\n');
    if let Some(ref origin) = draft.origin {
        out.push_str("## 跨工作区交接来源\n\n");
        let origin_label = match origin.origin_workspace_name.as_deref() {
            Some(name) if !name.trim().is_empty() => {
                format!("{} (`{}`)", name.trim(), origin.origin_workspace_id)
            }
            _ => format!("`{}`", origin.origin_workspace_id),
        };
        out.push_str(&format!("- 来源工作区: {origin_label}\n"));
        if let Some(ref tid) = origin.origin_task_id {
            out.push_str(&format!("- 来源任务: `{tid}`\n"));
        }
        if let Some(ref iid) = origin.origin_item_id {
            out.push_str(&format!("- 来源执行项: `{iid}`\n"));
        }
        if let Some(ref sk) = origin.origin_session_key {
            out.push_str(&format!("- 来源会话: `{sk}`\n"));
        }
        if let Some(tidx) = origin.origin_turn_index {
            out.push_str(&format!("- 来源轮次: `#{tidx}`\n"));
        }
        if let Some(ref ch) = origin.source_channel {
            out.push_str(&format!("- 触发通道: `{ch}`\n"));
        }
        out.push_str(&format!("- 交接链深: `{}`\n", origin.handoff_depth));
        if let Some(ref hint) = origin.target_workspace_hint {
            out.push_str(&format!("- 建议目标工作区: `{hint}`\n"));
        }
        if !origin.reason_outside_workspace.trim().is_empty() {
            out.push_str(&format!(
                "- 需跨工作区收口原因: {}\n",
                origin.reason_outside_workspace.trim()
            ));
        }
        out.push('\n');
    }
    if let Some(ref summary) = draft.organized_summary {
        out.push_str("## 整理摘要\n\n");
        out.push_str(summary);
        out.push_str("\n\n");
    }
    let real_action_items: Vec<(usize, &str)> = draft
        .action_items
        .iter()
        .enumerate()
        .filter_map(|(idx, item)| {
            let clean = item.trim();
            if !clean.is_empty() && !crate::draft_triage::is_synthetic_l1_dispatch_hint(clean) {
                Some((idx, clean))
            } else {
                None
            }
        })
        .collect();
    if !real_action_items.is_empty() {
        out.push_str("## 行动项\n\n");
        for (idx, item) in real_action_items {
            let mark = if draft.action_items_done.get(idx).copied().unwrap_or(false) {
                "x"
            } else {
                " "
            };
            out.push_str(&format!("- [{mark}] {item}\n"));
        }
        out.push('\n');
    }
    if !handover_files.is_empty() {
        out.push_str("## 交接附件清单\n\n");
        for (orig, rel) in handover_files {
            out.push_str(&format!("- `{orig}` -> `{rel}`\n"));
        }
        out.push('\n');
    }
    out.push_str("## 原始记录（只读留存）\n\n");
    out.push_str(&draft.raw_content);
    out.push('\n');
    out
}

fn is_image_handover_path(rel: &str) -> bool {
    let lower = rel.trim().to_ascii_lowercase();
    [".png", ".jpg", ".jpeg", ".webp", ".gif"]
        .iter()
        .any(|ext| lower.ends_with(ext))
}

fn build_dispatched_prompt(
    draft: &DraftEntry,
    handover_rel_paths: &[String],
    retained_filenames: &[String],
) -> String {
    let mut p = format!(
        "【来自 L0 临时草案 {} 的正式分派】\n标题：{}\n",
        draft.draft_id,
        draft.title.as_deref().unwrap_or("（未命名）")
    );
    let mut meta_line = format!(
        "分类：{} / {} · 优先级：{}",
        draft.domain.map(|d| d.as_str()).unwrap_or("WORK"),
        draft.kind.map(|k| k.as_str()).unwrap_or("NOTE"),
        draft.priority.map(|pr| pr.as_str()).unwrap_or("P2"),
    );
    if !draft.tags.is_empty() {
        meta_line.push_str(&format!(" · 标签：{}", draft.tags.join(", ")));
    }
    p.push_str(&meta_line);
    p.push('\n');
    if let Some(ref summary) = draft.organized_summary {
        let s = summary.trim();
        if !s.is_empty() && !s.starts_with("[L1 规则整理]") {
            p.push_str(&format!("整理摘要：{s}\n"));
        }
    }
    let real_action_items: Vec<&str> = draft
        .action_items
        .iter()
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && !crate::draft_triage::is_synthetic_l1_dispatch_hint(s))
        .collect();
    if !real_action_items.is_empty() {
        p.push_str("建议行动项：\n");
        for (i, item) in real_action_items.iter().enumerate() {
            p.push_str(&format!("{}. {item}\n", i + 1));
        }
    }
    if !handover_rel_paths.is_empty() {
        p.push_str("已交接工作区文件清单（相对工作区根目录）：\n");
        for rel in handover_rel_paths {
            p.push_str(&format!("- {rel}\n"));
        }
        if handover_rel_paths
            .iter()
            .any(|rel| is_image_handover_path(rel))
        {
            p.push_str("提示：请先查看上述已交接的图片附件，再结合需求与代码上下文执行。\n");
        }
    } else if !retained_filenames.is_empty() {
        p.push_str(
            "注意：目标工作区为外部 Git 仓库，以下附件已保留在 Control 控制台供人工按需下载，工作区本地目录中不会自动生成：\n",
        );
        for name in retained_filenames {
            p.push_str(&format!("- {name}\n"));
        }
    }
    p.push_str(&format!("\n原始记录全文：\n{}", draft.raw_content));
    p
}

// -----------------------------------------------------------------------------
// Admin Draft APIs
// -----------------------------------------------------------------------------

async fn list_drafts(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<DraftListQuery>,
) -> Result<Json<DraftListResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_drafts(&q).await?))
}

async fn get_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
) -> Result<Json<DraftEntry>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_draft(&draft_id).await?))
}

fn parse_opt_bool_field(field_name: &str, val: Option<&String>) -> TaskFlowResult<Option<bool>> {
    let Some(raw) = val else {
        return Ok(None);
    };
    let v = raw.trim().to_ascii_lowercase();
    if v.is_empty() {
        return Ok(None);
    }
    match v.as_str() {
        "true" | "1" | "yes" => Ok(Some(true)),
        "false" | "0" | "no" => Ok(Some(false)),
        _ => Err(TaskFlowError::InvalidRequest(format!(
            "invalid boolean value '{raw}' for field '{field_name}'"
        ))),
    }
}

fn parse_opt_dispatch_mode_field(
    val: Option<&String>,
) -> TaskFlowResult<Option<DraftDispatchMode>> {
    let Some(raw) = val else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    DraftDispatchMode::parse(trimmed).map(Some).ok_or_else(|| {
        TaskFlowError::InvalidRequest(format!("invalid dispatch_mode value '{trimmed}'"))
    })
}

struct DraftSubmissionPlan {
    workspaces: Vec<Workspace>,
    catalog_rev: i64,
    locked_ws: Option<(Workspace, f32, String)>,
    initial_candidates: Vec<DraftMatchCandidate>,
    initial_match_reason: Option<String>,
    should_direct_dispatch: bool,
    dispatch_mode: DraftDispatchMode,
    trigger_immediately: bool,
    notices: Vec<String>,
}

struct DraftSubmissionOptions<'a> {
    raw_content: &'a str,
    workspace_id: Option<&'a str>,
    dispatch_immediately: Option<bool>,
    dispatch_mode: Option<DraftDispatchMode>,
    trigger_immediately: Option<bool>,
    strict_prefix: Option<bool>,
    token_allow_direct_dispatch: Option<bool>,
}

async fn resolve_draft_submission_plan(
    lease: &TaskFlowRepo,
    opts: DraftSubmissionOptions<'_>,
) -> Result<DraftSubmissionPlan, AppHttpError> {
    let DraftSubmissionOptions {
        raw_content,
        workspace_id: req_workspace_id,
        dispatch_immediately: req_dispatch_immediately,
        dispatch_mode: req_dispatch_mode,
        trigger_immediately: req_trigger_immediately,
        strict_prefix: req_strict_prefix,
        token_allow_direct_dispatch,
    } = opts;
    if let Some(m) = req_dispatch_mode
        && !matches!(m, DraftDispatchMode::WorkTask | DraftDispatchMode::AcpTurn)
    {
        return Err(TaskFlowError::InvalidRequest(
            "dispatch_mode on draft submission only supports WORK_TASK or ACP_TURN".into(),
        )
        .into());
    }

    let workspaces = lease
        .list_workspaces(&WorkspaceListQuery::default())
        .await?;
    let catalog_rev = lease.get_workspace_catalog_rev().await.unwrap_or(1);
    let parsed = parse_draft_directives(raw_content, &workspaces);
    let strict = req_strict_prefix.unwrap_or(false);

    let dispatch_mode = req_dispatch_mode
        .or(parsed.command_dispatch_mode)
        .unwrap_or(DraftDispatchMode::WorkTask);
    let trigger_immediately = req_trigger_immediately.unwrap_or(true);

    let explicit_ws = match req_workspace_id.map(str::trim).filter(|s| !s.is_empty()) {
        Some(ws_id) => {
            let ws = lease.get_workspace(ws_id).await.map_err(|e| match e {
                TaskFlowError::NotFound(_) => {
                    TaskFlowError::InvalidRequest(format!("workspace '{ws_id}' not found"))
                }
                other => other,
            })?;
            Some(ws)
        }
        None => None,
    };

    let mut notices: Vec<String> = Vec::new();
    let mut locked_ws: Option<(Workspace, f32, String)> = None;
    let mut initial_candidates: Vec<DraftMatchCandidate> = Vec::new();
    let mut initial_match_reason: Option<String> = None;
    let mut should_direct_dispatch = false;

    if let Some(ws) = explicit_ws {
        let mut prefix_conflict_with_explicit = false;
        if let Some((ref p_id, ref p_name, _, _)) = parsed.resolved_workspace
            && p_id != &ws.workspace_id
        {
            prefix_conflict_with_explicit = true;
            if strict {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "explicit workspace_id '{}' ({}) conflicts with text directive target '{}' ({p_id})",
                    ws.workspace_id, ws.name, p_name
                ))
                .into());
            }
            notices.push(format!(
                "已按显式指定工作区「{} ({})」绑定，已忽略正文前导符指向的「{} ({})」",
                ws.name, ws.workspace_id, p_name, p_id
            ));
        }
        if parsed.has_conflict || parsed.has_ambiguity || parsed.has_explicit_unmatched {
            prefix_conflict_with_explicit = true;
            if strict {
                return Err(TaskFlowError::InvalidRequest(parsed.notices.join("；")).into());
            }
            notices.extend(parsed.notices.clone());
        }

        let prefix_direct = parsed.at_direct_execute
            || parsed.hash_bang_direct_execute
            || parsed.command_direct_execute;
        should_direct_dispatch = if prefix_conflict_with_explicit {
            req_dispatch_immediately == Some(true)
        } else {
            req_dispatch_immediately.unwrap_or(prefix_direct)
        };

        let reason = "提交显式指定目标工作区".to_string();
        initial_candidates.push(DraftMatchCandidate {
            workspace_id: ws.workspace_id.clone(),
            workspace_name: ws.name.clone(),
            confidence: 1.0,
            reason: reason.clone(),
        });
        initial_match_reason = Some(reason.clone());
        locked_ws = Some((ws, 1.0, reason));
    } else if parsed.has_conflict || parsed.has_ambiguity {
        for (ws_id, ws_name) in parsed.conflict_candidates.iter().take(3) {
            initial_candidates.push(DraftMatchCandidate {
                workspace_id: ws_id.clone(),
                workspace_name: ws_name.clone(),
                confidence: 0.75,
                reason: "前导符存在冲突或歧义，请确认目标工作区".to_string(),
            });
        }
        let msg = parsed.notices.join("；");
        if strict || req_dispatch_immediately == Some(true) {
            return Err(TaskFlowError::InvalidRequest(msg).into());
        }
        notices.extend(parsed.notices);
        initial_match_reason = Some(msg);
    } else if parsed.has_explicit_unmatched {
        let msg = parsed.notices.join("；");
        if strict {
            return Err(TaskFlowError::InvalidRequest(msg).into());
        }
        if let Some((ref ws_id, _, conf, ref reason)) = parsed.resolved_workspace {
            let ws = if let Some(found) = workspaces.iter().find(|w| w.workspace_id == *ws_id) {
                found.clone()
            } else {
                lease.get_workspace(ws_id).await?
            };
            notices.extend(parsed.notices);
            should_direct_dispatch = req_dispatch_immediately == Some(true);
            initial_candidates.push(DraftMatchCandidate {
                workspace_id: ws.workspace_id.clone(),
                workspace_name: ws.name.clone(),
                confidence: conf,
                reason: reason.clone(),
            });
            initial_match_reason = Some(reason.clone());
            locked_ws = Some((ws, conf, reason.clone()));
        } else {
            if req_dispatch_immediately == Some(true) {
                return Err(TaskFlowError::InvalidRequest(format!("无法直接执行：{msg}")).into());
            }
            notices.extend(parsed.notices);
            initial_match_reason = Some(msg);
        }
    } else if let Some((ref ws_id, _, conf, ref reason)) = parsed.resolved_workspace {
        let ws = if let Some(found) = workspaces.iter().find(|w| w.workspace_id == *ws_id) {
            found.clone()
        } else {
            lease.get_workspace(ws_id).await?
        };
        let prefix_direct = parsed.at_direct_execute
            || parsed.hash_bang_direct_execute
            || parsed.command_direct_execute;
        should_direct_dispatch = req_dispatch_immediately.unwrap_or(prefix_direct);
        initial_candidates.push(DraftMatchCandidate {
            workspace_id: ws.workspace_id.clone(),
            workspace_name: ws.name.clone(),
            confidence: conf,
            reason: reason.clone(),
        });
        initial_match_reason = Some(reason.clone());
        locked_ws = Some((ws, conf, reason.clone()));
    } else {
        if req_dispatch_immediately == Some(true) {
            return Err(TaskFlowError::InvalidRequest(
                "dispatch_immediately=true requires workspace_id or an unambiguous @/# workspace directive".into(),
            )
            .into());
        }
        if parsed.command_direct_execute {
            let msg = "检测到直接执行前导符，但未指定明确的目标工作区，已回退至收件箱自动整理"
                .to_string();
            if strict {
                return Err(TaskFlowError::InvalidRequest(msg).into());
            }
            notices.push(msg);
        }
    }

    if should_direct_dispatch && token_allow_direct_dispatch == Some(false) {
        should_direct_dispatch = false;
        notices.push(
            "当前接入令牌未开启直接执行权限（allow_direct_dispatch=false），已锁定目标工作区并保存至草案收件箱等待确认"
                .to_string(),
        );
    }

    if strict
        && should_direct_dispatch
        && let Some((ref ws, _, _)) = locked_ws
        && ws.status == WorkspaceStatus::Migrating
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is currently migrating; dispatch rejected",
            ws.workspace_id
        ))
        .into());
    }

    Ok(DraftSubmissionPlan {
        workspaces,
        catalog_rev,
        locked_ws,
        initial_candidates,
        initial_match_reason,
        should_direct_dispatch,
        dispatch_mode,
        trigger_immediately,
        notices,
    })
}

async fn execute_direct_dispatch_with_fallback(
    s: &HttpState,
    lease: &TaskFlowRepo,
    mut created: DraftEntry,
    plan: &DraftSubmissionPlan,
    workspace_hint: Option<&str>,
    auto_triage: bool,
    notices: &mut Vec<String>,
) -> Result<DraftEntry, AppHttpError> {
    let Some((ref target_ws, _, _)) = plan.locked_ws else {
        return Ok(created);
    };

    let _dispatch_guard =
        DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &created.draft_id).await?;

    if auto_triage {
        if let Ok(settings) = lease.get_draft_triage_settings().await
            && settings.mode != taskflow_proto::DraftTriageMode::RulesOnly
        {
            match execute_draft_triage_with_context(
                lease,
                &s.transport,
                Some(&s.git_handle),
                Some(&s.draft_attachments_dir),
                &created.draft_id,
                workspace_hint,
                false,
                Some(settings.llm_timeout_secs.clamp(5, 25)),
            )
            .await
            {
                Ok(triaged) => {
                    if let Some(ref err) = triaged.triage_error {
                        notices.push(format!(
                            "已降级为 L1 规则整理并继续分派（L2 未完成：{err}）"
                        ));
                    }
                    created = triaged;
                }
                Err(err) => {
                    if matches!(err, TaskFlowError::Conflict(_) | TaskFlowError::NotFound(_)) {
                        return Err(err.into());
                    }
                    notices.push(format!("已降级为 L1 规则整理并继续分派（L2 异常：{err}）"));
                    let mut l1 = run_l1_rules_triage(&created, &plan.workspaces, workspace_hint);
                    l1.matched_catalog_rev = Some(plan.catalog_rev);
                    created = lease
                        .apply_draft_triage_result(&created.draft_id, l1, false)
                        .await?;
                }
            }
        } else {
            let mut l1 = run_l1_rules_triage(&created, &plan.workspaces, workspace_hint);
            l1.matched_catalog_rev = Some(plan.catalog_rev);
            created = lease
                .apply_draft_triage_result(&created.draft_id, l1, false)
                .await?;
        }
    } else {
        created = lease.mark_draft_triage_idle(&created.draft_id).await?;
    }

    let dispatch_req = DispatchDraftRequest {
        workspace_id: target_ws.workspace_id.clone(),
        mode: plan.dispatch_mode,
        existing_task_id: None,
        task_name: None,
        agent_profile: None,
        session_target: None,
        trigger_immediately: Some(plan.trigger_immediately),
        handover_attachments: Some(true),
    };
    match Box::pin(dispatch_draft_inner(s, &created.draft_id, dispatch_req)).await {
        Ok(resp) => {
            if let Some(warn) = resp.dispatch_warning {
                notices.push(warn);
            }
            Ok(resp.draft)
        }
        Err(err) => {
            notices.push(format!(
                "已保存并锁定工作区「{} ({})」，但直接分派失败（已回退待确认）：{}",
                target_ws.name, target_ws.workspace_id, err.0
            ));
            Ok(lease.get_draft(&created.draft_id).await.unwrap_or(created))
        }
    }
}

async fn create_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<DraftEntry>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json");

    struct ParsedCreateInput {
        raw_content: String,
        source: DraftSource,
        title: Option<String>,
        domain: Option<DraftDomain>,
        kind: Option<DraftKind>,
        tags: Vec<String>,
        priority: Option<TaskPriority>,
        workspace_id: Option<String>,
        workspace_hint: Option<String>,
        dispatch_immediately: Option<bool>,
        dispatch_mode: Option<DraftDispatchMode>,
        dispatch_trigger_immediately: Option<bool>,
        strict_prefix: Option<bool>,
        auto_triage: bool,
        async_triage: bool,
        files: Vec<MultipartFilePart>,
    }

    let input = if ct.to_ascii_lowercase().starts_with("multipart/form-data") {
        let form = parse_multipart_form_data(ct, &body)?;
        let req_meta: CreateDraftRequest = if let Some(meta_raw) = form.fields.get("metadata") {
            serde_json::from_str(meta_raw)
                .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid metadata JSON: {e}")))?
        } else {
            CreateDraftRequest::default()
        };
        let raw_content = form
            .fields
            .get("raw_content")
            .or_else(|| form.fields.get("content"))
            .cloned()
            .unwrap_or(req_meta.raw_content);
        let title = form
            .fields
            .get("title")
            .cloned()
            .filter(|t| !t.trim().is_empty())
            .or(req_meta.title);
        let domain = form
            .fields
            .get("domain")
            .and_then(|d| DraftDomain::parse(d))
            .or(req_meta.domain);
        let kind = form
            .fields
            .get("kind")
            .and_then(|k| DraftKind::parse(k))
            .or(req_meta.kind);
        let priority = form
            .fields
            .get("priority")
            .and_then(|p| TaskPriority::parse(&p.trim().to_ascii_uppercase()))
            .or(req_meta.priority);
        let tags = form
            .fields
            .get("tags")
            .map(|t| parse_tags_field(t))
            .or(req_meta.tags)
            .unwrap_or_default();
        let source = form
            .fields
            .get("source")
            .and_then(|src| DraftSource::parse(src))
            .or(req_meta.source)
            .unwrap_or(DraftSource::WebQuick);
        let auto_triage = parse_opt_bool_field("auto_triage", form.fields.get("auto_triage"))?
            .or(req_meta.auto_triage)
            .unwrap_or(true);
        let async_triage = parse_opt_bool_field("async_triage", form.fields.get("async_triage"))?
            .or(req_meta.async_triage)
            .unwrap_or(true);
        let workspace_id = form
            .fields
            .get("workspace_id")
            .or_else(|| form.fields.get("matched_workspace_id"))
            .cloned()
            .filter(|v| !v.trim().is_empty())
            .or(req_meta.workspace_id);
        let workspace_hint = form
            .fields
            .get("workspace_hint")
            .cloned()
            .filter(|v| !v.trim().is_empty())
            .or(req_meta.workspace_hint);
        let dispatch_immediately = parse_opt_bool_field(
            "dispatch_immediately",
            form.fields.get("dispatch_immediately"),
        )?
        .or(req_meta.dispatch_immediately);
        let dispatch_mode = parse_opt_dispatch_mode_field(form.fields.get("dispatch_mode"))?
            .or(req_meta.dispatch_mode);
        let dispatch_trigger_immediately = parse_opt_bool_field(
            "dispatch_trigger_immediately",
            form.fields.get("dispatch_trigger_immediately"),
        )?
        .or(req_meta.dispatch_trigger_immediately);
        let strict_prefix =
            parse_opt_bool_field("strict_prefix", form.fields.get("strict_prefix"))?
                .or(req_meta.strict_prefix);

        if raw_content.trim().is_empty() && form.files.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "draft requires raw_content or at least one attachment".into(),
            )
            .into());
        }
        ParsedCreateInput {
            raw_content: if raw_content.trim().is_empty() {
                "（附件记录）".to_string()
            } else {
                raw_content
            },
            source,
            title,
            domain,
            kind,
            tags,
            priority,
            workspace_id,
            workspace_hint,
            dispatch_immediately,
            dispatch_mode,
            dispatch_trigger_immediately,
            strict_prefix,
            auto_triage,
            async_triage,
            files: form.files,
        }
    } else {
        let req: CreateDraftRequest = serde_json::from_slice(&body)
            .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid JSON body: {e}")))?;
        if req.raw_content.trim().is_empty() {
            return Err(TaskFlowError::InvalidRequest("raw_content cannot be empty".into()).into());
        }
        ParsedCreateInput {
            raw_content: req.raw_content,
            source: req.source.unwrap_or(DraftSource::WebQuick),
            title: req.title,
            domain: req.domain,
            kind: req.kind,
            tags: req.tags.unwrap_or_default(),
            priority: req.priority,
            workspace_id: req.workspace_id,
            workspace_hint: req.workspace_hint,
            dispatch_immediately: req.dispatch_immediately,
            dispatch_mode: req.dispatch_mode,
            dispatch_trigger_immediately: req.dispatch_trigger_immediately,
            strict_prefix: req.strict_prefix,
            auto_triage: req.auto_triage.unwrap_or(true),
            async_triage: req.async_triage.unwrap_or(true),
            files: Vec::new(),
        }
    };

    validate_raw_content_bounds(&input.raw_content)?;
    prevalidate_uploaded_attachments(0, 0, &input.files)?;

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let plan = resolve_draft_submission_plan(
        &lease,
        DraftSubmissionOptions {
            raw_content: &input.raw_content,
            workspace_id: input.workspace_id.as_deref(),
            dispatch_immediately: input.dispatch_immediately,
            dispatch_mode: input.dispatch_mode,
            trigger_immediately: input.dispatch_trigger_immediately,
            strict_prefix: input.strict_prefix,
            token_allow_direct_dispatch: None,
        },
    )
    .await?;

    let rec = CreateDraftRecord {
        draft_id: None,
        raw_content: input.raw_content,
        source: input.source,
        source_token_id: None,
        external_ref: None,
        title: input.title,
        domain: input.domain,
        kind: input.kind,
        tags: input.tags,
        priority: input.priority,
        matched_workspace_id: plan
            .locked_ws
            .as_ref()
            .map(|(w, _, _)| w.workspace_id.clone()),
        match_confidence: plan.locked_ws.as_ref().map(|(_, c, _)| *c),
        match_reason: plan.initial_match_reason.clone(),
        match_candidates: plan.initial_candidates.clone(),
        matched_catalog_rev: if plan.locked_ws.is_some() || !plan.initial_candidates.is_empty() {
            Some(plan.catalog_rev)
        } else {
            None
        },
        initial_locked_fields: None,
        origin: None,
    };

    let mut created = lease.create_draft(rec).await?;
    if !input.files.is_empty() {
        if let Err(err) = save_uploaded_attachments(&s, &created.draft_id, 0, 0, input.files).await
        {
            let _ = lease.delete_draft(&created.draft_id).await;
            return Err(err.into());
        }
        created = lease.get_draft(&created.draft_id).await?;
    }

    let mut notices = plan.notices.clone();
    if plan.should_direct_dispatch && plan.locked_ws.is_some() {
        created = Box::pin(execute_direct_dispatch_with_fallback(
            &s,
            &lease,
            created,
            &plan,
            input.workspace_hint.as_deref(),
            input.auto_triage,
            &mut notices,
        ))
        .await?;
    } else if input.auto_triage {
        if input.async_triage {
            s.triage_coord
                .enqueue(created.draft_id.clone(), input.workspace_hint, false);
        } else {
            created = execute_draft_triage_with_context(
                &lease,
                &s.transport,
                Some(&s.git_handle),
                Some(&s.draft_attachments_dir),
                &created.draft_id,
                input.workspace_hint.as_deref(),
                false,
                None,
            )
            .await?;
        }
    } else {
        created = lease.mark_draft_triage_idle(&created.draft_id).await?;
    }

    if !notices.is_empty() {
        created.submit_notice = Some(notices.join("；"));
    }
    Ok((StatusCode::CREATED, Json(created)))
}

async fn patch_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
    Json(req): Json<PatchDraftRequest>,
) -> Result<Json<DraftEntry>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _dispatch_guard =
        DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let archiving = req.status == Some(DraftStatus::Archived);
    let completing_dispatched = req.status == Some(DraftStatus::Completed);
    let trigger_retriage = req.retriage.unwrap_or(false);
    let async_triage = req.async_triage.unwrap_or(true);
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let prev = if archiving || completing_dispatched {
        lease.get_draft(&draft_id).await.ok()
    } else {
        None
    };
    let mut updated = lease.patch_draft(&draft_id, req).await?;
    if let Some(d) = prev.as_ref()
        && d.status == DraftStatus::Dispatched
        && d.dispatched_session_key
            .as_deref()
            .is_some_and(is_ephemeral_draft_session_key)
    {
        if archiving {
            reclaim_draft_subsession_best_effort(&s, &lease, d, "archive").await;
        } else if completing_dispatched {
            reclaim_draft_subsession_best_effort(&s, &lease, d, "complete").await;
            if let Ok(latest) = lease.get_draft(&draft_id).await {
                updated = latest;
            }
        }
    }
    if trigger_retriage
        && matches!(
            updated.status,
            DraftStatus::Captured | DraftStatus::Triaged | DraftStatus::Kept
        )
    {
        if async_triage {
            updated = lease.set_draft_triage_pending(&draft_id).await?;
            s.triage_coord.enqueue(draft_id, None, false);
        } else {
            updated = execute_draft_triage_with_context(
                &lease,
                &s.transport,
                Some(&s.git_handle),
                Some(&s.draft_attachments_dir),
                &draft_id,
                None,
                false,
                None,
            )
            .await?;
        }
    }
    Ok(Json(updated))
}

async fn delete_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _dispatch_guard =
        DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let prev = lease.get_draft(&draft_id).await.ok();
    let rel_paths = lease.delete_draft(&draft_id).await?;
    if let Some(d) = prev.as_ref()
        && d.dispatched_session_key
            .as_deref()
            .is_some_and(is_ephemeral_draft_session_key)
    {
        reclaim_draft_subsession_best_effort(&s, &lease, d, "delete").await;
    }
    remove_local_attachments(&s.draft_attachments_dir, &rel_paths);
    Ok(StatusCode::NO_CONTENT)
}

async fn retriage_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
    req_opt: Option<Json<RetriageDraftRequest>>,
) -> Result<Json<DraftEntry>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = req_opt.map(|r| r.0).unwrap_or_default();
    let force_overwrite = req.force_overwrite;
    let async_triage = req.async_triage.unwrap_or(true);
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let updated = if async_triage {
        let pending = lease.set_draft_triage_pending(&draft_id).await?;
        s.triage_coord.enqueue(draft_id, None, force_overwrite);
        pending
    } else {
        execute_draft_triage_with_context(
            &lease,
            &s.transport,
            Some(&s.git_handle),
            Some(&s.draft_attachments_dir),
            &draft_id,
            None,
            force_overwrite,
            None,
        )
        .await?
    };
    Ok(Json(updated))
}

async fn upload_draft_attachments(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
    body: Bytes,
) -> Result<(StatusCode, Json<Vec<DraftAttachment>>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _dispatch_guard =
        DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let existing = lease.get_draft(&draft_id).await?;
    if matches!(
        existing.status,
        DraftStatus::Dispatched | DraftStatus::Merged | DraftStatus::Completed
    ) {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' is already {} and cannot accept attachments",
            existing.status.as_str()
        ))
        .into());
    }
    let existing_count = existing.attachments.len();
    let existing_total: usize = existing
        .attachments
        .iter()
        .map(|a| a.size_bytes as usize)
        .sum();

    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let files = if ct.to_ascii_lowercase().starts_with("multipart/form-data") {
        parse_multipart_form_data(ct, &body)?.files
    } else {
        #[derive(Deserialize)]
        struct JsonAttUpload {
            attachments: Vec<taskflow_proto::IngestAttachmentPayload>,
        }
        let parsed: JsonAttUpload = serde_json::from_slice(&body).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("expected multipart or JSON attachments: {e}"))
        })?;
        if existing_count.saturating_add(parsed.attachments.len()) > MAX_DRAFT_ATTACHMENTS_COUNT {
            return Err(TaskFlowError::InvalidRequest(format!(
                "draft exceeds maximum {MAX_DRAFT_ATTACHMENTS_COUNT} attachments"
            ))
            .into());
        }
        let mut list = Vec::with_capacity(parsed.attachments.len());
        for a in parsed.attachments {
            let bytes = BASE64.decode(a.content_base64.trim()).map_err(|e| {
                TaskFlowError::InvalidRequest(format!(
                    "invalid base64 attachment '{}': {e}",
                    a.filename
                ))
            })?;
            list.push(MultipartFilePart {
                filename: sanitize_attachment_filename(&a.filename),
                content_type: a.mime_type,
                data: bytes,
            });
        }
        list
    };
    if files.is_empty() {
        return Err(TaskFlowError::InvalidRequest("no attachment files uploaded".into()).into());
    }
    let saved =
        save_uploaded_attachments(&s, &draft_id, existing_count, existing_total, files).await?;
    Ok((StatusCode::CREATED, Json(saved)))
}

#[derive(Debug, Default, Deserialize)]
struct AttachmentPreviewQuery {
    #[serde(default)]
    inline: Option<bool>,
}

async fn download_or_preview_attachment(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((draft_id, att_id)): Path<(String, String)>,
    Query(q): Query<AttachmentPreviewQuery>,
) -> Result<Response, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (att, maybe_rel) = lease
        .get_draft_attachment_with_path(&draft_id, &att_id)
        .await?;

    let bytes: Vec<u8> = if att.handover_status == AttachmentHandoverStatus::HandedOver {
        let ws_id = att.handover_workspace_id.as_deref().ok_or_else(|| {
            TaskFlowError::Internal("handed-over attachment missing workspace_id".into())
        })?;
        let rel_path = att.handover_rel_path.as_deref().ok_or_else(|| {
            TaskFlowError::Internal("handed-over attachment missing rel_path".into())
        })?;
        let commit_sha = match att.handover_commit_sha.clone() {
            Some(c) if !c.trim().is_empty() => c,
            _ => lease
                .get_workspace(ws_id)
                .await?
                .head_commit_sha
                .ok_or_else(|| TaskFlowError::NotFound("workspace has no commit yet".into()))?,
        };
        let gl = s
            .git_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        gl.read_file_at_commit(ws_id, &commit_sha, rel_path)
            .await?
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!(
                    "handed-over attachment '{rel_path}' not found at commit {commit_sha}"
                ))
            })?
    } else {
        let rel = maybe_rel
            .ok_or_else(|| TaskFlowError::NotFound("local draft attachment path missing".into()))?;
        let path = s.draft_attachments_dir.join(rel);
        std::fs::read(&path)
            .map_err(|e| TaskFlowError::NotFound(format!("read draft attachment failed: {e}")))?
    };

    let safe_mime = infer_safe_mime_type(&att.mime_type, &att.original_filename);
    let allow_inline = q.inline.unwrap_or(false)
        && matches!(
            safe_mime.as_str(),
            "image/png" | "image/jpeg" | "image/webp" | "image/gif"
        );
    let disposition = if allow_inline {
        "inline".to_string()
    } else {
        build_content_disposition_attachment(&att.original_filename)
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, safe_mime)
        .header(header::CONTENT_DISPOSITION, disposition)
        .header("X-Content-Type-Options", "nosniff")
        .header("Content-Security-Policy", "default-src 'none'; sandbox")
        .header(header::CACHE_CONTROL, "no-store")
        .body(axum::body::Body::from(bytes))
        .map_err(|e| {
            TaskFlowError::Internal(format!("build attachment response failed: {e}")).into()
        })
}

async fn delete_draft_attachment(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path((draft_id, att_id)): Path<(String, String)>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _dispatch_guard =
        DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    if let Some(rel) = lease.delete_draft_attachment(&draft_id, &att_id).await? {
        remove_local_attachments(&s.draft_attachments_dir, &[rel]);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn merge_drafts(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<MergeDraftsRequest>,
) -> Result<(StatusCode, Json<DraftEntry>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _merge_guards =
        acquire_sorted_draft_guards(s.dispatching_drafts.clone(), &req.draft_ids).await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let plan = lease.prepare_merge_drafts(&req).await?;
    stage_copied_attachments(&s.draft_attachments_dir, &plan.copy_pairs)?;
    let mut merged = match lease.commit_merge_drafts(&req, &plan).await {
        Ok(m) => m,
        Err(e) => {
            let dsts: Vec<String> = plan.copy_pairs.iter().map(|(_, d)| d.clone()).collect();
            remove_local_attachments(&s.draft_attachments_dir, &dsts);
            return Err(e.into());
        }
    };
    if req.auto_triage.unwrap_or(true) {
        if req.async_triage.unwrap_or(true) {
            s.triage_coord.enqueue(merged.draft_id.clone(), None, false);
        } else {
            merged = execute_draft_triage_with_context(
                &lease,
                &s.transport,
                Some(&s.git_handle),
                Some(&s.draft_attachments_dir),
                &merged.draft_id,
                None,
                false,
                None,
            )
            .await?;
        }
    } else {
        merged = lease.mark_draft_triage_idle(&merged.draft_id).await?;
    }
    Ok((StatusCode::CREATED, Json(merged)))
}

async fn dispatch_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
    Json(req): Json<DispatchDraftRequest>,
) -> Result<Json<DispatchDraftResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _dispatch_guard =
        DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let resp = Box::pin(dispatch_draft_inner(&s, &draft_id, req)).await?;
    Ok(Json(resp))
}

fn apply_workspace_acp_defaults_to_driver_cfg(
    map: &mut serde_json::Map<String, Value>,
    ws: &taskflow_proto::Workspace,
    target_profile: &str,
    inherit_ws_defaults: bool,
    fallback_cfg: Option<&taskflow_proto::AcpDriverConfig>,
) {
    let target = target_profile.trim();
    let compatible_fallback =
        fallback_cfg.filter(|c| c.agent_profile.trim().eq_ignore_ascii_case(target));
    let model = if inherit_ws_defaults {
        ws.default_acp_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    } else {
        None
    }
    .or_else(|| {
        compatible_fallback
            .and_then(|c| c.model.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    });
    if let Some(m) = model {
        map.insert("model".to_string(), Value::String(m.to_string()));
    }
    let is_orch = model.is_some_and(|m| m.to_ascii_lowercase().contains("orchestrator"));
    if !is_orch
        && let Some(tl) = if inherit_ws_defaults {
            ws.default_acp_thought_level
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        } else {
            None
        }
        .or_else(|| {
            compatible_fallback
                .and_then(|c| c.thought_level.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
    {
        map.insert("thought_level".to_string(), Value::String(tl.to_string()));
    }
}

const DRAFT_ACP_DISPATCH_CLOSURE_WAIT_TIMEOUT: Duration = Duration::from_secs(15);

async fn wait_post_turn_closure_and_refresh_workspace_for_acp_draft(
    lease: &taskflow_storage::TaskFlowRepo,
    ws: taskflow_proto::Workspace,
    wait_timeout: Duration,
    action_label: &str,
) -> Result<taskflow_proto::Workspace, AppHttpError> {
    if !lease.is_workspace_post_turn_closure_in_flight(&ws.workspace_id) {
        return Ok(ws);
    }
    let _ = lease
        .wait_workspace_post_turn_closure_clear(&ws.workspace_id, wait_timeout)
        .await;
    let refreshed = lease.get_workspace(&ws.workspace_id).await?;
    if refreshed.status == WorkspaceStatus::Migrating {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is currently migrating; {action_label} rejected",
            refreshed.workspace_id
        ))
        .into());
    }
    Ok(refreshed)
}

async fn dispatch_draft_inner(
    s: &HttpState,
    draft_id: &str,
    req: DispatchDraftRequest,
) -> Result<DispatchDraftResponse, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let draft = lease.get_draft(draft_id).await?;
    if matches!(
        draft.status,
        DraftStatus::Dispatched | DraftStatus::Merged | DraftStatus::Completed
    ) {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' is already {}",
            draft.status.as_str()
        ))
        .into());
    }

    if req.mode == DraftDispatchMode::KeepNote {
        let updated = lease
            .patch_draft(
                draft_id,
                PatchDraftRequest {
                    status: Some(DraftStatus::Kept),
                    ..Default::default()
                },
            )
            .await?;
        return Ok(DispatchDraftResponse {
            draft: updated,
            created_task_id: None,
            created_item_id: None,
            handover_dir: None,
            handover_commit_sha: None,
            node_sync_state: "KEPT_NOTE".to_string(),
            dispatch_warning: None,
        });
    }

    let ws_id = req.workspace_id.trim();
    if req.mode == DraftDispatchMode::NewWorkspacePrefill && ws_id.is_empty() {
        return Ok(DispatchDraftResponse {
            draft,
            created_task_id: None,
            created_item_id: None,
            handover_dir: None,
            handover_commit_sha: None,
            node_sync_state: "PREFILL_ONLY".to_string(),
            dispatch_warning: None,
        });
    }

    if ws_id.is_empty() {
        return Err(
            TaskFlowError::InvalidRequest("workspace_id is required for dispatch".into()).into(),
        );
    }
    let mut ws = lease.get_workspace(ws_id).await?;
    if ws.status == WorkspaceStatus::Migrating {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is currently migrating; dispatch rejected",
            ws.workspace_id
        ))
        .into());
    }
    if req.mode == DraftDispatchMode::AcpTurn {
        ws = wait_post_turn_closure_and_refresh_workspace_for_acp_draft(
            &lease,
            ws,
            DRAFT_ACP_DISPATCH_CLOSURE_WAIT_TIMEOUT,
            "dispatch",
        )
        .await?;
    }

    // Validate optional `existing_task_id` BEFORE performing any Git commit or file handover.
    let validated_existing_task_id = if req.mode == DraftDispatchMode::WorkTask
        && let Some(existing_tid) = req
            .existing_task_id
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
    {
        let wt = lease.get_work_task(existing_tid).await?;
        if wt.workspace_id != ws.workspace_id {
            return Err(TaskFlowError::InvalidRequest(format!(
                "existing_task_id '{existing_tid}' does not belong to workspace '{}'",
                ws.workspace_id
            ))
            .into());
        }
        Some(wt.task_id)
    } else {
        None
    };

    let do_handover = req.handover_attachments.unwrap_or(true);
    let is_builtin = matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. });
    if req.mode == DraftDispatchMode::AcpTurn
        && do_handover
        && is_builtin
        && ws.assigned_node_id.is_some()
        && matches!(
            ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
        )
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is currently executing; cannot sync handover files for immediate ACP_TURN dispatch",
            ws.workspace_id
        ))
        .into());
    }

    let agent_profile = crate::control_http::resolve_effective_acp_profile(
        &lease,
        req.agent_profile.as_deref(),
        Some(&ws),
        ws.assigned_node_id.as_deref(),
    )
    .await;
    let short = draft
        .draft_id
        .rsplit('-')
        .next()
        .unwrap_or("draft")
        .to_ascii_lowercase();
    let session_key = if req.session_target.as_deref() == Some("isolated") {
        format!("draft-{short}")
    } else {
        "main".to_string()
    };

    let acp_preflight = if req.mode == DraftDispatchMode::AcpTurn {
        let placeholder_prompt = build_dispatched_prompt(&draft, &[], &[]);
        Some(
            Box::pin(prepare_workspace_turn_preflight(
                &lease,
                &s.transport,
                &ws.workspace_id,
                &SubmitWorkspaceTurnRequest {
                    prompt: placeholder_prompt,
                    session_key: Some(session_key.clone()),
                    agent_profile: Some(agent_profile.clone()),
                    permission_mode: None,
                    model: None,
                    thought_level: None,
                    target_node_id: None,
                    idempotency_key: None,
                    attachments: Vec::new(),
                    ..Default::default()
                },
            ))
            .await?,
        )
    } else {
        None
    };

    let mut handover_rel_paths = Vec::new();
    let mut retained_filenames = Vec::new();
    let mut handover_dir: Option<String> = None;
    let mut handover_commit_sha: Option<String> = None;
    let mut attachment_updates: Vec<AttachmentHandoverUpdate> = Vec::new();
    let mut node_sync_state = "NO_HANDOVER".to_string();
    let mut node_ready_for_exec = true;
    let mut has_sync_conflicts = false;

    if do_handover {
        if is_builtin {
            let dir_prefix = format!("drafts/{}", draft.draft_id);
            handover_dir = Some(format!("{dir_prefix}/"));

            let mut used_names = HashSet::new();
            used_names.insert("draft.md".to_string());
            let mut att_payloads: Vec<(DraftAttachment, String, Vec<u8>)> =
                Vec::with_capacity(draft.attachments.len());
            let mut manifest_pairs: Vec<(String, String)> =
                Vec::with_capacity(draft.attachments.len());

            for att in &draft.attachments {
                let (_, maybe_rel) = lease
                    .get_draft_attachment_with_path(&draft.draft_id, &att.attachment_id)
                    .await?;
                let bytes = if let Some(rel) = maybe_rel {
                    std::fs::read(s.draft_attachments_dir.join(&rel)).map_err(|e| {
                        TaskFlowError::Internal(format!(
                            "read attachment '{}' for handover failed: {e}",
                            att.attachment_id
                        ))
                    })?
                } else if att.handover_status == AttachmentHandoverStatus::HandedOver
                    && let (Some(prev_ws_id), Some(prev_rel)) = (
                        att.handover_workspace_id.as_deref(),
                        att.handover_rel_path.as_deref(),
                    )
                {
                    let git_lease = s
                        .git_handle
                        .acquire()
                        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                    let commit_ref = if let Some(sha) = att
                        .handover_commit_sha
                        .as_deref()
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                    {
                        Some(sha.to_string())
                    } else {
                        lease
                            .get_workspace(prev_ws_id)
                            .await
                            .ok()
                            .and_then(|prev_ws| prev_ws.head_commit_sha)
                    };
                    let Some(commit_ref) = commit_ref else {
                        continue;
                    };
                    match git_lease
                        .read_file_at_commit(prev_ws_id, &commit_ref, prev_rel)
                        .await?
                    {
                        Some(prev_bytes) => prev_bytes,
                        None => continue,
                    }
                } else {
                    continue;
                };

                let base_name = sanitize_attachment_filename(&att.original_filename);
                let mut target_name = base_name.clone();
                if !used_names.insert(target_name.to_ascii_lowercase()) {
                    let short = &att.attachment_id[att.attachment_id.len().saturating_sub(4)..];
                    let mut attempt = 0usize;
                    loop {
                        let cand = if attempt == 0 {
                            sanitize_attachment_filename(&format!("{short}-{base_name}"))
                        } else {
                            sanitize_attachment_filename(&format!("{short}-{attempt}-{base_name}"))
                        };
                        if used_names.insert(cand.to_ascii_lowercase()) {
                            target_name = cand;
                            break;
                        }
                        attempt += 1;
                    }
                }
                let target_rel = format!("{dir_prefix}/{target_name}");
                handover_rel_paths.push(target_rel.clone());
                manifest_pairs.push((att.original_filename.clone(), target_rel.clone()));
                att_payloads.push((att.clone(), target_rel, bytes));
            }

            let mut ops = Vec::with_capacity(1 + att_payloads.len());
            let draft_md = build_draft_handover_markdown(&draft, &manifest_pairs);
            let md_path = format!("{dir_prefix}/DRAFT.md");
            handover_rel_paths.insert(0, md_path.clone());
            ops.push(WorkspaceFileOp::UpsertBytes {
                path: md_path,
                content: draft_md.into_bytes(),
            });
            for (_, rel_path, bytes) in &att_payloads {
                ops.push(WorkspaceFileOp::UpsertBytes {
                    path: rel_path.clone(),
                    content: bytes.clone(),
                });
            }
            let msg = format!("handover draft {}", draft.draft_id);
            let mut_res = Box::pin(commit_and_maybe_dispatch_workspace_files(
                s,
                &ws.workspace_id,
                ops,
                None,
                &msg,
                true,
            ))
            .await?;

            handover_commit_sha = Some(mut_res.commit_sha.clone());
            node_sync_state = if mut_res.dispatched {
                "SYNCED".to_string()
            } else if mut_res.workspace.assigned_node_id.is_none() {
                "UNBOUND_QUEUED".to_string()
            } else {
                node_ready_for_exec = false;
                has_sync_conflicts = !mut_res.conflicts.is_empty();
                "PENDING_SYNC".to_string()
            };

            for (att, target_rel, _) in att_payloads {
                attachment_updates.push(AttachmentHandoverUpdate {
                    attachment_id: att.attachment_id,
                    handover_status: AttachmentHandoverStatus::HandedOver,
                    handover_workspace_id: Some(ws.workspace_id.clone()),
                    handover_rel_path: Some(target_rel),
                    handover_commit_sha: Some(mut_res.commit_sha.clone()),
                });
            }
        } else {
            node_sync_state = "RETAINED_FALLBACK".to_string();
            for att in &draft.attachments {
                if att.handover_status == AttachmentHandoverStatus::HandedOver {
                    continue;
                }
                retained_filenames.push(att.original_filename.clone());
                attachment_updates.push(AttachmentHandoverUpdate {
                    attachment_id: att.attachment_id.clone(),
                    handover_status: AttachmentHandoverStatus::RetainedFallback,
                    handover_workspace_id: Some(ws.workspace_id.clone()),
                    handover_rel_path: None,
                    handover_commit_sha: None,
                });
            }
        }
    }

    if req.mode == DraftDispatchMode::AcpTurn && !node_ready_for_exec {
        return Err(TaskFlowError::Conflict(format!(
            "handover commit '{}' queued (PENDING_SYNC) because bound node could not sync immediately; retry dispatch or sync workspace files first",
            handover_commit_sha.as_deref().unwrap_or("")
        ))
        .into());
    }

    let prompt = build_dispatched_prompt(&draft, &handover_rel_paths, &retained_filenames);

    match req.mode {
        DraftDispatchMode::NewWorkspacePrefill => {
            let (updated_draft, cleanup_paths) = lease
                .mark_draft_dispatched(DraftDispatchRecord {
                    draft_id: draft.draft_id.clone(),
                    dispatched_mode: req.mode,
                    workspace_id: ws.workspace_id.clone(),
                    task_id: None,
                    item_id: None,
                    session_key: None,
                    commit_sha: handover_commit_sha.clone(),
                    attachment_updates,
                })
                .await?;
            remove_local_attachments(&s.draft_attachments_dir, &cleanup_paths);
            tracing::info!(
                event = "draft_dispatch_committed",
                mode = "NEW_WORKSPACE_PREFILL",
                draft_id = %draft.draft_id,
                workspace_id = %ws.workspace_id,
                node_sync_state = %node_sync_state,
                handover_commit_sha = ?handover_commit_sha,
                "draft dispatch committed atomically"
            );
            Ok(DispatchDraftResponse {
                draft: updated_draft,
                created_task_id: None,
                created_item_id: None,
                handover_dir,
                handover_commit_sha,
                node_sync_state,
                dispatch_warning: None,
            })
        }
        DraftDispatchMode::AcpTurn => {
            let mut preflight = acp_preflight.ok_or_else(|| {
                TaskFlowError::Internal("missing ACP turn preflight state".into())
            })?;
            preflight.prompt_trimmed = prompt.trim().to_string();

            let _draft_submit_guard = lease
                .acquire_workspace_turn_submit_lock(&ws.workspace_id)
                .await;

            let main_system_context = if preflight.session_key == "main" {
                Box::pin(
                    crate::subsession_lifecycle::build_workspace_subsession_status_context(
                        &lease,
                        &ws.workspace_id,
                    ),
                )
                .await
                .ok()
                .flatten()
            } else {
                None
            };

            let atomic = Box::pin(lease.dispatch_draft_acp_turn_atomic(
                AtomicAcpTurnDraftDispatch {
                    draft_id: draft.draft_id.clone(),
                    workspace_id: ws.workspace_id.clone(),
                    session_key: preflight.session_key.clone(),
                    agent_profile: preflight.agent_profile.clone(),
                    permission_mode: preflight.permission_mode,
                    prompt: preflight.prompt_trimmed.clone(),
                    model: preflight.req_model.clone(),
                    thought_level: preflight.req_thought_level.clone(),
                    attachments: preflight.attachments.clone(),
                    main_system_context: main_system_context.clone(),
                    commit_sha: handover_commit_sha.clone(),
                    attachment_updates,
                },
            ))
            .await?;
            remove_local_attachments(&s.draft_attachments_dir, &atomic.cleanup_paths);

            tracing::info!(
                event = "draft_dispatch_committed",
                mode = "ACP_TURN",
                draft_id = %draft.draft_id,
                workspace_id = %ws.workspace_id,
                task_id = %atomic.task.task_id,
                item_id = %atomic.item.item_id,
                session_key = %preflight.session_key,
                reused_idle = atomic.reused_idle,
                needs_start_or_resume = atomic.needs_start_or_resume,
                node_sync_state = %node_sync_state,
                handover_commit_sha = ?handover_commit_sha,
                "draft ACP_TURN dispatch committed atomically before live execution RPC"
            );

            let mut draft_dispatch_guard = Some(
                lease
                    .acquire_workspace_dispatch_lock(&ws.workspace_id)
                    .await,
            );
            let mut draft_did_pause_resume = false;
            let exec_res = Box::pin(execute_prepared_workspace_turn(
                s,
                &lease,
                &atomic.workspace,
                &atomic.task,
                &atomic.item,
                atomic.reused_idle,
                atomic.needs_start_or_resume,
                &preflight,
                Some(format!(
                    "draft-dispatch-{}-r{}",
                    draft.draft_id, draft.reopen_count
                )),
                main_system_context,
                &mut draft_dispatch_guard,
                None,
                &mut draft_did_pause_resume,
            ))
            .await;
            drop(draft_dispatch_guard);
            drop(_draft_submit_guard);

            let dispatch_warning = match exec_res {
                Ok(_) => None,
                Err(err) => {
                    let already_picked_up = if atomic.reused_idle && !atomic.needs_start_or_resume {
                        lease
                            .get_task_item(&atomic.item.item_id)
                            .await
                            .is_ok_and(|it| {
                                matches!(
                                    it.status,
                                    TaskItemStatus::Running
                                        | TaskItemStatus::AwaitingInput
                                        | TaskItemStatus::Completed
                                ) || it.updated_at != atomic.item.updated_at
                            })
                    } else {
                        item_already_dispatched(&lease, &atomic.item.item_id).await
                    };
                    if already_picked_up {
                        tracing::info!(
                            event = "draft_dispatch_exec_confirmed_after_rpc_err",
                            draft_id = %draft.draft_id,
                            workspace_id = %ws.workspace_id,
                            task_id = %atomic.task.task_id,
                            item_id = %atomic.item.item_id,
                            session_key = %preflight.session_key,
                            rpc_error = %err.0,
                            "live ACP execution already progressed despite RPC error"
                        );
                        None
                    } else {
                        tracing::warn!(
                            event = "draft_dispatch_exec_deferred",
                            draft_id = %draft.draft_id,
                            workspace_id = %ws.workspace_id,
                            task_id = %atomic.task.task_id,
                            item_id = %atomic.item.item_id,
                            session_key = %preflight.session_key,
                            error = %err.0,
                            "draft already marked DISPATCHED; live ACP execution deferred after RPC failure/timeout"
                        );
                        Some(err.0.to_string())
                    }
                }
            };

            let updated_draft = lease
                .get_draft(&draft.draft_id)
                .await
                .unwrap_or(atomic.draft);
            Ok(DispatchDraftResponse {
                draft: updated_draft,
                created_task_id: Some(atomic.task.task_id),
                created_item_id: Some(atomic.item.item_id),
                handover_dir,
                handover_commit_sha,
                node_sync_state,
                dispatch_warning,
            })
        }
        _ => {
            let task_name = req
                .task_name
                .as_deref()
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(str::to_string)
                .or_else(|| draft.title.clone())
                .unwrap_or_else(|| format!("草案任务 {}", draft.draft_id));
            let create_task_req = if validated_existing_task_id.is_some() {
                None
            } else {
                Some(CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: None,
                    name: task_name.clone(),
                    goal_description: draft
                        .organized_summary
                        .clone()
                        .unwrap_or_else(|| draft.raw_content.chars().take(240).collect()),
                    priority: draft.priority.unwrap_or(TaskPriority::P2),
                    task_params: json!({
                        "source_draft_id": draft.draft_id,
                        "handover_dir": handover_dir,
                    }),
                })
            };

            let trigger_now = req.trigger_immediately.unwrap_or(true);
            let mut driver_cfg = json!({
                "agent_profile": agent_profile,
                "session_key": session_key,
                "session_mode": "SINGLE_TURN",
                "prompt": prompt,
            });
            let inherit_ws_defaults = crate::control_http::workspace_defaults_match_target_profile(
                &lease,
                &ws,
                &agent_profile,
                None,
            )
            .await;
            if let Some(map) = driver_cfg.as_object_mut() {
                apply_workspace_acp_defaults_to_driver_cfg(
                    map,
                    &ws,
                    &agent_profile,
                    inherit_ws_defaults,
                    None,
                );
                if !trigger_now {
                    map.insert("auto_dispatch".to_string(), Value::Bool(false));
                }
            }
            let create_item_req = CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                name: task_name,
                depends_on: vec![],
                exec_type: "PROCESS".to_string(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: Some(driver_cfg),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: Default::default(),
                resumable: true,
                cross_platform: true,
            };

            let atomic = lease
                .dispatch_draft_work_task_atomic(AtomicWorkTaskDraftDispatch {
                    draft_id: draft.draft_id.clone(),
                    dispatched_mode: req.mode,
                    workspace_id: ws.workspace_id.clone(),
                    existing_task_id: validated_existing_task_id,
                    create_task_req,
                    create_item_req,
                    session_key: Some(session_key.clone()),
                    commit_sha: handover_commit_sha.clone(),
                    attachment_updates,
                })
                .await?;
            remove_local_attachments(&s.draft_attachments_dir, &atomic.cleanup_paths);

            tracing::info!(
                event = "draft_dispatch_committed",
                mode = %req.mode.as_str(),
                draft_id = %draft.draft_id,
                workspace_id = %ws.workspace_id,
                task_id = %atomic.task.task_id,
                item_id = %atomic.item.item_id,
                session_key = %session_key,
                node_sync_state = %node_sync_state,
                handover_commit_sha = ?handover_commit_sha,
                "draft dispatch committed atomically"
            );

            if trigger_now
                && !has_sync_conflicts
                && let Ok(latest_ws) = lease.get_workspace(&ws.workspace_id).await
            {
                notify_task_item_created_preferring(
                    s,
                    &latest_ws,
                    Some(atomic.item.item_id.clone()),
                );
            }

            Ok(DispatchDraftResponse {
                draft: atomic.draft,
                created_task_id: Some(atomic.task.task_id),
                created_item_id: Some(atomic.item.item_id),
                handover_dir,
                handover_commit_sha,
                node_sync_state,
                dispatch_warning: None,
            })
        }
    }
}

async fn rematch_drafts(
    State(s): State<HttpState>,
    headers: HeaderMap,
    req_opt: Option<Json<RematchDraftsRequest>>,
) -> Result<Json<RematchDraftsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = req_opt.map(|r| r.0).unwrap_or_default();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let catalog_rev = lease.get_workspace_catalog_rev().await?;
    let only_stale = req.only_stale.unwrap_or(false);
    let force_overwrite = req.force_overwrite.unwrap_or(false);

    let target_ids = if let Some(ids) = req.draft_ids {
        ids
    } else {
        lease
            .list_undispatched_draft_ids(if only_stale { Some(catalog_rev) } else { None })
            .await?
    };
    let workspaces = lease
        .list_workspaces(&WorkspaceListQuery::default())
        .await?;

    let mut l1_updated_ids = Vec::new();
    let mut enqueued_ids = Vec::new();
    let mut affected_count = 0u64;

    for draft_id in target_ids {
        let Ok(draft) = lease.get_draft(&draft_id).await else {
            continue;
        };
        if !matches!(
            draft.status,
            DraftStatus::Captured | DraftStatus::Triaged | DraftStatus::Kept
        ) {
            continue;
        }
        affected_count += 1;
        let l1 = run_l1_rules_triage(&draft, &workspaces, None);
        let update_rev_now = req.mode == RematchDraftsMode::L1Only;
        if lease
            .apply_l1_rematch_only(&draft_id, l1, catalog_rev, update_rev_now)
            .await
            .unwrap_or(false)
        {
            l1_updated_ids.push(draft_id.clone());
        }
        if req.mode == RematchDraftsMode::FullRetriage
            && lease.set_draft_triage_pending(&draft_id).await.is_ok()
            && s.triage_coord
                .enqueue(draft_id.clone(), None, force_overwrite)
        {
            enqueued_ids.push(draft_id);
        }
    }

    Ok(Json(RematchDraftsResponse {
        catalog_rev,
        affected_count,
        enqueued_ids,
        l1_updated_ids,
    }))
}

async fn reroute_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
    Json(req): Json<RerouteDraftRequest>,
) -> Result<Json<RerouteDraftResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _dispatch_guard =
        DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let draft = lease.get_draft(&draft_id).await?;
    if draft.status != DraftStatus::Dispatched {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' is {}, only DISPATCHED drafts can be rerouted",
            draft.status.as_str()
        ))
        .into());
    }
    if matches!(
        req.mode,
        DraftDispatchMode::KeepNote | DraftDispatchMode::NewWorkspacePrefill
    ) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "reroute does not support mode {:?}",
            req.mode
        ))
        .into());
    }
    let target_ws_id = req.target_workspace_id.trim().to_string();
    if target_ws_id.is_empty() {
        return Err(
            TaskFlowError::InvalidRequest("target_workspace_id cannot be empty".into()).into(),
        );
    }
    let mut target_ws = lease.get_workspace(&target_ws_id).await?;
    if target_ws.status == WorkspaceStatus::Migrating {
        return Err(TaskFlowError::Conflict(format!(
            "target workspace '{}' is currently migrating; reroute rejected",
            target_ws.workspace_id
        ))
        .into());
    }
    if req.mode == DraftDispatchMode::AcpTurn {
        target_ws = wait_post_turn_closure_and_refresh_workspace_for_acp_draft(
            &lease,
            target_ws,
            DRAFT_ACP_DISPATCH_CLOSURE_WAIT_TIMEOUT,
            "reroute",
        )
        .await?;
    }
    if req.mode == DraftDispatchMode::WorkTask
        && let Some(existing_tid) = req
            .existing_task_id
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
    {
        let wt = lease.get_work_task(existing_tid).await?;
        if wt.workspace_id != target_ws.workspace_id {
            return Err(TaskFlowError::InvalidRequest(format!(
                "existing_task_id '{existing_tid}' does not belong to target workspace '{}'",
                target_ws.workspace_id
            ))
            .into());
        }
    }
    let do_handover = req.handover_attachments.unwrap_or(true);
    let target_is_builtin = matches!(target_ws.git_source, GitRepoSource::BuiltinManaged { .. });
    if req.mode == DraftDispatchMode::AcpTurn
        && do_handover
        && target_is_builtin
        && target_ws.assigned_node_id.is_some()
        && matches!(
            target_ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
        )
    {
        return Err(TaskFlowError::Conflict(format!(
            "target workspace '{}' is currently executing; cannot sync handover files for immediate ACP_TURN reroute",
            target_ws.workspace_id
        ))
        .into());
    }
    if req.mode == DraftDispatchMode::AcpTurn {
        let short = draft
            .draft_id
            .rsplit('-')
            .next()
            .unwrap_or("draft")
            .to_ascii_lowercase();
        let reroute_sk = if req.session_target.as_deref() == Some("isolated") {
            format!("draft-{short}")
        } else {
            "main".to_string()
        };
        let reroute_profile = crate::control_http::resolve_effective_acp_profile(
            &lease,
            req.agent_profile.as_deref(),
            Some(&target_ws),
            target_ws.assigned_node_id.as_deref(),
        )
        .await;
        let placeholder_prompt = build_dispatched_prompt(&draft, &[], &[]);
        let _ = prepare_workspace_turn_preflight(
            &lease,
            &s.transport,
            &target_ws.workspace_id,
            &SubmitWorkspaceTurnRequest {
                prompt: placeholder_prompt,
                session_key: Some(reroute_sk),
                agent_profile: Some(reroute_profile),
                permission_mode: None,
                model: None,
                thought_level: None,
                target_node_id: None,
                idempotency_key: None,
                attachments: Vec::new(),
                ..Default::default()
            },
        )
        .await?;
    }
    let old_ws_id = draft.dispatched_workspace_id.clone().unwrap_or_default();

    // 1) Read-only safety check on previous TaskItem (reject RUNNING/AWAITING_INPUT unless interrupt_running=true).
    let old_item_to_cancel = if let Some(ref old_item_id) = draft.dispatched_item_id
        && let Ok(old_item) = lease.get_task_item(old_item_id).await
    {
        if matches!(
            old_item.status,
            TaskItemStatus::Running | TaskItemStatus::AwaitingInput
        ) && !req.interrupt_running.unwrap_or(false)
        {
            return Err(TaskFlowError::Conflict(format!(
                "old task item '{}' in workspace '{}' is currently {}; confirm interrupt_running=true to cancel and reroute",
                old_item.item_id,
                old_ws_id,
                old_item.status.as_str()
            ))
            .into());
        }
        (!matches!(
            old_item.status,
            TaskItemStatus::Completed | TaskItemStatus::Skipped
        ))
        .then_some(old_item)
    } else {
        None
    };

    // 2) Transition draft back to TRIAGED with audit record BEFORE cancelling the old item so
    //    auto-completion hooks on the old task do not prematurely mark the draft COMPLETED.
    let now_ts = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    let audit = DraftDispatchAudit {
        from_workspace_id: old_ws_id.clone(),
        to_workspace_id: target_ws_id.clone(),
        from_task_id: draft.dispatched_task_id.clone(),
        from_item_id: draft.dispatched_item_id.clone(),
        from_session_key: draft.dispatched_session_key.clone(),
        reason: req.reason.clone(),
        rerouted_at: now_ts.clone(),
    };
    let _prepared = lease.prepare_draft_for_reroute(&draft_id, audit).await?;

    // 3) Pause/skip old item best-effort.
    let mut cancelled_old_item_id: Option<String> = None;
    if let Some(old_item) = old_item_to_cancel {
        let cancel_reason = req
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|r| !r.is_empty())
            .map(|r| format!("rerouted to {target_ws_id}: {r}"))
            .unwrap_or_else(|| format!("rerouted to {target_ws_id}"));
        if matches!(
            old_item.status,
            TaskItemStatus::Running | TaskItemStatus::AwaitingInput
        ) {
            let pause_req = TaskItemActionRequest {
                action: TaskItemAction::Pause,
                reason: Some(cancel_reason.clone()),
            };
            if let Ok(h) = crate::messages::request_external_wait::<_, Value>(
                &s.external,
                CONTROL_ITEMS_ACTION,
                Destination::Component(ComponentRef::module("state-ledger")),
                TaskItemActionMsg {
                    item_id: old_item.item_id.clone(),
                    req: pause_req,
                },
                MessageOptions {
                    lane_key: Some(format!("action:{old_ws_id}")),
                    ..Default::default()
                },
            )
            .await
            {
                let _ = h.wait(Duration::from_secs(10)).await;
            }
        }
        let act_req = TaskItemActionRequest {
            action: TaskItemAction::Skip,
            reason: Some(cancel_reason),
        };
        if let Ok(h) = crate::messages::request_external_wait::<_, Value>(
            &s.external,
            CONTROL_ITEMS_ACTION,
            Destination::Component(ComponentRef::module("state-ledger")),
            TaskItemActionMsg {
                item_id: old_item.item_id.clone(),
                req: act_req,
            },
            MessageOptions {
                lane_key: Some(format!("action:{old_ws_id}")),
                ..Default::default()
            },
        )
        .await
        {
            let _ = h.wait(Duration::from_secs(10)).await;
        }
        cancelled_old_item_id = Some(old_item.item_id.clone());
    }

    // 4) Best-effort reclaim old draft-* subsession.
    if draft
        .dispatched_session_key
        .as_deref()
        .is_some_and(is_ephemeral_draft_session_key)
    {
        reclaim_draft_subsession_best_effort(&s, &lease, &draft, "reroute").await;
    }

    // 5) Best-effort mark old workspace's `drafts/<DRF-ID>/DRAFT.md` as rerouted so the old Agent doesn't act on it.
    if req.mark_old_handover.unwrap_or(true)
        && !old_ws_id.is_empty()
        && old_ws_id != target_ws_id
        && let Ok(old_ws) = lease.get_workspace(&old_ws_id).await
        && matches!(old_ws.git_source, GitRepoSource::BuiltinManaged { .. })
    {
        let old_doc_path = format!("drafts/{draft_id}/DRAFT.md");
        if let Ok(git_lease) = s.git_handle.acquire()
            && let Some(ref head_sha) = old_ws.head_commit_sha
            && let Ok(Some(existing_bytes)) = git_lease
                .read_file_at_commit(&old_ws.workspace_id, head_sha, &old_doc_path)
                .await
        {
            let old_text = String::from_utf8_lossy(&existing_bytes);
            let reason_note = req
                .reason
                .as_deref()
                .map(str::trim)
                .filter(|r| !r.is_empty())
                .map(|r| format!("（原因：{r}）"))
                .unwrap_or_default();
            let banner = format!(
                "> ⚠️ **已改派（Rerouted）**：本草案已于 `{now_ts}` 改派至工作区 `{target_ws_id}`{reason_note}。请勿继续在当前工作区执行本草案。\n\n"
            );
            let new_text = format!("{banner}{old_text}");
            let _ = commit_and_maybe_dispatch_workspace_files(
                &s,
                &old_ws.workspace_id,
                vec![WorkspaceFileOp::UpsertBytes {
                    path: old_doc_path,
                    content: new_text.into_bytes(),
                }],
                None,
                &format!("draft(reroute-notice): {draft_id} -> {target_ws_id}"),
                true,
            )
            .await;
        }
    }

    // 6) Re-dispatch to target workspace using standard dispatch_draft_inner.
    let dispatch_req = DispatchDraftRequest {
        workspace_id: target_ws_id,
        mode: req.mode,
        existing_task_id: req.existing_task_id,
        task_name: req.task_name,
        agent_profile: req.agent_profile,
        session_target: req.session_target,
        trigger_immediately: req.trigger_immediately,
        handover_attachments: req.handover_attachments,
    };
    let dispatched = Box::pin(dispatch_draft_inner(&s, &draft_id, dispatch_req)).await?;
    let created_session_key = dispatched.draft.dispatched_session_key.clone();
    Ok(Json(RerouteDraftResponse {
        draft: dispatched.draft,
        cancelled_old_item_id,
        created_task_id: dispatched.created_task_id,
        created_item_id: dispatched.created_item_id,
        created_session_key,
        handover_commit_sha: dispatched.handover_commit_sha,
        dispatch_warning: dispatched.dispatch_warning,
    }))
}

async fn trigger_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
) -> Result<Json<TriggerDraftResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _guard = DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let draft = lease.get_draft(&draft_id).await?;
    if draft.status != DraftStatus::Dispatched {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' is {}, only DISPATCHED drafts can be triggered",
            draft.status.as_str()
        ))
        .into());
    }
    let Some(ws_id) = draft
        .dispatched_workspace_id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
    else {
        return Err(
            TaskFlowError::Conflict(format!("draft '{draft_id}' has no target workspace")).into(),
        );
    };
    let Some(item_id) = draft
        .dispatched_item_id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
    else {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' has no linked task item to trigger"
        ))
        .into());
    };

    let ws = lease.get_workspace(&ws_id).await?;
    let item = lease.get_task_item(&item_id).await?;
    match item.status {
        TaskItemStatus::Pending
        | TaskItemStatus::Ready
        | TaskItemStatus::Paused
        | TaskItemStatus::Failed => {}
        other => {
            return Err(TaskFlowError::Conflict(format!(
                "linked task item '{}' is already {:?} and cannot be triggered",
                item.item_id, other
            ))
            .into());
        }
    }

    if matches!(
        ws.status,
        WorkspaceStatus::Migrating | WorkspaceStatus::Paused | WorkspaceStatus::Completed
    ) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is {} and cannot trigger draft '{}'",
            ws.workspace_id,
            ws.status.as_str(),
            draft_id
        ))
        .into());
    }
    if ws.status == WorkspaceStatus::Blocked {
        if item.status != TaskItemStatus::Failed {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is BLOCKED and cannot execute item '{}' until failed items are resolved",
                ws.workspace_id, item.item_id
            ))
            .into());
        }
        let all_items = lease.list_workspace_items(&ws_id).await?;
        let has_other_failed = all_items
            .iter()
            .any(|it| it.item_id != item.item_id && it.status == TaskItemStatus::Failed);
        if has_other_failed {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' has other failed items keeping it BLOCKED; resolve them before triggering draft '{}'",
                ws.workspace_id, draft_id
            ))
            .into());
        }
    }
    if ws.status != WorkspaceStatus::Unbound {
        let Some(ref node_id) = ws.assigned_node_id else {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' has no assigned node and cannot execute item '{}'",
                ws.workspace_id, item.item_id
            ))
            .into());
        };
        if lease
            .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
            .await?
            .is_some()
        {
            return Err(TaskFlowError::NodeBusy(format!(
                "node {node_id} is upgrading; please retry shortly"
            ))
            .into());
        }
        let node_view = lease.get_node(node_id).await?;
        if node_view.node.health_status != NodeHealthStatus::Healthy {
            return Err(TaskFlowError::Conflict(format!(
                "bound node '{node_id}' is {:?} and cannot execute item '{}'",
                node_view.node.health_status, item.item_id
            ))
            .into());
        }
        if !s
            .transport
            .is_node_schedulable_transport(&node_view.node)
            .await
        {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "bound node '{node_id}' reverse tunnel is offline and cannot execute item '{}'",
                item.item_id
            ))
            .into());
        }
    }

    if !item.depends_on.is_empty() {
        let all_items = lease.list_workspace_items(&ws_id).await?;
        let status_map: HashMap<&str, TaskItemStatus> = all_items
            .iter()
            .map(|it| (it.item_id.as_str(), it.status))
            .collect();
        let unmet: Vec<&str> = item
            .depends_on
            .iter()
            .filter(|dep| {
                !status_map
                    .get(dep.as_str())
                    .is_some_and(|st| st.is_satisfied_dependency())
            })
            .map(String::as_str)
            .collect();
        if !unmet.is_empty() {
            return Err(TaskFlowError::Conflict(format!(
                "linked task item '{}' is waiting on dependencies: {}",
                item.item_id,
                unmet.join(", ")
            ))
            .into());
        }
    }

    // Normalize empty session key to `"main"` so all drafts run serially on the main session
    // unless explicitly associated with an existing isolated session key.
    let mut effective_session_key = draft
        .dispatched_session_key
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string);

    if item.driver_mode == ExecutionDriverMode::AcpAgent && effective_session_key.is_none() {
        let mut cfg = item.acp_driver_config().unwrap_or_default();
        let resolved_sk = cfg
            .session_key
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or("main")
            .to_string();
        if cfg
            .session_key
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .is_none()
        {
            cfg.session_key = Some(resolved_sk.clone());
            lease
                .patch_task_item(
                    &item.item_id,
                    PatchTaskItemRequest {
                        driver_config: serde_json::to_value(&cfg).ok(),
                        ..Default::default()
                    },
                )
                .await?;
        }
        lease
            .update_draft_dispatched_session_key(&draft.draft_id, &resolved_sk)
            .await?;
        effective_session_key = Some(resolved_sk);
    }

    lease.enable_task_item_auto_dispatch(&item.item_id).await?;

    if item.status == TaskItemStatus::Paused {
        lease
            .apply_task_item_action(
                &item.item_id,
                TaskItemAction::Resume,
                Some("triggered from draft inbox"),
            )
            .await?;
    } else if item.status == TaskItemStatus::Failed {
        lease
            .apply_task_item_action(
                &item.item_id,
                TaskItemAction::Retry,
                Some("triggered from draft inbox"),
            )
            .await?;
    }

    let _ = lease
        .wait_workspace_post_turn_closure_clear(&ws_id, Duration::from_millis(3000))
        .await;
    let latest_ws = lease.get_workspace(&ws_id).await?;
    let dispatch_state = if latest_ws.status == WorkspaceStatus::Unbound {
        let _ = s.external.publish(
            WORKSPACE_SCHEDULABLE,
            Destination::Broadcast,
            WorkspaceSchedulableEvent {
                workspace_id: ws_id.clone(),
            },
            MessageOptions::default(),
            PublishPolicy::DropNewest,
        );
        "SCHEDULING".to_string()
    } else if (lease.is_workspace_post_turn_closure_in_flight(&ws_id)
        || lease.get_blocking_review_cycle(&ws_id).await?.is_some())
        && matches!(
            latest_ws.status,
            WorkspaceStatus::Idle | WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
        )
    {
        "QUEUED_FOR_NEXT_IDLE".to_string()
    } else if matches!(
        latest_ws.status,
        WorkspaceStatus::Idle | WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
    ) {
        let handle = crate::messages::request_external_wait::<_, Value>(
            &s.external,
            CONTROL_WORKSPACES_DISPATCH_NEXT,
            Destination::Component(ComponentRef::module("state-ledger")),
            WorkspaceDispatchNextMsg {
                workspace_id: ws_id.clone(),
                preferred_item_id: Some(item.item_id.clone()),
            },
            MessageOptions {
                lane_key: Some(format!("dispatch:{ws_id}")),
                ..Default::default()
            },
        )
        .await
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let reply = handle
            .wait(Duration::from_secs(60))
            .await
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let reply_val = decode_reply::<Value>(reply)?;
        if reply_val.get("dispatched").and_then(Value::as_bool) == Some(true)
            || item_already_dispatched(&lease, &item.item_id).await
        {
            "DISPATCHED".to_string()
        } else if reply_val.get("deferred").and_then(Value::as_bool) == Some(true) {
            "QUEUED_FOR_NEXT_IDLE".to_string()
        } else {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' could not dispatch item '{}' immediately (bound node may be offline, upgrading, or busy)",
                ws_id, item.item_id
            ))
            .into());
        }
    } else {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is {} and cannot execute item '{}'",
            latest_ws.workspace_id,
            latest_ws.status.as_str(),
            item.item_id
        ))
        .into());
    };

    let updated_draft = lease.get_draft(&draft_id).await?;
    Ok(Json(TriggerDraftResponse {
        draft: updated_draft,
        workspace_id: ws_id,
        item_id: item.item_id,
        session_key: effective_session_key,
        dispatch_state,
        migrated_session_key: false,
    }))
}

async fn item_already_dispatched(lease: &taskflow_storage::TaskFlowRepo, item_id: &str) -> bool {
    lease.get_task_item(item_id).await.is_ok_and(|it| {
        !matches!(
            it.status,
            TaskItemStatus::Pending | TaskItemStatus::Ready | TaskItemStatus::Paused
        )
    })
}

pub(crate) struct CreatedDraftFollowup {
    pub(crate) workspace_id: String,
    pub(crate) task_id: String,
    pub(crate) item_id: String,
    pub(crate) session_key: String,
    pub(crate) followup_round: u32,
}

pub(crate) struct DraftFollowupParams<'a> {
    pub(crate) draft_id: &'a str,
    pub(crate) expected_item_id: Option<&'a str>,
    pub(crate) instruction: Option<&'a str>,
    pub(crate) include_unchecked_action_items: bool,
    pub(crate) agent_profile_override: Option<&'a str>,
    pub(crate) trigger_immediately: bool,
    pub(crate) review_status: Option<&'a str>,
    pub(crate) review_note: Option<&'a str>,
}

fn build_followup_prompt(
    draft: &DraftEntry,
    round: u32,
    trigger_source_note: Option<&str>,
    instruction: Option<&str>,
    unchecked_actions: &[String],
    previous_outcome_preview: Option<&str>,
) -> String {
    let mut lines = Vec::new();
    lines.push(format!(
        "【来自 L0 临时草案 {} 的第 {} 轮补充执行】",
        draft.draft_id, round
    ));
    if let Some(note) = trigger_source_note
        .map(|s| s.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("触发来源：系统自动核验补充（{note}）"));
    }
    if let Some(title) = draft
        .title
        .as_deref()
        .map(|s| s.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("标题：{title}"));
    }
    if let Some(ref summary) = draft.organized_summary {
        lines.push(format!("整理摘要：{summary}"));
    }
    if let Some(inst) = instruction.map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(format!("本轮补充要求 / 遗漏修复重点：\n{inst}"));
    }
    if !unchecked_actions.is_empty() {
        lines.push("尚未勾选完成的行动项（请逐项核对并补齐）：".to_string());
        for (idx, it) in unchecked_actions.iter().enumerate() {
            lines.push(format!("{}. {}", idx + 1, it));
        }
    }
    if let Some(prev) = previous_outcome_preview
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        lines.push(format!("上一轮执行摘要：\n{prev}"));
    }
    if draft.dispatched_commit_sha.is_some() {
        lines.push(format!(
            "草案归档说明文件路径：drafts/{}/DRAFT.md",
            draft.draft_id
        ));
    }
    lines.push("原始需求全文参考：".to_string());
    lines.push(draft.raw_content.clone());
    lines.push(
        "请在保留已有有效改动的基础上，完整补齐上述遗漏内容并执行对应验证，完成后清晰汇报改动与验证结果。"
            .to_string(),
    );
    lines.join("\n")
}

pub(crate) async fn create_draft_followup_item(
    repo: &TaskFlowRepo,
    params: DraftFollowupParams<'_>,
) -> TaskFlowResult<CreatedDraftFollowup> {
    let DraftFollowupParams {
        draft_id,
        expected_item_id,
        instruction,
        include_unchecked_action_items,
        agent_profile_override,
        trigger_immediately,
        review_status,
        review_note,
    } = params;
    let draft = repo.get_draft(draft_id).await?;
    if draft.status != DraftStatus::Dispatched {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' is {}, only DISPATCHED drafts can run follow-up execution",
            draft.status.as_str()
        )));
    }
    if let Some(exp) = expected_item_id.map(str::trim).filter(|s| !s.is_empty())
        && draft.dispatched_item_id.as_deref() != Some(exp)
    {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' linked item changed concurrently before follow-up"
        )));
    }
    let ws_id = draft
        .dispatched_workspace_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            TaskFlowError::Conflict(format!("draft '{draft_id}' has no target workspace"))
        })?;
    let ws = repo.get_workspace(&ws_id).await?;
    if matches!(
        ws.status,
        WorkspaceStatus::Migrating | WorkspaceStatus::Paused
    ) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is {} and cannot run follow-up for draft '{}'",
            ws.workspace_id,
            ws.status.as_str(),
            draft_id
        )));
    }

    let prev_item = if let Some(ref iid) = draft.dispatched_item_id
        && !iid.trim().is_empty()
    {
        repo.get_task_item(iid).await.ok()
    } else {
        None
    };
    if let Some(ref pi) = prev_item {
        if matches!(
            pi.status,
            TaskItemStatus::Running | TaskItemStatus::AwaitingInput
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "linked task item '{}' is currently {:?}; wait for it to finish before starting a follow-up",
                pi.item_id, pi.status
            )));
        }
        if pi.status == TaskItemStatus::SessionIdle {
            return Err(TaskFlowError::Conflict(format!(
                "linked ACP session item '{}' is currently SESSION_IDLE; continue the conversation in the workspace console instead of creating a separate follow-up item",
                pi.item_id
            )));
        }
    }

    if ws.status == WorkspaceStatus::Blocked {
        let all_items = repo.list_workspace_items(&ws_id).await?;
        let prev_id = prev_item.as_ref().map(|pi| pi.item_id.as_str());
        let has_other_failed = all_items
            .iter()
            .any(|it| it.status == TaskItemStatus::Failed && Some(it.item_id.as_str()) != prev_id);
        if has_other_failed {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' is BLOCKED by other failed items; resolve them before starting a follow-up for draft '{}'",
                ws.workspace_id, draft_id
            )));
        }
    }

    let unchecked_actions: Vec<String> = if include_unchecked_action_items {
        draft
            .action_items
            .iter()
            .enumerate()
            .filter_map(|(idx, text)| {
                let done = draft.action_items_done.get(idx).copied().unwrap_or(false);
                let clean = text.trim();
                if !done
                    && !clean.is_empty()
                    && !crate::draft_triage::is_synthetic_l1_dispatch_hint(clean)
                {
                    Some(clean.to_string())
                } else {
                    None
                }
            })
            .collect()
    } else {
        vec![]
    };
    let clean_instruction = instruction.map(str::trim).filter(|s| !s.is_empty());
    if clean_instruction.is_none() && unchecked_actions.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "请填写补充执行说明，或确保存在未勾选完成的行动项".into(),
        ));
    }

    let next_round = draft.followup_count.saturating_add(1);
    let base_title = draft
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("草案任务 {}", draft.draft_id));
    let existing_task_id = if let Some(ref tid) = draft.dispatched_task_id
        && !tid.trim().is_empty()
        && repo.get_work_task(tid).await.is_ok()
    {
        Some(tid.clone())
    } else {
        None
    };
    let create_task_req = if existing_task_id.is_some() {
        None
    } else {
        Some(CreateWorkTaskRequest {
            task_id: None,
            seq_order: None,
            name: base_title.clone(),
            goal_description: draft
                .organized_summary
                .clone()
                .unwrap_or_else(|| draft.raw_content.chars().take(240).collect()),
            priority: draft.priority.unwrap_or(TaskPriority::P2),
            task_params: json!({
                "source_draft_id": draft.draft_id,
            }),
        })
    };

    let agent_profile = match agent_profile_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            prev_item
                .as_ref()
                .and_then(|pi| pi.acp_driver_config().map(|c| c.agent_profile))
        }) {
        Some(p) => p,
        None => {
            crate::control_http::resolve_effective_acp_profile(
                repo,
                None,
                Some(&ws),
                ws.assigned_node_id.as_deref(),
            )
            .await
        }
    };

    let session_key = "main".to_string();
    let prev_preview = draft
        .execution
        .as_ref()
        .and_then(|e| e.outcome_preview.as_deref());
    let trigger_source_note = if review_status == Some("AUTO_FOLLOWUP_TRIGGERED") {
        Some(
            review_note
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("检测到未完项"),
        )
    } else {
        None
    };
    let prompt = build_followup_prompt(
        &draft,
        next_round,
        trigger_source_note,
        clean_instruction,
        &unchecked_actions,
        prev_preview,
    );

    let mut driver_cfg = json!({
        "agent_profile": agent_profile,
        "session_key": session_key,
        "session_mode": "SINGLE_TURN",
        "prompt": prompt,
    });
    let prev_acp_cfg = prev_item.as_ref().and_then(|pi| pi.acp_driver_config());
    let inherit_ws_defaults = crate::control_http::workspace_defaults_match_target_profile(
        repo,
        &ws,
        &agent_profile,
        None,
    )
    .await;
    if let Some(map) = driver_cfg.as_object_mut() {
        apply_workspace_acp_defaults_to_driver_cfg(
            map,
            &ws,
            &agent_profile,
            inherit_ws_defaults,
            prev_acp_cfg.as_ref(),
        );
        if !trigger_immediately {
            map.insert("auto_dispatch".to_string(), Value::Bool(false));
        }
    }

    let create_item_req = CreateTaskItemRequest {
        item_id: None,
        step_index: None,
        name: format!("{base_title}（补充第 {next_round} 轮）"),
        depends_on: vec![],
        exec_type: "PROCESS".to_string(),
        driver_mode: ExecutionDriverMode::AcpAgent,
        driver_config: Some(driver_cfg),
        exec_command: String::new(),
        quiesce_hook_cmd: None,
        env_overrides: Default::default(),
        resumable: true,
        cross_platform: true,
    };

    let cas_expected_item = expected_item_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or(draft.dispatched_item_id.as_deref())
        .map(str::to_string);
    let supersede_failed_item_id = prev_item
        .as_ref()
        .filter(|pi| pi.status == TaskItemStatus::Failed)
        .map(|pi| pi.item_id.clone());

    let atomic = repo
        .create_draft_followup_atomic(AtomicDraftFollowupInput {
            draft_id: draft.draft_id.clone(),
            expected_item_id: cas_expected_item,
            workspace_id: ws_id.clone(),
            existing_task_id,
            create_task_req,
            create_item_req,
            session_key: session_key.clone(),
            review_status: review_status.map(str::to_string),
            review_note: review_note.map(str::to_string),
            supersede_failed_item_id,
        })
        .await?;

    Ok(CreatedDraftFollowup {
        workspace_id: ws_id,
        task_id: atomic.task_id,
        item_id: atomic.item.item_id,
        session_key,
        followup_round: next_round,
    })
}

async fn followup_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
    body: Option<Json<FollowupDraftRequest>>,
) -> Result<Json<FollowupDraftResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _guard = DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let trigger_now = req.trigger_immediately.unwrap_or(true);
    let prev_draft = lease.get_draft(&draft_id).await.ok();
    let manual_note = req
        .instruction
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("人工发起补充执行（带入未勾选行动项）");
    let created = create_draft_followup_item(
        &lease,
        DraftFollowupParams {
            draft_id: &draft_id,
            expected_item_id: None,
            instruction: req.instruction.as_deref(),
            include_unchecked_action_items: req.include_unchecked_action_items.unwrap_or(true),
            agent_profile_override: req.agent_profile.as_deref(),
            trigger_immediately: trigger_now,
            review_status: Some("MANUAL_FOLLOWUP"),
            review_note: Some(manual_note),
        },
    )
    .await?;

    if let Some(prev) = prev_draft.as_ref()
        && let Some(prev_sk) = prev.dispatched_session_key.as_deref().map(str::trim)
        && is_ephemeral_draft_session_key(prev_sk)
        && prev_sk != created.session_key.trim()
        && let Some(prev_ws) = prev.dispatched_workspace_id.as_deref()
    {
        let repo_handle = s.repo_handle.clone();
        let git_handle = s.git_handle.clone();
        let transport = s.transport.clone();
        let prev_ws = prev_ws.to_string();
        let prev_sk = prev_sk.to_string();
        let prev_draft_id = prev.draft_id.clone();
        let prev_title = prev.title.clone();
        let new_sk = created.session_key.clone();
        tokio::spawn(async move {
            if let Err(err) = crate::subsession_lifecycle::destroy_ephemeral_draft_subsession(
                &repo_handle,
                Some(&git_handle),
                &transport,
                &prev_ws,
                &prev_sk,
                None,
                Some(json!({
                    "draft_id": prev_draft_id,
                    "title": prev_title,
                    "session_key": prev_sk,
                    "superseded_by_session_key": new_sk,
                    "destroyed_reason": "followup_superseded",
                })),
                false,
            )
            .await
            {
                tracing::warn!(
                    draft_id = %prev_draft_id,
                    old_session_key = %prev_sk,
                    new_session_key = %new_sk,
                    error = %err,
                    "best-effort purge of superseded followup sub-session failed"
                );
            }
        });
    }

    let dispatch_state = if !trigger_now {
        "QUEUED".to_string()
    } else if item_already_dispatched(&lease, &created.item_id).await {
        "DISPATCHED".to_string()
    } else {
        let latest_ws = lease.get_workspace(&created.workspace_id).await?;
        if latest_ws.status == WorkspaceStatus::Unbound {
            let _ = s.external.publish(
                WORKSPACE_SCHEDULABLE,
                Destination::Broadcast,
                WorkspaceSchedulableEvent {
                    workspace_id: created.workspace_id.clone(),
                },
                MessageOptions::default(),
                PublishPolicy::DropNewest,
            );
            "SCHEDULING".to_string()
        } else if matches!(
            latest_ws.status,
            WorkspaceStatus::Idle | WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
        ) {
            let handle = crate::messages::request_external_wait::<_, Value>(
                &s.external,
                CONTROL_WORKSPACES_DISPATCH_NEXT,
                Destination::Component(ComponentRef::module("state-ledger")),
                WorkspaceDispatchNextMsg {
                    workspace_id: created.workspace_id.clone(),
                    preferred_item_id: Some(created.item_id.clone()),
                },
                MessageOptions {
                    lane_key: Some(format!("dispatch:{}", created.workspace_id)),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            match handle.wait(Duration::from_secs(60)).await {
                Ok(reply) => match decode_reply::<Value>(reply) {
                    Ok(v) if v.get("dispatched").and_then(Value::as_bool) == Some(true) => {
                        "DISPATCHED".to_string()
                    }
                    _ if item_already_dispatched(&lease, &created.item_id).await => {
                        "DISPATCHED".to_string()
                    }
                    Ok(v) if v.get("deferred").and_then(Value::as_bool) == Some(true) => {
                        "QUEUED_FOR_NEXT_IDLE".to_string()
                    }
                    _ => "QUEUED".to_string(),
                },
                Err(_) if item_already_dispatched(&lease, &created.item_id).await => {
                    "DISPATCHED".to_string()
                }
                Err(_) => "QUEUED".to_string(),
            }
        } else if item_already_dispatched(&lease, &created.item_id).await {
            "DISPATCHED".to_string()
        } else {
            "QUEUED".to_string()
        }
    };

    let updated_draft = lease.get_draft(&draft_id).await?;
    Ok(Json(FollowupDraftResponse {
        draft: updated_draft,
        workspace_id: created.workspace_id,
        task_id: created.task_id,
        created_item_id: created.item_id,
        session_key: created.session_key,
        followup_round: created.followup_round,
        dispatch_state,
    }))
}

async fn reclaim_draft_subsession_best_effort(
    s: &HttpState,
    lease: &taskflow_storage::TaskFlowRepo,
    draft: &DraftEntry,
    reason: &str,
) {
    let Some(ws_id) = draft.dispatched_workspace_id.as_deref() else {
        return;
    };
    let session_key = draft
        .dispatched_session_key
        .clone()
        .filter(|k| !k.trim().is_empty())
        .unwrap_or_else(|| "main".to_string());
    if is_ephemeral_draft_session_key(&session_key) {
        if draft.subsession_reclaim_status == Some(SubsessionReclaimStatus::Destroyed) {
            return;
        }
        let mark_destroyed = matches!(
            reason,
            "complete" | "archive" | "reopen" | "batch-complete" | "batch-archive" | "batch-reopen"
        );
        let reclaim_record = json!({
            "draft_id": draft.draft_id,
            "title": draft.title,
            "session_key": session_key,
            "task_id": draft.dispatched_task_id,
            "item_id": draft.dispatched_item_id,
            "main_review_summary": draft.main_review_summary,
            "destroyed_reason": reason,
        });
        if let Err(err) = crate::subsession_lifecycle::destroy_ephemeral_draft_subsession(
            &s.repo_handle,
            Some(&s.git_handle),
            &s.transport,
            ws_id,
            &session_key,
            if mark_destroyed {
                Some(draft.draft_id.as_str())
            } else {
                None
            },
            Some(reclaim_record),
            false,
        )
        .await
        {
            tracing::warn!(
                draft_id = %draft.draft_id,
                workspace_id = %ws_id,
                session_key = %session_key,
                reason,
                error = %err,
                "best-effort purge of ephemeral draft sub-session failed"
            );
        }
        return;
    }

    let Ok(ws) = lease.get_workspace(ws_id).await else {
        return;
    };
    if ws.assigned_node_id.is_none() {
        let _ = lease
            .complete_session_idle_items_for_session(ws_id, &session_key)
            .await;
        return;
    }
    let cmd = WorkspaceInputCommand {
        expected_epoch: ws.current_epoch,
        idempotency_key: format!(
            "draft-{reason}-{}-{}",
            draft.draft_id,
            Uuid::new_v4().simple()
        ),
        payload: WorkspaceInputPayload::CloseSession {
            session_key: session_key.clone(),
            purge: false,
            reclaim_record: None,
        },
    };
    match crate::messages::request_external_wait::<_, Value>(
        &s.external,
        HOSTING_PROXY_INPUT,
        Destination::Component(ComponentRef::module("hosting-proxy")),
        ProxyInputMsg {
            workspace_id: ws_id.to_string(),
            cmd,
            skip_eval_gate_wait: false,
            allow_review_supplement: false,
            expected_review_cycle_id: None,
        },
        MessageOptions::default(),
    )
    .await
    {
        Ok(handle) => match handle.wait(Duration::from_secs(30)).await {
            Ok(reply) => match decode_reply::<WorkspaceInputAck>(reply) {
                Ok(_) => {
                    let _ = lease
                        .complete_session_idle_items_for_session(ws_id, &session_key)
                        .await;
                }
                Err(err) => {
                    tracing::warn!(
                        draft_id = %draft.draft_id,
                        workspace_id = %ws_id,
                        session_key = %session_key,
                        reason,
                        error = %err,
                        "best-effort CloseSession rejected by node while finishing draft"
                    );
                }
            },
            Err(err) => {
                tracing::warn!(
                    draft_id = %draft.draft_id,
                    workspace_id = %ws_id,
                    session_key = %session_key,
                    reason,
                    error = %err,
                    "best-effort CloseSession timed out or failed while finishing draft"
                );
            }
        },
        Err(err) => {
            tracing::warn!(
                draft_id = %draft.draft_id,
                workspace_id = %ws_id,
                reason,
                error = %err,
                "best-effort CloseSession request dispatch failed"
            );
        }
    }
}

async fn complete_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
    body: Option<Json<CompleteDraftRequest>>,
) -> Result<Json<DraftEntry>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _dispatch_guard =
        DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let draft = lease.get_draft(&draft_id).await?;
    if draft.status == DraftStatus::Merged {
        return Err(TaskFlowError::Conflict(format!(
            "draft '{draft_id}' is MERGED and cannot be marked COMPLETED"
        ))
        .into());
    }

    // Best-effort reclaim linked isolated `draft-*` sub-session by default (unless caller
    // explicitly sets `complete_acp_session = false`), and only close `"main"` when explicitly requested.
    let is_isolated_draft_session = draft
        .dispatched_session_key
        .as_deref()
        .is_some_and(is_ephemeral_draft_session_key);
    let should_reclaim = req
        .complete_acp_session
        .unwrap_or(is_isolated_draft_session);
    let completed_by = if draft.status == DraftStatus::Dispatched {
        "MANUAL_REVIEW"
    } else {
        "MANUAL"
    };
    let mut updated = lease
        .complete_draft(&draft_id, req.resolution_summary, completed_by)
        .await?;
    if should_reclaim && draft.dispatched_workspace_id.is_some() {
        reclaim_draft_subsession_best_effort(&s, &lease, &draft, "complete").await;
        if let Ok(latest) = lease.get_draft(&draft_id).await {
            updated = latest;
        }
    }
    drop(lease);
    drop(_dispatch_guard);
    Ok(Json(updated))
}

async fn reopen_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(draft_id): Path<String>,
    body: Option<Json<ReopenDraftRequest>>,
) -> Result<Json<DraftEntry>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let _dispatch_guard =
        DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &draft_id).await?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let prev = lease.get_draft(&draft_id).await.ok();
    let mut updated = lease.reopen_draft(&draft_id).await?;
    if let Some(d) = prev.as_ref()
        && d.dispatched_session_key
            .as_deref()
            .is_some_and(is_ephemeral_draft_session_key)
    {
        reclaim_draft_subsession_best_effort(&s, &lease, d, "reopen").await;
        if let Ok(latest) = lease.get_draft(&draft_id).await {
            updated = latest;
        }
    }
    if let Some(reason) = body
        .and_then(|b| b.0.reason)
        .map(|r| r.trim().to_string())
        .filter(|r| !r.is_empty())
    {
        tracing::info!(
            draft_id = %draft_id,
            reopen_count = updated.reopen_count,
            reason = %reason,
            "draft reopened"
        );
    }
    Ok(Json(updated))
}

async fn batch_draft_action(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<BatchDraftActionRequest>,
) -> Result<Json<BatchDraftActionResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let mut unique_ids = Vec::new();
    let mut seen = HashSet::new();
    for raw in req.draft_ids {
        let trimmed = raw.trim().to_string();
        if !trimmed.is_empty() && seen.insert(trimmed.clone()) {
            unique_ids.push(trimmed);
        }
    }
    if unique_ids.is_empty() {
        return Err(TaskFlowError::InvalidRequest("draft_ids cannot be empty".into()).into());
    }
    if unique_ids.len() > 200 {
        return Err(TaskFlowError::InvalidRequest(
            "batch action supports at most 200 drafts".into(),
        )
        .into());
    }

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

    let mut resp = BatchDraftActionResponse::default();
    for id in unique_ids {
        let _dispatch_guard =
            match DispatchDraftGuard::acquire(s.dispatching_drafts.clone(), &id).await {
                Ok(g) => g,
                Err(err) => {
                    resp.skipped.push(BatchDraftSkippedItem {
                        draft_id: id,
                        reason: err.to_string(),
                    });
                    continue;
                }
            };
        match req.action {
            DraftBatchAction::Complete => {
                let prev = lease.get_draft(&id).await.ok();
                if let Some(ref d) = prev
                    && d.status == DraftStatus::Dispatched
                    && matches!(
                        d.execution.as_ref().map(|e| e.summary_state.as_str()),
                        Some("RUNNING" | "AWAITING_INPUT")
                    )
                {
                    resp.skipped.push(BatchDraftSkippedItem {
                        draft_id: id,
                        reason: "draft is currently running or awaiting input and cannot be batch-completed".to_string(),
                    });
                    continue;
                }
                let completed_by = if prev
                    .as_ref()
                    .is_some_and(|d| d.status == DraftStatus::Dispatched)
                {
                    "MANUAL_REVIEW"
                } else {
                    "MANUAL"
                };
                match lease
                    .complete_draft(&id, req.resolution_summary.clone(), completed_by)
                    .await
                {
                    Ok(_updated) => {
                        if let Some(d) = prev.as_ref()
                            && d.dispatched_session_key
                                .as_deref()
                                .is_some_and(is_ephemeral_draft_session_key)
                        {
                            reclaim_draft_subsession_best_effort(&s, &lease, d, "batch-complete")
                                .await;
                        }
                        resp.succeeded_ids.push(id);
                    }
                    Err(e) => resp.skipped.push(BatchDraftSkippedItem {
                        draft_id: id,
                        reason: e.to_string(),
                    }),
                }
            }
            DraftBatchAction::Keep => {
                match lease
                    .patch_draft(
                        &id,
                        PatchDraftRequest {
                            status: Some(DraftStatus::Kept),
                            ..Default::default()
                        },
                    )
                    .await
                {
                    Ok(_) => resp.succeeded_ids.push(id),
                    Err(e) => resp.skipped.push(BatchDraftSkippedItem {
                        draft_id: id,
                        reason: e.to_string(),
                    }),
                }
            }
            DraftBatchAction::Archive => {
                let prev = lease.get_draft(&id).await.ok();
                match lease
                    .patch_draft(
                        &id,
                        PatchDraftRequest {
                            status: Some(DraftStatus::Archived),
                            ..Default::default()
                        },
                    )
                    .await
                {
                    Ok(_) => {
                        if let Some(d) = prev.as_ref()
                            && d.dispatched_session_key
                                .as_deref()
                                .is_some_and(is_ephemeral_draft_session_key)
                        {
                            reclaim_draft_subsession_best_effort(&s, &lease, d, "batch-archive")
                                .await;
                        }
                        resp.succeeded_ids.push(id);
                    }
                    Err(e) => resp.skipped.push(BatchDraftSkippedItem {
                        draft_id: id,
                        reason: e.to_string(),
                    }),
                }
            }
            DraftBatchAction::Reopen => {
                let prev = lease.get_draft(&id).await.ok();
                match lease.reopen_draft(&id).await {
                    Ok(_) => {
                        if let Some(d) = prev.as_ref()
                            && d.dispatched_session_key
                                .as_deref()
                                .is_some_and(is_ephemeral_draft_session_key)
                        {
                            reclaim_draft_subsession_best_effort(&s, &lease, d, "batch-reopen")
                                .await;
                        }
                        resp.succeeded_ids.push(id);
                    }
                    Err(e) => resp.skipped.push(BatchDraftSkippedItem {
                        draft_id: id,
                        reason: e.to_string(),
                    }),
                }
            }
            DraftBatchAction::Delete => {
                let draft = match lease.get_draft(&id).await {
                    Ok(d) => d,
                    Err(e) => {
                        resp.skipped.push(BatchDraftSkippedItem {
                            draft_id: id,
                            reason: e.to_string(),
                        });
                        continue;
                    }
                };
                if draft.status == DraftStatus::Dispatched {
                    resp.skipped.push(BatchDraftSkippedItem {
                        draft_id: id,
                        reason: "推进中草案受保护，请先完成或退回后再删除".into(),
                    });
                    continue;
                }
                if draft
                    .dispatched_session_key
                    .as_deref()
                    .is_some_and(is_ephemeral_draft_session_key)
                {
                    reclaim_draft_subsession_best_effort(&s, &lease, &draft, "batch-delete").await;
                }
                let local_count = draft
                    .attachments
                    .iter()
                    .filter(|a| a.handover_status != AttachmentHandoverStatus::HandedOver)
                    .count() as u64;
                let local_bytes: u64 = draft
                    .attachments
                    .iter()
                    .filter(|a| a.handover_status != AttachmentHandoverStatus::HandedOver)
                    .map(|a| a.size_bytes)
                    .sum();
                match lease.delete_draft(&id).await {
                    Ok(paths) => {
                        remove_local_attachments(&s.draft_attachments_dir, &paths);
                        resp.freed_attachments += local_count;
                        resp.freed_bytes = resp.freed_bytes.saturating_add(local_bytes);
                        resp.succeeded_ids.push(id);
                    }
                    Err(e) => resp.skipped.push(BatchDraftSkippedItem {
                        draft_id: id,
                        reason: e.to_string(),
                    }),
                }
            }
            DraftBatchAction::Retriage => match lease.set_draft_triage_pending(&id).await {
                Ok(_) => {
                    s.triage_coord.enqueue(id.clone(), None, false);
                    resp.succeeded_ids.push(id);
                }
                Err(e) => resp.skipped.push(BatchDraftSkippedItem {
                    draft_id: id,
                    reason: e.to_string(),
                }),
            },
        }
    }
    drop(lease);

    Ok(Json(resp))
}

async fn get_draft_consistency(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<DraftDispatchConsistencyReport>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let report = lease
        .audit_and_reconcile_orphaned_draft_dispatches(false)
        .await?;
    Ok(Json(report))
}

async fn reconcile_draft_consistency(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<DraftDispatchConsistencyReport>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let report = lease
        .audit_and_reconcile_orphaned_draft_dispatches(true)
        .await?;
    if report.anomalies_repaired > 0 {
        tracing::warn!(
            event = "draft_dispatch_consistency_repaired",
            source = "manual_reconcile",
            checked = report.checked_undispatched_drafts,
            found = report.anomalies_found,
            repaired = report.anomalies_repaired,
            "manual consistency reconcile repaired orphaned draft dispatch(es)"
        );
    }
    Ok(Json(report))
}

async fn preview_cleanup_drafts(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<DraftCleanupRequest>,
) -> Result<Json<DraftCleanupPreviewResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.preview_cleanup_drafts(&req).await?))
}

async fn execute_cleanup_drafts(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<DraftCleanupRequest>,
) -> Result<Json<DraftCleanupResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (resp, cleanup_paths) = lease.execute_cleanup_drafts(&req).await?;
    remove_local_attachments(&s.draft_attachments_dir, &cleanup_paths);
    Ok(Json(resp))
}

async fn get_cleanup_settings(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<DraftCleanupSettings>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_draft_cleanup_settings().await?))
}

async fn put_cleanup_settings(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<UpdateDraftCleanupSettingsRequest>,
) -> Result<Json<DraftCleanupSettings>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.update_draft_cleanup_settings(req).await?))
}

pub(crate) async fn run_scheduled_draft_cleanup_once(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    attachments_dir: &FsPath,
) {
    let Ok(lease) = repo_handle.acquire() else {
        return;
    };
    let settings = match lease.get_draft_cleanup_settings().await {
        Ok(s) => s,
        Err(err) => {
            tracing::warn!(error = %err, "read draft cleanup settings failed");
            return;
        }
    };
    if !settings.enabled {
        return;
    }
    if let Some(ref last_run) = settings.last_run_at
        && let Ok(parsed) = DateTime::parse_from_rfc3339(last_run)
    {
        let elapsed = Utc::now().signed_duration_since(parsed.with_timezone(&Utc));
        if elapsed < chrono::Duration::hours(6) {
            return;
        }
    }

    let req = DraftCleanupRequest {
        statuses: settings.statuses,
        older_than_days: Some(settings.retention_days),
        domain: None,
        preserve_retained_fallback_attachments: Some(
            settings.preserve_retained_fallback_attachments,
        ),
        draft_ids: None,
    };
    match lease.execute_cleanup_drafts(&req).await {
        Ok((resp, paths)) => {
            remove_local_attachments(attachments_dir, &paths);
            if let Err(err) = lease
                .record_draft_cleanup_run(resp.deleted_count, resp.freed_bytes)
                .await
            {
                tracing::warn!(error = %err, "record draft cleanup run failed");
            }
            if resp.deleted_count > 0 {
                tracing::info!(
                    deleted_count = resp.deleted_count,
                    freed_attachments = resp.freed_attachments,
                    freed_bytes = resp.freed_bytes,
                    "scheduled terminal draft cleanup completed"
                );
            }
        }
        Err(err) => {
            tracing::warn!(error = %err, "scheduled terminal draft cleanup failed");
        }
    }
}

async fn get_triage_settings(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<DraftTriageSettings>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_draft_triage_settings().await?))
}

async fn put_triage_settings(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<UpdateDraftTriageSettingsRequest>,
) -> Result<Json<DraftTriageSettings>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.update_draft_triage_settings(req).await?))
}

async fn post_test_triage(
    State(s): State<HttpState>,
    headers: HeaderMap,
    candidate: Option<Json<UpdateDraftTriageSettingsRequest>>,
) -> Result<Json<TestDraftTriageSettingsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(
        test_triage_settings(&lease, &s.transport, candidate.map(|c| c.0)).await?,
    ))
}

async fn list_ingest_tokens(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<Vec<taskflow_proto::DraftIngestTokenSummary>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.list_draft_ingest_tokens().await?))
}

async fn create_ingest_token(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateDraftIngestTokenRequest>,
) -> Result<(StatusCode, Json<CreateDraftIngestTokenResponse>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok((
        StatusCode::CREATED,
        Json(lease.create_draft_ingest_token(req).await?),
    ))
}

async fn patch_ingest_token(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(token_id): Path<String>,
    Json(req): Json<PatchDraftIngestTokenRequest>,
) -> Result<Json<taskflow_proto::DraftIngestTokenSummary>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.patch_draft_ingest_token(&token_id, req).await?))
}

async fn rotate_ingest_token(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(token_id): Path<String>,
) -> Result<Json<CreateDraftIngestTokenResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.rotate_draft_ingest_token(&token_id).await?))
}

async fn delete_ingest_token(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(token_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.delete_draft_ingest_token(&token_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

// -----------------------------------------------------------------------------
// External Webhook / Shortcuts Ingest API (`draft_ingest_tokens` Bearer Auth)
// -----------------------------------------------------------------------------

async fn ingest_external_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<IngestDraftResponse>), AppHttpError> {
    let raw_auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim();
    let bearer = raw_auth
        .strip_prefix("Bearer ")
        .or_else(|| raw_auth.strip_prefix("bearer "))
        .map(str::trim)
        .unwrap_or("");
    if bearer.is_empty() {
        return Err(TaskFlowError::Unauthorized("missing ingest Bearer token".into()).into());
    }

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let tok = lease
        .verify_draft_ingest_token(bearer)
        .await?
        .ok_or_else(|| TaskFlowError::Unauthorized("invalid or disabled ingest token".into()))?;
    let _inflight_guard =
        IngestInflightGuard::acquire(s.ingest_inflight.clone(), &tok.token_id).await?;

    let header_idem = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json");

    let (req, files) = if ct.to_ascii_lowercase().starts_with("multipart/form-data") {
        let form = parse_multipart_form_data(ct, &body)?;
        let mut req: IngestDraftRequest = if let Some(meta_raw) = form.fields.get("metadata") {
            serde_json::from_str(meta_raw)
                .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid metadata JSON: {e}")))?
        } else {
            IngestDraftRequest::default()
        };
        if let Some(c) = form
            .fields
            .get("content")
            .or_else(|| form.fields.get("raw_content"))
        {
            req.content = c.clone();
        }
        if let Some(t) = form.fields.get("title").filter(|v| !v.trim().is_empty()) {
            req.title = Some(t.clone());
        }
        if let Some(d) = form
            .fields
            .get("domain")
            .and_then(|v| DraftDomain::parse(v))
        {
            req.domain = Some(d);
        }
        if let Some(k) = form.fields.get("kind").and_then(|v| DraftKind::parse(v)) {
            req.kind = Some(k);
        }
        if let Some(tags) = form.fields.get("tags") {
            req.tags = Some(parse_tags_field(tags));
        }
        if let Some(hint) = form
            .fields
            .get("workspace_hint")
            .filter(|v| !v.trim().is_empty())
        {
            req.workspace_hint = Some(hint.clone());
        }
        if let Some(ws_id) = form
            .fields
            .get("workspace_id")
            .or_else(|| form.fields.get("matched_workspace_id"))
            .filter(|v| !v.trim().is_empty())
        {
            req.workspace_id = Some(ws_id.clone());
        }
        if let Some(v) = parse_opt_bool_field(
            "dispatch_immediately",
            form.fields.get("dispatch_immediately"),
        )? {
            req.dispatch_immediately = Some(v);
        }
        if let Some(m) = parse_opt_dispatch_mode_field(form.fields.get("dispatch_mode"))? {
            req.dispatch_mode = Some(m);
        }
        if let Some(v) = parse_opt_bool_field(
            "dispatch_trigger_immediately",
            form.fields.get("dispatch_trigger_immediately"),
        )? {
            req.dispatch_trigger_immediately = Some(v);
        }
        if let Some(v) = parse_opt_bool_field("strict_prefix", form.fields.get("strict_prefix"))? {
            req.strict_prefix = Some(v);
        }
        if let Some(ext) = form
            .fields
            .get("external_ref")
            .filter(|v| !v.trim().is_empty())
        {
            req.external_ref = Some(ext.clone());
        }
        (req, form.files)
    } else {
        let req: IngestDraftRequest = serde_json::from_slice(&body)
            .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid JSON body: {e}")))?;
        if req.attachments.len() > MAX_DRAFT_ATTACHMENTS_COUNT {
            return Err(TaskFlowError::InvalidRequest(format!(
                "draft exceeds maximum {MAX_DRAFT_ATTACHMENTS_COUNT} attachments"
            ))
            .into());
        }
        let mut decoded = Vec::with_capacity(req.attachments.len());
        for a in &req.attachments {
            let bytes = BASE64.decode(a.content_base64.trim()).map_err(|e| {
                TaskFlowError::InvalidRequest(format!(
                    "invalid base64 attachment '{}': {e}",
                    a.filename
                ))
            })?;
            decoded.push(MultipartFilePart {
                filename: sanitize_attachment_filename(&a.filename),
                content_type: a.mime_type.clone(),
                data: bytes,
            });
        }
        (req, decoded)
    };

    if req.content.trim().is_empty() && files.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "ingest draft requires content or at least one attachment".into(),
        )
        .into());
    }
    let final_raw_content = if req.content.trim().is_empty() {
        "（外部附件推送）".to_string()
    } else {
        req.content
    };
    validate_raw_content_bounds(&final_raw_content)?;
    prevalidate_uploaded_attachments(0, 0, &files)?;

    let external_ref = req
        .external_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or(header_idem);

    // Check existing idempotent draft BEFORE validating/resolving live workspace directives so retries remain strictly idempotent even if workspaces changed.
    if let Some(ref ext) = external_ref
        && let Some(existing) = lease.find_draft_by_ingest_ref(&tok.token_id, ext).await?
    {
        return Ok((
            StatusCode::OK,
            Json(IngestDraftResponse {
                draft: existing,
                deduplicated: true,
            }),
        ));
    }

    // Only lock explicit per-request overrides, leaving token defaults enrichable by auto-triage.
    let mut initial_locked = Vec::new();
    if req.title.as_deref().is_some_and(|s| !s.trim().is_empty()) {
        initial_locked.push("title".to_string());
    }
    if req.domain.is_some() {
        initial_locked.push("domain".to_string());
    }
    if req.kind.is_some() {
        initial_locked.push("kind".to_string());
    }
    if req.tags.as_ref().is_some_and(|t| !t.is_empty()) {
        initial_locked.push("tags".to_string());
    }

    let mut merged_tags = tok.default_tags.clone();
    if let Some(t) = req.tags {
        merged_tags.extend(t);
    }
    let workspace_hint = req
        .workspace_hint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or(tok.default_workspace_hint.clone());

    let plan = resolve_draft_submission_plan(
        &lease,
        DraftSubmissionOptions {
            raw_content: &final_raw_content,
            workspace_id: req.workspace_id.as_deref(),
            dispatch_immediately: req.dispatch_immediately,
            dispatch_mode: req.dispatch_mode,
            trigger_immediately: req.dispatch_trigger_immediately,
            strict_prefix: req.strict_prefix,
            token_allow_direct_dispatch: Some(tok.allow_direct_dispatch),
        },
    )
    .await?;

    if plan.locked_ws.is_some() {
        initial_locked.push("matched_workspace_id".to_string());
    }

    let (mut created, deduplicated) = lease
        .create_or_get_draft_by_ingest_ref(CreateDraftRecord {
            draft_id: None,
            raw_content: final_raw_content,
            source: tok.default_source,
            source_token_id: Some(tok.token_id.clone()),
            external_ref,
            title: req.title,
            domain: req.domain.or(tok.default_domain),
            kind: req.kind.or(tok.default_kind),
            tags: merged_tags,
            priority: None,
            matched_workspace_id: plan
                .locked_ws
                .as_ref()
                .map(|(w, _, _)| w.workspace_id.clone()),
            match_confidence: plan.locked_ws.as_ref().map(|(_, c, _)| *c),
            match_reason: plan.initial_match_reason.clone(),
            match_candidates: plan.initial_candidates.clone(),
            matched_catalog_rev: if plan.locked_ws.is_some() || !plan.initial_candidates.is_empty()
            {
                Some(plan.catalog_rev)
            } else {
                None
            },
            initial_locked_fields: Some(initial_locked),
            origin: None,
        })
        .await?;

    if deduplicated {
        return Ok((
            StatusCode::OK,
            Json(IngestDraftResponse {
                draft: created,
                deduplicated: true,
            }),
        ));
    }

    if !files.is_empty() {
        if let Err(err) = save_uploaded_attachments(&s, &created.draft_id, 0, 0, files).await {
            let _ = lease.delete_draft(&created.draft_id).await;
            return Err(err.into());
        }
        created = lease.get_draft(&created.draft_id).await?;
    }

    let mut notices = plan.notices.clone();
    if plan.should_direct_dispatch && plan.locked_ws.is_some() {
        created = Box::pin(execute_direct_dispatch_with_fallback(
            &s,
            &lease,
            created,
            &plan,
            workspace_hint.as_deref(),
            true,
            &mut notices,
        ))
        .await?;
    } else {
        created = execute_draft_triage_with_context(
            &lease,
            &s.transport,
            Some(&s.git_handle),
            Some(&s.draft_attachments_dir),
            &created.draft_id,
            workspace_hint.as_deref(),
            false,
            None,
        )
        .await?;
    }
    if !notices.is_empty() {
        created.submit_notice = Some(notices.join("；"));
    }

    Ok((
        StatusCode::CREATED,
        Json(IngestDraftResponse {
            draft: created,
            deduplicated: false,
        }),
    ))
}

#[derive(Debug, Clone)]
pub(crate) struct HandoffDraftCreateParams {
    pub origin_workspace_id: String,
    pub source_channel: &'static str,
    pub external_ref: String,
    pub title: String,
    pub summary: String,
    pub reason_outside_workspace: String,
    pub target_workspace_hint: Option<String>,
    pub action_items: Vec<String>,
    pub priority: Option<taskflow_proto::TaskPriority>,
    pub kind: Option<DraftKind>,
    pub tags: Vec<String>,
    pub task_id: Option<String>,
    pub item_id: Option<String>,
    pub session_key: Option<String>,
    pub turn_index: Option<u32>,
    pub source_open_item: Option<String>,
}

pub(crate) async fn create_workspace_handoff_draft_core(
    repo: &taskflow_storage::TaskFlowRepo,
    params: HandoffDraftCreateParams,
) -> taskflow_proto::TaskFlowResult<(DraftEntry, bool, Option<String>)> {
    use taskflow_proto::{
        DraftOriginMetadata, DraftSource, MAX_HANDOFF_ACTION_ITEM_BYTES, MAX_HANDOFF_ACTION_ITEMS,
        MAX_HANDOFF_CHAIN_DEPTH, MAX_HANDOFF_DRAFTS_PER_WORKSPACE_24H, MAX_HANDOFF_REASON_BYTES,
        MAX_HANDOFF_SUMMARY_BYTES, MAX_HANDOFF_TARGET_HINT_BYTES, MAX_HANDOFF_TITLE_BYTES,
        TaskFlowError, TaskPriority, truncate_utf8_bytes,
    };

    let origin_ws_id = params.origin_workspace_id.trim().to_string();
    if origin_ws_id.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "origin_workspace_id is required".into(),
        ));
    }
    let origin_ws = repo.get_workspace(&origin_ws_id).await?;
    let source_token_id = format!("ws-handoff:{origin_ws_id}");
    let external_ref = params.external_ref.trim().to_string();
    if external_ref.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "handoff external_ref is required".into(),
        ));
    }

    // Check idempotent replay first so retries never fail automated quota gates.
    if let Some(existing) = repo
        .find_draft_by_ingest_ref(&source_token_id, &external_ref)
        .await?
    {
        return Ok((existing, false, None));
    }

    let is_automated = matches!(params.source_channel, "TURN_HARVEST" | "ORCHESTRATOR_API");
    if is_automated {
        let triage_cfg = repo.get_draft_triage_settings().await?;
        if !triage_cfg.auto_handoff_drafts_enabled {
            return Err(TaskFlowError::Conflict(
                "auto handoff drafts are disabled in draft triage settings".into(),
            ));
        }
    }

    let is_orchestrator_api = params.source_channel == "ORCHESTRATOR_API";
    let explicit_task_id = params
        .task_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let explicit_item_id = params
        .item_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut item_id_clean = explicit_item_id.clone().or_else(|| {
        origin_ws
            .active_item_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    });
    let mut task_id_clean = explicit_task_id.clone();
    let mut resolved_item_rec: Option<taskflow_proto::TaskItem> = None;

    if let Some(ref iid) = item_id_clean {
        match repo.get_task_item(iid).await {
            Ok(item_rec) => {
                if item_rec.workspace_id != origin_ws_id {
                    if explicit_item_id.is_some() {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "item '{iid}' does not belong to origin workspace '{origin_ws_id}'"
                        )));
                    }
                    item_id_clean = None;
                } else {
                    if let Some(ref tid) = explicit_task_id
                        && tid != &item_rec.task_id
                        && (explicit_item_id.is_some() || is_orchestrator_api)
                    {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "task_id '{tid}' does not match item '{iid}' task '{}'",
                            item_rec.task_id
                        )));
                    }
                    if task_id_clean.is_none() {
                        task_id_clean = Some(item_rec.task_id.clone());
                    }
                    resolved_item_rec = Some(item_rec);
                }
            }
            Err(_) => {
                if explicit_item_id.is_some() && is_orchestrator_api {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "item '{iid}' not found for origin workspace '{origin_ws_id}'"
                    )));
                }
                if explicit_item_id.is_none() {
                    item_id_clean = None;
                }
            }
        }
    }
    if task_id_clean.is_none() {
        task_id_clean = origin_ws
            .active_task_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
    }
    if is_orchestrator_api
        && let Some(ref tid) = explicit_task_id
        && resolved_item_rec.is_none()
    {
        match repo.get_work_task(tid).await {
            Ok(wt) if wt.workspace_id == origin_ws_id => {}
            _ => {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "task '{tid}' does not belong to origin workspace '{origin_ws_id}'"
                )));
            }
        }
    }
    if is_orchestrator_api && let Some(ref item_rec) = resolved_item_rec {
        let acp_cfg = item_rec.acp_driver_config();
        let item_sk = taskflow_proto::sanitize_session_key(
            acp_cfg
                .as_ref()
                .and_then(|c| c.session_key.as_deref())
                .unwrap_or("main"),
        );
        if taskflow_proto::is_review_subsession_key(&item_sk) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "review subsession '{item_sk}' cannot create cross-workspace handoff drafts"
            )));
        }
        if acp_cfg
            .as_ref()
            .is_some_and(|c| c.guard_auto_fix.is_some() || c.review_auto_fix.is_some())
        {
            return Err(TaskFlowError::Conflict(
                "guard/review auto-fix turns cannot create automated cross-workspace handoff drafts"
                    .into(),
            ));
        }
    }
    let parent_depth = repo
        .resolve_task_handoff_depth(
            &origin_ws_id,
            task_id_clean.as_deref(),
            item_id_clean.as_deref(),
        )
        .await?;
    let next_depth = parent_depth.saturating_add(1);
    if is_automated && next_depth > MAX_HANDOFF_CHAIN_DEPTH {
        return Err(TaskFlowError::Conflict(format!(
            "handoff chain depth {next_depth} exceeds maximum {MAX_HANDOFF_CHAIN_DEPTH}"
        )));
    }
    if is_automated {
        let since_24h = (Utc::now() - chrono::Duration::hours(24))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let recent_cnt = repo
            .count_workspace_handoff_drafts_since(&origin_ws_id, &since_24h)
            .await?;
        if recent_cnt >= MAX_HANDOFF_DRAFTS_PER_WORKSPACE_24H {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{origin_ws_id}' reached 24h auto handoff draft quota ({MAX_HANDOFF_DRAFTS_PER_WORKSPACE_24H})"
            )));
        }
    }

    let secrets =
        crate::todos_http::load_workspace_todo_redaction_secrets(repo, &origin_ws_id).await;
    let redact_trim_cap = |raw: &str, max_bytes: usize| -> String {
        let r = crate::context_refresh::sanitize_excerpt_inline_secrets(raw, &secrets);
        truncate_utf8_bytes(r.trim(), max_bytes)
    };

    let clean_title = redact_trim_cap(&params.title, MAX_HANDOFF_TITLE_BYTES);
    let clean_summary = redact_trim_cap(&params.summary, MAX_HANDOFF_SUMMARY_BYTES);
    let clean_reason = redact_trim_cap(&params.reason_outside_workspace, MAX_HANDOFF_REASON_BYTES);
    if clean_title.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "handoff draft title is required".into(),
        ));
    }
    if clean_summary.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "handoff draft summary is required".into(),
        ));
    }
    if clean_reason.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "reason_outside_workspace is required for cross-workspace handoff drafts".into(),
        ));
    }

    let clean_hint = params
        .target_workspace_hint
        .as_deref()
        .map(|h| redact_trim_cap(h, MAX_HANDOFF_TARGET_HINT_BYTES))
        .filter(|s| !s.is_empty());
    let clean_open_item = params
        .source_open_item
        .as_deref()
        .map(|s| redact_trim_cap(s, 1000))
        .filter(|s| !s.is_empty());
    let clean_actions: Vec<String> = params
        .action_items
        .iter()
        .take(MAX_HANDOFF_ACTION_ITEMS)
        .map(|a| redact_trim_cap(a, MAX_HANDOFF_ACTION_ITEM_BYTES))
        .filter(|s| !s.is_empty())
        .collect();

    let all_workspaces = repo
        .list_workspaces(&taskflow_proto::WorkspaceListQuery::default())
        .await?;
    let mut matched_workspace_id: Option<String> = None;
    let mut match_confidence: Option<f32> = None;
    let mut match_reason: Option<String> = None;
    let mut match_candidates: Vec<DraftMatchCandidate> = Vec::new();
    let mut triage_hint: Option<String> = clean_hint.clone();

    if let Some(ref hint) = clean_hint {
        let hint_lc = hint.to_ascii_lowercase();
        let is_self_target = hint.eq_ignore_ascii_case(&origin_ws.workspace_id)
            || hint.trim().to_lowercase() == origin_ws.name.trim().to_lowercase();
        if is_self_target {
            return Err(TaskFlowError::InvalidRequest(
                "目标工作区不能指向来源工作区自身，跨工作区交接草案仅用于需其他工作区处理的遗留项"
                    .into(),
            ));
        }
        if let Some(target) = all_workspaces.iter().find(|w| {
            w.workspace_id != origin_ws.workspace_id
                && (w.workspace_id.eq_ignore_ascii_case(hint)
                    || w.name.trim().to_ascii_lowercase() == hint_lc)
        }) {
            matched_workspace_id = Some(target.workspace_id.clone());
            match_confidence = Some(0.95);
            match_reason = Some(format!("来源工作区交接建议目标：{}", target.name));
            match_candidates.push(DraftMatchCandidate {
                workspace_id: target.workspace_id.clone(),
                workspace_name: target.name.clone(),
                confidence: 0.95,
                reason: format!("由 {} 交接时显式指定建议目标", origin_ws.name),
            });
            triage_hint = Some(target.workspace_id.clone());
        }
    }

    let session_key_clean = params
        .session_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(taskflow_proto::sanitize_session_key)
        .or_else(|| {
            resolved_item_rec
                .as_ref()
                .and_then(|it| it.acp_driver_config())
                .and_then(|c| c.session_key)
                .map(|sk| taskflow_proto::sanitize_session_key(&sk))
        });
    let mut raw_content = format!(
        "【跨工作区遗留项交接】\n来源工作区：{} ({})\n",
        origin_ws.name, origin_ws.workspace_id
    );
    if let Some(ref tid) = task_id_clean {
        raw_content.push_str(&format!("来源任务：{tid}\n"));
    }
    if let Some(ref iid) = item_id_clean {
        raw_content.push_str(&format!("来源执行项：{iid}\n"));
    }
    if let Some(tidx) = params.turn_index {
        raw_content.push_str(&format!("来源轮次：#{tidx}\n"));
    }
    raw_content.push_str(&format!("需跨工作区收口原因：{clean_reason}\n"));
    if let Some(ref hint) = clean_hint {
        raw_content.push_str(&format!("建议目标工作区：{hint}\n"));
    }
    if let Some(ref oi) = clean_open_item {
        raw_content.push_str(&format!("原未完项：{oi}\n"));
    }
    raw_content.push_str(&format!("\n遗留项详情：\n{clean_summary}\n"));
    if !clean_actions.is_empty() {
        raw_content.push_str("\n建议行动项：\n");
        for act in &clean_actions {
            raw_content.push_str(&format!("- {act}\n"));
        }
    }

    let mut tags = vec!["handoff".to_string(), "跨工作区".to_string()];
    for t in params.tags {
        let ct = redact_trim_cap(&t, 48);
        if !ct.is_empty()
            && !tags
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&ct))
        {
            tags.push(ct);
        }
    }
    tags.truncate(20);

    let mut locked = vec![
        "title".to_string(),
        "domain".to_string(),
        "kind".to_string(),
        "priority".to_string(),
    ];
    if matched_workspace_id.is_some() {
        locked.push("matched_workspace_id".to_string());
    }

    let origin = DraftOriginMetadata {
        origin_workspace_id: origin_ws.workspace_id.clone(),
        origin_workspace_name: Some(origin_ws.name.clone()),
        origin_task_id: task_id_clean,
        origin_item_id: item_id_clean,
        origin_session_key: session_key_clean,
        origin_turn_index: params.turn_index,
        reason_outside_workspace: clean_reason,
        target_workspace_hint: clean_hint,
        handoff_depth: next_depth,
        source_channel: Some(params.source_channel.to_string()),
    };

    let (draft, deduplicated) = repo
        .create_or_get_draft_by_ingest_ref(taskflow_storage::CreateDraftRecord {
            draft_id: None,
            raw_content,
            source: DraftSource::WorkspaceHandoff,
            source_token_id: Some(source_token_id),
            external_ref: Some(external_ref),
            title: Some(clean_title),
            domain: Some(DraftDomain::Work),
            kind: params.kind.or(Some(DraftKind::Issue)),
            tags,
            priority: params.priority.or(Some(TaskPriority::P2)),
            matched_workspace_id,
            match_confidence,
            match_reason,
            match_candidates,
            matched_catalog_rev: None,
            initial_locked_fields: Some(locked),
            origin: Some(origin),
        })
        .await?;
    let created = !deduplicated;

    Ok((draft, created, if created { triage_hint } else { None }))
}

pub(crate) async fn post_workspace_handoff_draft(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<taskflow_proto::CreateWorkspaceHandoffDraftRequest>,
) -> Result<
    (
        StatusCode,
        Json<taskflow_proto::CreateWorkspaceHandoffDraftResponse>,
    ),
    AppHttpError,
> {
    let created_by =
        crate::todos_http::check_admin_or_scoped_orchestrator_auth(&s, &headers, &ws_id)?;
    let source_channel = match created_by {
        taskflow_proto::TodoCreatedBy::AdminUi => "MANUAL_UI",
        _ => "ORCHESTRATOR_API",
    };
    if created_by == taskflow_proto::TodoCreatedBy::OrchestratorApi
        && let Some(raw_sk) = req.session_key.as_deref()
    {
        let clean_sk = taskflow_proto::sanitize_session_key(raw_sk);
        if taskflow_proto::is_review_subsession_key(&clean_sk) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "review subsession '{clean_sk}' cannot create cross-workspace handoff drafts"
            ))
            .into());
        }
    }
    let external_ref = if let Some(key) = req
        .idempotency_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        format!("handoff-api:{key}")
    } else {
        let mut hasher = Sha256::new();
        hasher.update(req.task_id.as_deref().unwrap_or("").trim().as_bytes());
        hasher.update(b"\0");
        hasher.update(req.item_id.as_deref().unwrap_or("").trim().as_bytes());
        hasher.update(b"\0");
        hasher.update(
            req.turn_index
                .map(|n| n.to_string())
                .unwrap_or_default()
                .as_bytes(),
        );
        hasher.update(b"\0");
        hasher.update(req.title.trim().as_bytes());
        hasher.update(b"\0");
        hasher.update(req.reason_outside_workspace.trim().as_bytes());
        let digest: String = hasher
            .finalize()
            .iter()
            .take(8)
            .map(|b| format!("{b:02x}"))
            .collect();
        format!("handoff-api:{digest}")
    };
    let repo = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (draft, created, triage_hint) = create_workspace_handoff_draft_core(
        &repo,
        HandoffDraftCreateParams {
            origin_workspace_id: ws_id,
            source_channel,
            external_ref,
            title: req.title,
            summary: req.summary,
            reason_outside_workspace: req.reason_outside_workspace,
            target_workspace_hint: req.target_workspace_hint,
            action_items: req.action_items,
            priority: req.priority,
            kind: req.kind,
            tags: req.tags,
            task_id: req.task_id,
            item_id: req.item_id,
            session_key: req.session_key,
            turn_index: req.turn_index,
            source_open_item: req.source_open_item,
        },
    )
    .await?;
    let triage_enqueued = if created {
        s.triage_coord
            .enqueue(draft.draft_id.clone(), triage_hint, false);
        true
    } else {
        false
    };
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(taskflow_proto::CreateWorkspaceHandoffDraftResponse {
            draft,
            created,
            triage_enqueued,
        }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_multipart_handles_fields_and_binary_files() {
        let boundary = "----TaskFlowBoundary1234";
        let ct = format!("multipart/form-data; boundary=\"{boundary}\"");
        let mut payload = Vec::new();
        payload.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"content\"\r\n\r\n@工作 !P1 multipart test\r\n"
            )
            .as_bytes(),
        );
        payload.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"files\"; filename=\"../../evil/shot.png\"\r\nContent-Type: image/png\r\n\r\n"
            )
            .as_bytes(),
        );
        payload.extend_from_slice(&[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]);
        payload.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        let parsed = parse_multipart_form_data(&ct, &payload).unwrap();
        assert_eq!(
            parsed.fields.get("content").map(String::as_str),
            Some("@工作 !P1 multipart test")
        );
        assert_eq!(parsed.files.len(), 1);
        assert_eq!(parsed.files[0].filename, "shot.png");
        assert_eq!(parsed.files[0].content_type, "image/png");
        assert_eq!(
            parsed.files[0].data,
            vec![0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]
        );
    }

    #[test]
    fn parse_multipart_handles_edge_cases_and_mime_downgrade() {
        let boundary = "Bnd999";
        let ct = format!("multipart/form-data; boundary={boundary}");
        let mut payload = Vec::new();
        // Embedded `--Bnd999` inside body + binary trailing `\r` before LF-only `\n--Bnd999`
        payload.extend_from_slice(
            format!(
                "--{boundary}\nContent-Disposition: form-data; name=\"content\"\n\nline with --{boundary} inside\r\n\r\nend\r\n--{boundary}\nContent-Disposition: form-data; name=\"files\"; filename=\"a;b.svg\"; filename*=UTF-8''%E6%B5%8B%E8%AF%95%3B%E5%9B%BE.svg\nContent-Type: image/svg+xml\n\n<svg/>\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"files\"; filename=\"bin.dat\"\r\nContent-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        payload.extend_from_slice(&[0x01, 0x02, b'\r']);
        payload.extend_from_slice(
            format!(
                "\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"empty\"; filename=\"\"\r\nContent-Type: application/octet-stream\r\n\r\n\r\n--{boundary}--\r\n"
            )
            .as_bytes(),
        );

        let parsed = parse_multipart_form_data(&ct, &payload).unwrap();
        assert_eq!(
            parsed.fields.get("content").map(String::as_str),
            Some("line with --Bnd999 inside\r\n\r\nend")
        );
        assert_eq!(parsed.files.len(), 2);
        assert_eq!(parsed.files[0].filename, "测试;图.svg");
        assert_eq!(parsed.files[1].filename, "bin.dat");
        assert_eq!(parsed.files[1].data, vec![0x01, 0x02, b'\r']);
        assert_eq!(
            infer_safe_mime_type(&parsed.files[0].content_type, &parsed.files[0].filename),
            "application/octet-stream"
        );
        assert_eq!(
            infer_safe_mime_type("text/html; charset=utf-8", "x.html"),
            "application/octet-stream"
        );
    }

    #[test]
    fn parse_multipart_rejects_missing_boundary() {
        let err = parse_multipart_form_data("multipart/form-data", b"abc").unwrap_err();
        assert!(matches!(err, TaskFlowError::InvalidRequest(_)));
    }

    #[test]
    fn apply_workspace_acp_defaults_covers_ws_default_fallback_and_orchestrator() {
        let base_ws = taskflow_proto::Workspace {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: "WS-TEST-1".into(),
            name: "test".into(),
            work_dir: "WS-TEST-1".into(),
            owner_group: "core".into(),
            common_goal: "goal".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Unbound,
            assigned_node_id: None,
            current_epoch: 0,
            instance_token: None,
            context_revision: 0,
            head_state_id: None,
            head_commit_sha: None,
            context_digest_sha256: None,
            process_data_store: None,
            active_data_dir: None,
            data_repo_branch: None,
            data_repo_head_sha: None,
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: Vec::new(),
            node_synced_commit_sha: None,
            resource_bundle_digest: None,
            node_synced_resource_digest: None,
            shared_context_digest: None,
            node_synced_shared_context_digest: None,
            default_acp_model: Some("gemini-4-neon".into()),
            default_acp_thought_level: Some("medium".into()),
            metadata_version: 1,
            context_manifest: None,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            active_task_id: None,
            active_item_id: None,
            pending_interaction: None,
            last_error: None,
            runtime_seq: 0,
            activating: false,
            pending_transition: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            version: 1,
            created_at: String::new(),
            updated_at: String::new(),
            governance_policy_revision: 0,
            last_reviewed_commits: Default::default(),
            auto_review_override: None,
        };

        let fallback = taskflow_proto::AcpDriverConfig {
            agent_profile: "agy".into(),
            model: Some("claude-sonnet-5-5".into()),
            thought_level: Some("low".into()),
            ..Default::default()
        };

        // 1) Workspace defaults win over fallback_cfg.
        let mut m1 = serde_json::Map::new();
        apply_workspace_acp_defaults_to_driver_cfg(&mut m1, &base_ws, "agy", true, Some(&fallback));
        assert_eq!(
            m1.get("model").and_then(Value::as_str),
            Some("gemini-4-neon")
        );
        assert_eq!(
            m1.get("thought_level").and_then(Value::as_str),
            Some("medium")
        );

        // 2) Fallback config inherited when workspace defaults are None and profile matches.
        let mut ws_no_default = base_ws.clone();
        ws_no_default.default_acp_model = None;
        ws_no_default.default_acp_thought_level = None;
        let mut m2 = serde_json::Map::new();
        apply_workspace_acp_defaults_to_driver_cfg(
            &mut m2,
            &ws_no_default,
            "agy",
            true,
            Some(&fallback),
        );
        assert_eq!(
            m2.get("model").and_then(Value::as_str),
            Some("claude-sonnet-5-5")
        );
        assert_eq!(m2.get("thought_level").and_then(Value::as_str), Some("low"));

        // 3) Orchestrator model omits thought_level even if fallback/ws carries one.
        let mut ws_orch = base_ws.clone();
        ws_orch.default_acp_model = Some("gemini-pro-orchestrator-neon".into());
        let mut m3 = serde_json::Map::new();
        apply_workspace_acp_defaults_to_driver_cfg(&mut m3, &ws_orch, "agy", true, Some(&fallback));
        assert_eq!(
            m3.get("model").and_then(Value::as_str),
            Some("gemini-pro-orchestrator-neon")
        );
        assert!(!m3.contains_key("thought_level"));

        // 4) Cross-engine draft dispatch must NOT inherit workspace defaults or mismatched fallback model.
        let mut m4 = serde_json::Map::new();
        apply_workspace_acp_defaults_to_driver_cfg(
            &mut m4,
            &base_ws,
            "workorch",
            false,
            Some(&fallback),
        );
        assert!(!m4.contains_key("model"));
        assert!(!m4.contains_key("thought_level"));
    }

    #[test]
    fn build_followup_prompt_folds_multiline_trigger_source_note_and_title() {
        let draft = DraftEntry {
            draft_id: "DRF-20261223-TEST01".into(),
            raw_content: "原始需求内容".into(),
            source: DraftSource::WebQuick,
            source_token_id: None,
            external_ref: None,
            status: DraftStatus::Dispatched,
            title: Some("第一行标题\r\n  第二行标题\t尾巴".into()),
            organized_summary: Some("摘要内容".into()),
            action_items: vec![],
            action_items_done: vec![],
            domain: Some(DraftDomain::Work),
            kind: Some(DraftKind::Issue),
            tags: vec![],
            priority: Some(TaskPriority::P1),
            user_locked_fields: vec![],
            triage_status: taskflow_proto::DraftTriageStatus::Done,
            triage_provider: None,
            triage_error: None,
            triaged_at: None,
            matched_workspace_id: None,
            match_confidence: None,
            match_reason: None,
            match_candidates: vec![],
            suggested_dispatch_mode: None,
            matched_catalog_rev: 0,
            match_stale: false,
            merged_from_ids: vec![],
            merged_into_draft_id: None,
            dispatched_mode: None,
            dispatched_workspace_id: None,
            dispatched_task_id: None,
            dispatched_item_id: None,
            dispatched_session_key: None,
            dispatched_commit_sha: None,
            dispatched_data_repo_head_sha: None,
            dispatched_data_repo_heads: std::collections::BTreeMap::new(),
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
            delivered_commits: std::collections::BTreeMap::new(),
            delivered_release_tag: None,
            delivery_md_pending: false,
            delivery_sync_note: None,
            execution: None,
            submit_notice: None,
            origin: None,
            attachments: vec![],
            created_at: String::new(),
            updated_at: String::new(),
        };
        let prompt = build_followup_prompt(
            &draft,
            1,
            Some("  [LLM_API]\r\n检测到   未完项\n请补齐  "),
            Some("补齐回归测试"),
            &[],
            None,
        );
        let lines: Vec<&str> = prompt.lines().collect();
        assert_eq!(
            lines[0],
            "【来自 L0 临时草案 DRF-20261223-TEST01 的第 1 轮补充执行】"
        );
        assert_eq!(
            lines[1],
            "触发来源：系统自动核验补充（[LLM_API] 检测到 未完项 请补齐）"
        );
        assert_eq!(lines[2], "标题：第一行标题 第二行标题 尾巴");
        assert_eq!(lines[3], "整理摘要：摘要内容");
    }

    #[tokio::test]
    async fn wait_post_turn_closure_for_acp_draft_wakes_on_release_and_respects_timeout() {
        let repo = taskflow_storage::TaskFlowRepo::connect("sqlite::memory:")
            .await
            .unwrap();
        let (ws, _) = repo
            .create_workspace(
                taskflow_proto::CreateWorkspaceRequest {
                    workspace_id: None,
                    name: "Draft Closure Wait Test".into(),
                    owner_group: "dev".into(),
                    common_goal: "verify ACP_TURN draft closure wait".into(),
                    retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "main".into(),
                    },
                    default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P2,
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

        // Idle workspace returns immediately.
        let t0 = tokio::time::Instant::now();
        let idle_ws = wait_post_turn_closure_and_refresh_workspace_for_acp_draft(
            &repo,
            ws.clone(),
            Duration::from_secs(5),
            "dispatch",
        )
        .await
        .map_err(|e| e.0)
        .unwrap();
        assert_eq!(idle_ws.workspace_id, ws.workspace_id);
        assert!(t0.elapsed() < Duration::from_millis(100));

        // Held closure guard released after 80ms wakes waiter cleanly.
        let guard = repo.acquire_post_commit_closure_gate(&ws.workspace_id);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            drop(guard);
        });
        let t1 = tokio::time::Instant::now();
        let _ = wait_post_turn_closure_and_refresh_workspace_for_acp_draft(
            &repo,
            ws.clone(),
            Duration::from_secs(5),
            "dispatch",
        )
        .await
        .map_err(|e| e.0)
        .unwrap();
        assert!(!repo.is_workspace_post_turn_closure_in_flight(&ws.workspace_id));
        assert!(t1.elapsed() < Duration::from_secs(2));

        // Stuck closure guard honors timeout promptly while staying in-flight (fail-closed).
        let _held = repo.acquire_post_commit_closure_gate(&ws.workspace_id);
        let t2 = tokio::time::Instant::now();
        let _ = wait_post_turn_closure_and_refresh_workspace_for_acp_draft(
            &repo,
            ws.clone(),
            Duration::from_millis(60),
            "reroute",
        )
        .await
        .map_err(|e| e.0)
        .unwrap();
        assert!(t2.elapsed() < Duration::from_secs(1));
        assert!(repo.is_workspace_post_turn_closure_in_flight(&ws.workspace_id));
    }
}
