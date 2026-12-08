use crate::repo::{TaskFlowRepo, db_err, now_utc_str};
use chrono::Utc;
use ring::rand::{SecureRandom, SystemRandom};
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use sqlx::{FromRow, QueryBuilder, Sqlite, SqliteConnection};
use std::collections::{HashMap, HashSet};
use taskflow_proto::{
    AttachmentHandoverStatus, CreateDraftIngestTokenRequest, CreateDraftIngestTokenResponse,
    DraftAttachment, DraftDispatchMode, DraftDomain, DraftEntry, DraftIngestTokenSummary,
    DraftKind, DraftListCounts, DraftListQuery, DraftListResponse, DraftMatchCandidate,
    DraftSource, DraftStatus, DraftTriageMode, DraftTriageSettings, DraftTriageStatus,
    MergeDraftsRequest, PatchDraftIngestTokenRequest, PatchDraftRequest, TaskFlowError,
    TaskFlowResult, TaskPriority, UpdateDraftTriageSettingsRequest,
};
use uuid::Uuid;

pub const MAX_DRAFT_RAW_CONTENT_BYTES: usize = 256 * 1024;
pub const MAX_DRAFT_TAGS_COUNT: usize = 50;
pub const MAX_DRAFT_ATTACHMENTS_COUNT: usize = 20;
pub const MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64: u64 = 50 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct CreateDraftRecord {
    pub draft_id: Option<String>,
    pub raw_content: String,
    pub source: DraftSource,
    pub source_token_id: Option<String>,
    pub external_ref: Option<String>,
    pub title: Option<String>,
    pub domain: Option<DraftDomain>,
    pub kind: Option<DraftKind>,
    pub tags: Vec<String>,
    pub priority: Option<TaskPriority>,
    /// Optional explicit initial user-locked fields. When `None`, defaults to locking
    /// any non-empty `title`/`domain`/`kind`/`tags`/`priority` supplied on creation.
    pub initial_locked_fields: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct DraftTriageUpdate {
    pub title: Option<String>,
    pub organized_summary: Option<String>,
    pub action_items: Vec<String>,
    pub domain: Option<DraftDomain>,
    pub kind: Option<DraftKind>,
    pub tags: Vec<String>,
    pub priority: Option<TaskPriority>,
    pub triage_status: DraftTriageStatus,
    pub triage_provider: DraftTriageMode,
    pub triage_error: Option<String>,
    pub matched_workspace_id: Option<String>,
    pub match_confidence: Option<f32>,
    pub match_reason: Option<String>,
    pub match_candidates: Vec<DraftMatchCandidate>,
    pub suggested_dispatch_mode: Option<DraftDispatchMode>,
}

#[derive(Debug, Clone)]
pub struct NewDraftAttachmentRecord {
    pub attachment_id: Option<String>,
    pub draft_id: String,
    pub original_filename: String,
    pub mime_type: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub storage_rel_path: String,
}

#[derive(Debug, Clone)]
pub struct AttachmentHandoverUpdate {
    pub attachment_id: String,
    pub handover_status: AttachmentHandoverStatus,
    pub handover_workspace_id: Option<String>,
    pub handover_rel_path: Option<String>,
    pub handover_commit_sha: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DraftDispatchRecord {
    pub draft_id: String,
    pub workspace_id: String,
    pub task_id: Option<String>,
    pub item_id: Option<String>,
    pub session_key: Option<String>,
    pub commit_sha: Option<String>,
    pub attachment_updates: Vec<AttachmentHandoverUpdate>,
}

#[derive(Debug, Clone)]
pub struct PlannedMergedAttachment {
    pub new_attachment_id: String,
    pub src_rel_path: String,
    pub dst_rel_path: String,
    pub original_filename: String,
    pub mime_type: String,
    pub size_bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone)]
pub struct PreparedMergePlan {
    pub new_draft_id: String,
    pub unique_source_ids: Vec<String>,
    pub attachments: Vec<PlannedMergedAttachment>,
    pub copy_pairs: Vec<(String, String)>,
}

#[derive(FromRow)]
struct DraftEntryRow {
    draft_id: String,
    raw_content: String,
    source: String,
    source_token_id: Option<String>,
    external_ref: Option<String>,
    status: String,
    title: Option<String>,
    organized_summary: Option<String>,
    action_items_json: String,
    domain: Option<String>,
    kind: Option<String>,
    tags_json: String,
    priority: Option<String>,
    user_locked_fields_json: String,
    triage_status: String,
    triage_provider: Option<String>,
    triage_error: Option<String>,
    triaged_at: Option<String>,
    matched_workspace_id: Option<String>,
    match_confidence: Option<f64>,
    match_reason: Option<String>,
    match_candidates_json: String,
    suggested_dispatch_mode: Option<String>,
    merged_from_ids_json: String,
    merged_into_draft_id: Option<String>,
    dispatched_workspace_id: Option<String>,
    dispatched_task_id: Option<String>,
    dispatched_item_id: Option<String>,
    dispatched_session_key: Option<String>,
    dispatched_commit_sha: Option<String>,
    dispatched_at: Option<String>,
    created_at: String,
    updated_at: String,
}

fn parse_json_vec<T: DeserializeOwned>(raw: &str, col: &str) -> TaskFlowResult<Vec<T>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str::<Vec<T>>(trimmed).map_err(|e| {
        tracing::warn!(column = col, error = %e, "failed to deserialize draft JSON column");
        TaskFlowError::Internal(format!("corrupted draft JSON column '{col}': {e}"))
    })
}

impl DraftEntryRow {
    fn into_model(self, attachments: Vec<DraftAttachment>) -> TaskFlowResult<DraftEntry> {
        let source = DraftSource::parse(&self.source).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft source '{}' on '{}'",
                self.source, self.draft_id
            ))
        })?;
        let status = DraftStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{}' on '{}'",
                self.status, self.draft_id
            ))
        })?;
        let triage_status = DraftTriageStatus::parse(&self.triage_status).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft triage_status '{}' on '{}'",
                self.triage_status, self.draft_id
            ))
        })?;
        let action_items = parse_json_vec(&self.action_items_json, "action_items_json")?;
        let tags = parse_json_vec(&self.tags_json, "tags_json")?;
        let user_locked_fields =
            parse_json_vec(&self.user_locked_fields_json, "user_locked_fields_json")?;
        let match_candidates =
            parse_json_vec(&self.match_candidates_json, "match_candidates_json")?;
        let merged_from_ids = parse_json_vec(&self.merged_from_ids_json, "merged_from_ids_json")?;

        Ok(DraftEntry {
            draft_id: self.draft_id,
            raw_content: self.raw_content,
            source,
            source_token_id: self.source_token_id,
            external_ref: self.external_ref,
            status,
            title: self.title,
            organized_summary: self.organized_summary,
            action_items,
            domain: self.domain.as_deref().and_then(DraftDomain::parse),
            kind: self.kind.as_deref().and_then(DraftKind::parse),
            tags,
            priority: self.priority.as_deref().and_then(TaskPriority::parse),
            user_locked_fields,
            triage_status,
            triage_provider: self
                .triage_provider
                .as_deref()
                .and_then(DraftTriageMode::parse),
            triage_error: self.triage_error,
            triaged_at: self.triaged_at,
            matched_workspace_id: self.matched_workspace_id,
            match_confidence: self.match_confidence.map(|v| v as f32),
            match_reason: self.match_reason,
            match_candidates,
            suggested_dispatch_mode: self
                .suggested_dispatch_mode
                .as_deref()
                .and_then(DraftDispatchMode::parse),
            merged_from_ids,
            merged_into_draft_id: self.merged_into_draft_id,
            dispatched_workspace_id: self.dispatched_workspace_id,
            dispatched_task_id: self.dispatched_task_id,
            dispatched_item_id: self.dispatched_item_id,
            dispatched_session_key: self.dispatched_session_key,
            dispatched_commit_sha: self.dispatched_commit_sha,
            dispatched_at: self.dispatched_at,
            attachments,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(FromRow)]
struct DraftAttachmentRow {
    attachment_id: String,
    draft_id: String,
    original_filename: String,
    mime_type: String,
    size_bytes: i64,
    sha256: String,
    storage_rel_path: Option<String>,
    handover_status: String,
    handover_workspace_id: Option<String>,
    handover_rel_path: Option<String>,
    handover_commit_sha: Option<String>,
    created_at: String,
}

impl DraftAttachmentRow {
    fn into_model(self) -> TaskFlowResult<(DraftAttachment, Option<String>)> {
        let handover_status =
            AttachmentHandoverStatus::parse(&self.handover_status).ok_or_else(|| {
                TaskFlowError::Internal(format!(
                    "invalid attachment handover_status '{}' on '{}'",
                    self.handover_status, self.attachment_id
                ))
            })?;
        let model = DraftAttachment {
            attachment_id: self.attachment_id,
            draft_id: self.draft_id,
            original_filename: self.original_filename,
            mime_type: self.mime_type,
            size_bytes: self.size_bytes.max(0) as u64,
            sha256: self.sha256,
            handover_status,
            handover_workspace_id: self.handover_workspace_id,
            handover_rel_path: self.handover_rel_path,
            handover_commit_sha: self.handover_commit_sha,
            created_at: self.created_at,
        };
        Ok((model, self.storage_rel_path))
    }
}

#[derive(FromRow)]
struct DraftIngestTokenRow {
    token_id: String,
    name: String,
    masked_prefix: String,
    enabled: i64,
    default_source: String,
    default_domain: Option<String>,
    default_kind: Option<String>,
    default_tags_json: String,
    default_workspace_hint: Option<String>,
    last_used_at: Option<String>,
    created_at: String,
}

impl DraftIngestTokenRow {
    fn into_summary(self) -> TaskFlowResult<DraftIngestTokenSummary> {
        let default_source = DraftSource::parse(&self.default_source).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid token default_source '{}' on '{}'",
                self.default_source, self.token_id
            ))
        })?;
        let default_tags = parse_json_vec(&self.default_tags_json, "default_tags_json")?;
        Ok(DraftIngestTokenSummary {
            token_id: self.token_id,
            name: self.name,
            masked_prefix: self.masked_prefix,
            enabled: self.enabled != 0,
            default_source,
            default_domain: self.default_domain.as_deref().and_then(DraftDomain::parse),
            default_kind: self.default_kind.as_deref().and_then(DraftKind::parse),
            default_tags,
            default_workspace_hint: self.default_workspace_hint,
            last_used_at: self.last_used_at,
            created_at: self.created_at,
        })
    }
}

#[derive(FromRow)]
struct DraftTriageSettingsRow {
    mode: String,
    llm_endpoint_resource_id: Option<String>,
    llm_model_override: Option<String>,
    llm_timeout_secs: i64,
    enable_vision_for_images: i64,
    acp_agent_profile: Option<String>,
    acp_preferred_node_id: Option<String>,
    updated_at: String,
}

impl DraftTriageSettingsRow {
    fn into_model(self) -> TaskFlowResult<DraftTriageSettings> {
        let mode = DraftTriageMode::parse(&self.mode).ok_or_else(|| {
            TaskFlowError::Internal(format!("invalid draft triage mode '{}'", self.mode))
        })?;
        Ok(DraftTriageSettings {
            mode,
            llm_endpoint_resource_id: self.llm_endpoint_resource_id,
            llm_model_override: self.llm_model_override,
            llm_timeout_secs: self.llm_timeout_secs.clamp(5, 180) as u64,
            enable_vision_for_images: self.enable_vision_for_images != 0,
            acp_agent_profile: self.acp_agent_profile,
            acp_preferred_node_id: self.acp_preferred_node_id,
            updated_at: self.updated_at,
        })
    }
}

const DRAFT_ENTRY_SELECT: &str = r#"
    SELECT draft_id, raw_content, source, source_token_id, external_ref, status,
           title, organized_summary, action_items_json, domain, kind, tags_json, priority,
           user_locked_fields_json, triage_status, triage_provider, triage_error, triaged_at,
           matched_workspace_id, match_confidence, match_reason, match_candidates_json,
           suggested_dispatch_mode, merged_from_ids_json, merged_into_draft_id,
           dispatched_workspace_id, dispatched_task_id, dispatched_item_id,
           dispatched_session_key, dispatched_commit_sha, dispatched_at,
           created_at, updated_at
    FROM draft_entries
"#;

const DRAFT_ATTACHMENT_SELECT: &str = r#"
    SELECT attachment_id, draft_id, original_filename, mime_type, size_bytes, sha256,
           storage_rel_path, handover_status, handover_workspace_id, handover_rel_path,
           handover_commit_sha, created_at
    FROM draft_attachments
"#;

const INGEST_TOKEN_SELECT: &str = r#"
    SELECT token_id, name, masked_prefix, enabled, default_source, default_domain,
           default_kind, default_tags_json, default_workspace_hint, last_used_at, created_at
    FROM draft_ingest_tokens
"#;

fn gen_draft_id() -> String {
    let day = Utc::now().format("%Y%m%d");
    let suffix = Uuid::new_v4().simple().to_string();
    format!("DRF-{day}-{}", suffix[..6].to_ascii_uppercase())
}

fn gen_short_id(prefix: &str) -> String {
    let suffix = Uuid::new_v4().simple().to_string();
    format!("{prefix}-{}", suffix[..8].to_ascii_uppercase())
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    let digest = h.finalize();
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

fn generate_ingest_token_material() -> TaskFlowResult<(String, String, String)> {
    let rng = SystemRandom::new();
    let mut entropy = [0u8; 32];
    rng.fill(&mut entropy).map_err(|_| {
        TaskFlowError::Internal("system CSPRNG failed while generating ingest token".into())
    })?;
    let mut raw_hex = String::with_capacity(64);
    for b in entropy {
        use std::fmt::Write as _;
        let _ = write!(raw_hex, "{b:02x}");
    }
    let plaintext = format!("tf_in_{raw_hex}");
    let hash = sha256_hex(plaintext.as_bytes());
    let masked = format!("tf_in_{}••••", &raw_hex[..4]);
    Ok((plaintext, hash, masked))
}

pub(crate) fn normalize_string_list(items: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in items {
        let trimmed = item.trim().to_string();
        if trimmed.is_empty() {
            continue;
        }
        let key = trimmed.to_lowercase();
        if seen.insert(key) {
            out.push(trimmed);
        }
    }
    out
}

fn normalize_opt_str(val: Option<String>) -> Option<String> {
    val.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn escape_like_pattern(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn priority_rank(p: Option<TaskPriority>) -> u8 {
    match p {
        Some(TaskPriority::P0) => 0,
        Some(TaskPriority::P1) => 1,
        Some(TaskPriority::P2) => 2,
        Some(TaskPriority::P3) => 3,
        None => 4,
    }
}

fn is_sqlite_unique_violation(err: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db_e) = err {
        return db_e.is_unique_violation() || db_e.message().contains("UNIQUE constraint failed");
    }
    false
}

fn validate_custom_draft_id(raw: &str) -> TaskFlowResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid draft_id '{trimmed}'"
        )));
    }
    Ok(trimmed.to_string())
}

async fn fetch_attachments_map_conn(
    conn: &mut SqliteConnection,
    draft_ids: &[String],
) -> TaskFlowResult<HashMap<String, Vec<DraftAttachment>>> {
    let mut out: HashMap<String, Vec<DraftAttachment>> = HashMap::new();
    if draft_ids.is_empty() {
        return Ok(out);
    }
    let mut qb: QueryBuilder<'_, Sqlite> =
        QueryBuilder::new(format!("{DRAFT_ATTACHMENT_SELECT} WHERE draft_id IN ("));
    {
        let mut sep = qb.separated(", ");
        for id in draft_ids {
            sep.push_bind(id);
        }
    }
    qb.push(") ORDER BY created_at ASC, attachment_id ASC");
    let rows: Vec<DraftAttachmentRow> = qb
        .build_query_as()
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
    for row in rows {
        let (att, _) = row.into_model()?;
        out.entry(att.draft_id.clone()).or_default().push(att);
    }
    Ok(out)
}

async fn get_draft_conn(conn: &mut SqliteConnection, draft_id: &str) -> TaskFlowResult<DraftEntry> {
    let row: Option<DraftEntryRow> =
        sqlx::query_as(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
            .bind(draft_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    let row =
        row.ok_or_else(|| TaskFlowError::NotFound(format!("draft '{draft_id}' not found")))?;
    let mut att_map = fetch_attachments_map_conn(conn, std::slice::from_ref(&row.draft_id)).await?;
    let atts = att_map.remove(&row.draft_id).unwrap_or_default();
    row.into_model(atts)
}

async fn compute_draft_counts_conn(conn: &mut SqliteConnection) -> TaskFlowResult<DraftListCounts> {
    let row: (i64, i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        r#"
        SELECT
            COALESCE(SUM(CASE WHEN status IN ('CAPTURED', 'TRIAGED') THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN status = 'DISPATCHED' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN status IN ('KEPT', 'ARCHIVED') THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN status = 'MERGED' THEN 1 ELSE 0 END), 0),
            COUNT(*),
            COALESCE(SUM(CASE WHEN EXISTS (
                SELECT 1 FROM draft_attachments a WHERE a.draft_id = draft_entries.draft_id
            ) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN domain IN ('LIFE', 'PERSONAL') THEN 1 ELSE 0 END), 0)
        FROM draft_entries
        "#,
    )
    .fetch_one(conn)
    .await
    .map_err(db_err)?;
    Ok(DraftListCounts {
        pending: row.0.max(0) as u64,
        dispatched: row.1.max(0) as u64,
        kept: row.2.max(0) as u64,
        merged: row.3.max(0) as u64,
        all: row.4.max(0) as u64,
        with_attachments: row.5.max(0) as u64,
        life_personal: row.6.max(0) as u64,
    })
}

struct PreparedCreateDraft {
    draft_id: String,
    raw_content: String,
    source: DraftSource,
    source_token_id: Option<String>,
    external_ref: Option<String>,
    title: Option<String>,
    domain: Option<DraftDomain>,
    kind: Option<DraftKind>,
    tags: Vec<String>,
    priority: Option<TaskPriority>,
    locked: Vec<String>,
}

async fn insert_draft_tx(
    conn: &mut SqliteConnection,
    prepared: &PreparedCreateDraft,
    now: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        INSERT INTO draft_entries (
            draft_id, raw_content, source, source_token_id, external_ref, status,
            title, domain, kind, tags_json, priority, user_locked_fields_json,
            triage_status, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, 'CAPTURED', ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?)
        "#,
    )
    .bind(&prepared.draft_id)
    .bind(&prepared.raw_content)
    .bind(prepared.source.as_str())
    .bind(prepared.source_token_id.as_deref())
    .bind(prepared.external_ref.as_deref())
    .bind(prepared.title.as_deref())
    .bind(prepared.domain.map(|d| d.as_str().to_string()))
    .bind(prepared.kind.map(|k| k.as_str().to_string()))
    .bind(serde_json::to_string(&prepared.tags).unwrap_or_else(|_| "[]".into()))
    .bind(prepared.priority.map(|p| p.as_str().to_string()))
    .bind(serde_json::to_string(&prepared.locked).unwrap_or_else(|_| "[]".into()))
    .bind(now)
    .bind(now)
    .execute(conn)
    .await?;
    Ok(())
}

fn prepare_create_draft_values(input: CreateDraftRecord) -> TaskFlowResult<PreparedCreateDraft> {
    if input.raw_content.trim().is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "draft raw_content cannot be empty".into(),
        ));
    }
    if input.raw_content.len() > MAX_DRAFT_RAW_CONTENT_BYTES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "draft raw_content exceeds {} KiB limit",
            MAX_DRAFT_RAW_CONTENT_BYTES / 1024
        )));
    }
    let draft_id = match input
        .draft_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(custom) => validate_custom_draft_id(custom)?,
        None => gen_draft_id(),
    };
    let source_token_id = normalize_opt_str(input.source_token_id);
    let external_ref = normalize_opt_str(input.external_ref);
    let title = normalize_opt_str(input.title);
    let mut tags = normalize_string_list(input.tags);
    if tags.len() > MAX_DRAFT_TAGS_COUNT {
        tags.truncate(MAX_DRAFT_TAGS_COUNT);
    }

    let locked = if let Some(explicit) = input.initial_locked_fields {
        let allowed: HashSet<&'static str> = ["title", "domain", "kind", "tags", "priority"].into();
        let mut out = Vec::new();
        for f in explicit {
            let k = f.trim().to_ascii_lowercase();
            if allowed.contains(k.as_str()) && !out.contains(&k) {
                let present = match k.as_str() {
                    "title" => title.is_some(),
                    "domain" => input.domain.is_some(),
                    "kind" => input.kind.is_some(),
                    "tags" => !tags.is_empty(),
                    "priority" => input.priority.is_some(),
                    _ => false,
                };
                if present {
                    out.push(k);
                }
            }
        }
        out.sort();
        out
    } else {
        let mut out = Vec::new();
        if title.is_some() {
            out.push("title".to_string());
        }
        if input.domain.is_some() {
            out.push("domain".to_string());
        }
        if input.kind.is_some() {
            out.push("kind".to_string());
        }
        if !tags.is_empty() {
            out.push("tags".to_string());
        }
        if input.priority.is_some() {
            out.push("priority".to_string());
        }
        out
    };

    Ok(PreparedCreateDraft {
        draft_id,
        raw_content: input.raw_content,
        source: input.source,
        source_token_id,
        external_ref,
        title,
        domain: input.domain,
        kind: input.kind,
        tags,
        priority: input.priority,
        locked,
    })
}

impl TaskFlowRepo {
    pub async fn list_drafts(&self, q: &DraftListQuery) -> TaskFlowResult<DraftListResponse> {
        let mut qb: QueryBuilder<'_, Sqlite> =
            QueryBuilder::new(format!("{DRAFT_ENTRY_SELECT} WHERE 1=1"));

        if let Some(status_raw) = q.status.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let up = status_raw.to_ascii_uppercase();
            match up.as_str() {
                "ALL" => {}
                "PENDING" => {
                    qb.push(" AND status IN ('CAPTURED', 'TRIAGED')");
                }
                "KEPT" => {
                    qb.push(" AND status IN ('KEPT', 'ARCHIVED')");
                }
                _ => {
                    let parsed = DraftStatus::parse(&up).ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!(
                            "invalid draft status '{status_raw}'"
                        ))
                    })?;
                    qb.push(" AND status = ").push_bind(parsed.as_str());
                }
            }
        }
        if let Some(dom_raw) = q.domain.as_deref().map(str::trim).filter(|s| !s.is_empty())
            && !dom_raw.eq_ignore_ascii_case("ALL")
        {
            let dom = DraftDomain::parse(dom_raw).ok_or_else(|| {
                TaskFlowError::InvalidRequest(format!("invalid draft domain '{dom_raw}'"))
            })?;
            qb.push(" AND domain = ").push_bind(dom.as_str());
        }
        if let Some(kind_raw) = q.kind.as_deref().map(str::trim).filter(|s| !s.is_empty())
            && !kind_raw.eq_ignore_ascii_case("ALL")
        {
            let kind = DraftKind::parse(kind_raw).ok_or_else(|| {
                TaskFlowError::InvalidRequest(format!("invalid draft kind '{kind_raw}'"))
            })?;
            qb.push(" AND kind = ").push_bind(kind.as_str());
        }
        if let Some(ws_raw) = q
            .matched_workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && !ws_raw.eq_ignore_ascii_case("ALL")
        {
            if ws_raw.eq_ignore_ascii_case("NONE") {
                qb.push(" AND (matched_workspace_id IS NULL OR matched_workspace_id = '')");
            } else {
                qb.push(" AND matched_workspace_id = ")
                    .push_bind(ws_raw.to_string());
            }
        }
        if let Some(search) = q.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let escaped = escape_like_pattern(&search.to_lowercase());
            let pat = format!("%{escaped}%");
            qb.push(" AND (LOWER(draft_id) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(COALESCE(title, '')) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(raw_content) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(COALESCE(organized_summary, '')) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(tags_json) LIKE ")
                .push_bind(pat.clone())
                .push(" ESCAPE '\\' OR LOWER(COALESCE(match_reason, '')) LIKE ")
                .push_bind(pat)
                .push(" ESCAPE '\\')");
        }
        let limit = q.limit.unwrap_or(200).clamp(1, 500) as i64;
        let offset = q.offset.unwrap_or(0) as i64;
        qb.push(" ORDER BY created_at DESC, draft_id DESC LIMIT ")
            .push_bind(limit)
            .push(" OFFSET ")
            .push_bind(offset);

        let mut tx = self.begin_read().await?;
        let rows: Vec<DraftEntryRow> = qb
            .build_query_as()
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;
        let ids: Vec<String> = rows.iter().map(|r| r.draft_id.clone()).collect();
        let mut att_map = fetch_attachments_map_conn(&mut tx, &ids).await?;
        let mut entries = Vec::with_capacity(rows.len());
        for r in rows {
            let atts = att_map.remove(&r.draft_id).unwrap_or_default();
            entries.push(r.into_model(atts)?);
        }
        let counts = compute_draft_counts_conn(&mut tx).await?;
        Ok(DraftListResponse { entries, counts })
    }

    pub async fn get_draft(&self, draft_id: &str) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_read().await?;
        get_draft_conn(&mut tx, draft_id).await
    }

    pub async fn find_draft_by_ingest_ref(
        &self,
        source_token_id: &str,
        external_ref: &str,
    ) -> TaskFlowResult<Option<DraftEntry>> {
        let tok = source_token_id.trim();
        let ext = external_ref.trim();
        if tok.is_empty() || ext.is_empty() {
            return Ok(None);
        }
        let mut tx = self.begin_read().await?;
        let row: Option<DraftEntryRow> = sqlx::query_as(&format!(
            "{DRAFT_ENTRY_SELECT} WHERE source_token_id = ? AND external_ref = ? LIMIT 1"
        ))
        .bind(tok)
        .bind(ext)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(r) = row else {
            return Ok(None);
        };
        let mut att_map =
            fetch_attachments_map_conn(&mut tx, std::slice::from_ref(&r.draft_id)).await?;
        let atts = att_map.remove(&r.draft_id).unwrap_or_default();
        Ok(Some(r.into_model(atts)?))
    }

    pub async fn create_draft(&self, input: CreateDraftRecord) -> TaskFlowResult<DraftEntry> {
        let prepared = prepare_create_draft_values(input)?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        insert_draft_tx(&mut tx, &prepared, &now)
            .await
            .map_err(|e| {
                if is_sqlite_unique_violation(&e) {
                    TaskFlowError::Conflict(format!(
                        "draft '{}' or idempotency ref conflicts",
                        prepared.draft_id
                    ))
                } else {
                    db_err(e)
                }
            })?;
        let created = get_draft_conn(&mut tx, &prepared.draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(created)
    }

    /// Atomically insert an ingest draft or return the existing deduplicated draft on
    /// `(source_token_id, external_ref)` conflict without failing concurrent retries.
    pub async fn create_or_get_draft_by_ingest_ref(
        &self,
        input: CreateDraftRecord,
    ) -> TaskFlowResult<(DraftEntry, bool)> {
        let prepared = prepare_create_draft_values(input)?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        if let (Some(tok), Some(ext)) = (
            prepared.source_token_id.as_deref(),
            prepared.external_ref.as_deref(),
        ) {
            let existing: Option<DraftEntryRow> = sqlx::query_as(&format!(
                "{DRAFT_ENTRY_SELECT} WHERE source_token_id = ? AND external_ref = ? LIMIT 1"
            ))
            .bind(tok)
            .bind(ext)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if let Some(r) = existing {
                let mut att_map =
                    fetch_attachments_map_conn(&mut tx, std::slice::from_ref(&r.draft_id)).await?;
                let atts = att_map.remove(&r.draft_id).unwrap_or_default();
                let entry = r.into_model(atts)?;
                return Ok((entry, true));
            }
        }

        match insert_draft_tx(&mut tx, &prepared, &now).await {
            Ok(()) => {
                let created = get_draft_conn(&mut tx, &prepared.draft_id).await?;
                tx.commit().await.map_err(db_err)?;
                Ok((created, false))
            }
            Err(e) if is_sqlite_unique_violation(&e) => {
                drop(tx);
                if let (Some(tok), Some(ext)) = (
                    prepared.source_token_id.as_deref(),
                    prepared.external_ref.as_deref(),
                ) && let Some(existing) = self.find_draft_by_ingest_ref(tok, ext).await?
                {
                    return Ok((existing, true));
                }
                Err(TaskFlowError::Conflict(format!(
                    "draft '{}' already exists",
                    prepared.draft_id
                )))
            }
            Err(e) => Err(db_err(e)),
        }
    }

    pub async fn patch_draft(
        &self,
        draft_id: &str,
        req: PatchDraftRequest,
    ) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let existing =
            sqlx::query_as::<_, DraftEntryRow>(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| TaskFlowError::NotFound(format!("draft '{draft_id}' not found")))?
                .into_model(Vec::new())?;

        let has_metadata_edits = req.title.is_some()
            || req.organized_summary.is_some()
            || req.action_items.is_some()
            || req.domain.is_some()
            || req.kind.is_some()
            || req.tags.is_some()
            || req.priority.is_some()
            || req.matched_workspace_id.is_some();

        if matches!(
            existing.status,
            DraftStatus::Merged | DraftStatus::Dispatched
        ) {
            if has_metadata_edits {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{}' is {} and cannot be edited",
                    draft_id,
                    existing.status.as_str()
                )));
            }
            if let Some(next_st) = req.status
                && next_st != existing.status
                && next_st != DraftStatus::Archived
            {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot transition draft '{}' from {} to {}",
                    draft_id,
                    existing.status.as_str(),
                    next_st.as_str()
                )));
            }
        }

        if let Some(next_st) = req.status
            && matches!(next_st, DraftStatus::Dispatched | DraftStatus::Merged)
            && next_st != existing.status
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "cannot directly set draft status to {} via PATCH",
                next_st.as_str()
            )));
        }

        let lock_edits = req.lock_edited_fields.unwrap_or(true);
        let mut locked: HashSet<String> = existing.user_locked_fields.into_iter().collect();

        let title = match req.title {
            Some(t) => {
                let next = normalize_opt_str(Some(t));
                if next != existing.title {
                    if next.is_none() {
                        locked.remove("title");
                    } else if lock_edits {
                        locked.insert("title".to_string());
                    }
                }
                next
            }
            None => existing.title,
        };
        let organized_summary = match req.organized_summary {
            Some(s) => {
                let next = normalize_opt_str(Some(s));
                if next != existing.organized_summary {
                    if next.is_none() {
                        locked.remove("organized_summary");
                    } else if lock_edits {
                        locked.insert("organized_summary".to_string());
                    }
                }
                next
            }
            None => existing.organized_summary,
        };
        let action_items = match req.action_items {
            Some(items) => {
                let next = normalize_string_list(items);
                if next != existing.action_items {
                    if next.is_empty() {
                        locked.remove("action_items");
                    } else if lock_edits {
                        locked.insert("action_items".to_string());
                    }
                }
                next
            }
            None => existing.action_items,
        };
        let domain = match req.domain {
            Some(d) => {
                let next = Some(d);
                if next != existing.domain && lock_edits {
                    locked.insert("domain".to_string());
                }
                next
            }
            None => existing.domain,
        };
        let kind = match req.kind {
            Some(k) => {
                let next = Some(k);
                if next != existing.kind && lock_edits {
                    locked.insert("kind".to_string());
                }
                next
            }
            None => existing.kind,
        };
        let tags = match req.tags {
            Some(t) => {
                let mut next = normalize_string_list(t);
                if next.len() > MAX_DRAFT_TAGS_COUNT {
                    next.truncate(MAX_DRAFT_TAGS_COUNT);
                }
                if next != existing.tags {
                    if next.is_empty() {
                        locked.remove("tags");
                    } else if lock_edits {
                        locked.insert("tags".to_string());
                    }
                }
                next
            }
            None => existing.tags,
        };
        let priority = match req.priority {
            Some(p) => {
                let next = Some(p);
                if next != existing.priority && lock_edits {
                    locked.insert("priority".to_string());
                }
                next
            }
            None => existing.priority,
        };

        let mut match_confidence = existing.match_confidence;
        let mut match_reason = existing.match_reason;
        let matched_workspace_id = match req.matched_workspace_id {
            Some(ws) => {
                let next = normalize_opt_str(Some(ws));
                if next != existing.matched_workspace_id {
                    match_confidence = None;
                    match_reason = None;
                    if next.is_none() {
                        locked.remove("matched_workspace_id");
                    } else if lock_edits {
                        locked.insert("matched_workspace_id".to_string());
                    }
                }
                next
            }
            None => existing.matched_workspace_id,
        };
        let status = req.status.unwrap_or(existing.status);

        let mut locked_vec: Vec<String> = locked.into_iter().collect();
        locked_vec.sort();
        let now = now_utc_str();

        sqlx::query(
            r#"
            UPDATE draft_entries
            SET title = ?, organized_summary = ?, action_items_json = ?,
                domain = ?, kind = ?, tags_json = ?, priority = ?,
                matched_workspace_id = ?, match_confidence = ?, match_reason = ?,
                status = ?, user_locked_fields_json = ?, updated_at = ?
            WHERE draft_id = ?
            "#,
        )
        .bind(&title)
        .bind(&organized_summary)
        .bind(serde_json::to_string(&action_items).unwrap_or_else(|_| "[]".into()))
        .bind(domain.map(|d| d.as_str().to_string()))
        .bind(kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&tags).unwrap_or_else(|_| "[]".into()))
        .bind(priority.map(|p| p.as_str().to_string()))
        .bind(&matched_workspace_id)
        .bind(match_confidence.map(|c| c as f64))
        .bind(&match_reason)
        .bind(status.as_str())
        .bind(serde_json::to_string(&locked_vec).unwrap_or_else(|_| "[]".into()))
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let updated = get_draft_conn(&mut tx, draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    pub async fn set_draft_triage_running(&self, draft_id: &str) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM draft_entries WHERE draft_id = ?")
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((status_raw,)) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{draft_id}' not found"
            )));
        };
        let status = DraftStatus::parse(&status_raw).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{status_raw}' on '{draft_id}'"
            ))
        })?;
        if matches!(status, DraftStatus::Dispatched | DraftStatus::Merged) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' is already {} and cannot be re-triaged",
                draft_id,
                status.as_str()
            )));
        }
        let now = now_utc_str();
        sqlx::query(
            "UPDATE draft_entries SET triage_status = 'RUNNING', triage_error = NULL, updated_at = ? WHERE draft_id = ?",
        )
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn set_draft_triage_failed(
        &self,
        draft_id: &str,
        error_msg: &str,
    ) -> TaskFlowResult<()> {
        let truncated: String = error_msg.chars().take(512).collect();
        let now = now_utc_str();
        sqlx::query(
            "UPDATE draft_entries SET triage_status = 'FAILED', triage_error = ?, updated_at = ? WHERE draft_id = ? AND status NOT IN ('DISPATCHED', 'MERGED')",
        )
        .bind(&truncated)
        .bind(&now)
        .bind(draft_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn reset_stale_running_draft_triages(&self) -> TaskFlowResult<u64> {
        let now = now_utc_str();
        let res = sqlx::query(
            "UPDATE draft_entries SET triage_status = 'FAILED', triage_error = COALESCE(triage_error, 'interrupted by control restart'), updated_at = ? WHERE triage_status = 'RUNNING'",
        )
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected())
    }

    pub async fn apply_draft_triage_result(
        &self,
        draft_id: &str,
        upd: DraftTriageUpdate,
        force_overwrite: bool,
    ) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let existing =
            sqlx::query_as::<_, DraftEntryRow>(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| TaskFlowError::NotFound(format!("draft '{draft_id}' not found")))?
                .into_model(Vec::new())?;

        if matches!(
            existing.status,
            DraftStatus::Dispatched | DraftStatus::Merged
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' is already {} and cannot apply triage output",
                draft_id,
                existing.status.as_str()
            )));
        }

        // Only overwrite & clear user locks on explicit force_overwrite when L2 did NOT fail/fallback.
        let effective_force = force_overwrite && upd.triage_error.is_none();
        let locked: HashSet<String> = if effective_force {
            HashSet::new()
        } else {
            existing.user_locked_fields.iter().cloned().collect()
        };
        let locked_out: Vec<String> = if effective_force {
            Vec::new()
        } else {
            existing.user_locked_fields
        };

        let title = if locked.contains("title") {
            existing.title
        } else {
            normalize_opt_str(upd.title).or(existing.title)
        };
        let organized_summary = if locked.contains("organized_summary") {
            existing.organized_summary
        } else {
            normalize_opt_str(upd.organized_summary).or(existing.organized_summary)
        };
        let action_items = if locked.contains("action_items") {
            existing.action_items
        } else {
            normalize_string_list(upd.action_items)
        };
        let domain = if locked.contains("domain") {
            existing.domain
        } else {
            upd.domain.or(existing.domain)
        };
        let kind = if locked.contains("kind") {
            existing.kind
        } else {
            upd.kind.or(existing.kind)
        };
        let tags = if locked.contains("tags") {
            existing.tags
        } else {
            let mut next = normalize_string_list(upd.tags);
            if next.len() > MAX_DRAFT_TAGS_COUNT {
                next.truncate(MAX_DRAFT_TAGS_COUNT);
            }
            next
        };
        let priority = if locked.contains("priority") {
            existing.priority
        } else {
            upd.priority.or(existing.priority)
        };
        let sanitize_conf = |c: f32| -> f32 {
            if c.is_finite() {
                c.clamp(0.0, 1.0)
            } else {
                0.0
            }
        };
        let (matched_workspace_id, match_confidence, match_reason) =
            if locked.contains("matched_workspace_id") {
                (
                    existing.matched_workspace_id,
                    existing.match_confidence,
                    existing.match_reason,
                )
            } else {
                (
                    upd.matched_workspace_id,
                    upd.match_confidence.map(sanitize_conf),
                    upd.match_reason,
                )
            };
        let clean_candidates: Vec<DraftMatchCandidate> = upd
            .match_candidates
            .into_iter()
            .map(|mut c| {
                c.confidence = sanitize_conf(c.confidence);
                c
            })
            .collect();

        let next_status = if existing.status == DraftStatus::Captured
            && upd.triage_status == DraftTriageStatus::Done
        {
            DraftStatus::Triaged
        } else {
            existing.status
        };
        let now = now_utc_str();
        let triaged_at = if upd.triage_status == DraftTriageStatus::Done {
            Some(now.clone())
        } else {
            existing.triaged_at
        };

        sqlx::query(
            r#"
            UPDATE draft_entries
            SET status = ?, title = ?, organized_summary = ?, action_items_json = ?,
                domain = ?, kind = ?, tags_json = ?, priority = ?,
                user_locked_fields_json = ?, triage_status = ?, triage_provider = ?,
                triage_error = ?, triaged_at = ?, matched_workspace_id = ?,
                match_confidence = ?, match_reason = ?, match_candidates_json = ?,
                suggested_dispatch_mode = ?, updated_at = ?
            WHERE draft_id = ?
            "#,
        )
        .bind(next_status.as_str())
        .bind(&title)
        .bind(&organized_summary)
        .bind(serde_json::to_string(&action_items).unwrap_or_else(|_| "[]".into()))
        .bind(domain.map(|d| d.as_str().to_string()))
        .bind(kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&tags).unwrap_or_else(|_| "[]".into()))
        .bind(priority.map(|p| p.as_str().to_string()))
        .bind(serde_json::to_string(&locked_out).unwrap_or_else(|_| "[]".into()))
        .bind(upd.triage_status.as_str())
        .bind(upd.triage_provider.as_str())
        .bind(&upd.triage_error)
        .bind(&triaged_at)
        .bind(&matched_workspace_id)
        .bind(match_confidence.map(|c| c as f64))
        .bind(&match_reason)
        .bind(serde_json::to_string(&clean_candidates).unwrap_or_else(|_| "[]".into()))
        .bind(upd.suggested_dispatch_mode.map(|m| m.as_str().to_string()))
        .bind(&now)
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let updated = get_draft_conn(&mut tx, draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    /// Delete a draft and return relative paths of `CONTROL_LOCAL` / `RETAINED_FALLBACK`
    /// attachments whose physical files can be removed from Control disk storage.
    pub async fn delete_draft(&self, draft_id: &str) -> TaskFlowResult<Vec<String>> {
        let mut tx = self.begin_write().await?;
        let exists: Option<(String,)> =
            sqlx::query_as("SELECT draft_id FROM draft_entries WHERE draft_id = ?")
                .bind(draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{draft_id}' not found"
            )));
        }
        let paths: Vec<(Option<String>,)> = sqlx::query_as(
            "SELECT storage_rel_path FROM draft_attachments WHERE draft_id = ? AND handover_status != 'HANDED_OVER'",
        )
        .bind(draft_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            "UPDATE draft_entries SET merged_into_draft_id = NULL WHERE merged_into_draft_id = ?",
        )
        .bind(draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query("DELETE FROM draft_entries WHERE draft_id = ?")
            .bind(draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;

        Ok(paths.into_iter().filter_map(|(p,)| p).collect())
    }

    pub async fn add_draft_attachment(
        &self,
        input: NewDraftAttachmentRecord,
    ) -> TaskFlowResult<DraftAttachment> {
        let att_id = input
            .attachment_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| gen_short_id("ATT"));
        let size_i64 = i64::try_from(input.size_bytes).map_err(|_| {
            TaskFlowError::InvalidRequest("attachment size exceeds supported range".into())
        })?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        let row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM draft_entries WHERE draft_id = ?")
                .bind(&input.draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((status_raw,)) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{}' not found",
                input.draft_id
            )));
        };
        let status = DraftStatus::parse(&status_raw).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{}' on '{}'",
                status_raw, input.draft_id
            ))
        })?;
        if matches!(status, DraftStatus::Dispatched | DraftStatus::Merged) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' is {} and cannot accept new attachments",
                input.draft_id,
                status.as_str()
            )));
        }

        let (cur_count, cur_total): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM draft_attachments WHERE draft_id = ?",
        )
        .bind(&input.draft_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        if cur_count.max(0) as usize >= MAX_DRAFT_ATTACHMENTS_COUNT {
            return Err(TaskFlowError::InvalidRequest(format!(
                "draft exceeds maximum {MAX_DRAFT_ATTACHMENTS_COUNT} attachments"
            )));
        }
        let new_total = (cur_total.max(0) as u64).saturating_add(input.size_bytes);
        if new_total > MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64 {
            return Err(TaskFlowError::InvalidRequest(format!(
                "draft total attachments exceed {} MiB limit",
                MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64 / (1024 * 1024)
            )));
        }

        sqlx::query(
            r#"
            INSERT INTO draft_attachments (
                attachment_id, draft_id, original_filename, mime_type, size_bytes,
                sha256, storage_rel_path, handover_status, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'CONTROL_LOCAL', ?)
            "#,
        )
        .bind(&att_id)
        .bind(&input.draft_id)
        .bind(&input.original_filename)
        .bind(&input.mime_type)
        .bind(size_i64)
        .bind(&input.sha256)
        .bind(&input.storage_rel_path)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query("UPDATE draft_entries SET updated_at = ? WHERE draft_id = ?")
            .bind(&now)
            .bind(&input.draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        let att_row: DraftAttachmentRow = sqlx::query_as(&format!(
            "{DRAFT_ATTACHMENT_SELECT} WHERE draft_id = ? AND attachment_id = ?"
        ))
        .bind(&input.draft_id)
        .bind(&att_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let (att, _) = att_row.into_model()?;
        tx.commit().await.map_err(db_err)?;
        Ok(att)
    }

    pub async fn get_draft_attachment_with_path(
        &self,
        draft_id: &str,
        attachment_id: &str,
    ) -> TaskFlowResult<(DraftAttachment, Option<String>)> {
        let mut tx = self.begin_read().await?;
        let row: Option<DraftAttachmentRow> = sqlx::query_as(&format!(
            "{DRAFT_ATTACHMENT_SELECT} WHERE draft_id = ? AND attachment_id = ?"
        ))
        .bind(draft_id)
        .bind(attachment_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let row = row.ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "attachment '{attachment_id}' not found on draft '{draft_id}'"
            ))
        })?;
        row.into_model()
    }

    pub async fn delete_draft_attachment(
        &self,
        draft_id: &str,
        attachment_id: &str,
    ) -> TaskFlowResult<Option<String>> {
        let mut tx = self.begin_write().await?;
        let row: Option<DraftAttachmentRow> = sqlx::query_as(&format!(
            "{DRAFT_ATTACHMENT_SELECT} WHERE draft_id = ? AND attachment_id = ?"
        ))
        .bind(draft_id)
        .bind(attachment_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let row = row.ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "attachment '{attachment_id}' not found on draft '{draft_id}'"
            ))
        })?;
        let (att, rel_path) = row.into_model()?;
        if att.handover_status == AttachmentHandoverStatus::HandedOver {
            return Err(TaskFlowError::InvalidRequest(
                "attachment already handed over to workspace; manage it via workspace files".into(),
            ));
        }
        sqlx::query("DELETE FROM draft_attachments WHERE draft_id = ? AND attachment_id = ?")
            .bind(draft_id)
            .bind(attachment_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query("UPDATE draft_entries SET updated_at = ? WHERE draft_id = ?")
            .bind(now_utc_str())
            .bind(draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(rel_path)
    }

    /// Build a validated merge & attachment-copy plan before staging disk files or committing DB.
    pub async fn prepare_merge_drafts(
        &self,
        req: &MergeDraftsRequest,
    ) -> TaskFlowResult<PreparedMergePlan> {
        let unique_ids = normalize_string_list(req.draft_ids.clone());
        if unique_ids.len() < 2 {
            return Err(TaskFlowError::InvalidRequest(
                "at least 2 distinct drafts are required to merge".into(),
            ));
        }
        let new_draft_id = gen_draft_id();
        let mut tx = self.begin_read().await?;
        let mut attachments = Vec::new();
        let mut copy_pairs = Vec::new();
        let mut seen_sha = HashSet::new();
        let mut total_bytes = 0u64;

        for id in &unique_ids {
            let row: Option<DraftEntryRow> =
                sqlx::query_as(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            let r =
                row.ok_or_else(|| TaskFlowError::NotFound(format!("draft '{id}' not found")))?;
            let status = DraftStatus::parse(&r.status).ok_or_else(|| {
                TaskFlowError::Internal(format!("invalid draft status '{}' on '{}'", r.status, id))
            })?;
            if matches!(status, DraftStatus::Merged | DraftStatus::Dispatched) {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{id}' has status {} and cannot be merged",
                    status.as_str()
                )));
            }
            let _ = r.into_model(Vec::new())?;

            let att_rows: Vec<DraftAttachmentRow> = sqlx::query_as(&format!(
                "{DRAFT_ATTACHMENT_SELECT} WHERE draft_id = ? ORDER BY created_at ASC"
            ))
            .bind(id)
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;

            for att_row in att_rows {
                let (att, maybe_rel) = att_row.into_model()?;
                let Some(old_rel) = maybe_rel
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                else {
                    continue;
                };
                if !seen_sha.insert(format!("{}:{}", att.sha256, att.original_filename)) {
                    continue;
                }
                if attachments.len() >= MAX_DRAFT_ATTACHMENTS_COUNT {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "merged draft exceeds maximum {MAX_DRAFT_ATTACHMENTS_COUNT} attachments"
                    )));
                }
                total_bytes = total_bytes.saturating_add(att.size_bytes);
                if total_bytes > MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64 {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "merged draft total attachments exceed {} MiB limit",
                        MAX_DRAFT_ATTACHMENTS_TOTAL_BYTES_U64 / (1024 * 1024)
                    )));
                }
                let new_att_id = gen_short_id("ATT");
                let dst_rel = format!("{new_draft_id}/{new_att_id}");
                copy_pairs.push((old_rel.clone(), dst_rel.clone()));
                attachments.push(PlannedMergedAttachment {
                    new_attachment_id: new_att_id,
                    src_rel_path: old_rel,
                    dst_rel_path: dst_rel,
                    original_filename: att.original_filename,
                    mime_type: att.mime_type,
                    size_bytes: att.size_bytes,
                    sha256: att.sha256,
                });
            }
        }

        Ok(PreparedMergePlan {
            new_draft_id,
            unique_source_ids: unique_ids,
            attachments,
            copy_pairs,
        })
    }

    /// Commit a prepared merge inside a write transaction after disk files have been staged.
    pub async fn commit_merge_drafts(
        &self,
        req: &MergeDraftsRequest,
        plan: &PreparedMergePlan,
    ) -> TaskFlowResult<DraftEntry> {
        let mut tx = self.begin_write().await?;
        let mut sources = Vec::with_capacity(plan.unique_source_ids.len());
        for id in &plan.unique_source_ids {
            let row: Option<DraftEntryRow> =
                sqlx::query_as(&format!("{DRAFT_ENTRY_SELECT} WHERE draft_id = ?"))
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            let r =
                row.ok_or_else(|| TaskFlowError::NotFound(format!("draft '{id}' not found")))?;
            let model = r.into_model(Vec::new())?;
            if matches!(model.status, DraftStatus::Merged | DraftStatus::Dispatched) {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{id}' has status {} and cannot be merged",
                    model.status.as_str()
                )));
            }
            sources.push(model);
        }

        let now = now_utc_str();
        let combined_raw = req
            .raw_content_override
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| {
                sources
                    .iter()
                    .enumerate()
                    .map(|(idx, s)| {
                        format!(
                            "--- 来源 {}: {} ({} · {}) ---\n{}",
                            idx + 1,
                            s.draft_id,
                            s.source.as_str(),
                            s.created_at,
                            s.raw_content
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n\n")
            });
        if combined_raw.len() > MAX_DRAFT_RAW_CONTENT_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "merged draft raw_content exceeds {} KiB limit",
                MAX_DRAFT_RAW_CONTENT_BYTES / 1024
            )));
        }

        let mut merged_tags = Vec::new();
        let mut best_prio: Option<TaskPriority> = None;
        for s in &sources {
            merged_tags.extend(s.tags.iter().cloned());
            if priority_rank(s.priority) < priority_rank(best_prio) {
                best_prio = s.priority;
            }
        }
        let mut merged_tags = normalize_string_list(merged_tags);
        if merged_tags.len() > MAX_DRAFT_TAGS_COUNT {
            merged_tags.truncate(MAX_DRAFT_TAGS_COUNT);
        }
        let title = normalize_opt_str(req.title.clone());
        let mut locked = Vec::new();
        if title.is_some() {
            locked.push("title".to_string());
        }

        let domain = sources.first().and_then(|s| s.domain);
        let kind = sources.first().and_then(|s| s.kind);

        sqlx::query(
            r#"
            INSERT INTO draft_entries (
                draft_id, raw_content, source, status,
                title, domain, kind, tags_json, priority, user_locked_fields_json,
                triage_status, merged_from_ids_json, created_at, updated_at
            ) VALUES (?, ?, 'MERGE', 'CAPTURED', ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?, ?)
            "#,
        )
        .bind(&plan.new_draft_id)
        .bind(&combined_raw)
        .bind(&title)
        .bind(domain.map(|d| d.as_str().to_string()))
        .bind(kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&merged_tags).unwrap_or_else(|_| "[]".into()))
        .bind(best_prio.map(|p| p.as_str().to_string()))
        .bind(serde_json::to_string(&locked).unwrap_or_else(|_| "[]".into()))
        .bind(serde_json::to_string(&plan.unique_source_ids).unwrap_or_else(|_| "[]".into()))
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        for att in &plan.attachments {
            let size_i64 = i64::try_from(att.size_bytes).map_err(|_| {
                TaskFlowError::InvalidRequest("attachment size exceeds supported range".into())
            })?;
            sqlx::query(
                r#"
                INSERT INTO draft_attachments (
                    attachment_id, draft_id, original_filename, mime_type, size_bytes,
                    sha256, storage_rel_path, handover_status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'CONTROL_LOCAL', ?)
                "#,
            )
            .bind(&att.new_attachment_id)
            .bind(&plan.new_draft_id)
            .bind(&att.original_filename)
            .bind(&att.mime_type)
            .bind(size_i64)
            .bind(&att.sha256)
            .bind(&att.dst_rel_path)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        for src in &sources {
            let res = sqlx::query(
                "UPDATE draft_entries SET status = 'MERGED', merged_into_draft_id = ?, updated_at = ? WHERE draft_id = ? AND status NOT IN ('MERGED', 'DISPATCHED')",
            )
            .bind(&plan.new_draft_id)
            .bind(&now)
            .bind(&src.draft_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if res.rows_affected() != 1 {
                return Err(TaskFlowError::Conflict(format!(
                    "draft '{}' changed status concurrently during merge",
                    src.draft_id
                )));
            }
        }

        let merged = get_draft_conn(&mut tx, &plan.new_draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(merged)
    }

    /// Merge >= 2 drafts atomically into a new `MERGE` draft, marking source drafts `MERGED`.
    /// Returns `(merged_draft, vec_of_(source_rel_path, dest_rel_path)_for_disk_copy)`.
    pub async fn merge_drafts(
        &self,
        req: &MergeDraftsRequest,
    ) -> TaskFlowResult<(DraftEntry, Vec<(String, String)>)> {
        let plan = self.prepare_merge_drafts(req).await?;
        let merged = self.commit_merge_drafts(req, &plan).await?;
        Ok((merged, plan.copy_pairs))
    }

    /// Record formal dispatch and attachment handover transitions.
    /// Returns `(updated_draft, rel_paths_to_cleanup_from_control_disk)`.
    pub async fn mark_draft_dispatched(
        &self,
        input: DraftDispatchRecord,
    ) -> TaskFlowResult<(DraftEntry, Vec<String>)> {
        let mut tx = self.begin_write().await?;
        let row: Option<(String,)> =
            sqlx::query_as("SELECT status FROM draft_entries WHERE draft_id = ?")
                .bind(&input.draft_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some((status_raw,)) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "draft '{}' not found",
                input.draft_id
            )));
        };
        let status = DraftStatus::parse(&status_raw).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid draft status '{}' on '{}'",
                status_raw, input.draft_id
            ))
        })?;
        if matches!(status, DraftStatus::Dispatched | DraftStatus::Merged) {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' is already {}",
                input.draft_id,
                status.as_str()
            )));
        }

        let now = now_utc_str();
        let upd_res = sqlx::query(
            r#"
            UPDATE draft_entries
            SET status = 'DISPATCHED',
                dispatched_workspace_id = ?,
                dispatched_task_id = ?,
                dispatched_item_id = ?,
                dispatched_session_key = ?,
                dispatched_commit_sha = ?,
                dispatched_at = ?,
                updated_at = ?
            WHERE draft_id = ? AND status NOT IN ('DISPATCHED', 'MERGED')
            "#,
        )
        .bind(&input.workspace_id)
        .bind(&input.task_id)
        .bind(&input.item_id)
        .bind(&input.session_key)
        .bind(&input.commit_sha)
        .bind(&now)
        .bind(&now)
        .bind(&input.draft_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if upd_res.rows_affected() != 1 {
            return Err(TaskFlowError::Conflict(format!(
                "draft '{}' status changed concurrently during dispatch",
                input.draft_id
            )));
        }

        let mut cleanup_paths = Vec::new();
        for upd in input.attachment_updates {
            let row: Option<(Option<String>,)> = sqlx::query_as(
                "SELECT storage_rel_path FROM draft_attachments WHERE draft_id = ? AND attachment_id = ?",
            )
            .bind(&input.draft_id)
            .bind(&upd.attachment_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            let Some((maybe_rel,)) = row else {
                return Err(TaskFlowError::NotFound(format!(
                    "attachment '{}' missing on draft '{}' during handover",
                    upd.attachment_id, input.draft_id
                )));
            };
            let clear_local = upd.handover_status == AttachmentHandoverStatus::HandedOver;
            if clear_local && let Some(rel) = maybe_rel {
                cleanup_paths.push(rel);
            }
            let att_res = sqlx::query(
                r#"
                UPDATE draft_attachments
                SET handover_status = ?,
                    handover_workspace_id = ?,
                    handover_rel_path = ?,
                    handover_commit_sha = ?,
                    storage_rel_path = CASE WHEN ? THEN NULL ELSE storage_rel_path END
                WHERE draft_id = ? AND attachment_id = ? AND handover_status != 'HANDED_OVER'
                "#,
            )
            .bind(upd.handover_status.as_str())
            .bind(&upd.handover_workspace_id)
            .bind(&upd.handover_rel_path)
            .bind(&upd.handover_commit_sha)
            .bind(clear_local)
            .bind(&input.draft_id)
            .bind(&upd.attachment_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            if att_res.rows_affected() != 1 {
                return Err(TaskFlowError::Conflict(format!(
                    "attachment '{}' on draft '{}' already handed over",
                    upd.attachment_id, input.draft_id
                )));
            }
        }

        let draft = get_draft_conn(&mut tx, &input.draft_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok((draft, cleanup_paths))
    }

    pub async fn get_draft_triage_settings(&self) -> TaskFlowResult<DraftTriageSettings> {
        let mut tx = self.begin_read().await?;
        let row: Option<DraftTriageSettingsRow> = sqlx::query_as(
            r#"
            SELECT mode, llm_endpoint_resource_id, llm_model_override, llm_timeout_secs,
                   enable_vision_for_images, acp_agent_profile, acp_preferred_node_id, updated_at
            FROM draft_triage_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        match row {
            Some(r) => r.into_model(),
            None => Ok(DraftTriageSettings {
                mode: DraftTriageMode::RulesOnly,
                llm_endpoint_resource_id: None,
                llm_model_override: None,
                llm_timeout_secs: 25,
                enable_vision_for_images: false,
                acp_agent_profile: None,
                acp_preferred_node_id: None,
                updated_at: now_utc_str(),
            }),
        }
    }

    pub async fn update_draft_triage_settings(
        &self,
        req: UpdateDraftTriageSettingsRequest,
    ) -> TaskFlowResult<DraftTriageSettings> {
        let mut tx = self.begin_write().await?;
        let cur_row: Option<DraftTriageSettingsRow> = sqlx::query_as(
            r#"
            SELECT mode, llm_endpoint_resource_id, llm_model_override, llm_timeout_secs,
                   enable_vision_for_images, acp_agent_profile, acp_preferred_node_id, updated_at
            FROM draft_triage_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let (cur_timeout, cur_vision) = match cur_row {
            Some(r) => {
                let m = r.into_model()?;
                (m.llm_timeout_secs, m.enable_vision_for_images)
            }
            None => (25, false),
        };
        let now = now_utc_str();
        let timeout = req.llm_timeout_secs.unwrap_or(cur_timeout).clamp(5, 180) as i64;
        let vision = req.enable_vision_for_images.unwrap_or(cur_vision);

        sqlx::query(
            r#"
            INSERT INTO draft_triage_settings (
                singleton_id, mode, llm_endpoint_resource_id, llm_model_override,
                llm_timeout_secs, enable_vision_for_images, acp_agent_profile,
                acp_preferred_node_id, updated_at
            ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(singleton_id) DO UPDATE SET
                mode = excluded.mode,
                llm_endpoint_resource_id = excluded.llm_endpoint_resource_id,
                llm_model_override = excluded.llm_model_override,
                llm_timeout_secs = excluded.llm_timeout_secs,
                enable_vision_for_images = excluded.enable_vision_for_images,
                acp_agent_profile = excluded.acp_agent_profile,
                acp_preferred_node_id = excluded.acp_preferred_node_id,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(req.mode.as_str())
        .bind(normalize_opt_str(req.llm_endpoint_resource_id))
        .bind(normalize_opt_str(req.llm_model_override))
        .bind(timeout)
        .bind(if vision { 1 } else { 0 })
        .bind(normalize_opt_str(req.acp_agent_profile))
        .bind(normalize_opt_str(req.acp_preferred_node_id))
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let saved: DraftTriageSettingsRow = sqlx::query_as(
            r#"
            SELECT mode, llm_endpoint_resource_id, llm_model_override, llm_timeout_secs,
                   enable_vision_for_images, acp_agent_profile, acp_preferred_node_id, updated_at
            FROM draft_triage_settings
            WHERE singleton_id = 1
            "#,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let out = saved.into_model()?;
        tx.commit().await.map_err(db_err)?;
        Ok(out)
    }

    pub async fn list_draft_ingest_tokens(&self) -> TaskFlowResult<Vec<DraftIngestTokenSummary>> {
        let rows: Vec<DraftIngestTokenRow> =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} ORDER BY created_at DESC"))
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?;
        rows.into_iter()
            .map(DraftIngestTokenRow::into_summary)
            .collect()
    }

    pub async fn create_draft_ingest_token(
        &self,
        req: CreateDraftIngestTokenRequest,
    ) -> TaskFlowResult<CreateDraftIngestTokenResponse> {
        let name = req.name.trim().to_string();
        if name.is_empty() || name.chars().count() > 100 {
            return Err(TaskFlowError::InvalidRequest(
                "ingest token name must be 1..=100 characters".into(),
            ));
        }
        let token_id = gen_short_id("TOK");
        let (plaintext, hash, masked) = generate_ingest_token_material()?;
        let default_source = req.default_source.unwrap_or(DraftSource::Webhook);
        let mut default_tags = normalize_string_list(req.default_tags.unwrap_or_default());
        if default_tags.len() > MAX_DRAFT_TAGS_COUNT {
            default_tags.truncate(MAX_DRAFT_TAGS_COUNT);
        }
        let hint = normalize_opt_str(req.default_workspace_hint);
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        sqlx::query(
            r#"
            INSERT INTO draft_ingest_tokens (
                token_id, name, token_hash, masked_prefix, enabled,
                default_source, default_domain, default_kind, default_tags_json,
                default_workspace_hint, created_at
            ) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&token_id)
        .bind(&name)
        .bind(&hash)
        .bind(&masked)
        .bind(default_source.as_str())
        .bind(req.default_domain.map(|d| d.as_str().to_string()))
        .bind(req.default_kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&default_tags).unwrap_or_else(|_| "[]".into()))
        .bind(&hint)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let row: DraftIngestTokenRow =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} WHERE token_id = ?"))
                .bind(&token_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        let summary = row.into_summary()?;
        tx.commit().await.map_err(db_err)?;

        Ok(CreateDraftIngestTokenResponse {
            token: summary,
            plaintext_token: plaintext,
        })
    }

    pub async fn verify_draft_ingest_token(
        &self,
        plaintext: &str,
    ) -> TaskFlowResult<Option<DraftIngestTokenSummary>> {
        let trimmed = plaintext.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let hash = sha256_hex(trimmed.as_bytes());
        let row: Option<DraftIngestTokenRow> = sqlx::query_as(&format!(
            "{INGEST_TOKEN_SELECT} WHERE token_hash = ? AND enabled = 1 LIMIT 1"
        ))
        .bind(&hash)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        let Some(r) = row else {
            return Ok(None);
        };
        let mut summary = r.into_summary()?;
        let now = now_utc_str();
        match sqlx::query("UPDATE draft_ingest_tokens SET last_used_at = ? WHERE token_id = ?")
            .bind(&now)
            .bind(&summary.token_id)
            .execute(&self.pool)
            .await
        {
            Ok(_) => summary.last_used_at = Some(now),
            Err(e) => {
                tracing::warn!(token_id = %summary.token_id, error = %e, "update ingest token last_used_at failed")
            }
        }
        Ok(Some(summary))
    }

    pub async fn patch_draft_ingest_token(
        &self,
        token_id: &str,
        req: PatchDraftIngestTokenRequest,
    ) -> TaskFlowResult<DraftIngestTokenSummary> {
        let mut tx = self.begin_write().await?;
        let row: Option<DraftIngestTokenRow> =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} WHERE token_id = ?"))
                .bind(token_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let cur = row
            .ok_or_else(|| TaskFlowError::NotFound(format!("ingest token '{token_id}' not found")))?
            .into_summary()?;

        let name = match req.name {
            Some(n) => {
                let t = n.trim().to_string();
                if t.is_empty() || t.chars().count() > 100 {
                    return Err(TaskFlowError::InvalidRequest(
                        "ingest token name must be 1..=100 characters".into(),
                    ));
                }
                t
            }
            None => cur.name,
        };
        let enabled = req.enabled.unwrap_or(cur.enabled);
        let default_source = req.default_source.unwrap_or(cur.default_source);
        let default_domain = if req.clear_default_domain.unwrap_or(false) {
            None
        } else {
            req.default_domain.or(cur.default_domain)
        };
        let default_kind = if req.clear_default_kind.unwrap_or(false) {
            None
        } else {
            req.default_kind.or(cur.default_kind)
        };
        let mut default_tags = req
            .default_tags
            .map(normalize_string_list)
            .unwrap_or(cur.default_tags);
        if default_tags.len() > MAX_DRAFT_TAGS_COUNT {
            default_tags.truncate(MAX_DRAFT_TAGS_COUNT);
        }
        let hint = match req.default_workspace_hint {
            Some(s) => normalize_opt_str(Some(s)),
            None => cur.default_workspace_hint,
        };

        let res = sqlx::query(
            r#"
            UPDATE draft_ingest_tokens
            SET name = ?, enabled = ?, default_source = ?, default_domain = ?,
                default_kind = ?, default_tags_json = ?, default_workspace_hint = ?
            WHERE token_id = ?
            "#,
        )
        .bind(&name)
        .bind(if enabled { 1 } else { 0 })
        .bind(default_source.as_str())
        .bind(default_domain.map(|d| d.as_str().to_string()))
        .bind(default_kind.map(|k| k.as_str().to_string()))
        .bind(serde_json::to_string(&default_tags).unwrap_or_else(|_| "[]".into()))
        .bind(&hint)
        .bind(token_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "ingest token '{token_id}' not found"
            )));
        }

        let updated: DraftIngestTokenRow =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} WHERE token_id = ?"))
                .bind(token_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| {
                    TaskFlowError::NotFound(format!("ingest token '{token_id}' not found"))
                })?;
        let summary = updated.into_summary()?;
        tx.commit().await.map_err(db_err)?;
        Ok(summary)
    }

    pub async fn rotate_draft_ingest_token(
        &self,
        token_id: &str,
    ) -> TaskFlowResult<CreateDraftIngestTokenResponse> {
        let (plaintext, hash, masked) = generate_ingest_token_material()?;
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            "UPDATE draft_ingest_tokens SET token_hash = ?, masked_prefix = ? WHERE token_id = ?",
        )
        .bind(&hash)
        .bind(&masked)
        .bind(token_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "ingest token '{token_id}' not found"
            )));
        }
        let updated: DraftIngestTokenRow =
            sqlx::query_as(&format!("{INGEST_TOKEN_SELECT} WHERE token_id = ?"))
                .bind(token_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .ok_or_else(|| {
                    TaskFlowError::NotFound(format!("ingest token '{token_id}' not found"))
                })?;
        let summary = updated.into_summary()?;
        tx.commit().await.map_err(db_err)?;
        Ok(CreateDraftIngestTokenResponse {
            token: summary,
            plaintext_token: plaintext,
        })
    }

    pub async fn delete_draft_ingest_token(&self, token_id: &str) -> TaskFlowResult<()> {
        let res = sqlx::query("DELETE FROM draft_ingest_tokens WHERE token_id = ?")
            .bind(token_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "ingest token '{token_id}' not found"
            )));
        }
        Ok(())
    }
}
