use crate::repo::{TaskFlowRepo, db_err, now_utc_str};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use sqlx::{Column, FromRow, Row, Sqlite, Transaction, TypeInfo, ValueRef};
use std::collections::{BTreeMap, HashMap, HashSet};
use taskflow_proto::{
    CredentialKind, CredentialSecretPayload, ExportGitRefs, GitRepoSource, MigratedOutMeta,
    PortabilityDepAction, PortabilityDependencyItem, PortabilityDependencyKind,
    PortabilityPendingCredential, PortabilitySnapshotCounts, ProcessDataStoreConfig, TaskFlowError,
    TaskFlowResult, Workspace, WorkspaceAutoReviewOverride, WorkspaceDependencyManifest,
    WorkspaceImportApplyRequest, WorkspaceImportDependencyMapping, WorkspaceImportIdStrategy,
    WorkspacePortabilityAudit, WorkspaceStatus, parse_credential_ref_id,
    sanitize_git_url_for_display,
};
use uuid::Uuid;

const STALE_APPLYING_STAGING_HOURS: i64 = 2;

pub const PORTABILITY_MISSING_CRED_ERROR: &str =
    "导入后缺少必填凭据绑定，请先在工作区设置中重新绑定凭据后再启动";

pub type RowMap = BTreeMap<String, Value>;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PortabilityContextExportDraft {
    #[serde(default)]
    pub export_globs_json: String,
    #[serde(default)]
    pub exclude_globs_json: String,
    #[serde(default)]
    pub include_delivery_summary: i64,
    #[serde(default = "default_summary_max_entries")]
    pub summary_max_entries: i64,
}

fn default_summary_max_entries() -> i64 {
    5
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkspacePortabilitySnapshot {
    #[serde(default)]
    pub workspace: RowMap,
    #[serde(default)]
    pub work_tasks: Vec<RowMap>,
    #[serde(default)]
    pub task_items: Vec<RowMap>,
    #[serde(default)]
    pub authoritative_workspace_states: Vec<RowMap>,
    #[serde(default)]
    pub workspace_queued_turns: Vec<RowMap>,
    #[serde(default)]
    pub workspace_review_cycles: Vec<RowMap>,
    #[serde(default)]
    pub workspace_managed_subsessions: Vec<RowMap>,
    #[serde(default)]
    pub draft_entries: Vec<RowMap>,
    #[serde(default)]
    pub draft_attachments: Vec<RowMap>,
    #[serde(default)]
    pub workspace_todos: Vec<RowMap>,
    #[serde(default)]
    pub context_export_draft: Option<PortabilityContextExportDraft>,
}

impl WorkspacePortabilitySnapshot {
    pub fn counts(&self) -> PortabilitySnapshotCounts {
        PortabilitySnapshotCounts {
            tasks: self.work_tasks.len() as u64,
            items: self.task_items.len() as u64,
            authoritative_states: self.authoritative_workspace_states.len() as u64,
            queued_turns: self.workspace_queued_turns.len() as u64,
            review_cycles: self.workspace_review_cycles.len() as u64,
            subsessions: self.workspace_managed_subsessions.len() as u64,
            drafts: self.draft_entries.len() as u64,
            draft_attachments: self.draft_attachments.len() as u64,
            open_todos: self.workspace_todos.len() as u64,
        }
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct PortabilityImportStagingRow {
    pub staging_id: String,
    pub status: String,
    pub staging_dir_rel: String,
    pub bundle_sha256: String,
    pub origin_workspace_id: String,
    pub export_mode: String,
    pub manifest_json: String,
    pub dependency_manifest_json: String,
    pub expires_at: String,
    pub created_at: String,
    pub applied_workspace_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AttachmentCopyPlan {
    pub old_draft_id: String,
    pub new_draft_id: String,
    pub old_storage_rel_path: String,
    pub new_storage_rel_path: String,
}

#[derive(Debug, Clone)]
pub struct PortabilityImportPlan {
    pub target_ws_id: String,
    pub is_builtin_git: bool,
    pub id_remap: BTreeMap<String, String>,
    pub task_map: HashMap<String, String>,
    pub item_map: HashMap<String, String>,
    pub state_map: HashMap<String, String>,
    pub draft_map: HashMap<String, String>,
    pub att_plans: Vec<AttachmentCopyPlan>,
}

fn sqlite_row_to_map(row: &sqlx::sqlite::SqliteRow) -> TaskFlowResult<RowMap> {
    let mut map = RowMap::new();
    for (idx, col) in row.columns().iter().enumerate() {
        let name = col.name().to_string();
        let raw = row.try_get_raw(idx).map_err(db_err)?;
        if raw.is_null() {
            map.insert(name, Value::Null);
            continue;
        }
        let type_name = col.type_info().name().to_ascii_uppercase();
        let val = if type_name.contains("INT") {
            if let Ok(v) = row.try_get::<i64, _>(idx) {
                Value::from(v)
            } else if let Ok(v) = row.try_get::<String, _>(idx) {
                Value::String(v)
            } else {
                Value::Null
            }
        } else if type_name.contains("REAL")
            || type_name.contains("FLOA")
            || type_name.contains("DOUB")
        {
            if let Ok(v) = row.try_get::<f64, _>(idx) {
                serde_json::Number::from_f64(v)
                    .map(Value::Number)
                    .unwrap_or(Value::Null)
            } else if let Ok(v) = row.try_get::<i64, _>(idx) {
                Value::from(v)
            } else {
                Value::Null
            }
        } else if let Ok(v) = row.try_get::<String, _>(idx) {
            Value::String(v)
        } else if let Ok(v) = row.try_get::<i64, _>(idx) {
            Value::from(v)
        } else if let Ok(v) = row.try_get::<f64, _>(idx) {
            serde_json::Number::from_f64(v)
                .map(Value::Number)
                .unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        map.insert(name, val);
    }
    Ok(map)
}

async fn table_columns_tx(
    tx: &mut Transaction<'_, Sqlite>,
    table: &str,
) -> TaskFlowResult<HashSet<String>> {
    let pragma = format!("PRAGMA table_info({table})");
    let rows = sqlx::query(&pragma)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
    let mut set = HashSet::new();
    for r in rows {
        if let Ok(name) = r.try_get::<String, _>("name") {
            set.insert(name);
        }
    }
    Ok(set)
}

async fn insert_row_map_tx(
    tx: &mut Transaction<'_, Sqlite>,
    table: &str,
    allowed_cols: &HashSet<String>,
    row: &RowMap,
) -> TaskFlowResult<()> {
    let mut cols: Vec<&str> = Vec::new();
    let mut vals: Vec<&Value> = Vec::new();
    for (k, v) in row {
        if allowed_cols.contains(k.as_str()) {
            cols.push(k.as_str());
            vals.push(v);
        }
    }
    if cols.is_empty() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "cannot insert empty row into {table}"
        )));
    }
    let placeholders = vec!["?"; cols.len()].join(", ");
    let sql = format!(
        "INSERT INTO {table} ({}) VALUES ({placeholders})",
        cols.join(", ")
    );
    let mut q = sqlx::query(&sql);
    for v in vals {
        match v {
            Value::Null => q = q.bind(Option::<String>::None),
            Value::Bool(b) => q = q.bind(if *b { 1i64 } else { 0i64 }),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    q = q.bind(i);
                } else if let Some(u) = n.as_u64() {
                    q = q.bind(u as i64);
                } else if let Some(f) = n.as_f64() {
                    q = q.bind(f);
                } else {
                    q = q.bind(n.to_string());
                }
            }
            Value::String(s) => q = q.bind(s.as_str()),
            Value::Array(_) | Value::Object(_) => {
                q = q.bind(serde_json::to_string(v).unwrap_or_default());
            }
        }
    }
    q.execute(&mut **tx).await.map_err(db_err)?;
    Ok(())
}

fn row_str<'a>(row: &'a RowMap, key: &str) -> Option<&'a str> {
    row.get(key).and_then(Value::as_str)
}

fn set_row_opt_str(row: &mut RowMap, key: &str, val: Option<String>) {
    match val {
        Some(s) => {
            row.insert(key.to_string(), Value::String(s));
        }
        None => {
            row.insert(key.to_string(), Value::Null);
        }
    }
}

fn is_safe_workspace_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 32
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub fn prune_resolved_pending_creds(
    pending: &[PortabilityPendingCredential],
    git_source: &GitRepoSource,
    pds: Option<&ProcessDataStoreConfig>,
) -> Vec<PortabilityPendingCredential> {
    if pending.is_empty() {
        return Vec::new();
    }
    pending
        .iter()
        .filter(|entry| {
            let site = entry.usage_site.as_str();
            if site == "git_source.credential_ref" {
                matches!(
                    git_source,
                    GitRepoSource::External {
                        credential_ref: None,
                        ..
                    }
                ) || matches!(
                    git_source,
                    GitRepoSource::External {
                        credential_ref: Some(r),
                        ..
                    } if r.trim().is_empty()
                )
            } else if site == "process_data_store.credential_ref" {
                pds.is_some_and(|c| {
                    c.enabled
                        && c.credential_ref
                            .as_deref()
                            .map(str::trim)
                            .unwrap_or("")
                            .is_empty()
                })
            } else if let Some(rest) = site.strip_prefix("pds.repos[")
                && let Some(repo_id) = rest.strip_suffix("].credential_ref")
            {
                pds.is_some_and(|c| {
                    c.enabled
                        && c.repos
                            .iter()
                            .find(|r| r.repo_id.eq_ignore_ascii_case(repo_id))
                            .is_some_and(|r| {
                                r.credential_ref
                                    .as_deref()
                                    .map(str::trim)
                                    .unwrap_or("")
                                    .is_empty()
                                    && c.credential_ref
                                        .as_deref()
                                        .map(str::trim)
                                        .unwrap_or("")
                                        .is_empty()
                            })
                })
            } else {
                true
            }
        })
        .cloned()
        .collect()
}

fn short_hex(len: usize) -> String {
    let s = Uuid::new_v4().simple().to_string().to_ascii_uppercase();
    s[..len.min(s.len())].to_string()
}

const STRUCTURED_JSON_SKIP_KEYS: &[&str] = &[
    "kind",
    "base_ref",
    "credential_ref",
    "repo_id",
    "mount_path",
    "role",
    "sync_policy",
    "layout_mode",
    "work_branch",
    "mode",
    "policy",
    "review_llm_endpoint_resource_id",
    "auto_review_mode",
    "auto_remediate_mode",
];

fn is_structural_skip_column(col: &str) -> bool {
    if col.ends_with("_id")
        || col.ends_with("_at")
        || col.ends_with("_sha")
        || col.ends_with("_sha256")
        || col.ends_with("_digest")
    {
        return true;
    }
    matches!(
        col,
        "sha256"
            | "storage_rel_path"
            | "file_name"
            | "mime_type"
            | "work_dir"
            | "status"
            | "priority"
            | "kind"
            | "category"
            | "mode"
            | "driver_mode"
            | "session_mode"
            | "session_key"
            | "git_branch"
            | "data_repo_branch"
            | "commit_reason"
            | "committed_by_node"
            | "owner_group"
            | "created_by"
            | "default_acp_profile"
            | "default_acp_model"
            | "default_acp_thought_level"
            | "agent_profile"
            | "model"
            | "thought_level"
            | "instance_token"
            | "external_ref"
            | "source_kind"
            | "visibility"
            | "dedup_key"
            | "finding_fingerprint"
            | "verdict"
            | "review_mode"
            | "remediate_mode"
            | "trigger_kind"
            | "acp_llm_extra_endpoint_resource_ids_json"
    )
}

fn scrub_plain_string(s: &mut String, secrets: &[String], hits: &mut u64) {
    if s.is_empty() || secrets.is_empty() {
        return;
    }
    let mut next = s.clone();
    for sec in secrets {
        if sec.chars().count() >= 4 && next.contains(sec.as_str()) {
            let count = next.matches(sec.as_str()).count() as u64;
            next = next.replace(sec.as_str(), "[REDACTED]");
            *hits = hits.saturating_add(count);
        }
    }
    if next != *s {
        *s = next;
    }
}

fn scrub_json_strings_deep(
    val: &mut Value,
    parent_key: Option<&str>,
    skip_keys: &[&str],
    secrets: &[String],
    hits: &mut u64,
) {
    if let Some(k) = parent_key
        && skip_keys.contains(&k)
    {
        return;
    }
    match val {
        Value::String(s) => {
            if s.is_empty() {
                return;
            }
            if matches!(parent_key, Some("git_repo_url" | "repo_url" | "remote_url")) {
                let sanitized = sanitize_git_url_for_display(s);
                if sanitized != *s {
                    *s = sanitized;
                    *hits = hits.saturating_add(1);
                }
            }
            scrub_plain_string(s, secrets, hits);
        }
        Value::Array(arr) => {
            for item in arr {
                scrub_json_strings_deep(item, parent_key, skip_keys, secrets, hits);
            }
        }
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                scrub_json_strings_deep(v, Some(k.as_str()), skip_keys, secrets, hits);
            }
        }
        _ => {}
    }
}

fn strip_url_userinfo_in_workspace_row(ws_row: &mut RowMap, hits: &mut u64) {
    if let Some(raw_gs) = row_str(ws_row, "git_source_json").map(str::to_string)
        && let Ok(mut gs) = serde_json::from_str::<GitRepoSource>(&raw_gs)
    {
        let mut changed = false;
        if let GitRepoSource::External {
            ref mut repo_url, ..
        } = gs
        {
            let clean = sanitize_git_url_for_display(repo_url);
            if clean != *repo_url {
                *repo_url = clean;
                *hits = hits.saturating_add(1);
                changed = true;
            }
        }
        if changed && let Ok(updated) = serde_json::to_string(&gs) {
            set_row_opt_str(ws_row, "git_source_json", Some(updated));
        }
    }
    if let Some(raw_pds) = row_str(ws_row, "process_data_store_json").map(str::to_string)
        && let Ok(mut pds) = serde_json::from_str::<ProcessDataStoreConfig>(&raw_pds)
    {
        let mut changed = false;
        let clean_root = sanitize_git_url_for_display(&pds.git_repo_url);
        if clean_root != pds.git_repo_url {
            pds.git_repo_url = clean_root;
            *hits = hits.saturating_add(1);
            changed = true;
        }
        for rc in &mut pds.repos {
            let clean_r = sanitize_git_url_for_display(&rc.git_repo_url);
            if clean_r != rc.git_repo_url {
                rc.git_repo_url = clean_r;
                *hits = hits.saturating_add(1);
                changed = true;
            }
        }
        if changed && let Ok(updated) = serde_json::to_string(&pds) {
            set_row_opt_str(ws_row, "process_data_store_json", Some(updated));
        }
    }
}

pub fn scrub_row_map_secrets(row: &mut RowMap, secrets: &[String], hits: &mut u64) {
    for (col, val) in row.iter_mut() {
        if is_structural_skip_column(col) {
            continue;
        }
        let skip_keys: &[&str] = if matches!(
            col.as_str(),
            "git_source_json"
                | "process_data_store_json"
                | "retention_policy_json"
                | "default_input_timeout_json"
                | "auto_review_override_json"
        ) {
            STRUCTURED_JSON_SKIP_KEYS
        } else {
            &[]
        };
        if col.ends_with("_json") {
            if let Value::String(raw) = val {
                if raw.trim().is_empty() {
                    continue;
                }
                if let Ok(mut parsed) = serde_json::from_str::<Value>(raw) {
                    let before = *hits;
                    scrub_json_strings_deep(&mut parsed, None, skip_keys, secrets, hits);
                    if *hits > before
                        && let Ok(updated) = serde_json::to_string(&parsed)
                    {
                        *raw = updated;
                    }
                }
            }
            continue;
        }
        scrub_json_strings_deep(val, Some(col.as_str()), &[], secrets, hits);
    }
}

fn scrub_dep_manifest_labels(
    dep_manifest: &mut WorkspaceDependencyManifest,
    secrets: &[String],
    hits: &mut u64,
) {
    if let Some(ref mut note) = dep_manifest.source_exports_downstream_note {
        scrub_plain_string(note, secrets, hits);
    }
    for item in &mut dep_manifest.items {
        scrub_plain_string(&mut item.source_label, secrets, hits);
        if let Some(Value::Object(meta)) = item.binding_meta.as_mut() {
            for key in ["read_only_note", "read_only_notice"] {
                if let Some(Value::String(s)) = meta.get_mut(key) {
                    scrub_plain_string(s, secrets, hits);
                }
            }
            if let Some(Value::Array(arr)) = meta.get_mut("resource_bindings") {
                for entry in arr {
                    if let Some(Value::String(s)) = entry.get_mut("read_only_note") {
                        scrub_plain_string(s, secrets, hits);
                    }
                }
            }
        }
    }
}

pub fn scrub_snapshot_secrets(
    snapshot: &mut WorkspacePortabilitySnapshot,
    dep_manifest: &mut WorkspaceDependencyManifest,
    secrets: &[String],
) -> u64 {
    let mut hits = 0u64;
    // Always strip URL userinfo/passwords even when no vault secrets are configured.
    strip_url_userinfo_in_workspace_row(&mut snapshot.workspace, &mut hits);
    if secrets.is_empty() {
        return hits;
    }
    scrub_row_map_secrets(&mut snapshot.workspace, secrets, &mut hits);
    for r in &mut snapshot.work_tasks {
        scrub_row_map_secrets(r, secrets, &mut hits);
    }
    for r in &mut snapshot.task_items {
        scrub_row_map_secrets(r, secrets, &mut hits);
    }
    for r in &mut snapshot.authoritative_workspace_states {
        scrub_row_map_secrets(r, secrets, &mut hits);
    }
    for r in &mut snapshot.workspace_queued_turns {
        scrub_row_map_secrets(r, secrets, &mut hits);
    }
    for r in &mut snapshot.workspace_review_cycles {
        scrub_row_map_secrets(r, secrets, &mut hits);
    }
    for r in &mut snapshot.workspace_managed_subsessions {
        scrub_row_map_secrets(r, secrets, &mut hits);
    }
    for r in &mut snapshot.draft_entries {
        scrub_row_map_secrets(r, secrets, &mut hits);
    }
    for r in &mut snapshot.draft_attachments {
        scrub_row_map_secrets(r, secrets, &mut hits);
    }
    for r in &mut snapshot.workspace_todos {
        scrub_row_map_secrets(r, secrets, &mut hits);
    }
    scrub_dep_manifest_labels(dep_manifest, secrets, &mut hits);
    hits
}

fn decode_opt_json_strict<T: DeserializeOwned>(
    ws_row: &RowMap,
    key: &str,
) -> TaskFlowResult<Option<T>> {
    match ws_row.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            if s.trim().is_empty() {
                return Ok(None);
            }
            serde_json::from_str::<T>(s)
                .map(Some)
                .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid snapshot {key}: {e}")))
        }
        Some(other) => serde_json::from_value::<T>(other.clone())
            .map(Some)
            .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid snapshot {key}: {e}"))),
    }
}

fn decode_git_source_strict(ws_row: &RowMap) -> TaskFlowResult<GitRepoSource> {
    Ok(decode_opt_json_strict::<GitRepoSource>(ws_row, "git_source_json")?.unwrap_or_default())
}

fn cred_dep_key_and_ref_id(raw_ref: &str, usage_site: &str) -> (String, String) {
    if let Some(cid) = parse_credential_ref_id(raw_ref) {
        (format!("cred:{cid}"), cid.to_string())
    } else {
        (format!("cred:inline:{usage_site}"), String::new())
    }
}

fn merge_auth_dep_item(
    items: &mut Vec<PortabilityDependencyItem>,
    dep_key: String,
    kind: PortabilityDependencyKind,
    source_ref_id: String,
    source_label: String,
    usage_site: String,
    required_for_activation: bool,
) {
    if let Some(existing) = items.iter_mut().find(|d| d.dep_key == dep_key) {
        existing.kind = Some(kind);
        if existing.source_ref_id.is_empty() && !source_ref_id.is_empty() {
            existing.source_ref_id = source_ref_id;
        }
        if existing.source_label.is_empty() && !source_label.is_empty() {
            existing.source_label = source_label;
        }
        if !existing.usage_sites.iter().any(|u| u == &usage_site) {
            existing.usage_sites.push(usage_site);
        }
        existing.required_for_activation |= required_for_activation;
    } else {
        items.push(PortabilityDependencyItem {
            dep_key,
            kind: Some(kind),
            source_ref_id,
            source_slug: None,
            source_label,
            usage_sites: vec![usage_site],
            required_for_activation,
            pinned_version: None,
            binding_meta: None,
        });
    }
}

/// Authoritatively extracts all external credential & shared-resource references directly from
/// `workspace_snapshot.json` and merges them into `dep_manifest` so a crafted/truncated
/// `dependency_manifest.json` can never hide references during inspect or apply (F-02).
pub fn reconcile_authoritative_dependencies_from_snapshot(
    snapshot: &WorkspacePortabilitySnapshot,
    dep_manifest: &WorkspaceDependencyManifest,
) -> TaskFlowResult<WorkspaceDependencyManifest> {
    let mut merged = dep_manifest.clone();
    let git_source = decode_git_source_strict(&snapshot.workspace)?;
    let pds_opt: Option<ProcessDataStoreConfig> =
        decode_opt_json_strict(&snapshot.workspace, "process_data_store_json")?;
    let auto_review_ov: Option<WorkspaceAutoReviewOverride> =
        decode_opt_json_strict(&snapshot.workspace, "auto_review_override_json")?;
    let acp_llm_ep: Option<String> = row_str(&snapshot.workspace, "acp_llm_endpoint_resource_id")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let acp_llm_extra: Vec<String> = decode_opt_json_strict::<Vec<String>>(
        &snapshot.workspace,
        "acp_llm_extra_endpoint_resource_ids_json",
    )?
    .unwrap_or_default();

    if let GitRepoSource::External {
        credential_ref: Some(ref raw_ref),
        ..
    } = git_source
        && !raw_ref.trim().is_empty()
    {
        let site = "git_source.credential_ref".to_string();
        let (dep_key, src_id) = cred_dep_key_and_ref_id(raw_ref, &site);
        let label = if src_id.is_empty() {
            "inline credential reference".to_string()
        } else {
            src_id.clone()
        };
        merge_auth_dep_item(
            &mut merged.items,
            dep_key,
            PortabilityDependencyKind::Credential,
            src_id,
            label,
            site,
            true,
        );
    }

    if let Some(ref pds) = pds_opt {
        let req = pds.enabled;
        if let Some(ref raw_ref) = pds.credential_ref
            && !raw_ref.trim().is_empty()
        {
            let site = "process_data_store.credential_ref".to_string();
            let (dep_key, src_id) = cred_dep_key_and_ref_id(raw_ref, &site);
            let label = if src_id.is_empty() {
                "inline credential reference".to_string()
            } else {
                src_id.clone()
            };
            merge_auth_dep_item(
                &mut merged.items,
                dep_key,
                PortabilityDependencyKind::Credential,
                src_id,
                label,
                site,
                req,
            );
        }
        for repo_cfg in &pds.repos {
            if let Some(ref raw_ref) = repo_cfg.credential_ref
                && !raw_ref.trim().is_empty()
            {
                let site = format!("pds.repos[{}].credential_ref", repo_cfg.repo_id);
                let (dep_key, src_id) = cred_dep_key_and_ref_id(raw_ref, &site);
                let label = if src_id.is_empty() {
                    "inline credential reference".to_string()
                } else {
                    src_id.clone()
                };
                merge_auth_dep_item(
                    &mut merged.items,
                    dep_key,
                    PortabilityDependencyKind::Credential,
                    src_id,
                    label,
                    site,
                    req,
                );
            }
        }
    }

    if let Some(ref ep_id) = acp_llm_ep {
        merge_auth_dep_item(
            &mut merged.items,
            format!("res:{ep_id}"),
            PortabilityDependencyKind::SharedResource,
            ep_id.clone(),
            ep_id.clone(),
            "acp_llm_endpoint_resource_id".to_string(),
            false,
        );
    }
    for (i, ep_id) in acp_llm_extra.iter().enumerate() {
        let clean = ep_id.trim();
        if clean.is_empty() {
            continue;
        }
        merge_auth_dep_item(
            &mut merged.items,
            format!("res:{clean}"),
            PortabilityDependencyKind::SharedResource,
            clean.to_string(),
            clean.to_string(),
            format!("acp_llm_extra_endpoint_resource_ids[{i}]"),
            false,
        );
    }
    if let Some(rev_ep) = auto_review_ov
        .as_ref()
        .and_then(|o| o.review_llm_endpoint_resource_id.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        merge_auth_dep_item(
            &mut merged.items,
            format!("res:{rev_ep}"),
            PortabilityDependencyKind::SharedResource,
            rev_ep.to_string(),
            rev_ep.to_string(),
            "auto_review_override.review_llm_endpoint_resource_id".to_string(),
            false,
        );
    }

    Ok(merged)
}

impl TaskFlowRepo {
    pub async fn export_workspace_portability_data(
        &self,
        ws_id: &str,
    ) -> TaskFlowResult<(
        WorkspacePortabilitySnapshot,
        WorkspaceDependencyManifest,
        Vec<String>,
        u64,
    )> {
        let ws_raw = sqlx::query("SELECT * FROM workspaces WHERE workspace_id = ?")
            .bind(ws_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?
            .ok_or_else(|| TaskFlowError::NotFound(format!("workspace '{ws_id}' not found")))?;
        let mut ws_row = sqlite_row_to_map(&ws_raw)?;
        let ws_typed = self.get_workspace(ws_id).await?;

        // Clean transient runtime state on the exported snapshot workspace row
        set_row_opt_str(&mut ws_row, "status", Some("UNBOUND".to_string()));
        set_row_opt_str(&mut ws_row, "assigned_node_id", None);
        ws_row.insert("current_epoch".into(), Value::from(0i64));
        set_row_opt_str(&mut ws_row, "instance_token", None);
        set_row_opt_str(&mut ws_row, "active_data_dir", None);
        ws_row.insert("data_repo_dirty_count".into(), Value::from(0i64));
        ws_row.insert("data_disk_used_mb".into(), Value::from(0i64));
        set_row_opt_str(&mut ws_row, "data_repos_state_json", None);
        set_row_opt_str(&mut ws_row, "node_synced_commit_sha", None);
        set_row_opt_str(&mut ws_row, "node_synced_resource_digest", None);
        set_row_opt_str(&mut ws_row, "node_synced_shared_context_digest", None);
        ws_row.insert("node_synced_governance_revision".into(), Value::from(0i64));
        ws_row.insert("governance_policy_revision".into(), Value::from(0i64));
        set_row_opt_str(&mut ws_row, "resource_bundle_digest", None);
        set_row_opt_str(&mut ws_row, "shared_context_digest", None);
        set_row_opt_str(
            &mut ws_row,
            "latest_manual_guard_runs_json",
            Some("[]".into()),
        );
        set_row_opt_str(&mut ws_row, "latest_manual_guard_runs_at", None);
        set_row_opt_str(&mut ws_row, "last_harvest_audit_json", None);
        set_row_opt_str(&mut ws_row, "last_harvest_audited_at", None);
        set_row_opt_str(&mut ws_row, "pending_interaction_json", None);
        set_row_opt_str(&mut ws_row, "migrated_out_meta_json", None);
        set_row_opt_str(&mut ws_row, "portability_pending_creds_json", None);
        // Explicitly exclude v2.20 (0039) diagnostic snapshot cache
        ws_row.remove("last_diagnostic_snapshot_json");
        ws_row.insert("runtime_seq".into(), Value::from(0i64));
        ws_row.insert("version".into(), Value::from(1i64));

        // Load L2 child tables (explicitly excluding 0036 context_refresh_jobs and 0039 turn telemetry)
        let fetch_table = |sql: &'static str| async move {
            let rows = sqlx::query(sql)
                .bind(ws_id)
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?;
            rows.iter()
                .map(sqlite_row_to_map)
                .collect::<TaskFlowResult<Vec<_>>>()
        };
        let work_tasks = fetch_table(
            "SELECT * FROM work_tasks WHERE workspace_id = ? ORDER BY seq_order ASC, created_at ASC",
        )
        .await?;
        let mut task_items = fetch_table(
            "SELECT * FROM task_items WHERE workspace_id = ? ORDER BY step_index ASC, item_id ASC",
        )
        .await?;
        for item in &mut task_items {
            if matches!(
                row_str(item, "status"),
                Some("RUNNING" | "EXECUTING" | "ACTIVE")
            ) {
                set_row_opt_str(item, "status", Some("PENDING".to_string()));
            }
        }
        let authoritative_workspace_states = fetch_table(
            "SELECT * FROM authoritative_workspace_states WHERE workspace_id = ? ORDER BY epoch ASC, context_revision ASC, committed_at ASC",
        )
        .await?;
        let workspace_queued_turns = fetch_table(
            "SELECT * FROM workspace_queued_turns WHERE workspace_id = ? AND status = 'QUEUED' ORDER BY sort_order ASC, created_at ASC",
        )
        .await?;
        let mut workspace_review_cycles = fetch_table(
            "SELECT * FROM workspace_review_cycles WHERE workspace_id = ? ORDER BY created_at ASC",
        )
        .await?;
        for cy in &mut workspace_review_cycles {
            if matches!(
                row_str(cy, "status"),
                Some(
                    "REVIEWING"
                        | "REMEDIATING"
                        | "REVERIFYING"
                        | "PENDING_REVIEW"
                        | "PENDING_REMEDIATE"
                )
            ) {
                set_row_opt_str(cy, "status", Some("AWAITING_HUMAN".to_string()));
                if row_str(cy, "escalation_reason")
                    .map(str::trim)
                    .unwrap_or("")
                    .is_empty()
                {
                    set_row_opt_str(
                        cy,
                        "escalation_reason",
                        Some("跨集群迁移收敛自进行中评审周期，请人工复核后决定继续或关闭".into()),
                    );
                }
            }
        }
        let workspace_managed_subsessions = fetch_table(
            "SELECT * FROM workspace_managed_subsessions WHERE workspace_id = ? ORDER BY created_at ASC",
        )
        .await?;

        // Drafts linked to this workspace (matched or dispatched); NEVER auto-complete DISPATCHED/AWAITING_REVIEW
        let draft_rows = sqlx::query(
            "SELECT * FROM draft_entries WHERE matched_workspace_id = ? OR dispatched_workspace_id = ? ORDER BY created_at ASC",
        )
        .bind(ws_id)
        .bind(ws_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let draft_entries: Vec<RowMap> = draft_rows
            .iter()
            .map(sqlite_row_to_map)
            .collect::<TaskFlowResult<Vec<_>>>()?;

        let mut draft_attachments = Vec::new();
        for d in &draft_entries {
            if let Some(did) = row_str(d, "draft_id") {
                let att_rows = sqlx::query(
                    "SELECT * FROM draft_attachments WHERE draft_id = ? ORDER BY created_at ASC",
                )
                .bind(did)
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?;
                for ar in &att_rows {
                    draft_attachments.push(sqlite_row_to_map(ar)?);
                }
            }
        }

        // 0032: Migrate ONLY OPEN non-SELF_INSPECTION soft todos
        let workspace_todos = fetch_table(
            "SELECT * FROM workspace_todos WHERE workspace_id = ? AND status = 'OPEN' AND created_by != 'SELF_INSPECTION' ORDER BY created_at ASC",
        )
        .await?;

        // 0031/0037/0038: Optional context export config draft (always imported disabled)
        let export_row_opt =
            sqlx::query("SELECT * FROM workspace_context_exports WHERE workspace_id = ?")
                .bind(ws_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        let mut export_enabled = false;
        let context_export_draft = if let Some(er) = export_row_opt {
            let em = sqlite_row_to_map(&er)?;
            export_enabled = em.get("enabled").and_then(Value::as_i64).unwrap_or(0) != 0;
            Some(PortabilityContextExportDraft {
                export_globs_json: row_str(&em, "export_globs_json")
                    .unwrap_or("[]")
                    .to_string(),
                exclude_globs_json: row_str(&em, "exclude_globs_json")
                    .unwrap_or("[]")
                    .to_string(),
                include_delivery_summary: em
                    .get("include_delivery_summary")
                    .and_then(Value::as_i64)
                    .unwrap_or(0),
                summary_max_entries: em
                    .get("summary_max_entries")
                    .and_then(Value::as_i64)
                    .unwrap_or(5),
            })
        } else {
            None
        };

        // Count v2.13 downstream consumers subscribing to this workspace's export
        let (downstream_consumers_count,): (i64,) = sqlx::query_as(
            "SELECT COUNT(1) FROM workspace_shared_context_bindings WHERE source_kind = 'WORKSPACE_EXPORT' AND source_ref_id = ?",
        )
        .bind(ws_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;

        // Build 5-family L4 dependency manifest (NO definitions, NO plaintext secrets)
        let mut dep_items: Vec<PortabilityDependencyItem> = Vec::new();
        let mut cred_by_id: HashMap<String, usize> = HashMap::new();
        let mut res_by_id: HashMap<String, usize> = HashMap::new();
        let mut secret_values: Vec<String> = Vec::new();

        let add_cred_dep = |cred_ref: &str,
                            usage_site: &str,
                            required_for_activation: bool,
                            dep_items: &mut Vec<PortabilityDependencyItem>,
                            cred_by_id: &mut HashMap<String, usize>| {
            if let Some(cid) = parse_credential_ref_id(cred_ref) {
                let dep_key = format!("cred:{cid}");
                if let Some(&idx) = cred_by_id.get(cid) {
                    if !dep_items[idx].usage_sites.iter().any(|u| u == usage_site) {
                        dep_items[idx].usage_sites.push(usage_site.to_string());
                    }
                    dep_items[idx].required_for_activation |= required_for_activation;
                } else {
                    cred_by_id.insert(cid.to_string(), dep_items.len());
                    dep_items.push(PortabilityDependencyItem {
                        dep_key,
                        kind: Some(PortabilityDependencyKind::Credential),
                        source_ref_id: cid.to_string(),
                        source_slug: None,
                        source_label: cid.to_string(),
                        usage_sites: vec![usage_site.to_string()],
                        required_for_activation,
                        pinned_version: None,
                        binding_meta: None,
                    });
                }
            }
        };

        if let GitRepoSource::External {
            credential_ref: Some(ref r),
            ..
        } = ws_typed.git_source
        {
            add_cred_dep(
                r,
                "git_source.credential_ref",
                true,
                &mut dep_items,
                &mut cred_by_id,
            );
        }
        if let Some(ref pds) = ws_typed.process_data_store {
            let req = pds.enabled;
            if let Some(ref r) = pds.credential_ref {
                add_cred_dep(
                    r,
                    "process_data_store.credential_ref",
                    req,
                    &mut dep_items,
                    &mut cred_by_id,
                );
            }
            for repo_cfg in &pds.repos {
                if let Some(ref r) = repo_cfg.credential_ref {
                    add_cred_dep(
                        r,
                        &format!("pds.repos[{}].credential_ref", repo_cfg.repo_id),
                        req,
                        &mut dep_items,
                        &mut cred_by_id,
                    );
                }
            }
        }

        // Enrich credential labels
        for idx in cred_by_id.values() {
            let cid = dep_items[*idx].source_ref_id.clone();
            if let Some(row) = sqlx::query("SELECT name FROM credentials WHERE credential_id = ?")
                .bind(&cid)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?
                && let Ok(name) = row.try_get::<String, _>("name")
            {
                dep_items[*idx].source_label = name;
            }
        }

        // Helper for SharedResource dependencies (both workspace_resource_bindings and v2.17 WorkOrch LLM endpoints)
        let add_res_dep = |res_id: &str,
                           usage_site: &str,
                           binding_meta: Option<Value>,
                           dep_items: &mut Vec<PortabilityDependencyItem>,
                           res_by_id: &mut HashMap<String, usize>| {
            let clean = res_id.trim();
            if clean.is_empty() {
                return;
            }
            if let Some(&idx) = res_by_id.get(clean) {
                if !dep_items[idx].usage_sites.iter().any(|u| u == usage_site) {
                    dep_items[idx].usage_sites.push(usage_site.to_string());
                }
                if dep_items[idx].binding_meta.is_none() && binding_meta.is_some() {
                    dep_items[idx].binding_meta = binding_meta;
                }
            } else {
                res_by_id.insert(clean.to_string(), dep_items.len());
                dep_items.push(PortabilityDependencyItem {
                    dep_key: format!("res:{clean}"),
                    kind: Some(PortabilityDependencyKind::SharedResource),
                    source_ref_id: clean.to_string(),
                    source_slug: None,
                    source_label: clean.to_string(),
                    usage_sites: vec![usage_site.to_string()],
                    required_for_activation: false,
                    pinned_version: None,
                    binding_meta,
                });
            }
        };

        let rb_rows = sqlx::query(
            "SELECT * FROM workspace_resource_bindings WHERE workspace_id = ? ORDER BY created_at ASC",
        )
        .bind(ws_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        for rr in &rb_rows {
            let rm = sqlite_row_to_map(rr)?;
            let mode = row_str(&rm, "mode").unwrap_or("");
            let target_json = row_str(&rm, "target_json").unwrap_or("{}");
            let target_val: Value = serde_json::from_str(target_json).unwrap_or(Value::Null);
            if mode.eq_ignore_ascii_case("DIRECT_RESOURCE") {
                if let Some(rid) = target_val.get("resource_id").and_then(Value::as_str) {
                    add_res_dep(
                        rid,
                        "workspace_resource_bindings",
                        Some(serde_json::json!({
                            "mode": mode,
                            "target": target_val,
                            "read_only_note": rm.get("read_only_note").cloned().unwrap_or(Value::Null),
                        })),
                        &mut dep_items,
                        &mut res_by_id,
                    );
                }
            } else if mode.eq_ignore_ascii_case("DIRECT_CREDENTIAL") {
                if let Some(cid) = target_val.get("credential_id").and_then(Value::as_str) {
                    add_cred_dep(
                        &format!("cred:{cid}"),
                        "workspace_resource_bindings",
                        false,
                        &mut dep_items,
                        &mut cred_by_id,
                    );
                    if let Some(&idx) = cred_by_id.get(cid) {
                        let note_val = rm.get("read_only_note").cloned().unwrap_or(Value::Null);
                        let rb_entry = serde_json::json!({
                            "mode": mode,
                            "target": target_val,
                            "read_only_note": note_val,
                        });
                        match dep_items[idx].binding_meta.as_mut() {
                            Some(Value::Object(map)) => {
                                map.entry("mode".to_string())
                                    .or_insert_with(|| Value::String(mode.to_string()));
                                map.entry("read_only_note".to_string()).or_insert(note_val);
                                let arr = map
                                    .entry("resource_bindings".to_string())
                                    .or_insert_with(|| Value::Array(Vec::new()));
                                if let Some(list) = arr.as_array_mut() {
                                    list.push(rb_entry);
                                }
                            }
                            _ => {
                                dep_items[idx].binding_meta = Some(serde_json::json!({
                                    "mode": mode,
                                    "read_only_note": note_val,
                                    "resource_bindings": [rb_entry],
                                }));
                            }
                        }
                    }
                }
            } else if let Some(bid) = row_str(&rm, "binding_id") {
                dep_items.push(PortabilityDependencyItem {
                    dep_key: format!("res_binding:{bid}"),
                    kind: Some(PortabilityDependencyKind::SharedResource),
                    source_ref_id: bid.to_string(),
                    source_slug: None,
                    source_label: format!("资源选择器绑定 ({mode})"),
                    usage_sites: vec!["workspace_resource_bindings".into()],
                    required_for_activation: false,
                    pinned_version: None,
                    binding_meta: Some(serde_json::json!({
                        "mode": mode,
                        "target": target_val,
                        "read_only_note": rm.get("read_only_note").cloned().unwrap_or(Value::Null),
                    })),
                });
            }
        }

        // v2.17 (0034/0035): WorkOrch primary, extra, and review LLM endpoints
        if let Some(ref ep_id) = ws_typed.acp_llm_endpoint_resource_id {
            add_res_dep(
                ep_id,
                "acp_llm_endpoint_resource_id",
                None,
                &mut dep_items,
                &mut res_by_id,
            );
        }
        for (i, ep_id) in ws_typed
            .acp_llm_extra_endpoint_resource_ids
            .iter()
            .enumerate()
        {
            add_res_dep(
                ep_id,
                &format!("acp_llm_extra_endpoint_resource_ids[{i}]"),
                None,
                &mut dep_items,
                &mut res_by_id,
            );
        }
        if let Some(rev_ep) = ws_typed
            .auto_review_override
            .as_ref()
            .and_then(|o| o.review_llm_endpoint_resource_id.as_ref())
        {
            add_res_dep(
                rev_ep,
                "auto_review_override.review_llm_endpoint_resource_id",
                None,
                &mut dep_items,
                &mut res_by_id,
            );
        }

        // Enrich shared_resource labels & default_alias
        for idx in res_by_id.values() {
            let rid = dep_items[*idx].source_ref_id.clone();
            if let Some(row) = sqlx::query(
                "SELECT name, default_alias FROM shared_resources WHERE resource_id = ?",
            )
            .bind(&rid)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?
            {
                if let Ok(name) = row.try_get::<String, _>("name") {
                    dep_items[*idx].source_label = name;
                }
                if let Ok(alias) = row.try_get::<String, _>("default_alias") {
                    dep_items[*idx].source_slug = Some(alias);
                }
            }
        }

        // Governance profile bindings (no global profile definitions!)
        let gov_rows = sqlx::query(
            r#"
            SELECT b.*, p.slug AS profile_slug, p.name AS profile_name
            FROM workspace_governance_bindings b
            LEFT JOIN governance_profiles p ON p.profile_id = b.profile_id
            WHERE b.workspace_id = ?
            ORDER BY b.sort_order ASC, b.created_at ASC
            "#,
        )
        .bind(ws_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        for gr in &gov_rows {
            let gm = sqlite_row_to_map(gr)?;
            let pid = row_str(&gm, "profile_id").unwrap_or("").to_string();
            let slug = row_str(&gm, "profile_slug").map(str::to_string);
            let name = row_str(&gm, "profile_name")
                .map(str::to_string)
                .unwrap_or_else(|| pid.clone());
            let pinned_rev = gm
                .get("pinned_revision")
                .and_then(Value::as_i64)
                .map(|r| format!("r{r}"));
            dep_items.push(PortabilityDependencyItem {
                dep_key: format!("gov:{pid}"),
                kind: Some(PortabilityDependencyKind::GovernanceProfile),
                source_ref_id: pid,
                source_slug: slug,
                source_label: name,
                usage_sites: vec!["workspace_governance_bindings".into()],
                required_for_activation: false,
                pinned_version: pinned_rev,
                binding_meta: Some(serde_json::json!({
                    "version_mode": gm.get("version_mode").cloned().unwrap_or(Value::String("FOLLOW_LATEST".into())),
                    "pinned_revision": gm.get("pinned_revision").cloned().unwrap_or(Value::Null),
                    "enabled": gm.get("enabled").cloned().unwrap_or(Value::from(1)),
                    "disabled_guard_rule_ids_json": gm.get("disabled_guard_rule_ids_json").cloned().unwrap_or(Value::String("[]".into())),
                    "extra_charter_rules_json": gm.get("extra_charter_rules_json").cloned().unwrap_or(Value::String("[]".into())),
                    "guard_overrides_json": gm.get("guard_overrides_json").cloned().unwrap_or(Value::String("[]".into())),
                    "extra_guard_rules_json": gm.get("extra_guard_rules_json").cloned().unwrap_or(Value::String("[]".into())),
                    "sort_order": gm.get("sort_order").cloned().unwrap_or(Value::from(0)),
                })),
            });
        }

        // Shared context bindings (v2.13 Track 1 knowledge packs & Track 2 upstream workspace exports)
        let sc_rows = sqlx::query(
            "SELECT * FROM workspace_shared_context_bindings WHERE workspace_id = ? ORDER BY sort_order ASC, created_at ASC",
        )
        .bind(ws_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        for sr in &sc_rows {
            let sm = sqlite_row_to_map(sr)?;
            let src_kind = row_str(&sm, "source_kind").unwrap_or("");
            let src_ref = row_str(&sm, "source_ref_id").unwrap_or("").to_string();
            let alias = row_str(&sm, "alias").unwrap_or("").to_string();
            let (kind, prefix) = if src_kind == "KNOWLEDGE_PACK" {
                (PortabilityDependencyKind::SharedKnowledgePack, "skp")
            } else {
                (PortabilityDependencyKind::UpstreamWorkspaceExport, "upws")
            };
            let (label, slug) = if src_kind == "KNOWLEDGE_PACK" {
                if let Some(p) =
                    sqlx::query("SELECT name, slug FROM shared_knowledge_packs WHERE pack_id = ?")
                        .bind(&src_ref)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(db_err)?
                {
                    (
                        p.try_get::<String, _>("name")
                            .unwrap_or_else(|_| src_ref.clone()),
                        p.try_get::<String, _>("slug").ok(),
                    )
                } else {
                    (src_ref.clone(), None)
                }
            } else if let Some(w) =
                sqlx::query("SELECT name FROM workspaces WHERE workspace_id = ?")
                    .bind(&src_ref)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(db_err)?
            {
                (
                    w.try_get::<String, _>("name")
                        .unwrap_or_else(|_| src_ref.clone()),
                    None,
                )
            } else {
                (src_ref.clone(), None)
            };
            dep_items.push(PortabilityDependencyItem {
                dep_key: format!("{prefix}:{src_ref}:{alias}"),
                kind: Some(kind),
                source_ref_id: src_ref,
                source_slug: slug,
                source_label: label,
                usage_sites: vec![format!("workspace_shared_context_bindings[{alias}]")],
                required_for_activation: false,
                pinned_version: None,
                binding_meta: Some(serde_json::json!({
                    "alias": alias,
                    "source_kind": src_kind,
                    "source_spec_json": sm.get("source_spec_json").cloned().unwrap_or(Value::String("{}".into())),
                    "match_keywords_json": sm.get("match_keywords_json").cloned().unwrap_or(Value::String("[]".into())),
                    "sort_order": sm.get("sort_order").cloned().unwrap_or(Value::from(0)),
                    "read_only_notice": sm.get("read_only_notice").cloned().unwrap_or(Value::Null),
                })),
            });
        }

        // Collect all AEAD decrypted credential secrets so exported JSON is scrubbed cleanly
        let cred_rows = sqlx::query(
            "SELECT credential_id, kind, revision, secret_nonce, secret_cipher FROM credentials",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        for cr in cred_rows {
            let cid: String = cr.try_get("credential_id").map_err(db_err)?;
            let kind_str: String = cr.try_get("kind").map_err(db_err)?;
            let rev: i64 = cr.try_get("revision").map_err(db_err)?;
            let nonce: Vec<u8> = cr.try_get("secret_nonce").map_err(db_err)?;
            let cipher: Vec<u8> = cr.try_get("secret_cipher").map_err(db_err)?;
            let Some(kind) = CredentialKind::parse(&kind_str) else {
                continue;
            };
            if let Ok(plain) = self
                .master_key
                .decrypt_secret(&cid, kind, rev, &nonce, &cipher)
            {
                let mut push_secret = |raw: &str| {
                    let trimmed = raw.trim();
                    if trimmed.chars().count() >= 4 {
                        secret_values.push(trimmed.to_string());
                    }
                };
                match &plain {
                    CredentialSecretPayload::Password { password, .. } => push_secret(password),
                    CredentialSecretPayload::ApiToken { token, .. } => push_secret(token),
                    CredentialSecretPayload::SshKey {
                        private_key,
                        passphrase,
                        ..
                    } => {
                        push_secret(private_key);
                        if let Some(pp) = passphrase.as_deref() {
                            push_secret(pp);
                        }
                    }
                    CredentialSecretPayload::KvSecret { entries } => {
                        for val in entries.values() {
                            push_secret(val);
                        }
                    }
                }
                if let Ok(json_val) = serde_json::to_value(&plain) {
                    collect_secret_strings_from_value(&json_val, &mut secret_values);
                }
            }
        }
        secret_values.sort();
        secret_values.dedup();

        let source_exports_downstream_note = if export_enabled && downstream_consumers_count > 0 {
            Some(format!(
                "源工作区已启用 v2.13 对外文档导出且有 {downstream_consumers_count} 个下游绑定；迁出后目标端默认关闭导出，请人工更新下游订阅。"
            ))
        } else {
            None
        };

        let snapshot = WorkspacePortabilitySnapshot {
            workspace: ws_row,
            work_tasks,
            task_items,
            authoritative_workspace_states,
            workspace_queued_turns,
            workspace_review_cycles,
            workspace_managed_subsessions,
            draft_entries,
            draft_attachments,
            workspace_todos,
            context_export_draft,
        };
        let dep_manifest = WorkspaceDependencyManifest {
            items: dep_items,
            source_exports_downstream_note,
        };
        Ok((
            snapshot,
            dep_manifest,
            secret_values,
            downstream_consumers_count.max(0) as u64,
        ))
    }

    pub async fn mark_workspace_migrated_out(
        &self,
        ws_id: &str,
        expected_version: i64,
        expected_status: WorkspaceStatus,
        clear_node_binding: bool,
        meta: &MigratedOutMeta,
    ) -> TaskFlowResult<Workspace> {
        let meta_json = serde_json::to_string(meta)
            .map_err(|e| TaskFlowError::Internal(format!("serialize migrated_out_meta: {e}")))?;
        let now = now_utc_str();
        let clear_flag: i64 = if clear_node_binding { 1 } else { 0 };
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            r#"
            UPDATE workspaces
            SET status = 'PAUSED',
                assigned_node_id = CASE WHEN ? != 0 THEN NULL ELSE assigned_node_id END,
                instance_token = CASE WHEN ? != 0 THEN NULL ELSE instance_token END,
                pending_interaction_json = NULL,
                node_synced_resource_digest = NULL,
                node_synced_shared_context_digest = NULL,
                migrated_out_meta_json = ?,
                updated_at = ?,
                version = version + 1
            WHERE workspace_id = ? AND version = ? AND status = ?
            "#,
        )
        .bind(clear_flag)
        .bind(clear_flag)
        .bind(&meta_json)
        .bind(&now)
        .bind(ws_id)
        .bind(expected_version)
        .bind(expected_status.as_str())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            let current: Option<(String, i64)> =
                sqlx::query_as("SELECT status, version FROM workspaces WHERE workspace_id = ?")
                    .bind(ws_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            return match current {
                Some((cur_status, cur_ver)) => Err(TaskFlowError::Conflict(format!(
                    "workspace '{ws_id}' changed concurrently during migrate-out (expected status={} v{expected_version}, actual status={cur_status} v{cur_ver})",
                    expected_status.as_str()
                ))),
                None => Err(TaskFlowError::NotFound(format!(
                    "workspace '{ws_id}' not found"
                ))),
            };
        }
        self.pause_active_items_tx(&mut tx, ws_id, &now).await?;
        tx.commit().await.map_err(db_err)?;
        self.get_workspace(ws_id).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_import_staging(
        &self,
        staging_id: &str,
        staging_dir_rel: &str,
        bundle_sha256: &str,
        origin_workspace_id: &str,
        export_mode: &str,
        manifest_json: &str,
        dependency_manifest_json: &str,
        expires_at: &str,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        sqlx::query(
            r#"
            INSERT INTO workspace_import_stagings (
                staging_id, status, staging_dir_rel, bundle_sha256,
                origin_workspace_id, export_mode, manifest_json,
                dependency_manifest_json, expires_at, created_at
            ) VALUES (?, 'INSPECTED', ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(staging_id)
        .bind(staging_dir_rel)
        .bind(bundle_sha256)
        .bind(origin_workspace_id)
        .bind(export_mode)
        .bind(manifest_json)
        .bind(dependency_manifest_json)
        .bind(expires_at)
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn get_import_staging(
        &self,
        staging_id: &str,
    ) -> TaskFlowResult<Option<PortabilityImportStagingRow>> {
        sqlx::query_as("SELECT * FROM workspace_import_stagings WHERE staging_id = ?")
            .bind(staging_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)
    }

    pub async fn try_claim_import_staging_applying(
        &self,
        staging_id: &str,
    ) -> TaskFlowResult<bool> {
        let res = sqlx::query(
            "UPDATE workspace_import_stagings SET status = 'APPLYING' WHERE staging_id = ? AND status = 'INSPECTED'",
        )
        .bind(staging_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn finish_import_staging(
        &self,
        staging_id: &str,
        status: &str,
        applied_workspace_id: Option<&str>,
    ) -> TaskFlowResult<()> {
        sqlx::query(
            "UPDATE workspace_import_stagings SET status = ?, applied_workspace_id = COALESCE(?, applied_workspace_id) WHERE staging_id = ?",
        )
        .bind(status)
        .bind(applied_workspace_id)
        .bind(staging_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn delete_import_staging(&self, staging_id: &str) -> TaskFlowResult<Option<String>> {
        let row = self.get_import_staging(staging_id).await?;
        sqlx::query("DELETE FROM workspace_import_stagings WHERE staging_id = ?")
            .bind(staging_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(row.map(|r| r.staging_dir_rel))
    }

    pub async fn recover_orphaned_applying_import_stagings(&self) -> TaskFlowResult<Vec<String>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT staging_id, staging_dir_rel FROM workspace_import_stagings WHERE status = 'APPLYING'",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let mut dirs = Vec::with_capacity(rows.len());
        for (sid, dir_rel) in rows {
            sqlx::query(
                "UPDATE workspace_import_stagings SET status = 'FAILED' WHERE staging_id = ? AND status = 'APPLYING'",
            )
            .bind(&sid)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
            dirs.push(dir_rel);
        }
        Ok(dirs)
    }

    pub async fn purge_expired_import_stagings(
        &self,
        now_iso: &str,
    ) -> TaskFlowResult<Vec<String>> {
        let now_dt = DateTime::parse_from_rfc3339(now_iso)
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now());
        let stale_applying_cutoff =
            (now_dt - ChronoDuration::hours(STALE_APPLYING_STAGING_HOURS)).to_rfc3339();
        let rows: Vec<(String, String)> = sqlx::query_as(
            r#"
            SELECT staging_id, staging_dir_rel
            FROM workspace_import_stagings
            WHERE (status IN ('INSPECTED', 'FAILED') AND expires_at <= ?)
               OR (status = 'APPLYING' AND (expires_at <= ? OR created_at <= ?))
            "#,
        )
        .bind(now_iso)
        .bind(now_iso)
        .bind(&stale_applying_cutoff)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let mut dirs = Vec::with_capacity(rows.len());
        for (sid, dir_rel) in rows {
            sqlx::query(
                "UPDATE workspace_import_stagings SET status = 'EXPIRED' WHERE staging_id = ?",
            )
            .bind(&sid)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
            dirs.push(dir_rel);
        }
        Ok(dirs)
    }

    pub async fn insert_portability_audit(
        &self,
        audit: &WorkspacePortabilityAudit,
    ) -> TaskFlowResult<()> {
        let created_at = if audit.created_at.trim().is_empty() {
            now_utc_str()
        } else {
            audit.created_at.clone()
        };
        sqlx::query(
            r#"
            INSERT INTO workspace_portability_audits (
                audit_id, direction, channel, workspace_id, origin_workspace_id,
                export_mode, git_history_mode, bundle_sha256, redaction_hits,
                id_remap_json, dependency_mapping_json, result_status,
                error_message, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&audit.audit_id)
        .bind(&audit.direction)
        .bind(&audit.channel)
        .bind(&audit.workspace_id)
        .bind(&audit.origin_workspace_id)
        .bind(&audit.export_mode)
        .bind(&audit.git_history_mode)
        .bind(&audit.bundle_sha256)
        .bind(audit.redaction_hits as i64)
        .bind(&audit.id_remap_json)
        .bind(&audit.dependency_mapping_json)
        .bind(&audit.result_status)
        .bind(&audit.error_message)
        .bind(&created_at)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn list_portability_audits(
        &self,
        ws_id: &str,
    ) -> TaskFlowResult<Vec<WorkspacePortabilityAudit>> {
        let rows = sqlx::query(
            "SELECT * FROM workspace_portability_audits WHERE workspace_id = ? ORDER BY created_at DESC LIMIT 100",
        )
        .bind(ws_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(WorkspacePortabilityAudit {
                audit_id: r.try_get("audit_id").map_err(db_err)?,
                direction: r.try_get("direction").map_err(db_err)?,
                channel: r.try_get("channel").map_err(db_err)?,
                workspace_id: r.try_get("workspace_id").map_err(db_err)?,
                origin_workspace_id: r.try_get("origin_workspace_id").map_err(db_err)?,
                export_mode: r.try_get("export_mode").map_err(db_err)?,
                git_history_mode: r.try_get("git_history_mode").map_err(db_err)?,
                bundle_sha256: r.try_get("bundle_sha256").map_err(db_err)?,
                redaction_hits: r
                    .try_get::<i64, _>("redaction_hits")
                    .map_err(db_err)?
                    .max(0) as u64,
                id_remap_json: r.try_get("id_remap_json").map_err(db_err)?,
                dependency_mapping_json: r.try_get("dependency_mapping_json").map_err(db_err)?,
                result_status: r.try_get("result_status").map_err(db_err)?,
                error_message: r.try_get("error_message").map_err(db_err)?,
                created_at: r.try_get("created_at").map_err(db_err)?,
            });
        }
        Ok(out)
    }

    pub async fn check_import_id_conflicts(
        &self,
        snapshot: &WorkspacePortabilitySnapshot,
    ) -> TaskFlowResult<(bool, Vec<String>)> {
        let mut conflicts = Vec::new();
        let mut ws_conflict = false;
        if let Some(ws_id) = row_str(&snapshot.workspace, "workspace_id") {
            let exists: Option<(i64,)> =
                sqlx::query_as("SELECT 1 FROM workspaces WHERE workspace_id = ?")
                    .bind(ws_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(db_err)?;
            if exists.is_some() {
                ws_conflict = true;
                conflicts.push(format!("workspace:{ws_id}"));
            }
        }
        if let Some(wd) = row_str(&snapshot.workspace, "work_dir")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let wd_exists: Option<(i64,)> =
                sqlx::query_as("SELECT 1 FROM workspaces WHERE LOWER(work_dir) = LOWER(?)")
                    .bind(wd)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(db_err)?;
            if wd_exists.is_some() {
                ws_conflict = true;
                conflicts.push(format!("work_dir:{wd}"));
            }
        }
        let checks: &[(&str, &str, &Vec<RowMap>)] = &[
            ("work_tasks", "task_id", &snapshot.work_tasks),
            ("task_items", "item_id", &snapshot.task_items),
            (
                "authoritative_workspace_states",
                "state_id",
                &snapshot.authoritative_workspace_states,
            ),
            (
                "workspace_queued_turns",
                "queue_id",
                &snapshot.workspace_queued_turns,
            ),
            (
                "workspace_review_cycles",
                "cycle_id",
                &snapshot.workspace_review_cycles,
            ),
            (
                "workspace_managed_subsessions",
                "subsession_id",
                &snapshot.workspace_managed_subsessions,
            ),
            ("draft_entries", "draft_id", &snapshot.draft_entries),
            (
                "draft_attachments",
                "attachment_id",
                &snapshot.draft_attachments,
            ),
            ("workspace_todos", "todo_id", &snapshot.workspace_todos),
        ];
        for (table, pk, rows) in checks {
            let sql = format!("SELECT 1 FROM {table} WHERE {pk} = ?");
            for r in *rows {
                if let Some(id) = row_str(r, pk) {
                    let exists: Option<(i64,)> = sqlx::query_as(&sql)
                        .bind(id)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(db_err)?;
                    if exists.is_some() {
                        conflicts.push(format!("{table}:{id}"));
                    }
                }
            }
        }
        Ok((ws_conflict, conflicts))
    }

    pub async fn delete_workspace_for_rollback(&self, ws_id: &str) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let draft_ids: Vec<(String,)> = sqlx::query_as(
            "SELECT draft_id FROM draft_entries WHERE matched_workspace_id = ? OR dispatched_workspace_id = ?",
        )
        .bind(ws_id)
        .bind(ws_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        for (did,) in draft_ids {
            sqlx::query("DELETE FROM draft_attachments WHERE draft_id = ?")
                .bind(&did)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            sqlx::query("DELETE FROM draft_entries WHERE draft_id = ?")
                .bind(&did)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        }
        sqlx::query("DELETE FROM workspaces WHERE workspace_id = ?")
            .bind(ws_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    fn compute_import_plan_maps(
        origin_ws_id: &str,
        target_ws_id: String,
        is_builtin_git: bool,
        snapshot: &WorkspacePortabilitySnapshot,
        id_strategy: WorkspaceImportIdStrategy,
    ) -> PortabilityImportPlan {
        let mut id_remap: BTreeMap<String, String> = BTreeMap::new();
        let mut task_map: HashMap<String, String> = HashMap::new();
        let mut item_map: HashMap<String, String> = HashMap::new();
        let mut state_map: HashMap<String, String> = HashMap::new();
        let mut draft_map: HashMap<String, String> = HashMap::new();

        if id_strategy == WorkspaceImportIdStrategy::RemapIds {
            id_remap.insert(origin_ws_id.to_string(), target_ws_id.clone());
            for r in &snapshot.work_tasks {
                if let Some(old) = row_str(r, "task_id") {
                    let new_id = format!("TSK-{}", short_hex(8));
                    task_map.insert(old.to_string(), new_id.clone());
                    id_remap.insert(old.to_string(), new_id);
                }
            }
            for r in &snapshot.task_items {
                if let Some(old) = row_str(r, "item_id") {
                    let new_id = format!("ITM-{}", short_hex(8));
                    item_map.insert(old.to_string(), new_id.clone());
                    id_remap.insert(old.to_string(), new_id);
                }
            }
            for r in &snapshot.authoritative_workspace_states {
                if let Some(old) = row_str(r, "state_id") {
                    let new_id = format!("ST-{}", short_hex(12));
                    state_map.insert(old.to_string(), new_id.clone());
                    id_remap.insert(old.to_string(), new_id);
                }
            }
            for r in &snapshot.draft_entries {
                if let Some(old) = row_str(r, "draft_id") {
                    let new_id = format!("DRF-IMP-{}", short_hex(8));
                    draft_map.insert(old.to_string(), new_id.clone());
                    id_remap.insert(old.to_string(), new_id);
                }
            }
        }

        let mut att_plans = Vec::new();
        for r in &snapshot.draft_attachments {
            if let Some(old_rel) = row_str(r, "storage_rel_path")
                && !old_rel.is_empty()
            {
                let old_draft = row_str(r, "draft_id").unwrap_or("").to_string();
                let new_draft = draft_map
                    .get(&old_draft)
                    .cloned()
                    .unwrap_or_else(|| old_draft.clone());
                let file_name = old_rel.rsplit('/').next().unwrap_or(old_rel);
                let new_rel = if new_draft != old_draft {
                    format!("{new_draft}/{file_name}")
                } else {
                    old_rel.to_string()
                };
                att_plans.push(AttachmentCopyPlan {
                    old_draft_id: old_draft,
                    new_draft_id: new_draft,
                    old_storage_rel_path: old_rel.to_string(),
                    new_storage_rel_path: new_rel,
                });
            }
        }

        PortabilityImportPlan {
            target_ws_id,
            is_builtin_git,
            id_remap,
            task_map,
            item_map,
            state_map,
            draft_map,
            att_plans,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn validate_and_rewrite_authoritative_deps_tx(
        tx: &mut Transaction<'_, Sqlite>,
        effective_dep_manifest: &WorkspaceDependencyManifest,
        req: &WorkspaceImportApplyRequest,
        git_source: &mut GitRepoSource,
        pds_opt: &mut Option<ProcessDataStoreConfig>,
        auto_review_ov: &mut Option<WorkspaceAutoReviewOverride>,
        acp_llm_ep: &mut Option<String>,
        acp_llm_extra: &mut Vec<String>,
    ) -> TaskFlowResult<(
        HashMap<String, String>,
        HashMap<String, String>,
        Vec<PortabilityPendingCredential>,
    )> {
        let mapping_by_key: HashMap<&str, &WorkspaceImportDependencyMapping> = req
            .dependency_mappings
            .iter()
            .map(|m| (m.dep_key.as_str(), m))
            .collect();

        let mut rebound_creds: HashMap<String, String> = HashMap::new();
        let mut rebound_res: HashMap<String, String> = HashMap::new();
        let mut label_by_key: HashMap<String, String> = HashMap::new();

        for dep in &effective_dep_manifest.items {
            if !dep.source_label.is_empty() {
                label_by_key.insert(dep.dep_key.clone(), dep.source_label.clone());
            }
            let mapping = mapping_by_key.get(dep.dep_key.as_str()).copied();
            let action = mapping
                .map(|m| m.action)
                .unwrap_or(PortabilityDepAction::UnbindSkip);
            if action != PortabilityDepAction::Rebind {
                continue;
            }
            let target_ref = mapping
                .and_then(|m| m.target_ref_id.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            match dep.kind {
                Some(PortabilityDependencyKind::Credential) => {
                    let tgt = target_ref.ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!(
                            "REBIND for credential '{}' requires target_ref_id",
                            dep.dep_key
                        ))
                    })?;
                    let clean_cid = parse_credential_ref_id(tgt).unwrap_or(tgt).to_string();
                    let found: Option<(i64,)> =
                        sqlx::query_as("SELECT 1 FROM credentials WHERE credential_id = ?")
                            .bind(&clean_cid)
                            .fetch_optional(&mut **tx)
                            .await
                            .map_err(db_err)?;
                    if found.is_none() {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "target credential '{clean_cid}' not found for '{}'",
                            dep.dep_key
                        )));
                    }
                    rebound_creds.insert(dep.dep_key.clone(), format!("cred:{clean_cid}"));
                }
                Some(PortabilityDependencyKind::SharedResource)
                    if dep.dep_key.starts_with("res:") =>
                {
                    let tgt = target_ref.ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!(
                            "REBIND for shared resource '{}' requires target_ref_id",
                            dep.dep_key
                        ))
                    })?;
                    let found: Option<(i64,)> =
                        sqlx::query_as("SELECT 1 FROM shared_resources WHERE resource_id = ?")
                            .bind(tgt)
                            .fetch_optional(&mut **tx)
                            .await
                            .map_err(db_err)?;
                    if found.is_none() {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "target shared_resource '{tgt}' not found for '{}'",
                            dep.dep_key
                        )));
                    }
                    rebound_res.insert(dep.source_ref_id.clone(), tgt.to_string());
                }
                Some(PortabilityDependencyKind::GovernanceProfile) => {
                    let tgt_pid = target_ref.ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!(
                            "REBIND for governance profile '{}' requires target_ref_id",
                            dep.dep_key
                        ))
                    })?;
                    let found: Option<(String,)> = sqlx::query_as(
                        "SELECT profile_id FROM governance_profiles WHERE profile_id = ? OR slug = ?",
                    )
                    .bind(tgt_pid)
                    .bind(tgt_pid)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(db_err)?;
                    if found.is_none() {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "target governance profile '{tgt_pid}' not found"
                        )));
                    }
                }
                Some(
                    PortabilityDependencyKind::SharedKnowledgePack
                    | PortabilityDependencyKind::UpstreamWorkspaceExport,
                ) => {
                    let tgt_ref = target_ref.ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!(
                            "REBIND for shared context '{}' requires target_ref_id",
                            dep.dep_key
                        ))
                    })?;
                    let meta = dep.binding_meta.as_ref().and_then(Value::as_object);
                    let src_kind = meta
                        .and_then(|m| m.get("source_kind"))
                        .and_then(Value::as_str)
                        .unwrap_or("KNOWLEDGE_PACK");
                    if src_kind == "KNOWLEDGE_PACK" {
                        let found: Option<(String,)> = sqlx::query_as(
                            "SELECT pack_id FROM shared_knowledge_packs WHERE pack_id = ? OR slug = ?",
                        )
                        .bind(tgt_ref)
                        .bind(tgt_ref)
                        .fetch_optional(&mut **tx)
                        .await
                        .map_err(db_err)?;
                        if found.is_none() {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "target shared knowledge pack '{tgt_ref}' not found"
                            )));
                        }
                    } else {
                        let found: Option<(String,)> = sqlx::query_as(
                            "SELECT workspace_id FROM workspaces WHERE workspace_id = ?",
                        )
                        .bind(tgt_ref)
                        .fetch_optional(&mut **tx)
                        .await
                        .map_err(db_err)?;
                        if found.is_none() {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "target upstream workspace '{tgt_ref}' not found"
                            )));
                        }
                    }
                }
                _ => {}
            }
        }

        // Authoritatively scrub/rewrite EVERY ref directly from snapshot structs (F-02):
        // any site NOT backed by a verified explicit REBIND is forcibly cleared.
        let mut pending_creds: Vec<PortabilityPendingCredential> = Vec::new();
        let rewrite_cred_slot =
            |slot: &mut Option<String>,
             usage_site: &str,
             required: bool,
             pending: &mut Vec<PortabilityPendingCredential>| {
                let Some(raw) = slot.as_deref() else {
                    return;
                };
                if raw.trim().is_empty() {
                    *slot = None;
                    return;
                }
                let (dep_key, src_id) = cred_dep_key_and_ref_id(raw, usage_site);
                if let Some(mapped) = rebound_creds.get(&dep_key) {
                    *slot = Some(mapped.clone());
                } else {
                    *slot = None;
                    if required {
                        let source_label =
                            label_by_key.get(&dep_key).cloned().unwrap_or_else(|| {
                                if src_id.is_empty() {
                                    "inline credential reference".to_string()
                                } else {
                                    src_id
                                }
                            });
                        pending.push(PortabilityPendingCredential {
                            dep_key,
                            usage_site: usage_site.to_string(),
                            source_label,
                        });
                    }
                }
            };

        if let GitRepoSource::External {
            ref mut credential_ref,
            ..
        } = *git_source
        {
            rewrite_cred_slot(
                credential_ref,
                "git_source.credential_ref",
                true,
                &mut pending_creds,
            );
        }
        if let Some(pds) = pds_opt.as_mut() {
            let req_pds = pds.enabled;
            rewrite_cred_slot(
                &mut pds.credential_ref,
                "process_data_store.credential_ref",
                req_pds,
                &mut pending_creds,
            );
            for rc in &mut pds.repos {
                let site = format!("pds.repos[{}].credential_ref", rc.repo_id);
                rewrite_cred_slot(&mut rc.credential_ref, &site, req_pds, &mut pending_creds);
            }
        }

        // Authoritatively clear/rewrite ALL WorkOrch / review LLM endpoint resource IDs.
        *acp_llm_ep = acp_llm_ep
            .as_deref()
            .map(str::trim)
            .and_then(|id| rebound_res.get(id).cloned());
        *acp_llm_extra = acp_llm_extra
            .drain(..)
            .filter_map(|id| rebound_res.get(id.trim()).cloned())
            .collect();
        if let Some(ov) = auto_review_ov.as_mut() {
            ov.review_llm_endpoint_resource_id = ov
                .review_llm_endpoint_resource_id
                .as_deref()
                .map(str::trim)
                .and_then(|id| rebound_res.get(id).cloned());
        }

        if !pending_creds.is_empty() && !req.allow_missing_required_creds_unbound {
            let labels: Vec<String> = pending_creds
                .iter()
                .map(|c| format!("{} ({})", c.dep_key, c.usage_site))
                .collect();
            return Err(TaskFlowError::Conflict(format!(
                "missing required credential bindings: {}",
                labels.join(", ")
            )));
        }

        Ok((rebound_creds, rebound_res, pending_creds))
    }

    pub async fn preflight_import_apply_plan(
        &self,
        snapshot: &WorkspacePortabilitySnapshot,
        dep_manifest: &WorkspaceDependencyManifest,
        req: &WorkspaceImportApplyRequest,
    ) -> TaskFlowResult<PortabilityImportPlan> {
        let origin_ws_id = row_str(&snapshot.workspace, "workspace_id")
            .ok_or_else(|| TaskFlowError::InvalidRequest("snapshot missing workspace_id".into()))?
            .to_string();
        let (ws_conflict, conflicts) = self.check_import_id_conflicts(snapshot).await?;
        if req.id_strategy == WorkspaceImportIdStrategy::KeepIds
            && (ws_conflict || !conflicts.is_empty())
        {
            return Err(TaskFlowError::Conflict(format!(
                "import ID conflict under KEEP_IDS: {}",
                conflicts.join(", ")
            )));
        }

        let target_ws_id = match req.id_strategy {
            WorkspaceImportIdStrategy::KeepIds => origin_ws_id.clone(),
            WorkspaceImportIdStrategy::RemapIds => {
                if let Some(ref custom) = req.target_workspace_id {
                    let trimmed = custom.trim();
                    if !is_safe_workspace_id(trimmed) {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "invalid target_workspace_id '{trimmed}' (use [A-Za-z0-9_-], max 32 chars)"
                        )));
                    }
                    trimmed.to_string()
                } else {
                    format!("WS-IMP-{}", short_hex(8))
                }
            }
        };

        let effective_dep_manifest =
            reconcile_authoritative_dependencies_from_snapshot(snapshot, dep_manifest)?;
        let mut git_source = decode_git_source_strict(&snapshot.workspace)?;
        let is_builtin_git = matches!(git_source, GitRepoSource::BuiltinManaged { .. });
        let mut pds_opt: Option<ProcessDataStoreConfig> =
            decode_opt_json_strict(&snapshot.workspace, "process_data_store_json")?;
        let mut auto_review_ov: Option<WorkspaceAutoReviewOverride> =
            decode_opt_json_strict(&snapshot.workspace, "auto_review_override_json")?;
        let mut acp_llm_ep: Option<String> =
            row_str(&snapshot.workspace, "acp_llm_endpoint_resource_id").map(str::to_string);
        let mut acp_llm_extra: Vec<String> = decode_opt_json_strict(
            &snapshot.workspace,
            "acp_llm_extra_endpoint_resource_ids_json",
        )?
        .unwrap_or_default();

        let mut tx = self.begin_read().await?;
        let exists_ws: Option<(i64,)> =
            sqlx::query_as("SELECT 1 FROM workspaces WHERE workspace_id = ?")
                .bind(&target_ws_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if exists_ws.is_some() {
            return Err(TaskFlowError::Conflict(format!(
                "target workspace_id '{target_ws_id}' already exists"
            )));
        }
        Self::validate_and_rewrite_authoritative_deps_tx(
            &mut tx,
            &effective_dep_manifest,
            req,
            &mut git_source,
            &mut pds_opt,
            &mut auto_review_ov,
            &mut acp_llm_ep,
            &mut acp_llm_extra,
        )
        .await?;
        if req.id_strategy == WorkspaceImportIdStrategy::KeepIds {
            let orig_wd = row_str(&snapshot.workspace, "work_dir")
                .unwrap_or("")
                .trim();
            let candidate = if orig_wd.is_empty() {
                target_ws_id.as_str()
            } else {
                orig_wd
            };
            let wd_exists: Option<(i64,)> =
                sqlx::query_as("SELECT 1 FROM workspaces WHERE LOWER(work_dir) = LOWER(?)")
                    .bind(candidate)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if wd_exists.is_some() {
                return Err(TaskFlowError::Conflict(format!(
                    "work_dir '{candidate}' already in use by another workspace"
                )));
            }
        }
        tx.commit().await.map_err(db_err)?;

        Ok(Self::compute_import_plan_maps(
            &origin_ws_id,
            target_ws_id,
            is_builtin_git,
            snapshot,
            req.id_strategy,
        ))
    }

    pub async fn apply_workspace_portability_import_atomic(
        &self,
        snapshot: &WorkspacePortabilitySnapshot,
        dep_manifest: &WorkspaceDependencyManifest,
        git_refs: &ExportGitRefs,
        req: &WorkspaceImportApplyRequest,
        precomputed_plan: Option<&PortabilityImportPlan>,
        fail_after_insert_for_test: bool,
    ) -> TaskFlowResult<(
        Workspace,
        BTreeMap<String, String>,
        Vec<PortabilityPendingCredential>,
        Vec<AttachmentCopyPlan>,
        Vec<String>,
    )> {
        let origin_ws_id = row_str(&snapshot.workspace, "workspace_id")
            .ok_or_else(|| TaskFlowError::InvalidRequest("snapshot missing workspace_id".into()))?
            .to_string();
        let (ws_conflict, conflicts) = self.check_import_id_conflicts(snapshot).await?;
        if req.id_strategy == WorkspaceImportIdStrategy::KeepIds
            && (ws_conflict || !conflicts.is_empty())
        {
            return Err(TaskFlowError::Conflict(format!(
                "import ID conflict under KEEP_IDS: {}",
                conflicts.join(", ")
            )));
        }

        let effective_dep_manifest =
            reconcile_authoritative_dependencies_from_snapshot(snapshot, dep_manifest)?;
        let mut git_source = decode_git_source_strict(&snapshot.workspace)?;
        let is_builtin_git = matches!(git_source, GitRepoSource::BuiltinManaged { .. });
        let owned_plan;
        let plan = if let Some(p) = precomputed_plan {
            p
        } else {
            let target_ws_id = match req.id_strategy {
                WorkspaceImportIdStrategy::KeepIds => origin_ws_id.clone(),
                WorkspaceImportIdStrategy::RemapIds => {
                    if let Some(ref custom) = req.target_workspace_id {
                        let trimmed = custom.trim();
                        if !is_safe_workspace_id(trimmed) {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "invalid target_workspace_id '{trimmed}' (use [A-Za-z0-9_-], max 32 chars)"
                            )));
                        }
                        trimmed.to_string()
                    } else {
                        format!("WS-IMP-{}", short_hex(8))
                    }
                }
            };
            owned_plan = Self::compute_import_plan_maps(
                &origin_ws_id,
                target_ws_id,
                is_builtin_git,
                snapshot,
                req.id_strategy,
            );
            &owned_plan
        };

        let target_ws_id = plan.target_ws_id.clone();
        let mut ws_map = snapshot.workspace.clone();
        let mut id_remap = plan.id_remap.clone();
        let task_map = &plan.task_map;
        let item_map = &plan.item_map;
        let state_map = &plan.state_map;
        let draft_map = &plan.draft_map;

        let exported_task_ids: HashSet<String> = snapshot
            .work_tasks
            .iter()
            .filter_map(|r| row_str(r, "task_id").map(str::to_string))
            .collect();
        let exported_item_ids: HashSet<String> = snapshot
            .task_items
            .iter()
            .filter_map(|r| row_str(r, "item_id").map(str::to_string))
            .collect();
        let exported_draft_ids: HashSet<String> = snapshot
            .draft_entries
            .iter()
            .filter_map(|r| row_str(r, "draft_id").map(str::to_string))
            .collect();

        // Index user-provided dependency mappings
        let mapping_by_key: HashMap<&str, &WorkspaceImportDependencyMapping> = req
            .dependency_mappings
            .iter()
            .map(|m| (m.dep_key.as_str(), m))
            .collect();

        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let mut warnings = Vec::new();

        // Check target_workspace_id uniqueness inside write transaction
        let exists_ws: Option<(i64,)> =
            sqlx::query_as("SELECT 1 FROM workspaces WHERE workspace_id = ?")
                .bind(&target_ws_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if exists_ws.is_some() {
            return Err(TaskFlowError::Conflict(format!(
                "target workspace_id '{target_ws_id}' already exists"
            )));
        }

        // Decode remaining mutable workspace configuration fields strictly
        let mut pds_opt: Option<ProcessDataStoreConfig> =
            decode_opt_json_strict(&ws_map, "process_data_store_json")?;
        let mut auto_review_ov: Option<WorkspaceAutoReviewOverride> =
            decode_opt_json_strict(&ws_map, "auto_review_override_json")?;
        let mut acp_llm_ep: Option<String> =
            row_str(&ws_map, "acp_llm_endpoint_resource_id").map(str::to_string);
        let mut acp_llm_extra: Vec<String> =
            decode_opt_json_strict(&ws_map, "acp_llm_extra_endpoint_resource_ids_json")?
                .unwrap_or_default();

        // Authoritatively validate REBINDs & clear EVERY unmapped external ref (F-02)
        let (rebound_creds, _rebound_res, pending_creds) =
            Self::validate_and_rewrite_authoritative_deps_tx(
                &mut tx,
                &effective_dep_manifest,
                req,
                &mut git_source,
                &mut pds_opt,
                &mut auto_review_ov,
                &mut acp_llm_ep,
                &mut acp_llm_extra,
            )
            .await?;

        // Prepare workspace row
        set_row_opt_str(&mut ws_map, "workspace_id", Some(target_ws_id.clone()));
        if let Some(ref grp) = req.target_owner_group
            && !grp.trim().is_empty()
        {
            set_row_opt_str(&mut ws_map, "owner_group", Some(grp.trim().to_string()));
        }
        set_row_opt_str(&mut ws_map, "status", Some("UNBOUND".to_string()));
        set_row_opt_str(&mut ws_map, "assigned_node_id", None);
        ws_map.insert("current_epoch".into(), Value::from(0i64));
        set_row_opt_str(&mut ws_map, "instance_token", None);
        set_row_opt_str(&mut ws_map, "active_data_dir", None);
        ws_map.insert("data_repo_dirty_count".into(), Value::from(0i64));
        ws_map.insert("data_disk_used_mb".into(), Value::from(0i64));
        set_row_opt_str(&mut ws_map, "data_repos_state_json", None);
        set_row_opt_str(&mut ws_map, "node_synced_commit_sha", None);
        set_row_opt_str(&mut ws_map, "node_synced_resource_digest", None);
        set_row_opt_str(&mut ws_map, "node_synced_shared_context_digest", None);
        ws_map.insert("node_synced_governance_revision".into(), Value::from(0i64));
        ws_map.insert("governance_policy_revision".into(), Value::from(0i64));
        set_row_opt_str(&mut ws_map, "resource_bundle_digest", None);
        set_row_opt_str(&mut ws_map, "shared_context_digest", None);
        set_row_opt_str(
            &mut ws_map,
            "latest_manual_guard_runs_json",
            Some("[]".into()),
        );
        set_row_opt_str(&mut ws_map, "latest_manual_guard_runs_at", None);
        set_row_opt_str(&mut ws_map, "last_harvest_audit_json", None);
        set_row_opt_str(&mut ws_map, "last_harvest_audited_at", None);
        set_row_opt_str(&mut ws_map, "migrated_out_meta_json", None);
        set_row_opt_str(&mut ws_map, "last_diagnostic_snapshot_json", None);
        set_row_opt_str(&mut ws_map, "pending_interaction_json", None);
        ws_map.insert("runtime_seq".into(), Value::from(0i64));
        ws_map.insert("version".into(), Value::from(1i64));
        set_row_opt_str(&mut ws_map, "updated_at", Some(now.clone()));

        let resolved_head_sha =
            resolve_imported_head_commit_sha(row_str(&ws_map, "head_commit_sha"), git_refs);
        if let Some(ref head_sha) = resolved_head_sha {
            set_row_opt_str(&mut ws_map, "head_commit_sha", Some(head_sha.clone()));
        }
        set_row_opt_str(
            &mut ws_map,
            "git_source_json",
            Some(serde_json::to_string(&git_source).unwrap_or_else(|_| "{}".into())),
        );
        set_row_opt_str(
            &mut ws_map,
            "process_data_store_json",
            pds_opt.as_ref().and_then(|c| serde_json::to_string(c).ok()),
        );
        set_row_opt_str(&mut ws_map, "acp_llm_endpoint_resource_id", acp_llm_ep);
        set_row_opt_str(
            &mut ws_map,
            "acp_llm_extra_endpoint_resource_ids_json",
            if acp_llm_extra.is_empty() {
                None
            } else {
                serde_json::to_string(&acp_llm_extra).ok()
            },
        );
        set_row_opt_str(
            &mut ws_map,
            "auto_review_override_json",
            auto_review_ov
                .as_ref()
                .and_then(|ov| serde_json::to_string(ov).ok()),
        );
        if !pending_creds.is_empty() {
            set_row_opt_str(
                &mut ws_map,
                "portability_pending_creds_json",
                serde_json::to_string(&pending_creds).ok(),
            );
            set_row_opt_str(
                &mut ws_map,
                "last_error",
                Some(PORTABILITY_MISSING_CRED_ERROR.to_string()),
            );
            warnings.push(format!(
                "有 {} 项必填凭据暂未绑定；工作区已按 UNBOUND 落地，补齐凭据前无法启动",
                pending_creds.len()
            ));
        } else {
            set_row_opt_str(&mut ws_map, "portability_pending_creds_json", None);
        }

        // Remap workspace FK pointers
        if let Some(old_t) = row_str(&ws_map, "active_task_id").map(str::to_string)
            && let Some(new_t) = task_map.get(&old_t)
        {
            set_row_opt_str(&mut ws_map, "active_task_id", Some(new_t.clone()));
        }
        if let Some(old_i) = row_str(&ws_map, "active_item_id").map(str::to_string)
            && let Some(new_i) = item_map.get(&old_i)
        {
            set_row_opt_str(&mut ws_map, "active_item_id", Some(new_i.clone()));
        }
        let orig_head_state_id = row_str(&ws_map, "head_state_id").map(str::to_string);
        if let Some(ref old_s) = orig_head_state_id
            && let Some(new_s) = state_map.get(old_s)
        {
            set_row_opt_str(&mut ws_map, "head_state_id", Some(new_s.clone()));
        }

        // Resolve work_dir uniqueness (idx_workspaces_work_dir_ci)
        let orig_wd = row_str(&ws_map, "work_dir")
            .unwrap_or("")
            .trim()
            .to_string();
        let resolved_wd = match req.id_strategy {
            WorkspaceImportIdStrategy::KeepIds => {
                let candidate = if orig_wd.is_empty() {
                    target_ws_id.clone()
                } else {
                    orig_wd
                };
                let exists: Option<(i64,)> =
                    sqlx::query_as("SELECT 1 FROM workspaces WHERE LOWER(work_dir) = LOWER(?)")
                        .bind(&candidate)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(db_err)?;
                if exists.is_some() {
                    return Err(TaskFlowError::Conflict(format!(
                        "work_dir '{candidate}' already in use by another workspace"
                    )));
                }
                candidate
            }
            WorkspaceImportIdStrategy::RemapIds => {
                let mut candidate =
                    if orig_wd.is_empty() || orig_wd.eq_ignore_ascii_case(&origin_ws_id) {
                        target_ws_id.clone()
                    } else {
                        orig_wd
                    };
                let taken: Option<(i64,)> =
                    sqlx::query_as("SELECT 1 FROM workspaces WHERE LOWER(work_dir) = LOWER(?)")
                        .bind(&candidate)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(db_err)?;
                if taken.is_some() {
                    candidate = target_ws_id.clone();
                    let still_taken: Option<(i64,)> =
                        sqlx::query_as("SELECT 1 FROM workspaces WHERE LOWER(work_dir) = LOWER(?)")
                            .bind(&candidate)
                            .fetch_optional(&mut *tx)
                            .await
                            .map_err(db_err)?;
                    if still_taken.is_some() {
                        candidate = format!("{target_ws_id}-{}", short_hex(4));
                    }
                }
                candidate
            }
        };
        set_row_opt_str(&mut ws_map, "work_dir", Some(resolved_wd));

        // Insert workspace row first (FK parent)
        let ws_cols = table_columns_tx(&mut tx, "workspaces").await?;
        insert_row_map_tx(&mut tx, "workspaces", &ws_cols, &ws_map).await?;

        // Insert work_tasks
        let wt_cols = table_columns_tx(&mut tx, "work_tasks").await?;
        for r in &snapshot.work_tasks {
            let mut row = r.clone();
            set_row_opt_str(&mut row, "workspace_id", Some(target_ws_id.clone()));
            if let Some(old_t) = row_str(&row, "task_id").map(str::to_string)
                && let Some(new_t) = task_map.get(&old_t)
            {
                set_row_opt_str(&mut row, "task_id", Some(new_t.clone()));
            }
            insert_row_map_tx(&mut tx, "work_tasks", &wt_cols, &row).await?;
        }

        // Insert task_items (including 0033 superseded_by_item_id self-reference remap)
        let ti_cols = table_columns_tx(&mut tx, "task_items").await?;
        for r in &snapshot.task_items {
            let mut row = r.clone();
            set_row_opt_str(&mut row, "workspace_id", Some(target_ws_id.clone()));
            if let Some(old_i) = row_str(&row, "item_id").map(str::to_string)
                && let Some(new_i) = item_map.get(&old_i)
            {
                set_row_opt_str(&mut row, "item_id", Some(new_i.clone()));
            }
            if let Some(old_t) = row_str(&row, "task_id").map(str::to_string)
                && let Some(new_t) = task_map.get(&old_t)
            {
                set_row_opt_str(&mut row, "task_id", Some(new_t.clone()));
            }
            if let Some(old_sup) = row_str(&row, "superseded_by_item_id").map(str::to_string)
                && let Some(new_sup) = item_map.get(&old_sup)
            {
                set_row_opt_str(&mut row, "superseded_by_item_id", Some(new_sup.clone()));
            }
            if let Some(deps_raw) = row_str(&row, "depends_on_json")
                && let Ok(deps) = serde_json::from_str::<Vec<String>>(deps_raw)
            {
                let remapped: Vec<String> = deps
                    .into_iter()
                    .map(|d| item_map.get(&d).cloned().unwrap_or(d))
                    .collect();
                set_row_opt_str(
                    &mut row,
                    "depends_on_json",
                    Some(serde_json::to_string(&remapped).unwrap_or_else(|_| "[]".into())),
                );
            }
            insert_row_map_tx(&mut tx, "task_items", &ti_cols, &row).await?;
        }

        // Insert authoritative_workspace_states (align head anchor SHA with packaged_head_commit_sha)
        let st_cols = table_columns_tx(&mut tx, "authoritative_workspace_states").await?;
        for r in &snapshot.authoritative_workspace_states {
            let mut row = r.clone();
            let old_s = row_str(&row, "state_id").map(str::to_string);
            let is_head = orig_head_state_id.as_deref() == old_s.as_deref();
            set_row_opt_str(&mut row, "workspace_id", Some(target_ws_id.clone()));
            if let Some(ref os) = old_s
                && let Some(ns) = state_map.get(os)
            {
                set_row_opt_str(&mut row, "state_id", Some(ns.clone()));
            }
            if let Some(op) = row_str(&row, "parent_state_id").map(str::to_string)
                && let Some(np) = state_map.get(&op)
            {
                set_row_opt_str(&mut row, "parent_state_id", Some(np.clone()));
            }
            if let Some(ot) = row_str(&row, "trigger_task_id").map(str::to_string)
                && let Some(nt) = task_map.get(&ot)
            {
                set_row_opt_str(&mut row, "trigger_task_id", Some(nt.clone()));
            }
            if let Some(oi) = row_str(&row, "trigger_item_id").map(str::to_string)
                && let Some(ni) = item_map.get(&oi)
            {
                set_row_opt_str(&mut row, "trigger_item_id", Some(ni.clone()));
            }
            if is_head {
                if let Some(ref head_sha) = resolved_head_sha {
                    set_row_opt_str(&mut row, "git_commit_sha", Some(head_sha.clone()));
                }
                if let Some(resolved_branch) = resolve_imported_head_branch(
                    row_str(&row, "git_branch"),
                    resolved_head_sha.as_deref(),
                    git_refs,
                ) {
                    set_row_opt_str(&mut row, "git_branch", Some(resolved_branch));
                }
            }
            insert_row_map_tx(&mut tx, "authoritative_workspace_states", &st_cols, &row).await?;
        }

        // Insert workspace_queued_turns (only QUEUED)
        let qt_cols = table_columns_tx(&mut tx, "workspace_queued_turns").await?;
        for r in &snapshot.workspace_queued_turns {
            let mut row = r.clone();
            set_row_opt_str(&mut row, "workspace_id", Some(target_ws_id.clone()));
            if req.id_strategy == WorkspaceImportIdStrategy::RemapIds
                && let Some(old_q) = row_str(&row, "queue_id").map(str::to_string)
            {
                let new_q = format!("QTR-{}", short_hex(8));
                id_remap.insert(old_q, new_q.clone());
                set_row_opt_str(&mut row, "queue_id", Some(new_q));
            }
            set_row_opt_str(&mut row, "target_node_id", None);
            insert_row_map_tx(&mut tx, "workspace_queued_turns", &qt_cols, &row).await?;
        }

        // Insert workspace_review_cycles
        let rc_cols = table_columns_tx(&mut tx, "workspace_review_cycles").await?;
        for r in &snapshot.workspace_review_cycles {
            let mut row = r.clone();
            set_row_opt_str(&mut row, "workspace_id", Some(target_ws_id.clone()));
            if req.id_strategy == WorkspaceImportIdStrategy::RemapIds
                && let Some(old_c) = row_str(&row, "cycle_id").map(str::to_string)
            {
                let new_c = format!("RCY-{}", short_hex(12));
                id_remap.insert(old_c, new_c.clone());
                set_row_opt_str(&mut row, "cycle_id", Some(new_c));
            }
            if let Some(ov) = row_str(&row, "source_task_id").map(str::to_string)
                && let Some(nv) = task_map.get(&ov)
            {
                set_row_opt_str(&mut row, "source_task_id", Some(nv.clone()));
            }
            for fk in [
                "source_item_id",
                "current_review_item_id",
                "current_remediate_item_id",
            ] {
                if let Some(ov) = row_str(&row, fk).map(str::to_string)
                    && let Some(nv) = item_map.get(&ov)
                {
                    set_row_opt_str(&mut row, fk, Some(nv.clone()));
                }
            }
            if let Some(ov) = row_str(&row, "source_draft_id").map(str::to_string)
                && let Some(nv) = draft_map.get(&ov)
            {
                set_row_opt_str(&mut row, "source_draft_id", Some(nv.clone()));
            }
            insert_row_map_tx(&mut tx, "workspace_review_cycles", &rc_cols, &row).await?;
        }

        // Insert workspace_managed_subsessions
        let ms_cols = table_columns_tx(&mut tx, "workspace_managed_subsessions").await?;
        for r in &snapshot.workspace_managed_subsessions {
            let mut row = r.clone();
            set_row_opt_str(&mut row, "workspace_id", Some(target_ws_id.clone()));
            if req.id_strategy == WorkspaceImportIdStrategy::RemapIds
                && let Some(old_s) = row_str(&row, "subsession_id").map(str::to_string)
            {
                let new_s = format!("SUB-{}", short_hex(8));
                id_remap.insert(old_s, new_s.clone());
                set_row_opt_str(&mut row, "subsession_id", Some(new_s));
            }
            if let Some(ov) = row_str(&row, "task_id").map(str::to_string)
                && let Some(nv) = task_map.get(&ov)
            {
                set_row_opt_str(&mut row, "task_id", Some(nv.clone()));
            }
            for fk in ["item_id", "review_item_id"] {
                if let Some(ov) = row_str(&row, fk).map(str::to_string)
                    && let Some(nv) = item_map.get(&ov)
                {
                    set_row_opt_str(&mut row, fk, Some(nv.clone()));
                }
            }
            insert_row_map_tx(&mut tx, "workspace_managed_subsessions", &ms_cols, &row).await?;
        }

        // Insert draft_entries (preserving DISPATCHED/AWAITING_REVIEW status verbatim!)
        let dr_cols = table_columns_tx(&mut tx, "draft_entries").await?;
        for r in &snapshot.draft_entries {
            let mut row = r.clone();
            if let Some(old_d) = row_str(&row, "draft_id").map(str::to_string)
                && let Some(new_d) = draft_map.get(&old_d)
            {
                set_row_opt_str(&mut row, "draft_id", Some(new_d.clone()));
            }
            // Clear cluster-local ingest token FK/dedup key; under RemapIds clear external_ref too
            // so unique dedup indexes never collide on same-cluster clones.
            set_row_opt_str(&mut row, "source_token_id", None);
            if req.id_strategy == WorkspaceImportIdStrategy::RemapIds {
                set_row_opt_str(&mut row, "external_ref", None);
            }
            if row_str(&row, "matched_workspace_id") == Some(origin_ws_id.as_str()) {
                set_row_opt_str(&mut row, "matched_workspace_id", Some(target_ws_id.clone()));
            } else {
                set_row_opt_str(&mut row, "matched_workspace_id", None);
            }
            if row_str(&row, "dispatched_workspace_id") == Some(origin_ws_id.as_str()) {
                set_row_opt_str(
                    &mut row,
                    "dispatched_workspace_id",
                    Some(target_ws_id.clone()),
                );
            } else {
                set_row_opt_str(&mut row, "dispatched_workspace_id", None);
            }
            if let Some(ot) = row_str(&row, "dispatched_task_id").map(str::to_string) {
                if !exported_task_ids.contains(&ot) {
                    set_row_opt_str(&mut row, "dispatched_task_id", None);
                } else if let Some(nt) = task_map.get(&ot) {
                    set_row_opt_str(&mut row, "dispatched_task_id", Some(nt.clone()));
                }
            }
            for fk in ["dispatched_item_id", "main_review_item_id"] {
                if let Some(oi) = row_str(&row, fk).map(str::to_string) {
                    if !exported_item_ids.contains(&oi) {
                        set_row_opt_str(&mut row, fk, None);
                    } else if let Some(ni) = item_map.get(&oi) {
                        set_row_opt_str(&mut row, fk, Some(ni.clone()));
                    }
                }
            }
            if let Some(om) = row_str(&row, "merged_into_draft_id").map(str::to_string) {
                if !exported_draft_ids.contains(&om) {
                    set_row_opt_str(&mut row, "merged_into_draft_id", None);
                } else if let Some(nm) = draft_map.get(&om) {
                    set_row_opt_str(&mut row, "merged_into_draft_id", Some(nm.clone()));
                }
            }
            insert_row_map_tx(&mut tx, "draft_entries", &dr_cols, &row).await?;
        }

        // Insert draft_attachments and reuse precomputed file copy plan
        let da_cols = table_columns_tx(&mut tx, "draft_attachments").await?;
        let att_plans = plan.att_plans.clone();
        for r in &snapshot.draft_attachments {
            let mut row = r.clone();
            let old_draft = row_str(&row, "draft_id").unwrap_or("").to_string();
            let new_draft = draft_map
                .get(&old_draft)
                .cloned()
                .unwrap_or_else(|| old_draft.clone());
            set_row_opt_str(&mut row, "draft_id", Some(new_draft.clone()));
            if req.id_strategy == WorkspaceImportIdStrategy::RemapIds
                && let Some(old_a) = row_str(&row, "attachment_id").map(str::to_string)
            {
                let new_a = format!("ATT-{}", short_hex(8));
                id_remap.insert(old_a, new_a.clone());
                set_row_opt_str(&mut row, "attachment_id", Some(new_a));
            }
            if row_str(&row, "handover_workspace_id") == Some(origin_ws_id.as_str()) {
                set_row_opt_str(
                    &mut row,
                    "handover_workspace_id",
                    Some(target_ws_id.clone()),
                );
            } else {
                set_row_opt_str(&mut row, "handover_workspace_id", None);
            }
            if let Some(old_rel) = row_str(&row, "storage_rel_path").map(str::to_string)
                && !old_rel.is_empty()
            {
                let file_name = old_rel.rsplit('/').next().unwrap_or(&old_rel);
                let new_rel = if new_draft != old_draft {
                    format!("{new_draft}/{file_name}")
                } else {
                    old_rel.clone()
                };
                set_row_opt_str(&mut row, "storage_rel_path", Some(new_rel));
            }
            insert_row_map_tx(&mut tx, "draft_attachments", &da_cols, &row).await?;
        }

        // Insert 0032 OPEN non-SELF_INSPECTION soft todos
        let td_cols = table_columns_tx(&mut tx, "workspace_todos").await?;
        for r in &snapshot.workspace_todos {
            let mut row = r.clone();
            set_row_opt_str(&mut row, "workspace_id", Some(target_ws_id.clone()));
            if req.id_strategy == WorkspaceImportIdStrategy::RemapIds
                && let Some(old_td) = row_str(&row, "todo_id").map(str::to_string)
            {
                let new_td = format!("TDO-{}", short_hex(8));
                id_remap.insert(old_td, new_td.clone());
                set_row_opt_str(&mut row, "todo_id", Some(new_td));
            }
            if let Some(ot) = row_str(&row, "task_id").map(str::to_string)
                && let Some(nt) = task_map.get(&ot)
            {
                set_row_opt_str(&mut row, "task_id", Some(nt.clone()));
            }
            if let Some(oi) = row_str(&row, "item_id").map(str::to_string)
                && let Some(ni) = item_map.get(&oi)
            {
                set_row_opt_str(&mut row, "item_id", Some(ni.clone()));
            }
            if let Some(od) = row_str(&row, "draft_id").map(str::to_string)
                && let Some(nd) = draft_map.get(&od)
            {
                set_row_opt_str(&mut row, "draft_id", Some(nd.clone()));
            }
            insert_row_map_tx(&mut tx, "workspace_todos", &td_cols, &row).await?;
        }

        // Reset v2.13 workspace_context_exports draft (enabled=0, visibility=DISABLED, revisions=0)
        if let Some(ref exp_draft) = snapshot.context_export_draft {
            sqlx::query(
                r#"
                INSERT INTO workspace_context_exports (
                    workspace_id, enabled, visibility, allowed_consumer_workspace_ids_json,
                    export_globs_json, include_delivery_summary, summary_max_entries,
                    export_revision, last_content_digest, updated_at,
                    files_export_revision, last_files_content_digest, exclude_globs_json
                ) VALUES (?, 0, 'DISABLED', '[]', ?, ?, ?, 0, NULL, ?, 0, NULL, ?)
                "#,
            )
            .bind(&target_ws_id)
            .bind(&exp_draft.export_globs_json)
            .bind(exp_draft.include_delivery_summary)
            .bind(exp_draft.summary_max_entries)
            .bind(&now)
            .bind(&exp_draft.exclude_globs_json)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        // Recreate rebound Credential (DIRECT_CREDENTIAL), SharedResource, GovernanceProfile,
        // SharedKnowledgePack, and UpstreamWorkspaceExport bindings
        for dep in &effective_dep_manifest.items {
            let Some(mapping) = mapping_by_key.get(dep.dep_key.as_str()).copied() else {
                continue;
            };
            if mapping.action != PortabilityDepAction::Rebind {
                continue;
            }
            let target_ref = mapping
                .target_ref_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            match dep.kind {
                Some(PortabilityDependencyKind::Credential)
                    if dep
                        .usage_sites
                        .iter()
                        .any(|s| s == "workspace_resource_bindings") =>
                {
                    if let Some(cred_ref) = rebound_creds.get(&dep.dep_key) {
                        let clean_cid =
                            parse_credential_ref_id(cred_ref).unwrap_or(cred_ref.as_str());
                        let meta_obj = dep.binding_meta.as_ref().and_then(Value::as_object);
                        let note_fallback = meta_obj
                            .and_then(|m| m.get("read_only_note"))
                            .and_then(Value::as_str);
                        let entries: Vec<(Value, Option<String>)> = if let Some(arr) = meta_obj
                            .and_then(|m| m.get("resource_bindings"))
                            .and_then(Value::as_array)
                            && !arr.is_empty()
                        {
                            arr.iter()
                                .map(|entry| {
                                    let mut tgt = entry
                                        .get("target")
                                        .cloned()
                                        .unwrap_or_else(|| serde_json::json!({}));
                                    if !tgt.is_object() {
                                        tgt = serde_json::json!({});
                                    }
                                    if let Some(obj) = tgt.as_object_mut() {
                                        obj.insert(
                                            "credential_id".to_string(),
                                            Value::String(clean_cid.to_string()),
                                        );
                                        if !obj
                                            .get("alias")
                                            .and_then(Value::as_str)
                                            .is_some_and(|s| !s.trim().is_empty())
                                        {
                                            obj.insert(
                                                "alias".to_string(),
                                                Value::String(clean_cid.to_string()),
                                            );
                                        }
                                    }
                                    let note = entry
                                        .get("read_only_note")
                                        .and_then(Value::as_str)
                                        .map(str::to_string);
                                    (tgt, note)
                                })
                                .collect()
                        } else {
                            vec![(
                                serde_json::json!({
                                    "credential_id": clean_cid,
                                    "alias": clean_cid,
                                }),
                                note_fallback.map(str::to_string),
                            )]
                        };
                        for (tgt_val, note) in entries {
                            let target_json = tgt_val.to_string();
                            let bid = format!("WRB-{}", short_hex(8));
                            sqlx::query(
                                "INSERT INTO workspace_resource_bindings (binding_id, workspace_id, mode, target_json, read_only_note, created_at, updated_at) VALUES (?, ?, 'DIRECT_CREDENTIAL', ?, ?, ?, ?)",
                            )
                            .bind(&bid)
                            .bind(&target_ws_id)
                            .bind(&target_json)
                            .bind(note.as_deref())
                            .bind(&now)
                            .bind(&now)
                            .execute(&mut *tx)
                            .await
                            .map_err(db_err)?;
                        }
                    }
                }
                Some(PortabilityDependencyKind::SharedResource) => {
                    if let Some(meta) = dep.binding_meta.as_ref().and_then(Value::as_object)
                        && let Some(mode) = meta.get("mode").and_then(Value::as_str)
                        && let Some(tgt_res) = target_ref
                    {
                        let target_json = if mode.eq_ignore_ascii_case("DIRECT_RESOURCE") {
                            let mut tgt_val = meta
                                .get("target")
                                .cloned()
                                .unwrap_or_else(|| serde_json::json!({}));
                            if !tgt_val.is_object() {
                                tgt_val = serde_json::json!({});
                            }
                            if let Some(obj) = tgt_val.as_object_mut() {
                                obj.insert(
                                    "resource_id".to_string(),
                                    Value::String(tgt_res.to_string()),
                                );
                            }
                            tgt_val.to_string()
                        } else {
                            meta.get("target")
                                .cloned()
                                .unwrap_or(Value::Object(Default::default()))
                                .to_string()
                        };
                        let read_only_note = meta.get("read_only_note").and_then(Value::as_str);
                        let bid = format!("WRB-{}", short_hex(8));
                        sqlx::query(
                            "INSERT INTO workspace_resource_bindings (binding_id, workspace_id, mode, target_json, read_only_note, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        )
                        .bind(&bid)
                        .bind(&target_ws_id)
                        .bind(mode)
                        .bind(&target_json)
                        .bind(read_only_note)
                        .bind(&now)
                        .bind(&now)
                        .execute(&mut *tx)
                        .await
                        .map_err(db_err)?;
                    }
                }
                Some(PortabilityDependencyKind::GovernanceProfile) => {
                    let Some(tgt_pid) = target_ref else {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "REBIND for governance profile '{}' requires target_ref_id",
                            dep.dep_key
                        )));
                    };
                    let found: Option<(String,)> = sqlx::query_as(
                        "SELECT profile_id FROM governance_profiles WHERE profile_id = ? OR slug = ?",
                    )
                    .bind(tgt_pid)
                    .bind(tgt_pid)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    let resolved_pid = found.map(|f| f.0).ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!(
                            "target governance profile '{tgt_pid}' not found"
                        ))
                    })?;
                    let meta = dep.binding_meta.as_ref().and_then(Value::as_object);
                    let bid = format!("WGB-{}", short_hex(8));
                    sqlx::query(
                        r#"
                        INSERT INTO workspace_governance_bindings (
                            binding_id, workspace_id, profile_id, version_mode, pinned_revision,
                            enabled, disabled_guard_rule_ids_json, extra_charter_rules_json,
                            sort_order, created_at, updated_at, guard_overrides_json, extra_guard_rules_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        "#,
                    )
                    .bind(&bid)
                    .bind(&target_ws_id)
                    .bind(&resolved_pid)
                    .bind(
                        meta.and_then(|m| m.get("version_mode"))
                            .and_then(Value::as_str)
                            .unwrap_or("FOLLOW_LATEST"),
                    )
                    .bind(
                        meta.and_then(|m| m.get("pinned_revision"))
                            .and_then(Value::as_i64),
                    )
                    .bind(
                        meta.and_then(|m| m.get("enabled"))
                            .and_then(Value::as_i64)
                            .unwrap_or(1),
                    )
                    .bind(
                        meta.and_then(|m| m.get("disabled_guard_rule_ids_json"))
                            .and_then(Value::as_str)
                            .unwrap_or("[]"),
                    )
                    .bind(
                        meta.and_then(|m| m.get("extra_charter_rules_json"))
                            .and_then(Value::as_str)
                            .unwrap_or("[]"),
                    )
                    .bind(
                        meta.and_then(|m| m.get("sort_order"))
                            .and_then(Value::as_i64)
                            .unwrap_or(0),
                    )
                    .bind(&now)
                    .bind(&now)
                    .bind(
                        meta.and_then(|m| m.get("guard_overrides_json"))
                            .and_then(Value::as_str)
                            .unwrap_or("[]"),
                    )
                    .bind(
                        meta.and_then(|m| m.get("extra_guard_rules_json"))
                            .and_then(Value::as_str)
                            .unwrap_or("[]"),
                    )
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }
                Some(
                    PortabilityDependencyKind::SharedKnowledgePack
                    | PortabilityDependencyKind::UpstreamWorkspaceExport,
                ) => {
                    let Some(tgt_ref) = target_ref else {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "REBIND for shared context '{}' requires target_ref_id",
                            dep.dep_key
                        )));
                    };
                    let meta = dep.binding_meta.as_ref().and_then(Value::as_object);
                    let src_kind = meta
                        .and_then(|m| m.get("source_kind"))
                        .and_then(Value::as_str)
                        .unwrap_or("KNOWLEDGE_PACK");
                    let resolved_ref = if src_kind == "KNOWLEDGE_PACK" {
                        let found: Option<(String,)> = sqlx::query_as(
                            "SELECT pack_id FROM shared_knowledge_packs WHERE pack_id = ? OR slug = ?",
                        )
                        .bind(tgt_ref)
                        .bind(tgt_ref)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(db_err)?;
                        found.map(|f| f.0).ok_or_else(|| {
                            TaskFlowError::InvalidRequest(format!(
                                "target shared knowledge pack '{tgt_ref}' not found"
                            ))
                        })?
                    } else {
                        let found: Option<(String,)> = sqlx::query_as(
                            "SELECT workspace_id FROM workspaces WHERE workspace_id = ?",
                        )
                        .bind(tgt_ref)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(db_err)?;
                        found.map(|f| f.0).ok_or_else(|| {
                            TaskFlowError::InvalidRequest(format!(
                                "target upstream workspace '{tgt_ref}' not found"
                            ))
                        })?
                    };
                    let alias = meta
                        .and_then(|m| m.get("alias"))
                        .and_then(Value::as_str)
                        .unwrap_or(&resolved_ref);
                    let bid = format!("WSC-{}", short_hex(8));
                    sqlx::query(
                        r#"
                        INSERT INTO workspace_shared_context_bindings (
                            binding_id, workspace_id, alias, source_kind, source_ref_id,
                            source_spec_json, match_keywords_json, sort_order, read_only_notice,
                            created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        "#,
                    )
                    .bind(&bid)
                    .bind(&target_ws_id)
                    .bind(alias)
                    .bind(src_kind)
                    .bind(&resolved_ref)
                    .bind(
                        meta.and_then(|m| m.get("source_spec_json"))
                            .and_then(Value::as_str)
                            .unwrap_or("{}"),
                    )
                    .bind(
                        meta.and_then(|m| m.get("match_keywords_json"))
                            .and_then(Value::as_str)
                            .unwrap_or("[]"),
                    )
                    .bind(
                        meta.and_then(|m| m.get("sort_order"))
                            .and_then(Value::as_i64)
                            .unwrap_or(0),
                    )
                    .bind(
                        meta.and_then(|m| m.get("read_only_notice"))
                            .and_then(Value::as_str),
                    )
                    .bind(&now)
                    .bind(&now)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }
                _ => {}
            }
        }

        // Recompute resource_bundle_digest and governance_policy_revision after bindings are rebuilt (F-07)
        self.recompute_workspace_digest_tx(&mut tx, &target_ws_id)
            .await?;
        let (active_gov_count,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(1)
            FROM workspace_governance_bindings b
            JOIN governance_profiles p ON p.profile_id = b.profile_id
            WHERE b.workspace_id = ? AND b.enabled != 0 AND p.enabled != 0
            "#,
        )
        .bind(&target_ws_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        if active_gov_count > 0 {
            sqlx::query(
                "UPDATE workspaces SET governance_policy_revision = 1, updated_at = ? WHERE workspace_id = ?",
            )
            .bind(&now)
            .bind(&target_ws_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        if fail_after_insert_for_test {
            return Err(TaskFlowError::Internal(
                "injected SQLite rollback failure for portability atomicity test".into(),
            ));
        }

        tx.commit().await.map_err(db_err)?;
        let ws = self.get_workspace(&target_ws_id).await?;
        Ok((ws, id_remap, pending_creds, att_plans, warnings))
    }
}

fn resolve_imported_head_commit_sha(
    snapshot_head_sha: Option<&str>,
    git_refs: &ExportGitRefs,
) -> Option<String> {
    let snap = snapshot_head_sha.map(str::trim).filter(|s| !s.is_empty());
    let pkg = git_refs
        .packaged_head_commit_sha
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let orig = git_refs
        .original_head_commit_sha
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match pkg {
        Some(pkg_sha) => {
            if let Some(snap_sha) = snap
                && orig.is_some_and(|o| o.eq_ignore_ascii_case(pkg_sha))
                && !pkg_sha.eq_ignore_ascii_case(snap_sha)
                && git_refs
                    .branches
                    .values()
                    .any(|oid| oid.trim().eq_ignore_ascii_case(snap_sha))
            {
                Some(snap_sha.to_string())
            } else {
                Some(pkg_sha.to_string())
            }
        }
        None => snap.map(str::to_string),
    }
}

fn resolve_imported_head_branch(
    existing_branch: Option<&str>,
    resolved_head_sha: Option<&str>,
    git_refs: &ExportGitRefs,
) -> Option<String> {
    let existing = existing_branch.map(str::trim).filter(|s| !s.is_empty());
    if git_refs.branches.is_empty() {
        return existing.map(str::to_string);
    }
    if let Some(br) = existing
        && git_refs
            .branches
            .get(&format!("refs/heads/{br}"))
            .is_some_and(|oid| {
                resolved_head_sha.is_none_or(|sha| oid.trim().eq_ignore_ascii_case(sha))
            })
    {
        return Some(br.to_string());
    }
    if let Some(sha) = resolved_head_sha {
        let def_br = git_refs.default_branch.trim();
        if !def_br.is_empty()
            && git_refs
                .branches
                .get(&format!("refs/heads/{def_br}"))
                .is_some_and(|oid| oid.trim().eq_ignore_ascii_case(sha))
        {
            return Some(def_br.to_string());
        }
        for (refname, oid) in &git_refs.branches {
            if let Some(br) = refname.strip_prefix("refs/heads/")
                && oid.trim().eq_ignore_ascii_case(sha)
            {
                return Some(br.to_string());
            }
        }
    }
    existing.map(str::to_string)
}

fn collect_secret_strings_from_value(val: &Value, out: &mut Vec<String>) {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.len() >= 6 {
                out.push(trimmed.to_string());
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                let kl = k.to_ascii_lowercase();
                if kl.contains("token")
                    || kl.contains("secret")
                    || kl.contains("key")
                    || kl.contains("pass")
                    || kl.contains("auth")
                    || kl.contains("value")
                {
                    collect_secret_strings_from_value(v, out);
                }
            }
        }
        Value::Array(arr) => {
            for item in arr {
                collect_secret_strings_from_value(item, out);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_imported_head_preserves_epoch_state_and_supports_legacy_and_snapshot_bundles() {
        let c1 = "1111111111111111111111111111111111111111";
        let c47 = "4747474747474747474747474747474747474747";
        let pkg = "9999999999999999999999999999999999999999";

        // 1. Normal FullHistory: epoch branch & authoritative SHA preserved.
        let mut full_branches = BTreeMap::new();
        full_branches.insert("refs/heads/master".to_string(), c1.to_string());
        full_branches.insert("refs/heads/ws/WS-DEMO/epoch-1".to_string(), c47.to_string());
        let full_refs = ExportGitRefs {
            default_branch: "ws/WS-DEMO/epoch-1".to_string(),
            original_head_commit_sha: Some(c47.to_string()),
            packaged_head_commit_sha: Some(c47.to_string()),
            branches: full_branches.clone(),
            tags: BTreeMap::new(),
        };
        let resolved_full = resolve_imported_head_commit_sha(Some(c47), &full_refs);
        assert_eq!(resolved_full.as_deref(), Some(c47));
        assert_eq!(
            resolve_imported_head_branch(
                Some("ws/WS-DEMO/epoch-1"),
                resolved_full.as_deref(),
                &full_refs,
            )
            .as_deref(),
            Some("ws/WS-DEMO/epoch-1")
        );

        // 2. Legacy FullHistory: packaged_head == original_head == master rev=1 while snapshot head
        //    (rev=47) exists in branches -> recovers rev=47 and preserves epoch branch.
        let legacy_refs = ExportGitRefs {
            default_branch: "master".to_string(),
            original_head_commit_sha: Some(c1.to_string()),
            packaged_head_commit_sha: Some(c1.to_string()),
            branches: full_branches,
            tags: BTreeMap::new(),
        };
        let resolved_legacy = resolve_imported_head_commit_sha(Some(c47), &legacy_refs);
        assert_eq!(resolved_legacy.as_deref(), Some(c47));
        assert_eq!(
            resolve_imported_head_branch(
                Some("ws/WS-DEMO/epoch-1"),
                resolved_legacy.as_deref(),
                &legacy_refs,
            )
            .as_deref(),
            Some("ws/WS-DEMO/epoch-1")
        );

        // 3. HeadSnapshot: packaged_head != original_head and only master ref exists -> aligns SHA
        //    to packaged_head and rewrites branch to master.
        let mut snap_branches = BTreeMap::new();
        snap_branches.insert("refs/heads/master".to_string(), pkg.to_string());
        let snap_refs = ExportGitRefs {
            default_branch: "master".to_string(),
            original_head_commit_sha: Some(c47.to_string()),
            packaged_head_commit_sha: Some(pkg.to_string()),
            branches: snap_branches,
            tags: BTreeMap::new(),
        };
        let resolved_snap = resolve_imported_head_commit_sha(Some(c47), &snap_refs);
        assert_eq!(resolved_snap.as_deref(), Some(pkg));
        assert_eq!(
            resolve_imported_head_branch(
                Some("ws/WS-DEMO/epoch-1"),
                resolved_snap.as_deref(),
                &snap_refs,
            )
            .as_deref(),
            Some("master")
        );
    }
}
