use crate::repo::{TaskFlowRepo, db_err, now_utc_str};
use sqlx::{FromRow, Sqlite, Transaction};
use std::collections::BTreeSet;
use taskflow_proto::{
    CreateSharedKnowledgePackRequest, DEFAULT_EXPORT_SUMMARY_ENTRIES,
    DiscoverSharedContextResponse, DiscoverSharedKnowledgePackItem, DiscoverWorkspaceExportItem,
    KnowledgeVisibility, MAX_EXPORT_EXCLUDE_GLOBS, MAX_EXPORT_SUMMARY_ENTRIES,
    MAX_KNOWLEDGE_PACK_ENTRIES, MAX_KNOWLEDGE_PACK_TOTAL_BYTES, MAX_WORKSPACE_SHARED_BINDINGS,
    SharedContextBindingSource, SharedKnowledgeEntry, SharedKnowledgeEntryInput,
    SharedKnowledgePack, SharedKnowledgePackReference, SharedKnowledgePackRevision,
    SharedVersionMode, TaskFlowError, TaskFlowResult, UpdateSharedKnowledgePackRequest,
    UpdateWorkspaceContextExportRequest, WorkspaceContextExportPolicy, WorkspaceExportVisibility,
    WorkspaceSharedContextBinding, WorkspaceSharedContextBindingInput, compute_sha256_hex,
    is_export_visible_to_workspace, is_exportable_workspace_path, is_pack_visible_to_workspace,
    normalize_and_validate_shared_entry_path, validate_and_normalize_match_keywords,
    validate_export_glob, validate_pinned_commit_sha, validate_shared_alias, validate_shared_slug,
    validate_shared_text_bytes,
};
use uuid::Uuid;

fn json_err(e: serde_json::Error) -> TaskFlowError {
    TaskFlowError::Internal(format!("json serialize failed: {e}"))
}

#[derive(FromRow)]
struct KnowledgePackRow {
    pack_id: String,
    slug: String,
    name: String,
    owner_group: String,
    tags_json: String,
    description: String,
    visibility: String,
    allowed_workspace_ids_json: String,
    revision: i64,
    entries_json: String,
    bound_workspace_count: i64,
    origin_metadata_json: Option<String>,
    auto_attach_rules_json: Option<String>,
    created_at: String,
    updated_at: String,
}

impl KnowledgePackRow {
    fn into_model(self) -> TaskFlowResult<SharedKnowledgePack> {
        let visibility = KnowledgeVisibility::parse(&self.visibility).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "corrupt shared knowledge pack visibility '{}' for {}",
                self.visibility, self.pack_id
            ))
        })?;
        let tags: Vec<String> = serde_json::from_str(&self.tags_json).unwrap_or_default();
        let allowed_workspace_ids: Vec<String> =
            serde_json::from_str(&self.allowed_workspace_ids_json).unwrap_or_default();
        let entries: Vec<SharedKnowledgeEntry> =
            serde_json::from_str(&self.entries_json).map_err(|e| {
                TaskFlowError::Internal(format!(
                    "corrupt shared knowledge pack entries_json for {}: {e}",
                    self.pack_id
                ))
            })?;
        let origin_metadata = self
            .origin_metadata_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<taskflow_proto::SharedPackOriginMetadata>(s).ok());
        let auto_attach_rules = self
            .auto_attach_rules_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<taskflow_proto::AutoAttachRules>(s).ok());
        Ok(SharedKnowledgePack {
            pack_id: self.pack_id,
            slug: self.slug,
            name: self.name,
            owner_group: self.owner_group,
            tags,
            description: self.description,
            visibility,
            allowed_workspace_ids,
            revision: self.revision,
            entries,
            bound_workspace_count: self.bound_workspace_count.max(0) as u64,
            origin_metadata,
            auto_attach_rules,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(FromRow)]
struct KnowledgePackRevisionRow {
    pack_id: String,
    revision: i64,
    name: String,
    visibility: String,
    allowed_workspace_ids_json: String,
    entries_json: String,
    content_digest: String,
    created_at: String,
}

impl KnowledgePackRevisionRow {
    fn into_model(self) -> TaskFlowResult<SharedKnowledgePackRevision> {
        let visibility = KnowledgeVisibility::parse(&self.visibility).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "corrupt shared knowledge revision visibility '{}' for {} r{}",
                self.visibility, self.pack_id, self.revision
            ))
        })?;
        let allowed_workspace_ids: Vec<String> =
            serde_json::from_str(&self.allowed_workspace_ids_json).unwrap_or_default();
        let entries: Vec<SharedKnowledgeEntry> =
            serde_json::from_str(&self.entries_json).map_err(|e| {
                TaskFlowError::Internal(format!(
                    "corrupt shared knowledge revision entries_json for {} r{}: {e}",
                    self.pack_id, self.revision
                ))
            })?;
        Ok(SharedKnowledgePackRevision {
            pack_id: self.pack_id,
            revision: self.revision,
            name: self.name,
            visibility,
            allowed_workspace_ids,
            entries,
            content_digest: self.content_digest,
            created_at: self.created_at,
        })
    }
}

#[derive(FromRow)]
struct WorkspaceExportRow {
    enabled: i64,
    visibility: String,
    allowed_consumer_workspace_ids_json: String,
    export_globs_json: String,
    exclude_globs_json: String,
    include_delivery_summary: i64,
    summary_max_entries: i64,
    export_revision: i64,
    last_content_digest: Option<String>,
    files_export_revision: i64,
    last_files_content_digest: Option<String>,
    data_repo_exports_json: String,
    data_export_revision: i64,
    last_data_content_digest: Option<String>,
    data_export_snapshot_json: String,
}

impl WorkspaceExportRow {
    fn into_model(self) -> WorkspaceContextExportPolicy {
        let visibility = WorkspaceExportVisibility::parse(&self.visibility)
            .unwrap_or(WorkspaceExportVisibility::Disabled);
        let allowed_consumer_workspace_ids: Vec<String> =
            serde_json::from_str(&self.allowed_consumer_workspace_ids_json).unwrap_or_default();
        let export_globs: Vec<String> =
            serde_json::from_str(&self.export_globs_json).unwrap_or_default();
        let exclude_globs: Vec<String> =
            serde_json::from_str(&self.exclude_globs_json).unwrap_or_default();
        let data_repo_exports: Vec<taskflow_proto::DataRepoExportRule> =
            serde_json::from_str(&self.data_repo_exports_json).unwrap_or_default();
        let data_export_snapshots: Vec<taskflow_proto::DataRepoExportSnapshot> =
            serde_json::from_str(&self.data_export_snapshot_json).unwrap_or_default();
        let summary_max_entries = if self.summary_max_entries <= 0 {
            DEFAULT_EXPORT_SUMMARY_ENTRIES
        } else {
            (self.summary_max_entries as u32).clamp(1, MAX_EXPORT_SUMMARY_ENTRIES)
        };
        let export_revision = self.export_revision.max(0);
        let files_export_revision = if self.files_export_revision > 0 {
            self.files_export_revision
        } else {
            export_revision
        };
        WorkspaceContextExportPolicy {
            enabled: self.enabled != 0,
            visibility,
            allowed_consumer_workspace_ids,
            export_globs,
            exclude_globs,
            include_delivery_summary: self.include_delivery_summary != 0,
            summary_max_entries,
            export_revision,
            last_content_digest: self.last_content_digest,
            files_export_revision,
            last_files_content_digest: self.last_files_content_digest,
            data_repo_exports,
            data_export_revision: self.data_export_revision.max(0),
            last_data_content_digest: self.last_data_content_digest,
            data_export_snapshots,
        }
    }
}

#[derive(FromRow)]
struct SharedBindingRow {
    binding_id: String,
    workspace_id: String,
    alias: String,
    source_spec_json: String,
    match_keywords_json: String,
    sort_order: i64,
    read_only_notice: Option<String>,
    created_at: String,
    updated_at: String,
}

impl SharedBindingRow {
    fn into_model(self) -> TaskFlowResult<WorkspaceSharedContextBinding> {
        let source: SharedContextBindingSource = serde_json::from_str(&self.source_spec_json)
            .map_err(|e| {
                TaskFlowError::Internal(format!(
                    "corrupt shared binding source_spec_json for {}: {e}",
                    self.binding_id
                ))
            })?;
        let match_keywords: Vec<String> =
            serde_json::from_str(&self.match_keywords_json).unwrap_or_default();
        Ok(WorkspaceSharedContextBinding {
            binding_id: self.binding_id,
            workspace_id: self.workspace_id,
            alias: self.alias,
            source,
            match_keywords,
            sort_order: self.sort_order as i32,
            read_only_notice: self.read_only_notice,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(FromRow)]
struct PackRefRow {
    workspace_id: String,
    workspace_name: String,
    binding_id: String,
    alias: String,
    source_spec_json: String,
    updated_at: String,
}

fn normalize_string_list(items: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for raw in items {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            out.push(trimmed.to_string());
        }
    }
    out
}

fn validate_pack_entries(
    inputs: &[SharedKnowledgeEntryInput],
    now: &str,
) -> TaskFlowResult<Vec<SharedKnowledgeEntry>> {
    if inputs.len() > MAX_KNOWLEDGE_PACK_ENTRIES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "knowledge pack exceeds max entry count ({} > {MAX_KNOWLEDGE_PACK_ENTRIES})",
            inputs.len()
        )));
    }
    let mut entries = Vec::with_capacity(inputs.len());
    let mut seen_paths = BTreeSet::new();
    let mut total_bytes = 0usize;
    for item in inputs {
        let norm_path = normalize_and_validate_shared_entry_path(&item.path)?;
        let key = norm_path.to_ascii_lowercase();
        if !seen_paths.insert(key) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "duplicate knowledge entry path '{norm_path}'"
            )));
        }
        let bytes = item.content_markdown.as_bytes();
        validate_shared_text_bytes(bytes, &format!("knowledge entry '{norm_path}'"))?;
        total_bytes = total_bytes.saturating_add(bytes.len());
        if total_bytes > MAX_KNOWLEDGE_PACK_TOTAL_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "knowledge pack exceeds max total size ({total_bytes} > {MAX_KNOWLEDGE_PACK_TOTAL_BYTES} bytes)"
            )));
        }
        let title = if item.title.trim().is_empty() {
            norm_path
                .rsplit('/')
                .next()
                .unwrap_or(&norm_path)
                .to_string()
        } else {
            item.title.trim().to_string()
        };
        entries.push(SharedKnowledgeEntry {
            path: norm_path,
            title,
            content_markdown: item.content_markdown.clone(),
            content_sha256: compute_sha256_hex(bytes),
            updated_at: now.to_string(),
        });
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(entries)
}

pub(crate) fn compute_pack_revision_digest(
    name: &str,
    visibility: KnowledgeVisibility,
    allowed_workspace_ids: &[String],
    entries: &[SharedKnowledgeEntry],
) -> String {
    let mut payload = String::new();
    payload.push_str(name);
    payload.push('\0');
    payload.push_str(visibility.as_str());
    payload.push('\0');
    let mut sorted_ws = allowed_workspace_ids.to_vec();
    sorted_ws.sort();
    for ws in sorted_ws {
        payload.push_str(&ws);
        payload.push(',');
    }
    payload.push('\0');
    let mut sorted_entries: Vec<(&str, &str)> = entries
        .iter()
        .map(|e| (e.path.as_str(), e.content_sha256.as_str()))
        .collect();
    sorted_entries.sort();
    for (p, h) in sorted_entries {
        payload.push_str(p);
        payload.push('=');
        payload.push_str(h);
        payload.push('\n');
    }
    compute_sha256_hex(payload.as_bytes())
}

const PACK_SELECT_SQL: &str = r#"
    SELECT p.pack_id, p.slug, p.name, p.owner_group, p.tags_json, p.description,
           p.visibility, p.allowed_workspace_ids_json, p.revision, p.entries_json,
           (SELECT COUNT(*) FROM workspace_shared_context_bindings b
            WHERE b.source_kind = 'KNOWLEDGE_PACK' AND b.source_ref_id = p.pack_id) AS bound_workspace_count,
           p.origin_metadata_json,
           p.auto_attach_rules_json,
           p.created_at, p.updated_at
    FROM shared_knowledge_packs p
"#;

impl TaskFlowRepo {
    async fn fetch_workspace_owner_group_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<String> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT owner_group FROM workspaces WHERE workspace_id = ?")
                .bind(workspace_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(db_err)?;
        row.map(|(g,)| g)
            .ok_or_else(|| TaskFlowError::NotFound(format!("workspace '{workspace_id}' not found")))
    }

    async fn fetch_workspace_export_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<WorkspaceContextExportPolicy> {
        let row: Option<WorkspaceExportRow> = sqlx::query_as(
            r#"
            SELECT enabled, visibility, allowed_consumer_workspace_ids_json,
                   export_globs_json, exclude_globs_json, include_delivery_summary,
                   summary_max_entries, export_revision, last_content_digest,
                   files_export_revision, last_files_content_digest,
                   data_repo_exports_json, data_export_revision,
                   last_data_content_digest, data_export_snapshot_json
            FROM workspace_context_exports
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(row.map(WorkspaceExportRow::into_model).unwrap_or_default())
    }

    async fn fetch_pack_tx(
        tx: &mut Transaction<'_, Sqlite>,
        pack_id: &str,
    ) -> TaskFlowResult<Option<SharedKnowledgePack>> {
        let sql = format!("{PACK_SELECT_SQL} WHERE p.pack_id = ?");
        let row: Option<KnowledgePackRow> = sqlx::query_as(&sql)
            .bind(pack_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_err)?;
        row.map(KnowledgePackRow::into_model).transpose()
    }

    pub(crate) async fn list_consumer_ws_ids_tx(
        tx: &mut Transaction<'_, Sqlite>,
        source_kind: &str,
        source_ref_id: &str,
    ) -> TaskFlowResult<Vec<String>> {
        let rows: Vec<(String,)> = sqlx::query_as(
            r#"
            SELECT DISTINCT workspace_id
            FROM workspace_shared_context_bindings
            WHERE source_kind = ? AND source_ref_id = ?
            ORDER BY workspace_id ASC
            "#,
        )
        .bind(source_kind)
        .bind(source_ref_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    async fn list_follow_latest_export_consumer_ws_ids_tx(
        tx: &mut Transaction<'_, Sqlite>,
        source_ws_id: &str,
    ) -> TaskFlowResult<Vec<String>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            r#"
            SELECT workspace_id, source_spec_json
            FROM workspace_shared_context_bindings
            WHERE source_kind = 'WORKSPACE_EXPORT' AND source_ref_id = ?
            ORDER BY workspace_id ASC
            "#,
        )
        .bind(source_ws_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        for (ws_id, spec_json) in rows {
            if let Ok(SharedContextBindingSource::WorkspaceExport {
                version_mode: SharedVersionMode::FollowLatest,
                ..
            }) = serde_json::from_str::<SharedContextBindingSource>(&spec_json)
                && seen.insert(ws_id.clone())
            {
                out.push(ws_id);
            }
        }
        Ok(out)
    }

    async fn list_export_consumer_ws_ids_tx(
        tx: &mut Transaction<'_, Sqlite>,
        source_ws_id: &str,
        summary_consumers_only: bool,
    ) -> TaskFlowResult<Vec<String>> {
        if !summary_consumers_only {
            return Self::list_consumer_ws_ids_tx(tx, "WORKSPACE_EXPORT", source_ws_id).await;
        }
        let rows: Vec<(String, String)> = sqlx::query_as(
            r#"
            SELECT workspace_id, source_spec_json
            FROM workspace_shared_context_bindings
            WHERE source_kind = 'WORKSPACE_EXPORT' AND source_ref_id = ?
            ORDER BY workspace_id ASC
            "#,
        )
        .bind(source_ws_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        for (ws_id, spec_json) in rows {
            if let Ok(SharedContextBindingSource::WorkspaceExport {
                include_delivery_summary: true,
                ..
            }) = serde_json::from_str::<SharedContextBindingSource>(&spec_json)
                && seen.insert(ws_id.clone())
            {
                out.push(ws_id);
            }
        }
        Ok(out)
    }

    // -------------------------------------------------------------------------
    // Track 1: Shared Knowledge Packs
    // -------------------------------------------------------------------------

    pub async fn list_shared_knowledge_packs(
        &self,
        owner_group: Option<&str>,
        q: Option<&str>,
    ) -> TaskFlowResult<Vec<SharedKnowledgePack>> {
        let sql = format!("{PACK_SELECT_SQL} ORDER BY p.updated_at DESC, p.pack_id ASC");
        let rows: Vec<KnowledgePackRow> = sqlx::query_as(&sql)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        let group_filter = owner_group
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        let q_filter = q
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        let mut out = Vec::new();
        for row in rows {
            let pack = row.into_model()?;
            if let Some(ref g) = group_filter
                && pack.owner_group.to_ascii_lowercase() != *g
            {
                continue;
            }
            if let Some(ref needle) = q_filter {
                let matched = pack.pack_id.to_ascii_lowercase().contains(needle)
                    || pack.slug.to_ascii_lowercase().contains(needle)
                    || pack.name.to_ascii_lowercase().contains(needle)
                    || pack.description.to_ascii_lowercase().contains(needle)
                    || pack
                        .tags
                        .iter()
                        .any(|t| t.to_ascii_lowercase().contains(needle));
                if !matched {
                    continue;
                }
            }
            out.push(pack);
        }
        Ok(out)
    }

    pub async fn get_shared_knowledge_pack(
        &self,
        pack_id: &str,
    ) -> TaskFlowResult<Option<SharedKnowledgePack>> {
        let sql = format!("{PACK_SELECT_SQL} WHERE p.pack_id = ?");
        let row: Option<KnowledgePackRow> = sqlx::query_as(&sql)
            .bind(pack_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        row.map(KnowledgePackRow::into_model).transpose()
    }

    pub async fn get_shared_knowledge_pack_revision(
        &self,
        pack_id: &str,
        revision: i64,
    ) -> TaskFlowResult<Option<SharedKnowledgePackRevision>> {
        let row: Option<KnowledgePackRevisionRow> = sqlx::query_as(
            r#"
            SELECT pack_id, revision, name, visibility, allowed_workspace_ids_json,
                   entries_json, content_digest, created_at
            FROM shared_knowledge_pack_revisions
            WHERE pack_id = ? AND revision = ?
            "#,
        )
        .bind(pack_id)
        .bind(revision)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.map(KnowledgePackRevisionRow::into_model).transpose()
    }

    pub async fn list_shared_knowledge_pack_revisions(
        &self,
        pack_id: &str,
    ) -> TaskFlowResult<Vec<SharedKnowledgePackRevision>> {
        let rows: Vec<KnowledgePackRevisionRow> = sqlx::query_as(
            r#"
            SELECT pack_id, revision, name, visibility, allowed_workspace_ids_json,
                   entries_json, content_digest, created_at
            FROM shared_knowledge_pack_revisions
            WHERE pack_id = ?
            ORDER BY revision DESC
            "#,
        )
        .bind(pack_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(KnowledgePackRevisionRow::into_model)
            .collect()
    }

    pub async fn list_shared_knowledge_pack_references(
        &self,
        pack_id: &str,
    ) -> TaskFlowResult<Vec<SharedKnowledgePackReference>> {
        let rows: Vec<PackRefRow> = sqlx::query_as(
            r#"
            SELECT b.workspace_id, w.name AS workspace_name, b.binding_id, b.alias,
                   b.source_spec_json, b.updated_at
            FROM workspace_shared_context_bindings b
            JOIN workspaces w ON w.workspace_id = b.workspace_id
            WHERE b.source_kind = 'KNOWLEDGE_PACK' AND b.source_ref_id = ?
            ORDER BY b.workspace_id ASC, b.alias ASC
            "#,
        )
        .bind(pack_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let source: SharedContextBindingSource = serde_json::from_str(&row.source_spec_json)
                .map_err(|e| {
                    TaskFlowError::Internal(format!(
                        "corrupt source_spec_json on binding {}: {e}",
                        row.binding_id
                    ))
                })?;
            let (version_mode, pinned_revision) = match source {
                SharedContextBindingSource::KnowledgePack {
                    version_mode,
                    pinned_revision,
                    ..
                } => (version_mode, pinned_revision),
                _ => (SharedVersionMode::FollowLatest, None),
            };
            out.push(SharedKnowledgePackReference {
                workspace_id: row.workspace_id,
                workspace_name: row.workspace_name,
                binding_id: row.binding_id,
                alias: row.alias,
                version_mode,
                pinned_revision,
                updated_at: row.updated_at,
            });
        }
        Ok(out)
    }

    async fn validate_unique_auto_sync_origin_paths_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        exclude_pack_id: Option<&str>,
        candidate: Option<&taskflow_proto::SharedPackOriginMetadata>,
    ) -> TaskFlowResult<()> {
        let Some(meta) = candidate else {
            return Ok(());
        };
        if meta.sync_mode == taskflow_proto::OriginSyncMode::Manual || meta.auto_sync_paused {
            return Ok(());
        }
        let origin_ws = meta.origin_workspace_id.trim();
        if origin_ws.is_empty() || meta.origin_rel_paths.is_empty() {
            return Ok(());
        }
        let mut cand_paths = BTreeSet::new();
        for p in &meta.origin_rel_paths {
            let norm = p
                .trim()
                .replace('\\', "/")
                .trim_start_matches('/')
                .to_string();
            if !norm.is_empty() {
                cand_paths.insert(norm.to_ascii_lowercase());
            }
        }
        if cand_paths.is_empty() {
            return Ok(());
        }
        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT pack_id, slug, origin_metadata_json FROM shared_knowledge_packs WHERE origin_metadata_json IS NOT NULL",
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        for (pid, slug, meta_json_opt) in rows {
            if exclude_pack_id.is_some_and(|ex| ex == pid) {
                continue;
            }
            let Some(raw) = meta_json_opt else {
                continue;
            };
            let Ok(other) = serde_json::from_str::<taskflow_proto::SharedPackOriginMetadata>(&raw)
            else {
                continue;
            };
            if other.sync_mode == taskflow_proto::OriginSyncMode::Manual || other.auto_sync_paused {
                continue;
            }
            if other.origin_workspace_id.trim() != origin_ws {
                continue;
            }
            for p in &other.origin_rel_paths {
                let norm = p
                    .trim()
                    .replace('\\', "/")
                    .trim_start_matches('/')
                    .to_ascii_lowercase();
                if cand_paths.contains(&norm) {
                    return Err(TaskFlowError::Conflict(format!(
                        "auto-sync origin path '{norm}' from workspace '{origin_ws}' is already tracked by knowledge pack '{slug}' ({pid})"
                    )));
                }
            }
        }
        Ok(())
    }

    pub async fn create_shared_knowledge_pack(
        &self,
        req: CreateSharedKnowledgePackRequest,
    ) -> TaskFlowResult<SharedKnowledgePack> {
        let slug = validate_shared_slug(&req.slug)?;
        let name = req.name.trim().to_string();
        if name.is_empty() || name.chars().count() > 120 {
            return Err(TaskFlowError::InvalidRequest(
                "knowledge pack name must be 1..=120 chars".into(),
            ));
        }
        let owner_group = req
            .owner_group
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_string();
        let tags = normalize_string_list(&req.tags);
        let allowed_workspace_ids = normalize_string_list(&req.allowed_workspace_ids);
        let now = now_utc_str();
        let entries = validate_pack_entries(&req.entries, &now)?;
        let pack_id = format!("skp-{slug}");
        let tags_json = serde_json::to_string(&tags).map_err(json_err)?;
        let allowed_json = serde_json::to_string(&allowed_workspace_ids).map_err(json_err)?;
        let entries_json = serde_json::to_string(&entries).map_err(json_err)?;
        let digest =
            compute_pack_revision_digest(&name, req.visibility, &allowed_workspace_ids, &entries);

        let mut tx = self.begin_write().await?;
        let exists: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM shared_knowledge_packs WHERE pack_id = ? OR slug = ? LIMIT 1",
        )
        .bind(&pack_id)
        .bind(&slug)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if exists.is_some() {
            return Err(TaskFlowError::Conflict(format!(
                "shared knowledge pack slug '{slug}' already exists"
            )));
        }

        Self::validate_unique_auto_sync_origin_paths_tx(
            &mut tx,
            None,
            req.origin_metadata.as_ref(),
        )
        .await?;

        if let Some(ref aa) = req.auto_attach_rules {
            taskflow_proto::validate_auto_attach_rules(aa)
                .map_err(TaskFlowError::InvalidRequest)?;
        }
        let origin_metadata_json = req
            .origin_metadata
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(json_err)?;
        let auto_attach_rules_json = req
            .auto_attach_rules
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(json_err)?;

        sqlx::query(
            r#"
            INSERT INTO shared_knowledge_packs (
                pack_id, slug, name, owner_group, tags_json, description,
                visibility, allowed_workspace_ids_json, revision, entries_json,
                origin_metadata_json, auto_attach_rules_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&pack_id)
        .bind(&slug)
        .bind(&name)
        .bind(&owner_group)
        .bind(&tags_json)
        .bind(req.description.trim())
        .bind(req.visibility.as_str())
        .bind(&allowed_json)
        .bind(&entries_json)
        .bind(&origin_metadata_json)
        .bind(&auto_attach_rules_json)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            r#"
            INSERT INTO shared_knowledge_pack_revisions (
                pack_id, revision, name, visibility, allowed_workspace_ids_json,
                entries_json, content_digest, created_at
            ) VALUES (?, 1, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&pack_id)
        .bind(&name)
        .bind(req.visibility.as_str())
        .bind(&allowed_json)
        .bind(&entries_json)
        .bind(&digest)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let created = Self::fetch_pack_tx(&mut tx, &pack_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("created knowledge pack missing".into()))?;
        tx.commit().await.map_err(db_err)?;
        Ok(created)
    }

    pub async fn update_shared_knowledge_pack(
        &self,
        pack_id: &str,
        req: UpdateSharedKnowledgePackRequest,
    ) -> TaskFlowResult<(SharedKnowledgePack, Vec<String>)> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let existing = Self::fetch_pack_tx(&mut tx, pack_id)
            .await?
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!("shared knowledge pack '{pack_id}' not found"))
            })?;
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::SharedKnowledgePack,
            pack_id,
        )
        .await?;

        let name = match req.name {
            Some(n) => {
                let t = n.trim().to_string();
                if t.is_empty() || t.chars().count() > 120 {
                    return Err(TaskFlowError::InvalidRequest(
                        "knowledge pack name must be 1..=120 chars".into(),
                    ));
                }
                t
            }
            None => existing.name,
        };
        let owner_group = match req.owner_group {
            Some(g) => {
                let t = g.trim();
                if t.is_empty() {
                    "default".to_string()
                } else {
                    t.to_string()
                }
            }
            None => existing.owner_group,
        };
        let tags = req
            .tags
            .as_deref()
            .map(normalize_string_list)
            .unwrap_or(existing.tags);
        let description = req
            .description
            .map(|d| d.trim().to_string())
            .unwrap_or(existing.description);
        let visibility = req.visibility.unwrap_or(existing.visibility);
        let allowed_workspace_ids = req
            .allowed_workspace_ids
            .as_deref()
            .map(normalize_string_list)
            .unwrap_or(existing.allowed_workspace_ids);
        let entries = match req.entries {
            Some(raw_entries) => validate_pack_entries(&raw_entries, &now)?,
            None => existing.entries,
        };
        let new_rev = existing.revision + 1;
        let tags_json = serde_json::to_string(&tags).map_err(json_err)?;
        let allowed_json = serde_json::to_string(&allowed_workspace_ids).map_err(json_err)?;
        let entries_json = serde_json::to_string(&entries).map_err(json_err)?;
        let digest =
            compute_pack_revision_digest(&name, visibility, &allowed_workspace_ids, &entries);

        let origin_metadata = req.origin_metadata.or(existing.origin_metadata);
        Self::validate_unique_auto_sync_origin_paths_tx(
            &mut tx,
            Some(pack_id),
            origin_metadata.as_ref(),
        )
        .await?;
        let origin_metadata_json = origin_metadata
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(json_err)?;

        if let Some(ref aa) = req.auto_attach_rules {
            taskflow_proto::validate_auto_attach_rules(aa)
                .map_err(TaskFlowError::InvalidRequest)?;
        }
        let auto_attach_rules = if req.auto_attach_rules.is_some() {
            req.auto_attach_rules
        } else if req.clear_auto_attach_rules {
            None
        } else {
            existing.auto_attach_rules
        };
        let auto_attach_rules_json = auto_attach_rules
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(json_err)?;

        sqlx::query(
            r#"
            UPDATE shared_knowledge_packs
            SET name = ?, owner_group = ?, tags_json = ?, description = ?,
                visibility = ?, allowed_workspace_ids_json = ?, revision = ?,
                entries_json = ?, origin_metadata_json = ?, auto_attach_rules_json = ?,
                updated_at = ?
            WHERE pack_id = ?
            "#,
        )
        .bind(&name)
        .bind(&owner_group)
        .bind(&tags_json)
        .bind(&description)
        .bind(visibility.as_str())
        .bind(&allowed_json)
        .bind(new_rev)
        .bind(&entries_json)
        .bind(&origin_metadata_json)
        .bind(&auto_attach_rules_json)
        .bind(&now)
        .bind(pack_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            r#"
            INSERT INTO shared_knowledge_pack_revisions (
                pack_id, revision, name, visibility, allowed_workspace_ids_json,
                entries_json, content_digest, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(pack_id)
        .bind(new_rev)
        .bind(&name)
        .bind(visibility.as_str())
        .bind(&allowed_json)
        .bind(&entries_json)
        .bind(&digest)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let affected = Self::list_consumer_ws_ids_tx(&mut tx, "KNOWLEDGE_PACK", pack_id).await?;
        let updated = Self::fetch_pack_tx(&mut tx, pack_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("updated knowledge pack missing".into()))?;
        Self::mark_hub_asset_links_pending_push_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::SharedKnowledgePack,
            pack_id,
            &now,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;
        Ok((updated, affected))
    }

    pub async fn delete_shared_knowledge_pack(&self, pack_id: &str) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let exists: Option<(i64,)> =
            sqlx::query_as("SELECT 1 FROM shared_knowledge_packs WHERE pack_id = ?")
                .bind(pack_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "shared knowledge pack '{pack_id}' not found"
            )));
        }
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::SharedKnowledgePack,
            pack_id,
        )
        .await?;
        let (bound_cnt,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM workspace_shared_context_bindings WHERE source_kind = 'KNOWLEDGE_PACK' AND source_ref_id = ?",
        )
        .bind(pack_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        if bound_cnt > 0 {
            return Err(TaskFlowError::Conflict(format!(
                "shared knowledge pack '{pack_id}' is referenced by {bound_cnt} workspace binding(s); unbind before deleting"
            )));
        }
        sqlx::query("DELETE FROM shared_knowledge_packs WHERE pack_id = ?")
            .bind(pack_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        Self::cleanup_federation_asset_links_on_delete_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::SharedKnowledgePack,
            pack_id,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Track 2: Workspace Context Export Policies
    // -------------------------------------------------------------------------

    pub async fn get_workspace_context_export(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<WorkspaceContextExportPolicy> {
        let mut tx = self.begin_write().await?;
        let _ = Self::fetch_workspace_owner_group_tx(&mut tx, workspace_id).await?;
        let policy = Self::fetch_workspace_export_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(policy)
    }

    pub async fn get_workspace_context_export_if_enabled(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceContextExportPolicy>> {
        let row: Option<WorkspaceExportRow> = sqlx::query_as(
            r#"
            SELECT enabled, visibility, allowed_consumer_workspace_ids_json,
                   export_globs_json, exclude_globs_json, include_delivery_summary,
                   summary_max_entries, export_revision, last_content_digest,
                   files_export_revision, last_files_content_digest,
                   data_repo_exports_json, data_export_revision,
                   last_data_content_digest, data_export_snapshot_json
            FROM workspace_context_exports
            WHERE workspace_id = ? AND enabled = 1
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(WorkspaceExportRow::into_model))
    }

    pub async fn upsert_workspace_context_export(
        &self,
        workspace_id: &str,
        req: UpdateWorkspaceContextExportRequest,
    ) -> TaskFlowResult<(WorkspaceContextExportPolicy, Vec<String>, Vec<String>)> {
        if req.enabled && req.visibility == WorkspaceExportVisibility::Disabled {
            return Err(TaskFlowError::InvalidRequest(
                "visibility cannot be DISABLED when export is enabled".into(),
            ));
        }
        let mut export_globs = Vec::new();
        let mut seen_globs = BTreeSet::new();
        for g in &req.export_globs {
            let norm = validate_export_glob(g)?;
            if seen_globs.insert(norm.clone()) {
                export_globs.push(norm);
            }
        }
        let mut exclude_globs = Vec::new();
        let mut seen_exclude_globs = BTreeSet::new();
        for g in &req.exclude_globs {
            let norm = validate_export_glob(g)?;
            if seen_exclude_globs.insert(norm.clone()) {
                exclude_globs.push(norm);
            }
        }
        if exclude_globs.len() > MAX_EXPORT_EXCLUDE_GLOBS {
            return Err(TaskFlowError::InvalidRequest(format!(
                "exclude_globs exceeds limit ({MAX_EXPORT_EXCLUDE_GLOBS})"
            )));
        }
        if req.data_repo_exports.len() > taskflow_proto::MAX_DATA_REPO_EXPORT_RULES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "data_repo_exports exceeds limit ({})",
                taskflow_proto::MAX_DATA_REPO_EXPORT_RULES
            )));
        }
        let mut data_repo_exports = Vec::with_capacity(req.data_repo_exports.len());
        let mut seen_repo_ids = BTreeSet::new();
        for rule in &req.data_repo_exports {
            let repo_id = rule.repo_id.trim().to_string();
            if repo_id.is_empty() || repo_id.contains('/') || repo_id.contains('\\') {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "invalid data_repo_exports repo_id '{}'",
                    rule.repo_id
                )));
            }
            if !seen_repo_ids.insert(repo_id.to_ascii_lowercase()) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "duplicate data_repo_exports repo_id '{repo_id}'"
                )));
            }
            let mut r_globs = Vec::new();
            let mut seen_rg = BTreeSet::new();
            for g in &rule.globs {
                let norm = taskflow_proto::validate_data_repo_export_glob(g)?;
                if seen_rg.insert(norm.clone()) {
                    r_globs.push(norm);
                }
            }
            if r_globs.is_empty() {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "data_repo_exports rule '{repo_id}' requires at least one glob"
                )));
            }
            let mut r_excludes = Vec::new();
            let mut seen_re = BTreeSet::new();
            for g in &rule.exclude_globs {
                let norm = taskflow_proto::validate_data_repo_export_glob(g)?;
                if seen_re.insert(norm.clone()) {
                    r_excludes.push(norm);
                }
            }
            if r_excludes.len() > MAX_EXPORT_EXCLUDE_GLOBS {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "data_repo_exports '{repo_id}' exclude_globs exceeds limit ({MAX_EXPORT_EXCLUDE_GLOBS})"
                )));
            }
            data_repo_exports.push(taskflow_proto::DataRepoExportRule {
                repo_id,
                globs: r_globs,
                exclude_globs: r_excludes,
            });
        }
        if req.enabled
            && export_globs.is_empty()
            && data_repo_exports.is_empty()
            && !req.include_delivery_summary
        {
            return Err(TaskFlowError::InvalidRequest(
                "enabled context export requires at least one export_glob, data_repo_export, or include_delivery_summary=true"
                    .into(),
            ));
        }
        let summary_max_entries = if req.summary_max_entries == 0 {
            DEFAULT_EXPORT_SUMMARY_ENTRIES
        } else if req.summary_max_entries > MAX_EXPORT_SUMMARY_ENTRIES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "summary_max_entries must be 1..={MAX_EXPORT_SUMMARY_ENTRIES}"
            )));
        } else {
            req.summary_max_entries
        };
        let allowed_consumers: Vec<String> =
            normalize_string_list(&req.allowed_consumer_workspace_ids)
                .into_iter()
                .filter(|id| id != workspace_id)
                .collect();
        let allowed_json = serde_json::to_string(&allowed_consumers).map_err(json_err)?;
        let globs_json = serde_json::to_string(&export_globs).map_err(json_err)?;
        let exclude_globs_json = serde_json::to_string(&exclude_globs).map_err(json_err)?;
        let data_repo_exports_json = serde_json::to_string(&data_repo_exports).map_err(json_err)?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        let source_owner_group =
            Self::fetch_workspace_owner_group_tx(&mut tx, workspace_id).await?;
        let prev = Self::fetch_workspace_export_tx(&mut tx, workspace_id).await?;
        let new_rev = prev.export_revision + 1;
        let effective_visibility = req.visibility;
        let files_config_changed = export_globs != prev.export_globs
            || exclude_globs != prev.exclude_globs
            || req.enabled != prev.enabled
            || effective_visibility != prev.visibility
            || prev.files_export_revision <= 0;
        let data_config_changed = data_repo_exports != prev.data_repo_exports
            || req.enabled != prev.enabled
            || effective_visibility != prev.visibility;
        let new_files_rev = if files_config_changed {
            prev.files_export_revision + 1
        } else {
            prev.files_export_revision
        };
        let next_files_digest = if files_config_changed {
            None
        } else {
            prev.last_files_content_digest.clone()
        };
        let new_data_rev = if data_config_changed {
            prev.data_export_revision + 1
        } else {
            prev.data_export_revision
        };
        let next_data_digest = if data_config_changed {
            None
        } else {
            prev.last_data_content_digest.clone()
        };
        let next_data_snapshots = if data_config_changed {
            Vec::new()
        } else {
            prev.data_export_snapshots.clone()
        };
        let next_data_snapshots_json =
            serde_json::to_string(&next_data_snapshots).map_err(json_err)?;

        sqlx::query(
            r#"
            INSERT INTO workspace_context_exports (
                workspace_id, enabled, visibility, allowed_consumer_workspace_ids_json,
                export_globs_json, exclude_globs_json, include_delivery_summary,
                summary_max_entries, export_revision, last_content_digest,
                files_export_revision, last_files_content_digest,
                data_repo_exports_json, data_export_revision,
                last_data_content_digest, data_export_snapshot_json, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(workspace_id) DO UPDATE SET
                enabled = excluded.enabled,
                visibility = excluded.visibility,
                allowed_consumer_workspace_ids_json = excluded.allowed_consumer_workspace_ids_json,
                export_globs_json = excluded.export_globs_json,
                exclude_globs_json = excluded.exclude_globs_json,
                include_delivery_summary = excluded.include_delivery_summary,
                summary_max_entries = excluded.summary_max_entries,
                export_revision = excluded.export_revision,
                last_content_digest = NULL,
                files_export_revision = excluded.files_export_revision,
                last_files_content_digest = excluded.last_files_content_digest,
                data_repo_exports_json = excluded.data_repo_exports_json,
                data_export_revision = excluded.data_export_revision,
                last_data_content_digest = excluded.last_data_content_digest,
                data_export_snapshot_json = excluded.data_export_snapshot_json,
                updated_at = excluded.updated_at
            "#,
        )
        .bind(workspace_id)
        .bind(i64::from(req.enabled))
        .bind(effective_visibility.as_str())
        .bind(&allowed_json)
        .bind(&globs_json)
        .bind(&exclude_globs_json)
        .bind(i64::from(req.include_delivery_summary))
        .bind(summary_max_entries as i64)
        .bind(new_rev)
        .bind(new_files_rev)
        .bind(&next_files_digest)
        .bind(&data_repo_exports_json)
        .bind(new_data_rev)
        .bind(&next_data_digest)
        .bind(&next_data_snapshots_json)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let affected_consumers =
            Self::list_consumer_ws_ids_tx(&mut tx, "WORKSPACE_EXPORT", workspace_id).await?;
        let mut revoked_consumers = Vec::new();
        for cid in &affected_consumers {
            if let Ok(cg) = Self::fetch_workspace_owner_group_tx(&mut tx, cid).await
                && !is_export_visible_to_workspace(
                    req.enabled,
                    effective_visibility,
                    workspace_id,
                    &source_owner_group,
                    &allowed_consumers,
                    cid,
                    &cg,
                )
            {
                revoked_consumers.push(cid.clone());
            }
        }

        let updated = WorkspaceContextExportPolicy {
            enabled: req.enabled,
            visibility: effective_visibility,
            allowed_consumer_workspace_ids: allowed_consumers,
            export_globs,
            exclude_globs,
            include_delivery_summary: req.include_delivery_summary,
            summary_max_entries,
            export_revision: new_rev,
            last_content_digest: None,
            files_export_revision: new_files_rev,
            last_files_content_digest: next_files_digest,
            data_repo_exports,
            data_export_revision: new_data_rev,
            last_data_content_digest: next_data_digest,
            data_export_snapshots: next_data_snapshots,
        };
        tx.commit().await.map_err(db_err)?;
        Ok((updated, affected_consumers, revoked_consumers))
    }

    /// Records declarative `$DATA` export snapshots reported on Agent checkpoint.
    /// Idempotently short-circuits when `last_data_content_digest` already matches `aggregate_digest`.
    pub async fn record_workspace_data_export_snapshots(
        &self,
        workspace_id: &str,
        snapshots: &[taskflow_proto::DataRepoExportSnapshot],
        aggregate_digest: &str,
    ) -> TaskFlowResult<Option<(i64, Vec<String>)>> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let row: Option<(i64, i64, i64, Option<String>)> = sqlx::query_as(
            "SELECT enabled, export_revision, data_export_revision, last_data_content_digest FROM workspace_context_exports WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some((enabled, export_rev, data_rev, prev_digest)) = row else {
            return Ok(None);
        };
        if enabled == 0 || prev_digest.as_deref() == Some(aggregate_digest) {
            return Ok(None);
        }
        let next_data_rev = data_rev.max(0) + 1;
        let next_export_rev = export_rev.max(0) + 1;
        let snap_json = serde_json::to_string(snapshots).map_err(json_err)?;
        sqlx::query(
            r#"
            UPDATE workspace_context_exports
            SET export_revision = ?,
                data_export_revision = ?,
                last_data_content_digest = ?,
                data_export_snapshot_json = ?,
                updated_at = ?
            WHERE workspace_id = ?
            "#,
        )
        .bind(next_export_rev)
        .bind(next_data_rev)
        .bind(aggregate_digest)
        .bind(&snap_json)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let consumers =
            Self::list_follow_latest_export_consumer_ws_ids_tx(&mut tx, workspace_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(Some((next_data_rev, consumers)))
    }

    /// Sets the initial baseline `last_content_digest` for the given revision without bumping `export_revision`.
    pub async fn set_workspace_export_baseline_digest(
        &self,
        workspace_id: &str,
        expected_revision: i64,
        digest: &str,
    ) -> TaskFlowResult<bool> {
        self.set_workspace_export_baseline_digests(workspace_id, expected_revision, digest, digest)
            .await
    }

    /// Sets the initial baseline full and files-only content digests without bumping revisions.
    pub async fn set_workspace_export_baseline_digests(
        &self,
        workspace_id: &str,
        expected_revision: i64,
        full_digest: &str,
        files_digest: &str,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_str();
        let res = sqlx::query(
            "UPDATE workspace_context_exports SET last_content_digest = ?, last_files_content_digest = ?, updated_at = ? WHERE workspace_id = ? AND enabled = 1 AND export_revision = ?",
        )
        .bind(full_digest)
        .bind(files_digest)
        .bind(&now)
        .bind(workspace_id)
        .bind(expected_revision)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    /// Blob-hash deduplication gate: bumps `export_revision` ONLY when `new_digest` differs.
    pub async fn record_workspace_export_content_digest(
        &self,
        workspace_id: &str,
        new_digest: &str,
    ) -> TaskFlowResult<Option<(i64, Vec<String>)>> {
        Ok(self
            .record_workspace_export_content_digests(workspace_id, new_digest, new_digest)
            .await?
            .map(|(rev, _files_rev, consumers)| (rev, consumers)))
    }

    /// Decoupled deduplication gate:
    /// - When exported static files changed: bumps both `export_revision` and `files_export_revision`,
    ///   and returns all consumers.
    /// - When only the dynamic delivery summary changed: bumps only `export_revision`, keeps
    ///   `files_export_revision` unchanged, and returns only consumers with `include_delivery_summary=true`.
    pub async fn record_workspace_export_content_digests(
        &self,
        workspace_id: &str,
        full_digest: &str,
        files_digest: &str,
    ) -> TaskFlowResult<Option<(i64, i64, Vec<String>)>> {
        #[derive(FromRow)]
        struct ExportDigestStateRow {
            enabled: i64,
            export_revision: i64,
            last_content_digest: Option<String>,
            files_export_revision: i64,
            last_files_content_digest: Option<String>,
        }
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let row: Option<ExportDigestStateRow> = sqlx::query_as(
            "SELECT enabled, export_revision, last_content_digest, files_export_revision, last_files_content_digest FROM workspace_context_exports WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(ExportDigestStateRow {
            enabled,
            export_revision: rev,
            last_content_digest: last_digest,
            files_export_revision: raw_files_rev,
            last_files_content_digest: last_files_digest,
        }) = row
        else {
            return Ok(None);
        };
        if enabled == 0 {
            return Ok(None);
        }
        let files_rev = if raw_files_rev > 0 {
            raw_files_rev
        } else {
            rev
        };
        let files_changed = last_files_digest.as_deref() != Some(files_digest);
        let full_changed = last_digest.as_deref() != Some(full_digest);
        if last_files_digest.is_none() && !full_changed {
            sqlx::query(
                "UPDATE workspace_context_exports SET last_files_content_digest = ?, updated_at = ? WHERE workspace_id = ?",
            )
            .bind(files_digest)
            .bind(&now)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            tx.commit().await.map_err(db_err)?;
            return Ok(None);
        }
        if !files_changed && !full_changed {
            return Ok(None);
        }
        let (next_rev, next_files_rev, next_files_digest, summary_only) = if files_changed {
            (rev + 1, files_rev + 1, Some(files_digest), false)
        } else {
            (rev + 1, files_rev, last_files_digest.as_deref(), true)
        };
        sqlx::query(
            "UPDATE workspace_context_exports SET export_revision = ?, last_content_digest = ?, files_export_revision = ?, last_files_content_digest = ?, updated_at = ? WHERE workspace_id = ?",
        )
        .bind(next_rev)
        .bind(full_digest)
        .bind(next_files_rev)
        .bind(next_files_digest)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let consumers =
            Self::list_export_consumer_ws_ids_tx(&mut tx, workspace_id, summary_only).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(Some((next_rev, next_files_rev, consumers)))
    }

    // -------------------------------------------------------------------------
    // Bindings, Discovery & Sync Tracking
    // -------------------------------------------------------------------------

    pub async fn list_workspace_shared_context_bindings(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<WorkspaceSharedContextBinding>> {
        let rows: Vec<SharedBindingRow> = sqlx::query_as(
            r#"
            SELECT binding_id, workspace_id, alias, source_spec_json,
                   match_keywords_json, sort_order, read_only_notice,
                   created_at, updated_at
            FROM workspace_shared_context_bindings
            WHERE workspace_id = ?
            ORDER BY sort_order ASC, created_at ASC, binding_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(SharedBindingRow::into_model).collect()
    }

    pub async fn list_consumer_workspace_ids_for_source(
        &self,
        source_kind: &str,
        source_ref_id: &str,
    ) -> TaskFlowResult<Vec<String>> {
        let mut tx = self.begin_write().await?;
        let ids = Self::list_consumer_ws_ids_tx(&mut tx, source_kind, source_ref_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(ids)
    }

    pub async fn replace_workspace_shared_context_bindings(
        &self,
        workspace_id: &str,
        inputs: &[WorkspaceSharedContextBindingInput],
    ) -> TaskFlowResult<Vec<WorkspaceSharedContextBinding>> {
        if inputs.len() > MAX_WORKSPACE_SHARED_BINDINGS {
            return Err(TaskFlowError::InvalidRequest(format!(
                "shared context bindings exceed limit ({} > {MAX_WORKSPACE_SHARED_BINDINGS})",
                inputs.len()
            )));
        }
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let consumer_owner_group =
            Self::fetch_workspace_owner_group_tx(&mut tx, workspace_id).await?;

        let mut seen_aliases = BTreeSet::new();
        let mut normalized_rows = Vec::with_capacity(inputs.len());
        for inp in inputs {
            let alias = validate_shared_alias(&inp.alias)?;
            if !seen_aliases.insert(alias.clone()) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "duplicate shared context alias '{alias}'"
                )));
            }
            let match_keywords = validate_and_normalize_match_keywords(&inp.match_keywords)?;
            let read_only_notice = inp
                .read_only_notice
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.chars().take(240).collect::<String>());
            let norm_source = match &inp.source {
                SharedContextBindingSource::KnowledgePack {
                    pack_id,
                    version_mode,
                    pinned_revision,
                } => {
                    let clean_pack_id = pack_id.trim().to_string();
                    let pack = Self::fetch_pack_tx(&mut tx, &clean_pack_id)
                        .await?
                        .ok_or_else(|| {
                            TaskFlowError::NotFound(format!(
                                "shared knowledge pack '{clean_pack_id}' not found"
                            ))
                        })?;
                    if !is_pack_visible_to_workspace(
                        pack.visibility,
                        &pack.owner_group,
                        &pack.allowed_workspace_ids,
                        workspace_id,
                        &consumer_owner_group,
                    ) {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "SHARED_CONTEXT_ACCESS_DENIED: pack '{clean_pack_id}' is not visible to workspace '{workspace_id}'"
                        )));
                    }
                    let eff_pinned = match version_mode {
                        SharedVersionMode::FollowLatest => None,
                        SharedVersionMode::PinnedRevision => {
                            let rev = pinned_revision.ok_or_else(|| {
                                TaskFlowError::InvalidRequest(format!(
                                    "binding '{alias}' requires pinned_revision for PINNED_REVISION"
                                ))
                            })?;
                            let rev_exists: Option<(i64,)> = sqlx::query_as(
                                "SELECT 1 FROM shared_knowledge_pack_revisions WHERE pack_id = ? AND revision = ?",
                            )
                            .bind(&clean_pack_id)
                            .bind(rev)
                            .fetch_optional(&mut *tx)
                            .await
                            .map_err(db_err)?;
                            if rev_exists.is_none() {
                                return Err(TaskFlowError::NotFound(format!(
                                    "knowledge pack '{clean_pack_id}' revision {rev} not found"
                                )));
                            }
                            Some(rev)
                        }
                        SharedVersionMode::PinnedCommit => {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "binding '{alias}': KNOWLEDGE_PACK does not support PINNED_COMMIT"
                            )));
                        }
                    };
                    SharedContextBindingSource::KnowledgePack {
                        pack_id: clean_pack_id,
                        version_mode: *version_mode,
                        pinned_revision: eff_pinned,
                    }
                }
                SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id,
                    version_mode,
                    pinned_commit_sha,
                    selected_paths,
                    include_delivery_summary,
                } => {
                    let clean_src = source_workspace_id.trim().to_string();
                    if clean_src == workspace_id {
                        return Err(TaskFlowError::InvalidRequest(
                            "workspace cannot bind to its own context export".into(),
                        ));
                    }
                    let src_owner_group =
                        Self::fetch_workspace_owner_group_tx(&mut tx, &clean_src).await?;
                    let export_policy =
                        Self::fetch_workspace_export_tx(&mut tx, &clean_src).await?;
                    if !is_export_visible_to_workspace(
                        export_policy.enabled,
                        export_policy.visibility,
                        &clean_src,
                        &src_owner_group,
                        &export_policy.allowed_consumer_workspace_ids,
                        workspace_id,
                        &consumer_owner_group,
                    ) {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "SHARED_CONTEXT_ACCESS_DENIED: workspace '{clean_src}' export is disabled or not visible to '{workspace_id}'"
                        )));
                    }
                    let eff_commit = match version_mode {
                        SharedVersionMode::FollowLatest => None,
                        SharedVersionMode::PinnedCommit => {
                            let raw_sha = pinned_commit_sha.as_deref().ok_or_else(|| {
                                TaskFlowError::InvalidRequest(format!(
                                    "binding '{alias}' requires pinned_commit_sha for PINNED_COMMIT"
                                ))
                            })?;
                            Some(validate_pinned_commit_sha(raw_sha)?)
                        }
                        SharedVersionMode::PinnedRevision => {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "binding '{alias}': WORKSPACE_EXPORT does not support PINNED_REVISION"
                            )));
                        }
                    };
                    let mut norm_paths = Vec::new();
                    let mut seen_p = BTreeSet::new();
                    for raw_p in selected_paths {
                        let p = raw_p.trim().replace('\\', "/");
                        if p.is_empty() {
                            continue;
                        }
                        if !is_exportable_workspace_path(&p) {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "binding '{alias}': selected path '{raw_p}' is not exportable"
                            )));
                        }
                        if seen_p.insert(p.clone()) {
                            norm_paths.push(p);
                        }
                    }
                    SharedContextBindingSource::WorkspaceExport {
                        source_workspace_id: clean_src,
                        version_mode: *version_mode,
                        pinned_commit_sha: eff_commit,
                        selected_paths: norm_paths,
                        include_delivery_summary: *include_delivery_summary,
                    }
                }
            };
            normalized_rows.push((
                format!(
                    "SCB-{}",
                    Uuid::new_v4().simple().to_string()[..12].to_ascii_uppercase()
                ),
                alias,
                norm_source,
                match_keywords,
                inp.sort_order,
                read_only_notice,
            ));
        }

        sqlx::query("DELETE FROM workspace_shared_context_bindings WHERE workspace_id = ?")
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        let mut out = Vec::with_capacity(normalized_rows.len());
        for (binding_id, alias, source, match_keywords, sort_order, read_only_notice) in
            normalized_rows
        {
            let source_kind = source.source_kind_str().to_string();
            let source_ref_id = source.source_ref_id().to_string();
            let spec_json = serde_json::to_string(&source).map_err(json_err)?;
            let kw_json = serde_json::to_string(&match_keywords).map_err(json_err)?;
            sqlx::query(
                r#"
                INSERT INTO workspace_shared_context_bindings (
                    binding_id, workspace_id, alias, source_kind, source_ref_id,
                    source_spec_json, match_keywords_json, sort_order, read_only_notice,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                "#,
            )
            .bind(&binding_id)
            .bind(workspace_id)
            .bind(&alias)
            .bind(&source_kind)
            .bind(&source_ref_id)
            .bind(&spec_json)
            .bind(&kw_json)
            .bind(sort_order as i64)
            .bind(&read_only_notice)
            .bind(&now)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            out.push(WorkspaceSharedContextBinding {
                binding_id,
                workspace_id: workspace_id.to_string(),
                alias,
                source,
                match_keywords,
                sort_order,
                read_only_notice,
                created_at: now.clone(),
                updated_at: now.clone(),
            });
        }
        tx.commit().await.map_err(db_err)?;
        out.sort_by(|a, b| {
            a.sort_order
                .cmp(&b.sort_order)
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.binding_id.cmp(&b.binding_id))
        });
        Ok(out)
    }

    pub async fn list_discoverable_shared_sources(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<DiscoverSharedContextResponse> {
        let ws = self.get_workspace(workspace_id).await?;
        let all_packs = self.list_shared_knowledge_packs(None, None).await?;
        let packs = all_packs
            .into_iter()
            .filter(|p| {
                is_pack_visible_to_workspace(
                    p.visibility,
                    &p.owner_group,
                    &p.allowed_workspace_ids,
                    &ws.workspace_id,
                    &ws.owner_group,
                )
            })
            .map(|p| DiscoverSharedKnowledgePackItem {
                pack_id: p.pack_id,
                slug: p.slug,
                name: p.name,
                owner_group: p.owner_group,
                tags: p.tags,
                description: p.description,
                visibility: p.visibility,
                revision: p.revision,
                entry_paths: p.entries.into_iter().map(|e| e.path).collect(),
                updated_at: p.updated_at,
            })
            .collect();

        #[derive(FromRow)]
        struct ExportDiscoverRow {
            workspace_id: String,
            workspace_name: String,
            owner_group: String,
            head_commit_sha: Option<String>,
            enabled: i64,
            visibility: String,
            allowed_consumer_workspace_ids_json: String,
            export_globs_json: String,
            exclude_globs_json: String,
            include_delivery_summary: i64,
            export_revision: i64,
            files_export_revision: i64,
        }
        let rows: Vec<ExportDiscoverRow> = sqlx::query_as(
            r#"
            SELECT w.workspace_id, w.name AS workspace_name, w.owner_group, w.head_commit_sha,
                   e.enabled, e.visibility, e.allowed_consumer_workspace_ids_json,
                   e.export_globs_json, e.exclude_globs_json, e.include_delivery_summary,
                   e.export_revision, e.files_export_revision
            FROM workspace_context_exports e
            JOIN workspaces w ON w.workspace_id = e.workspace_id
            WHERE e.enabled = 1 AND w.workspace_id != ?
            ORDER BY w.workspace_id ASC
            "#,
        )
        .bind(&ws.workspace_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        let mut workspace_exports = Vec::new();
        for row in rows {
            let vis = WorkspaceExportVisibility::parse(&row.visibility)
                .unwrap_or(WorkspaceExportVisibility::Disabled);
            let allowed: Vec<String> =
                serde_json::from_str(&row.allowed_consumer_workspace_ids_json).unwrap_or_default();
            if !is_export_visible_to_workspace(
                row.enabled != 0,
                vis,
                &row.workspace_id,
                &row.owner_group,
                &allowed,
                &ws.workspace_id,
                &ws.owner_group,
            ) {
                continue;
            }
            let export_globs: Vec<String> =
                serde_json::from_str(&row.export_globs_json).unwrap_or_default();
            let exclude_globs: Vec<String> =
                serde_json::from_str(&row.exclude_globs_json).unwrap_or_default();
            let files_export_revision = if row.files_export_revision > 0 {
                row.files_export_revision
            } else {
                row.export_revision.max(0)
            };
            workspace_exports.push(DiscoverWorkspaceExportItem {
                workspace_id: row.workspace_id,
                workspace_name: row.workspace_name,
                owner_group: row.owner_group,
                visibility: vis,
                export_globs,
                exclude_globs,
                include_delivery_summary: row.include_delivery_summary != 0,
                export_revision: row.export_revision,
                files_export_revision,
                head_commit_sha: row.head_commit_sha,
            });
        }

        Ok(DiscoverSharedContextResponse {
            workspace_id: ws.workspace_id,
            packs,
            workspace_exports,
        })
    }

    pub async fn set_workspace_shared_context_digest(
        &self,
        workspace_id: &str,
        digest: Option<&str>,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        sqlx::query(
            "UPDATE workspaces SET shared_context_digest = ?, updated_at = ? WHERE workspace_id = ?",
        )
        .bind(digest)
        .bind(&now)
        .bind(workspace_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn set_workspace_shared_context_digest_if_null(
        &self,
        workspace_id: &str,
        digest: &str,
    ) -> TaskFlowResult<bool> {
        let now = now_utc_str();
        let res = sqlx::query(
            "UPDATE workspaces SET shared_context_digest = ?, updated_at = ? WHERE workspace_id = ? AND shared_context_digest IS NULL",
        )
        .bind(digest)
        .bind(&now)
        .bind(workspace_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    /// Lists all active knowledge packs configured for automatic origin sync from `origin_ws_id`.
    pub async fn list_auto_sync_packs_for_origin_workspace(
        &self,
        origin_ws_id: &str,
    ) -> TaskFlowResult<Vec<SharedKnowledgePack>> {
        let rows: Vec<KnowledgePackRow> = sqlx::query_as(
            r#"
            SELECT p.pack_id, p.slug, p.name, p.owner_group, p.tags_json, p.description,
                   p.visibility, p.allowed_workspace_ids_json, p.revision, p.entries_json,
                   p.origin_metadata_json, p.auto_attach_rules_json, p.created_at, p.updated_at,
                   COUNT(DISTINCT b.workspace_id) AS bound_workspace_count
            FROM shared_knowledge_packs p
            LEFT JOIN workspace_shared_context_bindings b
              ON b.source_kind = 'KNOWLEDGE_PACK' AND b.source_ref_id = p.pack_id
            WHERE p.origin_metadata_json IS NOT NULL
            GROUP BY p.pack_id
            ORDER BY p.pack_id ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let mut out = Vec::new();
        for row in rows {
            let pack = row.into_model()?;
            if let Some(ref meta) = pack.origin_metadata
                && meta.origin_workspace_id.trim() == origin_ws_id.trim()
                && meta.sync_mode != taskflow_proto::OriginSyncMode::Manual
                && !meta.auto_sync_paused
                && !meta.origin_rel_paths.is_empty()
            {
                out.push(pack);
            }
        }
        Ok(out)
    }

    /// Fail-Closed helper: records auto-sync error and pauses auto-sync WITHOUT modifying
    /// `entries_json` or bumping `revision`.
    pub async fn record_shared_knowledge_pack_auto_sync_failure(
        &self,
        pack_id: &str,
        err_msg: &str,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let Some(existing) = Self::fetch_pack_tx(&mut tx, pack_id).await? else {
            return Ok(());
        };
        let Some(mut meta) = existing.origin_metadata else {
            return Ok(());
        };
        meta.last_auto_sync_error = Some(err_msg.chars().take(500).collect());
        meta.auto_sync_paused = true;
        let meta_json = serde_json::to_string(&meta).map_err(json_err)?;
        sqlx::query(
            "UPDATE shared_knowledge_packs SET origin_metadata_json = ?, updated_at = ? WHERE pack_id = ?",
        )
        .bind(&meta_json)
        .bind(&now)
        .bind(pack_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn mark_workspace_shared_context_synced(
        &self,
        workspace_id: &str,
        expected_epoch: i64,
        digest: Option<&str>,
    ) -> TaskFlowResult<()> {
        let now = now_utc_str();
        let res = sqlx::query(
            "UPDATE workspaces SET node_synced_shared_context_digest = ?, updated_at = ?, version = version + 1 WHERE workspace_id = ? AND current_epoch = ?",
        )
        .bind(digest)
        .bind(&now)
        .bind(workspace_id)
        .bind(expected_epoch)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            let _ = self.get_workspace(workspace_id).await?;
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} epoch fenced on shared-context sync (expected_epoch={expected_epoch})"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{CreateWorkspaceRequest, GitRepoSource};

    async fn setup_repo_with_workspaces() -> TaskFlowRepo {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        for (id, grp) in [("WS-A", "core"), ("WS-B", "core"), ("WS-C", "frontend")] {
            repo.create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some(id.to_string()),
                    name: format!("Workspace {id}"),
                    work_dir: None,
                    owner_group: grp.to_string(),
                    common_goal: "test".to_string(),
                    retention_policy: Default::default(),
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "master".to_string(),
                    },
                    default_input_timeout: Default::default(),
                    allow_auto_plan_mutation: false,
                    priority: Default::default(),
                    required_slots: 1,
                    disk_quota_mb: 512,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
                    process_data_store: None,
                    seed_files: vec![],
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    auto_review_override: None,
                    context_manifest: None,
                    governance_bindings: vec![],
                    resource_bindings: vec![],
                },
                None,
            )
            .await
            .unwrap();
        }
        repo
    }

    #[tokio::test]
    async fn shared_knowledge_pack_crud_revisions_visibility_and_delete_guard() {
        let repo = setup_repo_with_workspaces().await;

        let pack = repo
            .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
                slug: "core-adr".into(),
                name: "Core ADR".into(),
                owner_group: Some("core".into()),
                tags: vec!["adr".into(), "core".into()],
                description: "Core architecture decisions".into(),
                visibility: KnowledgeVisibility::OwnerGroup,
                allowed_workspace_ids: vec![],
                entries: vec![SharedKnowledgeEntryInput {
                    path: "adr/001.md".into(),
                    title: "ADR 001".into(),
                    content_markdown: "# ADR 001\n".into(),
                }],
                origin_metadata: None,
                auto_attach_rules: None,
            })
            .await
            .unwrap();
        assert_eq!(pack.pack_id, "skp-core-adr");
        assert_eq!(pack.revision, 1);

        // Duplicate slug conflicts (409)
        let dup_err = repo
            .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
                slug: "core-adr".into(),
                name: "Dup".into(),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: KnowledgeVisibility::OwnerGroup,
                allowed_workspace_ids: vec![],
                entries: vec![],
                origin_metadata: None,
                auto_attach_rules: None,
            })
            .await
            .unwrap_err();
        assert_eq!(dup_err.http_status(), 409);

        // Cross-group bind rejected
        let deny = repo
            .replace_workspace_shared_context_bindings(
                "WS-C",
                &[WorkspaceSharedContextBindingInput {
                    alias: "adr".into(),
                    source: SharedContextBindingSource::KnowledgePack {
                        pack_id: pack.pack_id.clone(),
                        version_mode: SharedVersionMode::FollowLatest,
                        pinned_revision: None,
                    },
                    match_keywords: vec![],
                    sort_order: 0,
                    read_only_notice: None,
                }],
            )
            .await
            .unwrap_err();
        assert_eq!(deny.http_status(), 400);
        assert!(deny.to_string().contains("SHARED_CONTEXT_ACCESS_DENIED"));

        // Same-group bind succeeds
        let bindings = repo
            .replace_workspace_shared_context_bindings(
                "WS-B",
                &[WorkspaceSharedContextBindingInput {
                    alias: "adr".into(),
                    source: SharedContextBindingSource::KnowledgePack {
                        pack_id: pack.pack_id.clone(),
                        version_mode: SharedVersionMode::PinnedRevision,
                        pinned_revision: Some(1),
                    },
                    match_keywords: vec!["adr".into()],
                    sort_order: 1,
                    read_only_notice: None,
                }],
            )
            .await
            .unwrap();
        assert_eq!(bindings.len(), 1);

        // Delete while bound -> 409 Conflict
        let del_err = repo
            .delete_shared_knowledge_pack(&pack.pack_id)
            .await
            .unwrap_err();
        assert_eq!(del_err.http_status(), 409);

        // Update creates rev 2 and reports WS-B affected
        let (v2, affected) = repo
            .update_shared_knowledge_pack(
                &pack.pack_id,
                UpdateSharedKnowledgePackRequest {
                    entries: Some(vec![SharedKnowledgeEntryInput {
                        path: "adr/001.md".into(),
                        title: "ADR 001 v2".into(),
                        content_markdown: "# ADR 001 v2\n".into(),
                    }]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(v2.revision, 2);
        assert_eq!(affected, vec!["WS-B".to_string()]);
        assert_eq!(
            repo.list_shared_knowledge_pack_revisions(&pack.pack_id)
                .await
                .unwrap()
                .len(),
            2
        );
        assert!(
            repo.get_shared_knowledge_pack_revision(&pack.pack_id, 1)
                .await
                .unwrap()
                .unwrap()
                .entries[0]
                .content_markdown
                .contains("# ADR 001\n")
        );

        // Unbind and delete succeeds
        repo.replace_workspace_shared_context_bindings("WS-B", &[])
            .await
            .unwrap();
        repo.delete_shared_knowledge_pack(&pack.pack_id)
            .await
            .unwrap();
        assert!(
            repo.get_shared_knowledge_pack(&pack.pack_id)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn workspace_export_blob_dedup_and_binding_guards_work() {
        let repo = setup_repo_with_workspaces().await;

        // Default export disabled -> binding fails
        let disabled_err = repo
            .replace_workspace_shared_context_bindings(
                "WS-B",
                &[WorkspaceSharedContextBindingInput {
                    alias: "upstream".into(),
                    source: SharedContextBindingSource::WorkspaceExport {
                        source_workspace_id: "WS-A".into(),
                        version_mode: SharedVersionMode::FollowLatest,
                        pinned_commit_sha: None,
                        selected_paths: vec![],
                        include_delivery_summary: false,
                    },
                    match_keywords: vec![],
                    sort_order: 0,
                    read_only_notice: None,
                }],
            )
            .await
            .unwrap_err();
        assert_eq!(disabled_err.http_status(), 400);

        let (policy, _, _) = repo
            .upsert_workspace_context_export(
                "WS-A",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::ExplicitWorkspaces,
                    allowed_consumer_workspace_ids: vec!["WS-B".into()],
                    export_globs: vec!["artifacts/**".into()],
                    exclude_globs: vec![],
                    include_delivery_summary: false,
                    summary_max_entries: 5,
                    data_repo_exports: Vec::new(),
                },
            )
            .await
            .unwrap();
        assert!(policy.enabled);
        assert_eq!(policy.export_revision, 1);

        // Baseline digest seeding must not bump export_revision, and matching commit digest is a no-op.
        assert!(
            repo.set_workspace_export_baseline_digest("WS-A", 1, "base0000")
                .await
                .unwrap()
        );
        assert!(
            !repo
                .set_workspace_export_baseline_digest("WS-A", 99, "stale000")
                .await
                .unwrap()
        );
        assert_eq!(
            repo.get_workspace_context_export("WS-A")
                .await
                .unwrap()
                .export_revision,
            1
        );
        assert!(
            repo.record_workspace_export_content_digest("WS-A", "base0000")
                .await
                .unwrap()
                .is_none()
        );

        // Bind WS-B -> WS-A
        repo.replace_workspace_shared_context_bindings(
            "WS-B",
            &[WorkspaceSharedContextBindingInput {
                alias: "upstream".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-A".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec!["artifacts/api.md".into()],
                    include_delivery_summary: false,
                },
                match_keywords: vec!["api".into()],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();

        // First digest bumps revision; identical digest is a no-op
        let first = repo
            .record_workspace_export_content_digest("WS-A", "aaaa1111")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.0, 2);
        assert_eq!(first.1, vec!["WS-B".to_string()]);
        assert!(
            repo.record_workspace_export_content_digest("WS-A", "aaaa1111")
                .await
                .unwrap()
                .is_none()
        );

        // Shrinking visibility reports revoked WS-B
        let (_, affected, revoked) = repo
            .upsert_workspace_context_export(
                "WS-A",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::ExplicitWorkspaces,
                    allowed_consumer_workspace_ids: vec!["WS-C".into()],
                    export_globs: vec!["artifacts/**".into()],
                    exclude_globs: vec![],
                    include_delivery_summary: false,
                    summary_max_entries: 5,
                    data_repo_exports: Vec::new(),
                },
            )
            .await
            .unwrap();
        assert_eq!(affected, vec!["WS-B".to_string()]);
        assert_eq!(revoked, vec!["WS-B".to_string()]);

        // Discovery reflects WS-C access and excludes WS-B
        let disc_b = repo.list_discoverable_shared_sources("WS-B").await.unwrap();
        assert!(disc_b.workspace_exports.is_empty());
        let disc_c = repo.list_discoverable_shared_sources("WS-C").await.unwrap();
        assert_eq!(disc_c.workspace_exports.len(), 1);
        assert_eq!(disc_c.workspace_exports[0].workspace_id, "WS-A");

        // Decoupled summary-only change: grant both WS-B (summary=false) and WS-C (summary=true).
        repo.upsert_workspace_context_export(
            "WS-A",
            UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: WorkspaceExportVisibility::ExplicitWorkspaces,
                allowed_consumer_workspace_ids: vec!["WS-B".into(), "WS-C".into()],
                export_globs: vec!["artifacts/**".into()],
                exclude_globs: vec![],
                include_delivery_summary: true,
                summary_max_entries: 5,
                data_repo_exports: Vec::new(),
            },
        )
        .await
        .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-C",
            &[WorkspaceSharedContextBindingInput {
                alias: "upstream".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-A".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec!["artifacts/api.md".into()],
                    include_delivery_summary: true,
                },
                match_keywords: vec!["api".into()],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();
        let pol_seed = repo.get_workspace_context_export("WS-A").await.unwrap();
        assert!(
            repo.set_workspace_export_baseline_digests(
                "WS-A",
                pol_seed.export_revision,
                "full-base",
                "files-base"
            )
            .await
            .unwrap()
        );
        let (sum_rev, files_rev, sum_consumers) = repo
            .record_workspace_export_content_digests("WS-A", "full-summary-changed", "files-base")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sum_rev, pol_seed.export_revision + 1);
        assert_eq!(
            files_rev, pol_seed.files_export_revision,
            "files_export_revision must not bump on summary-only change"
        );
        assert_eq!(sum_consumers, vec!["WS-C".to_string()]);

        // Static files change notifies BOTH WS-B and WS-C and bumps both revisions.
        let (full_rev2, files_rev2, both_consumers) = repo
            .record_workspace_export_content_digests("WS-A", "full-files-changed", "files-v2")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(full_rev2, pol_seed.export_revision + 2);
        assert_eq!(files_rev2, pol_seed.files_export_revision + 1);
        assert_eq!(both_consumers, vec!["WS-B".to_string(), "WS-C".to_string()]);
        repo.replace_workspace_shared_context_bindings("WS-C", &[])
            .await
            .unwrap();

        // Conditional digest initialization must not overwrite an existing non-NULL digest.
        assert!(
            repo.set_workspace_shared_context_digest_if_null("WS-A", "d1")
                .await
                .unwrap()
        );
        assert_eq!(
            repo.get_workspace("WS-A")
                .await
                .unwrap()
                .shared_context_digest
                .as_deref(),
            Some("d1")
        );
        assert!(
            !repo
                .set_workspace_shared_context_digest_if_null("WS-A", "d2")
                .await
                .unwrap()
        );
        assert_eq!(
            repo.get_workspace("WS-A")
                .await
                .unwrap()
                .shared_context_digest
                .as_deref(),
            Some("d1")
        );

        // Cascade delete removes consumer bindings
        repo.delete_workspace("WS-B").await.unwrap();
        assert!(
            repo.list_consumer_workspace_ids_for_source("WORKSPACE_EXPORT", "WS-A")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn post_0037_summary_enabled_export_backfills_files_digest_and_preserves_on_summary_upsert()
     {
        let repo = setup_repo_with_workspaces().await;
        let (pol, _, _) = repo
            .upsert_workspace_context_export(
                "WS-A",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::OwnerGroup,
                    allowed_consumer_workspace_ids: vec![],
                    export_globs: vec!["artifacts/**".into()],
                    exclude_globs: vec![],
                    include_delivery_summary: true,
                    summary_max_entries: 5,
                    data_repo_exports: Vec::new(),
                },
            )
            .await
            .unwrap();
        // Simulate a row upgraded by migration 0037: last_content_digest populated,
        // last_files_content_digest NULL, and full_digest != files_digest due to delivery summary.
        sqlx::query(
            "UPDATE workspace_context_exports SET last_content_digest = ?, last_files_content_digest = NULL WHERE workspace_id = ?",
        )
        .bind("full-sum-1")
        .bind("WS-A")
        .execute(&repo.pool)
        .await
        .unwrap();

        let res = repo
            .record_workspace_export_content_digests("WS-A", "full-sum-1", "files-only-1")
            .await
            .unwrap();
        assert!(
            res.is_none(),
            "post-0037 unchanged summary-enabled export must backfill silently without bumping"
        );
        let after_backfill = repo.get_workspace_context_export("WS-A").await.unwrap();
        assert_eq!(after_backfill.export_revision, pol.export_revision);
        assert_eq!(
            after_backfill.files_export_revision,
            pol.files_export_revision
        );
        assert_eq!(
            after_backfill.last_files_content_digest.as_deref(),
            Some("files-only-1")
        );

        // Updating only summary_max_entries (!files_config_changed) must preserve last_files_content_digest.
        let (after_upsert, _, _) = repo
            .upsert_workspace_context_export(
                "WS-A",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::OwnerGroup,
                    allowed_consumer_workspace_ids: vec![],
                    export_globs: vec!["artifacts/**".into()],
                    exclude_globs: vec![],
                    include_delivery_summary: true,
                    summary_max_entries: 10,
                    data_repo_exports: Vec::new(),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            after_upsert.files_export_revision,
            pol.files_export_revision
        );
        assert_eq!(
            after_upsert.last_files_content_digest.as_deref(),
            Some("files-only-1")
        );
        assert!(after_upsert.last_content_digest.is_none());
    }

    #[tokio::test]
    async fn export_exclude_globs_persist_enforce_limit_and_bump_files_revision() {
        let repo = setup_repo_with_workspaces().await;
        let too_many: Vec<String> = (0..33).map(|i| format!("docs/skip-{i}.md")).collect();
        let err = repo
            .upsert_workspace_context_export(
                "WS-A",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::OwnerGroup,
                    export_globs: vec!["docs/**".into()],
                    exclude_globs: too_many,
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.http_status(), 400);

        let (p1, _, _) = repo
            .upsert_workspace_context_export(
                "WS-A",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::OwnerGroup,
                    export_globs: vec!["docs/**".into()],
                    exclude_globs: vec!["docs/internal/**".into(), "docs/internal/**".into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(p1.exclude_globs, vec!["docs/internal/**".to_string()]);
        let f_rev1 = p1.files_export_revision;

        let disc = repo.list_discoverable_shared_sources("WS-B").await.unwrap();
        assert_eq!(disc.workspace_exports.len(), 1);
        assert_eq!(
            disc.workspace_exports[0].exclude_globs,
            vec!["docs/internal/**".to_string()]
        );
        assert_eq!(disc.workspace_exports[0].files_export_revision, f_rev1);

        // Changing exclude_globs must bump files_export_revision and reset last_files_content_digest.
        repo.set_workspace_export_baseline_digests("WS-A", p1.export_revision, "full1", "files1")
            .await
            .unwrap();
        let (p2, _, _) = repo
            .upsert_workspace_context_export(
                "WS-A",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::OwnerGroup,
                    export_globs: vec!["docs/**".into()],
                    exclude_globs: vec!["docs/internal/**".into(), "docs/drafts/**".into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(p2.files_export_revision, f_rev1 + 1);
        assert!(p2.last_files_content_digest.is_none());
    }

    #[tokio::test]
    async fn auto_sync_origin_single_source_and_fail_closed_pause_work() {
        let repo = setup_repo_with_workspaces().await;
        let origin_meta = |paths: Vec<&str>, mode: taskflow_proto::OriginSyncMode| {
            taskflow_proto::SharedPackOriginMetadata {
                origin_workspace_id: "WS-ORIGIN".into(),
                origin_rel_paths: paths.into_iter().map(str::to_string).collect(),
                origin_content_digest: "0123456789abcdef".into(),
                synced_at: "2026-12-29T00:00:00Z".into(),
                sync_mode: mode,
                last_auto_sync_error: None,
                auto_sync_paused: false,
            }
        };

        let p1 = repo
            .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
                slug: "auto-p1".into(),
                name: "Auto P1".into(),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: KnowledgeVisibility::AllWorkspaces,
                allowed_workspace_ids: vec![],
                entries: vec![SharedKnowledgeEntryInput {
                    path: "api.md".into(),
                    title: "API".into(),
                    content_markdown: "# API v1".into(),
                }],
                origin_metadata: Some(origin_meta(
                    vec!["artifacts/api.md"],
                    taskflow_proto::OriginSyncMode::AutoOnCommit,
                )),
                auto_attach_rules: None,
            })
            .await
            .unwrap();
        assert_eq!(p1.revision, 1);

        // Duplicate active auto-sync origin path must be rejected (Single Source of Truth).
        let dup_err = repo
            .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
                slug: "auto-p2".into(),
                name: "Auto P2".into(),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: KnowledgeVisibility::AllWorkspaces,
                allowed_workspace_ids: vec![],
                entries: vec![SharedKnowledgeEntryInput {
                    path: "api.md".into(),
                    title: "API".into(),
                    content_markdown: "# API dup".into(),
                }],
                origin_metadata: Some(origin_meta(
                    vec!["artifacts/api.md"],
                    taskflow_proto::OriginSyncMode::AutoOnIdle,
                )),
                auto_attach_rules: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(dup_err, TaskFlowError::Conflict(_)));

        let active = repo
            .list_auto_sync_packs_for_origin_workspace("WS-ORIGIN")
            .await
            .unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].pack_id, p1.pack_id);

        // Fail-Closed failure recording pauses auto-sync WITHOUT modifying entries or revision.
        repo.record_shared_knowledge_pack_auto_sync_failure(&p1.pack_id, "secret hit")
            .await
            .unwrap();
        let after = repo
            .get_shared_knowledge_pack(&p1.pack_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.revision, 1);
        assert_eq!(after.entries[0].content_markdown, "# API v1");
        let meta = after.origin_metadata.unwrap();
        assert!(meta.auto_sync_paused);
        assert_eq!(meta.last_auto_sync_error.as_deref(), Some("secret hit"));

        assert!(
            repo.list_auto_sync_packs_for_origin_workspace("WS-ORIGIN")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn data_repo_exports_and_auto_attach_rules_persist_and_dedup() {
        let repo = setup_repo_with_workspaces().await;
        let auto_attach = taskflow_proto::AutoAttachRules {
            enabled: true,
            owner_groups: vec!["core".into()],
            stack_markers: vec!["Cargo.toml".into()],
            repo_url_globs: vec!["github.com/muidea/*".into()],
            default_enforcement: Some(taskflow_proto::GuardEnforcementMode::Advisory),
        };
        let pack = repo
            .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
                slug: "aa-pack".into(),
                name: "AA Pack".into(),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: KnowledgeVisibility::OwnerGroup,
                allowed_workspace_ids: vec![],
                entries: vec![SharedKnowledgeEntryInput {
                    path: "guide.md".into(),
                    title: "Guide".into(),
                    content_markdown: "# Guide".into(),
                }],
                origin_metadata: None,
                auto_attach_rules: Some(auto_attach.clone()),
            })
            .await
            .unwrap();
        assert_eq!(pack.auto_attach_rules.as_ref(), Some(&auto_attach));

        // Pure $DATA export (empty export_globs) is allowed when data_repo_exports is non-empty.
        let (pol, _, _) = repo
            .upsert_workspace_context_export(
                "WS-A",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::ExplicitWorkspaces,
                    allowed_consumer_workspace_ids: vec!["WS-B".into(), "WS-C".into()],
                    export_globs: vec![],
                    data_repo_exports: vec![taskflow_proto::DataRepoExportRule {
                        repo_id: "api-repo".into(),
                        globs: vec!["openapi.yaml".into(), "docs/*.md".into()],
                        exclude_globs: vec!["docs/drafts/**".into()],
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(pol.data_repo_exports.len(), 1);
        assert_eq!(pol.data_export_revision, 1);

        // F-07: record_workspace_data_export_snapshots excludes PinnedCommit consumers.
        repo.replace_workspace_shared_context_bindings(
            "WS-B",
            &[WorkspaceSharedContextBindingInput {
                alias: "pin-ws".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-A".into(),
                    version_mode: SharedVersionMode::PinnedCommit,
                    pinned_commit_sha: Some("a".repeat(40)),
                    selected_paths: vec![],
                    include_delivery_summary: false,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-C",
            &[WorkspaceSharedContextBindingInput {
                alias: "live-ws".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-A".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec![],
                    include_delivery_summary: false,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();
        let snap = taskflow_proto::DataRepoExportSnapshot {
            repo_id: "api-repo".into(),
            git_repo_url: "https://github.com/muidea/api.git".into(),
            commit_sha: Some("a".repeat(40)),
            content_digest: "d1".into(),
            files: vec![],
            oversized_paths: vec![],
        };
        let first = repo
            .record_workspace_data_export_snapshots("WS-A", std::slice::from_ref(&snap), "agg-1")
            .await
            .unwrap()
            .expect("first snapshot should notify FollowLatest consumers");
        assert_eq!(first.1, vec!["WS-C".to_string()]);
        // Identical aggregate digest must idempotently short-circuit.
        let second = repo
            .record_workspace_data_export_snapshots("WS-A", &[snap], "agg-1")
            .await
            .unwrap();
        assert!(second.is_none());
    }
}
