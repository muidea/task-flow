use crate::control_http::{
    AppHttpError, HttpState, check_admin_auth, check_admin_or_orchestrator_auth,
};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use serde::Deserialize;
use taskflow_proto::{
    CreateSharedKnowledgePackRequest, DiscoverSharedContextResponse,
    MAX_WORKSPACE_SHARED_TOTAL_BYTES, NodeAdminStatus, NodeHealthStatus,
    PreviewWorkspaceSharedContextRequest, PreviewWorkspaceSharedContextResponse,
    PutWorkspaceSharedContextBindingsRequest, PutWorkspaceSharedContextBindingsResponse,
    SharedKnowledgePack, SharedKnowledgePackMutationResponse, SharedKnowledgePackReference,
    SharedKnowledgePackRevision, SyncWorkspaceSharedContextHttpRequest,
    SyncWorkspaceSharedContextHttpResponse, TaskFlowError, UpdateSharedKnowledgePackRequest,
    UpdateWorkspaceContextExportRequest, UpdateWorkspaceContextExportResponse,
    WorkspaceContextExportPolicy, WorkspaceSharedContextBinding, WorkspaceSharedContextView,
    WorkspaceStatus,
};

#[derive(Debug, Deserialize, Default)]
pub(crate) struct ListKnowledgePacksQuery {
    #[serde(default)]
    pub owner_group: Option<String>,
    #[serde(default)]
    pub q: Option<String>,
}

pub(crate) async fn list_shared_knowledge_packs(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<ListKnowledgePacksQuery>,
) -> Result<Json<Vec<SharedKnowledgePack>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let packs = lease
        .list_shared_knowledge_packs(q.owner_group.as_deref(), q.q.as_deref())
        .await?;
    Ok(Json(packs))
}

async fn populate_pack_origin_metadata(
    s: &HttpState,
    lease: &taskflow_storage::TaskFlowRepo,
    origin_metadata: &mut Option<taskflow_proto::SharedPackOriginMetadata>,
    force_refresh: bool,
) -> Result<(), AppHttpError> {
    let Some(meta) = origin_metadata.as_mut() else {
        return Ok(());
    };
    let origin_ws_id = meta.origin_workspace_id.trim().to_string();
    if origin_ws_id.is_empty() {
        *origin_metadata = None;
        return Ok(());
    }
    meta.origin_workspace_id = origin_ws_id.clone();
    let mut norm_paths = Vec::new();
    for raw in &meta.origin_rel_paths {
        let p = raw.trim().replace('\\', "/");
        let p = p.trim_start_matches('/').to_string();
        if p.is_empty() {
            continue;
        }
        if p.split('/').any(|seg| seg == "..") || p.contains('\0') {
            return Err(
                TaskFlowError::InvalidRequest(format!("invalid origin_rel_path '{raw}'")).into(),
            );
        }
        norm_paths.push(p);
    }
    norm_paths.sort();
    norm_paths.dedup();

    let ws_opt = lease.get_workspace(&origin_ws_id).await.ok();
    let commit_sha_opt = ws_opt
        .as_ref()
        .and_then(|w| w.head_commit_sha.as_deref())
        .map(str::trim)
        .filter(|c| !c.is_empty());
    let has_glob = norm_paths
        .iter()
        .any(|p| p.contains('*') || p.contains('?') || p.contains('['));
    if (norm_paths.is_empty() || has_glob)
        && let Some(commit_sha) = commit_sha_opt
        && let Ok(git) = s.git_handle.acquire()
    {
        let (patterns, excludes) = if norm_paths.is_empty() {
            match lease.get_workspace_context_export(&origin_ws_id).await {
                Ok(exp) => (exp.export_globs, exp.exclude_globs),
                Err(_) => (Vec::new(), Vec::new()),
            }
        } else {
            let excludes = lease
                .get_workspace_context_export(&origin_ws_id)
                .await
                .map(|e| e.exclude_globs)
                .unwrap_or_default();
            (norm_paths.clone(), excludes)
        };
        if !patterns.is_empty() {
            match git
                .list_tree_blobs_at_commit(&origin_ws_id, commit_sha)
                .await
            {
                Ok(blobs) => {
                    let mut expanded: Vec<String> = blobs
                        .into_iter()
                        .filter(|b| {
                            b.is_regular_file()
                                && !b.is_symlink()
                                && taskflow_proto::is_exportable_workspace_path(&b.path)
                                && taskflow_proto::matches_export_policy_path(
                                    &b.path, &patterns, &excludes,
                                )
                        })
                        .map(|b| b.path)
                        .collect();
                    expanded.sort();
                    expanded.dedup();
                    if !expanded.is_empty() {
                        norm_paths = expanded;
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        origin_workspace_id = %origin_ws_id,
                        error = %err,
                        "failed expanding shared pack origin_rel_paths from BuiltinGit"
                    );
                }
            }
        }
    }
    meta.origin_rel_paths = norm_paths;

    if (force_refresh || meta.origin_content_digest.trim().is_empty())
        && !meta.origin_rel_paths.is_empty()
        && let Some(commit_sha) = commit_sha_opt
        && let Ok(git) = s.git_handle.acquire()
    {
        match crate::self_inspection::compute_origin_paths_digest_from_builtin_git(
            &git,
            &origin_ws_id,
            commit_sha,
            &meta.origin_rel_paths,
        )
        .await
        {
            Ok(Some(digest)) => {
                meta.origin_content_digest = digest;
                meta.synced_at =
                    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
            }
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    origin_workspace_id = %origin_ws_id,
                    error = %err,
                    "failed computing shared pack origin_content_digest from BuiltinGit"
                );
            }
        }
    }
    if force_refresh || meta.synced_at.trim().is_empty() {
        meta.synced_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    }
    Ok(())
}

pub(crate) async fn create_shared_knowledge_pack(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(raw_body): Json<serde_json::Value>,
) -> Result<(StatusCode, Json<SharedKnowledgePack>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let explicit_sync_mode = raw_body
        .pointer("/origin_metadata/sync_mode")
        .is_some_and(|v| !v.is_null());
    let mut req: CreateSharedKnowledgePackRequest =
        serde_json::from_value(raw_body).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("invalid knowledge pack request: {e}"))
        })?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    if !explicit_sync_mode
        && let Some(ref mut meta) = req.origin_metadata
        && !meta.origin_workspace_id.trim().is_empty()
        && let Ok(settings) = lease.get_automation_policy_settings().await
    {
        meta.sync_mode = settings.origin_default_sync_mode;
    }
    populate_pack_origin_metadata(&s, &lease, &mut req.origin_metadata, false).await?;
    let pack = lease.create_shared_knowledge_pack(req).await?;
    Ok((StatusCode::CREATED, Json(pack)))
}

pub(crate) async fn get_shared_knowledge_pack(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(pack_id): Path<String>,
) -> Result<Json<SharedKnowledgePack>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let pack = lease
        .get_shared_knowledge_pack(&pack_id)
        .await?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!("shared knowledge pack '{pack_id}' not found"))
        })?;
    Ok(Json(pack))
}

pub(crate) async fn update_shared_knowledge_pack(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(pack_id): Path<String>,
    Json(raw_body): Json<serde_json::Value>,
) -> Result<Json<SharedKnowledgePackMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let explicit_null_auto_attach = raw_body
        .get("auto_attach_rules")
        .is_some_and(serde_json::Value::is_null);
    let mut req: UpdateSharedKnowledgePackRequest =
        serde_json::from_value(raw_body).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("invalid shared knowledge pack update: {e}"))
        })?;
    if explicit_null_auto_attach && req.auto_attach_rules.is_none() {
        req.clear_auto_attach_rules = true;
    }
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let existing = lease.get_shared_knowledge_pack(&pack_id).await?;
    let norm_entry_path = |raw: &str| -> String {
        raw.trim()
            .replace('\\', "/")
            .trim_start_matches('/')
            .to_string()
    };
    let entries_actually_changed = match (&req.entries, existing.as_ref()) {
        (Some(next_entries), Some(ex)) => {
            next_entries.len() != ex.entries.len()
                || next_entries.iter().zip(ex.entries.iter()).any(|(n, e)| {
                    norm_entry_path(&n.path) != norm_entry_path(&e.path)
                        || n.content_markdown != e.content_markdown
                })
        }
        (Some(_), None) => true,
        (None, _) => false,
    };
    let normalize_origin_paths = |paths: &[String]| -> Vec<String> {
        let mut out: Vec<String> = paths
            .iter()
            .map(|r| norm_entry_path(r))
            .filter(|p| !p.is_empty())
            .collect();
        out.sort();
        out.dedup();
        out
    };
    let origin_target_changed = match (
        &req.origin_metadata,
        existing.as_ref().and_then(|e| e.origin_metadata.as_ref()),
    ) {
        (Some(next), Some(prev)) => {
            next.origin_workspace_id.trim() != prev.origin_workspace_id.trim()
                || normalize_origin_paths(&next.origin_rel_paths)
                    != normalize_origin_paths(&prev.origin_rel_paths)
        }
        (Some(_), None) => true,
        _ => false,
    };
    if req.origin_metadata.is_none()
        && req.entries.is_some()
        && let Some(ex) = existing.as_ref()
    {
        req.origin_metadata = ex.origin_metadata.clone();
    }
    if req.origin_metadata.is_some() {
        let digest_empty = req
            .origin_metadata
            .as_ref()
            .is_some_and(|m| m.origin_content_digest.trim().is_empty());
        let force_refresh = entries_actually_changed || origin_target_changed || digest_empty;
        populate_pack_origin_metadata(&s, &lease, &mut req.origin_metadata, force_refresh).await?;
    }
    let (pack, affected) = lease.update_shared_knowledge_pack(&pack_id, req).await?;
    let (dispatched_count, pending_sync_count, skipped_quota_workspace_ids) =
        crate::shared_context_sync::recompute_and_propagate_shared_context_updates(
            &lease,
            Some(&s.git_handle),
            &s.transport,
            &affected,
        )
        .await;
    Ok(Json(SharedKnowledgePackMutationResponse {
        pack,
        affected_workspace_ids: affected,
        dispatched_count,
        pending_sync_count,
        skipped_quota_workspace_ids,
    }))
}

pub(crate) async fn delete_shared_knowledge_pack(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(pack_id): Path<String>,
) -> Result<StatusCode, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    lease.delete_shared_knowledge_pack(&pack_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn list_shared_knowledge_pack_references(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(pack_id): Path<String>,
) -> Result<Json<Vec<SharedKnowledgePackReference>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    if lease.get_shared_knowledge_pack(&pack_id).await?.is_none() {
        return Err(TaskFlowError::NotFound(format!(
            "shared knowledge pack '{pack_id}' not found"
        ))
        .into());
    }
    let refs = lease
        .list_shared_knowledge_pack_references(&pack_id)
        .await?;
    Ok(Json(refs))
}

pub(crate) async fn list_shared_knowledge_pack_revisions(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(pack_id): Path<String>,
) -> Result<Json<Vec<SharedKnowledgePackRevision>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    if lease.get_shared_knowledge_pack(&pack_id).await?.is_none() {
        return Err(TaskFlowError::NotFound(format!(
            "shared knowledge pack '{pack_id}' not found"
        ))
        .into());
    }
    let revs = lease.list_shared_knowledge_pack_revisions(&pack_id).await?;
    Ok(Json(revs))
}

pub(crate) async fn get_workspace_context_export(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<WorkspaceContextExportPolicy>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let policy = lease.get_workspace_context_export(&ws_id).await?;
    Ok(Json(policy))
}

pub(crate) async fn put_workspace_context_export(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<UpdateWorkspaceContextExportRequest>,
) -> Result<Json<UpdateWorkspaceContextExportResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let (mut policy, affected, revoked) =
        lease.upsert_workspace_context_export(&ws_id, req).await?;
    if policy.enabled {
        match lease.get_workspace(&ws_id).await {
            Ok(source_ws) => {
                match crate::shared_context_sync::compute_workspace_export_content_digests(
                    &lease,
                    Some(&s.git_handle),
                    &source_ws,
                    &policy,
                )
                .await
                {
                    Ok(baseline_digests) => {
                        match lease
                            .set_workspace_export_baseline_digests(
                                &ws_id,
                                policy.export_revision,
                                &baseline_digests.full_digest,
                                &baseline_digests.files_digest,
                            )
                            .await
                        {
                            Ok(true) => {
                                policy.last_content_digest = Some(baseline_digests.full_digest);
                                policy.last_files_content_digest =
                                    Some(baseline_digests.files_digest);
                            }
                            Ok(false) => {}
                            Err(err) => {
                                tracing::warn!(
                                    workspace_id = %ws_id,
                                    error = %err,
                                    "failed persisting baseline export content digest"
                                );
                            }
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %ws_id,
                            error = %err,
                            "failed computing baseline export content digest after export policy update"
                        );
                    }
                }
            }
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws_id,
                    error = %err,
                    "failed loading workspace while computing baseline export content digest"
                );
            }
        }
    }
    // Forward updated data_repo_exports to live node so next checkpoint scans the new rules immediately.
    if let Ok(source_ws) = lease.get_workspace(&ws_id).await
        && matches!(
            source_ws.status,
            taskflow_proto::WorkspaceStatus::Idle
                | taskflow_proto::WorkspaceStatus::Active
                | taskflow_proto::WorkspaceStatus::Blocked
        )
        && let Some(ref node_id) = source_ws.assigned_node_id
        && source_ws.current_epoch > 0
        && s.transport.is_tunnel_connected(node_id).await
    {
        let meta_req = taskflow_proto::SyncWorkspaceMetadataRequest {
            workspace_id: ws_id.clone(),
            epoch: source_ws.current_epoch,
            instance_token: source_ws.instance_token.clone().unwrap_or_default(),
            data_repo_exports: Some(if policy.enabled {
                policy.data_repo_exports.clone()
            } else {
                Vec::new()
            }),
            ..Default::default()
        };
        let path = format!("/agent/v1/workspaces/{ws_id}/metadata/sync");
        let _ = s
            .transport
            .post_json(
                node_id,
                &path,
                &meta_req,
                Some(std::time::Duration::from_secs(10)),
            )
            .await;
    }
    let (dispatched_count, pending_sync_count, _) =
        crate::shared_context_sync::recompute_and_propagate_shared_context_updates(
            &lease,
            Some(&s.git_handle),
            &s.transport,
            &affected,
        )
        .await;
    Ok(Json(UpdateWorkspaceContextExportResponse {
        workspace_id: ws_id,
        policy,
        affected_consumer_workspace_ids: affected,
        revoked_consumer_workspace_ids: revoked,
        dispatched_count,
        pending_sync_count,
    }))
}

pub(crate) async fn discover_workspace_shared_context(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<DiscoverSharedContextResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let resp = lease.list_discoverable_shared_sources(&ws_id).await?;
    Ok(Json(resp))
}

pub(crate) async fn get_workspace_shared_context_bindings(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<Vec<WorkspaceSharedContextBinding>>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let _ = lease.get_workspace(&ws_id).await?;
    let bindings = lease.list_workspace_shared_context_bindings(&ws_id).await?;
    Ok(Json(bindings))
}

pub(crate) async fn put_workspace_shared_context_bindings(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    Json(req): Json<PutWorkspaceSharedContextBindingsRequest>,
) -> Result<Json<PutWorkspaceSharedContextBindingsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    let git_lease = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(format!("builtin-git acquire failed: {e}")))?;
    // Pre-validate PINNED_COMMIT SHAs against visibility rules and upstream BuiltinGit before persisting.
    for inp in &req.bindings {
        if let taskflow_proto::SharedContextBindingSource::WorkspaceExport {
            source_workspace_id,
            version_mode: taskflow_proto::SharedVersionMode::PinnedCommit,
            pinned_commit_sha,
            ..
        } = &inp.source
        {
            let clean_src = source_workspace_id.trim();
            if clean_src == ws_id {
                return Err(TaskFlowError::InvalidRequest(
                    "workspace cannot bind to its own context export".into(),
                )
                .into());
            }
            let src_ws = lease.get_workspace(clean_src).await?;
            let src_policy = lease.get_workspace_context_export(clean_src).await?;
            if !taskflow_proto::is_export_visible_to_workspace(
                src_policy.enabled,
                src_policy.visibility,
                clean_src,
                &src_ws.owner_group,
                &src_policy.allowed_consumer_workspace_ids,
                &ws.workspace_id,
                &ws.owner_group,
            ) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "SHARED_CONTEXT_ACCESS_DENIED: workspace '{clean_src}' export is disabled or not visible to '{}'",
                    ws.workspace_id
                ))
                .into());
            }
            let raw_sha = pinned_commit_sha.as_deref().ok_or_else(|| {
                TaskFlowError::InvalidRequest(format!(
                    "binding '{}' requires pinned_commit_sha for PINNED_COMMIT",
                    inp.alias
                ))
            })?;
            let clean_sha = taskflow_proto::validate_pinned_commit_sha(raw_sha)?;
            if !git_lease.commit_exists(clean_src, &clean_sha).await? {
                return Err(TaskFlowError::NotFound(format!(
                    "binding '{}': upstream workspace '{clean_src}' commit '{clean_sha}' not found",
                    inp.alias
                ))
                .into());
            }
        }
    }
    // Pre-validate total materialized size before persisting (strict unisolated check).
    let pre_eval = crate::shared_context_sync::resolve_workspace_shared_context_with_options(
        &lease,
        Some(&*git_lease),
        &ws,
        Some(&req.bindings),
        false,
    )
    .await?;
    if pre_eval.total_bytes > MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "total materialized shared context ({} bytes) exceeds limit ({MAX_WORKSPACE_SHARED_TOTAL_BYTES} bytes)",
            pre_eval.total_bytes
        ))
        .into());
    }
    let bindings = lease
        .replace_workspace_shared_context_bindings(&ws_id, &req.bindings)
        .await?;
    let eval = crate::shared_context_sync::resolve_workspace_shared_context(
        &lease,
        Some(&*git_lease),
        &ws,
        None,
    )
    .await?;
    lease
        .set_workspace_shared_context_digest(&ws_id, eval.payload.bundle_digest.as_deref())
        .await?;
    drop(git_lease);
    let (dispatched_count, pending_sync_count) =
        crate::shared_context_sync::propagate_workspace_shared_context_updates(
            &lease,
            Some(&s.git_handle),
            &s.transport,
            std::slice::from_ref(&ws_id),
        )
        .await;
    let refreshed = lease.get_workspace(&ws_id).await?;
    let pending_sync =
        refreshed.shared_context_digest != refreshed.node_synced_shared_context_digest;
    Ok(Json(PutWorkspaceSharedContextBindingsResponse {
        workspace_id: ws_id,
        bindings,
        shared_context_digest: refreshed.shared_context_digest,
        node_synced_shared_context_digest: refreshed.node_synced_shared_context_digest,
        pending_sync,
        dispatched_count,
        pending_sync_count,
        warnings: eval.warnings,
    }))
}

pub(crate) async fn preview_workspace_shared_context(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<PreviewWorkspaceSharedContextRequest>>,
) -> Result<Json<PreviewWorkspaceSharedContextResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    let git_lease = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(format!("builtin-git acquire failed: {e}")))?;
    let eval = crate::shared_context_sync::resolve_workspace_shared_context(
        &lease,
        Some(&*git_lease),
        &ws,
        req.bindings.as_deref(),
    )
    .await?;
    let files: Vec<_> = eval
        .payload
        .files
        .iter()
        .map(|f| taskflow_proto::ResolvedSharedContextFileSummary {
            rel_path: f.rel_path.clone(),
            source_label: f.source_label.clone(),
            sha256: f.sha256.clone(),
            size_bytes: f.size_bytes,
        })
        .collect();
    Ok(Json(PreviewWorkspaceSharedContextResponse {
        workspace_id: ws_id,
        bundle_digest: eval.payload.bundle_digest,
        file_count: files.len(),
        total_bytes: eval.total_bytes,
        total_redaction_hits: eval.total_redaction_hits,
        upstream_newer_available: eval.upstream_newer_available,
        upstream_updates: eval.payload.upstream_updates,
        warnings: eval.warnings,
        conflicts: eval.conflicts,
        bindings: eval.binding_statuses,
        files,
    }))
}

pub(crate) async fn post_sync_workspace_shared_context(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<SyncWorkspaceSharedContextHttpRequest>>,
) -> Result<Json<SyncWorkspaceSharedContextHttpResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let force = body.map(|b| b.0.force).unwrap_or(false);
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    if lease.is_workspace_activating_on_node(&ws.workspace_id, ws.assigned_node_id.as_deref()) {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{}' is initializing on node; shared context will sync automatically once ready",
            ws.workspace_id
        ))
        .into());
    }
    if matches!(
        ws.status,
        WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput
    ) && !force
    {
        return Err(TaskFlowError::Conflict(
            "workspace is currently ACTIVE or AWAITING_INPUT; wait for next item/idle or pass force=true"
                .into(),
        )
        .into());
    }
    if ws.status == WorkspaceStatus::Migrating {
        return Err(TaskFlowError::Conflict(
            "workspace is migrating; wait for migration completion".into(),
        )
        .into());
    }
    let Some(ref node_id) = ws.assigned_node_id else {
        return Err(
            TaskFlowError::Conflict("workspace is not hosted on an assigned node".into()).into(),
        );
    };
    let node_view = lease.get_node(node_id).await?;
    if node_view.node.admin_status == NodeAdminStatus::Offline
        || node_view.node.health_status == NodeHealthStatus::Unreachable
        || taskflow_proto::is_sim_endpoint(&node_view.node.endpoint)
        || !s.transport.is_tunnel_connected(node_id).await
    {
        return Err(TaskFlowError::Conflict(format!(
            "hosted node '{node_id}' is offline or unreachable"
        ))
        .into());
    }
    let git_lease = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(format!("builtin-git acquire failed: {e}")))?;
    if ws.shared_context_digest.is_none() {
        let pre = crate::shared_context_sync::resolve_workspace_shared_context_for_sync(
            &lease,
            Some(&*git_lease),
            &ws,
        )
        .await?;
        if let Some(ref digest) = pre.bundle_digest {
            let _ = lease
                .set_workspace_shared_context_digest_if_null(&ws.workspace_id, digest)
                .await?;
        }
    }
    let synced = crate::shared_context_sync::sync_workspace_shared_context_to_node(
        &lease,
        Some(&*git_lease),
        &s.transport,
        &ws,
        node_id,
        &node_view.node.endpoint,
    )
    .await?;
    Ok(Json(SyncWorkspaceSharedContextHttpResponse {
        workspace_id: ws_id,
        synced_shared_context_digest: synced.synced_shared_context_digest,
        materialized_file_count: synced.materialized_file_count,
        total_bytes: synced.total_bytes,
        dispatched: true,
    }))
}

pub(crate) async fn get_workspace_shared_context_view(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
) -> Result<Json<WorkspaceSharedContextView>, AppHttpError> {
    check_admin_or_orchestrator_auth(&s, &headers, &ws_id)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(&ws_id).await?;
    let git_lease = s
        .git_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(format!("builtin-git acquire failed: {e}")))?;
    let mut eval = crate::shared_context_sync::resolve_workspace_shared_context(
        &lease,
        Some(&*git_lease),
        &ws,
        None,
    )
    .await?;
    match lease.list_workspace_items(&ws_id).await {
        Ok(items) => {
            let hits = aggregate_shared_ref_hits(&items);
            for st in &mut eval.binding_statuses {
                let key = st.alias.trim().to_ascii_lowercase();
                if let Some((cnt, ts)) = hits.get(&key) {
                    st.recent_hit_count = *cnt;
                    st.last_hit_at = ts.clone();
                }
            }
        }
        Err(err) => {
            tracing::warn!(
                workspace_id = %ws_id,
                error = %err,
                "failed reading workspace items for shared_ref hit telemetry"
            );
        }
    }
    let files = eval
        .payload
        .files
        .iter()
        .map(|f| taskflow_proto::ResolvedSharedContextFileSummary {
            rel_path: f.rel_path.clone(),
            source_label: f.source_label.clone(),
            sha256: f.sha256.clone(),
            size_bytes: f.size_bytes,
        })
        .collect();
    let pending_sync = ws.shared_context_digest != ws.node_synced_shared_context_digest;
    Ok(Json(WorkspaceSharedContextView {
        workspace_id: ws_id,
        shared_context_digest: ws.shared_context_digest,
        node_synced_shared_context_digest: ws.node_synced_shared_context_digest,
        pending_sync,
        upstream_newer_available: eval.upstream_newer_available,
        upstream_updates: eval.payload.upstream_updates,
        index_markdown: eval.payload.index_markdown,
        bindings: eval.binding_statuses,
        files,
    }))
}

fn aggregate_shared_ref_hits(
    items: &[taskflow_proto::TaskItem],
) -> std::collections::HashMap<String, (u32, Option<String>)> {
    let mut recent: Vec<&taskflow_proto::TaskItem> = items
        .iter()
        .filter(|it| {
            let status_ok = it.status == taskflow_proto::TaskItemStatus::Completed
                || (it.status == taskflow_proto::TaskItemStatus::SessionIdle
                    && it.is_multiturn_acp());
            let is_lifecycle_close = it.turn_harvest.is_none()
                && crate::subsession_lifecycle::is_session_lifecycle_close_outcome(
                    it.structured_outcome.as_ref(),
                );
            status_ok
                && !crate::control_http::is_review_session_task_item(it)
                && !is_lifecycle_close
        })
        .collect();
    recent.sort_by(|a, b| {
        let ta = a
            .completed_at
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(a.updated_at.as_str());
        let tb = b
            .completed_at
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(b.updated_at.as_str());
        (tb, b.item_id.as_str()).cmp(&(ta, a.item_id.as_str()))
    });
    let mut out: std::collections::HashMap<String, (u32, Option<String>)> =
        std::collections::HashMap::new();
    for it in recent.into_iter().take(30) {
        let ts = it
            .completed_at
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(it.updated_at.as_str());
        let Some(arr) = it
            .structured_outcome
            .as_ref()
            .and_then(|v| v.get("shared_ref_aliases"))
            .and_then(serde_json::Value::as_array)
        else {
            continue;
        };
        let mut seen_in_turn = std::collections::HashSet::new();
        for alias_val in arr {
            let Some(alias) = alias_val.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                continue;
            };
            let key = alias.to_ascii_lowercase();
            if !seen_in_turn.insert(key.clone()) {
                continue;
            }
            let entry = out.entry(key).or_insert_with(|| (0, None));
            entry.0 = entry.0.saturating_add(1);
            if entry.1.as_deref().is_none_or(|prev| ts > prev) {
                entry.1 = Some(ts.to_string());
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::aggregate_shared_ref_hits;
    use serde_json::json;
    use taskflow_proto::{TaskItem, TaskItemStatus};

    fn mk_item(id: &str, status: TaskItemStatus, ts: &str, aliases: Vec<&str>) -> TaskItem {
        TaskItem {
            item_id: id.into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-1".into(),
            step_index: 1,
            depends_on: vec![],
            name: id.into(),
            exec_type: "ACP".into(),
            driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
            driver_config: None,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: std::collections::BTreeMap::new(),
            resumable: true,
            cross_platform: true,
            status,
            progress_pct: 100,
            structured_outcome: Some(json!({ "shared_ref_aliases": aliases })),
            turn_harvest: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: ts.into(),
            completed_at: (status == TaskItemStatus::Completed).then(|| ts.to_string()),
        }
    }

    #[test]
    fn aggregate_shared_ref_hits_counts_and_caps_at_recent_30_turns() {
        let mut items = Vec::new();
        // Oldest item (index 0) should be evicted by 30 newer finished turns.
        items.push(mk_item(
            "ITM-OLD",
            TaskItemStatus::Completed,
            "2026-12-01T00:00:00Z",
            vec!["alpha"],
        ));
        for i in 1..=30 {
            let ts = format!("2026-12-02T00:{i:02}:00Z");
            let aliases = if i % 10 == 0 {
                vec!["Alpha", "alpha", "beta"]
            } else {
                vec!["beta"]
            };
            items.push(mk_item(
                &format!("ITM-{i}"),
                TaskItemStatus::Completed,
                &ts,
                aliases,
            ));
        }
        items.push(mk_item(
            "ITM-RUN",
            TaskItemStatus::Running,
            "2026-12-03T00:00:00Z",
            vec!["alpha"],
        ));
        let hits = aggregate_shared_ref_hits(&items);
        assert_eq!(
            hits.get("alpha"),
            Some(&(3, Some("2026-12-02T00:30:00Z".into())))
        );
        assert_eq!(
            hits.get("beta"),
            Some(&(30, Some("2026-12-02T00:30:00Z".into())))
        );

        // 30 newer turns without shared_ref_aliases must evict older hits completely.
        let mut eviction_items = vec![mk_item(
            "ITM-HIT-OLD",
            TaskItemStatus::Completed,
            "2026-12-01T00:00:00Z",
            vec!["gamma"],
        )];
        for i in 1..=30 {
            let mut empty_turn = mk_item(
                &format!("ITM-EMPTY-{i}"),
                TaskItemStatus::Completed,
                &format!("2026-12-02T00:{i:02}:00Z"),
                vec![],
            );
            empty_turn.structured_outcome = None;
            eviction_items.push(empty_turn);
        }
        assert!(aggregate_shared_ref_hits(&eviction_items).is_empty());

        // Multiturn SessionIdle is counted using updated_at; review-* items are excluded.
        let mut idle_mt = mk_item(
            "ITM-MT-IDLE",
            TaskItemStatus::SessionIdle,
            "2026-12-03T01:00:00Z",
            vec!["delta", "Delta"],
        );
        idle_mt.driver_config = Some(json!({
            "session_mode": "MULTI_TURN",
            "session_key": "main"
        }));
        let mut review_item = mk_item(
            "ITM-REV",
            TaskItemStatus::Completed,
            "2026-12-03T02:00:00Z",
            vec!["rev_alias"],
        );
        review_item.structured_outcome = Some(json!({
            "is_review_session": true,
            "session_key": "review-rcy1",
            "shared_ref_aliases": ["rev_alias"]
        }));
        let mt_hits = aggregate_shared_ref_hits(&[idle_mt, review_item]);
        assert_eq!(
            mt_hits.get("delta"),
            Some(&(1, Some("2026-12-03T01:00:00Z".into())))
        );
        assert!(!mt_hits.contains_key("rev_alias"));
    }
}
