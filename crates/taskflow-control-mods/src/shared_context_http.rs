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

pub(crate) async fn create_shared_knowledge_pack(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<CreateSharedKnowledgePackRequest>,
) -> Result<(StatusCode, Json<SharedKnowledgePack>), AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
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
    Json(req): Json<UpdateSharedKnowledgePackRequest>,
) -> Result<Json<SharedKnowledgePackMutationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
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
    // Pre-validate total materialized size before persisting.
    let pre_eval = crate::shared_context_sync::resolve_workspace_shared_context(
        &lease,
        Some(&*git_lease),
        &ws,
        Some(&req.bindings),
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
    let eval = crate::shared_context_sync::resolve_workspace_shared_context(
        &lease,
        Some(&*git_lease),
        &ws,
        None,
    )
    .await?;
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
