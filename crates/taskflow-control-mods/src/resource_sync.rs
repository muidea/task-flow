use std::collections::BTreeSet;
use taskflow_proto::{
    GitRepoSource, NodeAdminStatus, NodeHealthStatus, ProcessDataStoreConfig,
    SyncWorkspaceResourcesRequest, SyncWorkspaceResourcesResponse, TaskFlowError, TaskFlowResult,
    Workspace, WorkspaceStatus, parse_credential_ref_id,
};
use taskflow_storage::TaskFlowRepo;

pub async fn sync_workspace_resources_to_node(
    repo: &TaskFlowRepo,
    http: &reqwest::Client,
    cluster_token: &str,
    ws: &Workspace,
    node_endpoint: &str,
) -> TaskFlowResult<SyncWorkspaceResourcesResponse> {
    let ep = node_endpoint.trim_end_matches('/');
    if ep.is_empty() || ep.starts_with("sim://") {
        return Err(TaskFlowError::InvalidRequest(
            "cannot sync runtime resources to simulated or empty endpoint".into(),
        ));
    }
    let payload = repo
        .build_workspace_resources_payload(&ws.workspace_id)
        .await?;
    let req = SyncWorkspaceResourcesRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        payload,
    };
    let url = format!(
        "{ep}/agent/v1/workspaces/{}/resources/sync",
        ws.workspace_id
    );
    let mut builder = http.post(&url).json(&req);
    let tok = cluster_token.trim();
    if !tok.is_empty() {
        builder = builder.header("X-TaskFlow-Cluster-Token", tok);
    }
    let resp = builder.send().await.map_err(|e| {
        TaskFlowError::Internal(format!("agent resources/sync request failed: {e}"))
    })?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read agent resources/sync response: {e}")))?;
    if !status.is_success() {
        let msg = serde_json::from_slice::<serde_json::Value>(&bytes)
            .ok()
            .and_then(|v| {
                v.get("message")
                    .and_then(|m| m.as_str())
                    .map(str::to_string)
            })
            .unwrap_or_else(|| String::from_utf8_lossy(&bytes).to_string());
        return Err(match status.as_u16() {
            401 => TaskFlowError::Unauthorized(msg),
            404 => TaskFlowError::NotFound(msg),
            409 => TaskFlowError::Conflict(msg),
            400 => TaskFlowError::InvalidRequest(msg),
            _ => TaskFlowError::Internal(msg),
        });
    }
    let parsed: SyncWorkspaceResourcesResponse = serde_json::from_slice(&bytes).map_err(|e| {
        TaskFlowError::Internal(format!("decode agent resources/sync response: {e}"))
    })?;
    if let Err(err) = repo
        .mark_workspace_resource_synced(
            &ws.workspace_id,
            ws.current_epoch,
            parsed.synced_resource_digest.as_deref(),
        )
        .await
    {
        tracing::warn!(
            workspace_id = %ws.workspace_id,
            epoch = ws.current_epoch,
            error = %err,
            "failed persisting synced resource digest after agent resources/sync"
        );
        return Err(err);
    }
    Ok(parsed)
}

/// Propagates changed resource bundles to affected workspaces:
/// - `UNBOUND` / `COMPLETED` / `PAUSED`: no eager push (re-syncs on activate/resume).
/// - `ACTIVE` / `AWAITING_INPUT` / `MIGRATING`: do NOT interrupt; flagged `pending_sync` until next dispatch or manual sync.
/// - `IDLE` / `BLOCKED`: push immediately if hosted on a healthy reachable node.
///
/// Returns `(dispatched_count, pending_sync_count)`.
pub async fn propagate_workspace_resource_updates(
    repo: &TaskFlowRepo,
    http: &reqwest::Client,
    cluster_token: &str,
    workspace_ids: &[String],
) -> (usize, usize) {
    let unique: BTreeSet<&str> = workspace_ids.iter().map(String::as_str).collect();
    let mut dispatched = 0usize;
    let mut pending = 0usize;

    for ws_id in unique {
        let Ok(ws) = repo.get_workspace(ws_id).await else {
            continue;
        };
        if ws.assigned_node_id.is_none()
            || matches!(
                ws.status,
                WorkspaceStatus::Unbound | WorkspaceStatus::Completed | WorkspaceStatus::Paused
            )
        {
            continue;
        }
        if ws.resource_bundle_digest == ws.node_synced_resource_digest {
            continue;
        }
        if matches!(
            ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput | WorkspaceStatus::Migrating
        ) {
            pending += 1;
            continue;
        }
        let Some(ref node_id) = ws.assigned_node_id else {
            continue;
        };
        let Ok(node_view) = repo.get_node(node_id).await else {
            pending += 1;
            continue;
        };
        let ep = node_view.node.endpoint.trim();
        let reachable = !ep.is_empty()
            && !ep.starts_with("sim://")
            && node_view.node.admin_status != NodeAdminStatus::Offline
            && node_view.node.health_status != NodeHealthStatus::Unreachable;
        if !reachable {
            pending += 1;
            continue;
        }
        match sync_workspace_resources_to_node(repo, http, cluster_token, &ws, ep).await {
            Ok(_) => dispatched += 1,
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws.workspace_id,
                    node_id = %node_id,
                    error = %err,
                    "auto resources/sync to idle workspace failed; keeping pending_sync"
                );
                pending += 1;
            }
        }
    }

    (dispatched, pending)
}

/// Resolves `cred:<credential_id>` on `ProcessDataStoreConfig.credential_ref` transiently for outbound Agent RPCs.
pub async fn resolve_workspace_pds_for_agent(
    repo: &TaskFlowRepo,
    pds: Option<&ProcessDataStoreConfig>,
) -> Option<ProcessDataStoreConfig> {
    let mut cloned = pds?.clone();
    if let Some(ref raw) = cloned.credential_ref
        && parse_credential_ref_id(raw).is_some()
    {
        match repo.resolve_credential_ref_for_git(Some(raw)).await {
            Ok(Some(resolved)) => cloned.credential_ref = Some(resolved),
            Ok(None) => cloned.credential_ref = None,
            Err(err) => {
                tracing::warn!(error = %err, "failed resolving pds cred:<id> reference");
                cloned.credential_ref = None;
            }
        }
    }
    for r in &mut cloned.repos {
        let empty_or_none = r
            .credential_ref
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty);
        if empty_or_none {
            r.credential_ref = cloned.credential_ref.clone();
            continue;
        }
        if let Some(ref raw) = r.credential_ref
            && parse_credential_ref_id(raw).is_some()
        {
            match repo.resolve_credential_ref_for_git(Some(raw)).await {
                Ok(Some(resolved)) => r.credential_ref = Some(resolved),
                Ok(None) => r.credential_ref = None,
                Err(err) => {
                    tracing::warn!(
                        repo_id = %r.repo_id,
                        error = %err,
                        "failed resolving per-repo cred:<id> reference"
                    );
                    r.credential_ref = None;
                }
            }
        }
    }
    Some(cloned)
}

/// Resolves `cred:<credential_id>` on `GitRepoSource::External.credential_ref` transiently.
pub async fn resolve_external_git_token(
    repo: &TaskFlowRepo,
    git_source: &GitRepoSource,
    fallback: Option<String>,
) -> Option<String> {
    if let GitRepoSource::External {
        credential_ref: Some(raw),
        ..
    } = git_source
    {
        if parse_credential_ref_id(raw).is_some() {
            match repo.resolve_credential_ref_for_git(Some(raw)).await {
                Ok(Some(tok)) => return Some(tok),
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "failed resolving git_source cred:<id> reference");
                }
            }
        } else if !raw.trim().is_empty() {
            return Some(raw.trim().to_string());
        }
    }
    fallback
}
