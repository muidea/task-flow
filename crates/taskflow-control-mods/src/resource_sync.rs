use crate::agent_transport::AgentTransport;
use modorch::ServiceHandle;
use std::collections::BTreeSet;
use std::sync::Arc;
use taskflow_proto::{
    ApiErrorBody, GitRepoSource, GovernanceSyncWorkspaceResult, NodeAdminStatus, NodeHealthStatus,
    ProcessDataStoreConfig, SyncWorkspaceResourcesRequest, SyncWorkspaceResourcesResponse,
    TaskFlowError, TaskFlowResult, Workspace, WorkspaceStatus, parse_credential_ref_id,
};
use taskflow_storage::TaskFlowRepo;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

pub async fn sync_workspace_resources_to_node(
    repo: &TaskFlowRepo,
    transport: &AgentTransport,
    ws: &Workspace,
    node_id: &str,
    node_endpoint: &str,
) -> TaskFlowResult<SyncWorkspaceResourcesResponse> {
    let ep = node_endpoint.trim_end_matches('/');
    if ep.is_empty() || taskflow_proto::is_sim_endpoint(ep) {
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
    let path = format!("/agent/v1/workspaces/{}/resources/sync", ws.workspace_id);
    let resp = transport
        .post_json(node_id, &path, &req, None)
        .await
        .map_err(|e| e.into_taskflow_error("agent resources/sync request failed"))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read agent resources/sync response: {e}")))?;
    if !status.is_success() {
        let parsed = serde_json::from_slice::<ApiErrorBody>(&bytes).ok();
        let code = parsed.as_ref().map(|e| e.code.clone());
        let msg = parsed
            .map(|e| e.message)
            .unwrap_or_else(|| String::from_utf8_lossy(&bytes).to_string());
        return Err(TaskFlowError::from_http_status_and_body(
            status.as_u16(),
            code.as_deref(),
            msg,
        ));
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
    transport: &AgentTransport,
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
            && !taskflow_proto::is_sim_endpoint(ep)
            && node_view.node.admin_status != NodeAdminStatus::Offline
            && node_view.node.health_status != NodeHealthStatus::Unreachable
            && transport.is_tunnel_connected(node_id).await;
        if !reachable {
            pending += 1;
            continue;
        }
        match sync_workspace_resources_to_node(repo, transport, &ws, node_id, ep).await {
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

async fn sync_workspace_resources_to_node_with_handle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    transport: &AgentTransport,
    ws: &Workspace,
    node_id: &str,
    node_endpoint: &str,
) -> TaskFlowResult<SyncWorkspaceResourcesResponse> {
    let ep = node_endpoint.trim_end_matches('/');
    if ep.is_empty() || taskflow_proto::is_sim_endpoint(ep) {
        return Err(TaskFlowError::InvalidRequest(
            "cannot sync runtime resources to simulated or empty endpoint".into(),
        ));
    }
    let payload = {
        let lease = repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .build_workspace_resources_payload(&ws.workspace_id)
            .await?
    };
    let req = SyncWorkspaceResourcesRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        payload,
    };
    let path = format!("/agent/v1/workspaces/{}/resources/sync", ws.workspace_id);
    let resp = transport
        .post_json(node_id, &path, &req, None)
        .await
        .map_err(|e| e.into_taskflow_error("agent resources/sync request failed"))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| TaskFlowError::Internal(format!("read agent resources/sync response: {e}")))?;
    if !status.is_success() {
        let parsed = serde_json::from_slice::<ApiErrorBody>(&bytes).ok();
        let code = parsed.as_ref().map(|e| e.code.clone());
        let msg = parsed
            .map(|e| e.message)
            .unwrap_or_else(|| String::from_utf8_lossy(&bytes).to_string());
        return Err(TaskFlowError::from_http_status_and_body(
            status.as_u16(),
            code.as_deref(),
            msg,
        ));
    }
    let parsed: SyncWorkspaceResourcesResponse = serde_json::from_slice(&bytes).map_err(|e| {
        TaskFlowError::Internal(format!("decode agent resources/sync response: {e}"))
    })?;
    let mark_res = {
        let lease = repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .mark_workspace_resource_synced(
                &ws.workspace_id,
                ws.current_epoch,
                parsed.synced_resource_digest.as_deref(),
            )
            .await
    };
    if let Err(err) = mark_res {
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

/// Short-lease variant of `propagate_workspace_resource_updates` that avoids holding
/// `ServiceLease<TaskFlowRepo>` across outbound tunnel/HTTP `.await` calls.
pub async fn propagate_workspace_resource_updates_with_handle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    transport: &AgentTransport,
    workspace_ids: &[String],
) -> (usize, usize) {
    let unique: BTreeSet<&str> = workspace_ids.iter().map(String::as_str).collect();
    let mut dispatched = 0usize;
    let mut pending = 0usize;

    for ws_id in unique {
        let ws = {
            let Ok(lease) = repo_handle.acquire() else {
                pending += 1;
                continue;
            };
            match lease.get_workspace(ws_id).await {
                Ok(ws) => ws,
                Err(_) => continue,
            }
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
        let node_view = {
            let Ok(lease) = repo_handle.acquire() else {
                pending += 1;
                continue;
            };
            match lease.get_node(node_id).await {
                Ok(nv) => nv,
                Err(_) => {
                    pending += 1;
                    continue;
                }
            }
        };
        let ep = node_view.node.endpoint.trim();
        let reachable = !ep.is_empty()
            && !taskflow_proto::is_sim_endpoint(ep)
            && node_view.node.admin_status != NodeAdminStatus::Offline
            && node_view.node.health_status != NodeHealthStatus::Unreachable
            && transport.is_tunnel_connected(node_id).await;
        if !reachable {
            pending += 1;
            continue;
        }
        match sync_workspace_resources_to_node_with_handle(repo_handle, transport, &ws, node_id, ep)
            .await
        {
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

/// Fan-out governance policy metadata sync across affected workspaces with bounded concurrency (<= 4).
pub async fn broadcast_governance_policy_updates(
    repo: &TaskFlowRepo,
    transport: &AgentTransport,
    workspace_ids: &[String],
) -> Vec<GovernanceSyncWorkspaceResult> {
    let unique: Vec<String> = workspace_ids
        .iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .cloned()
        .collect();
    if unique.is_empty() {
        return Vec::new();
    }
    let sem = Arc::new(Semaphore::new(4));
    let mut set = JoinSet::new();
    for ws_id in unique {
        let repo = repo.clone();
        let transport = transport.clone();
        let sem = sem.clone();
        set.spawn(async move {
            let _permit = sem.acquire_owned().await;
            let Ok(ws) = repo.get_workspace(&ws_id).await else {
                return GovernanceSyncWorkspaceResult {
                    workspace_id: ws_id,
                    status: "PENDING_OFFLINE".to_string(),
                    detail: Some("workspace not found".to_string()),
                };
            };
            if matches!(
                ws.status,
                WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
            ) || ws.current_epoch <= 0
            {
                return GovernanceSyncWorkspaceResult {
                    workspace_id: ws_id,
                    status: "PENDING_OFFLINE".to_string(),
                    detail: Some(format!("workspace in {:?} state", ws.status)),
                };
            }
            let Some(ref node_id) = ws.assigned_node_id else {
                return GovernanceSyncWorkspaceResult {
                    workspace_id: ws_id,
                    status: "PENDING_OFFLINE".to_string(),
                    detail: Some("workspace has no assigned node".to_string()),
                };
            };
            let Ok(node_view) = repo.get_node(node_id).await else {
                return GovernanceSyncWorkspaceResult {
                    workspace_id: ws_id,
                    status: "PENDING_OFFLINE".to_string(),
                    detail: Some(format!("node {} not found", node_id)),
                };
            };
            if !transport.is_node_live_reachable(&node_view.node).await {
                return GovernanceSyncWorkspaceResult {
                    workspace_id: ws_id,
                    status: "PENDING_OFFLINE".to_string(),
                    detail: Some(format!("node {} offline or unreachable", node_id)),
                };
            }
            let gov_update =
                match crate::control_http::resolve_governance_sync_update(&repo, &ws).await {
                    Ok(up) => up,
                    Err(err) => {
                        return GovernanceSyncWorkspaceResult {
                            workspace_id: ws_id,
                            status: "PENDING_OFFLINE".to_string(),
                            detail: Some(format!("compile_error: {err}")),
                        };
                    }
                };
            let (sync_resp, synced_rev) =
                crate::control_http::send_workspace_metadata_sync_to_endpoint_with_gov(
                    &transport,
                    node_id,
                    &ws,
                    false,
                    false,
                    Vec::new(),
                    gov_update,
                )
                .await;
            if sync_resp.is_some() {
                if let Some(rev) = synced_rev {
                    let _ = repo.mark_workspace_governance_synced(&ws_id, rev).await;
                }
                GovernanceSyncWorkspaceResult {
                    workspace_id: ws_id,
                    status: "SYNCED".to_string(),
                    detail: Some(format!(
                        "rev={}",
                        synced_rev.unwrap_or(ws.governance_policy_revision)
                    )),
                }
            } else {
                GovernanceSyncWorkspaceResult {
                    workspace_id: ws_id,
                    status: "PENDING_OFFLINE".to_string(),
                    detail: Some("agent metadata/sync request deferred".to_string()),
                }
            }
        });
    }

    let mut results = Vec::new();
    while let Some(res) = set.join_next().await {
        if let Ok(item) = res {
            results.push(item);
        }
    }
    results.sort_by(|a, b| a.workspace_id.cmp(&b.workspace_id));
    results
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
