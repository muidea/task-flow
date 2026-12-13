use modorch::{FrameworkError, MessageEnvelope};
use serde_json::Value;
use std::sync::{Arc, RwLock};
use taskflow_proto::{
    CommitWorkspaceStateRequest, CreateNodeRequest, CreateWorkspaceRequest,
    MigrateWorkspaceRequest, ModorchRuntimeSummary, NodeHealthStatus, NodeHeartbeatRequest,
    PatchNodeRequest, PendingInteraction, ReportWorkspaceStatusRequest, TaskFlowError,
    TaskFlowResult, TaskItemActionRequest, WorkspaceActionRequest, WorkspaceSeedFile,
    WorkspaceStatus,
};
use taskflow_storage::CompletedMigrationGc;

#[derive(Debug, Clone)]
pub struct NodeRegisterMsg(pub CreateNodeRequest);

#[derive(Debug, Clone)]
pub struct NodePatchMsg {
    pub node_id: String,
    pub req: PatchNodeRequest,
}

#[derive(Debug, Clone)]
pub struct NodeHeartbeatMsg {
    pub node_id: String,
    pub req: NodeHeartbeatRequest,
}

#[derive(Debug, Clone)]
pub struct NodeHealthChangedEvent {
    pub node_id: String,
    pub old_health: NodeHealthStatus,
    pub new_health: NodeHealthStatus,
}

#[derive(Debug, Clone)]
pub struct WorkspaceCreateMsg {
    pub req: CreateWorkspaceRequest,
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceContextMutateMsg {
    pub workspace_id: String,
    pub upserts: Vec<WorkspaceSeedFile>,
    pub deletes: Vec<String>,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct WorkspaceActionMsg {
    pub workspace_id: String,
    pub req: WorkspaceActionRequest,
    pub preferred_item_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TaskItemActionMsg {
    pub item_id: String,
    pub req: TaskItemActionRequest,
}

#[derive(Debug, Clone)]
pub struct WorkspaceStateCommitMsg {
    pub workspace_id: String,
    pub req: CommitWorkspaceStateRequest,
}

#[derive(Debug, Clone)]
pub struct WorkspaceHandoverMsg {
    pub workspace_id: String,
    pub order_id: String,
    pub target_node_id: Option<String>,
    pub target_status: WorkspaceStatus,
}

#[derive(Debug, Clone)]
pub struct WorkspaceDeleteMsg {
    pub workspace_id: String,
}

#[derive(Debug, Clone)]
pub struct WorkspaceReportMsg {
    pub workspace_id: String,
    pub req: ReportWorkspaceStatusRequest,
}

#[derive(Debug, Clone)]
pub struct WorkspaceProposalsMsg {
    pub workspace_id: String,
    pub epoch: i64,
    pub instance_token: String,
    pub interaction: PendingInteraction,
}

#[derive(Debug, Clone)]
pub struct WorkspaceDispatchNextMsg {
    pub workspace_id: String,
    pub preferred_item_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceReattachIdleMsg {
    pub workspace_id: String,
}

#[derive(Debug, Clone)]
pub struct WorkspaceSchedulableEvent {
    pub workspace_id: String,
}

#[derive(Debug, Clone)]
pub struct MigrationExecuteMsg {
    pub workspace_id: String,
    pub req: MigrateWorkspaceRequest,
    pub preferred_item_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceReclaimSubsessionsMsg {
    pub workspace_id: String,
    pub draft_ids: Option<Vec<String>>,
    pub include_idle_acp_sessions: bool,
    pub sweep_legacy_closed: bool,
    pub destroy_only: bool,
    pub wait_if_inflight: bool,
}

#[derive(Debug, Clone)]
pub struct DeliveryStateMutation {
    pub commit_sha: Option<String>,
    pub commit_shas: std::collections::BTreeMap<String, String>,
    pub release_tag: Option<String>,
    pub note: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceFlushDeliveryMdMsg {
    pub workspace_id: String,
    pub draft_ids: Option<Vec<String>>,
    pub mutation: Option<DeliveryStateMutation>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WorkspaceFlushDeliveryMdResult {
    #[serde(default)]
    pub updated_ids: Vec<String>,
    pub flushed_ids: Vec<String>,
    pub deferred: bool,
}

#[derive(Debug, Clone)]
pub struct MigrationGcMsg(pub CompletedMigrationGc);

#[derive(Clone, Default)]
pub struct RuntimeHealthSlot {
    app_name: Arc<RwLock<String>>,
    handle: Arc<RwLock<Option<modorch::ApplicationHandle>>>,
}

impl RuntimeHealthSlot {
    pub fn new(app_name: impl Into<String>) -> Self {
        Self {
            app_name: Arc::new(RwLock::new(app_name.into())),
            handle: Arc::new(RwLock::new(None)),
        }
    }

    pub fn attach(&self, handle: modorch::ApplicationHandle) {
        *self.handle.write().unwrap() = Some(handle);
    }

    pub fn summary(&self) -> ModorchRuntimeSummary {
        let app_name = self.app_name.read().unwrap().clone();
        let guard = self.handle.read().unwrap();
        let Some(handle) = guard.as_ref() else {
            return ModorchRuntimeSummary {
                application_name: app_name,
                application_state: "Starting".into(),
                ..Default::default()
            };
        };
        let health = handle.health();
        let metrics = handle.metrics();
        ModorchRuntimeSummary {
            application_name: health.name,
            application_state: format!("{:?}", health.state),
            ready: health.ready,
            live: health.live,
            pending_operations: health.pending.operations,
            active_tasks: metrics.tasks.tasks,
            active_timers: metrics.tasks.timers,
            hub_accepted: metrics.hub.accepted,
            hub_rejected: metrics.hub.rejected,
            hub_queued: metrics.hub.queued,
        }
    }
}

pub fn reply_result<T: serde::Serialize + Send + Sync + 'static>(
    res: TaskFlowResult<T>,
) -> modorch::FrameworkResult<modorch::HandlerReply> {
    let v = match res {
        Ok(val) => {
            serde_json::json!({ "ok": true, "data": serde_json::to_value(val).unwrap_or(Value::Null) })
        }
        Err(err) => serde_json::json!({
            "ok": false,
            "code": err.code(),
            "status": err.http_status(),
            "message": err.to_string(),
        }),
    };
    Ok(Arc::new(v))
}

pub fn decode_reply<T: serde::de::DeserializeOwned>(reply: Arc<Value>) -> TaskFlowResult<T> {
    let ok = reply.get("ok").and_then(Value::as_bool).unwrap_or(false);
    if ok {
        let data = reply.get("data").cloned().unwrap_or(Value::Null);
        serde_json::from_value::<T>(data)
            .map_err(|e| TaskFlowError::Internal(format!("decode reply error: {e}")))
    } else {
        let code = reply
            .get("code")
            .and_then(Value::as_str)
            .unwrap_or("ERR_INTERNAL");
        let msg = reply
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown error")
            .to_string();
        Err(taskflow_error_from_code(code, msg))
    }
}

pub fn taskflow_error_from_code(code: &str, msg: String) -> TaskFlowError {
    match code {
        "ERR_UNAUTHORIZED" => TaskFlowError::Unauthorized(msg),
        "ERR_EPOCH_FENCED" => TaskFlowError::EpochFenced(msg),
        "ERR_MIGRATION_IN_PROGRESS" => TaskFlowError::MigrationInProgress(msg),
        "ERR_NODE_NOT_SCHEDULABLE" => TaskFlowError::NodeNotSchedulable(msg),
        "ERR_CROSS_OS_INCOMPATIBLE" => TaskFlowError::CrossOsIncompatible(msg),
        "ERR_INSUFFICIENT_SLOTS" => TaskFlowError::InsufficientSlots(msg),
        "ERR_INSUFFICIENT_DISK" => TaskFlowError::InsufficientDisk(msg),
        "ERR_DIGEST_MISMATCH" => TaskFlowError::DigestMismatch(msg),
        "ERR_GIT_SYNC_FAILED" => TaskFlowError::GitSyncFailed(msg),
        "ERR_NOT_FOUND" => TaskFlowError::NotFound(msg),
        "ERR_CONFLICT" => TaskFlowError::Conflict(msg),
        "ERR_INVALID_REQUEST" => TaskFlowError::InvalidRequest(msg),
        "ERR_NODE_BUSY" => TaskFlowError::NodeBusy(msg),
        "ERR_UPDATE_FAILED" => TaskFlowError::UpdateFailed(msg),
        _ => TaskFlowError::Internal(msg),
    }
}

pub fn decode_agent_http_error(
    status: reqwest::StatusCode,
    body: &str,
    fallback_msg: String,
) -> TaskFlowError {
    if let Ok(parsed) = serde_json::from_str::<taskflow_proto::ApiErrorBody>(body) {
        return taskflow_error_from_code(&parsed.code, fallback_msg);
    }
    match status.as_u16() {
        400 => TaskFlowError::InvalidRequest(fallback_msg),
        401 | 403 => TaskFlowError::Unauthorized(fallback_msg),
        404 => TaskFlowError::NotFound(fallback_msg),
        409 => TaskFlowError::Conflict(fallback_msg),
        502 => TaskFlowError::GitSyncFailed(fallback_msg),
        _ => TaskFlowError::Internal(fallback_msg),
    }
}

pub fn map_hub_err(err: FrameworkError) -> TaskFlowError {
    if matches!(err, FrameworkError::CanceledBeforeStart(_)) {
        return TaskFlowError::Conflict(format!(
            "workspace is busy with another operation; please retry shortly ({err})"
        ));
    }
    if matches!(err, FrameworkError::Indeterminate(_)) {
        return TaskFlowError::Internal(format!(
            "orchestration timeout ({err}): operation may still be running in background; please retry shortly"
        ));
    }
    TaskFlowError::Internal(format!("internal orchestration error: {err}"))
}

pub fn extract_payload<T: Send + Sync + 'static>(
    msg: &MessageEnvelope,
) -> modorch::FrameworkResult<Arc<T>> {
    msg.payload::<T>()
}

#[cfg(test)]
mod tests {
    use super::map_hub_err;
    use modorch::FrameworkError;
    use taskflow_proto::TaskFlowError;

    #[test]
    fn map_hub_err_converts_canceled_before_start_to_conflict() {
        let mapped = map_hub_err(FrameworkError::CanceledBeforeStart(861));
        assert!(matches!(mapped, TaskFlowError::Conflict(_)));
        assert_eq!(mapped.http_status(), 409);
        assert!(mapped.to_string().contains("861"));

        let indet = map_hub_err(FrameworkError::Indeterminate(862));
        assert!(matches!(indet, TaskFlowError::Internal(_)));
        assert_eq!(indet.http_status(), 500);
    }
}
