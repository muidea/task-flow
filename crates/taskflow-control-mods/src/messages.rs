use modorch::{
    Destination, ExternalEventHub, FrameworkError, FrameworkResult, MessageEnvelope,
    MessageOptions, RequestHandle,
};
use serde_json::Value;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::Duration;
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

#[derive(Debug, Clone, Default)]
pub struct DeliveryStateMutation {
    pub commit_sha: Option<String>,
    pub commit_shas: std::collections::BTreeMap<String, String>,
    pub release_tag: Option<String>,
    pub note: Option<String>,
    pub only_if_unbound: bool,
    pub expected_item_id: Option<String>,
    pub expected_followup_count: Option<u32>,
    pub expected_reopen_count: Option<u32>,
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

#[derive(Debug, Clone, Default)]
pub struct WorkspaceRecoverReviewCyclesMsg;

#[derive(Debug, Clone)]
pub enum WorkspaceReviewCycleActionKind {
    Skip {
        reason: Option<String>,
        advance_baseline: bool,
    },
    Remediate {
        scope: Option<taskflow_proto::AutoRemediateMode>,
        user_note: Option<String>,
    },
    RetryReview {
        user_note: Option<String>,
    },
    ReleaseQueue,
}

#[derive(Debug, Clone)]
pub struct WorkspaceReviewCycleActionMsg {
    pub workspace_id: String,
    pub cycle_id: String,
    pub kind: WorkspaceReviewCycleActionKind,
}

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
    TaskFlowError::from_code_and_message(code, msg)
}

pub fn decode_agent_http_error(
    status: reqwest::StatusCode,
    body: &str,
    fallback_msg: String,
) -> TaskFlowError {
    if let Ok(parsed) = serde_json::from_str::<taskflow_proto::ApiErrorBody>(body) {
        let msg = if parsed.message.trim().is_empty() {
            fallback_msg
        } else {
            parsed.message
        };
        return TaskFlowError::from_http_status_and_body(status.as_u16(), Some(&parsed.code), msg);
    }
    TaskFlowError::from_http_status_and_body(status.as_u16(), None, fallback_msg)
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

pub(crate) const CONTROL_HUB_ADMISSION_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) fn request_external_wait<'a, T, R>(
    external: &'a ExternalEventHub,
    topic: &'static str,
    destination: Destination,
    request: T,
    options: MessageOptions,
) -> Pin<Box<dyn std::future::Future<Output = FrameworkResult<RequestHandle<R>>> + Send + 'a>>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
{
    Box::pin(external.request_wait(
        topic,
        destination,
        request,
        options,
        CONTROL_HUB_ADMISSION_TIMEOUT,
    ))
}

pub fn extract_payload<T: Send + Sync + 'static>(
    msg: &MessageEnvelope,
) -> modorch::FrameworkResult<Arc<T>> {
    msg.payload::<T>()
}

#[cfg(test)]
mod tests {
    use super::{decode_agent_http_error, map_hub_err};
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

    #[test]
    fn decode_agent_http_error_extracts_clean_message_and_deduplicates_prefixes() {
        let body = serde_json::json!({
            "code": "ERR_CONFLICT",
            "message": "conflict: workspace WS-1 is initializing on node; shared resources will sync automatically once ready"
        })
        .to_string();
        let err = decode_agent_http_error(
            reqwest::StatusCode::CONFLICT,
            &body,
            format!("node n1 /agent/v1/workspaces/WS-1/action returned 409 Conflict: {body}"),
        );
        assert!(matches!(err, TaskFlowError::Conflict(_)));
        let rendered = err.to_string();
        assert_eq!(
            rendered,
            "conflict: workspace WS-1 is initializing on node; shared resources will sync automatically once ready"
        );
        assert!(
            !rendered.contains("{\"code\""),
            "decoded error must not leak raw JSON: {rendered}"
        );

        let unknown_body = serde_json::json!({
            "code": "ERR_FUTURE_UNKNOWN",
            "message": "resource not found: future detail"
        })
        .to_string();
        let err_unknown = decode_agent_http_error(
            reqwest::StatusCode::NOT_FOUND,
            &unknown_body,
            "fallback".into(),
        );
        assert!(matches!(err_unknown, TaskFlowError::NotFound(_)));
        assert_eq!(err_unknown.to_string(), "resource not found: future detail");
    }
}
