use modorch::{FrameworkError, MessageEnvelope};
use serde_json::Value;
use std::sync::{Arc, RwLock};
use taskflow_proto::{
    CommitTaskStateRequest, CreateNodeRequest, CreateTaskRequest, MigrateTaskRequest,
    ModorchRuntimeSummary, NodeHealthStatus, NodeHeartbeatRequest, PatchNodeRequest,
    ReportTaskStatusRequest, TaskActionRequest, TaskFlowError, TaskFlowResult, TaskLifecycleStatus,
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
pub struct TaskCreateMsg {
    pub req: CreateTaskRequest,
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TaskActionMsg {
    pub task_id: String,
    pub req: TaskActionRequest,
}

#[derive(Debug, Clone)]
pub struct TaskStateCommitMsg {
    pub task_id: String,
    pub req: CommitTaskStateRequest,
}

#[derive(Debug, Clone)]
pub struct TaskHandoverMsg {
    pub task_id: String,
    pub order_id: String,
    pub target_node_id: Option<String>,
    pub target_status: TaskLifecycleStatus,
    pub reset_progress: bool,
}

#[derive(Debug, Clone)]
pub struct TaskDeleteMsg {
    pub task_id: String,
}

#[derive(Debug, Clone)]
pub struct TaskReportMsg {
    pub task_id: String,
    pub req: ReportTaskStatusRequest,
}

#[derive(Debug, Clone)]
pub struct TaskPendingEvent {
    pub task_id: String,
    pub required_slots: i32,
    pub disk_quota_mb: i32,
    pub affinity_tags: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct MigrationExecuteMsg {
    pub task_id: String,
    pub req: MigrateTaskRequest,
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
        Err(match code {
            "ERR_EPOCH_FENCED" => TaskFlowError::EpochFenced(msg),
            "ERR_MIGRATION_IN_PROGRESS" => TaskFlowError::MigrationInProgress(msg),
            "ERR_NODE_NOT_SCHEDULABLE" => TaskFlowError::NodeNotSchedulable(msg),
            "ERR_INSUFFICIENT_SLOTS" => TaskFlowError::InsufficientSlots(msg),
            "ERR_INSUFFICIENT_DISK" => TaskFlowError::InsufficientDisk(msg),
            "ERR_GIT_SYNC_FAILED" => TaskFlowError::GitSyncFailed(msg),
            "ERR_NOT_FOUND" => TaskFlowError::NotFound(msg),
            "ERR_CONFLICT" => TaskFlowError::Conflict(msg),
            "ERR_INVALID_REQUEST" => TaskFlowError::InvalidRequest(msg),
            _ => TaskFlowError::Internal(msg),
        })
    }
}

pub fn map_hub_err(err: FrameworkError) -> TaskFlowError {
    TaskFlowError::Internal(format!("internal orchestration error: {err}"))
}

pub fn extract_payload<T: Send + Sync + 'static>(
    msg: &MessageEnvelope,
) -> modorch::FrameworkResult<Arc<T>> {
    msg.payload::<T>()
}
