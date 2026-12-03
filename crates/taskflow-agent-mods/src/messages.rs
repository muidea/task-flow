use serde_json::Value;
use std::sync::Arc;
use taskflow_proto::{
    ActivateTaskRequest, AgentTaskActionRequest, GcWorkspaceRequest, PrefetchRequest,
    QuiesceTaskRequest, TaskFlowError, TaskFlowResult,
};

#[derive(Debug, Clone)]
pub struct WorkspacePrefetchMsg(pub PrefetchRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceGcMsg(pub GcWorkspaceRequest);

#[derive(Debug, Clone)]
pub struct TaskActivateMsg(pub ActivateTaskRequest);

#[derive(Debug, Clone)]
pub struct TaskQuiesceMsg(pub QuiesceTaskRequest);

#[derive(Debug, Clone)]
pub struct TaskFencedEvent {
    pub task_id: String,
}

#[derive(Debug, Clone)]
pub struct AgentTaskActionMsg(pub AgentTaskActionRequest);

#[derive(Debug, Clone)]
pub struct TasksSnapshotMsg;

#[derive(Debug, Clone)]
pub struct HeartbeatTriggerMsg;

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
            .map_err(|e| TaskFlowError::Internal(format!("decode agent reply error: {e}")))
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
            "ERR_GIT_SYNC_FAILED" => TaskFlowError::GitSyncFailed(msg),
            "ERR_NOT_FOUND" => TaskFlowError::NotFound(msg),
            "ERR_CONFLICT" => TaskFlowError::Conflict(msg),
            "ERR_INVALID_REQUEST" => TaskFlowError::InvalidRequest(msg),
            _ => TaskFlowError::Internal(msg),
        })
    }
}
