use serde_json::Value;
use std::sync::Arc;
use taskflow_proto::{
    ActivateWorkspaceRequest, AgentTriageRequest, AgentWorkspaceActionRequest, ConsoleStreamEvent,
    ExecuteWorkspaceItemRequest, GcWorkspaceRequest, PrefetchWorkspaceRequest, PushDataRepoRequest,
    QuiesceWorkspaceRequest, RefreshDataRepoRequest, RunWorkspaceGuardsRequest,
    SyncDataRepoConfigRequest, SyncWorkspaceFilesRequest, SyncWorkspaceMetadataRequest,
    SyncWorkspaceResourcesRequest, SyncWorkspaceSharedContextRequest, TaskFlowError,
    TaskFlowResult, WorkspaceInputCommand,
};
use tokio::sync::broadcast;

#[derive(Debug, Clone)]
pub struct WorkspacePrefetchMsg(pub PrefetchWorkspaceRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceGcMsg(pub GcWorkspaceRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceActivateMsg(pub ActivateWorkspaceRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceQuiesceMsg(pub QuiesceWorkspaceRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceSyncFilesMsg(pub SyncWorkspaceFilesRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceSyncResourcesMsg(pub SyncWorkspaceResourcesRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceSyncSharedContextMsg(pub SyncWorkspaceSharedContextRequest);

#[derive(Debug, Clone)]
pub struct WorkspacePushDataRepoMsg(pub PushDataRepoRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceRefreshDataRepoMsg(pub RefreshDataRepoRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceSyncDataRepoConfigMsg(pub SyncDataRepoConfigRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceSyncMetadataMsg(pub SyncWorkspaceMetadataRequest);

#[derive(Debug, Clone)]
pub struct WorkspaceRunGuardsMsg {
    pub req: RunWorkspaceGuardsRequest,
    pub cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceGitStatusObservedMsg {
    pub workspace_id: String,
    pub started_at: std::time::Instant,
    pub layout_mode: taskflow_proto::DataStoreLayoutMode,
    pub data_repo: taskflow_proto::RepoGitStatus,
    pub data_repos: Vec<taskflow_proto::NamedRepoGitStatus>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceFencedEvent {
    pub workspace_id: String,
    pub expected_epoch: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceActionMsg {
    pub workspace_id: String,
    pub req: AgentWorkspaceActionRequest,
}

#[derive(Debug, Clone)]
pub struct WorkspaceExecuteItemMsg {
    pub workspace_id: String,
    pub req: ExecuteWorkspaceItemRequest,
}

#[derive(Debug, Clone)]
pub struct WorkspaceRuntimeQueryMsg {
    pub workspace_id: String,
    pub tail_lines: usize,
}

#[derive(Debug, Clone)]
pub struct WorkspaceInputMsg {
    pub workspace_id: String,
    pub cmd: WorkspaceInputCommand,
}

#[derive(Debug, Clone)]
pub struct WorkspaceStreamSubscribeMsg {
    pub workspace_id: String,
    pub since_seq: u64,
}

pub struct WorkspaceStreamSubscription {
    pub rx: broadcast::Receiver<ConsoleStreamEvent>,
    pub backfill: Vec<ConsoleStreamEvent>,
    pub truncation_notice: Option<ConsoleStreamEvent>,
}

#[derive(Debug, Clone)]
pub struct WorkspacesSnapshotMsg;

pub(crate) const AGENT_PROFILES_SNAPSHOT_LANE: &str = "__profiles__";
pub(crate) const AGENT_PROFILES_REFRESH_LANE: &str = "__profiles_refresh__";
pub(crate) const AGENT_PROFILE_OPTIONS_LANE_PREFIX: &str = "__profile_options__:";

#[derive(Debug, Clone)]
pub struct AgentProfilesSnapshotMsg;

#[derive(Debug, Clone)]
pub struct AgentProfilesSnapshotReply {
    pub profiles: Vec<taskflow_proto::AgentProfileInfo>,
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AgentProfilesRefreshMsg {
    pub req: taskflow_proto::RefreshNodeProfilesRequest,
}

#[derive(Debug, Clone)]
pub struct WorkspaceAcpProfileOptionsMsg {
    pub workspace_id: String,
    pub req: taskflow_proto::WorkspaceAcpProfileOptionsRequest,
}

#[derive(Debug, Clone)]
pub struct AgentTriageRunMsg {
    pub req: AgentTriageRequest,
}

#[derive(Debug, Clone)]
pub struct ContextRefreshAuditStartMsg {
    pub workspace_id: String,
    pub req: taskflow_proto::AgentContextRefreshAuditStartRequest,
}

#[derive(Debug, Clone)]
pub struct ContextRefreshAuditStatusMsg {
    pub workspace_id: String,
    pub job_id: String,
}

#[derive(Debug, Clone)]
pub struct ContextRefreshAuditCancelMsg {
    pub workspace_id: String,
    pub job_id: String,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionAuditStartMsg {
    pub workspace_id: String,
    pub req: taskflow_proto::AgentSelfInspectionAuditStartRequest,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionAuditStatusMsg {
    pub workspace_id: String,
    pub job_id: String,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionAuditCancelMsg {
    pub workspace_id: String,
    pub job_id: String,
}

#[derive(Debug, Clone)]
pub struct SelfInspectionYieldAllMsg;

#[derive(Debug, Clone)]
pub struct HeartbeatTriggerMsg;

#[derive(Debug, Clone)]
pub struct UpgradeQuiesceMsg;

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
        Err(TaskFlowError::from_code_and_message(code, msg))
    }
}
