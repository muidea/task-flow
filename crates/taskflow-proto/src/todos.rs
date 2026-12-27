use crate::model::{TaskPriority, WorkspaceStatus};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const MAX_TODO_TITLE_BYTES: usize = 160;
pub const MAX_TODO_SUMMARY_BYTES: usize = 1024;
pub const MAX_TODO_OPTIONS: usize = 6;
pub const MAX_TODO_OPTION_BYTES: usize = 160;
pub const MAX_TODO_RESOLUTION_NOTE_BYTES: usize = 512;
pub const MAX_OPEN_PERSISTED_TODOS_PER_WORKSPACE: usize = 32;

/// Truncate `s` to at most `max_bytes` UTF-8 bytes without splitting a scalar value.
pub fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TodoSourceLayer {
    Persisted,
    Derived,
}

impl TodoSourceLayer {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Persisted => "PERSISTED",
            Self::Derived => "DERIVED",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TodoKind {
    PlanConfirm,
    InfoSupplement,
    ManualFollowup,
    AwaitingInput,
    ReviewAwaitingHuman,
    DraftAwaitingReview,
    WorkspaceBlocked,
}

impl TodoKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PlanConfirm => "PLAN_CONFIRM",
            Self::InfoSupplement => "INFO_SUPPLEMENT",
            Self::ManualFollowup => "MANUAL_FOLLOWUP",
            Self::AwaitingInput => "AWAITING_INPUT",
            Self::ReviewAwaitingHuman => "REVIEW_AWAITING_HUMAN",
            Self::DraftAwaitingReview => "DRAFT_AWAITING_REVIEW",
            Self::WorkspaceBlocked => "WORKSPACE_BLOCKED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "PLAN_CONFIRM" => Some(Self::PlanConfirm),
            "INFO_SUPPLEMENT" => Some(Self::InfoSupplement),
            "MANUAL_FOLLOWUP" => Some(Self::ManualFollowup),
            "AWAITING_INPUT" => Some(Self::AwaitingInput),
            "REVIEW_AWAITING_HUMAN" => Some(Self::ReviewAwaitingHuman),
            "DRAFT_AWAITING_REVIEW" => Some(Self::DraftAwaitingReview),
            "WORKSPACE_BLOCKED" => Some(Self::WorkspaceBlocked),
            _ => None,
        }
    }

    pub fn is_persisted_kind(self) -> bool {
        matches!(
            self,
            Self::PlanConfirm | Self::InfoSupplement | Self::ManualFollowup
        )
    }

    pub fn is_soft_auto_resolvable(self) -> bool {
        matches!(self, Self::PlanConfirm | Self::InfoSupplement)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TodoStatus {
    Open,
    Resolved,
    Dismissed,
    Superseded,
}

impl TodoStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "OPEN",
            Self::Resolved => "RESOLVED",
            Self::Dismissed => "DISMISSED",
            Self::Superseded => "SUPERSEDED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "OPEN" => Some(Self::Open),
            "RESOLVED" => Some(Self::Resolved),
            "DISMISSED" => Some(Self::Dismissed),
            "SUPERSEDED" => Some(Self::Superseded),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TodoResolutionKind {
    ManualResolve,
    ManualDismiss,
    AutoOnUserTurn,
    AutoSuperseded,
}

impl TodoResolutionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ManualResolve => "MANUAL_RESOLVE",
            Self::ManualDismiss => "MANUAL_DISMISS",
            Self::AutoOnUserTurn => "AUTO_ON_USER_TURN",
            Self::AutoSuperseded => "AUTO_SUPERSEDED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "MANUAL_RESOLVE" => Some(Self::ManualResolve),
            "MANUAL_DISMISS" => Some(Self::ManualDismiss),
            "AUTO_ON_USER_TURN" => Some(Self::AutoOnUserTurn),
            "AUTO_SUPERSEDED" => Some(Self::AutoSuperseded),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TodoCreatedBy {
    TurnHarvest,
    OrchestratorApi,
    AdminUi,
    SelfInspection,
}

impl TodoCreatedBy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TurnHarvest => "TURN_HARVEST",
            Self::OrchestratorApi => "ORCHESTRATOR_API",
            Self::AdminUi => "ADMIN_UI",
            Self::SelfInspection => "SELF_INSPECTION",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "TURN_HARVEST" => Some(Self::TurnHarvest),
            "ORCHESTRATOR_API" => Some(Self::OrchestratorApi),
            "ADMIN_UI" => Some(Self::AdminUi),
            "SELF_INSPECTION" => Some(Self::SelfInspection),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TurnHumanActionNotice {
    pub kind: TodoKind,
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<TaskPriority>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceTodoRecord {
    pub todo_id: String,
    pub workspace_id: String,
    pub kind: TodoKind,
    pub status: TodoStatus,
    pub priority: TaskPriority,
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub options: Vec<String>,
    pub session_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_id: Option<String>,
    pub dedup_key: String,
    pub created_by: TodoCreatedBy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution_kind: Option<TodoResolutionKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution_note: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ControlTodoItem {
    pub todo_id: String,
    pub workspace_id: String,
    pub workspace_name: String,
    pub workspace_status: WorkspaceStatus,
    pub source_layer: TodoSourceLayer,
    pub kind: TodoKind,
    pub status: TodoStatus,
    pub priority: TaskPriority,
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub options: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_cycle_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interaction_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<TodoCreatedBy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution_kind: Option<TodoResolutionKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution_note: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkspaceTodoRequest {
    pub kind: TodoKind,
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub options: Vec<String>,
    #[serde(default)]
    pub priority: Option<TaskPriority>,
    #[serde(default)]
    pub session_key: Option<String>,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub item_id: Option<String>,
    #[serde(default)]
    pub turn_index: Option<u32>,
    #[serde(default)]
    pub draft_id: Option<String>,
    #[serde(default)]
    pub dedup_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateWorkspaceTodoStatusRequest {
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateWorkspaceTodoStatusResponse {
    pub todo: ControlTodoItem,
    pub open_total: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ListControlTodosResponse {
    pub items: Vec<ControlTodoItem>,
    pub open_total: i64,
    #[serde(default)]
    pub by_workspace_counts: BTreeMap<String, i64>,
    #[serde(default)]
    pub by_kind_counts: BTreeMap<String, i64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn todo_enums_roundtrip_and_classify_correctly() {
        for kind in [
            TodoKind::PlanConfirm,
            TodoKind::InfoSupplement,
            TodoKind::ManualFollowup,
            TodoKind::AwaitingInput,
            TodoKind::ReviewAwaitingHuman,
            TodoKind::DraftAwaitingReview,
            TodoKind::WorkspaceBlocked,
        ] {
            assert_eq!(TodoKind::parse(kind.as_str()), Some(kind));
            let json = serde_json::to_string(&kind).unwrap();
            let decoded: TodoKind = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, kind);
        }
        assert!(TodoKind::PlanConfirm.is_persisted_kind());
        assert!(TodoKind::InfoSupplement.is_persisted_kind());
        assert!(TodoKind::ManualFollowup.is_persisted_kind());
        assert!(!TodoKind::AwaitingInput.is_persisted_kind());
        assert!(!TodoKind::ReviewAwaitingHuman.is_persisted_kind());
        assert!(!TodoKind::DraftAwaitingReview.is_persisted_kind());
        assert!(!TodoKind::WorkspaceBlocked.is_persisted_kind());

        assert!(TodoKind::PlanConfirm.is_soft_auto_resolvable());
        assert!(TodoKind::InfoSupplement.is_soft_auto_resolvable());
        assert!(!TodoKind::ManualFollowup.is_soft_auto_resolvable());

        for st in [
            TodoStatus::Open,
            TodoStatus::Resolved,
            TodoStatus::Dismissed,
            TodoStatus::Superseded,
        ] {
            assert_eq!(TodoStatus::parse(st.as_str()), Some(st));
        }
        for rk in [
            TodoResolutionKind::ManualResolve,
            TodoResolutionKind::ManualDismiss,
            TodoResolutionKind::AutoOnUserTurn,
            TodoResolutionKind::AutoSuperseded,
        ] {
            assert_eq!(TodoResolutionKind::parse(rk.as_str()), Some(rk));
        }
        for cb in [
            TodoCreatedBy::TurnHarvest,
            TodoCreatedBy::OrchestratorApi,
            TodoCreatedBy::AdminUi,
            TodoCreatedBy::SelfInspection,
        ] {
            assert_eq!(TodoCreatedBy::parse(cb.as_str()), Some(cb));
        }
    }

    #[test]
    fn truncate_utf8_bytes_preserves_multibyte_boundaries() {
        let s = "确认方案A与B"; // each CJK char is 3 bytes
        assert_eq!(truncate_utf8_bytes(s, 0), "");
        assert_eq!(truncate_utf8_bytes(s, 2), "");
        assert_eq!(truncate_utf8_bytes(s, 3), "确");
        assert_eq!(truncate_utf8_bytes(s, 5), "确");
        assert_eq!(truncate_utf8_bytes(s, 6), "确认");
        assert_eq!(truncate_utf8_bytes(s, 100), s);
    }
}
