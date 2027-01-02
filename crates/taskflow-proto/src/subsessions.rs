use crate::model::AcpPermissionMode;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ManagedSubsessionStatus {
    #[default]
    Pending,
    Running,
    PendingMainReview,
    Reviewing,
    ReworkRequested,
    Accepted,
    Cancelled,
    Destroyed,
    Failed,
}

impl ManagedSubsessionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Running => "RUNNING",
            Self::PendingMainReview => "PENDING_MAIN_REVIEW",
            Self::Reviewing => "REVIEWING",
            Self::ReworkRequested => "REWORK_REQUESTED",
            Self::Accepted => "ACCEPTED",
            Self::Cancelled => "CANCELLED",
            Self::Destroyed => "DESTROYED",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "PENDING" => Some(Self::Pending),
            "RUNNING" => Some(Self::Running),
            "PENDING_MAIN_REVIEW" => Some(Self::PendingMainReview),
            "REVIEWING" => Some(Self::Reviewing),
            "REWORK_REQUESTED" => Some(Self::ReworkRequested),
            "ACCEPTED" => Some(Self::Accepted),
            "CANCELLED" | "CANCELED" => Some(Self::Cancelled),
            "DESTROYED" => Some(Self::Destroyed),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ManagedSubsessionReviewDecision {
    Accept,
    Rework,
    Cancel,
}

impl ManagedSubsessionReviewDecision {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Accept => "ACCEPT",
            Self::Rework => "REWORK",
            Self::Cancel => "CANCEL",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "ACCEPT" => Some(Self::Accept),
            "REWORK" => Some(Self::Rework),
            "CANCEL" | "DISCARD" | "ABORT" => Some(Self::Cancel),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceManagedSubsession {
    pub subsession_id: String,
    pub workspace_id: String,
    pub session_key: String,
    pub parent_session_key: String,
    pub title: String,
    pub goal: String,
    pub context_brief: String,
    #[serde(default)]
    pub context_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub focus_repos: Vec<String>,
    pub task_id: String,
    pub item_id: String,
    pub status: ManagedSubsessionStatus,
    #[serde(default)]
    pub review_item_id: Option<String>,
    #[serde(default)]
    pub review_decision: Option<ManagedSubsessionReviewDecision>,
    #[serde(default)]
    pub review_note: Option<String>,
    #[serde(default)]
    pub rework_count: u32,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub destroyed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thought_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_activity_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_turn_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_event_count: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CreateManagedSubsessionRequest {
    pub title: String,
    pub goal: String,
    pub prompt: String,
    #[serde(default)]
    pub context_brief: Option<String>,
    #[serde(default)]
    pub context_files: Vec<String>,
    #[serde(default)]
    pub focus_repos: Vec<String>,
    #[serde(default)]
    pub agent_profile: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub thought_level: Option<String>,
    #[serde(default)]
    pub permission_mode: Option<AcpPermissionMode>,
    #[serde(default)]
    pub trigger_immediately: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateManagedSubsessionResponse {
    pub subsession: WorkspaceManagedSubsession,
    pub brief_path: String,
    pub dispatch_state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewManagedSubsessionRequest {
    pub decision: ManagedSubsessionReviewDecision,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub rework_instruction: Option<String>,
    #[serde(default)]
    pub context_brief_patch: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewManagedSubsessionResponse {
    pub subsession: WorkspaceManagedSubsession,
    #[serde(default)]
    pub next_item_id: Option<String>,
    pub destroyed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListManagedSubsessionsResponse {
    pub subsessions: Vec<WorkspaceManagedSubsession>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_subsession_cancel_enum_and_backward_compat_serde() {
        assert_eq!(ManagedSubsessionStatus::Cancelled.as_str(), "CANCELLED");
        assert_eq!(
            ManagedSubsessionStatus::parse("CANCELLED"),
            Some(ManagedSubsessionStatus::Cancelled)
        );
        assert_eq!(
            ManagedSubsessionStatus::parse("canceled"),
            Some(ManagedSubsessionStatus::Cancelled)
        );
        assert_eq!(ManagedSubsessionReviewDecision::Cancel.as_str(), "CANCEL");
        assert_eq!(
            ManagedSubsessionReviewDecision::parse("CANCEL"),
            Some(ManagedSubsessionReviewDecision::Cancel)
        );
        assert_eq!(
            ManagedSubsessionReviewDecision::parse("discard"),
            Some(ManagedSubsessionReviewDecision::Cancel)
        );
        assert_eq!(
            ManagedSubsessionReviewDecision::parse("abort"),
            Some(ManagedSubsessionReviewDecision::Cancel)
        );

        let legacy_json = serde_json::json!({
            "subsession_id": "SUB-1",
            "workspace_id": "WS-1",
            "session_key": "sub-1",
            "parent_session_key": "main",
            "title": "Legacy",
            "goal": "Goal",
            "context_brief": "",
            "task_id": "TSK-1",
            "item_id": "ITM-1",
            "status": "CANCELLED",
            "review_decision": "CANCEL",
            "created_at": "2027-01-01T00:00:00Z",
            "updated_at": "2027-01-01T00:00:00Z"
        });
        let sub: WorkspaceManagedSubsession =
            serde_json::from_value(legacy_json).expect("legacy payload should deserialize");
        assert_eq!(sub.status, ManagedSubsessionStatus::Cancelled);
        assert_eq!(
            sub.review_decision,
            Some(ManagedSubsessionReviewDecision::Cancel)
        );
        assert!(sub.agent_profile.is_none());
        assert!(sub.model.is_none());
        assert!(sub.thought_level.is_none());
        assert!(sub.last_activity_at.is_none());
        assert!(sub.live_turn_count.is_none());
        assert!(sub.live_event_count.is_none());
    }
}
