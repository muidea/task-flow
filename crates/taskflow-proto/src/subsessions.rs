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
}

impl ManagedSubsessionReviewDecision {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Accept => "ACCEPT",
            Self::Rework => "REWORK",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "ACCEPT" => Some(Self::Accept),
            "REWORK" => Some(Self::Rework),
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
