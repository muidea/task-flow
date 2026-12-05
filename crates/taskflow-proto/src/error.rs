use thiserror::Error;

#[derive(Debug, Clone, Error)]
pub enum TaskFlowError {
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("epoch fenced: {0}")]
    EpochFenced(String),
    #[error("migration already in progress: {0}")]
    MigrationInProgress(String),
    #[error("node not schedulable: {0}")]
    NodeNotSchedulable(String),
    #[error("cross-os migration incompatible: {0}")]
    CrossOsIncompatible(String),
    #[error("insufficient slots: {0}")]
    InsufficientSlots(String),
    #[error("insufficient disk: {0}")]
    InsufficientDisk(String),
    #[error("context digest mismatch: {0}")]
    DigestMismatch(String),
    #[error("git sync failed: {0}")]
    GitSyncFailed(String),
    #[error("resource not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("node busy with active workspaces: {0}")]
    NodeBusy(String),
    #[error("update failed: {0}")]
    UpdateFailed(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl TaskFlowError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Unauthorized(_) => "ERR_UNAUTHORIZED",
            Self::EpochFenced(_) => "ERR_EPOCH_FENCED",
            Self::MigrationInProgress(_) => "ERR_MIGRATION_IN_PROGRESS",
            Self::NodeNotSchedulable(_) => "ERR_NODE_NOT_SCHEDULABLE",
            Self::CrossOsIncompatible(_) => "ERR_CROSS_OS_INCOMPATIBLE",
            Self::InsufficientSlots(_) => "ERR_INSUFFICIENT_SLOTS",
            Self::InsufficientDisk(_) => "ERR_INSUFFICIENT_DISK",
            Self::DigestMismatch(_) => "ERR_DIGEST_MISMATCH",
            Self::GitSyncFailed(_) => "ERR_GIT_SYNC_FAILED",
            Self::NotFound(_) => "ERR_NOT_FOUND",
            Self::Conflict(_) => "ERR_CONFLICT",
            Self::InvalidRequest(_) => "ERR_INVALID_REQUEST",
            Self::NodeBusy(_) => "ERR_NODE_BUSY",
            Self::UpdateFailed(_) => "ERR_UPDATE_FAILED",
            Self::Internal(_) => "ERR_INTERNAL",
        }
    }

    pub fn http_status(&self) -> u16 {
        match self {
            Self::Unauthorized(_) => 401,
            Self::EpochFenced(_)
            | Self::MigrationInProgress(_)
            | Self::Conflict(_)
            | Self::NodeBusy(_)
            | Self::DigestMismatch(_) => 409,
            Self::NodeNotSchedulable(_)
            | Self::CrossOsIncompatible(_)
            | Self::InsufficientSlots(_)
            | Self::InsufficientDisk(_)
            | Self::InvalidRequest(_) => 400,
            Self::NotFound(_) => 404,
            Self::GitSyncFailed(_) | Self::UpdateFailed(_) => 502,
            Self::Internal(_) => 500,
        }
    }
}

pub type TaskFlowResult<T> = Result<T, TaskFlowError>;
