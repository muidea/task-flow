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

    pub fn display_prefix_for_code(code: &str) -> &'static str {
        match code {
            "ERR_UNAUTHORIZED" => "unauthorized: ",
            "ERR_EPOCH_FENCED" => "epoch fenced: ",
            "ERR_MIGRATION_IN_PROGRESS" => "migration already in progress: ",
            "ERR_NODE_NOT_SCHEDULABLE" => "node not schedulable: ",
            "ERR_CROSS_OS_INCOMPATIBLE" => "cross-os migration incompatible: ",
            "ERR_INSUFFICIENT_SLOTS" => "insufficient slots: ",
            "ERR_INSUFFICIENT_DISK" => "insufficient disk: ",
            "ERR_DIGEST_MISMATCH" => "context digest mismatch: ",
            "ERR_GIT_SYNC_FAILED" => "git sync failed: ",
            "ERR_NOT_FOUND" => "resource not found: ",
            "ERR_CONFLICT" => "conflict: ",
            "ERR_INVALID_REQUEST" => "invalid request: ",
            "ERR_NODE_BUSY" => "node busy with active workspaces: ",
            "ERR_UPDATE_FAILED" => "update failed: ",
            _ => "internal error: ",
        }
    }

    pub fn strip_code_prefix(code: &str, msg: &str) -> String {
        let prefix = Self::display_prefix_for_code(code);
        let mut cur = msg.trim();
        while cur.len() >= prefix.len()
            && cur.is_char_boundary(prefix.len())
            && cur[..prefix.len()].eq_ignore_ascii_case(prefix)
        {
            cur = cur[prefix.len()..].trim_start();
        }
        cur.to_string()
    }

    pub fn from_code_and_message(code: &str, msg: impl AsRef<str>) -> Self {
        let clean = Self::strip_code_prefix(code, msg.as_ref());
        match code {
            "ERR_UNAUTHORIZED" => Self::Unauthorized(clean),
            "ERR_EPOCH_FENCED" => Self::EpochFenced(clean),
            "ERR_MIGRATION_IN_PROGRESS" => Self::MigrationInProgress(clean),
            "ERR_NODE_NOT_SCHEDULABLE" => Self::NodeNotSchedulable(clean),
            "ERR_CROSS_OS_INCOMPATIBLE" => Self::CrossOsIncompatible(clean),
            "ERR_INSUFFICIENT_SLOTS" => Self::InsufficientSlots(clean),
            "ERR_INSUFFICIENT_DISK" => Self::InsufficientDisk(clean),
            "ERR_DIGEST_MISMATCH" => Self::DigestMismatch(clean),
            "ERR_GIT_SYNC_FAILED" => Self::GitSyncFailed(clean),
            "ERR_NOT_FOUND" => Self::NotFound(clean),
            "ERR_CONFLICT" => Self::Conflict(clean),
            "ERR_INVALID_REQUEST" => Self::InvalidRequest(clean),
            "ERR_NODE_BUSY" => Self::NodeBusy(clean),
            "ERR_UPDATE_FAILED" => Self::UpdateFailed(clean),
            _ => Self::Internal(clean),
        }
    }

    pub fn from_http_status_and_body(
        status: u16,
        code: Option<&str>,
        msg: impl AsRef<str>,
    ) -> Self {
        if let Some(c) = code.map(str::trim).filter(|c| !c.is_empty()) {
            return Self::from_code_and_message(c, msg);
        }
        let fallback_code = match status {
            400 => "ERR_INVALID_REQUEST",
            401 | 403 => "ERR_UNAUTHORIZED",
            404 => "ERR_NOT_FOUND",
            409 => "ERR_CONFLICT",
            502 => "ERR_GIT_SYNC_FAILED",
            _ => "ERR_INTERNAL",
        };
        Self::from_code_and_message(fallback_code, msg)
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

#[cfg(test)]
mod tests {
    use super::TaskFlowError;

    #[test]
    fn from_code_and_message_deduplicates_nested_error_prefixes() {
        let e1 = TaskFlowError::NotFound("workspace WS-1 is not hosted on node".into());
        let s1 = e1.to_string();
        assert_eq!(
            s1,
            "resource not found: workspace WS-1 is not hosted on node"
        );

        let e2 = TaskFlowError::from_code_and_message(e1.code(), &s1);
        let s2 = e2.to_string();
        assert_eq!(s2, s1);

        let e3 = TaskFlowError::from_http_status_and_body(404, Some(e2.code()), &s2);
        assert_eq!(e3.to_string(), s1);

        let triple = TaskFlowError::from_http_status_and_body(
            404,
            None,
            "Resource Not Found: resource not found: resource not found: missing item",
        );
        assert_eq!(triple.to_string(), "resource not found: missing item");

        let fenced = TaskFlowError::from_code_and_message(
            "ERR_EPOCH_FENCED",
            "epoch fenced: Epoch Fenced: stale epoch 2",
        );
        assert_eq!(fenced.to_string(), "epoch fenced: stale epoch 2");
        assert_eq!(fenced.http_status(), 409);

        let conflict = TaskFlowError::from_http_status_and_body(
            409,
            None,
            "conflict: conflict: already updating",
        );
        assert_eq!(conflict.to_string(), "conflict: already updating");
    }
}
