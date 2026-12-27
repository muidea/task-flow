use thiserror::Error;

#[derive(Debug, Clone, Error)]
pub enum TaskFlowError {
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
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
    #[error("payload too large: {0}")]
    PayloadTooLarge(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl TaskFlowError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Unauthorized(_) => "ERR_UNAUTHORIZED",
            Self::Forbidden(_) => "ERR_FORBIDDEN",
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
            Self::PayloadTooLarge(_) => "ERR_PAYLOAD_TOO_LARGE",
            Self::Internal(_) => "ERR_INTERNAL",
        }
    }

    pub fn display_prefix_for_code(code: &str) -> &'static str {
        match code {
            "ERR_UNAUTHORIZED" => "unauthorized: ",
            "ERR_FORBIDDEN" => "forbidden: ",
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
            "ERR_PAYLOAD_TOO_LARGE" => "payload too large: ",
            _ => "internal error: ",
        }
    }

    fn known_variant_from_code(code: &str, clean: String) -> Option<Self> {
        match code {
            "ERR_UNAUTHORIZED" => Some(Self::Unauthorized(clean)),
            "ERR_FORBIDDEN" => Some(Self::Forbidden(clean)),
            "ERR_EPOCH_FENCED" => Some(Self::EpochFenced(clean)),
            "ERR_MIGRATION_IN_PROGRESS" => Some(Self::MigrationInProgress(clean)),
            "ERR_NODE_NOT_SCHEDULABLE" => Some(Self::NodeNotSchedulable(clean)),
            "ERR_CROSS_OS_INCOMPATIBLE" => Some(Self::CrossOsIncompatible(clean)),
            "ERR_INSUFFICIENT_SLOTS" => Some(Self::InsufficientSlots(clean)),
            "ERR_INSUFFICIENT_DISK" => Some(Self::InsufficientDisk(clean)),
            "ERR_DIGEST_MISMATCH" => Some(Self::DigestMismatch(clean)),
            "ERR_GIT_SYNC_FAILED" => Some(Self::GitSyncFailed(clean)),
            "ERR_NOT_FOUND" => Some(Self::NotFound(clean)),
            "ERR_CONFLICT" => Some(Self::Conflict(clean)),
            "ERR_INVALID_REQUEST" => Some(Self::InvalidRequest(clean)),
            "ERR_NODE_BUSY" => Some(Self::NodeBusy(clean)),
            "ERR_UPDATE_FAILED" => Some(Self::UpdateFailed(clean)),
            "ERR_PAYLOAD_TOO_LARGE" => Some(Self::PayloadTooLarge(clean)),
            "ERR_INTERNAL" => Some(Self::Internal(clean)),
            _ => None,
        }
    }

    pub fn strip_code_prefix(code: &str, msg: &str) -> String {
        let prefix = Self::display_prefix_for_code(code.trim());
        let bare = prefix.trim_end();
        let mut cur = msg.trim();
        loop {
            if cur.len() >= prefix.len()
                && cur.is_char_boundary(prefix.len())
                && cur[..prefix.len()].eq_ignore_ascii_case(prefix)
            {
                cur = cur[prefix.len()..].trim_start();
                continue;
            }
            if cur.eq_ignore_ascii_case(bare) {
                cur = "";
            }
            break;
        }
        cur.to_string()
    }

    pub fn from_code_and_message(code: &str, msg: impl AsRef<str>) -> Self {
        let trimmed = code.trim();
        let clean = Self::strip_code_prefix(trimmed, msg.as_ref());
        Self::known_variant_from_code(trimmed, clean).unwrap_or_else(|| {
            Self::Internal(Self::strip_code_prefix("ERR_INTERNAL", msg.as_ref()))
        })
    }

    pub fn from_http_status_and_body(
        status: u16,
        code: Option<&str>,
        msg: impl AsRef<str>,
    ) -> Self {
        let msg_ref = msg.as_ref();
        if let Some(c) = code.map(str::trim).filter(|c| !c.is_empty()) {
            let clean = Self::strip_code_prefix(c, msg_ref);
            if let Some(err) = Self::known_variant_from_code(c, clean) {
                return err;
            }
        }
        let fallback_code = match status {
            400 | 422 => "ERR_INVALID_REQUEST",
            401 => "ERR_UNAUTHORIZED",
            403 => "ERR_FORBIDDEN",
            404 => "ERR_NOT_FOUND",
            409 => "ERR_CONFLICT",
            413 => "ERR_PAYLOAD_TOO_LARGE",
            _ => "ERR_INTERNAL",
        };
        Self::from_code_and_message(fallback_code, msg_ref)
    }

    pub fn http_status(&self) -> u16 {
        match self {
            Self::Unauthorized(_) => 401,
            Self::Forbidden(_) => 403,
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
            Self::PayloadTooLarge(_) => 413,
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
        let all_variants = [
            TaskFlowError::Unauthorized("bad token".into()),
            TaskFlowError::Forbidden("cross-workspace token denied".into()),
            TaskFlowError::EpochFenced("stale epoch 2".into()),
            TaskFlowError::MigrationInProgress("migrating".into()),
            TaskFlowError::NodeNotSchedulable("offline".into()),
            TaskFlowError::CrossOsIncompatible("win vs linux".into()),
            TaskFlowError::InsufficientSlots("no slots".into()),
            TaskFlowError::InsufficientDisk("low disk".into()),
            TaskFlowError::DigestMismatch("bad digest".into()),
            TaskFlowError::GitSyncFailed("clone error".into()),
            TaskFlowError::NotFound("workspace WS-1 is not hosted on node".into()),
            TaskFlowError::Conflict("already updating".into()),
            TaskFlowError::InvalidRequest("bad param".into()),
            TaskFlowError::NodeBusy("busy".into()),
            TaskFlowError::UpdateFailed("sha mismatch".into()),
            TaskFlowError::PayloadTooLarge("too big".into()),
            TaskFlowError::Internal("boom".into()),
        ];

        for orig in all_variants {
            let rendered = orig.to_string();
            let prefix = TaskFlowError::display_prefix_for_code(orig.code());
            assert!(
                rendered.starts_with(prefix),
                "code {} rendered {rendered:?} must start with {prefix:?}",
                orig.code()
            );
            let once = TaskFlowError::from_code_and_message(orig.code(), &rendered);
            assert_eq!(once.to_string(), rendered);
            assert_eq!(once.code(), orig.code());

            let nested = format!("{prefix}{prefix}{rendered}");
            let deduped = TaskFlowError::from_code_and_message(orig.code(), &nested);
            assert_eq!(deduped.to_string(), rendered);
        }

        // Untrimmed code & empty inner message round-trip without double prefix
        let empty_not_found = TaskFlowError::NotFound(String::new());
        let empty_rendered = empty_not_found.to_string();
        let redecoded_empty =
            TaskFlowError::from_code_and_message(" ERR_NOT_FOUND ", &empty_rendered);
        assert_eq!(redecoded_empty.code(), "ERR_NOT_FOUND");
        assert_eq!(
            redecoded_empty
                .to_string()
                .matches("resource not found:")
                .count(),
            1
        );
        let double_bare = TaskFlowError::from_code_and_message(
            "ERR_NOT_FOUND",
            "resource not found: resource not found:",
        );
        assert_eq!(double_bare.to_string(), "resource not found: ");

        // Multi-byte UTF-8 boundary crossing prefix.len()
        let utf8_msg = "中文错误信息前缀不会在非字符边界处切片崩溃";
        let utf8_err = TaskFlowError::from_code_and_message("ERR_NOT_FOUND", utf8_msg);
        assert_eq!(
            utf8_err.to_string(),
            format!("resource not found: {utf8_msg}")
        );

        // Unknown JSON code falls back to HTTP status instead of 500 Internal
        let unknown_404 = TaskFlowError::from_http_status_and_body(
            404,
            Some("ERR_FUTURE_V99"),
            "resource not found: future missing",
        );
        assert_eq!(unknown_404.code(), "ERR_NOT_FOUND");
        assert_eq!(unknown_404.http_status(), 404);
        assert_eq!(
            unknown_404.to_string(),
            "resource not found: future missing"
        );

        // Explicitly returned ERR_INTERNAL still maps to Internal even if status != 500
        let explicit_internal = TaskFlowError::from_http_status_and_body(
            404,
            Some("ERR_INTERNAL"),
            "internal error: unexpected",
        );
        assert_eq!(explicit_internal.code(), "ERR_INTERNAL");
        assert_eq!(explicit_internal.http_status(), 500);

        // 422 -> InvalidRequest, plain 502 -> Internal (does not fabricate git sync failed)
        let unprocessable = TaskFlowError::from_http_status_and_body(422, None, "bad json body");
        assert_eq!(unprocessable.code(), "ERR_INVALID_REQUEST");
        assert_eq!(unprocessable.http_status(), 400);

        let plain_502 = TaskFlowError::from_http_status_and_body(502, None, "bad gateway");
        assert_eq!(plain_502.code(), "ERR_INTERNAL");
        assert_eq!(plain_502.to_string(), "internal error: bad gateway");
    }
}
