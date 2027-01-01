use crate::{TaskFlowError, TaskFlowResult, model::*};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ModorchRuntimeSummary {
    pub application_name: String,
    pub application_state: String,
    pub ready: bool,
    pub live: bool,
    pub pending_operations: usize,
    pub active_tasks: usize,
    pub active_timers: usize,
    pub hub_accepted: u64,
    pub hub_rejected: u64,
    pub hub_queued: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverviewAlertWorkspace {
    pub workspace_id: String,
    pub name: String,
    pub status: WorkspaceStatus,
    pub assigned_node_id: Option<String>,
    pub current_epoch: i64,
    pub context_revision: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverviewResponse {
    pub total_workspaces: i64,
    pub status_breakdown: BTreeMap<String, i64>,
    pub total_nodes: i64,
    pub online_nodes: i64,
    pub healthy_nodes: i64,
    #[serde(default)]
    pub schedulable_nodes: i64,
    pub draining_nodes: i64,
    pub offline_nodes: i64,
    pub total_slots: i64,
    pub used_slots: i64,
    pub reserved_slots: i64,
    pub total_disk_mb: i64,
    pub used_disk_mb: i64,
    pub total_migrations: i64,
    pub active_migrations: i64,
    pub draining_node_workspaces: Vec<OverviewAlertWorkspace>,
    pub awaiting_input_workspaces: Vec<OverviewAlertWorkspace>,
    #[serde(default)]
    pub open_todos_total: i64,
    #[serde(default)]
    pub open_todos_by_workspace: BTreeMap<String, i64>,
    pub runtime: ModorchRuntimeSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateNodeRequest {
    #[serde(default)]
    pub node_id: Option<String>,
    pub name: String,
    pub endpoint: String,
    #[serde(default = "default_zone")]
    pub zone: String,
    #[serde(default)]
    pub capability_tags: Vec<String>,
    #[serde(default = "default_max_slots")]
    pub max_slots: i32,
    #[serde(default = "default_disk_total")]
    pub disk_total_mb: i64,
    #[serde(default)]
    pub disk_used_mb: i64,
    #[serde(default)]
    pub host_info: Option<HostInfo>,
}

fn default_zone() -> String {
    "AZ-Default".to_string()
}

fn default_max_slots() -> i32 {
    8
}

fn default_disk_total() -> i64 {
    102400
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchNodeRequest {
    pub name: Option<String>,
    pub zone: Option<String>,
    pub capability_tags: Option<Vec<String>>,
    pub max_slots: Option<i32>,
    pub admin_status: Option<NodeAdminStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceSeedFile {
    pub path: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertWorkspaceContextFilesRequest {
    pub files: Vec<WorkspaceSeedFile>,
}

pub const MAX_SEED_FILES_PER_REQUEST: usize = 32;
pub const MAX_SEED_FILE_BYTES: usize = 512 * 1024;
pub const MAX_SEED_TOTAL_BYTES: usize = 2 * 1024 * 1024;

fn validate_cross_platform_rel_path(raw: &str, kind: &str) -> TaskFlowResult<String> {
    if raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{kind} contains control character"
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{kind} cannot be empty"
        )));
    }
    if trimmed.starts_with('/')
        || trimmed.starts_with('\\')
        || trimmed.ends_with('/')
        || trimmed.ends_with('\\')
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid {kind} '{raw}': must be relative without leading/trailing slash"
        )));
    }
    let normalized = trimmed.replace('\\', "/");
    let mut stripped = normalized.as_str();
    while let Some(rest) = stripped.strip_prefix("./") {
        stripped = rest;
    }
    if stripped.is_empty() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{kind} cannot be empty"
        )));
    }
    let mut parts = Vec::new();
    for seg in stripped.split('/') {
        if seg.is_empty()
            || seg == "."
            || seg == ".."
            || seg.ends_with(' ')
            || seg.ends_with('.')
            || seg
                .chars()
                .any(|c| matches!(c, ':' | '*' | '?' | '"' | '<' | '>' | '|'))
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid cross-platform path segment '{seg}' in '{raw}'"
            )));
        }
        let stem = seg.split('.').next().unwrap_or(seg).to_ascii_uppercase();
        if matches!(
            stem.as_str(),
            "CON"
                | "PRN"
                | "AUX"
                | "NUL"
                | "COM1"
                | "COM2"
                | "COM3"
                | "COM4"
                | "COM5"
                | "COM6"
                | "COM7"
                | "COM8"
                | "COM9"
                | "LPT1"
                | "LPT2"
                | "LPT3"
                | "LPT4"
                | "LPT5"
                | "LPT6"
                | "LPT7"
                | "LPT8"
                | "LPT9"
        ) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "reserved device name '{seg}' in {kind} '{raw}'"
            )));
        }
        parts.push(seg);
    }
    Ok(parts.join("/"))
}

/// Normalizes and validates a workspace relative path for supplemental context files.
/// Rejects empty, absolute, traversal (`..` / `.`), backslash/nul/control chars, Windows-illegal chars/device names,
/// and reserved `.git*`/`.taskflow*`/`tmp*` paths (case-insensitive, plus nested `.git`).
pub fn normalize_and_validate_seed_path(raw: &str) -> TaskFlowResult<String> {
    let clean = validate_cross_platform_rel_path(raw, "seed file path")?;
    let mut segments = clean.split('/');
    let first = segments.next().unwrap_or("");
    if first.eq_ignore_ascii_case(".git")
        || first.eq_ignore_ascii_case(".gitignore")
        || first.eq_ignore_ascii_case(".taskflow")
        || first.eq_ignore_ascii_case("tmp")
        || clean.split('/').any(|s| s.eq_ignore_ascii_case(".git"))
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "reserved path '{clean}' cannot be modified"
        )));
    }
    Ok(clean)
}

/// Validates a single-segment `workspace_id` so it cannot contain path separators or traversal sequences.
pub fn validate_workspace_id_segment(raw: &str) -> TaskFlowResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(TaskFlowError::InvalidRequest(
            "workspace_id must be between 1 and 128 characters".to_string(),
        ));
    }
    if trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains(':')
        || trimmed.chars().any(|c| (c as u32) < 0x20 || c == '\x7f')
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid workspace_id '{raw}'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Rejects creating or renaming a regular file directly onto reserved directory path `artifacts`.
pub fn reject_reserved_dir_as_file_path(clean: &str) -> TaskFlowResult<()> {
    if clean.eq_ignore_ascii_case("artifacts") {
        return Err(TaskFlowError::InvalidRequest(
            "'artifacts' is a reserved workspace directory and cannot be overwritten by a file"
                .to_string(),
        ));
    }
    Ok(())
}

/// Validates a Git branch/ref name against injection or invalid ref syntax.
pub fn validate_git_ref_name(raw: &str, field: &str) -> TaskFlowResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field} cannot be empty"
        )));
    }
    if trimmed.starts_with('-')
        || trimmed.starts_with('/')
        || trimmed.ends_with('/')
        || trimmed.starts_with('.')
        || trimmed.ends_with('.')
        || trimmed.ends_with(".lock")
        || trimmed.contains("..")
        || trimmed.contains("//")
        || trimmed.contains("@{")
        || trimmed.contains('\\')
        || trimmed.chars().any(|c| {
            c.is_whitespace()
                || (c as u32) < 0x20
                || c == '\x7f'
                || matches!(c, '~' | '^' | ':' | '?' | '*' | '[')
        })
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid git ref name in {field}: '{raw}'"
        )));
    }
    Ok(trimmed.to_string())
}

fn validate_git_repo_url_str(raw: &str, field_prefix: &str) -> TaskFlowResult<()> {
    let url = raw.trim();
    if url.is_empty() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.git_repo_url cannot be empty when enabled"
        )));
    }
    if url.starts_with('-') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.git_repo_url cannot start with '-'"
        )));
    }
    if url.chars().any(|c| (c as u32) < 0x20 || c == '\x7f') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.git_repo_url contains illegal control characters"
        )));
    }
    let lower = url.to_ascii_lowercase();
    let is_network_url = lower.starts_with("https://")
        || lower.starts_with("http://")
        || lower.starts_with("ssh://")
        || lower.starts_with("git@");
    let is_file_url = lower.starts_with("file://");
    let bytes = url.as_bytes();
    let is_abs_fs = url.starts_with('/')
        || (bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && (bytes[2] == b'/' || bytes[2] == b'\\'));
    if !is_network_url && !is_file_url && !is_abs_fs {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.git_repo_url must use https://, http://, ssh://, git@, file://, or an absolute path"
        )));
    }
    if (is_network_url || is_file_url) && url.chars().any(|c| c.is_whitespace()) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.git_repo_url cannot contain whitespace"
        )));
    }
    if lower.starts_with("http://") || lower.starts_with("https://") {
        let rest = &url[url.find("://").unwrap() + 3..];
        let authority = rest.split('/').next().unwrap_or("");
        if authority.contains('@') {
            return Err(TaskFlowError::InvalidRequest(format!(
                "{field_prefix}.git_repo_url must not contain embedded credentials; use credential_ref instead"
            )));
        }
    } else if lower.starts_with("ssh://") {
        let rest = &url["ssh://".len()..];
        let authority = rest.split('/').next().unwrap_or("");
        if let Some((userinfo, _)) = authority.split_once('@')
            && userinfo.contains(':')
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "{field_prefix}.git_repo_url must not contain embedded passwords"
            )));
        }
    }
    Ok(())
}

/// Validates a multi-repo identifier (`^[a-z0-9][a-z0-9_-]{0,47}$`, case-insensitive lowercase canonical).
pub fn validate_repo_id(raw: &str, field_prefix: &str) -> TaskFlowResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 48 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.repo_id must be 1..=48 characters matching ^[a-z0-9][a-z0-9_-]{{0,47}}$"
        )));
    }
    let bytes = trimmed.as_bytes();
    let first_ok = bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit();
    let rest_ok = bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-');
    if !first_ok || !rest_ok {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.repo_id '{trimmed}' must match ^[a-z0-9][a-z0-9_-]{{0,47}}$"
        )));
    }
    Ok(trimmed.to_string())
}

/// Validates & normalizes a relative sub-repo `mount_path` under `$TASKFLOW_DATA_DIR`.
pub fn normalize_and_validate_repo_mount_path(
    raw: &str,
    field_prefix: &str,
) -> TaskFlowResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.mount_path cannot be empty"
        )));
    }
    if trimmed.starts_with('/') || trimmed.starts_with('\\') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.mount_path cannot be an absolute path"
        )));
    }
    let bytes = trimmed.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.mount_path cannot contain a drive prefix"
        )));
    }
    let slash_norm = trimmed.replace('\\', "/");
    let cleaned = slash_norm.trim_start_matches("./").trim_end_matches('/');
    if cleaned.is_empty() || cleaned == "." {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.mount_path cannot point to the container root"
        )));
    }
    if cleaned.len() > 128 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.mount_path '{cleaned}' exceeds max length 128"
        )));
    }
    let segs: Vec<&str> = cleaned.split('/').collect();
    if segs.len() > 4 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{field_prefix}.mount_path '{cleaned}' exceeds max nesting depth of 4 segments"
        )));
    }
    for seg in &segs {
        let lower = seg.to_ascii_lowercase();
        let device_stem = lower.split('.').next().unwrap_or(lower.as_str());
        let is_win_reserved = matches!(
            device_stem,
            "con"
                | "prn"
                | "aux"
                | "nul"
                | "com1"
                | "com2"
                | "com3"
                | "com4"
                | "com5"
                | "com6"
                | "com7"
                | "com8"
                | "com9"
                | "lpt1"
                | "lpt2"
                | "lpt3"
                | "lpt4"
                | "lpt5"
                | "lpt6"
                | "lpt7"
                | "lpt8"
                | "lpt9"
        );
        if seg.is_empty()
            || *seg == "."
            || *seg == ".."
            || lower == ".git"
            || lower == ".taskflow"
            || seg.ends_with('.')
            || seg.ends_with(' ')
            || is_win_reserved
            || seg.chars().any(|c| {
                (c as u32) < 0x20
                    || c == '\x7f'
                    || matches!(c, ':' | '*' | '?' | '"' | '<' | '>' | '|')
            })
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "{field_prefix}.mount_path contains invalid or reserved segment '{seg}'"
            )));
        }
    }
    Ok(cleaned.to_string())
}

/// Validates `ProcessDataStoreConfig` fields across both `SINGLE_ROOT` and `MULTI_SUBDIR` layouts.
pub fn validate_process_data_store_config(cfg: &ProcessDataStoreConfig) -> TaskFlowResult<()> {
    if !cfg.enabled {
        return Ok(());
    }
    if !cfg.is_multi_repo() {
        if !cfg.repos.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "SINGLE_ROOT layout cannot define multi-repo entries in process_data_store.repos"
                    .to_string(),
            ));
        }
        validate_git_repo_url_str(&cfg.git_repo_url, "process_data_store")?;
        let clean_base = validate_git_ref_name(&cfg.base_ref, "process_data_store.base_ref")?;
        if clean_base.to_ascii_lowercase().starts_with("taskflow/") {
            return Err(TaskFlowError::InvalidRequest(
                "process_data_store.base_ref cannot use reserved 'taskflow/' prefix (configure a mainline branch)".to_string(),
            ));
        }
        if let Some(wb) = cfg
            .work_branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            validate_git_ref_name(wb, "process_data_store.work_branch")?;
        }
        return Ok(());
    }

    if !cfg.git_repo_url.trim().is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "MULTI_SUBDIR layout must configure repositories inside process_data_store.repos instead of top-level git_repo_url".to_string(),
        ));
    }
    if cfg.repos.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "MULTI_SUBDIR layout requires at least 1 repository when enabled".to_string(),
        ));
    }
    if cfg.repos.len() > 16 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "MULTI_SUBDIR layout supports at most 16 repositories per workspace (got {})",
            cfg.repos.len()
        )));
    }
    if !cfg.repos.iter().any(|r| r.enabled) {
        return Err(TaskFlowError::InvalidRequest(
            "MULTI_SUBDIR layout requires at least 1 enabled repository".to_string(),
        ));
    }

    let mut seen_ids = std::collections::HashSet::new();
    let mut normalized_mounts: Vec<(String, String)> = Vec::with_capacity(cfg.repos.len());
    let mut primary_count = 0usize;

    for (idx, repo) in cfg.repos.iter().enumerate() {
        let prefix = format!("process_data_store.repos[{idx}]");
        let rid = validate_repo_id(&repo.repo_id, &prefix)?;
        let rid_lower = rid.to_ascii_lowercase();
        if !seen_ids.insert(rid_lower) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "duplicate repo_id '{rid}' in process_data_store.repos"
            )));
        }

        let raw_mount = if repo.mount_path.trim().is_empty() {
            rid.as_str()
        } else {
            repo.mount_path.as_str()
        };
        let norm_mount = normalize_and_validate_repo_mount_path(raw_mount, &prefix)?;
        normalized_mounts.push((rid.clone(), norm_mount.to_ascii_lowercase()));

        if repo.enabled || !repo.git_repo_url.trim().is_empty() {
            validate_git_repo_url_str(&repo.git_repo_url, &prefix)?;
        }
        let clean_base = validate_git_ref_name(&repo.base_ref, &format!("{prefix}.base_ref"))?;
        if clean_base.to_ascii_lowercase().starts_with("taskflow/") {
            return Err(TaskFlowError::InvalidRequest(format!(
                "{prefix}.base_ref cannot use reserved 'taskflow/' prefix (configure a mainline branch)"
            )));
        }
        if let Some(wb) = repo
            .work_branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            validate_git_ref_name(wb, &format!("{prefix}.work_branch"))?;
        }
        if repo.enabled && repo.role == DataRepoRole::Primary {
            if repo.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "{prefix}: READ_ONLY_PULL repository cannot hold role PRIMARY"
                )));
            }
            primary_count += 1;
        }
    }

    if primary_count > 1 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "MULTI_SUBDIR layout allows at most 1 PRIMARY repository (got {primary_count})"
        )));
    }

    for i in 0..normalized_mounts.len() {
        for j in (i + 1)..normalized_mounts.len() {
            let (id_a, path_a) = &normalized_mounts[i];
            let (id_b, path_b) = &normalized_mounts[j];
            if path_a == path_b
                || path_b.starts_with(&format!("{path_a}/"))
                || path_a.starts_with(&format!("{path_b}/"))
            {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "mount_path conflict between '{id_a}' ('{path_a}') and '{id_b}' ('{path_b}'): paths must not overlap or nest"
                )));
            }
        }
    }

    Ok(())
}

/// Strips any embedded userinfo/password from URLs before persisting anchors, setting env vars, or logging errors.
pub fn sanitize_git_url_for_display(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(scheme_end) = trimmed.find("://") {
        let scheme = &trimmed[..scheme_end];
        let scheme_lower = scheme.to_ascii_lowercase();
        if matches!(scheme_lower.as_str(), "http" | "https" | "ssh" | "git") {
            let after_scheme = &trimmed[scheme_end + 3..];
            let (authority, suffix) = match after_scheme.find(['/', '?', '#']) {
                Some(idx) => (&after_scheme[..idx], &after_scheme[idx..]),
                None => (after_scheme, ""),
            };
            if let Some((userinfo, host)) = authority.rsplit_once('@') {
                if scheme_lower == "ssh" {
                    let clean_user = userinfo.split(':').next().unwrap_or("");
                    if !clean_user.is_empty() {
                        return format!("{scheme}://{clean_user}@{host}{suffix}");
                    }
                }
                return format!("{scheme}://{host}{suffix}");
            }
        }
    }
    trimmed.to_string()
}

/// Normalizes and validates a per-Workspace relative `work_dir` placed under Agent `<workspace_root>/workspaces/<work_dir>`.
pub fn normalize_and_validate_work_dir(raw: &str) -> TaskFlowResult<String> {
    let clean = validate_cross_platform_rel_path(raw, "work_dir")?;
    if clean.len() > 128 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "work_dir '{clean}' exceeds max length 128 characters"
        )));
    }
    let seg_count = clean.split('/').count();
    if seg_count > 3 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "work_dir '{clean}' exceeds max depth of 3 segments"
        )));
    }
    let first = clean.split('/').next().unwrap_or("");
    if matches!(
        first.to_ascii_lowercase().as_str(),
        ".git"
            | ".taskflow"
            | ".cache"
            | ".scratch"
            | "active"
            | "workspaces"
            | "tmp"
            | "artifacts"
    ) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "reserved directory name '{first}' cannot be used in work_dir"
        )));
    }
    Ok(clean)
}

pub fn validate_seed_files_batch(
    files: &[WorkspaceSeedFile],
) -> TaskFlowResult<Vec<WorkspaceSeedFile>> {
    if files.len() > MAX_SEED_FILES_PER_REQUEST {
        return Err(TaskFlowError::InvalidRequest(format!(
            "too many supplemental files ({} > max {MAX_SEED_FILES_PER_REQUEST})",
            files.len()
        )));
    }
    let mut total_bytes: usize = 0;
    let mut out = Vec::with_capacity(files.len());
    for f in files {
        let clean = normalize_and_validate_seed_path(&f.path)?;
        let len = f.content.len();
        if len > MAX_SEED_FILE_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "file '{clean}' ({len} bytes) exceeds max {MAX_SEED_FILE_BYTES} bytes"
            )));
        }
        total_bytes = total_bytes.saturating_add(len);
        if total_bytes > MAX_SEED_TOTAL_BYTES {
            return Err(TaskFlowError::InvalidRequest(format!(
                "total supplemental files size ({total_bytes} bytes) exceeds max {MAX_SEED_TOTAL_BYTES} bytes"
            )));
        }
        out.push(WorkspaceSeedFile {
            path: clean,
            content: f.content.clone(),
        });
    }
    Ok(out)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkspaceRequest {
    #[serde(default)]
    pub workspace_id: Option<String>,
    pub name: String,
    #[serde(default = "default_owner_group")]
    pub owner_group: String,
    pub common_goal: String,
    #[serde(default)]
    pub retention_policy: WorkspaceRetentionPolicy,
    #[serde(default)]
    pub git_source: GitRepoSource,
    #[serde(default)]
    pub default_input_timeout: InteractionTimeoutPolicy,
    #[serde(default)]
    pub allow_auto_plan_mutation: bool,
    #[serde(default)]
    pub priority: TaskPriority,
    #[serde(default = "default_slots")]
    pub required_slots: u32,
    #[serde(default = "default_disk_quota")]
    pub disk_quota_mb: u64,
    #[serde(default)]
    pub affinity_tags: Vec<String>,
    #[serde(default)]
    pub routing_keywords: Vec<String>,
    #[serde(default)]
    pub assigned_node_id: Option<String>,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub seed_files: Vec<WorkspaceSeedFile>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub resource_bindings: Vec<crate::resources::WorkspaceResourceBindingInput>,
    #[serde(default)]
    pub governance_bindings: Vec<crate::governance::WorkspaceGovernanceBindingInput>,
    #[serde(default)]
    pub default_acp_profile: Option<String>,
    #[serde(default)]
    pub acp_llm_endpoint_resource_id: Option<String>,
    #[serde(default)]
    pub acp_llm_extra_endpoint_resource_ids: Vec<String>,
    #[serde(default)]
    pub default_acp_model: Option<String>,
    #[serde(default)]
    pub default_acp_thought_level: Option<String>,
    #[serde(default)]
    pub context_manifest: Option<WorkspaceContextManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_review_override: Option<crate::governance::WorkspaceAutoReviewOverride>,
}

fn default_owner_group() -> String {
    "default".to_string()
}

fn default_slots() -> u32 {
    1
}

fn default_disk_quota() -> u64 {
    10240
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchWorkspaceRequest {
    pub name: Option<String>,
    pub work_dir: Option<String>,
    pub common_goal: Option<String>,
    pub retention_policy: Option<WorkspaceRetentionPolicy>,
    pub default_input_timeout: Option<InteractionTimeoutPolicy>,
    pub allow_auto_plan_mutation: Option<bool>,
    pub priority: Option<TaskPriority>,
    pub affinity_tags: Option<Vec<String>>,
    #[serde(default)]
    pub routing_keywords: Option<Vec<String>>,
    #[serde(default)]
    pub process_data_store: Option<ProcessDataStoreConfig>,
    #[serde(default)]
    pub git_source_credential_ref: Option<String>,
    #[serde(default)]
    pub default_acp_profile: Option<String>,
    #[serde(default)]
    pub acp_llm_endpoint_resource_id: Option<String>,
    #[serde(default)]
    pub acp_llm_extra_endpoint_resource_ids: Option<Vec<String>>,
    #[serde(default)]
    pub default_acp_model: Option<String>,
    #[serde(default)]
    pub default_acp_thought_level: Option<String>,
    #[serde(default)]
    pub context_manifest: Option<WorkspaceContextManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_review_override: Option<crate::governance::WorkspaceAutoReviewOverride>,
    #[serde(default)]
    pub force_remove_dirty: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkspaceListQuery {
    pub status: Option<String>,
    pub priority: Option<String>,
    pub node_id: Option<String>,
    pub q: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceLinkedDraftSummary {
    pub draft_id: String,
    #[serde(default)]
    pub title: Option<String>,
    pub status: crate::drafts::DraftStatus,
    #[serde(default)]
    pub dispatched_item_id: Option<String>,
    #[serde(default)]
    pub dispatched_session_key: Option<String>,
    #[serde(default)]
    pub outcome_preview: Option<String>,
    #[serde(default)]
    pub subsession_reclaim_status: Option<crate::drafts::SubsessionReclaimStatus>,
    #[serde(default)]
    pub subsession_reclaimed_at: Option<String>,
    #[serde(default)]
    pub subsession_destroyed_at: Option<String>,
    #[serde(default)]
    pub main_review_summary: Option<String>,
    #[serde(default)]
    pub item_status: Option<crate::model::TaskItemStatus>,
    #[serde(default)]
    pub last_review_status: Option<String>,
    #[serde(default)]
    pub last_review_note: Option<String>,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ReclaimWorkspaceSubsessionsRequest {
    #[serde(default)]
    pub draft_ids: Option<Vec<String>>,
    #[serde(default)]
    pub include_idle_acp_sessions: Option<bool>,
    #[serde(default)]
    pub sweep_legacy_closed: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReclaimWorkspaceSubsessionsResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub triggered_main_reclaim_draft_ids: Vec<String>,
    #[serde(default)]
    pub swept_destroyed_session_keys: Vec<String>,
    #[serde(default)]
    pub main_review_item_id: Option<String>,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceDetailResponse {
    pub workspace: Workspace,
    pub tasks: Vec<WorkTask>,
    pub items: Vec<TaskItem>,
    pub states: Vec<AuthoritativeWorkspaceState>,
    pub migrations: Vec<MigrationOrder>,
    /// Exact 1:1 mapping (`item_id -> draft_id`) for currently `DISPATCHED` drafts linked to
    /// items in this workspace.
    #[serde(default)]
    pub dispatched_drafts_by_item: BTreeMap<String, String>,
    /// Lightweight summary of drafts linked to this workspace (for unified sub-session management).
    #[serde(default)]
    pub linked_drafts: Vec<WorkspaceLinkedDraftSummary>,
    /// Persisted server-side queued ACP turns waiting to execute sequentially on this workspace.
    #[serde(default)]
    pub queued_turns: Vec<WorkspaceQueuedTurn>,
    /// Currently blocking or in-flight automatic independent review cycle (if any).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_review_cycle: Option<WorkspaceReviewCycle>,
    /// Recent workspace review cycles (newest first, up to 5) for UI evidence rendering.
    #[serde(default)]
    pub review_cycles: Vec<WorkspaceReviewCycle>,
    /// Controlled isolated subsessions (`sub-*`) created by `main` for this workspace.
    #[serde(default)]
    pub managed_subsessions: Vec<crate::WorkspaceManagedSubsession>,
    #[serde(default)]
    pub compact: bool,
    #[serde(default)]
    pub items_truncated: bool,
    #[serde(default)]
    pub total_items_count: usize,
    #[serde(default)]
    pub states_truncated: bool,
    #[serde(default)]
    pub total_states_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceActionRequest {
    pub action: WorkspaceAction,
    #[serde(default)]
    pub expected_version: Option<i64>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrateWorkspaceRequest {
    #[serde(default)]
    pub target_node_id: Option<String>,
    #[serde(default)]
    pub mode: MigrationMode,
    #[serde(default = "default_operator")]
    pub operator: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub force_takeover: bool,
}

fn default_operator() -> String {
    "admin".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkTaskRequest {
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub seq_order: Option<u32>,
    pub name: String,
    #[serde(default)]
    pub goal_description: String,
    #[serde(default)]
    pub priority: TaskPriority,
    #[serde(default = "default_json_obj")]
    pub task_params: Value,
}

fn default_json_obj() -> Value {
    Value::Object(Default::default())
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchWorkTaskRequest {
    pub seq_order: Option<u32>,
    pub name: Option<String>,
    pub goal_description: Option<String>,
    pub priority: Option<TaskPriority>,
    pub task_params: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateTaskItemRequest {
    #[serde(default)]
    pub item_id: Option<String>,
    #[serde(default)]
    pub step_index: Option<u32>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    pub name: String,
    #[serde(default = "default_exec_type")]
    pub exec_type: String,
    #[serde(default)]
    pub driver_mode: ExecutionDriverMode,
    #[serde(default)]
    pub driver_config: Option<Value>,
    #[serde(default)]
    pub exec_command: String,
    #[serde(default)]
    pub quiesce_hook_cmd: Option<String>,
    #[serde(default)]
    pub env_overrides: BTreeMap<String, String>,
    #[serde(default)]
    pub resumable: bool,
    #[serde(default)]
    pub cross_platform: bool,
}

fn default_exec_type() -> String {
    "PROCESS".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchTaskItemRequest {
    pub step_index: Option<u32>,
    pub depends_on: Option<Vec<String>>,
    pub name: Option<String>,
    pub driver_mode: Option<ExecutionDriverMode>,
    #[serde(default)]
    pub driver_config: Option<Value>,
    pub exec_command: Option<String>,
    pub quiesce_hook_cmd: Option<String>,
    pub env_overrides: Option<BTreeMap<String, String>>,
    pub resumable: Option<bool>,
    pub cross_platform: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceQueuedTurnStatus {
    #[default]
    Queued,
    Dispatching,
    Failed,
}

impl WorkspaceQueuedTurnStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "QUEUED",
            Self::Dispatching => "DISPATCHING",
            Self::Failed => "FAILED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "QUEUED" => Some(Self::Queued),
            "DISPATCHING" => Some(Self::Dispatching),
            "FAILED" => Some(Self::Failed),
            _ => None,
        }
    }
}

pub const MAX_QUEUED_TURN_PROMPT_BYTES: usize = 256 * 1024;
pub const MAX_QUEUED_TURN_ATTACHMENTS: usize = 16;
pub const MAX_QUEUED_TURN_IDEMPOTENCY_KEY_BYTES: usize = 128;

pub fn validate_turn_attachments(attachments: &[TurnAttachmentRef]) -> TaskFlowResult<()> {
    if attachments.len() > MAX_QUEUED_TURN_ATTACHMENTS {
        return Err(TaskFlowError::InvalidRequest(format!(
            "turn attachments exceed limit of {MAX_QUEUED_TURN_ATTACHMENTS}"
        )));
    }
    for (idx, att) in attachments.iter().enumerate() {
        let raw = att.rel_path.trim();
        if raw.is_empty() || raw.chars().count() > 256 || raw.chars().any(char::is_control) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid attachment[{idx}] rel_path length or characters"
            )));
        }
        let norm = raw.replace('\\', "/");
        let norm = norm.strip_prefix("./").unwrap_or(&norm);
        if norm.starts_with('/')
            || norm.contains(':')
            || norm
                .split('/')
                .any(|seg| seg.is_empty() || seg == "." || seg == "..")
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid attachment[{idx}] rel_path traversal or absolute prefix: {}",
                att.rel_path
            )));
        }
        if !(norm.starts_with("chat-attachments/") || norm.starts_with("tmp/chat-attachments/")) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "attachment[{idx}] rel_path must stay under chat-attachments/: {}",
                att.rel_path
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceQueuedTurn {
    pub queue_id: String,
    pub workspace_id: String,
    pub session_key: String,
    pub agent_profile: String,
    pub permission_mode: AcpPermissionMode,
    pub prompt: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub thought_level: Option<String>,
    #[serde(default)]
    pub target_node_id: Option<String>,
    #[serde(default)]
    pub attachments: Vec<TurnAttachmentRef>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub urgent: bool,
    pub sort_order: i64,
    #[serde(default)]
    pub status: WorkspaceQueuedTurnStatus,
    #[serde(default)]
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListWorkspaceQueuedTurnsResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub queued_turns: Vec<WorkspaceQueuedTurn>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteWorkspaceQueuedTurnResponse {
    pub workspace_id: String,
    pub deleted: bool,
    pub queued_turn: WorkspaceQueuedTurn,
    #[serde(default)]
    pub queued_turns: Vec<WorkspaceQueuedTurn>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PromoteWorkspaceQueuedTurnDeliveryMode {
    PinOnly,
    AppendActive,
    InterruptActive,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PromoteWorkspaceQueuedTurnRequest {
    #[serde(default)]
    pub interrupt_active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_mode: Option<PromoteWorkspaceQueuedTurnDeliveryMode>,
    #[serde(default)]
    pub cancel_review_cycle: bool,
}

impl PromoteWorkspaceQueuedTurnRequest {
    pub fn effective_delivery_mode(&self) -> PromoteWorkspaceQueuedTurnDeliveryMode {
        self.delivery_mode.unwrap_or(if self.interrupt_active {
            PromoteWorkspaceQueuedTurnDeliveryMode::InterruptActive
        } else {
            PromoteWorkspaceQueuedTurnDeliveryMode::PinOnly
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromoteWorkspaceQueuedTurnResponse {
    pub workspace_id: String,
    pub queue_id: String,
    pub action: String,
    #[serde(default)]
    pub queued_turns: Vec<WorkspaceQueuedTurn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatched_turn: Option<SubmitWorkspaceTurnResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_cycle: Option<WorkspaceReviewCycle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_note_delivered_live: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SubmitWorkspaceTurnRequest {
    #[serde(default)]
    pub prompt: String,
    #[serde(default)]
    pub session_key: Option<String>,
    #[serde(default)]
    pub agent_profile: Option<String>,
    #[serde(default)]
    pub permission_mode: Option<AcpPermissionMode>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub thought_level: Option<String>,
    #[serde(default)]
    pub target_node_id: Option<String>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub attachments: Vec<TurnAttachmentRef>,
    /// When true and workspace currently has an active/blocking serial turn (or already has
    /// persisted queued turns ahead), enqueue into server-side SQLite FIFO instead of 409.
    #[serde(default)]
    pub queue_if_busy: bool,
    /// When true and queued, places the item at the urgent front of the workspace queue.
    #[serde(default)]
    pub urgent: bool,
    /// When true and the workspace currently has an append-eligible active execution stage
    /// (a running same-session MultiTurn ACP turn or a same-session blocking review cycle),
    /// automatically append to that active stage instead of queuing. Falls back to queuing
    /// when `queue_if_busy` is true and the active stage cannot accept append.
    #[serde(default)]
    pub append_if_active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadChatAttachmentsResponse {
    pub workspace_id: String,
    pub attachments: Vec<TurnAttachmentRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitWorkspaceTurnResponse {
    pub workspace_id: String,
    pub task_id: String,
    pub item_id: String,
    pub session_key: String,
    pub dispatched_action: String,
    pub epoch: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_turn: Option<WorkspaceQueuedTurn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_turns: Option<Vec<WorkspaceQueuedTurn>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_cycle: Option<WorkspaceReviewCycle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_note_delivered_live: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceSessionHistoryResponse {
    pub workspace_id: String,
    pub session_key: String,
    pub source: WorkspaceFileSource,
    #[serde(default)]
    pub meta: Option<Value>,
    #[serde(default)]
    pub events: Vec<SessionUpdateRecord>,
    #[serde(default)]
    pub has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oldest_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterAgentProfileView {
    pub profile: AgentProfileInfo,
    #[serde(default)]
    pub node_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterAgentProfilesResponse {
    #[serde(default)]
    pub profiles: Vec<ClusterAgentProfileView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskItemActionRequest {
    pub action: TaskItemAction,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamTicketResponse {
    pub ticket: String,
    pub expires_in_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RuntimeSnapshotQuery {
    #[serde(default = "default_tail_lines")]
    pub tail_lines: usize,
}

fn default_tail_lines() -> usize {
    200
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ContextInspectorQuery {
    pub file: Option<String>,
    #[serde(default)]
    pub include_outcomes: Option<bool>,
    #[serde(default)]
    pub outcomes_limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextFileEntry {
    pub path: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextInspectorResponse {
    pub workspace_id: String,
    pub commit_sha: Option<String>,
    pub context_revision: i64,
    pub context_json: Option<WorkspaceContextFile>,
    pub outcomes: BTreeMap<String, Value>,
    pub files: Vec<ContextFileEntry>,
    #[serde(default)]
    pub selected_file: Option<String>,
    #[serde(default)]
    pub selected_file_content: Option<String>,
    pub last_purged_ephemeral_count: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub last_purged_ephemeral_paths: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeHeartbeatRequest {
    pub report_seq: i64,
    pub cpu_usage_pct: f64,
    pub mem_usage_pct: f64,
    pub disk_total_mb: i64,
    pub disk_used_mb: i64,
    #[serde(default)]
    pub hosted_workspaces: Vec<HostedWorkspaceReport>,
    #[serde(default)]
    pub host_info: Option<HostInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activating_workspace_ids: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHeartbeatResponse {
    pub accepted: bool,
    pub ignored_stale: bool,
    pub fenced_workspace_ids: Vec<String>,
    pub completed_migrations: Vec<String>,
}

fn default_refresh_force_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefreshNodeProfilesRequest {
    #[serde(default = "default_refresh_force_true")]
    pub force: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_profile_id: Option<String>,
}

impl Default for RefreshNodeProfilesRequest {
    fn default() -> Self {
        Self {
            force: true,
            requested_profile_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefreshNodeProfilesResponse {
    pub node_id: String,
    #[serde(default)]
    pub agent_profiles: Vec<AgentProfileInfo>,
    #[serde(default)]
    pub capability_tags: Vec<String>,
    #[serde(default)]
    pub changed: bool,
    #[serde(default)]
    pub env_source: String,
    #[serde(default)]
    pub effective_path_summary: String,
    #[serde(default)]
    pub refreshed_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkspaceAcpProfileOptionsRequest {
    pub agent_profile: String,
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkspaceAcpProfileOptionsResponse {
    pub workspace_id: String,
    pub agent_profile: String,
    #[serde(default)]
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_thought_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_thought_level_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_models: Vec<AcpConfigOptionChoice>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_thought_levels: Vec<AcpConfigOptionChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_provider_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_providers: Vec<AcpConfigOptionChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_provider_capabilities: Option<AcpProviderCapabilities>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provider_descriptors: Vec<AcpProviderDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlRefreshNodeProfilesResponse {
    pub node: WorkerNodeView,
    #[serde(default)]
    pub agent_profiles: Vec<AgentProfileInfo>,
    #[serde(default)]
    pub capability_tags: Vec<String>,
    #[serde(default)]
    pub changed: bool,
    #[serde(default)]
    pub env_source: String,
    #[serde(default)]
    pub effective_path_summary: String,
    #[serde(default)]
    pub refreshed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitWorkspaceStateRequest {
    pub epoch: i64,
    pub context_revision: i64,
    pub instance_token: String,
    pub git_branch: String,
    pub git_commit_sha: String,
    pub context_digest_sha256: String,
    #[serde(default)]
    pub trigger_task_id: Option<String>,
    #[serde(default)]
    pub trigger_item_id: Option<String>,
    #[serde(default = "default_json_obj")]
    pub active_item_cursor: Value,
    #[serde(default)]
    pub purged_ephemeral_count: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub purged_ephemeral_paths: Vec<String>,
    #[serde(default)]
    pub committed_by_node: Option<String>,
    #[serde(default)]
    pub commit_reason: CommitReason,
    #[serde(default)]
    pub item_status: Option<TaskItemStatus>,
    #[serde(default)]
    pub item_progress_pct: Option<u8>,
    #[serde(default)]
    pub structured_outcome: Option<Value>,
    #[serde(default)]
    pub guard_runs: Vec<crate::governance::GuardRunEvidence>,
    #[serde(default)]
    pub item_error: Option<String>,
    #[serde(default)]
    pub data_repo_branch: Option<String>,
    #[serde(default)]
    pub data_repo_commit_sha: Option<String>,
    #[serde(default)]
    pub data_repos_snapshot: Vec<DataRepoAnchor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_repo_dirty_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repos_state: Vec<DataRepoRuntimeState>,
    #[serde(default)]
    pub runtime_seq: u64,
    #[serde(default)]
    pub item_status_already_reported: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub turn_changed_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_telemetry: Option<crate::self_inspection::TurnTelemetry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostic_snapshot: Option<crate::self_inspection::WorkspaceDiagnosticSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repo_export_snapshots: Vec<crate::shared_context::DataRepoExportSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportWorkspaceStatusRequest {
    pub epoch: i64,
    pub instance_token: String,
    #[serde(default)]
    pub status: Option<WorkspaceStatus>,
    #[serde(default)]
    pub active_task_id: Option<String>,
    #[serde(default)]
    pub active_item_id: Option<String>,
    #[serde(default)]
    pub item_status: Option<TaskItemStatus>,
    #[serde(default)]
    pub item_progress_pct: Option<u8>,
    #[serde(default)]
    pub pending_interaction: Option<PendingInteraction>,
    #[serde(default)]
    pub clear_pending_interaction: bool,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub disk_quota_exceeded: bool,
    #[serde(default)]
    pub runtime_seq: u64,
    #[serde(default)]
    pub pre_checkpoint: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitProposalsRequest {
    pub epoch: i64,
    pub instance_token: String,
    pub interaction: PendingInteraction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceInputAck {
    pub accepted: bool,
    pub deduplicated: bool,
    pub epoch: i64,
    #[serde(default)]
    pub created_item_ids: Vec<String>,
}

// ---------------------------------------------------------------------------
// Workspace Read-Only File Explorer DTOs & Security Helpers
// ---------------------------------------------------------------------------

pub const DEFAULT_FILE_PREVIEW_HEAD_BYTES: usize = 256 * 1024;
pub const MAX_FILE_PREVIEW_HEAD_BYTES: usize = 512 * 1024;
pub const DEFAULT_FILE_PREVIEW_TAIL_BYTES: usize = 64 * 1024;
pub const MAX_FILE_PREVIEW_TAIL_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceFileSource {
    AgentLive,
    ControlGitSnapshot,
    Unavailable,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceFileScope {
    #[default]
    Workspace,
    Data,
    Tmp,
}

impl WorkspaceFileScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Workspace => "workspace",
            Self::Data => "data",
            Self::Tmp => "tmp",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceFileZone {
    Workspace,
    Artifacts,
    Tmp,
    System,
    ProcessData,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GitRepoScope {
    Workspace,
    Data,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitStatusScopeFilter {
    #[default]
    All,
    Workspace,
    Data,
}

impl GitStatusScopeFilter {
    pub fn includes_workspace(self) -> bool {
        matches!(self, Self::All | Self::Workspace)
    }

    pub fn includes_data(self) -> bool {
        matches!(self, Self::All | Self::Data)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GitStatusSource {
    AgentLive,
    ControlCache,
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GitRemoteSyncState {
    InSync,
    Ahead,
    Behind,
    Diverged,
    NoRemote,
    NoTrackingRef,
    DetachedHead,
    UnbornBranch,
    RemoteUnreachable,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitDirtyFileEntry {
    pub code: String,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepoGitStatus {
    pub scope: GitRepoScope,
    pub enabled: bool,
    pub is_git_repo: bool,
    pub source: GitStatusSource,
    #[serde(default)]
    pub local_path: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub detached_head: bool,
    #[serde(default)]
    pub head_sha: Option<String>,
    #[serde(default)]
    pub has_uncommitted_changes: bool,
    #[serde(default)]
    pub dirty_count: u32,
    #[serde(default)]
    pub staged_count: u32,
    #[serde(default)]
    pub unstaged_count: u32,
    #[serde(default)]
    pub untracked_count: u32,
    #[serde(default)]
    pub conflicted_count: u32,
    #[serde(default)]
    pub filtered_runtime_count: u32,
    #[serde(default)]
    pub dirty_sample: Vec<GitDirtyFileEntry>,
    #[serde(default)]
    pub has_remote: bool,
    #[serde(default)]
    pub remote_name: Option<String>,
    #[serde(default)]
    pub remote_url: Option<String>,
    #[serde(default)]
    pub remote_ref: Option<String>,
    #[serde(default)]
    pub remote_sha: Option<String>,
    #[serde(default)]
    pub sync_state: GitRemoteSyncState,
    #[serde(default)]
    pub ahead_count: Option<u32>,
    #[serde(default)]
    pub behind_count: Option<u32>,
    #[serde(default)]
    pub remote_checked_live: bool,
    #[serde(default)]
    pub remote_checked_at: Option<String>,
    #[serde(default)]
    pub diff_stat_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_patch_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dirty_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cargo_manifest_version_bump_only: Option<bool>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub per_file_prod_lines: BTreeMap<String, u32>,
    #[serde(default)]
    pub error: Option<String>,
}

impl RepoGitStatus {
    pub fn disabled(scope: GitRepoScope) -> Self {
        Self {
            scope,
            enabled: false,
            is_git_repo: false,
            source: GitStatusSource::Disabled,
            local_path: None,
            branch: None,
            detached_head: false,
            head_sha: None,
            has_uncommitted_changes: false,
            dirty_count: 0,
            staged_count: 0,
            unstaged_count: 0,
            untracked_count: 0,
            conflicted_count: 0,
            filtered_runtime_count: 0,
            dirty_sample: Vec::new(),
            has_remote: false,
            remote_name: None,
            remote_url: None,
            remote_ref: None,
            remote_sha: None,
            sync_state: GitRemoteSyncState::Unknown,
            ahead_count: None,
            behind_count: None,
            remote_checked_live: false,
            remote_checked_at: None,
            diff_stat_summary: None,
            diff_patch_preview: None,
            dirty_fingerprint: None,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: BTreeMap::new(),
            error: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AcknowledgeItemOutcomeRequest {
    #[serde(default)]
    pub superseded_by_item_id: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListWorkspaceReviewCyclesResponse {
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_review_cycle: Option<WorkspaceReviewCycle>,
    #[serde(default)]
    pub review_cycles: Vec<WorkspaceReviewCycle>,
    pub effective_review_policy: crate::governance::GovernanceReviewPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SkipReviewCycleRequest {
    #[serde(default)]
    pub advance_baseline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RemediateReviewCycleRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<crate::governance::AutoRemediateMode>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "note")]
    pub user_note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RetryReviewCycleRequest {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "note")]
    pub user_note: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AppendReviewCycleNoteRequest {
    #[serde(default, alias = "note", alias = "user_note")]
    pub content: String,
    #[serde(default)]
    pub attachments: Vec<TurnAttachmentRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendReviewCycleNoteResponse {
    pub workspace_id: String,
    pub cycle: WorkspaceReviewCycle,
    pub note: ReviewSupplementalNote,
    #[serde(default)]
    pub delivered_live: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertReviewFindingDecisionRequest {
    pub action: crate::model::ReviewFindingDecisionAction,
    #[serde(default, alias = "note", alias = "reason")]
    pub opinion: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewFindingDecisionResponse {
    pub workspace_id: String,
    pub cycle: WorkspaceReviewCycle,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<crate::model::ReviewFindingDecision>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewCycleActionResponse {
    pub workspace_id: String,
    pub cycle: WorkspaceReviewCycle,
    pub action: String,
    #[serde(default)]
    pub dispatched_next: bool,
    #[serde(default)]
    pub baseline_advanced: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitDiffCompareMode {
    #[default]
    #[serde(alias = "WORKING_TREE")]
    WorkingTree,
    #[serde(alias = "UNPUSHED")]
    Unpushed,
    #[serde(alias = "LAST_COMMIT")]
    LastCommit,
}

impl GitDiffCompareMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WorkingTree => "working_tree",
            Self::Unpushed => "unpushed",
            Self::LastCommit => "last_commit",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GitDiffFileStatus {
    Modified,
    Added,
    Deleted,
    Renamed,
    Copied,
    Untracked,
    Conflicted,
    TypeChanged,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitDiffFileSummary {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_path: Option<String>,
    pub status: GitDiffFileStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub porcelain_code: Option<String>,
    #[serde(default)]
    pub staged: bool,
    #[serde(default)]
    pub unstaged: bool,
    #[serde(default)]
    pub is_binary: bool,
    #[serde(default)]
    pub additions: u32,
    #[serde(default)]
    pub deletions: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkspaceGitDiffFilesQuery {
    #[serde(default)]
    pub scope: WorkspaceFileScope,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub mode: GitDiffCompareMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitDiffRepoSummary {
    #[serde(default)]
    pub repo_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_path: Option<String>,
    #[serde(default)]
    pub sync_policy: DataRepoSyncPolicy,
    #[serde(default)]
    pub has_changes: bool,
    #[serde(default)]
    pub changed_files: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceGitDiffFilesResponse {
    pub workspace_id: String,
    pub scope: GitRepoScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_path: Option<String>,
    pub mode: GitDiffCompareMode,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub head_sha: Option<String>,
    #[serde(default)]
    pub base_ref: Option<String>,
    #[serde(default)]
    pub base_sha: Option<String>,
    pub target_label: String,
    #[serde(default)]
    pub has_remote_ref: bool,
    #[serde(default)]
    pub remote_ref: Option<String>,
    #[serde(default)]
    pub has_parent_commit: bool,
    #[serde(default)]
    pub total_files: u32,
    #[serde(default)]
    pub total_additions: u32,
    #[serde(default)]
    pub total_deletions: u32,
    #[serde(default)]
    pub truncated_files: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    #[serde(default)]
    pub files: Vec<GitDiffFileSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repo_summaries: Vec<GitDiffRepoSummary>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkspaceGitDiffFileQuery {
    #[serde(default)]
    pub scope: WorkspaceFileScope,
    #[serde(default)]
    pub repo_id: Option<String>,
    pub path: String,
    #[serde(default)]
    pub old_path: Option<String>,
    #[serde(default)]
    pub mode: GitDiffCompareMode,
    #[serde(default)]
    pub context_lines: Option<u32>,
    #[serde(default)]
    pub max_bytes: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceGitDiffFileResponse {
    pub workspace_id: String,
    pub scope: GitRepoScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_path: Option<String>,
    pub mode: GitDiffCompareMode,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_path: Option<String>,
    pub status: GitDiffFileStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub porcelain_code: Option<String>,
    #[serde(default)]
    pub base_ref: Option<String>,
    #[serde(default)]
    pub base_sha: Option<String>,
    #[serde(default)]
    pub head_sha: Option<String>,
    #[serde(default)]
    pub is_binary: bool,
    #[serde(default)]
    pub additions: u32,
    #[serde(default)]
    pub deletions: u32,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub patch_bytes: usize,
    #[serde(default)]
    pub patch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkspaceGitStatusQuery {
    #[serde(default)]
    pub refresh_remote: bool,
    #[serde(default)]
    pub scope: GitStatusScopeFilter,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub include_diff_stat: bool,
    #[serde(default)]
    pub include_diff_patch: bool,
    #[serde(default)]
    pub base_sha: Option<String>,
    #[serde(default)]
    pub workspace_base_sha: Option<String>,
    #[serde(default)]
    pub data_base_sha: Option<String>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub data_base_shas: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HarvestAuditQuery {
    #[serde(default)]
    pub refresh: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncDeliveryStateRequest {
    #[serde(default)]
    pub draft_ids: Option<Vec<String>>,
    #[serde(default)]
    pub commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub commit_shas: BTreeMap<String, String>,
    #[serde(default)]
    pub release_tag: Option<String>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub include_completed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncDeliveryStateResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub updated_draft_ids: Vec<String>,
    #[serde(default)]
    pub flushed_draft_md_ids: Vec<String>,
    #[serde(default)]
    pub deferred_draft_md_flush: bool,
    #[serde(default)]
    pub commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub commit_shas: BTreeMap<String, String>,
    #[serde(default)]
    pub release_tag: Option<String>,
    pub synced_at: String,
}

fn default_context_refresh_mode() -> String {
    "RULE".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextRefreshPreviewRequest {
    /// Legacy compatibility field (`"RULE"` default; `"LLM"` degrades to `"RULE"` with a warning).
    #[serde(default = "default_context_refresh_mode")]
    pub mode: String,
    #[serde(default)]
    pub focus_hint: Option<String>,
    #[serde(default = "default_true_flag")]
    pub include_data_repo_signals: bool,
    /// Legacy compatibility field (ignored; stateless HTTP doc review retired in v2.18).
    #[serde(default)]
    pub include_doc_content_review: bool,
    /// Optional unsaved draft manifest used to re-render the backend-authoritative anchor preview.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_manifest: Option<WorkspaceContextManifest>,
    /// Optional unsaved draft common_goal paired with `draft_manifest` for live anchor preview.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft_common_goal: Option<String>,
}

impl Default for ContextRefreshPreviewRequest {
    fn default() -> Self {
        Self {
            mode: default_context_refresh_mode(),
            focus_hint: None,
            include_data_repo_signals: true,
            include_doc_content_review: false,
            draft_manifest: None,
            draft_common_goal: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextRefreshFileSignal {
    pub path: String,
    pub exists: bool,
    #[serde(default)]
    pub size_bytes: u64,
    /// `"T0"` | `"T1"` | `"T2"` | `"T3"` | `"UNASSIGNED"`
    pub suggested_tier: String,
    /// `"KEEP"` | `"SUGGESTED"` | `"STALE"` | `"UNASSIGNED"`
    pub status: String,
    #[serde(default)]
    pub locked: bool,
    #[serde(default)]
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_feature_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_excerpt: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextRefreshStaleDocHint {
    pub path: String,
    /// `"DEAD_LINKS"` | `"OVERSIZED_T2"` | `"STALE_REF"`
    pub kind: String,
    pub summary: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default)]
    pub dead_links_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_id: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ContextRefreshAuditStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
    Applied,
    Discarded,
}

impl ContextRefreshAuditStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "RUNNING",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
            Self::Applied => "APPLIED",
            Self::Discarded => "DISCARDED",
        }
    }

    pub fn parse_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "RUNNING" => Some(Self::Running),
            "COMPLETED" => Some(Self::Completed),
            "FAILED" => Some(Self::Failed),
            "CANCELLED" => Some(Self::Cancelled),
            "APPLIED" => Some(Self::Applied),
            "DISCARDED" => Some(Self::Discarded),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Running)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct StartContextRefreshAuditRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct GovernanceDiagnosticItem {
    pub code: String,
    /// `"INFO"` | `"WARN"` | `"ERROR"`
    pub severity: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_id: Option<String>,
    pub summary: String,
    #[serde(default)]
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_action: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_timeout_secs: Option<u32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct GovernanceAuditSuggestion {
    pub suggestion_id: String,
    /// `"BIND_PROFILE"` | `"UNBIND_PROFILE"` | `"OVERRIDE_GUARD"` | `"ADD_GUARD_RULE"` | `"REVIEW_POLICY_TUNE"`
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_id: Option<String>,
    pub summary: String,
    #[serde(default)]
    pub rationale: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_patch: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextRefreshAuditJob {
    pub job_id: String,
    pub workspace_id: String,
    pub status: ContextRefreshAuditStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus_hint: Option<String>,
    #[serde(default)]
    pub base_metadata_version: i64,
    #[serde(default)]
    pub workspace_was_active: bool,
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub tool_calls_count: u32,
    #[serde(default)]
    pub recent_steps: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposal: Option<ContextRefreshPreviewResponse>,
    #[serde(default)]
    pub governance_suggestions: Vec<GovernanceAuditSuggestion>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ApplyWorkspaceGovernanceActionRequest {
    /// `"BIND_PROFILE"` | `"UNBIND_PROFILE"` | `"OVERRIDE_GUARD"` | `"DISABLE_GUARD_RULE"` | `"ADD_GUARD_RULE"` | `"REVIEW_POLICY_TUNE"`
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_patch: Option<serde_json::Value>,
    #[serde(default = "default_true_flag")]
    pub sync_if_online: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApplyWorkspaceGovernanceActionResponse {
    pub workspace_id: String,
    pub applied_kind: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub governance: Option<crate::governance::WorkspaceGovernanceResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<Workspace>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_status: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentContextRefreshAuditStartRequest {
    pub job_id: String,
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    pub prompt: String,
    #[serde(default)]
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentContextRefreshAuditStartResponse {
    pub job_id: String,
    pub status: ContextRefreshAuditStatus,
    pub phase: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentContextRefreshAuditStatusResponse {
    pub job_id: String,
    pub workspace_id: String,
    pub status: ContextRefreshAuditStatus,
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub tool_calls_count: u32,
    #[serde(default)]
    pub recent_steps: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_output_redacted: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(default)]
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentVerifyPathKind {
    File,
    FileOrDir,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentVerifyPathItem {
    pub path: String,
    pub kind: AgentVerifyPathKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentVerifyPathsRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_dir: Option<String>,
    pub items: Vec<AgentVerifyPathItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_filter: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AgentVerifyPathResult {
    pub path: String,
    pub exists: bool,
    #[serde(default)]
    pub is_dir: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentVerifyPathsResponse {
    pub results: Vec<AgentVerifyPathResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextRefreshPreviewResponse {
    pub workspace_id: String,
    pub metadata_version: i64,
    pub workspace_status: WorkspaceStatus,
    /// `"LIVE_NODE"` | `"GIT_SNAPSHOT"` | `"EMPTY"`
    pub scan_source: String,
    /// `"RULE"` | `"ACP_AUDIT"` (legacy `"LLM"` retained only for old-client compatibility)
    pub effective_mode: String,
    /// Legacy compatibility field (always false in v2.18).
    #[serde(default)]
    pub llm_available: bool,
    /// Legacy compatibility field (always None in v2.18).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_endpoint_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_repo_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_repo_head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub multi_repo_heads: BTreeMap<String, String>,
    #[serde(default)]
    pub data_hotspots: Vec<String>,
    pub common_goal: String,
    pub current_manifest: WorkspaceContextManifest,
    pub proposed_manifest: WorkspaceContextManifest,
    #[serde(default)]
    pub unassigned_docs: Vec<ContextRefreshFileSignal>,
    #[serde(default)]
    pub workspace_file_candidates: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shared_context_hints: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_common_goal: Option<String>,
    /// Legacy compatibility field (always None in v2.18).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_error_detail: Option<String>,
    #[serde(default)]
    pub anchor_preview: String,
    #[serde(default)]
    pub anchor_preview_budget: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub change_summary: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dead_links: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale_doc_hints: Vec<ContextRefreshStaleDocHint>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub governance_diagnostics: Vec<GovernanceDiagnosticItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_audit_job: Option<Box<ContextRefreshAuditJob>>,
    #[serde(default)]
    pub implicit_t3_docs_count: usize,
    pub scanned_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextRefreshApplyRequest {
    #[serde(default)]
    pub common_goal: Option<String>,
    #[serde(default)]
    pub context_manifest: Option<WorkspaceContextManifest>,
    #[serde(default = "default_true_flag")]
    pub force_reanchor: bool,
    #[serde(default)]
    pub reanchor_only: bool,
    #[serde(default)]
    pub refresh_mode: Option<String>,
    #[serde(default)]
    pub create_starter_charter: bool,
    #[serde(default)]
    pub expected_metadata_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit_job_id: Option<String>,
}

impl Default for ContextRefreshApplyRequest {
    fn default() -> Self {
        Self {
            common_goal: None,
            context_manifest: None,
            force_reanchor: true,
            reanchor_only: false,
            refresh_mode: None,
            create_starter_charter: false,
            expected_metadata_version: None,
            audit_job_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextRefreshApplyResponse {
    pub workspace: Workspace,
    pub metadata_version: i64,
    /// `"SYNCED_AND_CHECKPOINTED"` | `"SYNCED_DEFERRED_CHECKPOINT"` | `"DEFERRED_UNTIL_ACTIVE"` | `"SYNC_FAILED_DEFERRED"`
    pub agent_sync_status: String,
    #[serde(default)]
    pub checkpoint_triggered: bool,
    #[serde(default)]
    pub reanchor_scheduled: bool,
    #[serde(default)]
    pub pruned_delivery_count: usize,
    #[serde(default)]
    pub starter_charter_written: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_commit_sha: Option<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    pub applied_at: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceCleanupCategoryKind {
    CleanTmpDir,
    DeleteDraftAttachments,
    DeleteCompletedDraftDirs,
    ArchiveScatteredT3Files,
    DeleteOrphanSubsessions,
    PruneOldSessionArchives,
    CompactWorkspaceGit,
    SquashWorkspaceGitHistory,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CompactWorkspaceGitRequest {
    #[serde(default)]
    pub squash_to_commit_sha: Option<String>,
    #[serde(default)]
    pub expected_old_head_sha: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub git_repo_url: Option<String>,
    #[serde(default)]
    pub scoped_git_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceStorageCleanupCategory {
    pub kind: WorkspaceCleanupCategoryKind,
    pub label: String,
    pub description: String,
    #[serde(default)]
    pub item_count: usize,
    #[serde(default)]
    pub file_count: usize,
    #[serde(default)]
    pub total_bytes: u64,
    #[serde(default)]
    pub destructive: bool,
    #[serde(default = "default_true_flag")]
    pub can_apply: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sample_paths: Vec<String>,
    #[serde(default)]
    pub cache_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceStorageCleanupPreviewResponse {
    pub workspace_id: String,
    pub metadata_version: i64,
    pub workspace_status: WorkspaceStatus,
    /// `"LIVE_NODE"` | `"GIT_SNAPSHOT"` | `"EMPTY"`
    pub scan_source: String,
    #[serde(default)]
    pub can_apply_workspace_file_ops: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_file_ops_blocked_reason: Option<String>,
    #[serde(default)]
    pub categories: Vec<WorkspaceStorageCleanupCategory>,
    #[serde(default)]
    pub warnings: Vec<String>,
    pub scanned_at: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkspaceStorageCleanupApplyRequest {
    #[serde(default)]
    pub categories: Vec<WorkspaceCleanupCategoryKind>,
    #[serde(default)]
    pub include_tmp_caches: bool,
    #[serde(default)]
    pub expected_metadata_version: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceStorageCleanupApplyResponse {
    pub workspace_id: String,
    pub metadata_version: i64,
    #[serde(default)]
    pub cleaned_files_count: usize,
    #[serde(default)]
    pub archived_files_count: usize,
    #[serde(default)]
    pub tmp_reclaimed_files: usize,
    #[serde(default)]
    pub tmp_reclaimed_bytes: u64,
    #[serde(default)]
    pub git_reclaimed_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_commit_sha: Option<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    pub applied_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedRepoGitStatus {
    pub repo_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub mount_path: String,
    #[serde(default)]
    pub role: DataRepoRole,
    #[serde(default)]
    pub sync_policy: DataRepoSyncPolicy,
    #[serde(default = "default_true_flag")]
    pub enabled: bool,
    pub status: RepoGitStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedDataRepoStatusSummary {
    pub repo_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub mount_path: String,
    #[serde(default)]
    pub role: DataRepoRole,
    #[serde(default = "default_true_flag")]
    pub enabled: bool,
    pub summary: DataRepoStatusSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DataRepoOpResult {
    pub repo_id: String,
    pub mount_path: String,
    #[serde(default)]
    pub branch: String,
    #[serde(default)]
    pub head_commit_sha: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub updated: bool,
    #[serde(default)]
    pub pushed_changes: bool,
    #[serde(default)]
    pub dirty_count: u32,
    #[serde(default)]
    pub ahead_count: u32,
    #[serde(default)]
    pub behind_count: u32,
    #[serde(default)]
    pub message: Option<String>,
}

/// Resolves the next `archive_warning` for a data repo after a push or refresh operation.
///
/// Warnings are only cleared when changes were actually pushed or the repository is confirmed
/// clean and fully synchronized with origin (`dirty_count == 0 && ahead_count == 0 && behind_count == 0`).
pub fn resolve_repo_op_archive_warning(
    prev: Option<&str>,
    res: &DataRepoOpResult,
) -> Option<String> {
    if matches!(res.status.as_str(), "FAILED" | "ERROR") {
        res.message
            .clone()
            .filter(|m| !m.trim().is_empty())
            .or_else(|| Some(format!("data repo operation failed ({})", res.status)))
    } else if res.pushed_changes
        || (res.updated && res.dirty_count == 0 && res.ahead_count == 0 && res.behind_count == 0)
        || (matches!(
            res.status.as_str(),
            "PUSHED" | "NO_CHANGES" | "FAST_FORWARDED" | "ALREADY_UP_TO_DATE"
        ) && res.dirty_count == 0
            && res.ahead_count == 0
            && res.behind_count == 0)
    {
        None
    } else {
        prev.map(str::to_string)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceGitStatusResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub node_id: Option<String>,
    pub checked_at: String,
    pub workspace_repo: RepoGitStatus,
    pub data_repo: RepoGitStatus,
    #[serde(default)]
    pub layout_mode: DataStoreLayoutMode,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repos: Vec<NamedRepoGitStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataRepoStatusSummary {
    pub enabled: bool,
    pub git_repo_url: String,
    pub branch: String,
    #[serde(default)]
    pub head_sha: Option<String>,
    #[serde(default)]
    pub dirty_count: u32,
    #[serde(default)]
    pub disk_used_mb: u64,
    #[serde(default)]
    pub active_data_dir: Option<String>,
    pub sync_policy: DataRepoSyncPolicy,
    #[serde(default)]
    pub required_disk_mb: u64,
    #[serde(default)]
    pub has_remote: Option<bool>,
    #[serde(default)]
    pub remote_ref: Option<String>,
    #[serde(default)]
    pub remote_sha: Option<String>,
    #[serde(default)]
    pub sync_state: Option<GitRemoteSyncState>,
    #[serde(default)]
    pub ahead_count: Option<u32>,
    #[serde(default)]
    pub behind_count: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceFileEntry {
    pub name: String,
    pub path: String,
    pub is_dir: bool,
    pub zone: WorkspaceFileZone,
    pub size_bytes: u64,
    #[serde(default)]
    pub mtime: Option<String>,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub has_children: Option<bool>,
    #[serde(default)]
    pub ignored: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkspaceFileTreeQuery {
    #[serde(default)]
    pub scope: WorkspaceFileScope,
    #[serde(default)]
    pub dir: Option<String>,
    #[serde(default)]
    pub recursive: Option<bool>,
    #[serde(default)]
    pub include_hidden: bool,
    #[serde(default)]
    pub hide_ignored: Option<bool>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub offset: Option<usize>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub mount_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceFileTreeResponse {
    pub workspace_id: String,
    pub work_dir: String,
    #[serde(default)]
    pub scope: WorkspaceFileScope,
    #[serde(default)]
    pub dir: String,
    pub source: WorkspaceFileSource,
    pub can_live: bool,
    #[serde(default)]
    pub node_id: Option<String>,
    pub epoch: i64,
    #[serde(default)]
    pub commit_sha: Option<String>,
    pub root_display_path: String,
    #[serde(default)]
    pub notice: Option<String>,
    pub entries: Vec<WorkspaceFileEntry>,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub total_in_dir: Option<usize>,
    #[serde(default)]
    pub has_more: bool,
    #[serde(default)]
    pub next_offset: Option<usize>,
    #[serde(default)]
    pub data_repo_summary: Option<DataRepoStatusSummary>,
    #[serde(default)]
    pub data_layout_mode: DataStoreLayoutMode,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_repo_summaries: Vec<NamedDataRepoStatusSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkspaceFileContentQuery {
    pub path: String,
    #[serde(default)]
    pub scope: WorkspaceFileScope,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub max_bytes: Option<u64>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub mount_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceFileContentResponse {
    pub workspace_id: String,
    pub path: String,
    pub zone: WorkspaceFileZone,
    pub source: WorkspaceFileSource,
    pub size_bytes: u64,
    #[serde(default)]
    pub mtime: Option<String>,
    pub mime_type: String,
    pub is_binary: bool,
    #[serde(default)]
    pub sha256: Option<String>,
    pub mode: String,
    pub truncated: bool,
    pub preview_bytes: usize,
    #[serde(default)]
    pub content: Option<String>,
}

pub const DEFAULT_FILE_SHARE_TTL_SECS: u64 = 86_400;
pub const MIN_FILE_SHARE_TTL_SECS: u64 = 60;
pub const MAX_FILE_SHARE_TTL_SECS: u64 = 7 * 86_400;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkspaceFileDownloadQuery {
    pub path: String,
    #[serde(default)]
    pub scope: WorkspaceFileScope,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub tail_bytes: Option<u64>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub mount_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CreateWorkspaceFileShareRequest {
    pub path: String,
    #[serde(default)]
    pub scope: WorkspaceFileScope,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub ttl_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceFileShareSummary {
    pub share_id: String,
    pub workspace_id: String,
    #[serde(default)]
    pub scope: WorkspaceFileScope,
    #[serde(default)]
    pub repo_id: Option<String>,
    pub path: String,
    #[serde(default)]
    pub source: String,
    pub created_at: String,
    pub expires_at: String,
    #[serde(default)]
    pub revoked_at: Option<String>,
    #[serde(default)]
    pub access_count: i64,
    #[serde(default)]
    pub last_accessed_at: Option<String>,
    #[serde(default)]
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CreateWorkspaceFileShareResponse {
    pub share: WorkspaceFileShareSummary,
    pub token: String,
    pub share_path: String,
    pub share_url: String,
    #[serde(default)]
    pub download_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ListWorkspaceFileSharesQuery {
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub scope: Option<WorkspaceFileScope>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub include_inactive: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct ListWorkspaceFileSharesResponse {
    #[serde(default)]
    pub shares: Vec<WorkspaceFileShareSummary>,
}

fn deserialize_opt_bool_flag<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum BoolLike {
        Bool(bool),
        Int(i64),
        Str(String),
    }
    let opt = Option::<BoolLike>::deserialize(deserializer)?;
    match opt {
        None => Ok(None),
        Some(BoolLike::Bool(b)) => Ok(Some(b)),
        Some(BoolLike::Int(1)) => Ok(Some(true)),
        Some(BoolLike::Int(0)) => Ok(Some(false)),
        Some(BoolLike::Int(other)) => Err(serde::de::Error::custom(format!(
            "invalid boolean flag integer '{other}'; expected 0 or 1"
        ))),
        Some(BoolLike::Str(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "" => Ok(None),
            "1" | "true" | "yes" => Ok(Some(true)),
            "0" | "false" | "no" => Ok(Some(false)),
            other => Err(serde::de::Error::custom(format!(
                "invalid boolean flag '{other}'; expected 1|0|true|false"
            ))),
        },
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PublicFileShareAccessQuery {
    #[serde(default, deserialize_with = "deserialize_opt_bool_flag")]
    pub download: Option<bool>,
    #[serde(default)]
    pub workspace_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkspaceFileSearchQuery {
    #[serde(default)]
    pub scope: WorkspaceFileScope,
    #[serde(default)]
    pub q: String,
    #[serde(default)]
    pub include_hidden: bool,
    #[serde(default)]
    pub hide_ignored: Option<bool>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub work_dir: Option<String>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub mount_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceFileSearchResponse {
    pub workspace_id: String,
    pub scope: WorkspaceFileScope,
    pub source: WorkspaceFileSource,
    pub query: String,
    pub entries: Vec<WorkspaceFileEntry>,
    #[serde(default)]
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutWorkspaceFileContentRequest {
    pub path: String,
    pub content: String,
    #[serde(default)]
    pub base_sha256: Option<String>,
    #[serde(default)]
    pub base_commit_sha: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default = "default_true_flag")]
    pub auto_dispatch: bool,
}

fn default_true_flag() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BatchWorkspaceFilesRequest {
    #[serde(default)]
    pub upserts: Vec<WorkspaceSeedFile>,
    #[serde(default)]
    pub deletes: Vec<String>,
    #[serde(default)]
    pub base_commit_sha: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default = "default_true_flag")]
    pub auto_dispatch: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MkdirWorkspaceFileRequest {
    pub path: String,
    #[serde(default = "default_true_flag")]
    pub auto_dispatch: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenameWorkspaceFileRequest {
    pub from_path: String,
    pub to_path: String,
    #[serde(default)]
    pub base_commit_sha: Option<String>,
    #[serde(default = "default_true_flag")]
    pub auto_dispatch: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DeleteWorkspaceFileQuery {
    pub path: String,
    #[serde(default)]
    pub recursive: bool,
    #[serde(default)]
    pub base_commit_sha: Option<String>,
    #[serde(default = "default_true_flag")]
    pub auto_dispatch: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DispatchWorkspaceFilesRequest {
    #[serde(default)]
    pub force_overwrite: bool,
    #[serde(default)]
    pub changed_paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceFileMutationResponse {
    pub workspace: Workspace,
    pub commit_sha: String,
    pub context_revision: i64,
    pub dispatched: bool,
    pub pending_sync: bool,
    #[serde(default)]
    pub changed_paths: Vec<String>,
    #[serde(default)]
    pub conflicts: Vec<crate::agent::ConflictFileDetail>,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceFileConflictResponse {
    pub code: String,
    pub message: String,
    pub workspace_id: String,
    pub head_commit_sha: String,
    pub conflict_paths: Vec<String>,
    #[serde(default)]
    pub conflicts: Vec<crate::agent::ConflictFileDetail>,
}

/// Validates optional subdirectory path for single-level tree listing (`""` = root).
/// Rejects leading `/` / `\` so absolute paths fail cleanly instead of being silently stripped.
pub fn normalize_and_validate_dir_path(raw: Option<&str>) -> Result<String, String> {
    let trimmed = raw.unwrap_or("").trim();
    if trimmed.is_empty() || trimmed == "." {
        return Ok(String::new());
    }
    if trimmed.starts_with('/') || trimmed.starts_with('\\') {
        return Err(format!("absolute dir path '{trimmed}' is not allowed"));
    }
    let clean_end = trimmed.trim_end_matches(['/', '\\']);
    if clean_end.is_empty() || clean_end == "." {
        return Ok(String::new());
    }
    normalize_and_validate_workspace_file_path(clean_end)
}

/// Normalizes and validates an editable workspace relative path (rejects `.git`, `.gitignore`, `.taskflow`, `tmp`).
pub fn normalize_and_validate_editable_workspace_path(raw: &str) -> TaskFlowResult<String> {
    normalize_and_validate_seed_path(raw)
}

/// Normalizes and validates a workspace relative path for read-only browsing/download.
/// Rejects empty paths, leading `/`, Windows drive prefixes (`C:...`), NUL/control chars,
/// `.` / `..` / empty segments, and any path under `.git`.
pub fn normalize_and_validate_workspace_file_path(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("file path cannot be empty".to_string());
    }
    if trimmed.chars().any(|c| (c as u32) < 0x20 || c == '\x7f') {
        return Err("file path contains illegal control characters".to_string());
    }
    let normalized = trimmed.replace('\\', "/");
    let bytes = normalized.as_bytes();
    if normalized.starts_with('/')
        || (bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':')
    {
        return Err(format!("absolute path '{raw}' is not allowed"));
    }

    let mut segments = Vec::new();
    for seg in normalized.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(format!("invalid path segment '{seg}' in '{raw}'"));
        }
        segments.push(seg);
    }

    if segments.iter().any(|s| s.eq_ignore_ascii_case(".git")) {
        return Err("access to '.git' directory is not permitted".to_string());
    }

    Ok(segments.join("/"))
}

/// Classifies a normalized workspace relative path into its zone and default hidden flag.
pub fn classify_workspace_file_zone(rel_path: &str) -> (WorkspaceFileZone, bool) {
    let mut segments = rel_path.split('/');
    let first = segments.next().unwrap_or("");
    let has_dot_segment = rel_path.split('/').any(|s| s.starts_with('.'));

    if first == "artifacts" {
        (WorkspaceFileZone::Artifacts, has_dot_segment)
    } else if first == "tmp" {
        (WorkspaceFileZone::Tmp, has_dot_segment)
    } else if first == ".taskflow" || rel_path == ".gitignore" {
        (WorkspaceFileZone::System, true)
    } else {
        (WorkspaceFileZone::Workspace, has_dot_segment)
    }
}

pub fn guess_mime_type(rel_path: &str) -> &'static str {
    let lower = rel_path.to_ascii_lowercase();
    if lower.ends_with(".md") || lower.ends_with(".markdown") {
        "text/markdown; charset=utf-8"
    } else if lower.ends_with(".json") || lower.ends_with(".ndjson") {
        "application/json; charset=utf-8"
    } else if lower.ends_with(".svg") {
        "image/svg+xml"
    } else if lower.ends_with(".png") {
        "image/png"
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".gif") {
        "image/gif"
    } else if lower.ends_with(".webp") {
        "image/webp"
    } else if lower.ends_with(".bmp") {
        "image/bmp"
    } else if lower.ends_with(".avif") {
        "image/avif"
    } else if lower.ends_with(".ico") {
        "image/x-icon"
    } else if lower.ends_with(".csv") {
        "text/csv; charset=utf-8"
    } else if lower.ends_with(".html") || lower.ends_with(".htm") {
        "text/html; charset=utf-8"
    } else if lower.ends_with(".css") {
        "text/css; charset=utf-8"
    } else if lower.ends_with(".js") || lower.ends_with(".mjs") {
        "text/javascript; charset=utf-8"
    } else if lower.ends_with(".xml") {
        "application/xml; charset=utf-8"
    } else if lower.ends_with(".gz") || lower.ends_with(".tgz") {
        "application/gzip"
    } else if lower.ends_with(".zip") {
        "application/zip"
    } else if lower.ends_with(".tar") {
        "application/x-tar"
    } else if lower.ends_with(".pdf") {
        "application/pdf"
    } else if lower.ends_with(".wasm") {
        "application/wasm"
    } else if lower.ends_with(".txt")
        || lower.ends_with(".log")
        || lower.ends_with(".rs")
        || lower.ends_with(".py")
        || lower.ends_with(".sh")
        || lower.ends_with(".ps1")
        || lower.ends_with(".toml")
        || lower.ends_with(".yaml")
        || lower.ends_with(".yml")
        || lower.ends_with(".ts")
        || lower.ends_with(".tsx")
        || lower.ends_with(".jsx")
        || lower.ends_with(".go")
        || lower.ends_with(".sql")
        || lower.ends_with(".ini")
        || lower.ends_with(".conf")
        || lower.ends_with(".gitignore")
    {
        "text/plain; charset=utf-8"
    } else {
        "application/octet-stream"
    }
}

pub fn detect_is_binary(rel_path: &str, sample: &[u8]) -> bool {
    let lower = rel_path.to_ascii_lowercase();
    if lower.ends_with(".svg") {
        return sample.iter().take(8192).any(|&b| b == 0);
    }
    if [
        ".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp", ".avif", ".ico", ".zip", ".gz", ".tgz",
        ".tar", ".7z", ".exe", ".dll", ".so", ".dylib", ".pdf", ".wasm", ".bin", ".idx", ".db",
        ".sqlite",
    ]
    .iter()
    .any(|ext| lower.ends_with(ext))
    {
        return true;
    }

    let check_len = sample.len().min(8192);
    let prefix = &sample[..check_len];
    if prefix.contains(&0) {
        return true;
    }
    match std::str::from_utf8(prefix) {
        Ok(_) => false,
        Err(err) => {
            // If we sliced cleanly across a multi-byte character right at the 8 KB boundary,
            // error_len() is None and valid_up_to() is within 3 bytes of check_len.
            !(check_len == 8192 && err.error_len().is_none() && check_len - err.valid_up_to() <= 3)
        }
    }
}

/// Resolves normalized preview mode (`"head"` or `"tail"`) and clamped max preview byte budget.
pub fn resolve_preview_mode_and_limit(
    mode: Option<&str>,
    requested_max: Option<u64>,
) -> (&'static str, usize) {
    let is_tail = matches!(mode, Some(m) if m.eq_ignore_ascii_case("tail"));
    if is_tail {
        let limit = requested_max
            .map(|v| (v as usize).clamp(1024, MAX_FILE_PREVIEW_TAIL_BYTES))
            .unwrap_or(DEFAULT_FILE_PREVIEW_TAIL_BYTES);
        ("tail", limit)
    } else {
        let limit = requested_max
            .map(|v| (v as usize).clamp(1024, MAX_FILE_PREVIEW_HEAD_BYTES))
            .unwrap_or(DEFAULT_FILE_PREVIEW_HEAD_BYTES);
        ("head", limit)
    }
}

/// Converts a bounded preview slice into valid UTF-8, trimming incomplete UTF-8 sequences at
/// leading (`tail`) and/or trailing (`head`) cut boundaries.
pub fn decode_bounded_utf8_preview(raw: &[u8], trim_leading: bool, trim_trailing: bool) -> String {
    let mut start = 0usize;
    if trim_leading {
        while start < raw.len() && start < 3 && (raw[start] & 0xC0) == 0x80 {
            start += 1;
        }
    }
    let mut end = raw.len();
    if trim_trailing {
        for back in 0..=3usize {
            let candidate = raw.len().saturating_sub(back);
            if candidate < start {
                break;
            }
            if let Ok(s) = std::str::from_utf8(&raw[start..candidate]) {
                return s.to_string();
            }
            if let Err(e) = std::str::from_utf8(&raw[start..candidate]) {
                if e.error_len().is_none() {
                    end = start + e.valid_up_to();
                    break;
                }
            }
        }
    }
    String::from_utf8_lossy(&raw[start..end]).to_string()
}

/// Builds a strictly ASCII HTTP `Content-Disposition: attachment` header value.
/// Includes an ASCII fallback `filename="..."` and adds RFC 5987 `filename*=UTF-8''...`
/// whenever the basename contains non-ASCII or special characters.
pub fn build_content_disposition_attachment(rel_path: &str) -> String {
    build_content_disposition("attachment", rel_path)
}

/// Builds a strictly ASCII HTTP `Content-Disposition: inline` header value.
/// Includes an ASCII fallback `filename="..."` and adds RFC 5987 `filename*=UTF-8''...`
/// whenever the basename contains non-ASCII or special characters.
pub fn build_content_disposition_inline(rel_path: &str) -> String {
    build_content_disposition("inline", rel_path)
}

fn build_content_disposition(kind: &str, rel_path: &str) -> String {
    let raw_base = rel_path.rsplit('/').next().unwrap_or("download.bin");
    let cleaned_base: String = raw_base
        .chars()
        .filter(|&c| (c as u32) >= 0x20 && c != '\x7f' && c != '\\' && c != '/')
        .collect();
    let base = if cleaned_base.is_empty() {
        "download.bin".to_string()
    } else {
        cleaned_base
    };

    let ascii_raw: String = base
        .chars()
        .map(|c| {
            if c.is_ascii() && (c as u32) >= 0x20 && !matches!(c, '"' | '\\' | ';' | '\x7f') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let ascii_stem_ok = ascii_raw
        .rsplit_once('.')
        .map(|(s, _)| s)
        .unwrap_or(&ascii_raw)
        .chars()
        .any(|c| c.is_ascii_alphanumeric());
    let ascii_fallback = if ascii_raw.trim_matches('_').is_empty() || !ascii_stem_ok {
        let ext = base
            .rsplit_once('.')
            .map(|(_, e)| e)
            .filter(|e| e.is_ascii() && e.chars().all(|c| c.is_ascii_alphanumeric()));
        match ext {
            Some(e) => format!("download.{e}"),
            None => "download.bin".to_string(),
        }
    } else {
        ascii_raw
    };

    if base.is_ascii() && base == ascii_fallback {
        format!("{kind}; filename=\"{ascii_fallback}\"")
    } else {
        let encoded = rfc5987_percent_encode(&base);
        format!("{kind}; filename=\"{ascii_fallback}\"; filename*=UTF-8''{encoded}")
    }
}

fn rfc5987_percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 3);
    for &b in input.as_bytes() {
        let keep = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'!' | b'#' | b'$' | b'&' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
            );
        if keep {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_workspace_file_path_allows_normal_and_blocks_traversal_and_git() {
        assert_eq!(
            normalize_and_validate_workspace_file_path("artifacts\\summary.md").unwrap(),
            "artifacts/summary.md"
        );
        assert_eq!(
            normalize_and_validate_workspace_file_path(".taskflow/context.json").unwrap(),
            ".taskflow/context.json"
        );
        assert!(normalize_and_validate_workspace_file_path("").is_err());
        assert!(normalize_and_validate_workspace_file_path("/etc/passwd").is_err());
        assert!(normalize_and_validate_workspace_file_path("C:\\Windows\\win.ini").is_err());
        assert!(normalize_and_validate_workspace_file_path("../secret.txt").is_err());
        assert!(normalize_and_validate_workspace_file_path("artifacts/../.git/config").is_err());
        assert!(normalize_and_validate_workspace_file_path(".git").is_err());
        assert!(normalize_and_validate_workspace_file_path(".git/HEAD").is_err());
        assert!(normalize_and_validate_workspace_file_path("foo//bar").is_err());
    }

    #[test]
    fn classify_zone_and_binary_detection_work_as_expected() {
        assert_eq!(
            classify_workspace_file_zone("artifacts/out.md"),
            (WorkspaceFileZone::Artifacts, false)
        );
        assert_eq!(
            classify_workspace_file_zone("tmp/run.log"),
            (WorkspaceFileZone::Tmp, false)
        );
        assert_eq!(
            classify_workspace_file_zone(".taskflow/context.json"),
            (WorkspaceFileZone::System, true)
        );
        assert_eq!(
            classify_workspace_file_zone(".gitignore"),
            (WorkspaceFileZone::System, true)
        );
        assert_eq!(
            classify_workspace_file_zone("src/main.rs"),
            (WorkspaceFileZone::Workspace, false)
        );
        assert_eq!(
            classify_workspace_file_zone(".env.local"),
            (WorkspaceFileZone::Workspace, true)
        );

        assert!(!detect_is_binary("artifacts/chart.svg", b"<svg></svg>"));
        assert!(!detect_is_binary(
            "artifacts/report.md",
            "中文报告 🚀".as_bytes()
        ));
        assert!(!detect_is_binary(
            "artifacts/report.html",
            "<!doctype html><html><body>中文报告</body></html>".as_bytes()
        ));
        assert!(!detect_is_binary(
            "artifacts/index.htm",
            "<h1>Hello</h1>".as_bytes()
        ));
        assert!(detect_is_binary("artifacts/bitmap.bmp", b"BM\x00\x01"));
        assert!(detect_is_binary("artifacts/hero.avif", b"ftypavif"));
        assert_eq!(guess_mime_type("artifacts/bitmap.bmp"), "image/bmp");
        assert_eq!(guess_mime_type("artifacts/hero.avif"), "image/avif");
        assert_eq!(
            guess_mime_type("artifacts/report.html"),
            "text/html; charset=utf-8"
        );
        assert_eq!(guess_mime_type("artifacts/chart.svg"), "image/svg+xml");
        assert!(detect_is_binary("artifacts/pkg.tar.gz", b"text-ish"));
        assert!(detect_is_binary("artifacts/blob.dat", b"abc\x00def"));
    }

    #[test]
    fn decode_bounded_utf8_preview_trims_split_multibyte_boundaries() {
        let s = "hello-中文预览-end";
        let bytes = s.as_bytes();
        // Cut right in the middle of '中' (3 bytes: E4 B8 AD)
        let head = decode_bounded_utf8_preview(&bytes[..8], false, true);
        assert_eq!(head, "hello-");
        let tail = decode_bounded_utf8_preview(&bytes[7..], true, false);
        assert_eq!(tail, "文预览-end");
    }

    #[test]
    fn content_disposition_supports_utf8_filenames_with_pure_ascii_header() {
        let ascii = build_content_disposition_attachment("artifacts/summary.md");
        assert_eq!(ascii, "attachment; filename=\"summary.md\"");

        let zh = build_content_disposition_attachment("artifacts/对账报告.md");
        assert!(zh.is_ascii(), "header must stay pure ASCII: {zh}");
        assert!(zh.contains("filename=\"download.md\""), "{zh}");
        assert!(zh.contains("filename*=UTF-8''"), "{zh}");
        assert!(
            zh.contains("%E5%AF%B9%E8%B4%A6%E6%8A%A5%E5%91%8A.md"),
            "{zh}"
        );

        let inline_ascii = build_content_disposition_inline("docs/readme.md");
        assert_eq!(inline_ascii, "inline; filename=\"readme.md\"");

        let inline_zh = build_content_disposition_inline("docs/说明\r\n文档.pdf");
        assert!(
            inline_zh.is_ascii(),
            "header must stay pure ASCII: {inline_zh}"
        );
        assert!(inline_zh.starts_with("inline; "), "{inline_zh}");
        assert!(
            inline_zh.contains("filename=\"download.pdf\""),
            "{inline_zh}"
        );
        assert!(inline_zh.contains("filename*=UTF-8''"), "{inline_zh}");
        assert!(!inline_zh.contains('\r') && !inline_zh.contains('\n'));
    }

    #[test]
    fn file_share_dtos_default_and_roundtrip() {
        let req: CreateWorkspaceFileShareRequest =
            serde_json::from_str(r#"{"path":"docs/spec.md"}"#).unwrap();
        assert_eq!(req.path, "docs/spec.md");
        assert_eq!(req.scope, WorkspaceFileScope::Workspace);
        assert!(req.repo_id.is_none());
        assert!(req.source.is_none());
        assert!(req.ttl_secs.is_none());

        let q: PublicFileShareAccessQuery = serde_json::from_str("{}").unwrap();
        assert!(q.download.is_none());
        assert!(q.workspace_id.is_none());
        assert_eq!(
            serde_json::from_str::<PublicFileShareAccessQuery>(r#"{"download":"1"}"#)
                .unwrap()
                .download,
            Some(true)
        );
        assert_eq!(
            serde_json::from_str::<PublicFileShareAccessQuery>(r#"{"download":"true"}"#)
                .unwrap()
                .download,
            Some(true)
        );
        assert_eq!(
            serde_json::from_str::<PublicFileShareAccessQuery>(r#"{"download":"0"}"#)
                .unwrap()
                .download,
            Some(false)
        );
        assert_eq!(
            serde_json::from_str::<PublicFileShareAccessQuery>(r#"{"download":true}"#)
                .unwrap()
                .download,
            Some(true)
        );

        let list_q: ListWorkspaceFileSharesQuery = serde_json::from_str("{}").unwrap();
        assert!(list_q.path.is_none());
        assert!(list_q.scope.is_none());
        assert!(list_q.include_inactive.is_none());

        let list_resp: ListWorkspaceFileSharesResponse = serde_json::from_str("{}").unwrap();
        assert!(list_resp.shares.is_empty());

        let now = "2026-12-30T05:00:00Z";
        let summary_json = serde_json::json!({
            "share_id": "FSH-1234567890",
            "workspace_id": "WS-1",
            "path": "docs/spec.md",
            "created_at": now,
            "expires_at": now
        });
        let summary: WorkspaceFileShareSummary = serde_json::from_value(summary_json).unwrap();
        assert_eq!(summary.scope, WorkspaceFileScope::Workspace);
        assert_eq!(summary.access_count, 0);
        assert!(!summary.active);
        assert!(summary.revoked_at.is_none());
        assert!(summary.last_accessed_at.is_none());
        assert_eq!(DEFAULT_FILE_SHARE_TTL_SECS, 86_400);
        assert_eq!(MIN_FILE_SHARE_TTL_SECS, 60);
        assert_eq!(MAX_FILE_SHARE_TTL_SECS, 7 * 86_400);
    }

    #[test]
    fn acp_driver_config_defaults_and_session_update_serde_roundtrip() {
        let cfg = AcpDriverConfig::default();
        assert_eq!(cfg.agent_profile, "agy");
        assert_eq!(cfg.permission_mode, AcpPermissionMode::AutoInWorkspace);
        assert_eq!(cfg.session_mode, SessionMode::SingleTurn);
        assert_eq!(sanitize_session_key(""), "main");
        assert_eq!(sanitize_session_key(" ../bad key!* "), "badkey");
        assert_eq!(sanitize_session_key("review_1-a"), "review_1-a");

        let ev = ConsoleStreamEvent::SessionUpdate {
            update: SessionUpdateRecord {
                seq: 42,
                workspace_id: "WS-1".into(),
                task_id: "TSK-1".into(),
                item_id: "ITM-1".into(),
                session_key: "main".into(),
                turn_index: 2,
                kind: SessionUpdateKind::AgentMessageChunk,
                payload: serde_json::json!({"text": "hello acp"}),
                timestamp: "2026-12-06T00:00:00Z".into(),
            },
        };
        let encoded = serde_json::to_string(&ev).unwrap();
        assert!(encoded.contains("\"event\":\"SESSION_UPDATE\""));
        let decoded: ConsoleStreamEvent = serde_json::from_str(&encoded).unwrap();
        match decoded {
            ConsoleStreamEvent::SessionUpdate { update } => {
                assert_eq!(update.seq, 42);
                assert_eq!(update.turn_index, 2);
                assert_eq!(update.kind, SessionUpdateKind::AgentMessageChunk);
            }
            other => panic!("unexpected event variant: {other:?}"),
        }
    }

    #[test]
    fn dir_path_and_editable_workspace_path_validation() {
        assert_eq!(normalize_and_validate_dir_path(None).unwrap(), "");
        assert_eq!(normalize_and_validate_dir_path(Some("")).unwrap(), "");
        assert_eq!(
            normalize_and_validate_dir_path(Some("docs/")).unwrap(),
            "docs"
        );
        assert!(normalize_and_validate_dir_path(Some("../escape")).is_err());
        assert!(normalize_and_validate_dir_path(Some(".git/objects")).is_err());

        assert_eq!(
            normalize_and_validate_editable_workspace_path("docs/plan.md").unwrap(),
            "docs/plan.md"
        );
        assert_eq!(
            normalize_and_validate_editable_workspace_path("artifacts/out.json").unwrap(),
            "artifacts/out.json"
        );
        assert!(normalize_and_validate_editable_workspace_path(".git/config").is_err());
        assert!(normalize_and_validate_editable_workspace_path(".GIT/config").is_err());
        assert!(normalize_and_validate_editable_workspace_path("sub/.git/config").is_err());
        assert!(normalize_and_validate_workspace_file_path("subrepo/.git/config").is_err());
        assert!(normalize_and_validate_dir_path(Some("/docs")).is_err());
        assert!(normalize_and_validate_editable_workspace_path(".gitignore").is_err());
        assert!(normalize_and_validate_editable_workspace_path(".GitIgnore").is_err());
        assert!(normalize_and_validate_editable_workspace_path(".taskflow/context.json").is_err());
        assert!(normalize_and_validate_editable_workspace_path(".TASKFLOW/context.json").is_err());
        assert!(normalize_and_validate_editable_workspace_path("tmp/scratch.txt").is_err());
        assert!(normalize_and_validate_editable_workspace_path("TMP/scratch.txt").is_err());
        assert!(normalize_and_validate_editable_workspace_path("../outside.txt").is_err());
        assert!(reject_reserved_dir_as_file_path("artifacts").is_err());
        assert!(reject_reserved_dir_as_file_path("ARTIFACTS").is_err());
        assert!(reject_reserved_dir_as_file_path("artifacts/out.json").is_ok());

        assert!(validate_workspace_id_segment("WS-1").is_ok());
        assert!(validate_workspace_id_segment("..").is_err());
        assert!(validate_workspace_id_segment("a/b").is_err());

        let mut cfg = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: "https://github.com/org/repo.git".into(),
            base_ref: "main".into(),
            work_branch: Some("taskflow/feat-1".into()),
            ..Default::default()
        };
        assert!(validate_process_data_store_config(&cfg).is_ok());

        cfg.git_repo_url = "--upload-pack=evil".into();
        assert!(validate_process_data_store_config(&cfg).is_err());

        cfg.git_repo_url = "https://user:secret@github.com/org/repo.git".into();
        assert!(validate_process_data_store_config(&cfg).is_err());

        cfg.git_repo_url = "git@github.com:org/repo.git".into();
        cfg.work_branch = Some("-evil".into());
        assert!(validate_process_data_store_config(&cfg).is_err());

        assert_eq!(
            sanitize_git_url_for_display("https://tok@github.com/org/repo.git"),
            "https://github.com/org/repo.git"
        );
        assert_eq!(
            sanitize_git_url_for_display("ssh://git:secret@github.com/org/repo.git"),
            "ssh://git@github.com/org/repo.git"
        );
    }

    #[test]
    fn validate_multi_repo_pds_rejects_nesting_overlap_and_mixed_fields() {
        let mut mixed = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            git_repo_url: "https://github.com/acme/umbrella.git".into(),
            repos: vec![DataRepoConfig {
                repo_id: "backend".into(),
                git_repo_url: "https://github.com/acme/backend.git".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(validate_process_data_store_config(&mixed).is_err());
        mixed.git_repo_url.clear();
        mixed.normalize_and_derive_roles();
        assert_eq!(mixed.repos[0].mount_path, "backend");
        assert_eq!(mixed.repos[0].role, DataRepoRole::Primary);
        assert!(validate_process_data_store_config(&mixed).is_ok());

        // SingleRoot with non-empty repos must be rejected
        let bad_single = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            git_repo_url: "https://github.com/acme/backend.git".into(),
            repos: mixed.repos.clone(),
            ..Default::default()
        };
        assert!(validate_process_data_store_config(&bad_single).is_err());

        // Nesting / overlap (backend vs backend/sub, plus hyphenated sibling sorting between parent and child) must be rejected
        let mut nested = mixed.clone();
        nested.repos.push(DataRepoConfig {
            repo_id: "backend-sub".into(),
            mount_path: "./backend\\sub/".into(),
            git_repo_url: "https://github.com/acme/sub.git".into(),
            ..Default::default()
        });
        assert!(validate_process_data_store_config(&nested).is_err());

        let mut hyphen_between_nested = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "svc".into(),
                    mount_path: "svc".into(),
                    git_repo_url: "https://github.com/acme/svc.git".into(),
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "svc-api".into(),
                    mount_path: "svc-api".into(),
                    git_repo_url: "https://github.com/acme/svc-api.git".into(),
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "svc-worker".into(),
                    mount_path: "svc/worker".into(),
                    git_repo_url: "https://github.com/acme/svc-worker.git".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        hyphen_between_nested.normalize_and_derive_roles();
        assert!(validate_process_data_store_config(&hyphen_between_nested).is_err());

        // Reserved segment .git / .taskflow / traversal .. / double slash / depth > 4 / drive prefix / > 128 len rejected
        let long_mount = "a".repeat(129);
        for bad_mount in [
            ".git",
            "svc/.git",
            ".TASKFLOW",
            "../escape",
            ".",
            ".//foo",
            "a//b",
            "a/b/c/d/e",
            "C:\\foo",
            long_mount.as_str(),
        ] {
            let mut bad = mixed.clone();
            bad.repos.push(DataRepoConfig {
                repo_id: "other".into(),
                mount_path: bad_mount.into(),
                git_repo_url: "https://github.com/acme/other.git".into(),
                ..Default::default()
            });
            assert!(
                validate_process_data_store_config(&bad).is_err(),
                "expected error for mount_path={bad_mount}"
            );
        }

        // Case-insensitive repo_id / mount_path collision, > 1 PRIMARY, and all-disabled rejected
        let mut ci_dup = mixed.clone();
        ci_dup.repos.push(DataRepoConfig {
            repo_id: "BACKEND".into(),
            mount_path: "backend2".into(),
            git_repo_url: "https://github.com/acme/backend2.git".into(),
            ..Default::default()
        });
        assert!(validate_process_data_store_config(&ci_dup).is_err());

        let mut two_primaries = mixed.clone();
        two_primaries.repos.push(DataRepoConfig {
            repo_id: "frontend".into(),
            mount_path: "frontend".into(),
            git_repo_url: "https://github.com/acme/frontend.git".into(),
            role: DataRepoRole::Primary,
            ..Default::default()
        });
        assert!(validate_process_data_store_config(&two_primaries).is_err());

        let mut all_disabled = mixed.clone();
        all_disabled.repos[0].enabled = false;
        assert!(validate_process_data_store_config(&all_disabled).is_err());

        // Mixed top-level git_repo_url must stay rejected even after normalize_and_derive_roles.
        let mut mixed_after_norm = mixed.clone();
        mixed_after_norm.git_repo_url = "https://github.com/acme/umbrella.git".into();
        mixed_after_norm.normalize_and_derive_roles();
        assert!(validate_process_data_store_config(&mixed_after_norm).is_err());

        // Duplicate repo_id (case-insensitive) and > 16 repos rejected
        let mut dup = mixed.clone();
        dup.repos.push(DataRepoConfig {
            repo_id: "backend".into(),
            mount_path: "backend2".into(),
            git_repo_url: "https://github.com/acme/backend2.git".into(),
            ..Default::default()
        });
        assert!(validate_process_data_store_config(&dup).is_err());

        let mut too_many = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            ..Default::default()
        };
        for i in 0..17 {
            too_many.repos.push(DataRepoConfig {
                repo_id: format!("svc-{i}"),
                mount_path: format!("svc-{i}"),
                git_repo_url: format!("https://github.com/acme/svc-{i}.git"),
                ..Default::default()
            });
        }
        assert!(validate_process_data_store_config(&too_many).is_err());

        // ReadOnlyPull auto-derives Dependency and first writable becomes Primary
        let mut portfolio = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            credential_ref: Some("cred:default-gh".into()),
            repos: vec![
                DataRepoConfig {
                    repo_id: "shared-proto".into(),
                    git_repo_url: "https://github.com/acme/proto.git".into(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "api".into(),
                    git_repo_url: "https://github.com/acme/api.git".into(),
                    base_ref: "master".into(),
                    credential_ref: Some("cred:api-override".into()),
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "web".into(),
                    git_repo_url: "https://github.com/acme/web.git".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        portfolio.normalize_and_derive_roles();
        assert_eq!(portfolio.repos[0].role, DataRepoRole::Dependency);
        assert_eq!(portfolio.repos[1].role, DataRepoRole::Primary);
        assert_eq!(portfolio.repos[2].role, DataRepoRole::Component);
        assert_eq!(
            portfolio.repos[0].credential_ref.as_deref(),
            Some("cred:default-gh")
        );
        assert_eq!(
            portfolio.repos[1].credential_ref.as_deref(),
            Some("cred:api-override")
        );
        assert_eq!(
            portfolio.repos[2].credential_ref.as_deref(),
            Some("cred:default-gh")
        );
        assert!(portfolio.credential_ref.is_none());
        assert_eq!(portfolio.configured_branch(), Some("master"));
        assert!(validate_process_data_store_config(&portfolio).is_ok());

        // B-P2-1: Windows illegal characters / trailing dot or space / reserved device names in mount_path
        for bad_win in [
            "svc:api",
            "svc*api",
            "svc?api",
            "svc\"api",
            "svc<api",
            "svc>api",
            "svc|api",
            "svc.",
            "svc /api",
            "CON",
            "prn",
            "aux",
            "nul.txt",
            "services/COM1",
            "lpt9.yaml",
        ] {
            let mut bad = mixed.clone();
            bad.repos.push(DataRepoConfig {
                repo_id: "winbad".into(),
                mount_path: bad_win.into(),
                git_repo_url: "https://github.com/acme/winbad.git".into(),
                ..Default::default()
            });
            assert!(
                validate_process_data_store_config(&bad).is_err(),
                "expected error for cross-platform bad mount_path={bad_win}"
            );
        }
        // Valid similar names (e.g. console, my.service) remain allowed
        let mut good_win = mixed.clone();
        good_win.repos.push(DataRepoConfig {
            repo_id: "console-ui".into(),
            mount_path: "services/console.app".into(),
            git_repo_url: "https://github.com/acme/console.git".into(),
            ..Default::default()
        });
        assert!(validate_process_data_store_config(&good_win).is_ok());

        // B-P2-1: Both SINGLE_ROOT and MULTI_SUBDIR forbid reserved taskflow/ base_ref while preserving legacy work_branch compatibility
        let mut bad_base = mixed.clone();
        bad_base.repos[0].base_ref = "taskflow/feat-1".into();
        assert!(validate_process_data_store_config(&bad_base).is_err());

        let mut legacy_wb = mixed.clone();
        legacy_wb.repos[0].work_branch = Some("taskflow/legacy-1".into());
        assert!(validate_process_data_store_config(&legacy_wb).is_ok());

        let single_bad_base = ProcessDataStoreConfig {
            enabled: true,
            git_repo_url: "https://github.com/org/repo.git".into(),
            base_ref: "taskflow/feat-1".into(),
            ..Default::default()
        };
        assert!(validate_process_data_store_config(&single_bad_base).is_err());
    }

    #[test]
    fn queued_turn_dto_hardening_status_defaults_skip_serializing_and_attachments() {
        assert_eq!(WorkspaceQueuedTurnStatus::Queued.as_str(), "QUEUED");
        assert_eq!(
            WorkspaceQueuedTurnStatus::Dispatching.as_str(),
            "DISPATCHING"
        );
        assert_eq!(WorkspaceQueuedTurnStatus::Failed.as_str(), "FAILED");
        assert_eq!(
            WorkspaceQueuedTurnStatus::parse("failed"),
            Some(WorkspaceQueuedTurnStatus::Failed)
        );
        assert_eq!(WorkspaceQueuedTurnStatus::parse("UNKNOWN"), None);

        // P1-3 & AppendActive: PromoteWorkspaceQueuedTurnRequest defaults and delivery_mode resolution
        let promote_def = PromoteWorkspaceQueuedTurnRequest::default();
        assert!(!promote_def.interrupt_active);
        assert!(promote_def.delivery_mode.is_none());
        assert_eq!(
            promote_def.effective_delivery_mode(),
            PromoteWorkspaceQueuedTurnDeliveryMode::PinOnly
        );
        let promote_empty: PromoteWorkspaceQueuedTurnRequest = serde_json::from_str("{}").unwrap();
        assert!(!promote_empty.interrupt_active);
        assert_eq!(
            promote_empty.effective_delivery_mode(),
            PromoteWorkspaceQueuedTurnDeliveryMode::PinOnly
        );
        let promote_explicit: PromoteWorkspaceQueuedTurnRequest =
            serde_json::from_str(r#"{"interrupt_active": true}"#).unwrap();
        assert!(promote_explicit.interrupt_active);
        assert_eq!(
            promote_explicit.effective_delivery_mode(),
            PromoteWorkspaceQueuedTurnDeliveryMode::InterruptActive
        );
        let promote_append: PromoteWorkspaceQueuedTurnRequest =
            serde_json::from_str(r#"{"delivery_mode": "APPEND_ACTIVE"}"#).unwrap();
        assert_eq!(
            promote_append.delivery_mode,
            Some(PromoteWorkspaceQueuedTurnDeliveryMode::AppendActive)
        );
        assert_eq!(
            promote_append.effective_delivery_mode(),
            PromoteWorkspaceQueuedTurnDeliveryMode::AppendActive
        );
        let promote_override: PromoteWorkspaceQueuedTurnRequest =
            serde_json::from_str(r#"{"interrupt_active": true, "delivery_mode": "PIN_ONLY"}"#)
                .unwrap();
        assert_eq!(
            promote_override.effective_delivery_mode(),
            PromoteWorkspaceQueuedTurnDeliveryMode::PinOnly
        );

        // P2-4: skip_serializing_if omits None queued/append optional fields
        let req_default: SubmitWorkspaceTurnRequest =
            serde_json::from_str(r#"{"prompt":"hi"}"#).unwrap();
        assert!(!req_default.append_if_active);
        let req_append: SubmitWorkspaceTurnRequest =
            serde_json::from_str(r#"{"prompt":"hi","append_if_active":true}"#).unwrap();
        assert!(req_append.append_if_active);

        let submit_resp = SubmitWorkspaceTurnResponse {
            workspace_id: "WS-1".into(),
            task_id: "TSK-1".into(),
            item_id: "ITM-1".into(),
            session_key: "main".into(),
            dispatched_action: "SEND_TURN".into(),
            epoch: 1,
            queued_turn: None,
            queued_turns: None,
            fallback_reason: None,
            review_cycle: None,
            review_note_delivered_live: None,
        };
        let submit_json = serde_json::to_value(&submit_resp).unwrap();
        assert!(submit_json.get("queued_turn").is_none());
        assert!(submit_json.get("queued_turns").is_none());
        assert!(submit_json.get("fallback_reason").is_none());
        assert!(submit_json.get("review_cycle").is_none());
        assert!(submit_json.get("review_note_delivered_live").is_none());

        let appended_active = SubmitWorkspaceTurnResponse {
            dispatched_action: "APPENDED_ACTIVE".into(),
            ..submit_resp.clone()
        };
        let appended_active_rt: SubmitWorkspaceTurnResponse =
            serde_json::from_value(serde_json::to_value(&appended_active).unwrap()).unwrap();
        assert_eq!(appended_active_rt.dispatched_action, "APPENDED_ACTIVE");

        let appended_review = SubmitWorkspaceTurnResponse {
            dispatched_action: "APPENDED_REVIEW_NOTE".into(),
            review_cycle: Some(WorkspaceReviewCycle {
                cycle_id: "RCY-1".into(),
                workspace_id: "WS-1".into(),
                source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
                source_task_id: "TSK-1".into(),
                source_item_id: "ITM-1".into(),
                source_session_key: "main".into(),
                source_draft_id: None,
                status: WorkspaceReviewCycleStatus::Reviewing,
                trigger_tier: ReviewTriggerTier::Tier1,
                trigger_reasons: Vec::new(),
                review_base_commits: std::collections::BTreeMap::new(),
                review_target_commits: std::collections::BTreeMap::new(),
                dirty_fingerprint_before: None,
                current_review_item_id: None,
                current_review_session_key: None,
                current_remediate_item_id: None,
                remediate_round: 0,
                max_remediate_rounds: 1,
                total_auto_rounds_used: 0,
                max_total_auto_rounds: 3,
                last_verdict: None,
                last_p0_count: 0,
                last_p1_count: 0,
                last_p2_count: 0,
                initial_p0_count: 0,
                initial_p1_count: 0,
                initial_p2_count: 0,
                round_metrics: Vec::new(),
                findings: Vec::new(),
                escalation_reason: None,
                last_summary: None,
                supplemental_notes: Vec::new(),
                finding_decisions: Vec::new(),
                barrier_released: false,
                expected_epoch: 1,
                context_revision: 0,
                created_at: "2026-12-19T00:00:00Z".into(),
                updated_at: "2026-12-19T00:00:00Z".into(),
                finished_at: None,
            }),
            review_note_delivered_live: Some(true),
            ..submit_resp.clone()
        };
        let appended_review_val = serde_json::to_value(&appended_review).unwrap();
        assert_eq!(appended_review_val["review_cycle"]["cycle_id"], "RCY-1");
        assert_eq!(appended_review_val["review_note_delivered_live"], true);
        let appended_review_rt: SubmitWorkspaceTurnResponse =
            serde_json::from_value(appended_review_val).unwrap();
        assert_eq!(
            appended_review_rt
                .review_cycle
                .as_ref()
                .map(|c| c.cycle_id.as_str()),
            Some("RCY-1")
        );
        assert_eq!(appended_review_rt.review_note_delivered_live, Some(true));

        let queued_fallback = SubmitWorkspaceTurnResponse {
            dispatched_action: "QUEUED".into(),
            fallback_reason: Some("当前正在执行自动化门禁修复轮".into()),
            ..submit_resp
        };
        let queued_fallback_rt: SubmitWorkspaceTurnResponse =
            serde_json::from_value(serde_json::to_value(&queued_fallback).unwrap()).unwrap();
        assert_eq!(queued_fallback_rt.dispatched_action, "QUEUED");
        assert_eq!(
            queued_fallback_rt.fallback_reason.as_deref(),
            Some("当前正在执行自动化门禁修复轮")
        );

        let promote_resp = PromoteWorkspaceQueuedTurnResponse {
            workspace_id: "WS-1".into(),
            queue_id: "QTN-1".into(),
            action: "PROMOTED".into(),
            queued_turns: Vec::new(),
            dispatched_turn: None,
            fallback_reason: None,
            review_cycle: None,
            review_note_delivered_live: None,
        };
        let promote_json = serde_json::to_value(&promote_resp).unwrap();
        assert!(promote_json.get("dispatched_turn").is_none());
        assert!(promote_json.get("fallback_reason").is_none());

        let promote_fallback = PromoteWorkspaceQueuedTurnResponse {
            workspace_id: "WS-1".into(),
            queue_id: "QTN-1".into(),
            action: "PROMOTED_FALLBACK_QUEUED".into(),
            queued_turns: Vec::new(),
            dispatched_turn: None,
            fallback_reason: Some("等待审批中".into()),
            review_cycle: None,
            review_note_delivered_live: None,
        };
        let promote_fallback_json = serde_json::to_value(&promote_fallback).unwrap();
        assert_eq!(promote_fallback_json["fallback_reason"], "等待审批中");

        // P2-5: validate_turn_attachments bounds and traversal guards
        let valid_att = TurnAttachmentRef {
            attachment_id: "att-1".into(),
            rel_path: "chat-attachments/turn-1/img.png".into(),
            filename: "img.png".into(),
            mime_type: "image/png".into(),
            size_bytes: 128,
            sha256: "a".repeat(64),
        };
        let legacy_att = TurnAttachmentRef {
            attachment_id: "att-2".into(),
            rel_path: "./tmp\\chat-attachments\\turn-1\\note.txt".into(),
            filename: "note.txt".into(),
            mime_type: "text/plain".into(),
            size_bytes: 32,
            sha256: "b".repeat(64),
        };
        assert!(validate_turn_attachments(&[valid_att.clone(), legacy_att]).is_ok());

        for bad_path in [
            "",
            "/etc/passwd",
            "chat-attachments/../../secret",
            "C:\\chat-attachments\\a.png",
            "artifacts/report.md",
            "chat-attachments/bad\nline.png",
        ] {
            let mut bad = valid_att.clone();
            bad.rel_path = bad_path.into();
            assert!(
                validate_turn_attachments(&[bad]).is_err(),
                "expected attachment validation error for {bad_path:?}"
            );
        }

        let too_many = vec![valid_att; MAX_QUEUED_TURN_ATTACHMENTS + 1];
        assert!(validate_turn_attachments(&too_many).is_err());
    }

    #[test]
    fn git_diff_dto_defaults_and_serde_roundtrip() {
        let q_default: WorkspaceGitDiffFilesQuery = serde_json::from_str("{}").unwrap();
        assert_eq!(q_default.scope, WorkspaceFileScope::Workspace);
        assert_eq!(q_default.mode, GitDiffCompareMode::WorkingTree);
        assert_eq!(q_default.mode.as_str(), "working_tree");
        assert!(q_default.repo_id.is_none());

        for (raw, expected, text) in [
            (
                "\"working_tree\"",
                GitDiffCompareMode::WorkingTree,
                "working_tree",
            ),
            (
                "\"WORKING_TREE\"",
                GitDiffCompareMode::WorkingTree,
                "working_tree",
            ),
            ("\"unpushed\"", GitDiffCompareMode::Unpushed, "unpushed"),
            ("\"UNPUSHED\"", GitDiffCompareMode::Unpushed, "unpushed"),
            (
                "\"last_commit\"",
                GitDiffCompareMode::LastCommit,
                "last_commit",
            ),
            (
                "\"LAST_COMMIT\"",
                GitDiffCompareMode::LastCommit,
                "last_commit",
            ),
        ] {
            let parsed: GitDiffCompareMode = serde_json::from_str(raw).unwrap();
            assert_eq!(parsed, expected);
            assert_eq!(parsed.as_str(), text);
            assert_eq!(
                serde_json::to_string(&parsed).unwrap(),
                format!("\"{text}\"")
            );
        }

        let files_resp = WorkspaceGitDiffFilesResponse {
            workspace_id: "WS-1".into(),
            scope: GitRepoScope::Data,
            repo_id: Some("backend".into()),
            mount_path: Some("backend".into()),
            mode: GitDiffCompareMode::Unpushed,
            branch: Some("master".into()),
            head_sha: Some("abcdef1234567890".into()),
            base_ref: Some("origin/master".into()),
            base_sha: Some("1234567890abcdef".into()),
            target_label: "工作树 (含未提交)".into(),
            has_remote_ref: true,
            remote_ref: Some("origin/master".into()),
            has_parent_commit: true,
            total_files: 1,
            total_additions: 4,
            total_deletions: 2,
            truncated_files: false,
            unavailable_reason: None,
            files: vec![GitDiffFileSummary {
                path: "src/new.rs".into(),
                old_path: Some("src/old.rs".into()),
                status: GitDiffFileStatus::Renamed,
                porcelain_code: Some("R ".into()),
                staged: true,
                unstaged: false,
                is_binary: false,
                additions: 4,
                deletions: 2,
                repo_id: Some("backend".into()),
            }],
            repo_summaries: vec![],
        };
        let encoded = serde_json::to_value(&files_resp).unwrap();
        assert_eq!(encoded["mode"], "unpushed");
        assert_eq!(encoded["files"][0]["status"], "RENAMED");
        assert!(encoded.get("unavailable_reason").is_none());
        assert!(encoded.get("repo_summaries").is_none());
        let decoded: WorkspaceGitDiffFilesResponse = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.files.len(), 1);
        assert_eq!(decoded.files[0].old_path.as_deref(), Some("src/old.rs"));
        assert!(decoded.repo_summaries.is_empty());

        let mut files_with_summaries = files_resp;
        files_with_summaries.repo_summaries = vec![
            GitDiffRepoSummary {
                repo_id: "clean-a".into(),
                mount_path: Some("services/clean-a".into()),
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                has_changes: false,
                changed_files: 0,
                unavailable_reason: None,
            },
            GitDiffRepoSummary {
                repo_id: "dirty-b".into(),
                mount_path: Some("services/dirty-b".into()),
                sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                has_changes: true,
                changed_files: 3,
                unavailable_reason: None,
            },
        ];
        let enc_sum = serde_json::to_value(&files_with_summaries).unwrap();
        assert_eq!(enc_sum["repo_summaries"].as_array().unwrap().len(), 2);
        assert_eq!(enc_sum["repo_summaries"][1]["repo_id"], "dirty-b");
        assert_eq!(enc_sum["repo_summaries"][1]["has_changes"], true);
        assert_eq!(enc_sum["repo_summaries"][1]["changed_files"], 3);
        let dec_sum: WorkspaceGitDiffFilesResponse = serde_json::from_value(enc_sum).unwrap();
        assert_eq!(dec_sum.repo_summaries, files_with_summaries.repo_summaries);

        let file_resp = WorkspaceGitDiffFileResponse {
            workspace_id: "WS-1".into(),
            scope: GitRepoScope::Workspace,
            repo_id: None,
            mount_path: None,
            mode: GitDiffCompareMode::WorkingTree,
            path: "artifacts/a.md".into(),
            old_path: None,
            status: GitDiffFileStatus::Modified,
            porcelain_code: Some(" M".into()),
            base_ref: Some("HEAD".into()),
            base_sha: Some("abc".into()),
            head_sha: Some("abc".into()),
            is_binary: false,
            additions: 1,
            deletions: 1,
            truncated: false,
            patch_bytes: 20,
            patch: "@@ -1 +1 @@\n-old\n+new".into(),
            notice: None,
        };
        let fj = serde_json::to_value(&file_resp).unwrap();
        assert!(fj.get("repo_id").is_none());
        assert!(fj.get("mount_path").is_none());
        assert!(fj.get("notice").is_none());
        let f_dec: WorkspaceGitDiffFileResponse = serde_json::from_value(fj).unwrap();
        assert_eq!(f_dec.status, GitDiffFileStatus::Modified);
        assert_eq!(f_dec.patch_bytes, 20);
    }

    #[test]
    fn resolve_repo_op_archive_warning_requires_clean_synced_or_pushed() {
        let mk = |status: &str,
                  pushed: bool,
                  updated: bool,
                  dirty: u32,
                  ahead: u32,
                  behind: u32,
                  msg: Option<&str>| DataRepoOpResult {
            repo_id: "r1".into(),
            mount_path: "r1".into(),
            branch: "master".into(),
            head_commit_sha: "a".repeat(40),
            status: status.into(),
            updated,
            pushed_changes: pushed,
            dirty_count: dirty,
            ahead_count: ahead,
            behind_count: behind,
            message: msg.map(str::to_string),
        };
        assert_eq!(
            resolve_repo_op_archive_warning(Some("prev"), &mk("PUSHED", true, true, 0, 0, 0, None)),
            None
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("ALREADY_UP_TO_DATE", false, false, 0, 0, 0, None)
            ),
            None
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("ALREADY_UP_TO_DATE", false, false, 0, 1, 0, None)
            )
            .as_deref(),
            Some("prev")
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("ALREADY_UP_TO_DATE", false, false, 0, 0, 1, None)
            )
            .as_deref(),
            Some("prev")
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("FAST_FORWARDED", false, true, 0, 0, 0, None)
            ),
            None
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("FAST_FORWARDED", false, true, 1, 0, 0, None)
            )
            .as_deref(),
            Some("prev")
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("FAST_FORWARDED", false, true, 0, 1, 0, None)
            )
            .as_deref(),
            Some("prev")
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("NO_CHANGES", false, false, 0, 0, 0, None)
            ),
            None
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("NO_CHANGES", false, false, 0, 1, 0, None)
            )
            .as_deref(),
            Some("prev")
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("NO_CHANGES", false, false, 1, 0, 0, None)
            )
            .as_deref(),
            Some("prev")
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("SKIPPED_MANUAL_PUSH_ONLY", false, false, 0, 0, 0, None)
            )
            .as_deref(),
            Some("prev")
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("SKIPPED_READ_ONLY", false, false, 0, 0, 0, None)
            )
            .as_deref(),
            Some("prev")
        );
        assert_eq!(
            resolve_repo_op_archive_warning(
                Some("prev"),
                &mk("FAILED", false, false, 0, 1, 0, Some("rejected"))
            )
            .as_deref(),
            Some("rejected")
        );
        assert_eq!(
            resolve_repo_op_archive_warning(None, &mk("ERROR", false, false, 0, 0, 0, Some("   ")))
                .as_deref(),
            Some("data repo operation failed (ERROR)")
        );
    }
}
