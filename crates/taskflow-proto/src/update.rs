use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeMap;

/// Strips surrounding whitespace and at most one leading `v`/`V` prefix from a version string.
pub fn normalize_version_str(raw: &str) -> &str {
    let trimmed = raw.trim();
    trimmed.strip_prefix(['v', 'V']).unwrap_or(trimmed)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedSemver {
    major: u64,
    minor: u64,
    patch: u64,
    pre: Option<String>,
}

fn parse_core_ident(seg: &str) -> Option<u64> {
    if seg.is_empty()
        || !seg.bytes().all(|c| c.is_ascii_digit())
        || (seg.len() > 1 && seg.starts_with('0'))
    {
        return None;
    }
    seg.parse::<u64>().ok()
}

fn parse_semver_parts(raw: &str) -> Option<ParsedSemver> {
    let clean = normalize_version_str(raw);
    let without_build = clean.split('+').next().unwrap_or(clean);
    let (core, pre) = match without_build.split_once('-') {
        Some((c, p)) => {
            if p.is_empty() || p.split('.').any(|seg| seg.is_empty()) {
                return None;
            }
            (c, Some(p.to_string()))
        }
        None => (without_build, None),
    };
    let mut parts = core.split('.');
    let major = parse_core_ident(parts.next()?)?;
    let minor = parse_core_ident(parts.next()?)?;
    let patch = parse_core_ident(parts.next()?)?;
    if parts.next().is_some() {
        return None;
    }
    Some(ParsedSemver {
        major,
        minor,
        patch,
        pre,
    })
}

fn parse_numeric_ident(seg: &str) -> Option<u64> {
    if !seg.is_empty() && seg.bytes().all(|c| c.is_ascii_digit()) {
        seg.parse::<u64>().ok()
    } else {
        None
    }
}

fn compare_prerelease(a: &str, b: &str) -> Ordering {
    let a_parts: Vec<&str> = a.split('.').collect();
    let b_parts: Vec<&str> = b.split('.').collect();
    for (pa, pb) in a_parts.iter().zip(b_parts.iter()) {
        let ord = match (parse_numeric_ident(pa), parse_numeric_ident(pb)) {
            (Some(na), Some(nb)) => na.cmp(&nb),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => pa.cmp(pb),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a_parts.len().cmp(&b_parts.len())
}

/// Compares two version strings according to SemVer 2.0 (with `v`/`V` normalization and total order fallback).
pub fn compare_semver_str(a: &str, b: &str) -> Ordering {
    match (parse_semver_parts(a), parse_semver_parts(b)) {
        (Some(pa), Some(pb)) => {
            match (pa.major, pa.minor, pa.patch).cmp(&(pb.major, pb.minor, pb.patch)) {
                Ordering::Equal => match (&pa.pre, &pb.pre) {
                    (None, None) => Ordering::Equal,
                    (None, Some(_)) => Ordering::Greater,
                    (Some(_), None) => Ordering::Less,
                    (Some(x), Some(y)) => compare_prerelease(x, y),
                },
                other => other,
            }
        }
        (Some(_), None) => Ordering::Greater,
        (None, Some(_)) => Ordering::Less,
        (None, None) => a.trim().cmp(b.trim()),
    }
}

/// Returns `true` when `candidate` is strictly newer than `current` by SemVer 2.0 comparison.
pub fn is_newer_semver(current: &str, candidate: &str) -> bool {
    compare_semver_str(candidate, current) == Ordering::Greater
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum HostingMode {
    Systemd,
    WinService,
    #[default]
    Manual,
}

impl HostingMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Systemd => "systemd",
            Self::WinService => "win-service",
            Self::Manual => "manual",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "systemd" => Some(Self::Systemd),
            "win-service" | "win_service" | "windows-service" | "service" => Some(Self::WinService),
            "manual" => Some(Self::Manual),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UpdateRole {
    Control,
    Agent,
}

impl UpdateRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Control => "CONTROL",
            Self::Agent => "AGENT",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "CONTROL" => Some(Self::Control),
            "AGENT" => Some(Self::Agent),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UpdateJobStatus {
    #[default]
    Pending,
    Downloading,
    Verifying,
    Staging,
    Staged,
    Draining,
    Applying,
    Restarting,
    Succeeded,
    RolledBack,
    Failed,
    Cancelled,
}

impl UpdateJobStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Downloading => "DOWNLOADING",
            Self::Verifying => "VERIFYING",
            Self::Staging => "STAGING",
            Self::Staged => "STAGED",
            Self::Draining => "DRAINING",
            Self::Applying => "APPLYING",
            Self::Restarting => "RESTARTING",
            Self::Succeeded => "SUCCEEDED",
            Self::RolledBack => "ROLLED_BACK",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "PENDING" => Some(Self::Pending),
            "DOWNLOADING" => Some(Self::Downloading),
            "VERIFYING" => Some(Self::Verifying),
            "STAGING" => Some(Self::Staging),
            "STAGED" => Some(Self::Staged),
            "DRAINING" => Some(Self::Draining),
            "APPLYING" => Some(Self::Applying),
            "RESTARTING" => Some(Self::Restarting),
            "SUCCEEDED" => Some(Self::Succeeded),
            "ROLLED_BACK" => Some(Self::RolledBack),
            "FAILED" => Some(Self::Failed),
            "CANCELLED" | "CANCELED" => Some(Self::Cancelled),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::RolledBack | Self::Failed | Self::Cancelled
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RolloutStrategy {
    #[default]
    CanaryThenParallel,
    Parallel,
}

impl RolloutStrategy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CanaryThenParallel => "CANARY_THEN_PARALLEL",
            Self::Parallel => "PARALLEL",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "CANARY_THEN_PARALLEL" | "CANARY" => Some(Self::CanaryThenParallel),
            "PARALLEL" => Some(Self::Parallel),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UpdateRolloutStatus {
    #[default]
    Pending,
    Prefetching,
    Staging,
    Rolling,
    Succeeded,
    PartialFailed,
    Failed,
    Cancelled,
}

impl UpdateRolloutStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Prefetching => "PREFETCHING",
            Self::Staging => "STAGING",
            Self::Rolling => "ROLLING",
            Self::Succeeded => "SUCCEEDED",
            Self::PartialFailed => "PARTIAL_FAILED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "PENDING" => Some(Self::Pending),
            "PREFETCHING" => Some(Self::Prefetching),
            "STAGING" => Some(Self::Staging),
            "ROLLING" => Some(Self::Rolling),
            "SUCCEEDED" => Some(Self::Succeeded),
            "PARTIAL_FAILED" => Some(Self::PartialFailed),
            "FAILED" => Some(Self::Failed),
            "CANCELLED" | "CANCELED" => Some(Self::Cancelled),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::PartialFailed | Self::Failed | Self::Cancelled
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactEntry {
    pub filename: String,
    pub url: String,
    pub sha256: String,
    #[serde(default)]
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct PlatformArtifacts {
    #[serde(default)]
    pub control: Option<ArtifactEntry>,
    #[serde(default)]
    pub agent: Option<ArtifactEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct ReleaseManifest {
    #[serde(default)]
    pub schema_version: String,
    #[serde(default)]
    pub repo: String,
    pub tag: String,
    pub version: String,
    #[serde(default)]
    pub prerelease: bool,
    #[serde(default)]
    pub published_at: String,
    #[serde(default)]
    pub notes_url: String,
    #[serde(default)]
    pub notes_summary: String,
    #[serde(default)]
    pub min_compatible_control_version: String,
    #[serde(default)]
    pub artifacts: BTreeMap<String, PlatformArtifacts>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct StagedArtifactSummary {
    pub version: String,
    pub sha256: String,
    #[serde(default)]
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UpdateJobMode {
    #[default]
    Upgrade,
    Prestage,
}

impl UpdateJobMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Upgrade => "UPGRADE",
            Self::Prestage => "PRESTAGE",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "UPGRADE" => Some(Self::Upgrade),
            "PRESTAGE" | "PRE_STAGE" | "PRE_DOWNLOAD" => Some(Self::Prestage),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ArtifactDownloadSource {
    ExternalDownload,
    ControlCacheHit,
    InFlightCoalesced,
    AgentPrestaged,
}

impl ArtifactDownloadSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ExternalDownload => "EXTERNAL_DOWNLOAD",
            Self::ControlCacheHit => "CONTROL_CACHE_HIT",
            Self::InFlightCoalesced => "IN_FLIGHT_COALESCED",
            Self::AgentPrestaged => "AGENT_PRESTAGED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "EXTERNAL_DOWNLOAD" => Some(Self::ExternalDownload),
            "CONTROL_CACHE_HIT" => Some(Self::ControlCacheHit),
            "IN_FLIGHT_COALESCED" => Some(Self::InFlightCoalesced),
            "AGENT_PRESTAGED" => Some(Self::AgentPrestaged),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct ArtifactCacheStats {
    #[serde(default)]
    pub external_downloads: u64,
    #[serde(default)]
    pub cache_hits: u64,
    #[serde(default)]
    pub coalesced_waits: u64,
    #[serde(default)]
    pub cached_platforms: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateJob {
    pub job_id: String,
    pub role: UpdateRole,
    pub target_id: String,
    pub from_version: String,
    pub to_version: String,
    pub platform: String,
    pub hosting_mode: HostingMode,
    pub status: UpdateJobStatus,
    pub package_sha256: String,
    pub backup_path: Option<String>,
    pub restore_admin_status: Option<String>,
    pub error_detail: Option<String>,
    pub started_at: String,
    pub finished_at: Option<String>,
    #[serde(default)]
    pub rollout_id: Option<String>,
    #[serde(default)]
    pub progress_pct: Option<u8>,
    #[serde(default)]
    pub downloaded_bytes: Option<u64>,
    #[serde(default)]
    pub total_bytes: Option<u64>,
    #[serde(default)]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub job_mode: UpdateJobMode,
    #[serde(default)]
    pub artifact_source: Option<ArtifactDownloadSource>,
}

impl Default for UpdateJob {
    fn default() -> Self {
        Self {
            job_id: String::new(),
            role: UpdateRole::Agent,
            target_id: String::new(),
            from_version: String::new(),
            to_version: String::new(),
            platform: String::new(),
            hosting_mode: HostingMode::Manual,
            status: UpdateJobStatus::Pending,
            package_sha256: String::new(),
            backup_path: None,
            restore_admin_status: None,
            error_detail: None,
            started_at: String::new(),
            finished_at: None,
            rollout_id: None,
            progress_pct: None,
            downloaded_bytes: None,
            total_bytes: None,
            updated_at: None,
            job_mode: UpdateJobMode::Upgrade,
            artifact_source: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateRollout {
    pub rollout_id: String,
    pub target_version: String,
    #[serde(default)]
    pub strategy: RolloutStrategy,
    #[serde(default)]
    pub max_concurrency: u32,
    #[serde(default)]
    pub status: UpdateRolloutStatus,
    #[serde(default)]
    pub total_nodes: u32,
    #[serde(default)]
    pub succeeded_nodes: u32,
    #[serde(default)]
    pub failed_nodes: u32,
    #[serde(default)]
    pub skipped_nodes: u32,
    #[serde(default)]
    pub in_progress_nodes: u32,
    #[serde(default)]
    pub platform_summary: BTreeMap<String, u32>,
    #[serde(default)]
    pub skipped: Vec<SkippedNodeUpdate>,
    #[serde(default)]
    pub error_detail: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct UpdateCheckRequest {
    #[serde(default)]
    pub prerelease: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TriggerControlUpdateRequest {
    #[serde(default)]
    pub target_version: Option<String>,
    #[serde(default)]
    pub allow_prerelease: bool,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TriggerNodeUpdateRequest {
    #[serde(default)]
    pub target_version: Option<String>,
    #[serde(default)]
    pub allow_prerelease: Option<bool>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PrestageNodeUpdateRequest {
    #[serde(default)]
    pub target_version: Option<String>,
    #[serde(default)]
    pub allow_prerelease: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BatchPrestageNodesRequest {
    #[serde(default)]
    pub node_ids: Vec<String>,
    #[serde(default)]
    pub target_version: Option<String>,
    #[serde(default)]
    pub allow_prerelease: Option<bool>,
    #[serde(default)]
    pub max_concurrency: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchPrestageNodesResponse {
    pub triggered: Vec<UpdateJob>,
    #[serde(default)]
    pub already_staged: Vec<String>,
    #[serde(default)]
    pub skipped: Vec<SkippedNodeUpdate>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BatchNodeUpdateRequest {
    #[serde(default)]
    pub node_ids: Vec<String>,
    #[serde(default)]
    pub target_version: Option<String>,
    #[serde(default)]
    pub allow_prerelease: Option<bool>,
    #[serde(default)]
    pub strategy: Option<RolloutStrategy>,
    #[serde(default)]
    pub max_concurrency: Option<u32>,
    #[serde(default)]
    pub failed_from_rollout_id: Option<String>,
    #[serde(default)]
    pub retry_failed_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkippedNodeUpdate {
    pub node_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchNodeUpdateResponse {
    pub triggered: Vec<UpdateJob>,
    pub skipped: Vec<SkippedNodeUpdate>,
    #[serde(default)]
    pub rollout: Option<UpdateRollout>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelUpdateJobResponse {
    pub job: UpdateJob,
    #[serde(default)]
    pub restored_admin_status: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeUpdateOverview {
    pub node_id: String,
    pub name: String,
    pub platform: String,
    pub hosting_mode: String,
    pub current_version: String,
    pub update_available: bool,
    pub hosted_task_count: i64,
    #[serde(default)]
    pub busy_task_count: i64,
    pub admin_status: String,
    pub health_status: String,
    pub can_upgrade: bool,
    pub block_reason: Option<String>,
    pub active_job: Option<UpdateJob>,
    #[serde(default)]
    pub artifact_available: bool,
    #[serde(default)]
    pub artifact_size_bytes: Option<u64>,
    #[serde(default)]
    pub supports_upgrade_prestage: bool,
    #[serde(default)]
    pub last_terminal_job: Option<UpdateJob>,
    #[serde(default)]
    pub can_prestage: bool,
    #[serde(default)]
    pub prestage_block_reason: Option<String>,
    #[serde(default)]
    pub prestaged_version: Option<String>,
    #[serde(default)]
    pub prestaged_sha256: Option<String>,
    #[serde(default)]
    pub prestaged_for_target: bool,
    #[serde(default)]
    pub artifact_cached_on_control: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateStatusResponse {
    pub control_version: String,
    pub control_platform: String,
    pub control_hosting_mode: HostingMode,
    pub control_update_available: bool,
    pub control_active_migrations: i64,
    pub control_active_job: Option<UpdateJob>,
    pub github_repo: String,
    pub latest_release: Option<ReleaseManifest>,
    pub last_checked_at: Option<String>,
    pub nodes: Vec<NodeUpdateOverview>,
    pub recent_jobs: Vec<UpdateJob>,
    #[serde(default)]
    pub control_artifact_available: bool,
    #[serde(default)]
    pub control_block_reason: Option<String>,
    #[serde(default)]
    pub active_rollout: Option<UpdateRollout>,
    #[serde(default)]
    pub recent_rollouts: Vec<UpdateRollout>,
    #[serde(default = "default_true")]
    pub min_compatible_control_satisfied: bool,
    #[serde(default)]
    pub artifact_cache_stats: ArtifactCacheStats,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AgentUpgradeStageStatus {
    #[default]
    Idle,
    Downloading,
    Staged,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentUpgradeStageRequest {
    pub job_id: String,
    pub target_version: String,
    pub package_url: String,
    pub sha256: String,
    #[serde(default)]
    pub expected_size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentUpgradeStageResponse {
    pub accepted: bool,
    pub job_id: String,
    pub status: AgentUpgradeStageStatus,
    #[serde(default)]
    pub downloaded_bytes: u64,
    #[serde(default)]
    pub total_bytes: u64,
    #[serde(default)]
    pub already_staged: bool,
    #[serde(default)]
    pub already_running_target: bool,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentUpgradeRequest {
    pub job_id: String,
    pub target_version: String,
    pub package_url: String,
    pub sha256: String,
    #[serde(default)]
    pub expected_size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentUpgradeResponse {
    pub accepted: bool,
    pub job_id: String,
    pub hosting_mode: HostingMode,
    pub message: String,
    #[serde(default)]
    pub already_at_target: bool,
    #[serde(default)]
    pub reused_prestaged: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver_helpers_handle_tags_prereleases_and_fallback() {
        assert_eq!(normalize_version_str("  v0.2.0-rc.71 "), "0.2.0-rc.71");
        assert_eq!(normalize_version_str("vv1.0.0"), "v1.0.0");
        assert!(parse_semver_parts("vv1.0.0").is_none());
        assert!(parse_semver_parts("1.0.0-").is_none());
        assert!(parse_semver_parts("1.0.0-alpha.").is_none());
        assert!(parse_semver_parts("+1.0.0").is_none());
        assert!(parse_semver_parts("01.2.3").is_none());
        assert!(parse_semver_parts("v0.2.0-rc.71").is_some());
        assert!(is_newer_semver("v0.2.0-rc.9", "0.2.0-rc.10"));
        assert!(is_newer_semver("0.2.0-rc.71", "0.2.0"));
        assert!(!is_newer_semver("0.2.0-rc.71", "0.2.0-rc.71"));
        assert!(!is_newer_semver("0.2.0", "0.2.0-rc.71"));
        assert_eq!(
            compare_semver_str("v0.2.0-rc.10", "0.2.0-rc.9"),
            Ordering::Greater
        );
    }

    #[test]
    fn update_status_and_rollout_enums_roundtrip_and_compat_defaults() {
        for status in [
            UpdateJobStatus::Pending,
            UpdateJobStatus::Downloading,
            UpdateJobStatus::Verifying,
            UpdateJobStatus::Staging,
            UpdateJobStatus::Staged,
            UpdateJobStatus::Draining,
            UpdateJobStatus::Applying,
            UpdateJobStatus::Restarting,
            UpdateJobStatus::Succeeded,
            UpdateJobStatus::RolledBack,
            UpdateJobStatus::Failed,
            UpdateJobStatus::Cancelled,
        ] {
            assert_eq!(UpdateJobStatus::parse(status.as_str()), Some(status));
        }
        assert!(UpdateJobStatus::Cancelled.is_terminal());
        assert!(!UpdateJobStatus::Staging.is_terminal());
        assert!(!UpdateJobStatus::Staged.is_terminal());

        for rstat in [
            UpdateRolloutStatus::Pending,
            UpdateRolloutStatus::Prefetching,
            UpdateRolloutStatus::Staging,
            UpdateRolloutStatus::Rolling,
            UpdateRolloutStatus::Succeeded,
            UpdateRolloutStatus::PartialFailed,
            UpdateRolloutStatus::Failed,
            UpdateRolloutStatus::Cancelled,
        ] {
            assert_eq!(UpdateRolloutStatus::parse(rstat.as_str()), Some(rstat));
        }
        assert!(UpdateRolloutStatus::PartialFailed.is_terminal());
        assert!(!UpdateRolloutStatus::Staging.is_terminal());

        assert_eq!(
            RolloutStrategy::parse("canary_then_parallel"),
            Some(RolloutStrategy::CanaryThenParallel)
        );
        assert_eq!(
            RolloutStrategy::parse("PARALLEL"),
            Some(RolloutStrategy::Parallel)
        );

        let legacy_job_json = r#"{
            "job_id": "UPD-1",
            "role": "AGENT",
            "target_id": "node-1",
            "from_version": "0.1.0",
            "to_version": "0.2.0",
            "platform": "linux-x86_64",
            "hosting_mode": "manual",
            "status": "STAGING",
            "package_sha256": "abc",
            "backup_path": null,
            "restore_admin_status": "ONLINE",
            "error_detail": null,
            "started_at": "2026-12-16T00:00:00Z",
            "finished_at": null
        }"#;
        let parsed: UpdateJob = serde_json::from_str(legacy_job_json).unwrap();
        assert_eq!(parsed.status, UpdateJobStatus::Staging);
        assert_eq!(parsed.rollout_id, None);
        assert_eq!(parsed.progress_pct, None);

        let legacy_resp_json =
            r#"{"accepted":true,"job_id":"UPD-1","hosting_mode":"systemd","message":"ok"}"#;
        let resp: AgentUpgradeResponse = serde_json::from_str(legacy_resp_json).unwrap();
        assert!(!resp.already_at_target);
        assert!(!resp.reused_prestaged);
        assert_eq!(parsed.job_mode, UpdateJobMode::Upgrade);
        assert_eq!(parsed.artifact_source, None);

        for mode in [UpdateJobMode::Upgrade, UpdateJobMode::Prestage] {
            assert_eq!(UpdateJobMode::parse(mode.as_str()), Some(mode));
        }
        assert_eq!(
            UpdateJobMode::parse("PRE_DOWNLOAD"),
            Some(UpdateJobMode::Prestage)
        );
        for src in [
            ArtifactDownloadSource::ExternalDownload,
            ArtifactDownloadSource::ControlCacheHit,
            ArtifactDownloadSource::InFlightCoalesced,
            ArtifactDownloadSource::AgentPrestaged,
        ] {
            assert_eq!(ArtifactDownloadSource::parse(src.as_str()), Some(src));
        }

        let legacy_overview_json = r#"{
            "node_id": "n-1",
            "name": "N1",
            "platform": "linux-x86_64",
            "hosting_mode": "systemd",
            "current_version": "0.1.0",
            "update_available": true,
            "hosted_task_count": 1,
            "admin_status": "ONLINE",
            "health_status": "HEALTHY",
            "can_upgrade": false,
            "block_reason": "busy",
            "active_job": null
        }"#;
        let overview: NodeUpdateOverview = serde_json::from_str(legacy_overview_json).unwrap();
        assert!(!overview.can_prestage);
        assert!(!overview.prestaged_for_target);
        assert!(!overview.artifact_cached_on_control);
        assert_eq!(overview.prestage_block_reason, None);
        assert_eq!(overview.prestaged_version, None);
        assert_eq!(overview.prestaged_sha256, None);

        let legacy_host_json = r#"{"hostname":"h1"}"#;
        let host: crate::HostInfo = serde_json::from_str(legacy_host_json).unwrap();
        assert!(host.staged_artifacts.is_empty());

        let legacy_status_json = r#"{
            "control_version": "0.1.0",
            "control_platform": "linux-x86_64",
            "control_hosting_mode": "manual",
            "control_update_available": false,
            "control_active_migrations": 0,
            "control_active_job": null,
            "github_repo": "muidea/task-flow",
            "latest_release": null,
            "last_checked_at": null,
            "nodes": [],
            "recent_jobs": []
        }"#;
        let status: UpdateStatusResponse = serde_json::from_str(legacy_status_json).unwrap();
        assert_eq!(status.artifact_cache_stats, ArtifactCacheStats::default());
    }
}
