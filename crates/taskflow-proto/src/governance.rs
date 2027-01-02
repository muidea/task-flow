use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

pub const GOVERNANCE_MAX_CHARTER_RULES: usize = 6;
pub const GOVERNANCE_MAX_CHARTER_RULE_CHARS: usize = 120;
pub const GOVERNANCE_MAX_P0_INVARIANTS_PER_PROFILE: usize = 6;
pub const GOVERNANCE_MAX_COMPILED_P0_INVARIANTS: usize = 6;
pub const GOVERNANCE_MAX_P0_INVARIANT_CHARS: usize = 80;
pub const GOVERNANCE_T0_P0_HARD_MAX_CHARS: usize = 760;
pub const GOVERNANCE_MAX_COVERS_RULE_TAGS: usize = 8;
pub const GOVERNANCE_MAX_RULE_TAG_CHARS: usize = 48;
pub const GOVERNANCE_POLICY_INDEX_FILENAME: &str = "_effective_policy_index.json";
pub const GOVERNANCE_MAX_PREFLIGHT_ITEMS: usize = 10;
pub const GOVERNANCE_MAX_PREFLIGHT_ITEM_CHARS: usize = 180;
pub const GOVERNANCE_MAX_GUARD_RULES: usize = 12;
pub const GOVERNANCE_MAX_GUARD_REQUIRED_TOOLS: usize = 16;
pub const GOVERNANCE_MAX_REQUIRED_TOOL_CHARS: usize = 128;
pub const GOVERNANCE_MAX_REPO_MARKER_FILES: usize = 8;
pub const GOVERNANCE_MAX_REPO_MARKER_CHARS: usize = 128;
pub const GOVERNANCE_MAX_REPO_SELECTOR_ITEMS: usize = 16;
pub const GOVERNANCE_MAX_GUARD_OVERRIDES: usize = 8;
pub const GOVERNANCE_MAX_EXTRA_GUARD_RULES: usize = 8;
pub const GOVERNANCE_MAX_GUARD_NAME_CHARS: usize = 80;
pub const GOVERNANCE_MAX_GUARD_COMMAND_CHARS: usize = 512;
pub const GOVERNANCE_MAX_PLAYBOOK_BYTES: usize = 16 * 1024;
pub const GOVERNANCE_MIN_TIMEOUT_SECS: u64 = 10;
pub const GOVERNANCE_MAX_TIMEOUT_SECS: u64 = 600;
pub const GUARD_TOTAL_TURN_BUDGET_SECS: u64 = 300;
pub const GUARD_EXTRA_BUDGET_PER_REPO_SECS: u64 = 90;
pub const GUARD_TOTAL_TURN_BUDGET_MAX_SECS: u64 = 600;
/// Synchronous manual `run-guards` RPC/HTTP timeout (max budget + 30s grace).
pub const GUARD_MANUAL_RUN_RPC_TIMEOUT_SECS: u64 = GUARD_TOTAL_TURN_BUDGET_MAX_SECS + 30;
pub const GOVERNANCE_MAX_FIX_ROUNDS_LIMIT: u8 = 3;
pub const GOVERNANCE_MAX_REVIEW_FIX_ROUNDS_LIMIT: u8 = 20;
pub const GOVERNANCE_MAX_TOTAL_AUTO_ROUNDS_LIMIT: u8 = 30;
pub const GOVERNANCE_DEFAULT_REVIEW_FIX_ROUNDS: u8 = 0;
pub const GOVERNANCE_DEFAULT_TOTAL_AUTO_ROUNDS: u8 = 0;
pub const GOVERNANCE_MIN_DIFF_LINES_THRESHOLD: u32 = 10;
pub const GOVERNANCE_DEFAULT_DIFF_LINES_THRESHOLD: u32 = 120;
pub const GOVERNANCE_MIN_DIFF_FILES_THRESHOLD: u32 = 1;
pub const GOVERNANCE_DEFAULT_DIFF_FILES_THRESHOLD: u32 = 4;
pub const GOVERNANCE_MAX_SENSITIVE_PATH_GLOBS: usize = 32;
pub const GOVERNANCE_MAX_SENSITIVE_PATH_GLOB_CHARS: usize = 256;
pub const GOVERNANCE_MAX_REVIEW_MODEL_CHARS: usize = 128;
pub const GOVERNANCE_T0_ANCHOR_MAX_CHARS: usize = 520;
pub const GOVERNANCE_DEFAULT_ANCHOR_BUDGET: usize = 1600;
pub const GOVERNANCE_EXPANDED_ANCHOR_BUDGET: usize = 1920;

fn default_true() -> bool {
    true
}

fn default_owner_group() -> String {
    "default".to_string()
}

fn default_blocking_severities() -> Vec<String> {
    vec!["P0".to_string(), "P1".to_string()]
}

fn default_max_fix_rounds() -> u8 {
    1
}

fn default_max_review_fix_rounds() -> u8 {
    GOVERNANCE_DEFAULT_REVIEW_FIX_ROUNDS
}

fn default_max_total_auto_rounds() -> u8 {
    GOVERNANCE_DEFAULT_TOTAL_AUTO_ROUNDS
}

pub const GOVERNANCE_DEFAULT_REVIEW_CYCLE_SOFT_TIMEOUT_SECS: u64 = 1800;
pub const GOVERNANCE_MAX_REVIEW_CYCLE_SOFT_TIMEOUT_SECS: u64 = 14_400;

fn default_review_cycle_soft_timeout_secs() -> u64 {
    GOVERNANCE_DEFAULT_REVIEW_CYCLE_SOFT_TIMEOUT_SECS
}

fn merge_optional_round_cap(current: u8, incoming: u8, limit: u8) -> u8 {
    let capped = incoming.min(limit);
    match (current, capped) {
        (0, other) | (other, 0) => other,
        (a, b) => a.min(b),
    }
}

fn default_diff_lines_threshold() -> u32 {
    GOVERNANCE_DEFAULT_DIFF_LINES_THRESHOLD
}

fn default_diff_files_threshold() -> u32 {
    GOVERNANCE_DEFAULT_DIFF_FILES_THRESHOLD
}

pub fn default_sensitive_path_globs() -> Vec<String> {
    vec![
        "**/migrations/**".to_string(),
        "Cargo.toml".to_string(),
        "Cargo.lock".to_string(),
        "**/go.mod".to_string(),
        "**/go.sum".to_string(),
        "**/package.json".to_string(),
        "**/.github/workflows/**".to_string(),
        "scripts/**".to_string(),
        "**/auth*".to_string(),
        "**/crypto*".to_string(),
        "**/secret*".to_string(),
        "**/redact*".to_string(),
    ]
}

fn default_guard_cwd() -> GuardCwdScope {
    GuardCwdScope::DataRepo
}

fn default_required() -> GuardEnforcementMode {
    GuardEnforcementMode::Required
}

fn default_guard_timeout() -> u64 {
    120
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GovernanceProfileCategory {
    Core,
    Stack,
    Domain,
    Custom,
}

impl GovernanceProfileCategory {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Core => "CORE",
            Self::Stack => "STACK",
            Self::Domain => "DOMAIN",
            Self::Custom => "CUSTOM",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CORE" => Some(Self::Core),
            "STACK" => Some(Self::Stack),
            "DOMAIN" => Some(Self::Domain),
            "CUSTOM" => Some(Self::Custom),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GuardEnforcementMode {
    Required,
    Advisory,
}

impl GuardEnforcementMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Required => "REQUIRED",
            Self::Advisory => "ADVISORY",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "REQUIRED" => Some(Self::Required),
            "ADVISORY" => Some(Self::Advisory),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GuardCwdScope {
    DataRoot,
    DataRepo,
    Workspace,
}

impl GuardCwdScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::DataRoot => "DATA_ROOT",
            Self::DataRepo => "DATA_REPO",
            Self::Workspace => "WORKSPACE",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        let norm = raw.trim().to_ascii_uppercase().replace(['-', ' '], "_");
        match norm.as_str() {
            "DATA_ROOT" | "DATAROOT" => Some(Self::DataRoot),
            "DATA_REPO" | "DATAREPO" => Some(Self::DataRepo),
            "WORKSPACE" | "WORKSPACE_ROOT" | "WORKSPACEROOT" => Some(Self::Workspace),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GovernanceVersionMode {
    #[default]
    FollowLatest,
    PinnedRevision,
}

impl GovernanceVersionMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::FollowLatest => "FOLLOW_LATEST",
            Self::PinnedRevision => "PINNED_REVISION",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        let norm = raw.trim().to_ascii_uppercase().replace(['-', ' '], "_");
        match norm.as_str() {
            "FOLLOW_LATEST" | "FOLLOWLATEST" => Some(Self::FollowLatest),
            "PINNED_REVISION" | "PINNEDREVISION" => Some(Self::PinnedRevision),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GuardRunStatus {
    Passed,
    Failed,
    TimedOut,
    SkippedNoMatch,
    SkippedUnsupportedPlatform,
    Error,
}

impl GuardRunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Passed => "PASSED",
            Self::Failed => "FAILED",
            Self::TimedOut => "TIMED_OUT",
            Self::SkippedNoMatch => "SKIPPED_NO_MATCH",
            Self::SkippedUnsupportedPlatform => "SKIPPED_UNSUPPORTED_PLATFORM",
            Self::Error => "ERROR",
        }
    }

    pub fn is_failure(&self) -> bool {
        matches!(self, Self::Failed | Self::TimedOut | Self::Error)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GuardSkipReason {
    MarkerMismatch,
    NoChangedFiles,
    NoAffectedTarget,
    ReadOnlyRepo,
    DataStoreUnavailable,
    Other,
}

impl GuardSkipReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::MarkerMismatch => "MARKER_MISMATCH",
            Self::NoChangedFiles => "NO_CHANGED_FILES",
            Self::NoAffectedTarget => "NO_AFFECTED_TARGET",
            Self::ReadOnlyRepo => "READ_ONLY_REPO",
            Self::DataStoreUnavailable => "DATA_STORE_UNAVAILABLE",
            Self::Other => "OTHER",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "MARKER_MISMATCH" => Some(Self::MarkerMismatch),
            "NO_CHANGED_FILES" => Some(Self::NoChangedFiles),
            "NO_AFFECTED_TARGET" => Some(Self::NoAffectedTarget),
            "READ_ONLY_REPO" => Some(Self::ReadOnlyRepo),
            "DATA_STORE_UNAVAILABLE" => Some(Self::DataStoreUnavailable),
            "OTHER" => Some(Self::Other),
            _ => None,
        }
    }

    pub fn is_marker_mismatch(self) -> bool {
        matches!(self, Self::MarkerMismatch)
    }

    pub fn is_normal_no_change_skip(self) -> bool {
        matches!(self, Self::NoChangedFiles | Self::NoAffectedTarget)
    }

    pub fn infer_from_output_tail(tail: &str) -> Option<Self> {
        let low = tail.trim().to_ascii_lowercase();
        if low.is_empty() {
            return None;
        }
        if low.contains("does not match repo_marker_files")
            || low.contains("matched repo_selector/repo_marker_files")
        {
            Some(Self::MarkerMismatch)
        } else if low.contains("no lib target affected") {
            Some(Self::NoAffectedTarget)
        } else if low.contains("matched file_globs") {
            Some(Self::NoChangedFiles)
        } else if low.contains("read_only_pull") {
            Some(Self::ReadOnlyRepo)
        } else if low.contains("no data_dir configured")
            || low.contains("data_dir does not exist")
            || low.contains("process_data_store is disabled")
        {
            Some(Self::DataStoreUnavailable)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AutoReviewMode {
    #[default]
    Off,
    OnRisky,
    Adaptive,
}

impl AutoReviewMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::OnRisky => "ON_RISKY",
            Self::Adaptive => "ADAPTIVE",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        let norm = raw.trim().to_ascii_uppercase().replace(['-', ' '], "_");
        match norm.as_str() {
            "OFF" => Some(Self::Off),
            "ON_RISKY" | "ONRISKY" => Some(Self::OnRisky),
            "ADAPTIVE" => Some(Self::Adaptive),
            _ => None,
        }
    }

    pub fn strictness_rank(self) -> u8 {
        match self {
            Self::Off => 0,
            Self::OnRisky => 1,
            Self::Adaptive => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AutoRemediateMode {
    Off,
    #[default]
    BlockingOnly,
    AllFindings,
}

impl AutoRemediateMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::BlockingOnly => "BLOCKING_ONLY",
            Self::AllFindings => "ALL_FINDINGS",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        let norm = raw.trim().to_ascii_uppercase().replace(['-', ' '], "_");
        match norm.as_str() {
            "OFF" => Some(Self::Off),
            "BLOCKING_ONLY" | "BLOCKINGONLY" => Some(Self::BlockingOnly),
            "ALL_FINDINGS" | "ALLFINDINGS" => Some(Self::AllFindings),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceAutoReviewOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_review_mode: Option<AutoReviewMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_remediate_mode: Option<AutoRemediateMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_llm_endpoint_resource_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_thought_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_tier1_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_tier1_thought_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_reverify_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_reverify_thought_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_review_fix_rounds: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_total_auto_rounds: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_lines_threshold: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_files_threshold: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_cycle_soft_timeout_secs: Option<u64>,
}

impl WorkspaceAutoReviewOverride {
    pub fn normalized(&self) -> Self {
        Self {
            auto_review_mode: self.auto_review_mode,
            auto_remediate_mode: self.auto_remediate_mode,
            review_agent_profile: self
                .review_agent_profile
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            review_llm_endpoint_resource_id: self
                .review_llm_endpoint_resource_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            review_model: self
                .review_model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            review_thought_level: self
                .review_thought_level
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            review_tier1_model: self
                .review_tier1_model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            review_tier1_thought_level: self
                .review_tier1_thought_level
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            review_reverify_model: self
                .review_reverify_model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            review_reverify_thought_level: self
                .review_reverify_thought_level
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            max_review_fix_rounds: self.max_review_fix_rounds,
            max_total_auto_rounds: self.max_total_auto_rounds,
            diff_lines_threshold: self.diff_lines_threshold,
            diff_files_threshold: self.diff_files_threshold,
            review_cycle_soft_timeout_secs: self.review_cycle_soft_timeout_secs,
        }
    }

    pub fn is_empty(&self) -> bool {
        let norm = self.normalized();
        norm.auto_review_mode.is_none()
            && norm.auto_remediate_mode.is_none()
            && norm.review_agent_profile.is_none()
            && norm.review_llm_endpoint_resource_id.is_none()
            && norm.review_model.is_none()
            && norm.review_thought_level.is_none()
            && norm.review_tier1_model.is_none()
            && norm.review_tier1_thought_level.is_none()
            && norm.review_reverify_model.is_none()
            && norm.review_reverify_thought_level.is_none()
            && norm.max_review_fix_rounds.is_none()
            && norm.max_total_auto_rounds.is_none()
            && norm.diff_lines_threshold.is_none()
            && norm.diff_files_threshold.is_none()
            && norm.review_cycle_soft_timeout_secs.is_none()
    }

    pub fn validate(&self) -> Result<(), String> {
        if let Some(ref profile) = self.review_agent_profile {
            validate_review_profile_or_endpoint_id(
                "auto_review_override.review_agent_profile",
                profile,
                64,
            )?;
        }
        if let Some(ref ep_id) = self.review_llm_endpoint_resource_id {
            validate_review_profile_or_endpoint_id(
                "auto_review_override.review_llm_endpoint_resource_id",
                ep_id,
                128,
            )?;
        }
        if let Some(ref model) = self.review_model {
            if has_control_or_newline(model) {
                return Err(
                    "auto_review_override.review_model cannot contain control characters"
                        .to_string(),
                );
            }
            if model.trim().chars().count() > GOVERNANCE_MAX_REVIEW_MODEL_CHARS {
                return Err(format!(
                    "auto_review_override.review_model exceeds {} chars",
                    GOVERNANCE_MAX_REVIEW_MODEL_CHARS
                ));
            }
        }
        if let Some(ref thought) = self.review_thought_level {
            if has_control_or_newline(thought) {
                return Err(
                    "auto_review_override.review_thought_level cannot contain control characters"
                        .to_string(),
                );
            }
            if thought.trim().chars().count() > GOVERNANCE_MAX_REVIEW_MODEL_CHARS {
                return Err(format!(
                    "auto_review_override.review_thought_level exceeds {} chars",
                    GOVERNANCE_MAX_REVIEW_MODEL_CHARS
                ));
            }
        }
        for (field, val) in [
            (
                "auto_review_override.review_tier1_model",
                self.review_tier1_model.as_deref(),
            ),
            (
                "auto_review_override.review_tier1_thought_level",
                self.review_tier1_thought_level.as_deref(),
            ),
            (
                "auto_review_override.review_reverify_model",
                self.review_reverify_model.as_deref(),
            ),
            (
                "auto_review_override.review_reverify_thought_level",
                self.review_reverify_thought_level.as_deref(),
            ),
        ] {
            if let Some(v) = val {
                if has_control_or_newline(v) {
                    return Err(format!("{field} cannot contain control characters"));
                }
                if v.trim().chars().count() > GOVERNANCE_MAX_REVIEW_MODEL_CHARS {
                    return Err(format!(
                        "{field} exceeds {} chars",
                        GOVERNANCE_MAX_REVIEW_MODEL_CHARS
                    ));
                }
            }
        }
        if let Some(r) = self.max_review_fix_rounds
            && r > GOVERNANCE_MAX_REVIEW_FIX_ROUNDS_LIMIT
        {
            return Err(format!(
                "auto_review_override.max_review_fix_rounds {} exceeds limit of {}",
                r, GOVERNANCE_MAX_REVIEW_FIX_ROUNDS_LIMIT
            ));
        }
        if let Some(t) = self.max_total_auto_rounds
            && t > GOVERNANCE_MAX_TOTAL_AUTO_ROUNDS_LIMIT
        {
            return Err(format!(
                "auto_review_override.max_total_auto_rounds {} exceeds limit of {}",
                t, GOVERNANCE_MAX_TOTAL_AUTO_ROUNDS_LIMIT
            ));
        }
        if let Some(lines) = self.diff_lines_threshold
            && lines < GOVERNANCE_MIN_DIFF_LINES_THRESHOLD
        {
            return Err(format!(
                "auto_review_override.diff_lines_threshold {} must be >= {}",
                lines, GOVERNANCE_MIN_DIFF_LINES_THRESHOLD
            ));
        }
        if let Some(files) = self.diff_files_threshold
            && files < GOVERNANCE_MIN_DIFF_FILES_THRESHOLD
        {
            return Err(format!(
                "auto_review_override.diff_files_threshold {} must be >= {}",
                files, GOVERNANCE_MIN_DIFF_FILES_THRESHOLD
            ));
        }
        if let Some(secs) = self.review_cycle_soft_timeout_secs
            && secs > GOVERNANCE_MAX_REVIEW_CYCLE_SOFT_TIMEOUT_SECS
        {
            return Err(format!(
                "auto_review_override.review_cycle_soft_timeout_secs {} exceeds limit of {}",
                secs, GOVERNANCE_MAX_REVIEW_CYCLE_SOFT_TIMEOUT_SECS
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceReviewPolicy {
    #[serde(default = "default_blocking_severities")]
    pub blocking_severities: Vec<String>,
    #[serde(default = "default_true")]
    pub p2_as_info: bool,
    #[serde(default = "default_true")]
    pub allow_lgtm: bool,
    #[serde(default = "default_max_fix_rounds")]
    pub max_fix_rounds: u8,
    #[serde(default = "default_true")]
    pub recheck_scope_freeze: bool,
    #[serde(default)]
    pub auto_review_mode: AutoReviewMode,
    #[serde(default)]
    pub auto_remediate_mode: AutoRemediateMode,
    #[serde(default = "default_max_review_fix_rounds")]
    pub max_review_fix_rounds: u8,
    #[serde(default = "default_max_total_auto_rounds")]
    pub max_total_auto_rounds: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_agent_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_llm_endpoint_resource_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_thought_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_tier1_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_tier1_thought_level: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_reverify_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_reverify_thought_level: Option<String>,
    #[serde(default = "default_diff_lines_threshold")]
    pub diff_lines_threshold: u32,
    #[serde(default = "default_diff_files_threshold")]
    pub diff_files_threshold: u32,
    #[serde(default = "default_sensitive_path_globs")]
    pub sensitive_path_globs: Vec<String>,
    #[serde(default = "default_review_cycle_soft_timeout_secs")]
    pub review_cycle_soft_timeout_secs: u64,
}

impl Default for GovernanceReviewPolicy {
    fn default() -> Self {
        Self {
            blocking_severities: default_blocking_severities(),
            p2_as_info: true,
            allow_lgtm: true,
            max_fix_rounds: default_max_fix_rounds(),
            recheck_scope_freeze: true,
            auto_review_mode: AutoReviewMode::Off,
            auto_remediate_mode: AutoRemediateMode::BlockingOnly,
            max_review_fix_rounds: default_max_review_fix_rounds(),
            max_total_auto_rounds: default_max_total_auto_rounds(),
            review_agent_profile: None,
            review_llm_endpoint_resource_id: None,
            review_model: None,
            review_thought_level: None,
            review_tier1_model: None,
            review_tier1_thought_level: None,
            review_reverify_model: None,
            review_reverify_thought_level: None,
            diff_lines_threshold: default_diff_lines_threshold(),
            diff_files_threshold: default_diff_files_threshold(),
            sensitive_path_globs: default_sensitive_path_globs(),
            review_cycle_soft_timeout_secs: default_review_cycle_soft_timeout_secs(),
        }
    }
}

impl GovernanceReviewPolicy {
    pub fn apply_workspace_auto_review_override(
        &self,
        ov: Option<&WorkspaceAutoReviewOverride>,
    ) -> Self {
        let mut out = self.clone();
        let Some(ov) = ov else {
            return out;
        };
        let norm = ov.normalized();
        if let Some(m) = norm.auto_review_mode {
            out.auto_review_mode = m;
        }
        if let Some(rm) = norm.auto_remediate_mode {
            out.auto_remediate_mode = rm;
        }
        let prev_profile = self
            .review_agent_profile
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let profile_changed = norm
            .review_agent_profile
            .as_deref()
            .is_some_and(|next| prev_profile.is_none_or(|prev| !prev.eq_ignore_ascii_case(next)));
        if let Some(profile) = norm.review_agent_profile {
            out.review_agent_profile = Some(profile);
        }
        if let Some(ep_id) = norm.review_llm_endpoint_resource_id {
            out.review_llm_endpoint_resource_id = Some(ep_id);
        }
        if let Some(model) = norm.review_model {
            out.review_model = Some(model);
            // Keep review_model and review_thought_level paired: switching model clears inherited thought_level unless explicitly overridden too.
            out.review_thought_level = norm.review_thought_level;
        } else if profile_changed {
            // Switching review engine without an explicit model clears inherited model/thought_level so incompatible IDs never leak across engines.
            out.review_model = None;
            out.review_thought_level = norm.review_thought_level;
        } else if let Some(thought) = norm.review_thought_level {
            out.review_thought_level = Some(thought);
        }
        if let Some(t1_model) = norm.review_tier1_model {
            out.review_tier1_model = Some(t1_model);
            out.review_tier1_thought_level = norm.review_tier1_thought_level;
        } else if profile_changed {
            out.review_tier1_model = None;
            out.review_tier1_thought_level = norm.review_tier1_thought_level;
        } else if let Some(t1_thought) = norm.review_tier1_thought_level {
            out.review_tier1_thought_level = Some(t1_thought);
        }
        if let Some(rev_model) = norm.review_reverify_model {
            out.review_reverify_model = Some(rev_model);
            out.review_reverify_thought_level = norm.review_reverify_thought_level;
        } else if profile_changed {
            out.review_reverify_model = None;
            out.review_reverify_thought_level = norm.review_reverify_thought_level;
        } else if let Some(rev_thought) = norm.review_reverify_thought_level {
            out.review_reverify_thought_level = Some(rev_thought);
        }
        if let Some(r) = norm.max_review_fix_rounds {
            out.max_review_fix_rounds = r.min(GOVERNANCE_MAX_REVIEW_FIX_ROUNDS_LIMIT);
        }
        if let Some(t) = norm.max_total_auto_rounds {
            out.max_total_auto_rounds = t.min(GOVERNANCE_MAX_TOTAL_AUTO_ROUNDS_LIMIT);
        }
        if let Some(lines) = norm.diff_lines_threshold {
            out.diff_lines_threshold = lines.max(GOVERNANCE_MIN_DIFF_LINES_THRESHOLD);
        }
        if let Some(files) = norm.diff_files_threshold {
            out.diff_files_threshold = files.max(GOVERNANCE_MIN_DIFF_FILES_THRESHOLD);
        }
        if let Some(secs) = norm.review_cycle_soft_timeout_secs {
            out.review_cycle_soft_timeout_secs =
                secs.min(GOVERNANCE_MAX_REVIEW_CYCLE_SOFT_TIMEOUT_SECS);
        }
        out
    }
}

/// Normalizes Windows path separators before stripping leading `./` and `/` prefixes
/// while preserving dotfiles such as `.env` or `.github/workflows`.
pub fn normalize_glob_or_rel_path(raw: &str) -> String {
    let slash = raw.trim().replace('\\', "/");
    let mut s = slash.as_str();
    while let Some(rest) = s.strip_prefix("./") {
        s = rest;
    }
    s.trim_start_matches('/').to_string()
}

/// Builds a combined `globset::GlobSet` from configured sensitive-path globs,
/// skipping empty, over-long (`> 256` chars), or malformed entries defensively.
pub fn build_sensitive_path_globset(globs: &[String]) -> Option<globset::GlobSet> {
    let mut builder = globset::GlobSetBuilder::new();
    let mut added = 0usize;
    for pattern in globs {
        let pat = normalize_glob_or_rel_path(pattern);
        if pat.is_empty() || pat.chars().count() > GOVERNANCE_MAX_SENSITIVE_PATH_GLOB_CHARS {
            continue;
        }
        if let Ok(g) = globset::Glob::new(&pat) {
            builder.add(g);
            added += 1;
        }
    }
    if added == 0 {
        return None;
    }
    builder.build().ok()
}

/// Returns true if `rel_path` matches any configured sensitive-path glob.
pub fn matches_sensitive_path_globs(globs: &[String], rel_path: &str) -> bool {
    let clean = normalize_glob_or_rel_path(rel_path);
    if clean.is_empty() {
        return false;
    }
    let Some(set) = build_sensitive_path_globset(globs) else {
        return false;
    };
    set.is_match(&clean)
}

/// Compiles `globs` into one `GlobSet` and collects all matching normalized paths.
pub fn collect_matching_sensitive_paths(globs: &[String], rel_paths: &[String]) -> Vec<String> {
    let Some(set) = build_sensitive_path_globset(globs) else {
        return Vec::new();
    };
    rel_paths
        .iter()
        .filter_map(|p| {
            let clean = normalize_glob_or_rel_path(p);
            (!clean.is_empty() && set.is_match(&clean)).then_some(clean)
        })
        .collect()
}

/// Compiles `globs` once and returns true if any path in `rel_paths` matches.
pub fn any_sensitive_path_matches(globs: &[String], rel_paths: &[String]) -> bool {
    let Some(set) = build_sensitive_path_globset(globs) else {
        return false;
    };
    rel_paths.iter().any(|p| {
        let clean = normalize_glob_or_rel_path(p);
        !clean.is_empty() && set.is_match(&clean)
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceGuardRule {
    pub rule_id: String,
    pub name: String,
    #[serde(default)]
    pub file_globs: Vec<String>,
    #[serde(default = "default_guard_cwd")]
    pub cwd_scope: GuardCwdScope,
    #[serde(default)]
    pub repo_selector: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repo_marker_files: Vec<String>,
    pub command: String,
    #[serde(default = "default_required")]
    pub enforcement: GuardEnforcementMode,
    #[serde(default = "default_true")]
    pub auto_run: bool,
    #[serde(default = "default_guard_timeout")]
    pub timeout_secs: u64,
    #[serde(default)]
    pub platforms: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub covers_rule_tags: Vec<String>,
}

/// Optional declarative auto-attach criteria for governance profiles and shared knowledge packs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AutoAttachRules {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub owner_groups: Vec<String>,
    #[serde(default)]
    pub stack_markers: Vec<String>,
    #[serde(default)]
    pub repo_url_globs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_enforcement: Option<GuardEnforcementMode>,
}

pub fn validate_auto_attach_rules(rules: &AutoAttachRules) -> Result<(), String> {
    if rules.owner_groups.len() > 32 {
        return Err("auto_attach_rules.owner_groups exceeds limit of 32".to_string());
    }
    for g in &rules.owner_groups {
        if has_control_or_newline(g) || g.trim().is_empty() || g.trim().chars().count() > 64 {
            return Err("auto_attach_rules.owner_groups contains invalid entry".to_string());
        }
    }
    if rules.stack_markers.len() > 32 {
        return Err("auto_attach_rules.stack_markers exceeds limit of 32".to_string());
    }
    for m in &rules.stack_markers {
        if has_control_or_newline(m) || m.trim().is_empty() || m.trim().chars().count() > 128 {
            return Err("auto_attach_rules.stack_markers contains invalid entry".to_string());
        }
    }
    if rules.repo_url_globs.len() > 32 {
        return Err("auto_attach_rules.repo_url_globs exceeds limit of 32".to_string());
    }
    for pat in &rules.repo_url_globs {
        let p = pat.trim();
        if has_control_or_newline(pat) || p.is_empty() || p.chars().count() > 256 {
            return Err("auto_attach_rules.repo_url_globs contains invalid entry".to_string());
        }
        globset::Glob::new(p)
            .map_err(|err| format!("auto_attach_rules.repo_url_globs invalid glob '{p}': {err}"))?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SubsumedGovernanceRule {
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub source_kind: String,
    #[serde(default)]
    pub subsumed_by_rule_id: String,
    #[serde(default)]
    pub matched_tag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct EffectivePolicyIndexSection {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub start_line: u32,
    #[serde(default)]
    pub end_line: u32,
}

/// Machine-readable deterministic index materialized alongside `_effective_playbook.md`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct EffectivePolicyIndex {
    #[serde(default)]
    pub schema_version: String,
    #[serde(default)]
    pub workspace_id: String,
    #[serde(default)]
    pub policy_revision: i64,
    #[serde(default)]
    pub compiled_hash: String,
    #[serde(default)]
    pub p0_invariants: Vec<String>,
    #[serde(default)]
    pub active_charter_rules: Vec<String>,
    #[serde(default)]
    pub active_preflight_checklist: Vec<String>,
    #[serde(default)]
    pub guard_subsumed: Vec<SubsumedGovernanceRule>,
    #[serde(default)]
    pub guard_rule_ids: Vec<String>,
    #[serde(default)]
    pub sections: Vec<EffectivePolicyIndexSection>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct GovernanceProfileSpec {
    #[serde(default)]
    pub p0_invariants: Vec<String>,
    #[serde(default)]
    pub charter_rules: Vec<String>,
    #[serde(default)]
    pub preflight_checklist: Vec<String>,
    #[serde(default)]
    pub review_policy: GovernanceReviewPolicy,
    #[serde(default)]
    pub guard_rules: Vec<GovernanceGuardRule>,
    #[serde(default)]
    pub playbook_markdown: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceProfile {
    pub profile_id: String,
    pub slug: String,
    pub name: String,
    pub category: GovernanceProfileCategory,
    #[serde(default = "default_owner_group")]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    pub is_builtin: bool,
    pub enabled: bool,
    pub revision: i64,
    pub spec: GovernanceProfileSpec,
    #[serde(default)]
    pub bound_workspace_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_attach_rules: Option<AutoAttachRules>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceProfileRevision {
    pub profile_id: String,
    pub revision: i64,
    pub spec: GovernanceProfileSpec,
    #[serde(default)]
    pub change_note: String,
    #[serde(default)]
    pub source_ws_id: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceGuardRuleOverride {
    pub rule_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_selector: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_globs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_marker_files: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforcement: Option<GuardEnforcementMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_run: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceGovernanceBinding {
    pub binding_id: String,
    pub workspace_id: String,
    pub profile_id: String,
    #[serde(default)]
    pub version_mode: GovernanceVersionMode,
    #[serde(default)]
    pub pinned_revision: Option<i64>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub disabled_guard_rule_ids: Vec<String>,
    #[serde(default)]
    pub extra_charter_rules: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub guard_overrides: Vec<WorkspaceGuardRuleOverride>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_guard_rules: Vec<GovernanceGuardRule>,
    #[serde(default)]
    pub sort_order: i32,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceGovernanceBindingInput {
    pub profile_id: String,
    #[serde(default)]
    pub version_mode: GovernanceVersionMode,
    #[serde(default)]
    pub pinned_revision: Option<i64>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub disabled_guard_rule_ids: Vec<String>,
    #[serde(default)]
    pub extra_charter_rules: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub guard_overrides: Vec<WorkspaceGuardRuleOverride>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_guard_rules: Vec<GovernanceGuardRule>,
    #[serde(default)]
    pub sort_order: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceGuardRuleSummary {
    pub rule_id: String,
    pub name: String,
    pub enforcement: GuardEnforcementMode,
    pub auto_run: bool,
    #[serde(default)]
    pub file_globs: Vec<String>,
    pub cwd_scope: GuardCwdScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_selector: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repo_marker_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_tools: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceGovernanceBindingView {
    pub binding_id: String,
    pub workspace_id: String,
    pub profile_id: String,
    pub profile_slug: String,
    pub profile_name: String,
    pub profile_category: GovernanceProfileCategory,
    pub profile_enabled: bool,
    pub version_mode: GovernanceVersionMode,
    #[serde(default)]
    pub pinned_revision: Option<i64>,
    pub latest_revision: i64,
    pub effective_revision: i64,
    pub update_available: bool,
    pub enabled: bool,
    #[serde(default)]
    pub disabled_guard_rule_ids: Vec<String>,
    #[serde(default)]
    pub extra_charter_rules: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub guard_overrides: Vec<WorkspaceGuardRuleOverride>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_guard_rules: Vec<GovernanceGuardRule>,
    #[serde(default)]
    pub available_guard_rules: Vec<GovernanceGuardRuleSummary>,
    pub sort_order: i32,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveProfileSourceSummary {
    pub profile_id: String,
    pub slug: String,
    pub name: String,
    pub category: GovernanceProfileCategory,
    pub revision: i64,
    pub latest_revision: i64,
    pub version_mode: GovernanceVersionMode,
    pub update_available: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveGuardRule {
    pub rule_id: String,
    pub name: String,
    pub source_profile_id: String,
    pub source_profile_slug: String,
    #[serde(default)]
    pub file_globs: Vec<String>,
    #[serde(default = "default_guard_cwd")]
    pub cwd_scope: GuardCwdScope,
    #[serde(default)]
    pub repo_selector: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repo_marker_files: Vec<String>,
    pub command: String,
    #[serde(default = "default_required")]
    pub enforcement: GuardEnforcementMode,
    #[serde(default = "default_true")]
    pub auto_run: bool,
    #[serde(default = "default_guard_timeout")]
    pub timeout_secs: u64,
    #[serde(default)]
    pub platforms: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub covers_rule_tags: Vec<String>,
}

impl EffectiveGuardRule {
    /// Returns a stable 12-hex SHA-256 fingerprint over the normalized execution semantics
    /// of this rule so historical guard failures can be marked stale after in-place rule edits.
    pub fn spec_fingerprint(&self) -> String {
        use sha2::{Digest, Sha256};

        let norm_sorted = |items: &[String], lowercase: bool| -> Vec<String> {
            let mut v: Vec<String> = items
                .iter()
                .map(|s| {
                    let t = s.trim();
                    if lowercase {
                        t.to_ascii_lowercase()
                    } else {
                        t.to_string()
                    }
                })
                .filter(|s| !s.is_empty())
                .collect();
            v.sort();
            v.dedup();
            v
        };
        let payload = serde_json::json!([
            self.rule_id.trim().to_ascii_lowercase(),
            self.cwd_scope.as_str(),
            self.repo_selector
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != "*"),
            norm_sorted(&self.file_globs, false),
            norm_sorted(&self.repo_marker_files, false),
            self.command.trim(),
            self.enforcement.as_str(),
            self.timeout_secs,
            norm_sorted(&self.platforms, true),
            norm_sorted(&self.required_tools, true),
        ]);
        let serialized = serde_json::to_string(&payload).unwrap_or_default();
        let digest = Sha256::digest(serialized.as_bytes());
        let mut out = String::with_capacity(12);
        for b in &digest[..6] {
            out.push_str(&format!("{b:02x}"));
        }
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileRuntimeMaterialization {
    pub rel_path: String,
    pub content_markdown: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct EffectiveProfileRuleGroup {
    pub profile_slug: String,
    #[serde(default)]
    pub is_workspace_override: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub charter_rules: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preflight_checklist: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct EffectiveGovernancePolicy {
    pub workspace_id: String,
    pub policy_revision: i64,
    pub compiled_hash: String,
    #[serde(default)]
    pub t0_compiled_anchor: String,
    #[serde(default)]
    pub source_profiles: Vec<EffectiveProfileSourceSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub p0_invariants: Vec<String>,
    #[serde(default)]
    pub charter_rules: Vec<String>,
    #[serde(default)]
    pub preflight_checklist: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub guard_subsumed: Vec<SubsumedGovernanceRule>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub profile_rules: Vec<EffectiveProfileRuleGroup>,
    #[serde(default)]
    pub review_policy: GovernanceReviewPolicy,
    #[serde(default)]
    pub guard_rules: Vec<EffectiveGuardRule>,
    #[serde(default)]
    pub materializations: Vec<ProfileRuntimeMaterialization>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuardRunEvidence {
    pub rule_id: String,
    pub rule_name: String,
    pub source_profile_slug: String,
    pub enforcement: GuardEnforcementMode,
    pub status: GuardRunStatus,
    #[serde(default)]
    pub exit_code: Option<i32>,
    pub duration_ms: u64,
    #[serde(default)]
    pub matched_files: Vec<String>,
    #[serde(default)]
    pub repo_id: Option<String>,
    #[serde(default)]
    pub output_tail_redacted: String,
    pub executed_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_reason: Option<GuardSkipReason>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GuardRuleProgressItem {
    pub rule_id: String,
    pub rule_name: String,
    pub enforcement: GuardEnforcementMode,
    pub status: String,
    #[serde(default)]
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_note: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ReviewSeverityCounts {
    #[serde(default)]
    pub p0: u32,
    #[serde(default)]
    pub p1: u32,
    #[serde(default)]
    pub p2: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateGovernanceProfileRequest {
    pub slug: String,
    pub name: String,
    pub category: GovernanceProfileCategory,
    #[serde(default = "default_owner_group")]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub spec: GovernanceProfileSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_attach_rules: Option<AutoAttachRules>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateGovernanceProfileRequest {
    pub name: String,
    pub category: GovernanceProfileCategory,
    #[serde(default = "default_owner_group")]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub spec: GovernanceProfileSpec,
    #[serde(default)]
    pub change_note: String,
    #[serde(default = "default_true")]
    pub auto_sync: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_attach_rules: Option<AutoAttachRules>,
    #[serde(default)]
    pub clear_auto_attach_rules: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToggleGovernanceProfileRequest {
    pub enabled: bool,
    #[serde(default)]
    pub change_note: String,
    #[serde(default = "default_true")]
    pub auto_sync: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceBoundWorkspaceSummary {
    pub workspace_id: String,
    pub workspace_name: String,
    pub workspace_status: String,
    pub version_mode: GovernanceVersionMode,
    #[serde(default)]
    pub pinned_revision: Option<i64>,
    pub effective_revision: i64,
    pub binding_enabled: bool,
    pub governance_policy_revision: i64,
    pub assigned_node_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceProfileDetailResponse {
    pub profile: GovernanceProfile,
    #[serde(default)]
    pub revisions: Vec<GovernanceProfileRevision>,
    #[serde(default)]
    pub bound_workspaces: Vec<GovernanceBoundWorkspaceSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceSyncWorkspaceResult {
    pub workspace_id: String,
    pub status: String,
    #[serde(default)]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceProfileMutationResponse {
    pub profile: GovernanceProfile,
    #[serde(default)]
    pub synced_workspaces: Vec<GovernanceSyncWorkspaceResult>,
    #[serde(default)]
    pub pinned_workspace_count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromoteGovernanceLessonSection {
    #[serde(alias = "CHARTER_RULES")]
    CharterRules,
    #[serde(alias = "PREFLIGHT_CHECKLIST")]
    PreflightChecklist,
    #[serde(alias = "GUARD_RULES")]
    GuardRules,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteGovernanceLessonRequest {
    pub source_workspace_id: String,
    #[serde(default)]
    pub source_task_id: Option<String>,
    pub section: PromoteGovernanceLessonSection,
    #[serde(default)]
    pub text_rule: Option<String>,
    #[serde(default)]
    pub guard_rule: Option<GovernanceGuardRule>,
    #[serde(default)]
    pub change_note: String,
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default = "default_true")]
    pub auto_sync: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceAffectedWorkspacePreview {
    pub workspace_id: String,
    pub workspace_name: String,
    pub version_mode: GovernanceVersionMode,
    pub will_auto_sync: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteGovernanceLessonResponse {
    pub dry_run: bool,
    pub duplicate: bool,
    pub next_revision: i64,
    pub preview_spec: GovernanceProfileSpec,
    #[serde(default)]
    pub affected_workspaces: Vec<GovernanceAffectedWorkspacePreview>,
    #[serde(default)]
    pub profile: Option<GovernanceProfile>,
    #[serde(default)]
    pub synced_workspaces: Vec<GovernanceSyncWorkspaceResult>,
    #[serde(default)]
    pub pinned_workspace_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PreviewEffectiveGovernanceRequest {
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub bindings: Vec<WorkspaceGovernanceBindingInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreviewEffectiveGovernanceResponse {
    #[serde(default)]
    pub effective_policy: Option<EffectiveGovernancePolicy>,
    pub t0_char_count: usize,
    pub t0_budget_max: usize,
    pub total_anchor_budget: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceGovernanceResponse {
    pub workspace_id: String,
    pub governance_policy_revision: i64,
    #[serde(default)]
    pub node_synced_governance_revision: i64,
    #[serde(default)]
    pub pending_sync: bool,
    #[serde(default)]
    pub bindings: Vec<WorkspaceGovernanceBindingView>,
    #[serde(default)]
    pub effective_policy: Option<EffectiveGovernancePolicy>,
    #[serde(default)]
    pub latest_guard_runs: Vec<GuardRunEvidence>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PutWorkspaceGovernanceBindingsRequest {
    #[serde(default)]
    pub bindings: Vec<WorkspaceGovernanceBindingInput>,
    #[serde(default = "default_true")]
    pub sync_if_online: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PreflightCommandCheckItem {
    pub id: String,
    #[serde(default)]
    pub name: String,
    pub command: String,
    #[serde(default)]
    pub platforms: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_tools: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PreflightToolsRequest {
    #[serde(default)]
    pub rules: Vec<PreflightCommandCheckItem>,
    #[serde(default)]
    pub extra_tools: Vec<String>,
    #[serde(default)]
    pub refresh: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreflightMissingDependency {
    pub command: String,
    #[serde(default)]
    pub required_by: Vec<String>,
    pub guidance: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreflightToolsResponse {
    pub ok: bool,
    pub node_id: String,
    pub platform: String,
    pub env_source: String,
    pub effective_path_summary: String,
    #[serde(default)]
    pub checked_tools: Vec<String>,
    #[serde(default)]
    pub missing: Vec<PreflightMissingDependency>,
    #[serde(default)]
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GovernanceBindMarkerWarning {
    pub profile_id: String,
    #[serde(default)]
    pub profile_name: String,
    #[serde(default)]
    pub rule_ids: Vec<String>,
    #[serde(default)]
    pub expected_markers: Vec<String>,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_profile_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutWorkspaceGovernanceBindingsResponse {
    pub governance: WorkspaceGovernanceResponse,
    #[serde(default)]
    pub sync_result: Option<GovernanceSyncWorkspaceResult>,
    #[serde(default)]
    pub preflight: Option<PreflightToolsResponse>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub marker_warnings: Vec<GovernanceBindMarkerWarning>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RunWorkspaceGuardsApiRequest {
    #[serde(default)]
    pub rule_ids: Vec<String>,
}

/// Resolved binding ready for deterministic 3-layer compilation.
#[derive(Debug, Clone)]
pub struct ResolvedGovernanceBinding {
    pub profile: GovernanceProfile,
    pub resolved_revision: i64,
    pub resolved_spec: GovernanceProfileSpec,
    pub version_mode: GovernanceVersionMode,
    pub pinned_revision: Option<i64>,
    pub sort_order: i32,
    pub disabled_guard_rule_ids: Vec<String>,
    pub extra_charter_rules: Vec<String>,
    pub guard_overrides: Vec<WorkspaceGuardRuleOverride>,
    pub extra_guard_rules: Vec<GovernanceGuardRule>,
}

fn has_control_or_newline(s: &str) -> bool {
    s.chars()
        .any(|c| c == '\0' || c == '\r' || c == '\n' || c.is_control())
}

fn validate_review_profile_or_endpoint_id(
    field_name: &str,
    raw: &str,
    max_chars: usize,
) -> Result<(), String> {
    if has_control_or_newline(raw) {
        return Err(format!("{field_name} cannot contain control characters"));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if trimmed.chars().count() > max_chars {
        return Err(format!("{field_name} exceeds {max_chars} chars"));
    }
    if trimmed.chars().any(char::is_whitespace) {
        return Err(format!("{field_name} cannot contain whitespace"));
    }
    Ok(())
}

pub fn normalize_required_tools_list(tools: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for raw in tools {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            out.push(trimmed.to_string());
        }
    }
    out
}

pub fn validate_required_tools_list(rule_id: &str, tools: &[String]) -> Result<(), String> {
    if tools.len() > GOVERNANCE_MAX_GUARD_REQUIRED_TOOLS {
        return Err(format!(
            "guard '{}' required_tools count {} exceeds limit of {}",
            rule_id,
            tools.len(),
            GOVERNANCE_MAX_GUARD_REQUIRED_TOOLS
        ));
    }
    for tool in tools {
        if has_control_or_newline(tool) {
            return Err(format!(
                "guard '{}' required_tools entry cannot contain newlines or control characters",
                rule_id
            ));
        }
        let trimmed = tool.trim();
        if trimmed.is_empty() || trimmed.chars().count() > GOVERNANCE_MAX_REQUIRED_TOOL_CHARS {
            return Err(format!(
                "guard '{}' required_tools entry must be 1..={} chars",
                rule_id, GOVERNANCE_MAX_REQUIRED_TOOL_CHARS
            ));
        }
        if trimmed.chars().any(|c| {
            c.is_whitespace()
                || matches!(
                    c,
                    ';' | '&' | '|' | '$' | '`' | '>' | '<' | '(' | ')' | '"' | '\''
                )
        }) {
            return Err(format!(
                "guard '{}' required_tools entry '{}' cannot contain whitespace or shell metacharacters",
                rule_id, trimmed
            ));
        }
    }
    Ok(())
}

pub fn validate_governance_profile_name(name: &str) -> Result<(), String> {
    if has_control_or_newline(name) {
        return Err("profile name cannot contain newlines or control characters".to_string());
    }
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.chars().count() > 120 {
        return Err("profile name must be 1..=120 characters".to_string());
    }
    Ok(())
}

fn split_leading_guard_command(command: &str) -> Option<(String, Vec<&str>)> {
    let mut exe: Option<String> = None;
    let mut args = Vec::new();
    for raw_tok in command.split_whitespace() {
        if matches!(raw_tok, "&&" | "||" | ";" | "|") {
            break;
        }
        let (tok, stop_after) = if let Some(s) = raw_tok.strip_suffix("&&") {
            (s, true)
        } else if let Some(s) = raw_tok.strip_suffix("||") {
            (s, true)
        } else if let Some(s) = raw_tok.strip_suffix(';') {
            (s, true)
        } else if let Some(s) = raw_tok.strip_suffix('|') {
            (s, true)
        } else {
            (raw_tok, false)
        };
        if !tok.is_empty() {
            if exe.is_none() {
                if let Some((k, _)) = tok.split_once('=') {
                    let mut chars = k.chars();
                    let is_env_key = chars
                        .next()
                        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
                    if is_env_key {
                        if stop_after {
                            break;
                        }
                        continue;
                    }
                }
                let clean = tok.trim_matches(|c| c == '"' || c == '\'');
                let base = clean.rsplit(['/', '\\']).next().unwrap_or(clean);
                if !base.is_empty() {
                    exe = Some(base.to_ascii_lowercase());
                }
            } else {
                args.push(tok.trim_matches(|c| c == '"' || c == '\''));
            }
        }
        if stop_after {
            break;
        }
    }
    exe.map(|e| (e, args))
}

/// Infers conservative root-level stack manifest markers for a leading guard command.
/// Returns an empty slice when the command overrides the working directory or manifest path
/// (e.g. `--manifest-path`, `-C`, `--directory`, `-f`, `--file`, `--makefile`, `--prefix`,
/// `-w`, `--workspace`, `--dir`, `--filter`, `--cwd`).
pub fn infer_implicit_stack_markers_for_command(command: &str) -> &'static [&'static str] {
    let Some((exe, args)) = split_leading_guard_command(command) else {
        return &[];
    };
    match exe.as_str() {
        "cargo" | "cargo.exe" => {
            if args
                .iter()
                .any(|a| *a == "--manifest-path" || a.starts_with("--manifest-path="))
            {
                &[]
            } else {
                &["Cargo.toml"]
            }
        }
        "go" | "go.exe" => {
            if args
                .iter()
                .any(|a| *a == "-C" || a.starts_with("-C=") || (a.starts_with("-C") && a.len() > 2))
            {
                &[]
            } else {
                &["go.mod"]
            }
        }
        "make" | "gmake" | "mingw32-make" | "make.exe" => {
            if args.iter().any(|a| {
                matches!(*a, "-C" | "--directory" | "-f" | "--file" | "--makefile")
                    || a.starts_with("--directory=")
                    || a.starts_with("--file=")
                    || a.starts_with("--makefile=")
                    || (a.starts_with("-C") && a.len() > 2)
                    || (a.starts_with("-f") && a.len() > 2)
            }) {
                &[]
            } else {
                &["Makefile", "GNUmakefile", "makefile"]
            }
        }
        "npm" | "npm.cmd" | "npx" | "npx.cmd" => {
            if args.iter().any(|a| {
                matches!(
                    *a,
                    "--prefix" | "-w" | "--workspace" | "--workspaces" | "-ws"
                ) || a.starts_with("--prefix=")
                    || a.starts_with("--workspace=")
            }) {
                &[]
            } else {
                &["package.json"]
            }
        }
        "pnpm" | "pnpm.cmd" => {
            if args.iter().any(|a| {
                matches!(*a, "--dir" | "-C" | "--filter" | "-F")
                    || a.starts_with("--dir=")
                    || a.starts_with("--filter=")
                    || (a.starts_with("-C") && a.len() > 2)
                    || (a.starts_with("-F") && a.len() > 2)
            }) {
                &[]
            } else {
                &["package.json"]
            }
        }
        "yarn" | "yarn.cmd" => {
            if args.iter().any(|a| {
                matches!(*a, "--cwd" | "workspace" | "workspaces") || a.starts_with("--cwd=")
            }) {
                &[]
            } else {
                &["package.json"]
            }
        }
        _ => &[],
    }
}

/// Infers recursive default file globs for stack-specific guard commands when none are provided.
pub fn infer_default_stack_globs_for_command(command: &str) -> &'static [&'static str] {
    let Some((exe, _)) = split_leading_guard_command(command) else {
        return &[];
    };
    match exe.as_str() {
        "cargo" | "cargo.exe" => &["**/*.rs", "**/Cargo.toml", "**/Cargo.lock"],
        "go" | "go.exe" => &["**/*.go", "**/go.mod", "**/go.sum"],
        _ => &[],
    }
}

pub fn normalize_guard_rule(rule: &mut GovernanceGuardRule) {
    rule.rule_id = rule.rule_id.trim().to_ascii_lowercase();
    rule.name = rule.name.trim().to_string();
    rule.command = rule.command.trim().to_string();
    if rule.cwd_scope == GuardCwdScope::DataRepo {
        rule.repo_selector = rule
            .repo_selector
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty() && s != "*");
    } else {
        rule.repo_selector = None;
    }
    rule.repo_marker_files = if rule.cwd_scope == GuardCwdScope::Workspace {
        Vec::new()
    } else {
        normalize_repo_marker_files(&rule.repo_marker_files)
    };
    rule.file_globs = rule
        .file_globs
        .iter()
        .map(|g| g.trim().to_string())
        .filter(|g| !g.is_empty())
        .collect();
    rule.platforms = rule
        .platforms
        .iter()
        .map(|p| p.trim().to_ascii_lowercase())
        .filter(|p| !p.is_empty())
        .collect();
    rule.required_tools = normalize_required_tools_list(&rule.required_tools);
}

pub fn normalize_workspace_guard_override(
    ov: &mut WorkspaceGuardRuleOverride,
    base_scope: Option<GuardCwdScope>,
) {
    ov.rule_id = ov.rule_id.trim().to_ascii_lowercase();
    ov.repo_selector = if base_scope.is_some_and(|s| s != GuardCwdScope::DataRepo) {
        None
    } else {
        ov.repo_selector
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    ov.repo_marker_files = if base_scope == Some(GuardCwdScope::Workspace) {
        None
    } else {
        ov.repo_marker_files
            .take()
            .map(|m| normalize_repo_marker_files(&m))
    };
    ov.file_globs = ov.file_globs.take().map(|globs| {
        globs
            .into_iter()
            .map(|g| g.trim().to_string())
            .filter(|g| !g.is_empty())
            .collect()
    });
    ov.command = ov
        .command
        .take()
        .map(|c| c.trim().to_string())
        .filter(|c| !c.is_empty());
}

pub fn normalize_governance_profile_spec(spec: &mut GovernanceProfileSpec) {
    spec.charter_rules = spec
        .charter_rules
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    spec.preflight_checklist = spec
        .preflight_checklist
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    spec.review_policy.blocking_severities = spec
        .review_policy
        .blocking_severities
        .iter()
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    spec.review_policy.review_agent_profile = spec
        .review_policy
        .review_agent_profile
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    spec.review_policy.review_llm_endpoint_resource_id = spec
        .review_policy
        .review_llm_endpoint_resource_id
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    spec.review_policy.review_model = spec
        .review_policy
        .review_model
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    spec.review_policy.review_thought_level = spec
        .review_policy
        .review_thought_level
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    spec.review_policy.review_tier1_model = spec
        .review_policy
        .review_tier1_model
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    spec.review_policy.review_tier1_thought_level = spec
        .review_policy
        .review_tier1_thought_level
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    spec.review_policy.review_reverify_model = spec
        .review_policy
        .review_reverify_model
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    spec.review_policy.review_reverify_thought_level = spec
        .review_policy
        .review_reverify_thought_level
        .take()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let mut glob_seen = HashSet::new();
    spec.review_policy.sensitive_path_globs = spec
        .review_policy
        .sensitive_path_globs
        .iter()
        .map(|g| normalize_glob_or_rel_path(g))
        .filter(|g| !g.is_empty() && glob_seen.insert(g.to_string()))
        .take(GOVERNANCE_MAX_SENSITIVE_PATH_GLOBS)
        .collect();
    if spec.review_policy.diff_lines_threshold < GOVERNANCE_MIN_DIFF_LINES_THRESHOLD {
        spec.review_policy.diff_lines_threshold = GOVERNANCE_MIN_DIFF_LINES_THRESHOLD;
    }
    if spec.review_policy.diff_files_threshold < GOVERNANCE_MIN_DIFF_FILES_THRESHOLD {
        spec.review_policy.diff_files_threshold = GOVERNANCE_MIN_DIFF_FILES_THRESHOLD;
    }
    for rule in &mut spec.guard_rules {
        normalize_guard_rule(rule);
    }
    spec.playbook_markdown = spec.playbook_markdown.trim().to_string();
}

pub fn validate_governance_slug(slug: &str) -> Result<(), String> {
    if has_control_or_newline(slug) {
        return Err("slug contains forbidden path or control characters".to_string());
    }
    let trimmed = slug.trim();
    if trimmed.is_empty() || trimmed.len() < 2 || trimmed.len() > 48 {
        return Err("slug length must be 2..=48 characters".to_string());
    }
    if trimmed.contains("..") || trimmed.contains('/') || trimmed.contains('\\') {
        return Err("slug contains forbidden path or control characters".to_string());
    }
    let mut chars = trimmed.chars();
    let Some(first) = chars.next() else {
        return Err("slug cannot be empty".to_string());
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err("slug must start with lowercase ASCII letter or digit".to_string());
    }
    if !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-') {
        return Err("slug may only contain lowercase ASCII letters, digits, or '-'".to_string());
    }
    Ok(())
}

pub fn validate_governance_rule_id(rule_id: &str) -> Result<(), String> {
    if has_control_or_newline(rule_id) {
        return Err("guard rule_id cannot contain newlines or control characters".to_string());
    }
    let trimmed = rule_id.trim();
    if trimmed.is_empty() || trimmed.len() < 2 || trimmed.len() > 40 {
        return Err(format!(
            "guard rule_id '{trimmed}' length must be 2..=40 characters"
        ));
    }
    let mut chars = trimmed.chars();
    let Some(first) = chars.next() else {
        return Err("guard rule_id cannot be empty".to_string());
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(format!(
            "guard rule_id '{trimmed}' must start with lowercase letter or digit"
        ));
    }
    if !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-') {
        return Err(format!(
            "guard rule_id '{trimmed}' may only contain lowercase ASCII letters, digits, or '-'"
        ));
    }
    Ok(())
}

pub fn validate_extra_charter_rules(rules: &[String]) -> Result<(), String> {
    if rules.len() > GOVERNANCE_MAX_CHARTER_RULES {
        return Err(format!(
            "extra_charter_rules exceeds limit of {}",
            GOVERNANCE_MAX_CHARTER_RULES
        ));
    }
    let mut seen = HashSet::new();
    for rule in rules {
        if has_control_or_newline(rule) {
            return Err(
                "charter rule cannot contain newlines, NUL, or control characters".to_string(),
            );
        }
        let trimmed = rule.trim();
        if trimmed.is_empty() {
            return Err("charter rule cannot be empty".to_string());
        }
        if trimmed.chars().count() > GOVERNANCE_MAX_CHARTER_RULE_CHARS {
            return Err(format!(
                "charter rule '{}' exceeds {} characters",
                trimmed, GOVERNANCE_MAX_CHARTER_RULE_CHARS
            ));
        }
        if !seen.insert(trimmed.to_ascii_lowercase()) {
            return Err(format!("duplicate charter rule '{}'", trimmed));
        }
    }
    Ok(())
}

fn clean_repo_selector_token(raw: &str) -> String {
    let replaced = raw.trim().replace('\\', "/");
    let mut s = replaced.as_str();
    loop {
        let trimmed = s.trim();
        if let Some(rest) = trimmed.strip_prefix("./") {
            s = rest;
        } else if let Some(rest) = trimmed.strip_prefix('/') {
            s = rest;
        } else {
            s = trimmed;
            break;
        }
    }
    s.trim_end_matches('/').trim().to_string()
}

pub fn normalize_repo_marker_files(markers: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for raw in markers {
        let cleaned = clean_repo_selector_token(raw);
        // Preserve distinct filename casing (e.g. "Makefile" vs "makefile") for case-sensitive filesystems.
        if !cleaned.is_empty() && seen.insert(cleaned.clone()) {
            out.push(cleaned);
        }
    }
    out
}

pub fn validate_repo_marker_files(rule_id: &str, markers: &[String]) -> Result<(), String> {
    if markers.len() > GOVERNANCE_MAX_REPO_MARKER_FILES {
        return Err(format!(
            "guard '{}' repo_marker_files count {} exceeds limit of {}",
            rule_id,
            markers.len(),
            GOVERNANCE_MAX_REPO_MARKER_FILES
        ));
    }
    for raw in markers {
        if has_control_or_newline(raw) {
            return Err(format!(
                "guard '{}' repo_marker_files cannot contain newlines or control characters",
                rule_id
            ));
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.chars().count() > GOVERNANCE_MAX_REPO_MARKER_CHARS {
            return Err(format!(
                "guard '{}' repo_marker_files entry must be 1..={} chars",
                rule_id, GOVERNANCE_MAX_REPO_MARKER_CHARS
            ));
        }
        if trimmed.starts_with('/') || trimmed.contains('\\') {
            return Err(format!(
                "guard '{}' repo_marker_files entry '{}' must be a relative POSIX path",
                rule_id, trimmed
            ));
        }
        if trimmed
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
        {
            return Err(format!(
                "guard '{}' repo_marker_files entry '{}' cannot contain traversal or empty segments",
                rule_id, trimmed
            ));
        }
    }
    Ok(())
}

pub fn validate_repo_selector(rule_id: &str, raw: &str) -> Result<(), String> {
    if has_control_or_newline(raw) {
        return Err(format!(
            "guard '{}' repo_selector cannot contain newlines or control characters",
            rule_id
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return Ok(());
    }
    let items: Vec<&str> = trimmed.split(',').collect();
    if items.len() > GOVERNANCE_MAX_REPO_SELECTOR_ITEMS {
        return Err(format!(
            "guard '{}' repo_selector item count {} exceeds limit of {}",
            rule_id,
            items.len(),
            GOVERNANCE_MAX_REPO_SELECTOR_ITEMS
        ));
    }
    for item in items {
        let mut pat = item.trim();
        if pat.is_empty() {
            return Err(format!(
                "guard '{}' repo_selector contains an empty entry",
                rule_id
            ));
        }
        if let Some(rest) = pat.strip_prefix('!') {
            pat = rest.trim();
            if pat.is_empty() {
                return Err(format!(
                    "guard '{}' repo_selector contains an empty exclusion entry",
                    rule_id
                ));
            }
        }
        let cleaned = clean_repo_selector_token(pat);
        if cleaned.is_empty() {
            return Err(format!(
                "guard '{}' repo_selector entry '{}' is invalid",
                rule_id, item
            ));
        }
        if cleaned.contains('*') || cleaned.contains('?') {
            globset::Glob::new(&cleaned.to_ascii_lowercase()).map_err(|err| {
                format!(
                    "guard '{}' repo_selector has invalid glob '{}': {}",
                    rule_id, cleaned, err
                )
            })?;
        }
    }
    Ok(())
}

fn append_repo_selector_tokens(
    raw: &str,
    as_exclude: bool,
    out: &mut Vec<String>,
    seen: &mut HashSet<String>,
) -> Result<(), String> {
    if has_control_or_newline(raw) {
        return Err(
            "suggested_patch.repo_selector cannot contain newlines or control characters".into(),
        );
    }
    for piece in raw.split(',') {
        let trimmed = piece.trim();
        if trimmed.is_empty() {
            continue;
        }
        let token = if as_exclude {
            let pat = trimmed.strip_prefix('!').unwrap_or(trimmed).trim();
            if pat.is_empty() {
                return Err(
                    "suggested_patch.repo_selector contains an empty exclusion entry".into(),
                );
            }
            format!("!{pat}")
        } else {
            trimmed.to_string()
        };
        if seen.insert(token.clone()) {
            out.push(token);
        }
    }
    Ok(())
}

/// Normalizes JSON `suggested_patch.repo_selector` values (string, string array, or include/exclude
/// object) into the canonical comma-separated selector string (or `None` when empty/null).
///
/// String inputs are returned trimmed and otherwise unmodified so downstream `validate_repo_selector`
/// continues to reject malformed strings such as `"a,,b"`. Unsupported object keys or value types
/// fail closed with an error.
pub fn normalize_repo_selector_json_value(
    val: &serde_json::Value,
) -> Result<Option<String>, String> {
    use serde_json::Value;

    const INCLUDE_KEYS: &[&str] = &[
        "include", "includes", "repo_ids", "repos", "any_of", "only", "exact", "patterns", "names",
    ];
    const EXCLUDE_KEYS: &[&str] = &["exclude", "excludes", "not", "ignore", "except"];

    match val {
        Value::Null => Ok(None),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        Value::Array(arr) => {
            let mut tokens = Vec::new();
            let mut seen = HashSet::new();
            for item in arr {
                let s = item.as_str().ok_or_else(|| {
                    "suggested_patch.repo_selector array must contain only strings".to_string()
                })?;
                append_repo_selector_tokens(s, false, &mut tokens, &mut seen)?;
            }
            if tokens.is_empty() {
                Ok(None)
            } else {
                Ok(Some(tokens.join(",")))
            }
        }
        Value::Object(map) => {
            for key in map.keys() {
                if !INCLUDE_KEYS.contains(&key.as_str()) && !EXCLUDE_KEYS.contains(&key.as_str()) {
                    return Err(format!(
                        "suggested_patch.repo_selector object contains unsupported key '{key}'"
                    ));
                }
            }
            let mut tokens = Vec::new();
            let mut seen = HashSet::new();
            let mut apply_group = |keys: &[&str], as_exclude: bool| -> Result<(), String> {
                for key in keys {
                    let Some(field_val) = map.get(*key) else {
                        continue;
                    };
                    match field_val {
                        Value::Null => {}
                        Value::String(s) => {
                            append_repo_selector_tokens(s, as_exclude, &mut tokens, &mut seen)?;
                        }
                        Value::Array(arr) => {
                            for item in arr {
                                let s = item.as_str().ok_or_else(|| {
                                    format!(
                                        "suggested_patch.repo_selector.{key} array must contain only strings"
                                    )
                                })?;
                                append_repo_selector_tokens(s, as_exclude, &mut tokens, &mut seen)?;
                            }
                        }
                        _ => {
                            return Err(format!(
                                "suggested_patch.repo_selector.{key} must be a string, array of strings, or null"
                            ));
                        }
                    }
                }
                Ok(())
            };
            apply_group(INCLUDE_KEYS, false)?;
            apply_group(EXCLUDE_KEYS, true)?;
            if tokens.is_empty() {
                Ok(None)
            } else {
                Ok(Some(tokens.join(",")))
            }
        }
        _ => Err(
            "suggested_patch.repo_selector must be a string, array of strings, selector object, or null"
                .into(),
        ),
    }
}

fn selector_pattern_matches(pattern_low: &str, repo_id_low: &str, mount_low: &str) -> bool {
    if pattern_low.contains('*') || pattern_low.contains('?') {
        globset::Glob::new(pattern_low)
            .ok()
            .map(|g| {
                let m = g.compile_matcher();
                m.is_match(repo_id_low) || (!mount_low.is_empty() && m.is_match(mount_low))
            })
            .unwrap_or(false)
    } else {
        pattern_low == repo_id_low || (!mount_low.is_empty() && pattern_low == mount_low)
    }
}

/// Matches a multi-value/glob/negation `repo_selector` (e.g. `"magic*,!magicwebportal"` or `"!docs"`).
pub fn repo_selector_matches(selector: &str, repo_id: &str, mount_path: &str) -> bool {
    let trimmed = selector.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return true;
    }
    let repo_id_low = repo_id.trim().to_ascii_lowercase();
    let mount_low = clean_repo_selector_token(mount_path).to_ascii_lowercase();
    let mut includes = Vec::new();
    let mut excludes = Vec::new();
    for raw_item in trimmed.split(',') {
        let item = raw_item.trim();
        if item.is_empty() {
            continue;
        }
        if let Some(rest) = item.strip_prefix('!') {
            let pat = clean_repo_selector_token(rest).to_ascii_lowercase();
            if !pat.is_empty() {
                excludes.push(pat);
            }
        } else {
            let pat = clean_repo_selector_token(item).to_ascii_lowercase();
            if !pat.is_empty() {
                includes.push(pat);
            }
        }
    }
    if excludes
        .iter()
        .any(|pat| selector_pattern_matches(pat, &repo_id_low, &mount_low))
    {
        return false;
    }
    if includes.is_empty() {
        return true;
    }
    includes
        .iter()
        .any(|pat| selector_pattern_matches(pat, &repo_id_low, &mount_low))
}

pub fn validate_guard_rule(rule: &GovernanceGuardRule) -> Result<(), String> {
    validate_governance_rule_id(&rule.rule_id)?;
    if has_control_or_newline(&rule.name) {
        return Err(format!(
            "guard '{}' name cannot contain newlines or control characters",
            rule.rule_id
        ));
    }
    let name_trimmed = rule.name.trim();
    if name_trimmed.is_empty() || name_trimmed.chars().count() > GOVERNANCE_MAX_GUARD_NAME_CHARS {
        return Err(format!(
            "guard '{}' name must be 1..={} chars",
            rule.rule_id, GOVERNANCE_MAX_GUARD_NAME_CHARS
        ));
    }
    if let Some(ref sel) = rule.repo_selector {
        validate_repo_selector(&rule.rule_id, sel)?;
    }
    validate_repo_marker_files(&rule.rule_id, &rule.repo_marker_files)?;
    if has_control_or_newline(&rule.command) {
        return Err(format!(
            "guard '{}' command must be single-line without NUL or control characters",
            rule.rule_id
        ));
    }
    let cmd_trimmed = rule.command.trim();
    if cmd_trimmed.is_empty() || cmd_trimmed.chars().count() > GOVERNANCE_MAX_GUARD_COMMAND_CHARS {
        return Err(format!(
            "guard '{}' command must be 1..={} chars",
            rule.rule_id, GOVERNANCE_MAX_GUARD_COMMAND_CHARS
        ));
    }
    if rule.timeout_secs < GOVERNANCE_MIN_TIMEOUT_SECS
        || rule.timeout_secs > GOVERNANCE_MAX_TIMEOUT_SECS
    {
        return Err(format!(
            "guard '{}' timeout_secs {} must be in {}..={}",
            rule.rule_id,
            rule.timeout_secs,
            GOVERNANCE_MIN_TIMEOUT_SECS,
            GOVERNANCE_MAX_TIMEOUT_SECS
        ));
    }
    for glob in &rule.file_globs {
        if has_control_or_newline(glob) {
            return Err(format!(
                "guard '{}' file_glob cannot contain control characters",
                rule.rule_id
            ));
        }
        let g = glob.trim();
        if g.is_empty() {
            return Err(format!("guard '{}' contains empty file_glob", rule.rule_id));
        }
        globset::Glob::new(g)
            .map_err(|err| format!("guard '{}' has invalid glob '{}': {}", rule.rule_id, g, err))?;
    }
    for plat in &rule.platforms {
        if has_control_or_newline(plat) {
            return Err(format!(
                "guard '{}' platform cannot contain control characters",
                rule.rule_id
            ));
        }
        let p = plat.trim().to_ascii_lowercase();
        if p != "linux" && p != "windows" {
            return Err(format!(
                "guard '{}' has unsupported platform '{}' (allowed: linux, windows)",
                rule.rule_id, plat
            ));
        }
    }
    validate_required_tools_list(&rule.rule_id, &rule.required_tools)?;
    if rule.covers_rule_tags.len() > GOVERNANCE_MAX_COVERS_RULE_TAGS {
        return Err(format!(
            "guard '{}' covers_rule_tags count {} exceeds limit of {}",
            rule.rule_id,
            rule.covers_rule_tags.len(),
            GOVERNANCE_MAX_COVERS_RULE_TAGS
        ));
    }
    for tag in &rule.covers_rule_tags {
        if has_control_or_newline(tag) {
            return Err(format!(
                "guard '{}' covers_rule_tags entry cannot contain control characters",
                rule.rule_id
            ));
        }
        let t = tag.trim();
        if t.is_empty() || t.chars().count() > GOVERNANCE_MAX_RULE_TAG_CHARS {
            return Err(format!(
                "guard '{}' covers_rule_tags entry '{}' must be 1..={} chars",
                rule.rule_id, tag, GOVERNANCE_MAX_RULE_TAG_CHARS
            ));
        }
    }
    Ok(())
}

pub fn validate_workspace_guard_override(ov: &WorkspaceGuardRuleOverride) -> Result<(), String> {
    validate_governance_rule_id(&ov.rule_id)?;
    if let Some(ref sel) = ov.repo_selector {
        validate_repo_selector(&ov.rule_id, sel)?;
    }
    if let Some(ref globs) = ov.file_globs {
        for glob in globs {
            if has_control_or_newline(glob) {
                return Err(format!(
                    "guard override '{}' file_glob cannot contain control characters",
                    ov.rule_id
                ));
            }
            let g = glob.trim();
            if g.is_empty() {
                return Err(format!(
                    "guard override '{}' contains empty file_glob",
                    ov.rule_id
                ));
            }
            globset::Glob::new(g).map_err(|err| {
                format!(
                    "guard override '{}' has invalid glob '{}': {}",
                    ov.rule_id, g, err
                )
            })?;
        }
    }
    if let Some(ref markers) = ov.repo_marker_files {
        validate_repo_marker_files(&ov.rule_id, markers)?;
    }
    if let Some(ref cmd) = ov.command {
        if has_control_or_newline(cmd) {
            return Err(format!(
                "guard override '{}' command must be single-line without control characters",
                ov.rule_id
            ));
        }
        let trimmed = cmd.trim();
        if !trimmed.is_empty() && trimmed.chars().count() > GOVERNANCE_MAX_GUARD_COMMAND_CHARS {
            return Err(format!(
                "guard override '{}' command exceeds {} chars",
                ov.rule_id, GOVERNANCE_MAX_GUARD_COMMAND_CHARS
            ));
        }
    }
    if let Some(ts) = ov.timeout_secs
        && !(GOVERNANCE_MIN_TIMEOUT_SECS..=GOVERNANCE_MAX_TIMEOUT_SECS).contains(&ts)
    {
        return Err(format!(
            "guard override '{}' timeout_secs {} out of range ({}..={})",
            ov.rule_id, ts, GOVERNANCE_MIN_TIMEOUT_SECS, GOVERNANCE_MAX_TIMEOUT_SECS
        ));
    }
    Ok(())
}

pub fn validate_workspace_binding_guards(
    overrides: &[WorkspaceGuardRuleOverride],
    extra_guards: &[GovernanceGuardRule],
) -> Result<(), String> {
    if overrides.len() > GOVERNANCE_MAX_GUARD_OVERRIDES {
        return Err(format!(
            "guard_overrides count {} exceeds limit of {}",
            overrides.len(),
            GOVERNANCE_MAX_GUARD_OVERRIDES
        ));
    }
    let mut ov_seen = HashSet::new();
    for ov in overrides {
        validate_workspace_guard_override(ov)?;
        let key = ov.rule_id.trim().to_ascii_lowercase();
        if !ov_seen.insert(key) {
            return Err(format!("duplicate guard override '{}'", ov.rule_id));
        }
    }
    if extra_guards.len() > GOVERNANCE_MAX_EXTRA_GUARD_RULES {
        return Err(format!(
            "extra_guard_rules count {} exceeds limit of {}",
            extra_guards.len(),
            GOVERNANCE_MAX_EXTRA_GUARD_RULES
        ));
    }
    let mut extra_seen = HashSet::new();
    for rule in extra_guards {
        validate_guard_rule(rule)?;
        let key = rule.rule_id.trim().to_ascii_lowercase();
        if !extra_seen.insert(key) {
            return Err(format!("duplicate extra guard rule_id '{}'", rule.rule_id));
        }
    }
    Ok(())
}

pub fn validate_governance_profile_spec(spec: &GovernanceProfileSpec) -> Result<(), String> {
    if spec.p0_invariants.len() > GOVERNANCE_MAX_P0_INVARIANTS_PER_PROFILE {
        return Err(format!(
            "p0_invariants count {} exceeds limit of {}",
            spec.p0_invariants.len(),
            GOVERNANCE_MAX_P0_INVARIANTS_PER_PROFILE
        ));
    }
    let mut p0_seen = HashSet::new();
    for inv in &spec.p0_invariants {
        if has_control_or_newline(inv) {
            return Err(
                "p0_invariants entry cannot contain newlines, NUL, or control characters"
                    .to_string(),
            );
        }
        let trimmed = inv.trim();
        if trimmed.is_empty() {
            return Err("p0_invariants entry cannot be empty".to_string());
        }
        if trimmed.chars().count() > GOVERNANCE_MAX_P0_INVARIANT_CHARS {
            return Err(format!(
                "p0_invariants entry '{}' exceeds {} chars",
                trimmed, GOVERNANCE_MAX_P0_INVARIANT_CHARS
            ));
        }
        if !p0_seen.insert(trimmed.to_ascii_lowercase()) {
            return Err(format!("duplicate p0_invariant '{}'", trimmed));
        }
    }
    if spec.charter_rules.len() > GOVERNANCE_MAX_CHARTER_RULES {
        return Err(format!(
            "charter_rules count {} exceeds limit of {}",
            spec.charter_rules.len(),
            GOVERNANCE_MAX_CHARTER_RULES
        ));
    }
    let mut charter_seen = HashSet::new();
    for rule in &spec.charter_rules {
        if has_control_or_newline(rule) {
            return Err(
                "charter_rules entry cannot contain newlines, NUL, or control characters"
                    .to_string(),
            );
        }
        let trimmed = rule.trim();
        if trimmed.is_empty() {
            return Err("charter_rules entry cannot be empty".to_string());
        }
        if trimmed.chars().count() > GOVERNANCE_MAX_CHARTER_RULE_CHARS {
            return Err(format!(
                "charter_rules entry '{}' exceeds {} chars",
                trimmed, GOVERNANCE_MAX_CHARTER_RULE_CHARS
            ));
        }
        if !charter_seen.insert(trimmed.to_ascii_lowercase()) {
            return Err(format!("duplicate charter rule '{}'", trimmed));
        }
    }

    if spec.preflight_checklist.len() > GOVERNANCE_MAX_PREFLIGHT_ITEMS {
        return Err(format!(
            "preflight_checklist count {} exceeds limit of {}",
            spec.preflight_checklist.len(),
            GOVERNANCE_MAX_PREFLIGHT_ITEMS
        ));
    }
    let mut check_seen = HashSet::new();
    for item in &spec.preflight_checklist {
        if has_control_or_newline(item) {
            return Err(
                "preflight_checklist entry cannot contain newlines, NUL, or control characters"
                    .to_string(),
            );
        }
        let trimmed = item.trim();
        if trimmed.is_empty() {
            return Err("preflight_checklist entry cannot be empty".to_string());
        }
        if trimmed.chars().count() > GOVERNANCE_MAX_PREFLIGHT_ITEM_CHARS {
            return Err(format!(
                "preflight_checklist entry exceeds {} chars",
                GOVERNANCE_MAX_PREFLIGHT_ITEM_CHARS
            ));
        }
        if !check_seen.insert(trimmed.to_ascii_lowercase()) {
            return Err(format!("duplicate preflight_checklist entry '{}'", trimmed));
        }
    }

    for sev in &spec.review_policy.blocking_severities {
        if has_control_or_newline(sev) {
            return Err("blocking_severities contains control characters".to_string());
        }
        let upper = sev.trim().to_ascii_uppercase();
        if upper != "P0" && upper != "P1" {
            return Err(format!(
                "review_policy.blocking_severities only allows P0 or P1 (found '{}')",
                sev
            ));
        }
    }
    if spec.review_policy.max_fix_rounds > GOVERNANCE_MAX_FIX_ROUNDS_LIMIT {
        return Err(format!(
            "review_policy.max_fix_rounds {} exceeds limit of {}",
            spec.review_policy.max_fix_rounds, GOVERNANCE_MAX_FIX_ROUNDS_LIMIT
        ));
    }
    if spec.review_policy.max_review_fix_rounds > GOVERNANCE_MAX_REVIEW_FIX_ROUNDS_LIMIT {
        return Err(format!(
            "review_policy.max_review_fix_rounds {} exceeds limit of {}",
            spec.review_policy.max_review_fix_rounds, GOVERNANCE_MAX_REVIEW_FIX_ROUNDS_LIMIT
        ));
    }
    if spec.review_policy.max_total_auto_rounds > GOVERNANCE_MAX_TOTAL_AUTO_ROUNDS_LIMIT {
        return Err(format!(
            "review_policy.max_total_auto_rounds {} exceeds limit of {}",
            spec.review_policy.max_total_auto_rounds, GOVERNANCE_MAX_TOTAL_AUTO_ROUNDS_LIMIT
        ));
    }
    if let Some(ref profile) = spec.review_policy.review_agent_profile {
        validate_review_profile_or_endpoint_id("review_policy.review_agent_profile", profile, 64)?;
    }
    if let Some(ref ep_id) = spec.review_policy.review_llm_endpoint_resource_id {
        validate_review_profile_or_endpoint_id(
            "review_policy.review_llm_endpoint_resource_id",
            ep_id,
            128,
        )?;
    }
    if let Some(ref model) = spec.review_policy.review_model {
        if has_control_or_newline(model) {
            return Err("review_policy.review_model cannot contain control characters".to_string());
        }
        if model.trim().chars().count() > GOVERNANCE_MAX_REVIEW_MODEL_CHARS {
            return Err(format!(
                "review_policy.review_model exceeds {} chars",
                GOVERNANCE_MAX_REVIEW_MODEL_CHARS
            ));
        }
    }
    if let Some(ref thought) = spec.review_policy.review_thought_level {
        if has_control_or_newline(thought) {
            return Err(
                "review_policy.review_thought_level cannot contain control characters".to_string(),
            );
        }
        if thought.trim().chars().count() > GOVERNANCE_MAX_REVIEW_MODEL_CHARS {
            return Err(format!(
                "review_policy.review_thought_level exceeds {} chars",
                GOVERNANCE_MAX_REVIEW_MODEL_CHARS
            ));
        }
    }
    for (field, val) in [
        (
            "review_policy.review_tier1_model",
            spec.review_policy.review_tier1_model.as_deref(),
        ),
        (
            "review_policy.review_tier1_thought_level",
            spec.review_policy.review_tier1_thought_level.as_deref(),
        ),
        (
            "review_policy.review_reverify_model",
            spec.review_policy.review_reverify_model.as_deref(),
        ),
        (
            "review_policy.review_reverify_thought_level",
            spec.review_policy.review_reverify_thought_level.as_deref(),
        ),
    ] {
        if let Some(v) = val {
            if has_control_or_newline(v) {
                return Err(format!("{field} cannot contain control characters"));
            }
            if v.trim().chars().count() > GOVERNANCE_MAX_REVIEW_MODEL_CHARS {
                return Err(format!(
                    "{field} exceeds {} chars",
                    GOVERNANCE_MAX_REVIEW_MODEL_CHARS
                ));
            }
        }
    }
    if spec.review_policy.diff_lines_threshold < GOVERNANCE_MIN_DIFF_LINES_THRESHOLD {
        return Err(format!(
            "review_policy.diff_lines_threshold {} must be >= {}",
            spec.review_policy.diff_lines_threshold, GOVERNANCE_MIN_DIFF_LINES_THRESHOLD
        ));
    }
    if spec.review_policy.review_cycle_soft_timeout_secs
        > GOVERNANCE_MAX_REVIEW_CYCLE_SOFT_TIMEOUT_SECS
    {
        return Err(format!(
            "review_policy.review_cycle_soft_timeout_secs {} exceeds limit of {}",
            spec.review_policy.review_cycle_soft_timeout_secs,
            GOVERNANCE_MAX_REVIEW_CYCLE_SOFT_TIMEOUT_SECS
        ));
    }
    if spec.review_policy.diff_files_threshold < GOVERNANCE_MIN_DIFF_FILES_THRESHOLD {
        return Err(format!(
            "review_policy.diff_files_threshold {} must be >= {}",
            spec.review_policy.diff_files_threshold, GOVERNANCE_MIN_DIFF_FILES_THRESHOLD
        ));
    }
    if spec.review_policy.sensitive_path_globs.len() > GOVERNANCE_MAX_SENSITIVE_PATH_GLOBS {
        return Err(format!(
            "review_policy.sensitive_path_globs count {} exceeds limit of {}",
            spec.review_policy.sensitive_path_globs.len(),
            GOVERNANCE_MAX_SENSITIVE_PATH_GLOBS
        ));
    }
    let mut glob_builder = globset::GlobSetBuilder::new();
    for glob in &spec.review_policy.sensitive_path_globs {
        if has_control_or_newline(glob) {
            return Err(
                "review_policy.sensitive_path_globs cannot contain control characters".to_string(),
            );
        }
        let g = normalize_glob_or_rel_path(glob);
        if g.is_empty() {
            return Err(
                "review_policy.sensitive_path_globs cannot contain empty entries".to_string(),
            );
        }
        if g.chars().count() > GOVERNANCE_MAX_SENSITIVE_PATH_GLOB_CHARS {
            return Err(format!(
                "review_policy.sensitive_path_globs entry exceeds {} chars",
                GOVERNANCE_MAX_SENSITIVE_PATH_GLOB_CHARS
            ));
        }
        let compiled = globset::Glob::new(&g).map_err(|err| {
            format!(
                "review_policy.sensitive_path_globs has invalid glob '{}': {}",
                g, err
            )
        })?;
        glob_builder.add(compiled);
    }
    glob_builder.build().map_err(|err| {
        format!(
            "review_policy.sensitive_path_globs failed to compile globset: {}",
            err
        )
    })?;

    if spec.guard_rules.len() > GOVERNANCE_MAX_GUARD_RULES {
        return Err(format!(
            "guard_rules count {} exceeds limit of {}",
            spec.guard_rules.len(),
            GOVERNANCE_MAX_GUARD_RULES
        ));
    }
    let mut rule_ids = HashSet::new();
    for rule in &spec.guard_rules {
        validate_guard_rule(rule)?;
        let rule_id_key = rule.rule_id.trim().to_ascii_lowercase();
        if !rule_ids.insert(rule_id_key) {
            return Err(format!("duplicate guard rule_id '{}'", rule.rule_id));
        }
    }

    if spec.playbook_markdown.len() > GOVERNANCE_MAX_PLAYBOOK_BYTES {
        return Err(format!(
            "playbook_markdown {} bytes exceeds {} bytes limit",
            spec.playbook_markdown.len(),
            GOVERNANCE_MAX_PLAYBOOK_BYTES
        ));
    }

    Ok(())
}

pub fn truncate_chars_clean(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    if max_chars <= 1 {
        return trimmed.chars().take(max_chars).collect();
    }
    let mut out: String = trimmed.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

pub fn truncate_chars_word_aware(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    let chars: Vec<char> = trimmed.chars().collect();
    if chars.len() <= max_chars {
        return trimmed.to_string();
    }
    if max_chars <= 1 {
        return chars.into_iter().take(max_chars).collect();
    }
    let mut cut = max_chars - 1;
    if cut > 0
        && cut < chars.len()
        && chars[cut - 1].is_ascii_alphanumeric()
        && chars[cut].is_ascii_alphanumeric()
        && let Some(ws_pos) = chars[..cut].iter().rposition(|c| c.is_whitespace())
        && ws_pos >= cut / 2
    {
        cut = ws_pos;
    }
    let mut out: String = chars[..cut]
        .iter()
        .collect::<String>()
        .trim_end()
        .to_string();
    out.push('…');
    out
}

pub fn compile_effective_governance_policy_pure(
    workspace_id: &str,
    policy_revision: i64,
    inputs: &[ResolvedGovernanceBinding],
) -> Option<EffectiveGovernancePolicy> {
    compile_effective_governance_policy_with_workspace_context(
        workspace_id,
        policy_revision,
        inputs,
        None,
        true,
    )
}

pub fn compile_effective_governance_policy_with_workspace_context(
    workspace_id: &str,
    policy_revision: i64,
    inputs: &[ResolvedGovernanceBinding],
    auto_review_override: Option<&WorkspaceAutoReviewOverride>,
    pds_enabled: bool,
) -> Option<EffectiveGovernancePolicy> {
    let mut ordered: Vec<&ResolvedGovernanceBinding> =
        inputs.iter().filter(|b| b.profile.enabled).collect();
    if ordered.is_empty() {
        return None;
    }
    ordered.sort_by(|a, b| {
        a.sort_order
            .cmp(&b.sort_order)
            .then_with(|| a.profile.slug.cmp(&b.profile.slug))
    });

    let mut source_profiles = Vec::with_capacity(ordered.len());
    let mut p0_invariants = Vec::new();
    let mut p0_seen = HashSet::new();
    let mut charter_rules = Vec::new();
    let mut charter_seen = HashSet::new();
    let mut preflight_checklist = Vec::new();
    let mut preflight_seen = HashSet::new();
    let mut profile_rules = Vec::new();
    let mut guard_rules = Vec::new();
    let mut guard_seen = HashSet::new();

    // Layer 2 (workspace extra_charter_rules) takes precedence over Layer 3 mounted profiles.
    let mut ws_override_charters = Vec::new();
    for binding in &ordered {
        for raw in &binding.extra_charter_rules {
            let trimmed = raw.trim();
            if !trimmed.is_empty() && charter_seen.insert(trimmed.to_ascii_lowercase()) {
                charter_rules.push(trimmed.to_string());
                ws_override_charters.push(trimmed.to_string());
            }
        }
    }
    if !ws_override_charters.is_empty() {
        profile_rules.push(EffectiveProfileRuleGroup {
            profile_slug: "workspace-override".to_string(),
            is_workspace_override: true,
            charter_rules: ws_override_charters,
            preflight_checklist: Vec::new(),
        });
    }

    let mut merged_blocking_p0 = false;
    let mut merged_blocking_p1 = false;
    let mut merged_p2_as_info = true;
    let mut merged_allow_lgtm = true;
    let mut merged_recheck_freeze = true;
    let mut merged_max_fix_rounds = GOVERNANCE_MAX_FIX_ROUNDS_LIMIT;
    let mut merged_auto_review_mode = AutoReviewMode::Off;
    let mut merged_auto_remediate_mode = AutoRemediateMode::BlockingOnly;
    let mut saw_explicit_remediate_off = false;
    let mut saw_explicit_all_findings = false;
    let mut merged_max_review_fix_rounds = 0u8;
    let mut merged_max_total_auto_rounds = 0u8;
    let mut merged_review_agent_profile: Option<String> = None;
    let mut merged_review_llm_endpoint_resource_id: Option<String> = None;
    let mut review_model_candidates: Vec<(Option<String>, Option<String>, Option<String>)> =
        Vec::new();
    let mut review_tier1_candidates: Vec<(Option<String>, Option<String>, Option<String>)> =
        Vec::new();
    let mut review_reverify_candidates: Vec<(Option<String>, Option<String>, Option<String>)> =
        Vec::new();
    let mut merged_diff_lines_threshold: Option<u32> = None;
    let mut merged_diff_files_threshold: Option<u32> = None;
    let mut merged_soft_timeout_secs: Option<u64> = None;
    let mut merged_sensitive_globs: Vec<String> = Vec::new();
    let mut sensitive_glob_seen = HashSet::new();

    for binding in &ordered {
        let spec = &binding.resolved_spec;
        let disabled_guards: HashSet<String> = binding
            .disabled_guard_rule_ids
            .iter()
            .map(|id| id.trim().to_ascii_lowercase())
            .collect();

        source_profiles.push(EffectiveProfileSourceSummary {
            profile_id: binding.profile.profile_id.clone(),
            slug: binding.profile.slug.clone(),
            name: binding.profile.name.clone(),
            category: binding.profile.category,
            revision: binding.resolved_revision,
            latest_revision: binding.profile.revision,
            version_mode: binding.version_mode,
            update_available: binding.version_mode == GovernanceVersionMode::PinnedRevision
                && binding.resolved_revision < binding.profile.revision,
        });

        for raw in &spec.p0_invariants {
            let trimmed = raw.trim();
            if !trimmed.is_empty()
                && p0_invariants.len() < GOVERNANCE_MAX_COMPILED_P0_INVARIANTS
                && p0_seen.insert(trimmed.to_ascii_lowercase())
            {
                p0_invariants.push(trimmed.to_string());
            }
        }

        let mut group_charter = Vec::new();
        for raw in &spec.charter_rules {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                group_charter.push(trimmed.to_string());
                if charter_seen.insert(trimmed.to_ascii_lowercase()) {
                    charter_rules.push(trimmed.to_string());
                }
            }
        }

        let mut group_preflight = Vec::new();
        for raw in &spec.preflight_checklist {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                group_preflight.push(trimmed.to_string());
                if preflight_seen.insert(trimmed.to_ascii_lowercase()) {
                    preflight_checklist.push(trimmed.to_string());
                }
            }
        }
        if !group_charter.is_empty() || !group_preflight.is_empty() {
            profile_rules.push(EffectiveProfileRuleGroup {
                profile_slug: binding.profile.slug.clone(),
                is_workspace_override: false,
                charter_rules: group_charter,
                preflight_checklist: group_preflight,
            });
        }

        let override_map: std::collections::HashMap<String, &WorkspaceGuardRuleOverride> = binding
            .guard_overrides
            .iter()
            .map(|ov| (ov.rule_id.trim().to_ascii_lowercase(), ov))
            .collect();
        for rule in &spec.guard_rules {
            let rule_key = rule.rule_id.trim().to_ascii_lowercase();
            if disabled_guards.contains(&rule_key) {
                continue;
            }
            if guard_seen.insert(rule_key.clone()) {
                let mut eff_rule = EffectiveGuardRule {
                    rule_id: rule_key.clone(),
                    name: rule.name.trim().to_string(),
                    source_profile_id: binding.profile.profile_id.clone(),
                    source_profile_slug: binding.profile.slug.clone(),
                    file_globs: rule
                        .file_globs
                        .iter()
                        .map(|g| g.trim().to_string())
                        .filter(|g| !g.is_empty())
                        .collect(),
                    cwd_scope: rule.cwd_scope,
                    repo_selector: if rule.cwd_scope == GuardCwdScope::DataRepo {
                        rule.repo_selector
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty() && *s != "*")
                            .map(str::to_string)
                    } else {
                        None
                    },
                    repo_marker_files: if rule.cwd_scope == GuardCwdScope::Workspace {
                        Vec::new()
                    } else {
                        normalize_repo_marker_files(&rule.repo_marker_files)
                    },
                    command: rule.command.trim().to_string(),
                    enforcement: rule.enforcement,
                    auto_run: rule.auto_run,
                    timeout_secs: rule.timeout_secs,
                    platforms: rule
                        .platforms
                        .iter()
                        .map(|p| p.trim().to_ascii_lowercase())
                        .filter(|p| !p.is_empty())
                        .collect(),
                    required_tools: normalize_required_tools_list(&rule.required_tools),
                    covers_rule_tags: rule
                        .covers_rule_tags
                        .iter()
                        .map(|t| t.trim().to_ascii_lowercase())
                        .filter(|t| !t.is_empty())
                        .collect(),
                };
                if let Some(ov) = override_map.get(&rule_key) {
                    if let Some(ref sel) = ov.repo_selector {
                        let s = sel.trim();
                        eff_rule.repo_selector = (!s.is_empty() && s != "*").then(|| s.to_string());
                    }
                    if let Some(ref globs) = ov.file_globs {
                        eff_rule.file_globs = globs
                            .iter()
                            .map(|g| g.trim().to_string())
                            .filter(|g| !g.is_empty())
                            .collect();
                    }
                    if let Some(ref markers) = ov.repo_marker_files {
                        eff_rule.repo_marker_files = normalize_repo_marker_files(markers);
                    }
                    if let Some(ref cmd) = ov.command {
                        let c = cmd.trim();
                        if !c.is_empty() {
                            eff_rule.command = c.to_string();
                        }
                    }
                    if let Some(enf) = ov.enforcement {
                        eff_rule.enforcement = enf;
                    }
                    if let Some(ar) = ov.auto_run {
                        eff_rule.auto_run = ar;
                    }
                    if let Some(ts) = ov.timeout_secs {
                        eff_rule.timeout_secs =
                            ts.clamp(GOVERNANCE_MIN_TIMEOUT_SECS, GOVERNANCE_MAX_TIMEOUT_SECS);
                    }
                }
                if eff_rule.cwd_scope != GuardCwdScope::DataRepo {
                    eff_rule.repo_selector = None;
                }
                if eff_rule.cwd_scope == GuardCwdScope::Workspace {
                    eff_rule.repo_marker_files.clear();
                }
                guard_rules.push(eff_rule);
            }
        }
        for rule in &binding.extra_guard_rules {
            let rule_key = rule.rule_id.trim().to_ascii_lowercase();
            if disabled_guards.contains(&rule_key) {
                continue;
            }
            if guard_seen.insert(rule_key.clone()) {
                guard_rules.push(EffectiveGuardRule {
                    rule_id: rule_key,
                    name: rule.name.trim().to_string(),
                    source_profile_id: binding.profile.profile_id.clone(),
                    source_profile_slug: format!("workspace:{}", binding.profile.slug),
                    file_globs: rule
                        .file_globs
                        .iter()
                        .map(|g| g.trim().to_string())
                        .filter(|g| !g.is_empty())
                        .collect(),
                    cwd_scope: rule.cwd_scope,
                    repo_selector: if rule.cwd_scope == GuardCwdScope::DataRepo {
                        rule.repo_selector
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty() && *s != "*")
                            .map(str::to_string)
                    } else {
                        None
                    },
                    repo_marker_files: if rule.cwd_scope == GuardCwdScope::Workspace {
                        Vec::new()
                    } else {
                        normalize_repo_marker_files(&rule.repo_marker_files)
                    },
                    command: rule.command.trim().to_string(),
                    enforcement: rule.enforcement,
                    auto_run: rule.auto_run,
                    timeout_secs: rule.timeout_secs,
                    platforms: rule
                        .platforms
                        .iter()
                        .map(|p| p.trim().to_ascii_lowercase())
                        .filter(|p| !p.is_empty())
                        .collect(),
                    required_tools: normalize_required_tools_list(&rule.required_tools),
                    covers_rule_tags: rule
                        .covers_rule_tags
                        .iter()
                        .map(|t| t.trim().to_ascii_lowercase())
                        .filter(|t| !t.is_empty())
                        .collect(),
                });
            }
        }

        for sev in &spec.review_policy.blocking_severities {
            match sev.trim().to_ascii_uppercase().as_str() {
                "P0" => merged_blocking_p0 = true,
                "P1" => merged_blocking_p1 = true,
                _ => {}
            }
        }
        merged_p2_as_info &= spec.review_policy.p2_as_info;
        merged_allow_lgtm &= spec.review_policy.allow_lgtm;
        merged_recheck_freeze &= spec.review_policy.recheck_scope_freeze;
        merged_max_fix_rounds = merged_max_fix_rounds.min(spec.review_policy.max_fix_rounds);
        if spec.review_policy.auto_review_mode.strictness_rank()
            > merged_auto_review_mode.strictness_rank()
        {
            merged_auto_review_mode = spec.review_policy.auto_review_mode;
        }
        match spec.review_policy.auto_remediate_mode {
            AutoRemediateMode::Off => saw_explicit_remediate_off = true,
            AutoRemediateMode::AllFindings => saw_explicit_all_findings = true,
            AutoRemediateMode::BlockingOnly => {}
        }
        merged_max_review_fix_rounds = merge_optional_round_cap(
            merged_max_review_fix_rounds,
            spec.review_policy.max_review_fix_rounds,
            GOVERNANCE_MAX_REVIEW_FIX_ROUNDS_LIMIT,
        );
        merged_max_total_auto_rounds = merge_optional_round_cap(
            merged_max_total_auto_rounds,
            spec.review_policy.max_total_auto_rounds,
            GOVERNANCE_MAX_TOTAL_AUTO_ROUNDS_LIMIT,
        );
        if merged_review_agent_profile.is_none()
            && let Some(profile) = spec
                .review_policy
                .review_agent_profile
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            merged_review_agent_profile = Some(profile.to_string());
        }
        if merged_review_llm_endpoint_resource_id.is_none()
            && let Some(ep_id) = spec
                .review_policy
                .review_llm_endpoint_resource_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            merged_review_llm_endpoint_resource_id = Some(ep_id.to_string());
        }
        let spec_profile = spec
            .review_policy
            .review_agent_profile
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let spec_model = spec
            .review_policy
            .review_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let spec_thought = spec
            .review_policy
            .review_thought_level
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if spec_model.is_some() || spec_thought.is_some() {
            review_model_candidates.push((spec_profile.clone(), spec_model, spec_thought));
        }
        let spec_t1_model = spec
            .review_policy
            .review_tier1_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let spec_t1_thought = spec
            .review_policy
            .review_tier1_thought_level
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if spec_t1_model.is_some() || spec_t1_thought.is_some() {
            review_tier1_candidates.push((spec_profile.clone(), spec_t1_model, spec_t1_thought));
        }
        let spec_rev_model = spec
            .review_policy
            .review_reverify_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let spec_rev_thought = spec
            .review_policy
            .review_reverify_thought_level
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if spec_rev_model.is_some() || spec_rev_thought.is_some() {
            review_reverify_candidates.push((spec_profile, spec_rev_model, spec_rev_thought));
        }
        if spec.review_policy.diff_lines_threshold > 0 {
            let clamped = spec
                .review_policy
                .diff_lines_threshold
                .max(GOVERNANCE_MIN_DIFF_LINES_THRESHOLD);
            merged_diff_lines_threshold = Some(
                merged_diff_lines_threshold
                    .map(|cur| cur.min(clamped))
                    .unwrap_or(clamped),
            );
        }
        if spec.review_policy.diff_files_threshold > 0 {
            let clamped = spec
                .review_policy
                .diff_files_threshold
                .max(GOVERNANCE_MIN_DIFF_FILES_THRESHOLD);
            merged_diff_files_threshold = Some(
                merged_diff_files_threshold
                    .map(|cur| cur.min(clamped))
                    .unwrap_or(clamped),
            );
        }
        let st = spec
            .review_policy
            .review_cycle_soft_timeout_secs
            .min(GOVERNANCE_MAX_REVIEW_CYCLE_SOFT_TIMEOUT_SECS);
        if st > 0 {
            merged_soft_timeout_secs = Some(
                merged_soft_timeout_secs
                    .map(|cur| cur.min(st))
                    .unwrap_or(st),
            );
        }
        for glob in &spec.review_policy.sensitive_path_globs {
            let g = normalize_glob_or_rel_path(glob);
            if !g.is_empty()
                && merged_sensitive_globs.len() < GOVERNANCE_MAX_SENSITIVE_PATH_GLOBS
                && sensitive_glob_seen.insert(g.clone())
            {
                merged_sensitive_globs.push(g);
            }
        }
    }

    if saw_explicit_remediate_off {
        merged_auto_remediate_mode = AutoRemediateMode::Off;
    } else if saw_explicit_all_findings {
        merged_auto_remediate_mode = AutoRemediateMode::AllFindings;
    }

    let mut blocking_severities = Vec::new();
    if merged_blocking_p0 || (!merged_blocking_p0 && !merged_blocking_p1) {
        blocking_severities.push("P0".to_string());
    }
    if merged_blocking_p1 || !merged_blocking_p0 {
        blocking_severities.push("P1".to_string());
    }

    let resolve_paired_model = |candidates: Vec<(
        Option<String>,
        Option<String>,
        Option<String>,
    )>|
     -> (Option<String>, Option<String>) {
        let mut merged_model: Option<String> = None;
        let mut merged_thought: Option<String> = None;
        let mut fallback_thought: Option<String> = None;
        for (spec_profile, spec_model, spec_thought) in candidates {
            let profile_compatible = match merged_review_agent_profile.as_deref() {
                Some(mp) => spec_profile
                    .as_deref()
                    .is_some_and(|sp| sp.eq_ignore_ascii_case(mp)),
                None => true,
            };
            if !profile_compatible {
                continue;
            }
            if merged_model.is_none() {
                if let Some(model) = spec_model {
                    merged_model = Some(model);
                    merged_thought = spec_thought;
                } else if fallback_thought.is_none() && spec_thought.is_some() {
                    fallback_thought = spec_thought;
                }
            }
        }
        let out_thought = if merged_model.is_some() {
            merged_thought
        } else {
            fallback_thought
        };
        (merged_model, out_thought)
    };
    let (merged_review_model, merged_review_thought_level) =
        resolve_paired_model(review_model_candidates);
    let (merged_review_tier1_model, merged_review_tier1_thought_level) =
        resolve_paired_model(review_tier1_candidates);
    let (merged_review_reverify_model, merged_review_reverify_thought_level) =
        resolve_paired_model(review_reverify_candidates);

    let base_review_policy = GovernanceReviewPolicy {
        blocking_severities,
        p2_as_info: merged_p2_as_info,
        allow_lgtm: merged_allow_lgtm,
        max_fix_rounds: merged_max_fix_rounds.min(GOVERNANCE_MAX_FIX_ROUNDS_LIMIT),
        recheck_scope_freeze: merged_recheck_freeze,
        auto_review_mode: merged_auto_review_mode,
        auto_remediate_mode: merged_auto_remediate_mode,
        max_review_fix_rounds: merged_max_review_fix_rounds
            .min(GOVERNANCE_MAX_REVIEW_FIX_ROUNDS_LIMIT),
        max_total_auto_rounds: merged_max_total_auto_rounds
            .min(GOVERNANCE_MAX_TOTAL_AUTO_ROUNDS_LIMIT),
        review_agent_profile: merged_review_agent_profile,
        review_llm_endpoint_resource_id: merged_review_llm_endpoint_resource_id,
        review_model: merged_review_model,
        review_thought_level: merged_review_thought_level,
        review_tier1_model: merged_review_tier1_model,
        review_tier1_thought_level: merged_review_tier1_thought_level,
        review_reverify_model: merged_review_reverify_model,
        review_reverify_thought_level: merged_review_reverify_thought_level,
        diff_lines_threshold: merged_diff_lines_threshold
            .unwrap_or(GOVERNANCE_DEFAULT_DIFF_LINES_THRESHOLD),
        diff_files_threshold: merged_diff_files_threshold
            .unwrap_or(GOVERNANCE_DEFAULT_DIFF_FILES_THRESHOLD),
        sensitive_path_globs: merged_sensitive_globs,
        review_cycle_soft_timeout_secs: merged_soft_timeout_secs
            .unwrap_or(GOVERNANCE_DEFAULT_REVIEW_CYCLE_SOFT_TIMEOUT_SECS),
    };
    let review_policy =
        base_review_policy.apply_workspace_auto_review_override(auto_review_override);
    if !pds_enabled {
        for rule in &mut guard_rules {
            if rule.cwd_scope == GuardCwdScope::DataRepo && !rule.file_globs.is_empty() {
                rule.cwd_scope = GuardCwdScope::DataRoot;
            }
        }
    }

    let mut covered_tags: Vec<(String, String)> = Vec::new();
    for rule in &guard_rules {
        if rule.enforcement == GuardEnforcementMode::Required && rule.auto_run {
            for tag in &rule.covers_rule_tags {
                let norm = tag.trim().to_ascii_lowercase();
                if !norm.is_empty() {
                    covered_tags.push((norm, rule.rule_id.clone()));
                }
            }
        }
    }
    let find_subsuming = |text: &str| -> Option<(String, String)> {
        if covered_tags.is_empty() {
            return None;
        }
        let low = text.to_ascii_lowercase();
        for (tag, rule_id) in &covered_tags {
            let bracketed = format!("[tag:{tag}]");
            if low.contains(&bracketed) || low.contains(tag.as_str()) {
                return Some((rule_id.clone(), tag.clone()));
            }
        }
        None
    };
    let mut guard_subsumed: Vec<SubsumedGovernanceRule> = Vec::new();
    let mut subsumed_text_keys: HashSet<String> = HashSet::new();
    if !covered_tags.is_empty() {
        for r in &charter_rules {
            if let Some((rule_id, tag)) = find_subsuming(r)
                && subsumed_text_keys.insert(r.to_ascii_lowercase())
            {
                guard_subsumed.push(SubsumedGovernanceRule {
                    text: r.clone(),
                    source_kind: "CHARTER_RULE".to_string(),
                    subsumed_by_rule_id: rule_id,
                    matched_tag: tag,
                });
            }
        }
        for r in &preflight_checklist {
            if let Some((rule_id, tag)) = find_subsuming(r)
                && subsumed_text_keys.insert(r.to_ascii_lowercase())
            {
                guard_subsumed.push(SubsumedGovernanceRule {
                    text: r.clone(),
                    source_kind: "PREFLIGHT_CHECK".to_string(),
                    subsumed_by_rule_id: rule_id,
                    matched_tag: tag,
                });
            }
        }
        for g in &mut profile_rules {
            g.charter_rules
                .retain(|r| !subsumed_text_keys.contains(&r.to_ascii_lowercase()));
            g.preflight_checklist
                .retain(|r| !subsumed_text_keys.contains(&r.to_ascii_lowercase()));
        }
        profile_rules.retain(|g| !g.charter_rules.is_empty() || !g.preflight_checklist.is_empty());
    }

    let active_charter_rules: Vec<String> = charter_rules
        .iter()
        .filter(|r| !subsumed_text_keys.contains(&r.to_ascii_lowercase()))
        .cloned()
        .collect();
    let active_preflight_checklist: Vec<String> = preflight_checklist
        .iter()
        .filter(|r| !subsumed_text_keys.contains(&r.to_ascii_lowercase()))
        .cloned()
        .collect();

    let t0_compiled_anchor = build_t0_compiled_anchor(
        policy_revision,
        &source_profiles,
        &p0_invariants,
        &profile_rules,
        &active_charter_rules,
        &active_preflight_checklist,
        &review_policy,
        &guard_rules,
    );

    let mut policy = EffectiveGovernancePolicy {
        workspace_id: workspace_id.to_string(),
        policy_revision,
        compiled_hash: String::new(),
        t0_compiled_anchor,
        source_profiles,
        p0_invariants,
        charter_rules,
        preflight_checklist,
        guard_subsumed,
        profile_rules,
        review_policy,
        guard_rules,
        materializations: Vec::new(),
    };
    policy.compiled_hash = compute_effective_policy_hash(&policy);
    policy.materializations = build_runtime_materializations(
        workspace_id,
        policy_revision,
        &policy.compiled_hash,
        &ordered,
        &policy.source_profiles,
        &policy.p0_invariants,
        &policy.charter_rules,
        &policy.preflight_checklist,
        &policy.guard_subsumed,
        &policy.review_policy,
        &policy.guard_rules,
    );
    Some(policy)
}

fn format_t0_compiled_anchor_with_items(
    policy_revision: i64,
    sources: &[EffectiveProfileSourceSummary],
    p0_invariants: &[String],
    ordered_items: &[String],
    review_policy: &GovernanceReviewPolicy,
    guard_rules: &[EffectiveGuardRule],
    include_playbook_hint: bool,
) -> String {
    let slugs: Vec<String> = sources
        .iter()
        .map(|s| s.slug.trim_end_matches("-engineering").to_string())
        .collect();
    let header = format!(
        "[T0 Policy (rev={} · {})]",
        policy_revision,
        slugs.join(",")
    );

    let p0_part = if p0_invariants.is_empty() {
        String::new()
    } else {
        let joined: Vec<String> = p0_invariants
            .iter()
            .take(GOVERNANCE_MAX_COMPILED_P0_INVARIANTS)
            .enumerate()
            .map(|(i, s)| format!("{}) {}", i + 1, s.trim()))
            .collect();
        format!(" P0: {}", joined.join(" "))
    };

    let raw_check_items: Vec<String> = ordered_items
        .iter()
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty())
        .collect();
    let total_check_items = raw_check_items.len();
    let check_items: Vec<String> = raw_check_items
        .into_iter()
        .take(8)
        .enumerate()
        .map(|(idx, full)| format!("{}) {full}", idx + 1))
        .collect();

    let stop_rule = format!(
        " | StopRule: block={}; {}; {}; maxFix={}",
        review_policy.blocking_severities.join("/"),
        if review_policy.p2_as_info {
            "P2=INFO"
        } else {
            "P2=note"
        },
        if review_policy.allow_lgtm {
            "LGTM可收口"
        } else {
            "严格复核"
        },
        review_policy.max_fix_rounds
    );

    let auto_guards: Vec<&EffectiveGuardRule> = guard_rules.iter().filter(|r| r.auto_run).collect();
    let req_cnt = auto_guards
        .iter()
        .filter(|r| matches!(r.enforcement, GuardEnforcementMode::Required))
        .count();
    let adv_cnt = auto_guards.len().saturating_sub(req_cnt);
    let guard_part = if auto_guards.is_empty() {
        String::new()
    } else if adv_cnt > 0 {
        format!(
            " | AutoGuards: {}({req_cnt}R/{adv_cnt}A)",
            auto_guards.len()
        )
    } else {
        format!(" | AutoGuards: {}({req_cnt}R)", auto_guards.len())
    };

    let tail = format!("{stop_rule}{guard_part}");
    let essential = format!("{header}{p0_part}{tail}");
    let max_budget = if p0_invariants.is_empty() {
        GOVERNANCE_T0_ANCHOR_MAX_CHARS
    } else {
        GOVERNANCE_T0_ANCHOR_MAX_CHARS
            .max(essential.chars().count())
            .min(GOVERNANCE_T0_P0_HARD_MAX_CHARS)
    };
    if !check_items.is_empty() {
        for k in (1..=check_items.len()).rev() {
            let folded = total_check_items.saturating_sub(k);
            if folded > 0 && include_playbook_hint {
                let hint_suffix = format!(" (+{folded}; see _effective_playbook.md)");
                let candidate_hint = format!(
                    "{header}{p0_part} SelfCheck: {}{hint_suffix}{tail}",
                    check_items[..k].join(" ")
                );
                if candidate_hint.chars().count() <= max_budget {
                    return candidate_hint;
                }
            }
            let suffix = if folded > 0 {
                format!(" (+{folded})")
            } else {
                String::new()
            };
            let candidate = format!(
                "{header}{p0_part} SelfCheck: {}{suffix}{tail}",
                check_items[..k].join(" ")
            );
            if candidate.chars().count() <= max_budget {
                return candidate;
            }
        }
    }

    if essential.chars().count() <= max_budget {
        return essential;
    }
    if !p0_invariants.is_empty() {
        let p0_only = format!("{header}{p0_part}");
        if p0_only.chars().count() <= GOVERNANCE_T0_P0_HARD_MAX_CHARS {
            return p0_only;
        }
    }

    let base = format!("{header}{stop_rule}");
    let base_len = base.chars().count();
    let trimmed_guard_src = guard_part.trim_start();
    if base_len + 2 < GOVERNANCE_T0_ANCHOR_MAX_CHARS && !trimmed_guard_src.is_empty() {
        let rem = GOVERNANCE_T0_ANCHOR_MAX_CHARS - base_len - 1;
        let trimmed_guards = truncate_chars_clean(trimmed_guard_src, rem);
        if !trimmed_guards.is_empty() {
            return format!("{base} {trimmed_guards}");
        }
    }

    truncate_chars_clean(&base, GOVERNANCE_T0_ANCHOR_MAX_CHARS)
}

fn round_robin_rule_groups<'a, I>(
    groups: I,
    pick: impl Fn(&'a EffectiveProfileRuleGroup) -> &'a [String],
    push_unique: &mut impl FnMut(&str),
) where
    I: IntoIterator<Item = &'a EffectiveProfileRuleGroup>,
{
    let lists: Vec<&'a [String]> = groups.into_iter().map(pick).collect();
    let max_len = lists.iter().map(|l| l.len()).max().unwrap_or(0);
    for idx in 0..max_len {
        for list in &lists {
            if let Some(item) = list.get(idx) {
                push_unique(item);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_t0_compiled_anchor(
    policy_revision: i64,
    sources: &[EffectiveProfileSourceSummary],
    p0_invariants: &[String],
    profile_rules: &[EffectiveProfileRuleGroup],
    charter_rules: &[String],
    preflight_checklist: &[String],
    review_policy: &GovernanceReviewPolicy,
    guard_rules: &[EffectiveGuardRule],
) -> String {
    let mut ordered_items: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    let mut push_unique = |raw: &str| {
        let t = raw.trim();
        if !t.is_empty() && seen.insert(t.to_ascii_lowercase()) {
            ordered_items.push(t.to_string());
        }
    };
    if !profile_rules.is_empty() {
        for g in profile_rules.iter().filter(|g| g.is_workspace_override) {
            for r in &g.charter_rules {
                push_unique(r);
            }
        }
        round_robin_rule_groups(
            profile_rules.iter().filter(|g| !g.is_workspace_override),
            |g| g.charter_rules.as_slice(),
            &mut push_unique,
        );
        for g in profile_rules.iter().filter(|g| g.is_workspace_override) {
            for r in &g.preflight_checklist {
                push_unique(r);
            }
        }
        round_robin_rule_groups(
            profile_rules.iter().filter(|g| !g.is_workspace_override),
            |g| g.preflight_checklist.as_slice(),
            &mut push_unique,
        );
    } else {
        for r in charter_rules.iter().chain(preflight_checklist.iter()) {
            push_unique(r);
        }
    }
    format_t0_compiled_anchor_with_items(
        policy_revision,
        sources,
        p0_invariants,
        &ordered_items,
        review_policy,
        guard_rules,
        false,
    )
}

pub fn build_context_aware_t0_policy_anchor(
    policy: &EffectiveGovernancePolicy,
    active_profile_slugs: &[String],
    include_playbook_hint: bool,
) -> String {
    if policy.profile_rules.is_empty() && policy.p0_invariants.is_empty() {
        return truncate_chars_clean(&policy.t0_compiled_anchor, GOVERNANCE_T0_ANCHOR_MAX_CHARS);
    }
    let active_set: HashSet<String> = active_profile_slugs
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let is_active = |g: &EffectiveProfileRuleGroup| -> bool {
        let slug_low = g.profile_slug.trim().to_ascii_lowercase();
        active_set.contains(&slug_low)
            || active_set.contains(slug_low.trim_end_matches("-engineering"))
    };
    let mut ordered = Vec::new();
    let mut seen = HashSet::new();
    let mut push_unique = |raw: &str| {
        let t = raw.trim();
        if !t.is_empty() && seen.insert(t.to_ascii_lowercase()) {
            ordered.push(t.to_string());
        }
    };
    for g in policy
        .profile_rules
        .iter()
        .filter(|g| g.is_workspace_override)
    {
        for r in &g.charter_rules {
            push_unique(r);
        }
    }
    round_robin_rule_groups(
        policy
            .profile_rules
            .iter()
            .filter(|g| !g.is_workspace_override && is_active(g)),
        |g| g.charter_rules.as_slice(),
        &mut push_unique,
    );
    round_robin_rule_groups(
        policy
            .profile_rules
            .iter()
            .filter(|g| !g.is_workspace_override && !is_active(g)),
        |g| g.charter_rules.as_slice(),
        &mut push_unique,
    );
    round_robin_rule_groups(
        policy
            .profile_rules
            .iter()
            .filter(|g| g.is_workspace_override || is_active(g)),
        |g| g.preflight_checklist.as_slice(),
        &mut push_unique,
    );
    round_robin_rule_groups(
        policy
            .profile_rules
            .iter()
            .filter(|g| !g.is_workspace_override && !is_active(g)),
        |g| g.preflight_checklist.as_slice(),
        &mut push_unique,
    );
    format_t0_compiled_anchor_with_items(
        policy.policy_revision,
        &policy.source_profiles,
        &policy.p0_invariants,
        &ordered,
        &policy.review_policy,
        &policy.guard_rules,
        include_playbook_hint,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_runtime_materializations(
    workspace_id: &str,
    policy_revision: i64,
    compiled_hash: &str,
    ordered: &[&ResolvedGovernanceBinding],
    sources: &[EffectiveProfileSourceSummary],
    p0_invariants: &[String],
    charter_rules: &[String],
    preflight_checklist: &[String],
    guard_subsumed: &[SubsumedGovernanceRule],
    review_policy: &GovernanceReviewPolicy,
    guard_rules: &[EffectiveGuardRule],
) -> Vec<ProfileRuntimeMaterialization> {
    let mut out = Vec::with_capacity(ordered.len() + 2);
    let subsumed_keys: HashSet<String> = guard_subsumed
        .iter()
        .map(|s| s.text.to_ascii_lowercase())
        .collect();
    let active_charter: Vec<String> = charter_rules
        .iter()
        .filter(|r| !subsumed_keys.contains(&r.to_ascii_lowercase()))
        .cloned()
        .collect();
    let active_preflight: Vec<String> = preflight_checklist
        .iter()
        .filter(|r| !subsumed_keys.contains(&r.to_ascii_lowercase()))
        .cloned()
        .collect();

    let mut effective_md = String::new();
    effective_md.push_str(&format!(
        "# Effective Governance Playbook (workspace: {workspace_id}, policy_revision: {policy_revision})\n\n"
    ));
    effective_md.push_str("> Managed by TaskFlow Control. Read-only runtime file under `<tmp_dir>/runtime/profiles/`.\n\n");
    effective_md.push_str("## Mounted Profiles\n");
    for src in sources {
        effective_md.push_str(&format!(
            "- `{}` ({}) — rev.{} (latest rev.{}, mode: {})\n",
            src.slug,
            src.name,
            src.revision,
            src.latest_revision,
            src.version_mode.as_str()
        ));
    }
    if !p0_invariants.is_empty() {
        effective_md.push_str("\n## P0 Invariants (Always Enforced)\n");
        for inv in p0_invariants {
            effective_md.push_str(&format!("- [P0] {inv}\n"));
        }
    }
    if !active_charter.is_empty() {
        effective_md.push_str("\n## Merged T0 Charter Rules\n");
        for rule in &active_charter {
            effective_md.push_str(&format!("- {rule}\n"));
        }
    }
    if !active_preflight.is_empty() {
        effective_md.push_str("\n## Preflight Self-Check Checklist\n");
        for item in &active_preflight {
            effective_md.push_str(&format!("- [ ] {item}\n"));
        }
    }
    if !guard_subsumed.is_empty() {
        effective_md.push_str("\n## Guard-Subsumed Rules (Enforced by REQUIRED Guards)\n");
        for sub in guard_subsumed {
            effective_md.push_str(&format!(
                "- [{}] {} *(subsumed by `{}` via tag `{}`)*\n",
                sub.source_kind, sub.text, sub.subsumed_by_rule_id, sub.matched_tag
            ));
        }
    }
    effective_md.push_str("\n## Effective Stop Policy\n");
    effective_md.push_str(&format!(
        "- Blocking severities: {}\n- P2 treated as INFO (excluded from open_items): {}\n- Harvest open_items[] scope: technical P0/P1 gaps only (keep user approval / plan-choice / deploy options in prose, not open_items[])\n- Allow direct LGTM close: {}\n- Max auto fix rounds (Guard): {}\n- Recheck scope freeze: {}\n- Auto independent review mode: {}\n- Auto review remediate mode: {}\n- Max review auto-remediate rounds: {}\n- Shared max total auto rounds (Guard+Review): {}\n- Review model override: {}\n- Risky trigger thresholds: lines >= {}, files >= {}\n",
        review_policy.blocking_severities.join(", "),
        review_policy.p2_as_info,
        review_policy.allow_lgtm,
        review_policy.max_fix_rounds,
        review_policy.recheck_scope_freeze,
        review_policy.auto_review_mode.as_str(),
        review_policy.auto_remediate_mode.as_str(),
        review_policy.max_review_fix_rounds,
        review_policy.max_total_auto_rounds,
        review_policy.review_model.as_deref().unwrap_or("(follow workspace)"),
        review_policy.diff_lines_threshold,
        review_policy.diff_files_threshold
    ));
    if !guard_rules.is_empty() {
        effective_md.push_str("\n## Guard Rules\n");
        for rule in guard_rules {
            let globs = if rule.file_globs.is_empty() {
                "*".to_string()
            } else {
                rule.file_globs.join(", ")
            };
            let tools_suffix = if rule.required_tools.is_empty() {
                String::new()
            } else {
                format!(", required_tools: [{}]", rule.required_tools.join(", "))
            };
            let selector_suffix = rule
                .repo_selector
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|s| format!(", repo_selector: `{s}`"))
                .unwrap_or_default();
            let marker_suffix = if rule.repo_marker_files.is_empty() {
                String::new()
            } else {
                format!(", markers: [{}]", rule.repo_marker_files.join(", "))
            };
            effective_md.push_str(&format!(
                "- `{}` [{}] (profile: `{}`, scope: {}, globs: `{}`{selector_suffix}{marker_suffix}{tools_suffix}): `{}`\n",
                rule.rule_id,
                rule.enforcement.as_str(),
                rule.source_profile_slug,
                rule.cwd_scope.as_str(),
                globs,
                rule.command
            ));
        }
    }

    let pb_lines: Vec<&str> = effective_md.lines().collect();
    let mut raw_secs: Vec<(String, usize)> = Vec::new();
    for (idx, line) in pb_lines.iter().enumerate() {
        if let Some(rest) = line.strip_prefix("## ") {
            let title = rest.trim();
            if !title.is_empty() {
                raw_secs.push((title.to_string(), idx));
            }
        }
    }
    let sections: Vec<EffectivePolicyIndexSection> = raw_secs
        .iter()
        .enumerate()
        .map(|(i, (title, start_idx))| {
            let end_excl = raw_secs
                .get(i + 1)
                .map(|(_, next_idx)| *next_idx)
                .unwrap_or(pb_lines.len());
            EffectivePolicyIndexSection {
                title: title.clone(),
                start_line: (*start_idx + 1) as u32,
                end_line: end_excl.max(*start_idx + 1).min(pb_lines.len()) as u32,
            }
        })
        .collect();
    let policy_index = EffectivePolicyIndex {
        schema_version: "1".to_string(),
        workspace_id: workspace_id.to_string(),
        policy_revision,
        compiled_hash: compiled_hash.to_string(),
        p0_invariants: p0_invariants.to_vec(),
        active_charter_rules: active_charter,
        active_preflight_checklist: active_preflight,
        guard_subsumed: guard_subsumed.to_vec(),
        guard_rule_ids: guard_rules.iter().map(|r| r.rule_id.clone()).collect(),
        sections,
    };
    let policy_index_json = serde_json::to_string_pretty(&policy_index).unwrap_or_default();

    out.push(ProfileRuntimeMaterialization {
        rel_path: "_effective_playbook.md".to_string(),
        content_markdown: effective_md,
    });
    out.push(ProfileRuntimeMaterialization {
        rel_path: GOVERNANCE_POLICY_INDEX_FILENAME.to_string(),
        content_markdown: policy_index_json,
    });

    for binding in ordered {
        let p = &binding.profile;
        let spec = &binding.resolved_spec;
        let mut md = format!(
            "# {} (`{}` · rev.{})\n\n",
            p.name, p.slug, binding.resolved_revision
        );
        if !p.description.trim().is_empty() {
            md.push_str(&format!("{}\n\n", p.description.trim()));
        }
        if !spec.charter_rules.is_empty() {
            md.push_str("## Charter Rules\n");
            for r in &spec.charter_rules {
                md.push_str(&format!("- {}\n", r.trim()));
            }
            md.push('\n');
        }
        if !spec.preflight_checklist.is_empty() {
            md.push_str("## Preflight Checklist\n");
            for item in &spec.preflight_checklist {
                md.push_str(&format!("- [ ] {}\n", item.trim()));
            }
            md.push('\n');
        }
        if !spec.playbook_markdown.trim().is_empty() {
            md.push_str("## Playbook\n");
            md.push_str(spec.playbook_markdown.trim());
            md.push('\n');
        }
        out.push(ProfileRuntimeMaterialization {
            rel_path: format!("{}.md", p.slug),
            content_markdown: md,
        });
    }

    out
}

fn compute_effective_policy_hash(policy: &EffectiveGovernancePolicy) -> String {
    let payload = serde_json::json!({
        "workspace_id": policy.workspace_id,
        "policy_revision": policy.policy_revision,
        "t0_compiled_anchor": policy.t0_compiled_anchor,
        "source_profiles": policy.source_profiles,
        "p0_invariants": policy.p0_invariants,
        "charter_rules": policy.charter_rules,
        "preflight_checklist": policy.preflight_checklist,
        "guard_subsumed": policy.guard_subsumed,
        "profile_rules": policy.profile_rules,
        "review_policy": policy.review_policy,
        "guard_rules": policy.guard_rules,
    });
    let bytes = serde_json::to_vec(&payload).unwrap_or_default();
    let digest = Sha256::digest(&bytes);
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

fn contains_ascii_word_ci(haystack_upper: &str, needle_upper: &str) -> bool {
    if needle_upper.is_empty() {
        return false;
    }
    let h = haystack_upper.as_bytes();
    let n = needle_upper.as_bytes();
    let mut start = 0usize;
    while let Some(rel) = haystack_upper[start..].find(needle_upper) {
        let idx = start + rel;
        let before_ok = idx == 0 || !h[idx - 1].is_ascii_alphanumeric();
        let end = idx + n.len();
        let after_ok = end == h.len() || !h[end].is_ascii_alphanumeric();
        if before_ok && after_ok {
            return true;
        }
        start = idx + 1;
    }
    false
}

/// Reconciles `goal_alignment` with objective `review_verdict` and `severity_counts` so
/// contradictory `"PASS"` + `"NEEDS_FIX"` (or `p0 > 0 || p1 > 0`) cannot be emitted silently.
pub fn reconcile_harvest_goal_alignment(
    goal_alignment: Option<&str>,
    review_verdict: Option<&str>,
    severity_counts: Option<ReviewSeverityCounts>,
) -> Option<String> {
    let raw = goal_alignment?.trim();
    if raw.is_empty() {
        return None;
    }
    let normalized = match raw.to_ascii_uppercase().as_str() {
        "PASS" => "PASS",
        "INTENTIONAL_CHANGE" => "INTENTIONAL_CHANGE",
        "PARTIAL" => "PARTIAL",
        "BLOCKED" => "BLOCKED",
        _ => return None,
    };
    let verdict_upper = review_verdict.map(|v| v.trim().to_ascii_uppercase());
    let verdict_blocked = verdict_upper.as_deref() == Some("BLOCKED");
    let verdict_needs_fix = verdict_upper.as_deref() == Some("NEEDS_FIX");
    let has_blocking_sev = severity_counts.is_some_and(|c| c.p0 > 0 || c.p1 > 0);
    if matches!(normalized, "PASS" | "INTENTIONAL_CHANGE") {
        if verdict_blocked {
            return Some("BLOCKED".to_string());
        }
        if verdict_needs_fix || has_blocking_sev {
            return Some("PARTIAL".to_string());
        }
    }
    Some(normalized.to_string())
}

pub fn is_valid_release_tag_token(val: &str) -> bool {
    let val = val.trim();
    !val.is_empty()
        && val.len() <= 64
        && !val.starts_with('-')
        && !val.starts_with('/')
        && !val.ends_with('/')
        && !val.contains("..")
        && val
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '/' | '+' | '@'))
}

pub fn is_non_placeholder_release_tag(val: &str) -> bool {
    let val = val.trim();
    if !is_valid_release_tag_token(val) {
        return false;
    }
    let low = val.to_ascii_lowercase();
    !matches!(
        low.as_str(),
        "none"
            | "n/a"
            | "na"
            | "null"
            | "-"
            | "unchanged"
            | "unreleased"
            | "untagged"
            | "unpushed"
            | "unpublished"
            | "no-release"
            | "not-released"
            | "no_release"
            | "not_released"
            | "tbd"
            | "pending"
            | "wip"
            | "deferred"
            | "draft"
            | "unbumped"
            | "existing"
            | "无"
            | "暂无"
    )
}

fn strip_bullet_prefix(raw: &str) -> &str {
    let mut cur = raw.trim();
    loop {
        let before = cur;
        for bullet in ["- ", "* ", "• ", "· "] {
            if let Some(rest) = cur.strip_prefix(bullet) {
                cur = rest.trim_start();
            }
        }
        let digit_len = cur.bytes().take_while(|b| b.is_ascii_digit()).count();
        if digit_len > 0 {
            let after_digits = &cur[digit_len..];
            if let Some(rest) = after_digits
                .strip_prefix('.')
                .or_else(|| after_digits.strip_prefix('、'))
                .or_else(|| after_digits.strip_prefix(')'))
                .or_else(|| after_digits.strip_prefix('）'))
            {
                cur = rest.trim_start();
            }
        }
        if cur == before {
            break;
        }
    }
    cur
}

pub fn strip_open_item_leading_prefix(raw: &str) -> &str {
    let mut cur = raw.trim();
    loop {
        let before = cur;
        cur = strip_bullet_prefix(cur);
        if let Some(rest) = cur.strip_prefix('[')
            && let Some(end) = rest.find(']')
            && !rest[end + 1..].trim().is_empty()
        {
            cur = rest[end + 1..].trim_start();
        }
        if let Some(rest) = cur.strip_prefix('【')
            && let Some(end) = rest.find('】')
            && !rest[end + '】'.len_utf8()..].trim().is_empty()
        {
            cur = rest[end + '】'.len_utf8()..].trim_start();
        }
        if cur == before {
            break;
        }
    }
    cur
}

pub fn is_p2_or_info_open_item(item: &str) -> bool {
    let stripped = strip_bullet_prefix(item);
    if stripped.is_empty() {
        return false;
    }
    let upper = stripped.to_ascii_uppercase();
    // Never discard any item that also mentions P0 or P1 severity.
    if contains_ascii_word_ci(&upper, "P0") || contains_ascii_word_ci(&upper, "P1") {
        return false;
    }
    if upper.starts_with("[P2]")
        || upper.starts_with("P2:")
        || upper.starts_with("P2：")
        || upper.starts_with("P2-")
        || upper.starts_with("P2 ")
        || upper.starts_with("P2(")
        || stripped.starts_with("P2（")
        || stripped.starts_with("p2（")
        || upper.starts_with("(P2)")
        || stripped.starts_with("（P2）")
        || stripped.starts_with("（p2）")
        || upper.starts_with("[INFO]")
        || upper.starts_with("INFO:")
        || upper.starts_with("INFO：")
    {
        return true;
    }
    if !contains_ascii_word_ci(&upper, "P2") {
        return false;
    }
    let lower = stripped.to_ascii_lowercase();
    for tech in [
        "crash",
        "panic",
        "fail",
        "failed",
        "bug",
        "error",
        "regression",
        "unit test",
        "test",
    ] {
        if contains_ascii_word_ci(&lower, tech) {
            return false;
        }
    }
    if [
        "报错",
        "崩溃",
        "缺陷",
        "漏洞",
        "单测",
        "单元测试",
        "回归测试",
        "测试",
        "修复",
        "补齐",
        "实现",
    ]
    .iter()
    .any(|cn| stripped.contains(cn))
    {
        return false;
    }
    if contains_ascii_word_ci(&upper, "INFO")
        || stripped.contains("仅参考")
        || stripped.contains("非阻断")
        || stripped.contains("非阻塞")
        || stripped.contains("信息性")
    {
        return true;
    }
    [
        "p2 (optional)",
        "p2(optional)",
        "p2（可选）",
        "p2(可选)",
        "optional p2",
        "p2 optional",
        "可选 p2",
        "可选p2",
        "p2 可选",
        "p2可选",
    ]
    .iter()
    .any(|pat| lower.contains(pat))
}

pub fn filter_p2_info_open_items(items: Vec<String>, p2_as_info: bool) -> Vec<String> {
    if !p2_as_info {
        return items;
    }
    items
        .into_iter()
        .filter(|item| !is_p2_or_info_open_item(item))
        .collect()
}

fn contains_compound_actionable_clause(clean: &str, lower: &str) -> bool {
    const EN_GAPS: [&str; 10] = [
        "fix",
        "implement",
        "add",
        "update",
        "finish",
        "complete",
        "write",
        "refactor",
        "migrate",
        "test",
    ];
    const ZH_GAPS: [&str; 11] = [
        "修复", "实现", "补齐", "补充", "新增", "重构", "迁移", "单测", "测试", "回归", "报错",
    ];

    for sep in [
        ";",
        "；",
        "且需",
        "并补齐",
        "并修复",
        "并实现",
        "同时需",
        "以及补齐",
    ] {
        if let Some((_, tail)) = clean.split_once(sep) {
            let tail_trim = tail.trim();
            let tail_full = if matches!(
                sep,
                "且需" | "并补齐" | "并修复" | "并实现" | "同时需" | "以及补齐"
            ) {
                &clean[clean.find(sep).unwrap_or(0)..]
            } else {
                tail_trim
            };
            let tail_low = tail_full.to_ascii_lowercase();
            let tail_en_words: Vec<&str> = tail_low
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '-')
                .filter(|w| !w.is_empty())
                .collect();
            if ZH_GAPS.iter().any(|k| tail_full.contains(k))
                || tail_en_words.iter().any(|w| EN_GAPS.contains(w))
            {
                return true;
            }
        }
    }

    if let Some((_, tail_low)) = lower.split_once(" and ") {
        let tail_words: Vec<&str> = tail_low
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '-')
            .filter(|w| !w.is_empty())
            .collect();
        if tail_words.iter().any(|w| EN_GAPS.contains(w)) {
            return true;
        }
    }

    false
}

fn has_blocking_defect_or_work_signal(raw_clean: &str) -> bool {
    let raw_upper = raw_clean.to_ascii_uppercase();
    for tech in [
        "P0",
        "P1",
        "BLOCKED",
        "NEEDS_FIX",
        "FAILED",
        "FAIL",
        "ERROR",
        "PANIC",
        "DEADLOCK",
        "REGRESSION",
        "BUG",
        "CLIPPY",
        "FMT",
        "UNFIXED",
        "BROKEN",
    ] {
        if contains_ascii_word_ci(&raw_upper, tech) {
            return true;
        }
    }
    if ["阻断", "阻塞", "失败", "缺陷", "未修复"]
        .iter()
        .any(|cn| raw_clean.contains(cn))
    {
        return true;
    }

    let raw_lower = raw_clean.to_ascii_lowercase();
    if contains_compound_actionable_clause(raw_clean, &raw_lower) {
        return true;
    }

    const DEFECT_OR_WORK_SIGNALS: [&str; 14] = [
        "报错",
        "崩溃",
        "漏洞",
        "异常",
        "单测",
        "单元测试",
        "回归测试",
        "需修复",
        "需实现",
        "需补齐",
        "列表接口",
        "500",
        "crash",
        "unit test",
    ];
    DEFECT_OR_WORK_SIGNALS
        .iter()
        .any(|sig| raw_clean.contains(sig) || raw_lower.contains(sig))
}

/// Hardened shared predicate matching pure user-approval / confirmation / manual-draft-completion
/// deferrals while rejecting technical gaps, compound actionable clauses, and severity tags.
pub fn is_human_confirmation_open_item(item: &str) -> bool {
    let raw_clean = strip_bullet_prefix(item);
    if raw_clean.is_empty() || has_blocking_defect_or_work_signal(raw_clean) {
        return false;
    }

    let head = strip_open_item_leading_prefix(raw_clean);
    if head.is_empty() {
        return false;
    }
    let lower = head.to_ascii_lowercase();

    if (lower.starts_with("保持 dispatched")
        || lower.starts_with("保持dispatched")
        || lower.starts_with("保持 `dispatched`")
        || lower.starts_with("保持`dispatched`"))
        && ["用户", "人工", "确认", "验收", "审批"]
            .iter()
            .any(|k| head.contains(k))
    {
        return true;
    }

    let head_prefix: String = head.chars().take(12).collect();
    const ZH_ACTOR_PREFIXES: [&str; 18] = [
        "待用户",
        "等待用户",
        "请用户",
        "需用户",
        "需要用户",
        "由用户",
        "待人工",
        "等待人工",
        "请人工",
        "需人工",
        "需要人工",
        "由人工",
        "待你",
        "请你",
        "待您",
        "请您",
        "需要您",
        "需要你",
    ];
    const ZH_ACTIONS: [&str; 17] = [
        "确认", "批准", "审批", "拍板", "决定", "决策", "验收", "终验", "复核", "审阅", "评审",
        "核对", "选择", "回复", "授权", "升级", "操作",
    ];
    if ZH_ACTOR_PREFIXES.iter().any(|p| head.starts_with(p))
        && ZH_ACTIONS.iter().any(|a| head_prefix.contains(a))
    {
        return true;
    }

    const ZH_DIRECT_PREFIXES: [&str; 9] = [
        "待确认",
        "等待确认",
        "请确认",
        "需确认",
        "需要确认",
        "待审批",
        "等待审批",
        "待人工复核",
        "待人工终验",
    ];
    if ZH_DIRECT_PREFIXES.iter().any(|p| head.starts_with(p)) {
        return true;
    }

    let words: Vec<&str> = lower
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '-')
        .filter(|w| !w.is_empty())
        .collect();
    if words.is_empty() {
        return false;
    }

    if words[0].starts_with("drf-")
        && (lower.contains("remains dispatched")
            || lower.contains("保持 dispatched")
            || lower.contains("保持dispatched")
            || lower.contains("保持 `dispatched`")
            || lower.contains("保持`dispatched`"))
        && ([
            "confirm",
            "confirmation",
            "approve",
            "approval",
            "sign-off",
            "signoff",
            "review",
            "user",
            "manual",
        ]
        .iter()
        .any(|w| words.contains(w))
            || ["确认", "审批", "验收", "终验", "用户", "人工"]
                .iter()
                .any(|cn| head.contains(cn)))
    {
        return true;
    }

    let en_wait_frame =
        matches!(
            words[0],
            "await" | "awaiting" | "pending" | "needs" | "need" | "requires" | "require"
        ) || (words.len() >= 2 && matches!(words[0], "wait" | "waiting") && words[1] == "for")
            || (words.len() >= 2
                && words[0] == "please"
                && matches!(words[1], "confirm" | "approve" | "review" | "decide"));
    if !en_wait_frame {
        return false;
    }

    let lead_window = &words[..words.len().min(6)];
    let has_direct_confirm_word = lead_window.iter().any(|w| {
        matches!(
            *w,
            "confirm"
                | "confirmation"
                | "approve"
                | "approval"
                | "decision"
                | "sign-off"
                | "signoff"
                | "acknowledge"
                | "acknowledgement"
        )
    });
    if has_direct_confirm_word {
        return true;
    }

    let has_actor_gated_word = lead_window
        .iter()
        .any(|w| matches!(*w, "review" | "input" | "choice" | "selection"));
    let has_human_actor = lead_window.iter().any(|w| {
        matches!(
            *w,
            "user"
                | "human"
                | "manual"
                | "your"
                | "stakeholder"
                | "maintainer"
                | "reviewer"
                | "owner"
                | "operator"
        )
    });
    has_actor_gated_word && has_human_actor
}

/// Alias delegating to `is_human_confirmation_open_item`.
pub fn is_non_technical_approval_open_item(item: &str) -> bool {
    is_human_confirmation_open_item(item)
}

/// Fail-closed predicate matching pre-existing / out-of-scope informational harvest notes
/// (never matching severity/defect/compound-work signals, todo tags, negations, or imperative action items).
pub fn is_out_of_scope_informational_open_item(item: &str) -> bool {
    let raw_clean = strip_bullet_prefix(item);
    if raw_clean.is_empty() || has_blocking_defect_or_work_signal(raw_clean) {
        return false;
    }
    let raw_lower = raw_clean.to_ascii_lowercase();

    // 1) Reject explicit todo/action tags before stripping bracket prefixes.
    const EN_TODO_TAGS: [&str; 6] = [
        "[todo]",
        "[fixme]",
        "[wip]",
        "[action]",
        "[task]",
        "[pending]",
    ];
    const ZH_TODO_TAGS: [&str; 6] = [
        "【待办】",
        "【待处理】",
        "【未完成】",
        "【待修复】",
        "【遗留待办】",
        "[待办]",
    ];
    if EN_TODO_TAGS.iter().any(|tag| raw_lower.contains(tag))
        || ZH_TODO_TAGS.iter().any(|tag| raw_clean.contains(tag))
    {
        return false;
    }

    // 2) Reject multi-clause / contrastive connectors that can smuggle real gaps alongside an out-of-scope note.
    if raw_clean.contains(';') || raw_clean.contains('；') {
        return false;
    }
    if [" but ", " however ", " yet ", " except "]
        .iter()
        .any(|conn| raw_lower.contains(conn))
        || ["但是", "不过", "然而", "但需", "但仍", "但尚未", "但未"]
            .iter()
            .any(|conn| raw_clean.contains(conn))
    {
        return false;
    }

    // 3) Require an out-of-scope marker and reject negated out-of-scope phrasing.
    const EN_OUT_OF_SCOPE_MARKERS: [&str; 7] = [
        "outside this task scope",
        "outside the scope of this task",
        "out of scope",
        "unrelated to this task",
        "unrelated to this fix",
        "unrelated to this change",
        "outside this pr scope",
    ];
    const ZH_OUT_OF_SCOPE_MARKERS: [&str; 8] = [
        "超出本任务范围",
        "不在本次范围",
        "不在本任务范围",
        "属于本任务范围外",
        "属于范围外",
        "与本任务无关",
        "与本次修改无关",
        "与本次修复无关",
    ];

    let mut matched_any = false;
    for marker in EN_OUT_OF_SCOPE_MARKERS {
        for (pos, _) in raw_lower.match_indices(marker) {
            matched_any = true;
            let prefix_words: Vec<&str> = raw_lower[..pos]
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '\'')
                .filter(|w| !w.is_empty())
                .collect();
            let window_start = prefix_words.len().saturating_sub(4);
            if prefix_words[window_start..].iter().any(|w| {
                matches!(
                    *w,
                    "not" | "isn't" | "aren't" | "never" | "cannot" | "can't"
                )
            }) {
                return false;
            }
        }
    }
    for marker in ZH_OUT_OF_SCOPE_MARKERS {
        for (pos, _) in raw_clean.match_indices(marker) {
            matched_any = true;
            let prefix = &raw_clean[..pos];
            let tail: String = prefix
                .chars()
                .rev()
                .take(12)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            if [
                "并非",
                "不是",
                "不属于",
                "未",
                "没",
                "不可",
                "不能",
                "不应",
                "不算",
            ]
            .iter()
            .any(|neg| tail.contains(neg))
            {
                return false;
            }
        }
    }
    if !matched_any {
        return false;
    }

    const EN_NEGATIONS: [&str; 13] = [
        "not out of scope",
        "not outside",
        "isn't out of scope",
        "isn't outside",
        "aren't out of scope",
        "aren't outside",
        "never out of scope",
        "never outside",
        "no longer out of scope",
        "no longer outside",
        "not unrelated",
        "isn't unrelated",
        "aren't unrelated",
    ];
    const ZH_NEGATIONS: [&str; 20] = [
        "并非超出",
        "不是超出",
        "未超出",
        "没超出",
        "非超出",
        "不属于",
        "并非属于",
        "不是属于",
        "并非范围外",
        "不是范围外",
        "非范围外",
        "并非本任务范围外",
        "不是本任务范围外",
        "并非不在",
        "不是不在",
        "并非与",
        "不是与",
        "并非无关",
        "不是无关",
        "并不是无关",
    ];
    if EN_NEGATIONS.iter().any(|n| raw_lower.contains(n))
        || ZH_NEGATIONS.iter().any(|n| raw_clean.contains(n))
    {
        return false;
    }

    let head = strip_open_item_leading_prefix(raw_clean);
    if head.is_empty() {
        return false;
    }

    // 4) Strip matched out-of-scope markers before scanning the entire remaining string so
    //    "unrelated to this fix" / "与本次修复无关" do not self-trigger while every real gap
    //    in front, middle, or tail clauses is caught.
    let mut rem_clean = raw_clean.to_string();
    let mut rem_lower = raw_lower;
    for marker in EN_OUT_OF_SCOPE_MARKERS {
        rem_lower = rem_lower.replace(marker, " ");
    }
    for marker in ZH_OUT_OF_SCOPE_MARKERS {
        rem_clean = rem_clean.replace(marker, " ");
        rem_lower = rem_lower.replace(marker, " ");
    }
    // Also strip English markers from rem_clean case-insensitively by matching rem_lower isn't needed for ZH scan.
    let rem_words: Vec<&str> = rem_lower
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '-')
        .filter(|w| !w.is_empty())
        .collect();

    const EN_ACTION_OR_GAP_WORDS: &[&str] = &[
        "fix",
        "fixes",
        "fixed",
        "fixme",
        "implement",
        "implements",
        "unimplemented",
        "add",
        "adds",
        "added",
        "adding",
        "update",
        "updates",
        "updating",
        "finish",
        "finishes",
        "unfinished",
        "complete",
        "completes",
        "incomplete",
        "write",
        "writes",
        "rewrite",
        "refactor",
        "refactors",
        "refactoring",
        "migrate",
        "migrates",
        "migration",
        "migrations",
        "test",
        "tests",
        "testing",
        "untested",
        "missing",
        "pending",
        "todo",
        "todos",
        "wip",
        "need",
        "needs",
        "needed",
        "must",
        "should",
        "shall",
        "require",
        "requires",
        "required",
        "remaining",
        "unverified",
        "unresolved",
        "unhandled",
        "unaddressed",
        "unpushed",
        "uncommitted",
        "remove",
        "removes",
        "removing",
        "delete",
        "deletes",
        "deleting",
        "run",
        "running",
        "rerun",
        "verify",
        "verifying",
        "verification",
        "validate",
        "validation",
        "deploy",
    ];
    const EN_ACTION_OR_GAP_WORDS_EXTRA: &[&str] = &[
        "redeploy",
        "deployment",
        "push",
        "ahead",
        "resolve",
        "resolving",
        "investigate",
        "audit",
    ];
    if rem_words.iter().any(|w| {
        EN_ACTION_OR_GAP_WORDS.contains(w)
            || EN_ACTION_OR_GAP_WORDS_EXTRA.contains(w)
            || matches!(*w, "check" | "checks")
    }) {
        return false;
    }
    for (idx, w) in rem_words.iter().enumerate() {
        if (*w == "cleanup" || *w == "clean-up")
            && !matches!(
                rem_words.get(idx + 1).copied(),
                Some("commit" | "commits" | "pr" | "prs" | "change" | "changes")
            )
        {
            return false;
        }
    }
    if ["still open", "left open", "remains open"]
        .iter()
        .any(|p| rem_lower.contains(p))
    {
        return false;
    }

    const ZH_ACTION_OR_GAP_SIGNALS: &[&str] = &[
        "待办",
        "待修",
        "待补",
        "待实现",
        "待验证",
        "待测试",
        "待处理",
        "待完成",
        "待排查",
        "待解决",
        "待推送",
        "待部署",
        "待合并",
        "待清理",
        "待确认",
        "待跟进",
        "待后续",
        "缺失",
        "缺少",
        "遗漏",
        "尚未",
        "未完成",
        "未运行",
        "未验证",
        "未测试",
        "未推送",
        "未部署",
        "未解决",
        "未处理",
        "未覆盖",
        "未补齐",
        "未实现",
        "未清理",
        "未完",
        "需要",
        "需补",
        "需修",
        "需实",
        "需验",
        "需测",
        "需清",
        "需删",
        "需推",
        "需部",
        "需处",
        "需完",
        "必须",
        "应该",
        "应当",
        "务必",
        "修复",
        "实现",
        "补齐",
        "补充",
        "新增",
        "重构",
        "迁移",
        "清理",
        "删除",
        "移除",
        "验证",
        "测试",
        "单测",
        "回归",
        "排查",
        "解决",
        "运行",
        "执行",
        "部署",
        "重部署",
    ];
    !(ZH_ACTION_OR_GAP_SIGNALS
        .iter()
        .any(|sig| rem_clean.contains(sig))
        || rem_clean.contains("推送")
        || rem_clean.contains("升级"))
}

/// Shared predicate for non-blocking `TurnHarvestRecord.open_items` entries allowed to be
/// stripped on clean (`PASS`/`INTENTIONAL_CHANGE`, `LGTM`, `p0=0,p1=0`) turns.
pub fn is_non_blocking_harvest_open_item(item: &str) -> bool {
    is_human_confirmation_open_item(item) || is_out_of_scope_informational_open_item(item)
}

/// Applies StopRule `p2_as_info` filtering and, on clean (`PASS`/`INTENTIONAL_CHANGE`, non-failing
/// verdict & severity) turns, strips pure user-approval/deploy/manual-draft deferral notices.
pub fn filter_harvest_open_items(
    items: Vec<String>,
    p2_as_info: bool,
    goal_alignment: Option<&str>,
    review_verdict: Option<&str>,
    severity_counts: Option<ReviewSeverityCounts>,
) -> Vec<String> {
    let p2_filtered = filter_p2_info_open_items(items, p2_as_info);
    let ga_clean = matches!(
        goal_alignment
            .map(|s| s.trim().to_ascii_uppercase())
            .as_deref(),
        Some("PASS" | "INTENTIONAL_CHANGE")
    );
    let verdict_clean = matches!(
        review_verdict
            .map(|s| s.trim().to_ascii_uppercase())
            .as_deref(),
        None | Some("") | Some("LGTM")
    );
    let sev_clean = !severity_counts.is_some_and(|c| c.p0 > 0 || c.p1 > 0);
    if ga_clean && verdict_clean && sev_clean {
        p2_filtered
            .into_iter()
            .filter(|item| !is_non_blocking_harvest_open_item(item))
            .collect()
    } else {
        p2_filtered
    }
}

/// Enforces platform-side StopRule & Harvest Contract invariants on an extracted `TurnHarvestRecord`:
/// normalizes verdict, checks failed `REQUIRED` guards before `open_items` filtering,
/// downgrades contradictory `LGTM` verdicts, and fills missing `LGTM` / `{0,0,0}` on clean structured harvests.
pub fn reconcile_harvest_governance_fields(
    harvest: &mut crate::model::TurnHarvestRecord,
    guard_runs: &[GuardRunEvidence],
    gov_policy: Option<&EffectiveGovernancePolicy>,
) {
    let p2_as_info = gov_policy.is_some_and(|p| p.review_policy.p2_as_info);
    let is_structured_governed = gov_policy.is_some() && harvest.source_kind == "STRUCTURED_BLOCK";

    if is_structured_governed {
        harvest.review_verdict = harvest.review_verdict.as_deref().and_then(|v| {
            match v.trim().to_ascii_uppercase().as_str() {
                "LGTM" => Some("LGTM".to_string()),
                "NEEDS_FIX" => Some("NEEDS_FIX".to_string()),
                "BLOCKED" => Some("BLOCKED".to_string()),
                _ => None,
            }
        });
    }

    let has_failed_required_guard = is_structured_governed
        && guard_runs.iter().any(|g| {
            g.enforcement == GuardEnforcementMode::Required
                && matches!(
                    g.status,
                    GuardRunStatus::Failed | GuardRunStatus::TimedOut | GuardRunStatus::Error
                )
        });
    if has_failed_required_guard {
        if harvest.review_verdict.as_deref() != Some("BLOCKED") {
            harvest.review_verdict = Some("NEEDS_FIX".to_string());
        }
        if harvest.goal_alignment.is_none() {
            harvest.goal_alignment =
                Some(if harvest.review_verdict.as_deref() == Some("BLOCKED") {
                    "BLOCKED".to_string()
                } else {
                    "PARTIAL".to_string()
                });
        }
    }

    if harvest.goal_alignment.is_some() {
        harvest.goal_alignment = reconcile_harvest_goal_alignment(
            harvest.goal_alignment.as_deref(),
            harvest.review_verdict.as_deref(),
            harvest.severity_counts,
        );
    }

    let open_items = std::mem::take(&mut harvest.open_items);
    harvest.open_items = filter_harvest_open_items(
        open_items,
        p2_as_info,
        harvest.goal_alignment.as_deref(),
        harvest.review_verdict.as_deref(),
        harvest.severity_counts,
    );

    if is_structured_governed && !has_failed_required_guard {
        let has_blocking_sev = harvest
            .severity_counts
            .is_some_and(|c| c.p0 > 0 || c.p1 > 0);
        let ga = reconcile_harvest_goal_alignment(
            harvest.goal_alignment.as_deref(),
            harvest.review_verdict.as_deref(),
            harvest.severity_counts,
        );
        if matches!(harvest.review_verdict.as_deref(), None | Some("LGTM")) {
            match ga.as_deref() {
                Some("BLOCKED") => {
                    harvest.review_verdict = Some("BLOCKED".to_string());
                }
                Some("PARTIAL") => {
                    harvest.review_verdict = Some("NEEDS_FIX".to_string());
                }
                Some("PASS" | "INTENTIONAL_CHANGE") => {
                    if has_blocking_sev || !harvest.open_items.is_empty() {
                        harvest.review_verdict = Some("NEEDS_FIX".to_string());
                    } else {
                        harvest.review_verdict = Some("LGTM".to_string());
                        if harvest.severity_counts.is_none() {
                            harvest.severity_counts = Some(ReviewSeverityCounts {
                                p0: 0,
                                p1: 0,
                                p2: 0,
                            });
                        }
                    }
                }
                None if has_blocking_sev || !harvest.open_items.is_empty() => {
                    harvest.review_verdict = Some("NEEDS_FIX".to_string());
                    harvest.goal_alignment = Some("PARTIAL".to_string());
                }
                _ => {}
            }
        }
        if harvest.goal_alignment.is_none() {
            if harvest.review_verdict.as_deref() == Some("BLOCKED") {
                harvest.goal_alignment = Some("BLOCKED".to_string());
            } else if harvest.review_verdict.as_deref() == Some("NEEDS_FIX") {
                harvest.goal_alignment = Some("PARTIAL".to_string());
            }
        }
        if harvest.goal_alignment.is_some() {
            harvest.goal_alignment = reconcile_harvest_goal_alignment(
                harvest.goal_alignment.as_deref(),
                harvest.review_verdict.as_deref(),
                harvest.severity_counts,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_profile(
        id: &str,
        slug: &str,
        name: &str,
        spec: GovernanceProfileSpec,
    ) -> GovernanceProfile {
        GovernanceProfile {
            profile_id: id.to_string(),
            slug: slug.to_string(),
            name: name.to_string(),
            category: GovernanceProfileCategory::Stack,
            owner_group: "default".to_string(),
            tags: vec![],
            description: "desc".to_string(),
            is_builtin: false,
            enabled: true,
            revision: 3,
            spec,
            bound_workspace_count: 1,
            created_at: "2026-12-14T00:00:00Z".to_string(),
            updated_at: "2026-12-14T00:00:00Z".to_string(),
            auto_attach_rules: None,
        }
    }

    #[test]
    fn validate_slug_and_spec_reject_invalid_inputs() {
        assert!(validate_governance_slug("core-engineering").is_ok());
        assert!(validate_governance_slug("../bad").is_err());
        assert!(validate_governance_slug("UpperCase").is_err());
        assert!(validate_governance_slug("a").is_err());

        let mut spec = GovernanceProfileSpec {
            charter_rules: vec!["line1\nline2".to_string()],
            ..Default::default()
        };
        assert!(validate_governance_profile_spec(&spec).is_err());

        spec.charter_rules = vec!["Rule A".to_string()];
        spec.review_policy.blocking_severities = vec!["P2".to_string()];
        assert!(validate_governance_profile_spec(&spec).is_err());

        spec.review_policy.blocking_severities = vec!["P0".to_string(), "P1".to_string()];
        spec.review_policy.max_fix_rounds = 4;
        assert!(validate_governance_profile_spec(&spec).is_err());

        spec.review_policy.max_fix_rounds = 1;
        spec.guard_rules = vec![GovernanceGuardRule {
            rule_id: "fe-tests".to_string(),
            name: "Frontend tests".to_string(),
            file_globs: vec!["[unclosed".to_string()],
            cwd_scope: GuardCwdScope::DataRoot,
            repo_selector: None,
            repo_marker_files: vec![],
            command: "node frontend/tests/run.mjs".to_string(),
            enforcement: GuardEnforcementMode::Required,
            auto_run: true,
            timeout_secs: 120,
            platforms: vec!["linux".to_string()],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        }];
        assert!(validate_governance_profile_spec(&spec).is_err());

        spec.guard_rules[0].file_globs = vec!["frontend/**".to_string()];
        assert!(validate_governance_profile_spec(&spec).is_ok());

        spec.guard_rules[0].required_tools = vec!["go; rm -rf /".to_string()];
        assert!(validate_governance_profile_spec(&spec).is_err());

        spec.guard_rules[0].required_tools = (0..=GOVERNANCE_MAX_GUARD_REQUIRED_TOOLS)
            .map(|i| format!("tool-{i}"))
            .collect();
        assert!(validate_governance_profile_spec(&spec).is_err());

        spec.guard_rules[0].required_tools =
            vec!["  go  ".to_string(), "node".to_string(), "go".to_string()];
        assert!(validate_governance_profile_spec(&spec).is_ok());
    }

    #[test]
    fn compile_effective_policy_respects_priority_exemptions_and_budget() {
        let p_core = mk_profile(
            "gov-core-engineering",
            "core-engineering",
            "通用研发底座",
            GovernanceProfileSpec {
                charter_rules: vec!["交付前自检生命周期".to_string(), "禁止隐式降级".to_string()],
                preflight_checklist: vec!["检查空态/只读态".to_string()],
                review_policy: GovernanceReviewPolicy::default(),
                guard_rules: vec![],
                playbook_markdown: "# Core".to_string(),
                p0_invariants: Vec::new(),
            },
        );
        let p_fe = mk_profile(
            "gov-frontend-web",
            "frontend-web",
            "Web 前端守卫",
            GovernanceProfileSpec {
                charter_rules: vec!["禁止隐式降级".to_string(), "零内联 CSP".to_string()],
                preflight_checklist: vec!["断点联动检查".to_string()],
                review_policy: GovernanceReviewPolicy {
                    blocking_severities: vec!["P0".to_string(), "P1".to_string()],
                    p2_as_info: true,
                    allow_lgtm: true,
                    max_fix_rounds: 2,
                    recheck_scope_freeze: true,
                    ..Default::default()
                },
                guard_rules: vec![
                    GovernanceGuardRule {
                        rule_id: "fe-syntax".to_string(),
                        name: "Syntax & Tests".to_string(),
                        file_globs: vec!["frontend/**".to_string()],
                        cwd_scope: GuardCwdScope::DataRoot,
                        repo_selector: None,
                        repo_marker_files: vec![],
                        command: "node frontend/tests/run.mjs".to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 120,
                        platforms: vec![],
                        required_tools: vec!["node".to_string()],
                        covers_rule_tags: Vec::new(),
                    },
                    GovernanceGuardRule {
                        rule_id: "fe-visual".to_string(),
                        name: "Visual".to_string(),
                        file_globs: vec!["frontend/**".to_string()],
                        cwd_scope: GuardCwdScope::DataRoot,
                        repo_selector: None,
                        repo_marker_files: vec![],
                        command: "echo skip".to_string(),
                        enforcement: GuardEnforcementMode::Advisory,
                        auto_run: true,
                        timeout_secs: 60,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: Vec::new(),
                    },
                ],
                playbook_markdown: "# FE".to_string(),
                p0_invariants: Vec::new(),
            },
        );

        let compiled = compile_effective_governance_policy_pure(
            "WS-1",
            7,
            &[
                ResolvedGovernanceBinding {
                    profile: p_fe,
                    resolved_revision: 2,
                    resolved_spec: GovernanceProfileSpec {
                        charter_rules: vec!["禁止隐式降级".to_string(), "零内联 CSP".to_string()],
                        preflight_checklist: vec!["断点联动检查".to_string()],
                        review_policy: GovernanceReviewPolicy {
                            max_fix_rounds: 2,
                            ..GovernanceReviewPolicy::default()
                        },
                        guard_rules: vec![
                            GovernanceGuardRule {
                                rule_id: "fe-syntax".to_string(),
                                name: "Syntax & Tests".to_string(),
                                file_globs: vec!["frontend/**".to_string()],
                                cwd_scope: GuardCwdScope::DataRoot,
                                repo_selector: None,
                                repo_marker_files: vec![],
                                command: "node frontend/tests/run.mjs".to_string(),
                                enforcement: GuardEnforcementMode::Required,
                                auto_run: true,
                                timeout_secs: 120,
                                platforms: vec![],
                                required_tools: vec!["node".to_string()],
                                covers_rule_tags: Vec::new(),
                            },
                            GovernanceGuardRule {
                                rule_id: "fe-visual".to_string(),
                                name: "Visual".to_string(),
                                file_globs: vec!["frontend/**".to_string()],
                                cwd_scope: GuardCwdScope::DataRoot,
                                repo_selector: None,
                                repo_marker_files: vec![],
                                command: "echo skip".to_string(),
                                enforcement: GuardEnforcementMode::Advisory,
                                auto_run: true,
                                timeout_secs: 60,
                                platforms: vec![],
                                required_tools: vec![],
                                covers_rule_tags: Vec::new(),
                            },
                        ],
                        playbook_markdown: "# FE".to_string(),
                        p0_invariants: Vec::new(),
                    },
                    version_mode: GovernanceVersionMode::PinnedRevision,
                    pinned_revision: Some(2),
                    sort_order: 2,
                    disabled_guard_rule_ids: vec!["fe-visual".to_string()],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                },
                ResolvedGovernanceBinding {
                    profile: p_core.clone(),
                    resolved_revision: 3,
                    resolved_spec: p_core.spec.clone(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    sort_order: 1,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec!["本工作区优先保底读链路".to_string()],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                },
            ],
        )
        .expect("compiled policy");

        assert_eq!(compiled.source_profiles[0].slug, "core-engineering");
        assert!(compiled.source_profiles[1].update_available);
        assert_eq!(compiled.charter_rules[0], "本工作区优先保底读链路");
        assert_eq!(compiled.charter_rules.len(), 4);
        assert_eq!(compiled.guard_rules.len(), 1);
        assert_eq!(compiled.guard_rules[0].rule_id, "fe-syntax");
        assert_eq!(compiled.review_policy.max_fix_rounds, 1);
        assert!(compiled.t0_compiled_anchor.chars().count() <= GOVERNANCE_T0_ANCHOR_MAX_CHARS);
        assert!(compiled.t0_compiled_anchor.contains("[T0 Policy (rev=7"));
        assert!(!compiled.compiled_hash.is_empty());
        assert_eq!(compiled.materializations.len(), 4);
        assert!(
            compiled
                .materializations
                .iter()
                .any(|m| m.rel_path == GOVERNANCE_POLICY_INDEX_FILENAME)
        );
    }

    #[test]
    fn p2_and_info_items_are_filtered_only_when_enabled() {
        let raw = vec![
            "[P1] Missing error check".to_string(),
            "[P2] Consider extracting helper".to_string(),
            "P2: Minor CSS spacing".to_string(),
            "[INFO] Note on style".to_string(),
            "12 P2 items (INFO): pure summary line".to_string(),
            "剩余 3 项 P2（仅参考，不阻塞交付）".to_string(),
            "1 P1 + 12 P2 items (INFO): still blocks".to_string(),
            "修复 HTTP2 info 超时重连".to_string(),
            "[P0] Security leak".to_string(),
        ];
        let filtered = filter_p2_info_open_items(raw.clone(), true);
        assert_eq!(
            filtered,
            vec![
                "[P1] Missing error check".to_string(),
                "1 P1 + 12 P2 items (INFO): still blocks".to_string(),
                "修复 HTTP2 info 超时重连".to_string(),
                "[P0] Security leak".to_string()
            ]
        );
        let unfiltered = filter_p2_info_open_items(raw.clone(), false);
        assert_eq!(unfiltered.len(), 9);
    }

    #[test]
    fn reconcile_goal_alignment_enforces_verdict_and_severity_consistency() {
        assert_eq!(
            reconcile_harvest_goal_alignment(Some("PASS"), Some("NEEDS_FIX"), None).as_deref(),
            Some("PARTIAL")
        );
        assert_eq!(
            reconcile_harvest_goal_alignment(
                Some("PASS"),
                Some("LGTM"),
                Some(ReviewSeverityCounts {
                    p0: 0,
                    p1: 2,
                    p2: 0
                })
            )
            .as_deref(),
            Some("PARTIAL")
        );
        assert_eq!(
            reconcile_harvest_goal_alignment(Some("PASS"), Some("BLOCKED"), None).as_deref(),
            Some("BLOCKED")
        );
        assert_eq!(
            reconcile_harvest_goal_alignment(Some("BLOCKED"), Some("NEEDS_FIX"), None).as_deref(),
            Some("BLOCKED")
        );
        assert_eq!(
            reconcile_harvest_goal_alignment(
                Some("PASS"),
                Some("LGTM"),
                Some(ReviewSeverityCounts {
                    p0: 0,
                    p1: 0,
                    p2: 5
                })
            )
            .as_deref(),
            Some("PASS")
        );
        assert_eq!(
            reconcile_harvest_goal_alignment(None, Some("NEEDS_FIX"), None),
            None
        );
    }

    #[test]
    fn validation_rejects_raw_newlines_normalizes_and_preserves_t0_stop_rule_guards() {
        assert!(validate_governance_profile_name("Valid Profile").is_ok());
        assert!(validate_governance_profile_name("Bad\nName").is_err());
        assert!(validate_governance_rule_id("fe-tests\n").is_err());
        assert!(validate_governance_slug("core-slug\r").is_err());
        assert!(validate_extra_charter_rules(&["rule\n".to_string()]).is_err());

        let mut spec = GovernanceProfileSpec {
            charter_rules: vec!["  Keep clean  ".to_string()],
            preflight_checklist: vec!["  Verify tests  ".to_string()],
            review_policy: GovernanceReviewPolicy {
                blocking_severities: vec![" p0 ".to_string(), " p1 ".to_string()],
                ..Default::default()
            },
            guard_rules: vec![GovernanceGuardRule {
                rule_id: "  fe-tests  ".to_string(),
                name: "  Frontend Tests  ".to_string(),
                file_globs: vec!["  frontend/**  ".to_string()],
                cwd_scope: GuardCwdScope::DataRoot,
                repo_selector: Some("   ".to_string()),
                repo_marker_files: vec![],
                command: "  node frontend/tests/run.mjs  ".to_string(),
                enforcement: GuardEnforcementMode::Required,
                auto_run: true,
                timeout_secs: 120,
                platforms: vec!["  Linux  ".to_string()],
                required_tools: vec!["  node  ".to_string(), "go".to_string(), "node".to_string()],
                covers_rule_tags: Vec::new(),
            }],
            playbook_markdown: "  # Playbook  ".to_string(),
            p0_invariants: Vec::new(),
        };
        assert!(validate_governance_profile_spec(&spec).is_ok());
        normalize_governance_profile_spec(&mut spec);
        assert_eq!(spec.guard_rules[0].rule_id, "fe-tests");
        assert_eq!(spec.guard_rules[0].name, "Frontend Tests");
        assert_eq!(spec.guard_rules[0].repo_selector, None);
        assert_eq!(spec.guard_rules[0].platforms, vec!["linux".to_string()]);
        assert_eq!(
            spec.guard_rules[0].required_tools,
            vec!["node".to_string(), "go".to_string()]
        );

        // Compact AutoGuards count summary frees budget for whole-item SelfCheck without duplication.
        let guards: Vec<EffectiveGuardRule> = (1..=8)
            .map(|i| EffectiveGuardRule {
                rule_id: format!("guard-rule-long-{i}"),
                name: format!("Guard {i}"),
                source_profile_id: "gov-core".to_string(),
                source_profile_slug: "core-engineering".to_string(),
                file_globs: vec![],
                cwd_scope: GuardCwdScope::DataRoot,
                repo_selector: None,
                repo_marker_files: vec![],
                command: "echo ok".to_string(),
                enforcement: if i == 8 {
                    GuardEnforcementMode::Advisory
                } else {
                    GuardEnforcementMode::Required
                },
                auto_run: true,
                timeout_secs: 120,
                platforms: vec![],
                required_tools: vec![],
                covers_rule_tags: Vec::new(),
            })
            .collect();
        let anchor = build_t0_compiled_anchor(
            5,
            &[
                EffectiveProfileSourceSummary {
                    profile_id: "gov-core".to_string(),
                    slug: "core-engineering".to_string(),
                    name: "Core".to_string(),
                    category: GovernanceProfileCategory::Core,
                    revision: 1,
                    latest_revision: 1,
                    version_mode: GovernanceVersionMode::FollowLatest,
                    update_available: false,
                },
                EffectiveProfileSourceSummary {
                    profile_id: "gov-fe".to_string(),
                    slug: "frontend-web".to_string(),
                    name: "FE".to_string(),
                    category: GovernanceProfileCategory::Stack,
                    revision: 1,
                    latest_revision: 1,
                    version_mode: GovernanceVersionMode::FollowLatest,
                    update_available: false,
                },
                EffectiveProfileSourceSummary {
                    profile_id: "gov-rs".to_string(),
                    slug: "rust-workspace".to_string(),
                    name: "Rust".to_string(),
                    category: GovernanceProfileCategory::Stack,
                    revision: 1,
                    latest_revision: 1,
                    version_mode: GovernanceVersionMode::FollowLatest,
                    update_available: false,
                },
            ],
            &[],
            &[],
            &[
                "First complete governance self-check invariant rule must hold across turns"
                    .to_string(),
                "Second complete governance self-check invariant rule must hold across turns"
                    .to_string(),
                "Third complete governance self-check invariant rule must hold across turns"
                    .to_string(),
                "Fourth complete governance self-check invariant rule must hold across turns"
                    .to_string(),
                "Fifth complete governance self-check invariant rule must hold across turns"
                    .to_string(),
                "Sixth complete governance self-check invariant rule must hold across turns"
                    .to_string(),
                "Seventh complete governance self-check invariant rule must hold across turns"
                    .to_string(),
                "Eighth complete governance self-check invariant rule should drop cleanly"
                    .to_string(),
                "Ninth complete governance self-check invariant rule should drop cleanly"
                    .to_string(),
            ],
            &[],
            &GovernanceReviewPolicy::default(),
            &guards,
        );
        assert!(anchor.chars().count() <= GOVERNANCE_T0_ANCHOR_MAX_CHARS);
        assert!(anchor.contains("StopRule:"));
        assert!(anchor.contains("AutoGuards: 8(7R/1A)"), "got: {anchor}");
        assert!(anchor.contains("SelfCheck: 1)"), "got: {anchor}");
        assert!(
            !anchor.contains("8) ") && !anchor.contains("9) "),
            "must drop overflow items cleanly: {anchor}"
        );
        assert!(
            anchor.contains("(+"),
            "expected whole-item omission suffix: {anchor}"
        );

        // When even a single full SelfCheck item cannot fit alongside many profile slugs, omit SelfCheck cleanly.
        let long_slugs: Vec<EffectiveProfileSourceSummary> = (1..=10)
            .map(|i| EffectiveProfileSourceSummary {
                profile_id: format!("gov-extra-{i}"),
                slug: format!("very-long-profile-slug-domain-area-{i}"),
                name: format!("Extra {i}"),
                category: GovernanceProfileCategory::Custom,
                revision: 1,
                latest_revision: 1,
                version_mode: GovernanceVersionMode::FollowLatest,
                update_available: false,
            })
            .collect();
        let squeezed = build_t0_compiled_anchor(
            5,
            &long_slugs,
            &[],
            &[],
            &[
                "Long charter rule number one that cannot fit when header uses most space"
                    .to_string(),
            ],
            &[],
            &GovernanceReviewPolicy::default(),
            &guards,
        );
        assert!(squeezed.chars().count() <= GOVERNANCE_T0_ANCHOR_MAX_CHARS);
        assert!(squeezed.contains("StopRule:"), "got: {squeezed}");
        assert!(squeezed.contains("AutoGuards: 8(7R/1A)"), "got: {squeezed}");
        assert!(!squeezed.contains("SelfCheck:"), "got: {squeezed}");

        // Word-aware truncation avoids mid-word ASCII cuts and (+N) counts total items > 8.
        assert_eq!(
            truncate_chars_word_aware(
                "First complete governance self-check invariant rule must hold",
                48
            ),
            "First complete governance self-check invariant…"
        );
        let ten_rules: Vec<String> = (1..=10).map(|i| format!("Rule{i}")).collect();
        let compact_many = build_t0_compiled_anchor(
            1,
            &[EffectiveProfileSourceSummary {
                profile_id: "gov-c".to_string(),
                slug: "core".to_string(),
                name: "Core".to_string(),
                category: GovernanceProfileCategory::Core,
                revision: 1,
                latest_revision: 1,
                version_mode: GovernanceVersionMode::FollowLatest,
                update_available: false,
            }],
            &[],
            &[],
            &ten_rules,
            &[],
            &GovernanceReviewPolicy::default(),
            &[],
        );
        assert!(
            compact_many.contains("(+2)"),
            "expected (+2) for 10 rules: {compact_many}"
        );
    }

    #[test]
    fn v212_auto_review_policy_defaults_merge_override_and_glob_matching() {
        let legacy_json = r#"{
            "blocking_severities": ["P0", "P1"],
            "p2_as_info": true,
            "allow_lgtm": true,
            "max_fix_rounds": 1,
            "recheck_scope_freeze": true
        }"#;
        let parsed: GovernanceReviewPolicy = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(parsed.auto_review_mode, AutoReviewMode::Off);
        assert_eq!(parsed.auto_remediate_mode, AutoRemediateMode::BlockingOnly);
        assert_eq!(parsed.max_review_fix_rounds, 0);
        assert_eq!(parsed.max_total_auto_rounds, 0);
        assert_eq!(parsed.diff_lines_threshold, 120);
        assert_eq!(parsed.diff_files_threshold, 4);
        assert!(!parsed.sensitive_path_globs.is_empty());
        assert_eq!(merge_optional_round_cap(0, 0, 20), 0);
        assert_eq!(merge_optional_round_cap(0, 2, 20), 2);
        assert_eq!(merge_optional_round_cap(3, 2, 20), 2);
        assert_eq!(merge_optional_round_cap(2, 0, 20), 2);
        assert_eq!(
            GovernanceReviewPolicy {
                max_review_fix_rounds: 2,
                max_total_auto_rounds: 4,
                ..Default::default()
            }
            .apply_workspace_auto_review_override(Some(&WorkspaceAutoReviewOverride {
                max_review_fix_rounds: Some(0),
                max_total_auto_rounds: Some(0),
                ..Default::default()
            }))
            .max_review_fix_rounds,
            0
        );

        let ov = WorkspaceAutoReviewOverride {
            auto_review_mode: Some(AutoReviewMode::Adaptive),
            auto_remediate_mode: Some(AutoRemediateMode::AllFindings),
            review_agent_profile: Some("workorch".to_string()),
            review_llm_endpoint_resource_id: Some("RES-LLM-1".to_string()),
            review_model: Some("claude-sonnet-4".to_string()),
            review_thought_level: Some("high".to_string()),
            review_tier1_model: None,
            review_tier1_thought_level: None,
            review_reverify_model: None,
            review_reverify_thought_level: None,
            max_review_fix_rounds: Some(2),
            max_total_auto_rounds: Some(4),
            diff_lines_threshold: Some(80),
            diff_files_threshold: Some(2),
            review_cycle_soft_timeout_secs: None,
        };
        assert!(ov.validate().is_ok());
        assert!(!ov.is_empty());
        let overridden = parsed.apply_workspace_auto_review_override(Some(&ov));
        assert_eq!(overridden.auto_review_mode, AutoReviewMode::Adaptive);
        assert_eq!(
            overridden.auto_remediate_mode,
            AutoRemediateMode::AllFindings
        );
        assert_eq!(overridden.review_agent_profile.as_deref(), Some("workorch"));
        assert_eq!(
            overridden.review_llm_endpoint_resource_id.as_deref(),
            Some("RES-LLM-1")
        );
        assert_eq!(overridden.review_model.as_deref(), Some("claude-sonnet-4"));

        // Omitting cwd_scope on deserialization defaults to DATA_REPO (works on single & multi-repo layouts).
        let guard_json = r#"{
            "rule_id": "go-fmt",
            "name": "Go fmt",
            "command": "make fmt-check"
        }"#;
        let parsed_guard: GovernanceGuardRule = serde_json::from_str(guard_json).unwrap();
        assert_eq!(parsed_guard.cwd_scope, GuardCwdScope::DataRepo);
        assert_eq!(overridden.max_review_fix_rounds, 2);
        assert_eq!(overridden.max_total_auto_rounds, 4);
        assert_eq!(overridden.diff_lines_threshold, 80);
        assert_eq!(overridden.diff_files_threshold, 2);

        let empty_ov = WorkspaceAutoReviewOverride {
            review_model: Some("   ".to_string()),
            ..Default::default()
        };
        assert!(empty_ov.is_empty());

        assert!(matches_sensitive_path_globs(
            &parsed.sensitive_path_globs,
            "crates/taskflow-storage/migrations/0026_workspace_review_cycles.sql"
        ));
        assert!(matches_sensitive_path_globs(
            &parsed.sensitive_path_globs,
            r".\Cargo.toml"
        ));
        assert!(matches_sensitive_path_globs(
            &parsed.sensitive_path_globs,
            r".\.\crates\taskflow-control-mods\src\auth_helper.rs"
        ));
        assert!(matches_sensitive_path_globs(
            &["./.env".to_string()],
            r".\.env"
        ));
        assert!(!matches_sensitive_path_globs(
            &parsed.sensitive_path_globs,
            "frontend/src/utils.js"
        ));

        // Paired review_model / review_thought_level: workspace override changing model clears stale inherited thought_level.
        let ov_model_only = WorkspaceAutoReviewOverride {
            review_model: Some("gpt-5".to_string()),
            ..Default::default()
        };
        let paired_override = overridden.apply_workspace_auto_review_override(Some(&ov_model_only));
        assert_eq!(paired_override.review_model.as_deref(), Some("gpt-5"));
        assert_eq!(paired_override.review_thought_level, None);

        // Glob > 256 chars rejected by validate_governance_profile_spec.
        let mut long_glob_spec = GovernanceProfileSpec::default();
        long_glob_spec
            .review_policy
            .sensitive_path_globs
            .push("a".repeat(GOVERNANCE_MAX_SENSITIVE_PATH_GLOB_CHARS + 1));
        assert!(validate_governance_profile_spec(&long_glob_spec).is_err());

        // Explicit empty sensitive_path_globs: [] is preserved by compile_effective_governance_policy_pure,
        // while profile omitting it still deserializes defaults.
        let spec_empty = GovernanceProfileSpec {
            review_policy: GovernanceReviewPolicy {
                review_model: None,
                review_thought_level: Some("xhigh".into()),
                sensitive_path_globs: vec![],
                ..Default::default()
            },
            ..Default::default()
        };
        let empty_glob_profile = ResolvedGovernanceBinding {
            profile: mk_profile(
                "gov-empty-globs",
                "empty-globs",
                "Empty Globs",
                spec_empty.clone(),
            ),
            pinned_revision: None,
            resolved_revision: 3,
            resolved_spec: spec_empty,
            sort_order: 1,
            version_mode: GovernanceVersionMode::FollowLatest,
            extra_charter_rules: vec![],
            disabled_guard_rule_ids: vec![],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
        };
        let spec_model = GovernanceProfileSpec {
            review_policy: GovernanceReviewPolicy {
                review_model: Some("sonnet".into()),
                review_thought_level: None,
                sensitive_path_globs: vec![],
                ..Default::default()
            },
            ..Default::default()
        };
        let model_profile = ResolvedGovernanceBinding {
            profile: mk_profile(
                "gov-model-pair",
                "model-pair",
                "Model Pair",
                spec_model.clone(),
            ),
            pinned_revision: None,
            resolved_revision: 3,
            resolved_spec: spec_model,
            sort_order: 2,
            version_mode: GovernanceVersionMode::FollowLatest,
            extra_charter_rules: vec![],
            disabled_guard_rule_ids: vec![],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
        };
        let compiled_empty = compile_effective_governance_policy_pure(
            "WS-PAIR",
            1,
            &[empty_glob_profile, model_profile],
        )
        .unwrap();
        assert!(compiled_empty.review_policy.sensitive_path_globs.is_empty());
        assert_eq!(
            compiled_empty.review_policy.review_model.as_deref(),
            Some("sonnet")
        );
        assert_eq!(compiled_empty.review_policy.review_thought_level, None);
    }

    #[test]
    fn stop_rule_open_items_filter_and_harvest_reconciliation() {
        // P2-3: bullet/parenthesis prefixes allowed; Priority P2 crash/test gaps never stripped.
        assert!(is_p2_or_info_open_item("P2（可选）：优化注释"));
        assert!(is_p2_or_info_open_item("Optional P2 cleanup"));
        assert!(is_p2_or_info_open_item("- [P2] minor polish"));
        assert!(is_p2_or_info_open_item("P2(建议): 优化注释"));
        assert!(!is_p2_or_info_open_item("P1/P2 mixed issue"));
        assert!(!is_p2_or_info_open_item(
            "Fix optional parameter crash on P2 tasks"
        ));
        assert!(!is_p2_or_info_open_item("补齐 P2 任务可选字段的校验与单测"));

        // P1-2 / P2-2 release tag validation
        assert!(is_non_placeholder_release_tag("v0.2.0-rc.76"));
        assert!(is_non_placeholder_release_tag("v0.2.0-draft.1"));
        assert!(is_non_placeholder_release_tag("v1.0.0-swipe"));
        assert!(!is_non_placeholder_release_tag("pending"));
        assert!(!is_non_placeholder_release_tag("WIP"));
        assert!(!is_non_placeholder_release_tag("unreleased"));
        assert!(!is_non_placeholder_release_tag("untagged"));
        assert!(!is_non_placeholder_release_tag("unpushed"));
        assert!(!is_non_placeholder_release_tag("unpublished"));
        assert!(!is_non_placeholder_release_tag("pending user confirmation"));

        // P0-2 & P1-1 adversarial technical gaps (including bracketed severity/defect prefixes)
        // MUST NOT be stripped by is_human_confirmation_open_item
        for adversarial_gap in [
            "Fix user review modal crash",
            "Update manual input validation",
            "Add unit tests for user confirmation dialog",
            "Implement manual approval webhook retry",
            "Implement user approval webhook retry",
            "Add migration tests before pushing",
            "Fix auth edge case before releasing",
            "Finish unit tests; awaiting approval to merge",
            "修复无需用户确认直接删除数据的越权漏洞",
            "实现无需人工操作的自动故障恢复",
            "补齐申请人工审批接口的权限校验与单测",
            "补齐待人工审批列表接口的权限校验与单测",
            "修复邀请用户确认加入工作区邮件链接失效",
            "实现需用户确认的二次删除弹窗",
            "修复待人工审批列表接口 500 报错",
            "补齐由用户选择导出格式的单元测试",
            "修复等待用户回复超时后状态未重置的 bug",
            "补齐 E2E 回归测试，待用户确认后发布",
            "实现数据库迁移脚本，确认后再上线",
            "待人工审批列表接口 500 报错需修复",
            "[P0] 待用户确认紧急回滚方案",
            "[P1] Awaiting user confirmation on schema rollback",
            "[BLOCKED] Pending user approval for DB permission",
            "【阻断】待用户确认生产配置",
            "[BUG] 待用户确认复现路径",
            "【单测失败】请用户确认",
            "- [P0] [BLOCKED] Awaiting user decision",
        ] {
            assert!(
                !is_human_confirmation_open_item(adversarial_gap),
                "must NOT classify technical gap as confirmation: {adversarial_gap}"
            );
        }

        // Genuine confirmations & non-technical deferrals (including benign brackets and DRF uppercase)
        // MUST be filtered on clean PASS turns
        let cleaned = filter_harvest_open_items(
            vec![
                "Await user confirmation before committing/releasing".to_string(),
                "DRF-20261217-19F684 remains DISPATCHED pending user confirmation".to_string(),
                "DRF-20261217-19F684 保持 DISPATCHED 待用户人工验收".to_string(),
                "DRF-20261217-19F684 保持 `DISPATCHED` 待用户确认".to_string(),
                "[确认项] 待用户确认发布窗口".to_string(),
                "【人工终验】待用户确认是否提交".to_string(),
                "待用户确认后提交并发布".to_string(),
                "需要用户确认是否实施方案 A".to_string(),
                "需要人工确认上线窗口".to_string(),
                "请您确认是否执行修复".to_string(),
                "待您确认方案".to_string(),
                "待用户复核最终文档".to_string(),
                "请用户审阅排查报告".to_string(),
                "待确认方案后实施".to_string(),
                "Please confirm whether to proceed with option A".to_string(),
                "Waiting for your approval before applying migration".to_string(),
                "Awaiting stakeholder sign-off".to_string(),
                "Pending maintainer review".to_string(),
                "P2（可选）：补充注释".to_string(),
            ],
            true,
            Some("PASS"),
            Some("LGTM"),
            Some(ReviewSeverityCounts {
                p0: 0,
                p1: 0,
                p2: 1,
            }),
        );
        assert!(
            cleaned.is_empty(),
            "expected clean approval items stripped: {cleaned:?}"
        );

        // Never strip approval-phrased items on PARTIAL turns or when technical/P1 cues exist.
        let kept_partial = filter_harvest_open_items(
            vec!["Await user confirmation before committing/releasing".to_string()],
            true,
            Some("PARTIAL"),
            Some("NEEDS_FIX"),
            None,
        );
        assert_eq!(kept_partial.len(), 1);
        let kept_tech = filter_harvest_open_items(
            vec!["P1: failed clippy check awaiting user decision".to_string()],
            true,
            Some("PASS"),
            Some("LGTM"),
            Some(ReviewSeverityCounts {
                p0: 0,
                p1: 0,
                p2: 0,
            }),
        );
        assert_eq!(kept_tech.len(), 1);

        let policy = EffectiveGovernancePolicy {
            workspace_id: "WS-1".to_string(),
            policy_revision: 1,
            compiled_hash: "h".to_string(),
            t0_compiled_anchor: String::new(),
            source_profiles: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            profile_rules: vec![],
            review_policy: GovernanceReviewPolicy::default(),
            guard_rules: vec![],
            materializations: vec![],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };

        // Clean STRUCTURED_BLOCK harvest infers LGTM + {0,0,0} and strips approval items
        let mut clean_harvest = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: Some("PASS".to_string()),
            summary: "All good".to_string(),
            deliverables: Default::default(),
            verification: vec!["cargo test".to_string()],
            open_items: vec!["Await user confirmation before committing".to_string()],
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: None,
            severity_counts: None,
            change_kind: None,
            needs_human_action: None,
            handoff_drafts: vec![],
            delegated_subsessions: vec![],
        };
        reconcile_harvest_governance_fields(&mut clean_harvest, &[], Some(&policy));
        assert_eq!(clean_harvest.goal_alignment.as_deref(), Some("PASS"));
        assert_eq!(clean_harvest.review_verdict.as_deref(), Some("LGTM"));
        assert_eq!(
            clean_harvest.severity_counts,
            Some(ReviewSeverityCounts {
                p0: 0,
                p1: 0,
                p2: 0,
            })
        );
        assert!(clean_harvest.open_items.is_empty());

        // P1-6: unrecognized raw review_verdict ("OK") normalizes before open_items filtering
        let mut bad_verdict_clean = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: Some("PASS".to_string()),
            summary: "All good".to_string(),
            open_items: vec!["Await user confirmation before committing".to_string()],
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: Some("OK".to_string()),
            severity_counts: None,
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut bad_verdict_clean, &[], Some(&policy));
        assert_eq!(bad_verdict_clean.goal_alignment.as_deref(), Some("PASS"));
        assert_eq!(bad_verdict_clean.review_verdict.as_deref(), Some("LGTM"));
        assert!(bad_verdict_clean.open_items.is_empty());

        // Failed REQUIRED guard reconciles BEFORE open_items filtering (P1-6)
        // and downgrades PASS, INTENTIONAL_CHANGE, and None goal_alignment (P1-5)
        let failed_req_guard = GuardRunEvidence {
            rule_id: "rust-clippy".to_string(),
            rule_name: "Clippy".to_string(),
            source_profile_slug: "rust-workspace".to_string(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::Failed,
            exit_code: Some(1),
            duration_ms: 50,
            matched_files: vec![],
            repo_id: None,
            output_tail_redacted: "err".to_string(),
            executed_at: "2026-12-17T00:00:00Z".to_string(),
            rule_fingerprint: None,
            skip_reason: None,
        };
        let mut guard_fail_with_approval = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: Some("INTENTIONAL_CHANGE".to_string()),
            summary: "Change".to_string(),
            open_items: vec!["Await user confirmation before committing".to_string()],
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: Some("LGTM".to_string()),
            severity_counts: None,
            ..Default::default()
        };
        reconcile_harvest_governance_fields(
            &mut guard_fail_with_approval,
            std::slice::from_ref(&failed_req_guard),
            Some(&policy),
        );
        assert_eq!(
            guard_fail_with_approval.review_verdict.as_deref(),
            Some("NEEDS_FIX")
        );
        assert_eq!(
            guard_fail_with_approval.goal_alignment.as_deref(),
            Some("PARTIAL")
        );
        assert_eq!(guard_fail_with_approval.open_items.len(), 1);

        let mut unset_goal_guard_fail = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: None,
            summary: "Missing ga".to_string(),
            source_kind: "STRUCTURED_BLOCK".to_string(),
            ..Default::default()
        };
        reconcile_harvest_governance_fields(
            &mut unset_goal_guard_fail,
            std::slice::from_ref(&failed_req_guard),
            Some(&policy),
        );
        assert_eq!(
            unset_goal_guard_fail.goal_alignment.as_deref(),
            Some("PARTIAL")
        );
        assert_eq!(
            unset_goal_guard_fail.review_verdict.as_deref(),
            Some("NEEDS_FIX")
        );

        // P1-7: contradictory explicit LGTM downgrades on P0/P1, technical open_items, or BLOCKED/PARTIAL
        let mut explicit_lgtm_with_p0 = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: Some("PASS".to_string()),
            summary: "Contradictory".to_string(),
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: Some("LGTM".to_string()),
            severity_counts: Some(ReviewSeverityCounts {
                p0: 1,
                p1: 0,
                p2: 0,
            }),
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut explicit_lgtm_with_p0, &[], Some(&policy));
        assert_eq!(
            explicit_lgtm_with_p0.review_verdict.as_deref(),
            Some("NEEDS_FIX")
        );
        assert_eq!(
            explicit_lgtm_with_p0.goal_alignment.as_deref(),
            Some("PARTIAL")
        );

        let mut explicit_lgtm_with_gap = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: Some("PASS".to_string()),
            summary: "Open gap".to_string(),
            open_items: vec!["Fix null deref in auth".to_string()],
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: Some("LGTM".to_string()),
            severity_counts: Some(ReviewSeverityCounts {
                p0: 0,
                p1: 0,
                p2: 0,
            }),
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut explicit_lgtm_with_gap, &[], Some(&policy));
        assert_eq!(
            explicit_lgtm_with_gap.review_verdict.as_deref(),
            Some("NEEDS_FIX")
        );
        assert_eq!(
            explicit_lgtm_with_gap.goal_alignment.as_deref(),
            Some("PARTIAL")
        );

        let mut explicit_lgtm_blocked = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: Some("BLOCKED".to_string()),
            summary: "Blocked".to_string(),
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: Some("LGTM".to_string()),
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut explicit_lgtm_blocked, &[], Some(&policy));
        assert_eq!(
            explicit_lgtm_blocked.review_verdict.as_deref(),
            Some("BLOCKED")
        );

        // P1-1: bracketed severity prefix + confirmation phrasing must be preserved and downgrade PASS -> NEEDS_FIX/PARTIAL
        let mut bracket_p0_confirm = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: Some("PASS".to_string()),
            summary: "Bracketed blocker".to_string(),
            open_items: vec!["[P0] 待用户确认紧急回滚方案".to_string()],
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: None,
            severity_counts: None,
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut bracket_p0_confirm, &[], Some(&policy));
        assert_eq!(bracket_p0_confirm.open_items.len(), 1);
        assert_eq!(
            bracket_p0_confirm.review_verdict.as_deref(),
            Some("NEEDS_FIX")
        );
        assert_eq!(
            bracket_p0_confirm.goal_alignment.as_deref(),
            Some("PARTIAL")
        );

        // DRF-20261223-FCA2D9: out-of-scope pre-existing informational notes must NOT downgrade PASS/LGTM
        let turn78_note = "Pre-existing markdown-only vendor drift in magicbase/vendor and magiccas/vendor from earlier doc-path cleanup commits remains outside this task scope";
        assert!(is_out_of_scope_informational_open_item(turn78_note));
        assert!(is_out_of_scope_informational_open_item(
            "magicbase/vendor 的既有文档漂移属于本任务范围外"
        ));
        assert!(is_out_of_scope_informational_open_item(
            "历史遗留脚本与本次修改无关"
        ));
        assert!(is_out_of_scope_informational_open_item(
            "Pre-existing doc drift is unrelated to this fix"
        ));
        assert!(is_out_of_scope_informational_open_item(
            "既有文档漂移与本次修复无关"
        ));
        let mut clean_with_oos = crate::model::TurnHarvestRecord {
            scope: Some("TSK-BA91EF9F".to_string()),
            goal_alignment: Some("PASS".to_string()),
            summary: "Fixed 409 reinstall flow".to_string(),
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: Some("LGTM".to_string()),
            severity_counts: Some(ReviewSeverityCounts {
                p0: 0,
                p1: 0,
                p2: 0,
            }),
            open_items: vec![
                turn78_note.to_string(),
                "magicbase/vendor 既有 markdown 漂移超出本任务范围".to_string(),
            ],
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut clean_with_oos, &[], Some(&policy));
        assert!(
            clean_with_oos.open_items.is_empty(),
            "expected out-of-scope informational notes stripped on clean PASS/LGTM turn: {:?}",
            clean_with_oos.open_items
        );
        assert_eq!(clean_with_oos.goal_alignment.as_deref(), Some("PASS"));
        assert_eq!(clean_with_oos.review_verdict.as_deref(), Some("LGTM"));

        // Adversarial or in-scope items must NEVER be stripped as out-of-scope informational notes.
        for must_keep in [
            "Fix null deref unrelated to this task",
            "[P1] pre-existing drift outside this task scope",
            "修复与本任务无关的 500 报错",
            "Local master commits are ahead=1 pending push",
            "Auth migration is still missing; pre-existing vendor drift is outside this task scope",
            "Auth migration is still missing, pre-existing vendor drift is outside this task scope",
            "Pre-existing vendor drift is outside this task scope, but auth migration is still pending",
            "单元测试尚未运行，既有 vendor 漂移超出本任务范围",
            "[TODO] pre-existing drift outside this task scope",
            "【待办】既有漂移超出本任务范围",
            "This auth issue is not out of scope",
            "Pre-existing drift is clearly not outside this task scope",
            "This issue is not unrelated to this task",
            "该问题并非超出本任务范围",
            "该问题不属于范围外",
            "该问题非范围外，仍需处理",
            "该问题并非与本任务无关",
            "Cleanup unused temp files outside this task scope",
            "Remove deprecated endpoints outside this task scope",
            "Still unverified on staging, unrelated to this change",
            "需清理临时文件，与本次修改无关",
        ] {
            assert!(
                !is_out_of_scope_informational_open_item(must_keep),
                "must NOT classify actionable/blocking item as out-of-scope info: {must_keep}"
            );
        }
        let kept_oos_on_partial = filter_harvest_open_items(
            vec!["Pre-existing drift outside this task scope".to_string()],
            true,
            Some("PARTIAL"),
            Some("NEEDS_FIX"),
            None,
        );
        assert_eq!(kept_oos_on_partial.len(), 1);

        // P2-3a: goal_alignment=None + review_verdict=None with P0/P1 or technical open_items reconciles symmetrically;
        // goal_alignment=None + review_verdict=BLOCKED reconciles goal_alignment=BLOCKED; all-empty stays None.
        let mut none_ga_with_p0 = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: None,
            summary: "Missing ga with p0".to_string(),
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: None,
            severity_counts: Some(ReviewSeverityCounts {
                p0: 1,
                p1: 0,
                p2: 0,
            }),
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut none_ga_with_p0, &[], Some(&policy));
        assert_eq!(none_ga_with_p0.review_verdict.as_deref(), Some("NEEDS_FIX"));
        assert_eq!(none_ga_with_p0.goal_alignment.as_deref(), Some("PARTIAL"));

        let mut none_ga_with_gap = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: None,
            summary: "Missing ga with gap".to_string(),
            open_items: vec!["Fix missing migration guard".to_string()],
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: None,
            severity_counts: None,
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut none_ga_with_gap, &[], Some(&policy));
        assert_eq!(
            none_ga_with_gap.review_verdict.as_deref(),
            Some("NEEDS_FIX")
        );
        assert_eq!(none_ga_with_gap.goal_alignment.as_deref(), Some("PARTIAL"));

        let mut none_ga_blocked = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: None,
            summary: "Missing ga blocked".to_string(),
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: Some("BLOCKED".to_string()),
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut none_ga_blocked, &[], Some(&policy));
        assert_eq!(none_ga_blocked.goal_alignment.as_deref(), Some("BLOCKED"));

        let mut none_ga_clean = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: None,
            summary: "Missing ga clean".to_string(),
            source_kind: "STRUCTURED_BLOCK".to_string(),
            review_verdict: None,
            severity_counts: None,
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut none_ga_clean, &[], Some(&policy));
        assert_eq!(none_ga_clean.goal_alignment, None);
        assert_eq!(none_ga_clean.review_verdict, None);

        // Non-STRUCTURED_BLOCK leaves omitted review_verdict None.
        let mut fallback_harvest = crate::model::TurnHarvestRecord {
            scope: Some("TSK-1".to_string()),
            goal_alignment: Some("PASS".to_string()),
            summary: "Plain segment".to_string(),
            source_kind: "FINAL_SEGMENT".to_string(),
            ..Default::default()
        };
        reconcile_harvest_governance_fields(&mut fallback_harvest, &[], Some(&policy));
        assert_eq!(fallback_harvest.review_verdict, None);
    }

    #[test]
    fn compile_with_workspace_context_applies_layer3_override_and_non_pds_scope_downgrade() {
        let profile = GovernanceProfile {
            profile_id: "gov-rust".to_string(),
            slug: "rust-workspace".to_string(),
            name: "Rust".to_string(),
            category: GovernanceProfileCategory::Stack,
            owner_group: "default".to_string(),
            tags: vec![],
            description: String::new(),
            is_builtin: true,
            enabled: true,
            revision: 1,
            spec: GovernanceProfileSpec {
                charter_rules: vec!["Run cargo clippy".to_string()],
                preflight_checklist: vec![],
                review_policy: GovernanceReviewPolicy {
                    auto_review_mode: AutoReviewMode::Off,
                    auto_remediate_mode: AutoRemediateMode::BlockingOnly,
                    ..Default::default()
                },
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "rust-fmt".to_string(),
                    name: "Fmt".to_string(),
                    file_globs: vec!["**/*.rs".to_string()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "cargo fmt --all -- --check".to_string(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 120,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: Vec::new(),
                }],
                playbook_markdown: String::new(),
                p0_invariants: Vec::new(),
            },
            bound_workspace_count: 1,
            created_at: "2026-12-19T00:00:00Z".to_string(),
            updated_at: "2026-12-19T00:00:00Z".to_string(),
            auto_attach_rules: None,
        };
        let bindings = vec![ResolvedGovernanceBinding {
            resolved_revision: 1,
            resolved_spec: profile.spec.clone(),
            profile,
            version_mode: GovernanceVersionMode::FollowLatest,
            pinned_revision: None,
            sort_order: 1,
            disabled_guard_rule_ids: vec![],
            extra_charter_rules: vec![],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
        }];
        let base = compile_effective_governance_policy_pure("WS-L3", 1, &bindings).unwrap();
        assert_eq!(base.review_policy.auto_review_mode, AutoReviewMode::Off);
        assert_eq!(base.guard_rules[0].cwd_scope, GuardCwdScope::DataRepo);
        let base_md = base
            .materializations
            .iter()
            .find(|m| m.rel_path == "_effective_playbook.md")
            .unwrap();
        assert!(
            base_md
                .content_markdown
                .contains("- Auto independent review mode: OFF")
        );

        let ov = WorkspaceAutoReviewOverride {
            auto_review_mode: Some(AutoReviewMode::OnRisky),
            auto_remediate_mode: Some(AutoRemediateMode::BlockingOnly),
            ..Default::default()
        };
        let with_ctx = compile_effective_governance_policy_with_workspace_context(
            "WS-L3",
            2,
            &bindings,
            Some(&ov),
            false,
        )
        .unwrap();
        assert_eq!(
            with_ctx.review_policy.auto_review_mode,
            AutoReviewMode::OnRisky
        );
        assert_eq!(with_ctx.guard_rules[0].cwd_scope, GuardCwdScope::DataRoot);
        assert_ne!(with_ctx.compiled_hash, base.compiled_hash);
        let ctx_md = with_ctx
            .materializations
            .iter()
            .find(|m| m.rel_path == "_effective_playbook.md")
            .unwrap();
        assert!(
            ctx_md
                .content_markdown
                .contains("- Auto independent review mode: ON_RISKY")
        );
        assert!(ctx_md.content_markdown.contains("scope: DATA_ROOT"));
    }

    #[test]
    fn p2_5_decision_turn_plan_choice_filter_preserves_fail_closed_defect_guard() {
        let t367_item = "待用户预览原型并确认交互细节及 3 项设计选择（触发与推基线规则、评审摘要持久化策略、方案 A 一并收口 F-01..F-16 或方案 B）";
        let en_choice = "Pending user choice between Plan A and Plan B";
        let en_selection = "Awaiting user selection of Option A/B";
        let t366_defect_item = "待用户确认 3 项设计决策：防重复触发与跳过推进基线策略、评审内联历史保留策略、以及是否按推荐方案 A 一并收口 RCY-79F1CF27528A 已核实的 F-01..F-16 缺陷";
        let en_defect_choice = "Pending user choice before fixing broken API crash";
        let en_tech_selection = "Needs model selection fallback in scheduler";
        let en_tech_choice = "Requires provider choice validation in config";
        let en_tech_branch = "Pending branch selection for release pipeline";

        assert!(is_human_confirmation_open_item(t367_item));
        assert!(is_human_confirmation_open_item(en_choice));
        assert!(is_human_confirmation_open_item(en_selection));
        assert!(!is_human_confirmation_open_item(t366_defect_item));
        assert!(!is_human_confirmation_open_item(en_defect_choice));
        assert!(!is_human_confirmation_open_item(en_tech_selection));
        assert!(!is_human_confirmation_open_item(en_tech_choice));
        assert!(!is_human_confirmation_open_item(en_tech_branch));

        let filtered = filter_harvest_open_items(
            vec![
                t367_item.into(),
                en_choice.into(),
                en_selection.into(),
                t366_defect_item.into(),
                en_defect_choice.into(),
                en_tech_selection.into(),
                en_tech_choice.into(),
                en_tech_branch.into(),
            ],
            true,
            Some("PASS"),
            Some("LGTM"),
            Some(ReviewSeverityCounts {
                p0: 0,
                p1: 0,
                p2: 0,
            }),
        );
        assert_eq!(
            filtered,
            vec![
                t366_defect_item.to_string(),
                en_defect_choice.to_string(),
                en_tech_selection.to_string(),
                en_tech_choice.to_string(),
                en_tech_branch.to_string(),
            ]
        );

        let profile = GovernanceProfile {
            profile_id: "gov-p25".into(),
            slug: "p25-prof".into(),
            name: "P2-5 Prof".into(),
            category: GovernanceProfileCategory::Core,
            owner_group: "default".into(),
            tags: vec![],
            description: String::new(),
            is_builtin: false,
            enabled: true,
            revision: 1,
            spec: GovernanceProfileSpec::default(),
            bound_workspace_count: 1,
            created_at: "2026-12-19T00:00:00Z".into(),
            updated_at: "2026-12-19T00:00:00Z".into(),
            auto_attach_rules: None,
        };
        let bindings = vec![ResolvedGovernanceBinding {
            resolved_revision: 1,
            resolved_spec: profile.spec.clone(),
            profile,
            version_mode: GovernanceVersionMode::FollowLatest,
            pinned_revision: None,
            sort_order: 1,
            disabled_guard_rule_ids: vec![],
            extra_charter_rules: vec![],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
        }];
        let policy = compile_effective_governance_policy_pure("WS-P25", 1, &bindings).unwrap();
        let md = policy
            .materializations
            .iter()
            .find(|m| m.rel_path == "_effective_playbook.md")
            .unwrap();
        assert!(
            md.content_markdown
                .contains("Harvest open_items[] scope: technical P0/P1 gaps only")
        );
    }

    #[test]
    fn repo_selector_markers_l2_overrides_and_context_aware_t0_anchor() {
        assert!(repo_selector_matches(
            "magic*,!magicwebportal",
            "magicbase",
            "magicbase"
        ));
        assert!(!repo_selector_matches(
            "magic*,!magicwebportal",
            "magicwebportal",
            "magicwebportal"
        ));
        assert!(repo_selector_matches(
            "!magicdatahub",
            "magicrunner",
            "magicrunner"
        ));
        assert!(!repo_selector_matches(
            "!magicdatahub",
            "magicdatahub",
            "magicdatahub"
        ));
        assert!(validate_repo_selector("g1", "magic*,!magicwebportal").is_ok());
        assert!(validate_repo_selector("g1", "a,,b").is_err());
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!(null)).unwrap(),
            None
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!("")).unwrap(),
            None
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!("   ")).unwrap(),
            None
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!("magic*,!magicwebportal"))
                .unwrap(),
            Some("magic*,!magicwebportal".into())
        );
        let malformed = normalize_repo_selector_json_value(&serde_json::json!("a,,b"))
            .unwrap()
            .unwrap();
        assert_eq!(malformed, "a,,b");
        assert!(validate_repo_selector("g1", &malformed).is_err());
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!([])).unwrap(),
            None
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!([""])).unwrap(),
            None
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!(["magicrust", "magiccore"]))
                .unwrap(),
            Some("magicrust,magiccore".into())
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!([
                "magic*",
                "!magicwebportal",
                "magic*"
            ]))
            .unwrap(),
            Some("magic*,!magicwebportal".into())
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!(["a, b", "c"])).unwrap(),
            Some("a,b,c".into())
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!({})).unwrap(),
            None
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!({
                "include": ["magic*"],
                "exclude": ["magicwebportal"]
            }))
            .unwrap(),
            Some("magic*,!magicwebportal".into())
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!({
                "repo_ids": "r1,r2",
                "exclude": ["!r3"]
            }))
            .unwrap(),
            Some("r1,r2,!r3".into())
        );
        assert_eq!(
            normalize_repo_selector_json_value(&serde_json::json!({
                "include": [],
                "exclude": []
            }))
            .unwrap(),
            None
        );
        for bad in [
            serde_json::json!(123),
            serde_json::json!(true),
            serde_json::json!([123]),
            serde_json::json!({ "unknown": ["a"] }),
            serde_json::json!({ "include": 42 }),
            serde_json::json!({ "exclude": ["!"] }),
            serde_json::json!(["bad\nrepo"]),
        ] {
            assert!(
                normalize_repo_selector_json_value(&bad).is_err(),
                "expected error for {bad}"
            );
        }
        assert!(validate_repo_marker_files("g1", &["go.mod".into()]).is_ok());
        assert!(validate_repo_marker_files("g1", &["../go.mod".into()]).is_err());

        let def_globs = default_sensitive_path_globs();
        assert!(matches_sensitive_path_globs(
            &def_globs,
            "crates/taskflow-storage/migrations/0030.sql"
        ));
        assert!(matches_sensitive_path_globs(
            &def_globs,
            "magicbase/db/migrations/0001_init.sql"
        ));

        let mk_prof = |id: &str, slug: &str, spec: GovernanceProfileSpec| GovernanceProfile {
            profile_id: id.into(),
            slug: slug.into(),
            name: slug.into(),
            category: if slug == "core-engineering" {
                GovernanceProfileCategory::Core
            } else {
                GovernanceProfileCategory::Stack
            },
            owner_group: "default".into(),
            tags: vec![],
            description: String::new(),
            is_builtin: false,
            enabled: true,
            revision: 1,
            spec,
            bound_workspace_count: 1,
            created_at: String::new(),
            updated_at: String::new(),
            auto_attach_rules: None,
        };
        let core = mk_prof(
            "p-core",
            "core-engineering",
            GovernanceProfileSpec {
                charter_rules: vec!["Core rule A".into(), "Core rule B".into()],
                ..Default::default()
            },
        );
        let go_prof = mk_prof(
            "p-go",
            "go-web-makefile",
            GovernanceProfileSpec {
                charter_rules: vec![
                    "Go rule fmt-check".into(),
                    "Go rule vet-check across all packages and sub-modules".into(),
                    "Go rule race-detector required for concurrent handler code".into(),
                    "Go rule structured-error wrapping without silent swallows".into(),
                    "Go rule bounded-timeout on outbound HTTP client requests".into(),
                    "Go rule explicit-context propagation across service calls".into(),
                    "Go rule avoid-unbounded goroutine spawning in request paths".into(),
                ],
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "go-unit-tests".into(),
                    name: "Go tests".into(),
                    file_globs: vec!["**/*.go".into(), "Makefile".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    command: "make test".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    timeout_secs: 120,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: Vec::new(),
                }],
                ..Default::default()
            },
        );
        let fe_prof = mk_prof(
            "p-fe",
            "frontend-web",
            GovernanceProfileSpec {
                charter_rules: vec!["Frontend zero-inline CSP rule".into()],
                ..Default::default()
            },
        );

        let bindings = vec![
            ResolvedGovernanceBinding {
                resolved_revision: 1,
                resolved_spec: core.spec.clone(),
                profile: core,
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                sort_order: 1,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec!["L2 workspace rule".into()],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
            },
            ResolvedGovernanceBinding {
                resolved_revision: 1,
                resolved_spec: go_prof.spec.clone(),
                profile: go_prof,
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                sort_order: 2,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![WorkspaceGuardRuleOverride {
                    rule_id: "go-unit-tests".into(),
                    repo_selector: Some("!magicwebportal".into()),
                    repo_marker_files: Some(vec!["go.mod".into()]),
                    enforcement: Some(GuardEnforcementMode::Required),
                    ..Default::default()
                }],
                extra_guard_rules: vec![GovernanceGuardRule {
                    rule_id: "portal-lint".into(),
                    name: "Portal lint".into(),
                    file_globs: vec!["src/**".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: Some("magicwebportal".into()),
                    repo_marker_files: vec!["package.json".into()],
                    command: "make lint".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 120,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: Vec::new(),
                }],
            },
            ResolvedGovernanceBinding {
                resolved_revision: 1,
                resolved_spec: fe_prof.spec.clone(),
                profile: fe_prof,
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                sort_order: 3,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
            },
        ];

        let compiled = compile_effective_governance_policy_pure("WS-TEST", 2, &bindings).unwrap();
        let go_g = compiled
            .guard_rules
            .iter()
            .find(|g| g.rule_id == "go-unit-tests")
            .unwrap();
        assert_eq!(go_g.repo_selector.as_deref(), Some("!magicwebportal"));
        assert_eq!(go_g.repo_marker_files, vec!["go.mod"]);
        assert_eq!(go_g.enforcement, GuardEnforcementMode::Required);
        let portal_g = compiled
            .guard_rules
            .iter()
            .find(|g| g.rule_id == "portal-lint")
            .unwrap();
        assert_eq!(portal_g.source_profile_slug, "workspace:go-web-makefile");
        assert_eq!(portal_g.repo_marker_files, vec!["package.json"]);

        let fe_anchor =
            build_context_aware_t0_policy_anchor(&compiled, &["frontend-web".into()], true);
        assert!(fe_anchor.chars().count() <= GOVERNANCE_T0_ANCHOR_MAX_CHARS);
        let l2_pos = fe_anchor.find("L2 workspace rule").unwrap();
        let fe_pos = fe_anchor.find("Frontend zero-inline CSP rule").unwrap();
        assert!(l2_pos < fe_pos);
        assert!(fe_anchor.contains("_effective_playbook.md"));
    }

    #[test]
    fn t0_policy_anchor_round_robins_across_profiles_within_expanded_budget() {
        assert_eq!(GOVERNANCE_T0_ANCHOR_MAX_CHARS, 520);
        let mk_prof = |id: &str, slug: &str, spec: GovernanceProfileSpec| GovernanceProfile {
            profile_id: id.into(),
            slug: slug.into(),
            name: slug.into(),
            category: GovernanceProfileCategory::Stack,
            owner_group: "default".into(),
            tags: vec![],
            description: String::new(),
            is_builtin: false,
            enabled: true,
            revision: 1,
            spec,
            created_at: "2026-12-28T00:00:00Z".into(),
            updated_at: "2026-12-28T00:00:00Z".into(),
            bound_workspace_count: 0,
            auto_attach_rules: None,
        };
        let core_spec = GovernanceProfileSpec {
            charter_rules: vec!["CoreRule1".into(), "CoreRule2".into()],
            ..Default::default()
        };
        let go_spec = GovernanceProfileSpec {
            charter_rules: vec!["GoRule1".into()],
            ..Default::default()
        };
        let node_spec = GovernanceProfileSpec {
            charter_rules: vec!["NodeRule1".into()],
            ..Default::default()
        };
        let bindings = vec![
            ResolvedGovernanceBinding {
                profile: mk_prof("p-core", "core-engineering", core_spec.clone()),
                resolved_revision: 1,
                resolved_spec: core_spec,
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                sort_order: 1,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
            },
            ResolvedGovernanceBinding {
                profile: mk_prof("p-go", "go-web-makefile", go_spec.clone()),
                resolved_revision: 1,
                resolved_spec: go_spec,
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                sort_order: 2,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
            },
            ResolvedGovernanceBinding {
                profile: mk_prof("p-node", "node-web-project", node_spec.clone()),
                resolved_revision: 1,
                resolved_spec: node_spec,
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                sort_order: 3,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
            },
        ];
        let compiled = compile_effective_governance_policy_pure("WS-RR", 1, &bindings).unwrap();
        assert!(compiled.t0_compiled_anchor.chars().count() <= GOVERNANCE_T0_ANCHOR_MAX_CHARS);
        let core1 = compiled.t0_compiled_anchor.find("CoreRule1").unwrap();
        let go1 = compiled.t0_compiled_anchor.find("GoRule1").unwrap();
        let node1 = compiled.t0_compiled_anchor.find("NodeRule1").unwrap();
        let core2 = compiled.t0_compiled_anchor.find("CoreRule2").unwrap();
        assert!(core1 < go1 && go1 < node1 && node1 < core2);
    }

    #[test]
    fn rcy_9fa211_f09_review_cycle_soft_timeout_validation() {
        for ok_secs in [0u64, 1800, GOVERNANCE_MAX_REVIEW_CYCLE_SOFT_TIMEOUT_SECS] {
            let ov = WorkspaceAutoReviewOverride {
                review_cycle_soft_timeout_secs: Some(ok_secs),
                ..Default::default()
            };
            assert!(ov.validate().is_ok(), "override {ok_secs} should pass");

            let spec = GovernanceProfileSpec {
                review_policy: GovernanceReviewPolicy {
                    review_cycle_soft_timeout_secs: ok_secs,
                    ..Default::default()
                },
                ..Default::default()
            };
            assert!(
                validate_governance_profile_spec(&spec).is_ok(),
                "spec {ok_secs} should pass"
            );
        }

        let too_big = GOVERNANCE_MAX_REVIEW_CYCLE_SOFT_TIMEOUT_SECS + 1;
        let bad_ov = WorkspaceAutoReviewOverride {
            review_cycle_soft_timeout_secs: Some(too_big),
            ..Default::default()
        };
        assert!(bad_ov.validate().is_err());

        let bad_spec = GovernanceProfileSpec {
            review_policy: GovernanceReviewPolicy {
                review_cycle_soft_timeout_secs: too_big,
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(validate_governance_profile_spec(&bad_spec).is_err());
    }

    #[test]
    fn v217_review_agent_profile_and_endpoint_validate_normalize_and_compile() {
        let legacy_json = r#"{"auto_review_mode":"ADAPTIVE","review_model":"gpt-4.1"}"#;
        let legacy: WorkspaceAutoReviewOverride = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(legacy.review_agent_profile, None);
        assert_eq!(legacy.review_llm_endpoint_resource_id, None);
        assert!(legacy.validate().is_ok());

        let bad_prof = WorkspaceAutoReviewOverride {
            review_agent_profile: Some("bad profile".into()),
            ..Default::default()
        };
        assert!(bad_prof.validate().is_err());
        let bad_ep = GovernanceProfileSpec {
            review_policy: GovernanceReviewPolicy {
                review_llm_endpoint_resource_id: Some("res\nbad".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(validate_governance_profile_spec(&bad_spec_with_ep(&bad_ep)).is_err());

        let b1 = ResolvedGovernanceBinding {
            profile: GovernanceProfile {
                profile_id: "gov-a".into(),
                slug: "a".into(),
                name: "A".into(),
                category: GovernanceProfileCategory::Core,
                owner_group: "default".into(),
                tags: vec![],
                description: String::new(),
                is_builtin: false,
                enabled: true,
                revision: 1,
                spec: GovernanceProfileSpec::default(),
                bound_workspace_count: 1,
                created_at: String::new(),
                updated_at: String::new(),
                auto_attach_rules: None,
            },
            resolved_revision: 1,
            resolved_spec: GovernanceProfileSpec {
                review_policy: GovernanceReviewPolicy {
                    review_agent_profile: Some("  workorch  ".into()),
                    review_llm_endpoint_resource_id: Some("  RES-GP-LLM  ".into()),
                    ..Default::default()
                },
                ..Default::default()
            },
            version_mode: GovernanceVersionMode::FollowLatest,
            pinned_revision: None,
            sort_order: 0,
            disabled_guard_rule_ids: vec![],
            extra_charter_rules: vec![],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
        };
        let compiled = compile_effective_governance_policy_pure("WS-V217", 1, &[b1]).unwrap();
        assert_eq!(
            compiled.review_policy.review_agent_profile.as_deref(),
            Some("workorch")
        );
        assert_eq!(
            compiled
                .review_policy
                .review_llm_endpoint_resource_id
                .as_deref(),
            Some("RES-GP-LLM")
        );

        let ov = WorkspaceAutoReviewOverride {
            review_agent_profile: Some("custom-acp".into()),
            review_llm_endpoint_resource_id: Some("RES-WS-LLM".into()),
            ..Default::default()
        };
        let overridden = compiled
            .review_policy
            .apply_workspace_auto_review_override(Some(&ov));
        assert_eq!(
            overridden.review_agent_profile.as_deref(),
            Some("custom-acp")
        );
        assert_eq!(
            overridden.review_llm_endpoint_resource_id.as_deref(),
            Some("RES-WS-LLM")
        );

        // Switching review_agent_profile without review_model clears inherited model & thought_level.
        let agy_policy = GovernanceReviewPolicy {
            review_agent_profile: Some("agy".into()),
            review_model: Some("gemini-4-neon".into()),
            review_thought_level: Some("high".into()),
            ..Default::default()
        };
        let switched_wo =
            agy_policy.apply_workspace_auto_review_override(Some(&WorkspaceAutoReviewOverride {
                review_agent_profile: Some("workorch".into()),
                ..Default::default()
            }));
        assert_eq!(
            switched_wo.review_agent_profile.as_deref(),
            Some("workorch")
        );
        assert_eq!(switched_wo.review_model, None);
        assert_eq!(switched_wo.review_thought_level, None);

        // Switching from None profile to workorch clears inherited model while keeping explicit thought_level.
        let unset_policy = GovernanceReviewPolicy {
            review_model: Some("gemini-4-neon".into()),
            review_thought_level: Some("high".into()),
            ..Default::default()
        };
        let switched_from_none =
            unset_policy.apply_workspace_auto_review_override(Some(&WorkspaceAutoReviewOverride {
                review_agent_profile: Some("workorch".into()),
                review_thought_level: Some("medium".into()),
                ..Default::default()
            }));
        assert_eq!(
            switched_from_none.review_agent_profile.as_deref(),
            Some("workorch")
        );
        assert_eq!(switched_from_none.review_model, None);
        assert_eq!(
            switched_from_none.review_thought_level.as_deref(),
            Some("medium")
        );

        // Keeping the same profile preserves inherited model/thought_level.
        let same_prof =
            agy_policy.apply_workspace_auto_review_override(Some(&WorkspaceAutoReviewOverride {
                review_agent_profile: Some("AGY".into()),
                ..Default::default()
            }));
        assert_eq!(same_prof.review_model.as_deref(), Some("gemini-4-neon"));
        assert_eq!(same_prof.review_thought_level.as_deref(), Some("high"));

        // Merging [A(workorch, None), B(agy, gemini-4-neon)] must NOT attach B's model to A's engine.
        let make_binding =
            |id: &str, sort: i32, rp: GovernanceReviewPolicy| ResolvedGovernanceBinding {
                profile: GovernanceProfile {
                    profile_id: id.into(),
                    slug: id.into(),
                    name: id.into(),
                    category: GovernanceProfileCategory::Core,
                    owner_group: "default".into(),
                    tags: vec![],
                    description: String::new(),
                    is_builtin: false,
                    enabled: true,
                    revision: 1,
                    spec: GovernanceProfileSpec::default(),
                    bound_workspace_count: 1,
                    created_at: String::new(),
                    updated_at: String::new(),
                    auto_attach_rules: None,
                },
                resolved_revision: 1,
                resolved_spec: GovernanceProfileSpec {
                    review_policy: rp,
                    ..Default::default()
                },
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                sort_order: sort,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
            };
        let compiled_ab = compile_effective_governance_policy_pure(
            "WS-V217-AB",
            1,
            &[
                make_binding(
                    "gov-wo",
                    0,
                    GovernanceReviewPolicy {
                        review_agent_profile: Some("workorch".into()),
                        ..Default::default()
                    },
                ),
                make_binding(
                    "gov-agy",
                    1,
                    GovernanceReviewPolicy {
                        review_agent_profile: Some("agy".into()),
                        review_model: Some("gemini-4-neon".into()),
                        review_thought_level: Some("high".into()),
                        ..Default::default()
                    },
                ),
            ],
        )
        .unwrap();
        assert_eq!(
            compiled_ab.review_policy.review_agent_profile.as_deref(),
            Some("workorch")
        );
        assert_eq!(compiled_ab.review_policy.review_model, None);
        assert_eq!(compiled_ab.review_policy.review_thought_level, None);

        // Merging [A(None, gemini-4-neon), B(workorch, None)] must also NOT leak A's unowned model onto workorch.
        let compiled_ba = compile_effective_governance_policy_pure(
            "WS-V217-BA",
            1,
            &[
                make_binding(
                    "gov-none",
                    0,
                    GovernanceReviewPolicy {
                        review_model: Some("gemini-4-neon".into()),
                        review_thought_level: Some("high".into()),
                        ..Default::default()
                    },
                ),
                make_binding(
                    "gov-wo",
                    1,
                    GovernanceReviewPolicy {
                        review_agent_profile: Some("workorch".into()),
                        ..Default::default()
                    },
                ),
            ],
        )
        .unwrap();
        assert_eq!(
            compiled_ba.review_policy.review_agent_profile.as_deref(),
            Some("workorch")
        );
        assert_eq!(compiled_ba.review_policy.review_model, None);
        assert_eq!(compiled_ba.review_policy.review_thought_level, None);
    }

    fn bad_spec_with_ep(spec: &GovernanceProfileSpec) -> GovernanceProfileSpec {
        spec.clone()
    }

    #[test]
    fn governance_enum_parsers_accept_canonical_and_variant_casings() {
        for raw in [
            "DATA_ROOT",
            "DataRoot",
            "DATAROOT",
            "data-root",
            " data root ",
        ] {
            assert_eq!(
                GuardCwdScope::parse(raw),
                Some(GuardCwdScope::DataRoot),
                "raw={raw}"
            );
        }
        for raw in [
            "DATA_REPO",
            "DataRepo",
            "DATAREPO",
            "data-repo",
            "data repo",
        ] {
            assert_eq!(
                GuardCwdScope::parse(raw),
                Some(GuardCwdScope::DataRepo),
                "raw={raw}"
            );
        }
        for raw in [
            "WORKSPACE",
            "Workspace",
            "WORKSPACE_ROOT",
            "workspace-root",
            "WorkSpaceRoot",
        ] {
            assert_eq!(
                GuardCwdScope::parse(raw),
                Some(GuardCwdScope::Workspace),
                "raw={raw}"
            );
        }
        assert_eq!(GuardCwdScope::parse("INVALID"), None);
        assert_eq!(GuardCwdScope::parse(""), None);

        assert_eq!(
            GuardEnforcementMode::parse("Required"),
            Some(GuardEnforcementMode::Required)
        );
        assert_eq!(
            GuardEnforcementMode::parse("advisory"),
            Some(GuardEnforcementMode::Advisory)
        );
        assert_eq!(GuardEnforcementMode::parse("WARN"), None);

        assert_eq!(
            GovernanceVersionMode::parse("FollowLatest"),
            Some(GovernanceVersionMode::FollowLatest)
        );
        assert_eq!(
            GovernanceVersionMode::parse("follow-latest"),
            Some(GovernanceVersionMode::FollowLatest)
        );
        assert_eq!(
            GovernanceVersionMode::parse("PinnedRevision"),
            Some(GovernanceVersionMode::PinnedRevision)
        );
        assert_eq!(
            GovernanceVersionMode::parse("PINNED-REVISION"),
            Some(GovernanceVersionMode::PinnedRevision)
        );
        assert_eq!(GovernanceVersionMode::parse("LATEST"), None);

        assert_eq!(AutoReviewMode::parse("off"), Some(AutoReviewMode::Off));
        assert_eq!(
            AutoReviewMode::parse("OnRisky"),
            Some(AutoReviewMode::OnRisky)
        );
        assert_eq!(
            AutoReviewMode::parse("on-risky"),
            Some(AutoReviewMode::OnRisky)
        );
        assert_eq!(
            AutoReviewMode::parse("Adaptive"),
            Some(AutoReviewMode::Adaptive)
        );
        assert_eq!(AutoReviewMode::parse("ALWAYS"), None);

        assert_eq!(
            AutoRemediateMode::parse("off"),
            Some(AutoRemediateMode::Off)
        );
        assert_eq!(
            AutoRemediateMode::parse("BlockingOnly"),
            Some(AutoRemediateMode::BlockingOnly)
        );
        assert_eq!(
            AutoRemediateMode::parse("blocking-only"),
            Some(AutoRemediateMode::BlockingOnly)
        );
        assert_eq!(
            AutoRemediateMode::parse("AllFindings"),
            Some(AutoRemediateMode::AllFindings)
        );
        assert_eq!(
            AutoRemediateMode::parse("all-findings"),
            Some(AutoRemediateMode::AllFindings)
        );
        assert_eq!(AutoRemediateMode::parse("AUTO"), None);
    }

    #[test]
    fn infer_stack_markers_and_globs_handle_root_and_subdir_override_commands() {
        assert_eq!(
            infer_implicit_stack_markers_for_command("cargo test --workspace --lib"),
            &["Cargo.toml"]
        );
        assert_eq!(
            infer_implicit_stack_markers_for_command("TMPDIR=/tmp go test -count=1 ./..."),
            &["go.mod"]
        );
        assert_eq!(
            infer_implicit_stack_markers_for_command("make test"),
            &["Makefile", "GNUmakefile", "makefile"]
        );
        assert_eq!(
            infer_implicit_stack_markers_for_command("npm test"),
            &["package.json"]
        );
        assert_eq!(
            infer_implicit_stack_markers_for_command("pnpm test"),
            &["package.json"]
        );
        assert_eq!(
            infer_implicit_stack_markers_for_command("yarn test"),
            &["package.json"]
        );
        assert_eq!(
            infer_default_stack_globs_for_command("cargo test --workspace --lib"),
            &["**/*.rs", "**/Cargo.toml", "**/Cargo.lock"]
        );
        assert_eq!(
            infer_default_stack_globs_for_command("go test ./..."),
            &["**/*.go", "**/go.mod", "**/go.sum"]
        );

        for override_cmd in [
            "cargo test --manifest-path rust/Cargo.toml",
            "cargo test --manifest-path=rust/Cargo.toml",
            "go -C api test ./...",
            "go test -C api ./...",
            "make -C sub test",
            "make -Csub test",
            "make --directory=sub test",
            "make -f build/ci.mk test",
            "make --makefile=build/ci.mk test",
            "npm --prefix frontend test",
            "npm -w web test",
            "pnpm --dir web test",
            "pnpm -C web test",
            "pnpm --filter web test",
            "yarn --cwd web test",
            "yarn workspace web test",
        ] {
            assert!(
                infer_implicit_stack_markers_for_command(override_cmd).is_empty(),
                "expected no implicit root marker for override command: {override_cmd}"
            );
        }
    }

    #[test]
    fn guard_override_timeout_secs_fingerprint_and_sensitive_globs() {
        for bad_ts in [9u64, 601u64] {
            let bad = WorkspaceGuardRuleOverride {
                rule_id: "go-unit-tests".into(),
                timeout_secs: Some(bad_ts),
                ..Default::default()
            };
            assert!(
                validate_workspace_guard_override(&bad).is_err(),
                "timeout_secs={bad_ts} must be rejected"
            );
        }

        let good_ov = WorkspaceGuardRuleOverride {
            rule_id: "go-unit-tests".into(),
            timeout_secs: Some(240),
            ..Default::default()
        };
        assert!(validate_workspace_guard_override(&good_ov).is_ok());

        let prof = GovernanceProfile {
            profile_id: "p-go".into(),
            slug: "go-stack".into(),
            name: "Go".into(),
            category: GovernanceProfileCategory::Stack,
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            is_builtin: false,
            enabled: true,
            revision: 1,
            spec: GovernanceProfileSpec {
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "go-unit-tests".into(),
                    name: "Go unit tests".into(),
                    file_globs: vec!["**/*.go".into(), "go.mod".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["go.mod".into()],
                    command: "go test ./...".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 120,
                    platforms: vec!["Linux".into()],
                    required_tools: vec!["Go".into()],
                    covers_rule_tags: Vec::new(),
                }],
                ..Default::default()
            },
            bound_workspace_count: 1,
            created_at: "2026-12-27T00:00:00Z".into(),
            updated_at: "2026-12-27T00:00:00Z".into(),
            auto_attach_rules: None,
        };
        let compiled_base = compile_effective_governance_policy_with_workspace_context(
            "WS-FP",
            1,
            &[ResolvedGovernanceBinding {
                resolved_revision: 1,
                resolved_spec: prof.spec.clone(),
                profile: prof.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                sort_order: 1,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
            }],
            None,
            true,
        )
        .unwrap();
        let compiled_ov = compile_effective_governance_policy_with_workspace_context(
            "WS-FP",
            2,
            &[ResolvedGovernanceBinding {
                resolved_revision: 1,
                resolved_spec: prof.spec.clone(),
                profile: prof,
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                sort_order: 1,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![good_ov],
                extra_guard_rules: vec![],
            }],
            None,
            true,
        )
        .unwrap();
        let base_rule = &compiled_base.guard_rules[0];
        let ov_rule = &compiled_ov.guard_rules[0];
        assert_eq!(ov_rule.timeout_secs, 240);
        let fp_base = base_rule.spec_fingerprint();
        assert_eq!(fp_base.len(), 12);
        assert_eq!(fp_base, base_rule.spec_fingerprint());
        assert_ne!(fp_base, ov_rule.spec_fingerprint());

        let mut reordered = base_rule.clone();
        reordered.file_globs.reverse();
        reordered.platforms = vec!["linux".into()];
        assert_eq!(fp_base, reordered.spec_fingerprint());

        for mut_kind in ["command", "globs", "markers", "enforcement"] {
            let mut m = base_rule.clone();
            match mut_kind {
                "command" => m.command = "go test -race ./...".into(),
                "globs" => m.file_globs.push("**/*.sql".into()),
                "markers" => m.repo_marker_files.push("Makefile".into()),
                "enforcement" => m.enforcement = GuardEnforcementMode::Advisory,
                _ => unreachable!(),
            }
            assert_ne!(
                fp_base,
                m.spec_fingerprint(),
                "fingerprint must change on {mut_kind}"
            );
        }

        let def_globs = default_sensitive_path_globs();
        for hit in [
            "go.mod",
            "go.sum",
            "package.json",
            ".github/workflows/release.yml",
            "services/api/go.mod",
            "magicplatform/go.sum",
            "frontend/package.json",
            "magicplatform/.github/workflows/ci.yml",
        ] {
            assert!(
                matches_sensitive_path_globs(&def_globs, hit),
                "expected sensitive path hit for {hit}"
            );
        }
        for miss in ["frontend/src/utils.js", "docs/package.json.md"] {
            assert!(
                !matches_sensitive_path_globs(&def_globs, miss),
                "expected no sensitive path hit for {miss}"
            );
        }
    }

    #[test]
    fn guard_skip_reason_serde_infer_and_compat() {
        for reason in [
            GuardSkipReason::MarkerMismatch,
            GuardSkipReason::NoChangedFiles,
            GuardSkipReason::NoAffectedTarget,
            GuardSkipReason::ReadOnlyRepo,
            GuardSkipReason::DataStoreUnavailable,
            GuardSkipReason::Other,
        ] {
            let encoded = serde_json::to_string(&reason).unwrap();
            let decoded: GuardSkipReason = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, reason);
            assert_eq!(GuardSkipReason::parse(reason.as_str()), Some(reason));
        }
        assert!(GuardSkipReason::MarkerMismatch.is_marker_mismatch());
        assert!(!GuardSkipReason::NoChangedFiles.is_marker_mismatch());
        assert!(GuardSkipReason::NoChangedFiles.is_normal_no_change_skip());
        assert!(GuardSkipReason::NoAffectedTarget.is_normal_no_change_skip());
        assert!(!GuardSkipReason::MarkerMismatch.is_normal_no_change_skip());
        assert_eq!(GuardSkipReason::parse("UNKNOWN_X"), None);

        assert_eq!(
            GuardSkipReason::infer_from_output_tail("data repo does not match repo_marker_files"),
            Some(GuardSkipReason::MarkerMismatch)
        );
        assert_eq!(
            GuardSkipReason::infer_from_output_tail(
                "no writable data repos matched repo_selector/repo_marker_files"
            ),
            Some(GuardSkipReason::MarkerMismatch)
        );
        assert_eq!(
            GuardSkipReason::infer_from_output_tail(
                "only binary crate(s) touched; no lib target affected"
            ),
            Some(GuardSkipReason::NoAffectedTarget)
        );
        assert_eq!(
            GuardSkipReason::infer_from_output_tail("no single-root data files matched file_globs"),
            Some(GuardSkipReason::NoChangedFiles)
        );
        assert_eq!(
            GuardSkipReason::infer_from_output_tail("single-root data repo is READ_ONLY_PULL"),
            Some(GuardSkipReason::ReadOnlyRepo)
        );
        assert_eq!(
            GuardSkipReason::infer_from_output_tail("data_dir does not exist"),
            Some(GuardSkipReason::DataStoreUnavailable)
        );
        // Legacy ambiguous combined message stays None so self-inspection falls back to zero-exec.
        assert_eq!(
            GuardSkipReason::infer_from_output_tail(
                "no writable data repos matched rule/markers/file_globs"
            ),
            None
        );

        let legacy_json = r#"{
            "rule_id": "rust-lib-unit",
            "rule_name": "Rust Lib Unit",
            "source_profile_slug": "rust-workspace",
            "enforcement": "REQUIRED",
            "status": "SKIPPED_NO_MATCH",
            "exit_code": null,
            "duration_ms": 0,
            "matched_files": [],
            "repo_id": null,
            "output_tail_redacted": "",
            "executed_at": "2026-12-27T00:00:00Z"
        }"#;
        let ev: GuardRunEvidence = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(ev.skip_reason, None);
        let reencoded = serde_json::to_string(&ev).unwrap();
        assert!(!reencoded.contains("skip_reason"));
    }

    #[test]
    fn v221_phase2_p0_invariants_guard_subsumed_and_policy_index() {
        let mut p1_spec = GovernanceProfileSpec {
            p0_invariants: vec![
                "Never leak credentials in logs or shared exports".to_string(),
                "Maintain strict three-dir isolation".to_string(),
            ],
            charter_rules: vec![
                "Enforce zero-inline CSP in frontend templates [tag:zero-inline-csp]".to_string(),
                "Keep modal scrollTop reset on open".to_string(),
            ],
            guard_rules: vec![GovernanceGuardRule {
                rule_id: "fe-csp-scan".to_string(),
                name: "CSP Scan".to_string(),
                file_globs: vec!["frontend/**".to_string()],
                cwd_scope: GuardCwdScope::DataRoot,
                repo_selector: None,
                repo_marker_files: vec![],
                command: "node scan.js".to_string(),
                enforcement: GuardEnforcementMode::Required,
                auto_run: true,
                timeout_secs: 30,
                platforms: vec![],
                required_tools: vec![],
                covers_rule_tags: vec!["zero-inline-csp".to_string()],
            }],
            ..Default::default()
        };
        assert!(validate_governance_profile_spec(&p1_spec).is_ok());

        let mut too_many = p1_spec.clone();
        too_many.p0_invariants = (1..=7).map(|i| format!("Invariant {i}")).collect();
        assert!(validate_governance_profile_spec(&too_many).is_err());

        p1_spec.p0_invariants = vec!["a".repeat(81)];
        assert!(validate_governance_profile_spec(&p1_spec).is_err());
        p1_spec.p0_invariants = vec![
            "Never leak credentials in logs or shared exports".to_string(),
            "Maintain strict three-dir isolation".to_string(),
        ];

        let binding = ResolvedGovernanceBinding {
            profile: GovernanceProfile {
                profile_id: "gp-1".into(),
                slug: "core-engineering".into(),
                name: "Core".into(),
                category: GovernanceProfileCategory::Core,
                owner_group: "core".into(),
                tags: vec![],
                description: String::new(),
                is_builtin: false,
                enabled: true,
                revision: 1,
                spec: p1_spec.clone(),
                bound_workspace_count: 1,
                auto_attach_rules: None,
                created_at: "2026-12-29T00:00:00Z".into(),
                updated_at: "2026-12-29T00:00:00Z".into(),
            },
            resolved_revision: 1,
            resolved_spec: p1_spec,
            version_mode: GovernanceVersionMode::FollowLatest,
            pinned_revision: None,
            disabled_guard_rule_ids: vec![],
            extra_charter_rules: vec![],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
            sort_order: 0,
        };
        let compiled = compile_effective_governance_policy_pure("WS-P2", 4, &[binding]).unwrap();
        assert_eq!(compiled.p0_invariants.len(), 2);
        assert!(
            compiled
                .t0_compiled_anchor
                .contains("P0: 1) Never leak credentials")
        );
        assert!(
            compiled
                .t0_compiled_anchor
                .contains("2) Maintain strict three-dir isolation")
        );
        assert_eq!(compiled.guard_subsumed.len(), 1);
        assert_eq!(
            compiled.guard_subsumed[0].subsumed_by_rule_id,
            "fe-csp-scan"
        );
        assert!(!compiled.t0_compiled_anchor.contains("zero-inline-csp"));
        assert!(
            compiled
                .t0_compiled_anchor
                .contains("Keep modal scrollTop reset on open")
        );

        let idx_mat = compiled
            .materializations
            .iter()
            .find(|m| m.rel_path == GOVERNANCE_POLICY_INDEX_FILENAME)
            .expect("_effective_policy_index.json must be materialized");
        let parsed: EffectivePolicyIndex = serde_json::from_str(&idx_mat.content_markdown).unwrap();
        assert_eq!(parsed.compiled_hash, compiled.compiled_hash);
        assert_eq!(parsed.guard_subsumed.len(), 1);
        assert!(
            parsed
                .sections
                .iter()
                .any(|s| s.title.contains("P0 Invariants") && s.start_line >= 1)
        );
        assert!(
            parsed
                .sections
                .iter()
                .any(|s| s.title.contains("Guard-Subsumed Rules"))
        );
    }

    #[test]
    fn rcy_055e_f09_all_rules_subsumed_never_leak_back_into_t0_anchor() {
        let spec = GovernanceProfileSpec {
            p0_invariants: vec![],
            charter_rules: vec!["Enforce [tag:zero-inline-csp] strictly".into()],
            preflight_checklist: vec!["Verify [tag:fmt-check] before commit".into()],
            guard_rules: vec![GovernanceGuardRule {
                rule_id: "strict-req".into(),
                name: "Strict Required Guard".into(),
                file_globs: vec!["**/*.rs".into()],
                command: "cargo test".into(),
                enforcement: GuardEnforcementMode::Required,
                timeout_secs: 60,
                auto_run: true,
                cwd_scope: GuardCwdScope::Workspace,
                platforms: vec![],
                required_tools: vec![],
                repo_selector: None,
                repo_marker_files: vec![],
                covers_rule_tags: vec!["zero-inline-csp".into(), "fmt-check".into()],
            }],
            playbook_markdown: String::new(),
            review_policy: GovernanceReviewPolicy::default(),
        };
        let binding = ResolvedGovernanceBinding {
            profile: GovernanceProfile {
                profile_id: "gov-all-sub".into(),
                slug: "all-sub".into(),
                name: "All Subsumed".into(),
                category: GovernanceProfileCategory::Core,
                owner_group: "core".into(),
                tags: vec![],
                description: String::new(),
                is_builtin: false,
                enabled: true,
                revision: 1,
                spec: spec.clone(),
                bound_workspace_count: 1,
                auto_attach_rules: None,
                created_at: "2026-12-29T00:00:00Z".into(),
                updated_at: "2026-12-29T00:00:00Z".into(),
            },
            resolved_revision: 1,
            resolved_spec: spec,
            version_mode: GovernanceVersionMode::FollowLatest,
            pinned_revision: None,
            disabled_guard_rule_ids: vec![],
            extra_charter_rules: vec![],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
            sort_order: 0,
        };
        let compiled = compile_effective_governance_policy_pure("WS-SUB", 1, &[binding]).unwrap();
        assert_eq!(compiled.guard_subsumed.len(), 2);
        assert!(compiled.profile_rules.is_empty());
        assert!(!compiled.t0_compiled_anchor.contains("zero-inline-csp"));
        assert!(!compiled.t0_compiled_anchor.contains("fmt-check"));
        let ctx_anchor = build_context_aware_t0_policy_anchor(&compiled, &[], true);
        assert!(!ctx_anchor.contains("zero-inline-csp"));
        assert!(!ctx_anchor.contains("fmt-check"));
    }

    #[test]
    fn tiered_review_model_fields_compat_validation_override_and_merge() {
        // Legacy JSON missing all 4 new tiered fields deserializes cleanly.
        let legacy: GovernanceReviewPolicy =
            serde_json::from_str(r#"{"review_model":"gemini-4-neon"}"#).unwrap();
        assert_eq!(legacy.review_model.as_deref(), Some("gemini-4-neon"));
        assert_eq!(legacy.review_tier1_model, None);
        assert_eq!(legacy.review_tier1_thought_level, None);
        assert_eq!(legacy.review_reverify_model, None);
        assert_eq!(legacy.review_reverify_thought_level, None);

        // Validation rejects control chars & oversize strings on all 4 override fields.
        let bad_ov = WorkspaceAutoReviewOverride {
            review_tier1_model: Some("bad\nmodel".into()),
            ..Default::default()
        };
        assert!(bad_ov.validate().is_err());
        let long_ov = WorkspaceAutoReviewOverride {
            review_reverify_thought_level: Some("x".repeat(GOVERNANCE_MAX_REVIEW_MODEL_CHARS + 1)),
            ..Default::default()
        };
        assert!(long_ov.validate().is_err());

        // Override pairs model with thought_level and clears inherited fields on profile switch.
        let base = GovernanceReviewPolicy {
            review_agent_profile: Some("agy".into()),
            review_model: Some("gemini-pro-orchestrator-neon".into()),
            review_tier1_model: Some("gemini-4-carbon".into()),
            review_tier1_thought_level: Some("medium".into()),
            review_reverify_model: Some("claude-sonnet-5-5".into()),
            review_reverify_thought_level: Some("low".into()),
            ..Default::default()
        };
        let switched_model =
            base.apply_workspace_auto_review_override(Some(&WorkspaceAutoReviewOverride {
                review_tier1_model: Some("gemini-4-hydrogen".into()),
                ..Default::default()
            }));
        assert_eq!(
            switched_model.review_tier1_model.as_deref(),
            Some("gemini-4-hydrogen")
        );
        assert_eq!(switched_model.review_tier1_thought_level, None);
        assert_eq!(
            switched_model.review_reverify_model.as_deref(),
            Some("claude-sonnet-5-5")
        );
        let switched_profile =
            base.apply_workspace_auto_review_override(Some(&WorkspaceAutoReviewOverride {
                review_agent_profile: Some("workorch".into()),
                ..Default::default()
            }));
        assert_eq!(switched_profile.review_model, None);
        assert_eq!(switched_profile.review_tier1_model, None);
        assert_eq!(switched_profile.review_tier1_thought_level, None);
        assert_eq!(switched_profile.review_reverify_model, None);
        assert_eq!(switched_profile.review_reverify_thought_level, None);

        // Multi-profile compilation merges compatible tiered fields cleanly.
        let make_binding =
            |id: &str, sort: i32, profile: Option<&str>, t1: Option<&str>, rv: Option<&str>| {
                let mut spec = GovernanceProfileSpec::default();
                spec.review_policy.review_agent_profile = profile.map(str::to_string);
                spec.review_policy.review_tier1_model = t1.map(str::to_string);
                spec.review_policy.review_reverify_model = rv.map(str::to_string);
                ResolvedGovernanceBinding {
                    profile: GovernanceProfile {
                        profile_id: id.into(),
                        slug: id.into(),
                        name: id.into(),
                        category: GovernanceProfileCategory::Core,
                        owner_group: "core".into(),
                        tags: vec![],
                        description: String::new(),
                        is_builtin: false,
                        enabled: true,
                        revision: 1,
                        spec: spec.clone(),
                        bound_workspace_count: 1,
                        auto_attach_rules: None,
                        created_at: "2027-01-01T00:00:00Z".into(),
                        updated_at: "2027-01-01T00:00:00Z".into(),
                    },
                    resolved_revision: 1,
                    resolved_spec: spec,
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: sort,
                }
            };
        let compiled = compile_effective_governance_policy_pure(
            "WS-TIER",
            1,
            &[
                make_binding("p1", 1, Some("agy"), Some("gemini-4-carbon"), None),
                make_binding(
                    "p2",
                    2,
                    Some("workorch"),
                    Some("deepseek-r1"),
                    Some("deepseek-chat"),
                ),
                make_binding("p3", 3, Some("agy"), None, Some("claude-sonnet-5-5")),
            ],
        )
        .unwrap();
        assert_eq!(
            compiled.review_policy.review_tier1_model.as_deref(),
            Some("gemini-4-carbon")
        );
        assert_eq!(
            compiled.review_policy.review_reverify_model.as_deref(),
            Some("claude-sonnet-5-5")
        );
    }
}
