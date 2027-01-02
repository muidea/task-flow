use crate::agent_transport::AgentTransport;
use crate::builtin_git::BuiltinGitService;
use crate::context_refresh::sanitize_excerpt_inline_secrets;
use crate::control_http::fetch_live_workspace_git_status;
use crate::state_ledger::{
    WorkspaceDispatchLocks, acquire_repo_dispatch_lock, dispatch_next_runnable_item_inner,
    filter_actionable_required_guard_failures, is_recoverable_agent_input_status,
    post_execute_item_rpc, reactivate_fenced_workspace,
    replay_deferred_draft_handover_on_review_pass,
    replay_deferred_post_commit_for_review_cycle_source, resolve_git_activation_source_async,
    truncate_utf8_bytes_with_suffix,
};
use crate::subsession_lifecycle::is_session_lifecycle_close_outcome;
use chrono::{DateTime, Utc};
use modorch::ServiceHandle;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex as StdMutex, OnceLock};
use std::time::Duration;
use taskflow_proto::{
    AcpDriverConfig, AcpPermissionMode, AutoRemediateMode, AutoReviewMode, CommitReason,
    CreateTaskItemRequest, CreateWorkTaskRequest, DataRepoSyncPolicy, ExecutionDriverMode,
    GitStatusScopeFilter, GovernanceReviewPolicy, GuardEnforcementMode, GuardRunEvidence,
    GuardRunStatus, HostedWorkspaceSnapshot, MAX_QUEUED_TURN_ATTACHMENTS,
    MAX_REVIEW_FINDING_DECISION_IDEMPOTENCY_KEY_BYTES, MAX_REVIEW_FINDING_DECISION_OPINION_BYTES,
    MAX_REVIEW_SUPPLEMENTAL_NOTE_BYTES, NodeAdminStatus, NodeHealthStatus, ReviewAutoFixMeta,
    ReviewFinding, ReviewFindingDecision, ReviewFindingDecisionAction, ReviewFindingSeverity,
    ReviewSupplementalNote, ReviewTriggerTier, ReviewVerdict, SessionMode, TaskFlowError,
    TaskFlowResult, TaskItem, TaskItemAction, TaskItemStatus, TaskPriority, TurnAttachmentRef,
    TurnChangeKind, TurnHarvestRecord, UpdateRole, WorkTask, Workspace, WorkspaceGitStatusQuery,
    WorkspaceGitStatusResponse, WorkspaceInputAck, WorkspaceInputCommand, WorkspaceInputPayload,
    WorkspaceReviewCycle, WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind, WorkspaceStatus,
    collect_matching_sensitive_paths, is_review_subsession_key, is_sim_endpoint,
    validate_turn_attachments,
};
use taskflow_storage::TaskFlowRepo;
use uuid::Uuid;

pub const REVIEW_REPORT_MAX_BYTES: usize = 24 * 1024;
pub const REVIEW_MAX_FINDINGS: usize = 16;
pub const REVIEW_STALL_GRACE_SECS: i64 = 180;
pub const REVIEW_COMMIT_HANDOFF_GRACE_SECS: i64 = 90;
pub const REVIEW_LIVE_ACTIVITY_STALE_SECS: i64 = 360;
pub const REVIEW_RECONNECT_DEFER_GRACE_SECS: i64 = 180;
pub const REVIEW_MAX_HARD_TIMEOUT_SECS: i64 = 3600;
const REVIEW_RUNTIME_PROBE_TIMEOUT_SECS: u64 = 5;
const REVIEW_TEXT_FIELD_MAX_BYTES: usize = 1200;
const REVIEW_SUMMARY_MAX_BYTES: usize = 1024;
const REVIEW_GIT_STATUS_TIMEOUT_SECS: u64 = 10;

static REVIEW_TEST_HOOKS_ENABLED: AtomicBool = AtomicBool::new(false);
static REVIEW_RECOVERY_CYCLE_SCAN_COUNTS: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, u64>>,
> = std::sync::OnceLock::new();

#[doc(hidden)]
pub fn enable_review_test_hooks() {
    REVIEW_TEST_HOOKS_ENABLED.store(true, Ordering::SeqCst);
}

#[doc(hidden)]
pub fn review_recovery_cycle_scan_count(cycle_id: &str) -> u64 {
    REVIEW_TEST_HOOKS_ENABLED.store(true, Ordering::SeqCst);
    REVIEW_RECOVERY_CYCLE_SCAN_COUNTS
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(cycle_id)
        .copied()
        .unwrap_or(0)
}

fn record_review_recovery_cycle_scan(cycle_id: &str) {
    if !REVIEW_TEST_HOOKS_ENABLED.load(Ordering::Relaxed) {
        return;
    }
    let mut guard = REVIEW_RECOVERY_CYCLE_SCAN_COUNTS
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if guard.len() >= 1024 && !guard.contains_key(cycle_id) {
        guard.clear();
    }
    let entry = guard.entry(cycle_id.to_string()).or_insert(0);
    *entry = entry.saturating_add(1);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewCommitDisposition {
    NotHandled,
    BarrierHolding,
    BarrierReleased,
}

pub struct ReviewCommitContext<'a> {
    pub workspace_id: &'a str,
    pub trigger_item_id: Option<&'a str>,
    pub req_epoch: i64,
    pub req_context_revision: i64,
    pub req_runtime_seq: u64,
    pub req_item_status: Option<TaskItemStatus>,
    pub req_commit_reason: CommitReason,
    pub req_guard_runs: &'a [GuardRunEvidence],
    pub req_structured_outcome: Option<&'a Value>,
    pub req_turn_harvest: Option<&'a TurnHarvestRecord>,
    pub req_item_error: Option<&'a str>,
    pub req_turn_changed_files: &'a [String],
    pub req_pre_commit_commits: Option<&'a BTreeMap<String, String>>,
}

#[derive(Debug, Clone)]
pub struct WritableRepoSnapshot {
    pub repo_id: String,
    pub head_sha: Option<String>,
    pub dirty_fingerprint: Option<String>,
    pub diff_stat_summary: Option<String>,
    pub diff_patch_preview: Option<String>,
    pub dirty_paths: Vec<String>,
    pub dirty_count: u32,
    pub cargo_manifest_version_bump_only: Option<bool>,
    pub per_file_prod_lines: BTreeMap<String, u32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiffMetrics {
    pub total_changed_lines: u32,
    pub total_source_files: u32,
    pub prod_changed_lines: u32,
    pub prod_source_files: u32,
    pub touched_files: Vec<String>,
    pub touched_crates_count: u32,
    pub prod_touched_crates_count: u32,
    pub touches_frontend_and_backend: bool,
    pub prod_touches_frontend_and_backend: bool,
    pub touched_writable_repos_count: u32,
    pub hit_sensitive_paths: Vec<String>,
    pub only_non_code_or_release_bump: bool,
    pub any_code_changes: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerDecision {
    Skip(&'static str),
    EscalateBudgetExhausted {
        tier: ReviewTriggerTier,
        reasons: Vec<String>,
    },
    Trigger {
        tier: ReviewTriggerTier,
        reasons: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedReviewReport {
    pub verdict: ReviewVerdict,
    pub summary: String,
    pub p0_count: u32,
    pub p1_count: u32,
    pub p2_count: u32,
    pub findings: Vec<ReviewFinding>,
}

#[derive(Debug, Deserialize)]
struct RawReviewBlock {
    verdict: String,
    #[serde(default)]
    summary: String,
    #[serde(default)]
    findings: Vec<RawReviewFinding>,
}

#[derive(Debug, Deserialize)]
struct RawReviewFinding {
    #[serde(default)]
    id: String,
    severity: String,
    #[serde(default)]
    category: String,
    #[serde(default)]
    file: String,
    #[serde(default)]
    line_start: Option<u32>,
    #[serde(default)]
    line_end: Option<u32>,
    #[serde(default)]
    title: String,
    #[serde(default)]
    evidence: String,
    #[serde(default)]
    fix_hint: String,
    #[serde(default)]
    needs_human_decision: bool,
    #[serde(default)]
    blocks_auto_remediate_reason: Option<String>,
}

/// Resolves the effective workspace review policy by compiling bound governance profiles
/// and layering any workspace-specific `auto_review_override`.
pub async fn resolve_effective_review_policy(
    repo: &TaskFlowRepo,
    ws: &Workspace,
) -> TaskFlowResult<GovernanceReviewPolicy> {
    let compiled = repo
        .compile_effective_governance_policy(&ws.workspace_id)
        .await?;
    let base = compiled.map(|p| p.review_policy).unwrap_or_default();
    Ok(base.apply_workspace_auto_review_override(ws.auto_review_override.as_ref()))
}

pub(crate) async fn load_workspace_redaction_secrets(
    repo: &TaskFlowRepo,
    workspace_id: &str,
) -> Vec<String> {
    let mut secrets: Vec<String> = repo
        .build_workspace_resources_payload(workspace_id)
        .await
        .map(|p| {
            p.redaction_secrets
                .into_iter()
                .map(|e| e.value)
                .filter(|v| v.trim().chars().count() >= 4)
                .collect()
        })
        .unwrap_or_default();
    let orch = repo.derive_orchestrator_token(workspace_id);
    let orch_trimmed = orch.trim();
    if orch_trimmed.chars().count() >= 4 {
        secrets.push(orch_trimmed.to_string());
    }
    secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    secrets.dedup();
    secrets
}

fn redact_field(raw: &str, max_bytes: usize, extra_secrets: &[String]) -> String {
    let sanitized = sanitize_excerpt_inline_secrets(raw, extra_secrets);
    let trimmed = sanitized.trim();
    truncate_utf8_bytes_with_suffix(trimmed, max_bytes, "...[truncated]")
}

fn normalize_repo_id(raw: &str) -> String {
    raw.trim().to_string()
}

pub fn build_git_status_query_for_review(
    ws: &Workspace,
    base_commits: &BTreeMap<String, String>,
) -> WorkspaceGitStatusQuery {
    let data_base_sha = base_commits
        .get("default")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let workspace_base_sha = base_commits
        .get("workspace")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let multi_pairs: Vec<String> = base_commits
        .iter()
        .filter(|(k, v)| {
            !k.eq_ignore_ascii_case("default")
                && !k.eq_ignore_ascii_case("workspace")
                && !v.trim().is_empty()
        })
        .map(|(k, v)| format!("{}={}", k.trim(), v.trim()))
        .collect();
    let has_pds = ws.process_data_store.as_ref().is_some_and(|p| p.enabled);
    WorkspaceGitStatusQuery {
        refresh_remote: false,
        scope: if has_pds {
            GitStatusScopeFilter::Data
        } else {
            GitStatusScopeFilter::Workspace
        },
        force: true,
        include_diff_stat: true,
        include_diff_patch: true,
        base_sha: None,
        workspace_base_sha,
        data_base_sha,
        repo_id: None,
        data_base_shas: (!multi_pairs.is_empty()).then(|| multi_pairs.join(",")),
    }
}

pub fn collect_writable_repo_snapshots(
    ws: &Workspace,
    git_status: &WorkspaceGitStatusResponse,
) -> Vec<WritableRepoSnapshot> {
    let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled) else {
        let wr = &git_status.workspace_repo;
        return vec![WritableRepoSnapshot {
            repo_id: "workspace".to_string(),
            head_sha: wr
                .head_sha
                .clone()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| ws.node_synced_commit_sha.clone())
                .or_else(|| ws.head_commit_sha.clone()),
            dirty_fingerprint: wr.dirty_fingerprint.clone(),
            diff_stat_summary: wr.diff_stat_summary.clone(),
            diff_patch_preview: wr.diff_patch_preview.clone(),
            dirty_paths: wr
                .dirty_sample
                .iter()
                .map(|e| e.path.clone())
                .filter(|p| !p.trim().is_empty())
                .collect(),
            dirty_count: wr.dirty_count,
            cargo_manifest_version_bump_only: wr.cargo_manifest_version_bump_only,
            per_file_prod_lines: wr.per_file_prod_lines.clone(),
        }];
    };

    if pds.is_multi_repo() {
        let ro_ids: BTreeSet<String> = pds
            .effective_repos()
            .into_iter()
            .filter(|r| !r.enabled || r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull)
            .map(|r| r.repo_id.to_ascii_lowercase())
            .collect();
        let mut out = Vec::new();
        for nr in &git_status.data_repos {
            if !nr.enabled
                || nr.sync_policy == DataRepoSyncPolicy::ReadOnlyPull
                || ro_ids.contains(&nr.repo_id.to_ascii_lowercase())
            {
                continue;
            }
            out.push(WritableRepoSnapshot {
                repo_id: normalize_repo_id(&nr.repo_id),
                head_sha: nr.status.head_sha.clone().filter(|s| !s.trim().is_empty()),
                dirty_fingerprint: nr.status.dirty_fingerprint.clone(),
                diff_stat_summary: nr.status.diff_stat_summary.clone(),
                diff_patch_preview: nr.status.diff_patch_preview.clone(),
                dirty_paths: nr
                    .status
                    .dirty_sample
                    .iter()
                    .map(|e| e.path.clone())
                    .filter(|p| !p.trim().is_empty())
                    .collect(),
                dirty_count: nr.status.dirty_count,
                cargo_manifest_version_bump_only: nr.status.cargo_manifest_version_bump_only,
                per_file_prod_lines: nr.status.per_file_prod_lines.clone(),
            });
        }
        return out;
    }

    if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
        return Vec::new();
    }
    let dr = &git_status.data_repo;
    vec![WritableRepoSnapshot {
        repo_id: "default".to_string(),
        head_sha: dr
            .head_sha
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| ws.data_repo_head_sha.clone()),
        dirty_fingerprint: dr.dirty_fingerprint.clone(),
        diff_stat_summary: dr.diff_stat_summary.clone(),
        diff_patch_preview: dr.diff_patch_preview.clone(),
        dirty_paths: dr
            .dirty_sample
            .iter()
            .map(|e| e.path.clone())
            .filter(|p| !p.trim().is_empty())
            .collect(),
        dirty_count: dr.dirty_count,
        cargo_manifest_version_bump_only: dr.cargo_manifest_version_bump_only,
        per_file_prod_lines: dr.per_file_prod_lines.clone(),
    }]
}

pub fn target_commits_from_snapshots(
    snapshots: &[WritableRepoSnapshot],
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for s in snapshots {
        if let Some(ref sha) = s.head_sha {
            let clean = sha.trim();
            if !clean.is_empty() {
                out.insert(s.repo_id.clone(), clean.to_string());
            }
        }
    }
    out
}

pub fn combine_dirty_fingerprint(snapshots: &[WritableRepoSnapshot]) -> Option<String> {
    if snapshots.is_empty() {
        return None;
    }
    let mut parts: Vec<(&str, &str)> = Vec::with_capacity(snapshots.len());
    for s in snapshots {
        let fp = s
            .dirty_fingerprint
            .as_deref()
            .map(str::trim)
            .filter(|fp| !fp.is_empty())?;
        parts.push((s.repo_id.as_str(), fp));
    }
    parts.sort_by(|a, b| a.0.cmp(b.0));
    let mut hasher = Sha256::new();
    for (repo_id, fp) in parts {
        hasher.update(repo_id.as_bytes());
        hasher.update(b":");
        hasher.update(fp.as_bytes());
        hasher.update(b"\n");
    }
    Some(format!("{:x}", hasher.finalize()))
}

fn collect_outcome_changed_files(outcome: Option<&Value>) -> Vec<String> {
    let Some(val) = outcome else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for key in ["turn_changed_files", "changed_files", "turn_deleted_files"] {
        if let Some(arr) = val.get(key).and_then(Value::as_array) {
            for item in arr {
                if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    out.push(s.to_string());
                }
            }
        }
    }
    out
}

fn collect_outcome_diff_counts(outcome: Option<&Value>) -> (u32, u32) {
    let Some(ds) = outcome.and_then(|v| v.get("diff_stat")) else {
        return (0, 0);
    };
    let lines = ds
        .get("changed_lines")
        .or_else(|| ds.get("total_changed_lines"))
        .or_else(|| ds.get("lines"))
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
        .unwrap_or_else(|| {
            let ins = ds
                .get("insertions")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                .min(u32::MAX as u64) as u32;
            let del = ds
                .get("deletions")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                .min(u32::MAX as u64) as u32;
            ins.saturating_add(del)
        });
    let files = ds
        .get("changed_files")
        .or_else(|| ds.get("total_files"))
        .or_else(|| ds.get("files"))
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
        .unwrap_or(0);
    (lines, files)
}

fn clean_rel_candidate(raw: &str) -> String {
    let mut out = raw.trim().replace('\\', "/");
    while out.contains("//") {
        out = out.replace("//", "/");
    }
    while let Some(rest) = out.strip_prefix("./") {
        out = rest.to_string();
    }
    out.trim_start_matches('/')
        .trim_end_matches('/')
        .to_string()
}

fn expand_rename_paths(raw: &str) -> Vec<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if let Some((old_p, new_p)) = trimmed.split_once(" -> ") {
        return [old_p, new_p]
            .into_iter()
            .map(clean_rel_candidate)
            .filter(|s| !s.is_empty())
            .collect();
    }
    if let Some(open) = trimmed.find('{')
        && let Some(close_rel) = trimmed[open + 1..].find('}')
    {
        let close = open + 1 + close_rel;
        let inner = &trimmed[open + 1..close];
        if let Some((old_mid, new_mid)) = inner.split_once(" => ") {
            let prefix = &trimmed[..open];
            let suffix = &trimmed[close + 1..];
            let old_full = clean_rel_candidate(&format!("{prefix}{}{suffix}", old_mid.trim()));
            let new_full = clean_rel_candidate(&format!("{prefix}{}{suffix}", new_mid.trim()));
            let mut res = Vec::new();
            if !old_full.is_empty() {
                res.push(old_full);
            }
            if !new_full.is_empty() && !res.contains(&new_full) {
                res.push(new_full);
            }
            if !res.is_empty() {
                return res;
            }
        }
    }
    if let Some((old_p, new_p)) = trimmed.split_once(" => ") {
        return [old_p, new_p]
            .into_iter()
            .map(clean_rel_candidate)
            .filter(|s| !s.is_empty())
            .collect();
    }
    let clean = clean_rel_candidate(trimmed);
    if clean.is_empty() {
        Vec::new()
    } else {
        vec![clean]
    }
}

fn is_vendored_third_party_path(path: &str) -> bool {
    let mut norm = path.trim().replace('\\', "/").to_ascii_lowercase();
    while let Some(rest) = norm.strip_prefix("./") {
        norm = rest.to_string();
    }
    norm = norm.trim_end_matches('/').to_string();
    norm.starts_with("vendor/")
        || norm.contains("/vendor/")
        || norm.starts_with("node_modules/")
        || norm.contains("/node_modules/")
}

fn is_test_only_code_path(path: &str) -> bool {
    let mut norm = path.trim().replace('\\', "/").to_ascii_lowercase();
    while let Some(rest) = norm.strip_prefix("./") {
        norm = rest.to_string();
    }
    if norm.starts_with("tests/")
        || norm.contains("/tests/")
        || norm.starts_with("benches/")
        || norm.contains("/benches/")
        || norm.starts_with("examples/")
        || norm.contains("/examples/")
        || norm.starts_with("__tests__/")
        || norm.contains("/__tests__/")
    {
        return true;
    }
    let fname = norm.rsplit('/').next().unwrap_or(&norm);
    fname.ends_with("_test.rs")
        || fname.ends_with("_tests.rs")
        || fname.ends_with(".test.js")
        || fname.ends_with(".test.mjs")
        || fname.ends_with(".test.cjs")
        || fname.ends_with(".test.ts")
        || fname.ends_with(".test.tsx")
        || fname.ends_with(".spec.js")
        || fname.ends_with(".spec.mjs")
        || fname.ends_with(".spec.cjs")
        || fname.ends_with(".spec.ts")
        || fname.ends_with(".spec.tsx")
        || fname.ends_with("_test.go")
        || fname.ends_with("_test.py")
        || (fname.starts_with("test_") && fname.ends_with(".py"))
}

fn parse_diff_stat_breakdown(
    raw: &str,
    files_out: &mut BTreeSet<String>,
    per_file_lines: &mut Vec<(Vec<String>, u32)>,
) -> (u32, bool, u32) {
    let mut insertions: u32 = 0;
    let mut deletions: u32 = 0;
    let mut per_file_sum: u32 = 0;
    let mut parsed_any_per_file = false;

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("Untracked files:") {
            for p in rest.split(',') {
                for expanded in expand_rename_paths(p) {
                    files_out.insert(expanded);
                }
            }
            continue;
        }
        if let Some((left, right)) = trimmed.split_once(" | ") {
            let expanded_paths = expand_rename_paths(left);
            for expanded in &expanded_paths {
                files_out.insert(expanded.clone());
            }
            let num_token = right
                .split_whitespace()
                .next()
                .and_then(|t| t.parse::<u32>().ok());
            if let Some(n) = num_token {
                parsed_any_per_file = true;
                per_file_sum = per_file_sum.saturating_add(n);
                per_file_lines.push((expanded_paths, n));
            }
            continue;
        }
        if trimmed.contains("file changed") || trimmed.contains("files changed") {
            for seg in trimmed.split(',') {
                let s = seg.trim();
                if let Some(num_tok) = s
                    .split_whitespace()
                    .next()
                    .and_then(|n| n.parse::<u32>().ok())
                {
                    if s.contains("insertion") {
                        insertions = insertions.saturating_add(num_tok);
                    } else if s.contains("deletion") {
                        deletions = deletions.saturating_add(num_tok);
                    }
                }
            }
        }
    }

    let summary_lines = insertions.saturating_add(deletions);
    if summary_lines > 0 {
        (summary_lines, parsed_any_per_file, per_file_sum)
    } else {
        (per_file_sum, parsed_any_per_file, per_file_sum)
    }
}

fn is_non_code_doc_path(path: &str) -> bool {
    let mut norm = path.trim().replace('\\', "/").to_ascii_lowercase();
    while let Some(rest) = norm.strip_prefix("./") {
        norm = rest.to_string();
    }
    norm = norm.trim_end_matches('/').to_string();
    if norm.is_empty() {
        return true;
    }
    norm.starts_with("artifacts/")
        || norm.starts_with("docs/")
        || norm.starts_with("drafts/")
        || norm.starts_with("outcomes/")
        || norm.ends_with(".md")
        || norm == ".taskflow/context.json"
        || norm == ".taskflow/runtime_state.json"
        || norm == ".taskflow/data_repos.json"
        || norm == ".taskflow/runtime_epoch"
        || norm == ".taskflow/runtime"
        || norm.starts_with(".taskflow/runtime/")
        || norm == ".taskflow/runtime.staging"
        || norm.starts_with(".taskflow/runtime.staging/")
        || norm == ".taskflow/runtime.old"
        || norm.starts_with(".taskflow/runtime.old/")
        || norm == ".taskflow/sessions"
        || norm.starts_with(".taskflow/sessions/")
        || norm == ".taskflow/outcomes"
        || norm.starts_with(".taskflow/outcomes/")
        || (norm.starts_with(".taskflow/") && norm.ends_with(".tmp"))
}

fn is_cargo_file_path(path: &str) -> bool {
    let mut norm = path.trim().replace('\\', "/").to_ascii_lowercase();
    while let Some(rest) = norm.strip_prefix("./") {
        norm = rest.to_string();
    }
    matches!(norm.as_str(), "cargo.toml" | "cargo.lock")
        || norm.ends_with("/cargo.toml")
        || norm.ends_with("/cargo.lock")
}

fn is_release_manifest_path(path: &str) -> bool {
    let mut norm = path.trim().replace('\\', "/").to_ascii_lowercase();
    while let Some(rest) = norm.strip_prefix("./") {
        norm = rest.to_string();
    }
    matches!(
        norm.as_str(),
        "cargo.toml" | "cargo.lock" | "readme.md" | "changelog.md"
    ) || norm.ends_with("/cargo.toml")
        || norm.ends_with("/cargo.lock")
        || (norm.starts_with("docs/releases/") && norm.ends_with(".md"))
}

pub fn compute_diff_metrics(
    snapshots: &[WritableRepoSnapshot],
    base_commits: &BTreeMap<String, String>,
    outcome: Option<&Value>,
    harvest: Option<&TurnHarvestRecord>,
    policy: &GovernanceReviewPolicy,
    turn_changed_files: &[String],
) -> DiffMetrics {
    let mut files = BTreeSet::new();
    let mut repo_scoped_files: BTreeSet<(String, String)> = BTreeSet::new();
    let mut per_file_lines: Vec<(String, Vec<String>, u32)> = Vec::new();
    let mut per_file_prod_map: BTreeMap<(String, String), u32> = BTreeMap::new();
    let mut any_per_file_gap = false;
    let mut total_lines: u32 = 0;
    let mut touched_repos: u32 = 0;
    let mut snap_cargo_checks: Vec<(Option<bool>, bool, bool)> =
        Vec::with_capacity(snapshots.len());
    let mut any_stat_truncated = false;

    for snap in snapshots {
        let mut repo_files = BTreeSet::new();
        let mut repo_lines = 0u32;
        if let Some(ref stat) = snap.diff_stat_summary {
            let mut repo_per_file_lines: Vec<(Vec<String>, u32)> = Vec::new();
            let (lines, had_pf, repo_per_file_sum) =
                parse_diff_stat_breakdown(stat, &mut repo_files, &mut repo_per_file_lines);
            for (paths, n) in repo_per_file_lines {
                per_file_lines.push((snap.repo_id.clone(), paths, n));
            }
            repo_lines = lines;
            if repo_lines > 0 && (!had_pf || repo_per_file_sum < repo_lines) {
                any_per_file_gap = true;
            }
        }
        for dp in &snap.dirty_paths {
            for expanded in expand_rename_paths(dp) {
                repo_files.insert(expanded);
            }
        }
        let base_sha = base_commits
            .get(&snap.repo_id)
            .map(String::as_str)
            .unwrap_or("");
        let head_changed = snap
            .head_sha
            .as_deref()
            .is_some_and(|h| !base_sha.is_empty() && !h.eq_ignore_ascii_case(base_sha));
        let repo_touched_cargo = repo_files.iter().any(|p| is_cargo_file_path(p));
        let stat_truncated = snap.diff_stat_summary.as_deref().is_some_and(|s| {
            s.contains("...[truncated")
                || s.contains("... [truncated")
                || s.contains("... (truncated)")
        });
        any_stat_truncated |= stat_truncated;
        let uninspected_gap = stat_truncated
            || (snap.diff_stat_summary.is_none()
                && (head_changed
                    || snap.dirty_count > 0
                    || (base_sha.is_empty() && snap.head_sha.is_some())));
        snap_cargo_checks.push((
            snap.cargo_manifest_version_bump_only,
            repo_touched_cargo,
            uninspected_gap,
        ));
        if !repo_files.is_empty() || repo_lines > 0 || snap.dirty_count > 0 || head_changed {
            touched_repos = touched_repos.saturating_add(1);
        }
        total_lines = total_lines.saturating_add(repo_lines);
        for (rel_rs, prod_n) in &snap.per_file_prod_lines {
            let norm = rel_rs.trim().replace('\\', "/");
            per_file_prod_map.insert((snap.repo_id.clone(), norm), *prod_n);
        }
        for rf in repo_files {
            repo_scoped_files.insert((snap.repo_id.clone(), rf.clone()));
            files.insert(rf);
        }
    }

    for p in collect_outcome_changed_files(outcome) {
        for expanded in expand_rename_paths(&p) {
            if !files.contains(&expanded) {
                repo_scoped_files.insert((String::new(), expanded.clone()));
            }
            files.insert(expanded);
        }
    }
    for p in turn_changed_files {
        for expanded in expand_rename_paths(p) {
            if !files.contains(&expanded) {
                repo_scoped_files.insert((String::new(), expanded.clone()));
            }
            files.insert(expanded);
        }
    }
    let (out_lines, out_files) = collect_outcome_diff_counts(outcome);
    if total_lines == 0 && out_lines > 0 {
        total_lines = out_lines;
        any_per_file_gap = true;
    }

    let touched_files: Vec<String> = files.into_iter().collect();
    let touches_cargo = touched_files.iter().any(|p| is_cargo_file_path(p));
    let any_snap_gap = snap_cargo_checks.iter().any(|(_, _, gap)| *gap);
    let any_snap_touched_cargo = snap_cargo_checks.iter().any(|(_, tc, _)| *tc);
    let cargo_bump_verified = touches_cargo
        && !snapshots.is_empty()
        && !any_snap_gap
        && !snap_cargo_checks
            .iter()
            .any(|(flag, _, _)| *flag == Some(false))
        && if any_snap_touched_cargo {
            snap_cargo_checks
                .iter()
                .filter(|(_, tc, _)| *tc)
                .all(|(flag, _, _)| *flag == Some(true))
        } else {
            snap_cargo_checks
                .iter()
                .all(|(flag, _, _)| *flag == Some(true))
        };
    let ignore_verified_cargo = |p: &str| cargo_bump_verified && is_cargo_file_path(p);

    let total_source_files = (repo_scoped_files
        .iter()
        .filter(|(_, p)| {
            !is_non_code_doc_path(p)
                && !is_vendored_third_party_path(p)
                && !ignore_verified_cargo(p)
        })
        .count() as u32)
        .max(out_files);
    let fail_closed_prod =
        any_stat_truncated || any_per_file_gap || (out_files > 0 && repo_scoped_files.is_empty());
    let vendored_only_lines: u32 = if fail_closed_prod {
        0
    } else {
        per_file_lines
            .iter()
            .filter(|(_, paths, _)| {
                !paths.is_empty() && paths.iter().all(|p| is_vendored_third_party_path(p))
            })
            .map(|(_, _, n)| *n)
            .fold(0u32, u32::saturating_add)
    };
    let total_lines = total_lines.saturating_sub(vendored_only_lines);
    let is_zero_prod_inline_test = |repo_id: &str, p: &str| {
        if fail_closed_prod {
            return false;
        }
        let norm = p.trim().replace('\\', "/");
        per_file_prod_map
            .get(&(repo_id.to_string(), norm))
            .is_some_and(|&n| n == 0)
    };
    let prod_source_files = repo_scoped_files
        .iter()
        .filter(|(repo_id, p)| {
            !is_non_code_doc_path(p)
                && !is_test_only_code_path(p)
                && !is_vendored_third_party_path(p)
                && !ignore_verified_cargo(p)
                && !is_zero_prod_inline_test(repo_id, p)
        })
        .count() as u32;
    let prod_source_files = if fail_closed_prod {
        total_source_files
    } else {
        prod_source_files
    };
    let prod_changed_lines = if fail_closed_prod {
        total_lines
    } else {
        per_file_lines
            .iter()
            .filter_map(|(repo_id, paths, n)| {
                let is_prod = paths.iter().any(|p| {
                    !is_non_code_doc_path(p)
                        && !is_test_only_code_path(p)
                        && !is_vendored_third_party_path(p)
                        && !ignore_verified_cargo(p)
                });
                if !is_prod {
                    return None;
                }
                if paths.len() == 1 {
                    let norm = paths[0].trim().replace('\\', "/");
                    if let Some(&prod_n) = per_file_prod_map.get(&(repo_id.clone(), norm)) {
                        return Some(prod_n.min(*n));
                    }
                }
                Some(*n)
            })
            .fold(0u32, u32::saturating_add)
    };

    let mut crates = BTreeSet::new();
    let mut prod_crates = BTreeSet::new();
    let mut has_rust_or_backend = false;
    let mut has_frontend = false;
    let mut prod_has_rust_or_backend = false;
    let mut prod_has_frontend = false;

    for path in &touched_files {
        if ignore_verified_cargo(path) || is_vendored_third_party_path(path) {
            continue;
        }
        let is_prod = !is_non_code_doc_path(path) && !is_test_only_code_path(path);
        let norm = path.trim().replace('\\', "/");
        if norm.starts_with("crates/") {
            if let Some(crate_name) = norm
                .strip_prefix("crates/")
                .and_then(|r| r.split('/').next())
            {
                crates.insert(crate_name.to_string());
                if is_prod {
                    prod_crates.insert(crate_name.to_string());
                }
            }
            has_rust_or_backend = true;
            if is_prod {
                prod_has_rust_or_backend = true;
            }
        } else if norm.starts_with("bins/") {
            if let Some(bin_name) = norm.strip_prefix("bins/").and_then(|r| r.split('/').next()) {
                crates.insert(bin_name.to_string());
                if is_prod {
                    prod_crates.insert(bin_name.to_string());
                }
            }
            has_rust_or_backend = true;
            if is_prod {
                prod_has_rust_or_backend = true;
            }
        } else if norm.ends_with(".rs") {
            has_rust_or_backend = true;
            if is_prod {
                prod_has_rust_or_backend = true;
            }
        }
        if norm.starts_with("frontend/") {
            has_frontend = true;
            if is_prod {
                prod_has_frontend = true;
            }
        }
    }
    let sensitive_candidates: Vec<String> = touched_files
        .iter()
        .filter(|p| !is_vendored_third_party_path(p))
        .cloned()
        .collect();
    let mut sensitive_hits =
        collect_matching_sensitive_paths(&policy.sensitive_path_globs, &sensitive_candidates);
    if touches_cargo && cargo_bump_verified {
        sensitive_hits.retain(|p| !is_cargo_file_path(p));
    }

    let any_code_changes = touched_files
        .iter()
        .any(|p| !is_non_code_doc_path(p) && !is_vendored_third_party_path(p))
        || total_source_files > 0
        || total_lines > 0 && touched_files.is_empty();

    let change_kind = harvest.and_then(|h| h.change_kind);
    let all_non_code = !touched_files.is_empty()
        && touched_files
            .iter()
            .all(|p| is_non_code_doc_path(p) || is_vendored_third_party_path(p));
    let pure_release_manifest = !touched_files.is_empty()
        && touched_files.iter().all(|p| {
            is_non_code_doc_path(p)
                || is_vendored_third_party_path(p)
                || is_release_manifest_path(p)
        })
        && change_kind != Some(TurnChangeKind::Feature)
        && (!touches_cargo || cargo_bump_verified)
        && (touches_cargo || all_non_code || total_lines <= 60);
    let only_non_code_or_release_bump =
        !any_stat_truncated && sensitive_hits.is_empty() && (all_non_code || pure_release_manifest);

    DiffMetrics {
        total_changed_lines: total_lines,
        total_source_files,
        prod_changed_lines,
        prod_source_files,
        touched_files,
        touched_crates_count: crates.len() as u32,
        prod_touched_crates_count: if fail_closed_prod {
            crates.len() as u32
        } else {
            prod_crates.len() as u32
        },
        touches_frontend_and_backend: has_rust_or_backend && has_frontend,
        prod_touches_frontend_and_backend: if fail_closed_prod {
            has_rust_or_backend && has_frontend
        } else {
            prod_has_rust_or_backend && prod_has_frontend
        },
        touched_writable_repos_count: touched_repos,
        hit_sensitive_paths: sensitive_hits,
        only_non_code_or_release_bump,
        any_code_changes,
    }
}

fn has_non_doc_code_path(raw: &str) -> bool {
    expand_rename_paths(raw)
        .into_iter()
        .any(|p| !p.is_empty() && !is_non_code_doc_path(&p) && !is_vendored_third_party_path(&p))
}

/// Returns `true` when THIS turn explicitly changed at least one non-doc/code file
/// according to `req_turn_changed_files` or the current turn's `req_structured_outcome`.
pub fn turn_has_code_changes(ctx: &ReviewCommitContext<'_>) -> bool {
    ctx.req_turn_changed_files
        .iter()
        .any(|p| has_non_doc_code_path(p))
        || collect_outcome_changed_files(ctx.req_structured_outcome)
            .iter()
            .any(|p| has_non_doc_code_path(p))
}

/// Returns `true` when the latest closed/released review cycle already inspected the exact same
/// `(target_commits, dirty_fingerprint)` snapshot with a concrete dirty-fingerprint anchor.
pub fn is_snapshot_already_handled_by_recent_cycle(
    recent_cycles: &[WorkspaceReviewCycle],
    target_commits: &BTreeMap<String, String>,
    current_dirty_fp: Option<&str>,
) -> bool {
    let Some(cur_fp) = current_dirty_fp.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let Some(latest) = recent_cycles.first() else {
        return false;
    };
    let handled_status = matches!(
        latest.status,
        WorkspaceReviewCycleStatus::CancelledByUser
            | WorkspaceReviewCycleStatus::Failed
            | WorkspaceReviewCycleStatus::Passed
    ) || (latest.status == WorkspaceReviewCycleStatus::AwaitingHuman
        && latest.barrier_released);
    if !handled_status {
        return false;
    }
    latest.review_target_commits == *target_commits
        && latest.dirty_fingerprint_before.as_deref() == Some(cur_fp)
}

/// Returns `true` when Agent explicitly reported an error inspecting turn changed files.
pub fn turn_changed_files_uncertain(ctx: &ReviewCommitContext<'_>) -> bool {
    ctx.req_structured_outcome
        .and_then(|v| v.get("turn_changed_files_error"))
        .and_then(Value::as_bool)
        == Some(true)
}

/// Returns `Some(true)` / `Some(false)` when Agent explicitly reported whether writable data
/// repository commits advanced during this turn, or `None` for legacy Agents / synthetic closes.
pub fn turn_reported_data_repo_advanced(ctx: &ReviewCommitContext<'_>) -> Option<bool> {
    ctx.req_structured_outcome
        .and_then(|v| v.get("turn_data_repo_advanced"))
        .and_then(Value::as_bool)
}

/// Returns `true` when any writable data repository present in BOTH `pre_commits` and
/// `target_commits` (excluding BuiltinGit `"workspace"` checkpoints) changed head commit during
/// this turn. Used when Agent already explicitly reported `turn_data_repo_advanced == false`
/// so unsynchronized DB pre-commit metadata (`pre_data` missing a repo) cannot trigger false
/// positives on zero-change `RESEARCH_QA` turns.
pub fn turn_advanced_existing_repo_commits(
    pre_commits: Option<&BTreeMap<String, String>>,
    target_commits: &BTreeMap<String, String>,
) -> bool {
    let Some(pre) = pre_commits else {
        return false;
    };
    if pre.contains_key("workspace") && pre.len() == 1 {
        return false;
    }
    let pre_data: BTreeMap<&str, &str> = pre
        .iter()
        .filter(|(k, _)| k.as_str() != "workspace")
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let post_data: BTreeMap<&str, &str> = target_commits
        .iter()
        .filter(|(k, _)| k.as_str() != "workspace")
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    pre_data
        .iter()
        .any(|(k, pre_sha)| post_data.get(k).is_some_and(|post_sha| post_sha != pre_sha))
}

/// Returns `true` when writable data repository head commits (excluding BuiltinGit `"workspace"`
/// checkpoints) advanced during this turn relative to pre-commit.
pub fn turn_advanced_repo_commits(
    pre_commits: Option<&BTreeMap<String, String>>,
    target_commits: &BTreeMap<String, String>,
) -> bool {
    let Some(pre) = pre_commits else {
        return false;
    };
    if pre.contains_key("workspace") && pre.len() == 1 {
        return false;
    }
    let pre_data: BTreeMap<&str, &str> = pre
        .iter()
        .filter(|(k, _)| k.as_str() != "workspace")
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let post_data: BTreeMap<&str, &str> = target_commits
        .iter()
        .filter(|(k, _)| k.as_str() != "workspace")
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    !post_data.is_empty() && pre_data != post_data
}

fn trigger_item_matches_converged_commit_status(
    req_item_status: Option<TaskItemStatus>,
    db_item_status: TaskItemStatus,
) -> bool {
    match req_item_status {
        Some(TaskItemStatus::SessionIdle) => db_item_status == TaskItemStatus::SessionIdle,
        Some(TaskItemStatus::Completed) => db_item_status == TaskItemStatus::Completed,
        _ => false,
    }
}

fn outcome_turn_count(outcome: Option<&Value>) -> Option<u32> {
    outcome
        .and_then(|v| v.get("turn_count"))
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
}

fn outcome_turn_count_mismatch(req_outcome: Option<&Value>, db_outcome: Option<&Value>) -> bool {
    match (
        outcome_turn_count(req_outcome),
        outcome_turn_count(db_outcome),
    ) {
        (Some(req_tc), Some(db_tc)) => req_tc != db_tc,
        _ => false,
    }
}

fn is_rem_item_in_flight_status(status: TaskItemStatus) -> bool {
    matches!(
        status,
        TaskItemStatus::Running
            | TaskItemStatus::AwaitingInput
            | TaskItemStatus::Pending
            | TaskItemStatus::Ready
    )
}

fn outcome_has_mismatched_review_auto_fix(
    outcome: Option<&Value>,
    cycle: &WorkspaceReviewCycle,
) -> bool {
    let Some(val) = outcome
        .and_then(|v| v.get("review_auto_fix"))
        .filter(|v| !v.is_null())
    else {
        return false;
    };
    if let Ok(meta) = serde_json::from_value::<ReviewAutoFixMeta>(val.clone()) {
        return meta.cycle_id != cycle.cycle_id || meta.round != cycle.remediate_round;
    }
    match (
        val.get("cycle_id").and_then(Value::as_str),
        val.get("round").and_then(Value::as_u64),
    ) {
        (Some(cid), Some(round)) => {
            cid != cycle.cycle_id || round != u64::from(cycle.remediate_round)
        }
        _ => true,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_auto_review_trigger(
    ws: &Workspace,
    node_schedulable: bool,
    source_kind: WorkspaceReviewSourceKind,
    trigger_item: &TaskItem,
    ctx: &ReviewCommitContext<'_>,
    policy: &GovernanceReviewPolicy,
    has_other_blocking: bool,
    prior_guard_fix_rounds: u8,
    snapshot_already_handled: bool,
    turn_advanced_commits: bool,
    metrics: &DiffMetrics,
) -> TriggerDecision {
    if policy.auto_review_mode == AutoReviewMode::Off {
        return TriggerDecision::Skip("auto_review_mode_off");
    }
    if has_other_blocking {
        return TriggerDecision::Skip("existing_blocking_item_or_cycle");
    }
    let session_key = trigger_item
        .acp_driver_config()
        .and_then(|c| c.session_key)
        .unwrap_or_default();
    if is_review_subsession_key(&session_key) {
        return TriggerDecision::Skip("review_subsession_origin");
    }
    if trigger_item.exec_type == "ACP_REVIEW" {
        return TriggerDecision::Skip("review_exec_type_origin");
    }
    if is_session_lifecycle_close_outcome(ctx.req_structured_outcome) {
        return TriggerDecision::Skip("synthetic_session_close");
    }
    let destroyed = ctx
        .req_structured_outcome
        .and_then(|v| v.get("status"))
        .and_then(Value::as_str)
        == Some("destroyed_session");
    if destroyed {
        return TriggerDecision::Skip("destroyed_session");
    }
    if source_kind == WorkspaceReviewSourceKind::ConsoleMultiturn
        && trigger_item.driver_mode != ExecutionDriverMode::AcpAgent
    {
        return TriggerDecision::Skip("non_acp_console_turn");
    }
    if ctx
        .req_item_error
        .map(str::trim)
        .is_some_and(|e| !e.is_empty())
    {
        return TriggerDecision::Skip("item_error_present");
    }
    if !matches!(
        ctx.req_item_status,
        Some(TaskItemStatus::Completed) | Some(TaskItemStatus::SessionIdle)
    ) {
        return TriggerDecision::Skip("non_converged_item_status");
    }
    if !trigger_item_matches_converged_commit_status(ctx.req_item_status, trigger_item.status) {
        return TriggerDecision::Skip("trigger_item_status_mismatch");
    }
    if trigger_item.is_blocking_serial_dispatch() {
        return TriggerDecision::Skip("existing_blocking_item_or_cycle");
    }
    if outcome_turn_count_mismatch(
        ctx.req_structured_outcome,
        trigger_item.structured_outcome.as_ref(),
    ) {
        return TriggerDecision::Skip("stale_turn_count");
    }
    if ctx.req_item_status == Some(TaskItemStatus::SessionIdle)
        && ctx.req_commit_reason != CommitReason::IdleSuspend
    {
        return TriggerDecision::Skip("session_idle_not_idle_suspend");
    }
    let stop_reason = ctx
        .req_structured_outcome
        .and_then(|v| v.get("stop_reason"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    if matches!(stop_reason.as_str(), "cancelled" | "error") {
        return TriggerDecision::Skip("non_converged_stop_reason");
    }
    if ctx
        .req_structured_outcome
        .and_then(|v| v.get("error"))
        .and_then(Value::as_str)
        .map(str::trim)
        .is_some_and(|e| !e.is_empty())
    {
        return TriggerDecision::Skip("outcome_error_present");
    }

    let guard_runs: Vec<GuardRunEvidence> = if !ctx.req_guard_runs.is_empty() {
        ctx.req_guard_runs.to_vec()
    } else if let Some(gv) = ctx.req_structured_outcome.and_then(|v| v.get("guard_runs")) {
        serde_json::from_value(gv.clone()).unwrap_or_default()
    } else {
        Vec::new()
    };
    let has_failed_required_guard = guard_runs.iter().any(|g| {
        let tail_trimmed = g.output_tail_redacted.trim_start();
        let is_preflight_missing = tail_trimmed.starts_with("[PREFLIGHT_MISSING_DEP]")
            && (g.status == GuardRunStatus::Error || matches!(g.exit_code, Some(127) | Some(9009)));
        let is_cancelled =
            g.status == GuardRunStatus::Error && tail_trimmed.starts_with("[CANCELLED]");
        g.enforcement == GuardEnforcementMode::Required
            && g.status.is_failure()
            && !is_preflight_missing
            && !is_cancelled
    });
    if has_failed_required_guard {
        return TriggerDecision::Skip("required_guard_failed");
    }

    let ws_schedulable_state = matches!(ws.status, WorkspaceStatus::Idle | WorkspaceStatus::Active)
        || (ws.status == WorkspaceStatus::Completed
            && ws.assigned_node_id.is_some()
            && ctx.req_item_status == Some(TaskItemStatus::Completed));
    if !ws_schedulable_state || !node_schedulable {
        return TriggerDecision::Skip("workspace_or_node_unschedulable");
    }

    let effective_harvest = ctx.req_turn_harvest.or(trigger_item.turn_harvest.as_ref());
    let change_kind = effective_harvest.and_then(|h| h.change_kind);
    let goal_partial = effective_harvest
        .and_then(|h| h.goal_alignment.as_deref())
        .is_some_and(|g| g.trim().eq_ignore_ascii_case("PARTIAL"));

    let turn_diff_uncertain = turn_changed_files_uncertain(ctx);
    let turn_touched_code = turn_has_code_changes(ctx) || turn_advanced_commits;
    if snapshot_already_handled && !turn_advanced_commits {
        return TriggerDecision::Skip("unchanged_since_last_review_cycle");
    }
    if change_kind == Some(TurnChangeKind::ResearchQa) && !turn_touched_code && !turn_diff_uncertain
    {
        return TriggerDecision::Skip("research_qa_without_code_changes");
    }
    if metrics.only_non_code_or_release_bump {
        return TriggerDecision::Skip("docs_or_release_bump_only");
    }
    if !metrics.any_code_changes && !goal_partial && prior_guard_fix_rounds == 0 {
        return TriggerDecision::Skip("no_unreviewed_code_changes");
    }

    let mut tier2_reasons = Vec::new();
    if metrics.prod_changed_lines >= policy.diff_lines_threshold {
        tier2_reasons.push(format!(
            "changed_lines={} >= {}",
            metrics.prod_changed_lines, policy.diff_lines_threshold
        ));
    }
    if metrics.prod_source_files >= policy.diff_files_threshold {
        tier2_reasons.push(format!(
            "source_files={} >= {}",
            metrics.prod_source_files, policy.diff_files_threshold
        ));
    }
    if !metrics.hit_sensitive_paths.is_empty() {
        let sample = metrics
            .hit_sensitive_paths
            .iter()
            .take(3)
            .cloned()
            .collect::<Vec<_>>()
            .join(",");
        tier2_reasons.push(format!("sensitive_paths=[{sample}]"));
    }
    if metrics.prod_touched_crates_count >= 2 {
        tier2_reasons.push(format!(
            "touched_crates={}",
            metrics.prod_touched_crates_count
        ));
    }
    if metrics.prod_touches_frontend_and_backend {
        tier2_reasons.push("cross_frontend_and_backend".to_string());
    }
    if metrics.touched_writable_repos_count >= 2 {
        tier2_reasons.push(format!(
            "multi_repo={}",
            metrics.touched_writable_repos_count
        ));
    }
    if prior_guard_fix_rounds >= 1 {
        tier2_reasons.push(format!(
            "prior_guard_autofix_rounds={prior_guard_fix_rounds}"
        ));
    }
    if goal_partial {
        tier2_reasons.push("goal_alignment=PARTIAL".to_string());
    }

    if !tier2_reasons.is_empty() {
        if policy.max_total_auto_rounds > 0
            && prior_guard_fix_rounds >= policy.max_total_auto_rounds
        {
            return TriggerDecision::EscalateBudgetExhausted {
                tier: ReviewTriggerTier::Tier2,
                reasons: tier2_reasons,
            };
        }
        return TriggerDecision::Trigger {
            tier: ReviewTriggerTier::Tier2,
            reasons: tier2_reasons,
        };
    }

    let mut tier1_reasons = Vec::new();
    if metrics.total_changed_lines >= 20 {
        tier1_reasons.push(format!(
            "changed_lines={} >= 20",
            metrics.total_changed_lines
        ));
    }
    if metrics.total_source_files >= 2 {
        tier1_reasons.push(format!("source_files={} >= 2", metrics.total_source_files));
    }
    if change_kind == Some(TurnChangeKind::Feature) {
        tier1_reasons.push("change_kind=FEATURE".to_string());
    }

    if !tier1_reasons.is_empty() {
        if policy.auto_review_mode == AutoReviewMode::Adaptive {
            if policy.max_total_auto_rounds > 0
                && prior_guard_fix_rounds >= policy.max_total_auto_rounds
            {
                return TriggerDecision::EscalateBudgetExhausted {
                    tier: ReviewTriggerTier::Tier1,
                    reasons: tier1_reasons,
                };
            }
            return TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier1,
                reasons: tier1_reasons,
            };
        }
        return TriggerDecision::Skip("tier1_accumulating_in_on_risky_mode");
    }

    TriggerDecision::Skip("tier0_below_threshold")
}

fn matched_t1_spec_files(
    ws: &Workspace,
    touched_files: &[String],
    snapshots: &[WritableRepoSnapshot],
    base_commits: &BTreeMap<String, String>,
) -> Vec<String> {
    let Some(ref manifest) = ws.context_manifest else {
        return Vec::new();
    };
    let norm_rel_lower = |raw: &str| -> String {
        let mut s = raw.trim().replace('\\', "/");
        while let Some(rest) = s.strip_prefix("./") {
            s = rest.to_string();
        }
        s.trim_start_matches('/').to_ascii_lowercase()
    };
    let mut lower_files: Vec<String> = touched_files
        .iter()
        .map(|f| norm_rel_lower(f))
        .filter(|f| !f.is_empty())
        .collect();
    let mut lower_file_set: HashSet<String> = lower_files.iter().cloned().collect();
    let is_multi_repo = ws
        .process_data_store
        .as_ref()
        .is_some_and(|p| p.enabled && p.is_multi_repo());
    let mut repo_mount_by_id: HashMap<String, String> = HashMap::new();
    if let Some(ref pds) = ws.process_data_store
        && pds.enabled
        && pds.is_multi_repo()
    {
        for repo in pds.effective_repos() {
            let rid = repo.repo_id.trim().to_ascii_lowercase();
            let mount = repo
                .effective_mount_path()
                .trim()
                .replace('\\', "/")
                .trim_matches('/')
                .to_ascii_lowercase();
            if !rid.is_empty() && !mount.is_empty() {
                repo_mount_by_id.insert(rid, mount);
            }
        }
    }
    let mut touched_repo_ids: HashSet<String> = HashSet::new();
    for snap in snapshots {
        let mut repo_files = BTreeSet::new();
        let mut repo_lines = 0u32;
        if let Some(ref stat) = snap.diff_stat_summary {
            let mut repo_per_file_lines: Vec<(Vec<String>, u32)> = Vec::new();
            let (lines, _, _) =
                parse_diff_stat_breakdown(stat, &mut repo_files, &mut repo_per_file_lines);
            repo_lines = lines;
        }
        for dp in &snap.dirty_paths {
            for expanded in expand_rename_paths(dp) {
                repo_files.insert(expanded);
            }
        }
        let base_sha = base_commits
            .get(&snap.repo_id)
            .map(String::as_str)
            .unwrap_or("");
        let head_changed = snap
            .head_sha
            .as_deref()
            .is_some_and(|h| !base_sha.is_empty() && !h.eq_ignore_ascii_case(base_sha));
        let has_change =
            !repo_files.is_empty() || repo_lines > 0 || snap.dirty_count > 0 || head_changed;
        let rid_low = snap.repo_id.trim().to_ascii_lowercase();
        if has_change && !rid_low.is_empty() {
            touched_repo_ids.insert(rid_low.clone());
        }
        let prefix = repo_mount_by_id.get(&rid_low).map(String::as_str).or({
            if is_multi_repo
                && !rid_low.is_empty()
                && rid_low != "workspace"
                && rid_low != "default"
            {
                Some(rid_low.as_str())
            } else {
                None
            }
        });
        for rf in repo_files {
            let rf_low = norm_rel_lower(&rf);
            if rf_low.is_empty() {
                continue;
            }
            if let Some(pref) = prefix
                && !pref.is_empty()
                && !taskflow_proto::path_matches_prefix(&rf_low, pref)
            {
                let prefixed = format!("{pref}/{rf_low}");
                if lower_file_set.insert(prefixed.clone()) {
                    lower_files.push(prefixed);
                }
            }
        }
    }
    let no_change_signals = lower_files.is_empty() && touched_repo_ids.is_empty();
    let mut hit_indices: Vec<(std::cmp::Reverse<u8>, usize)> = Vec::new();
    for (idx, feat) in manifest.feature_context_map.iter().enumerate() {
        let repo_hit = !feat.repo_ids.is_empty()
            && feat.repo_ids.iter().any(|rid| {
                let rid_low = rid.trim().to_ascii_lowercase();
                if rid_low.is_empty() {
                    return false;
                }
                if touched_repo_ids.contains(&rid_low) {
                    return true;
                }
                let prefix = repo_mount_by_id.get(&rid_low).unwrap_or(&rid_low);
                !lower_files.is_empty()
                    && lower_files
                        .iter()
                        .any(|tf| taskflow_proto::path_matches_prefix(tf, prefix))
            });
        let prefix_hit = !feat.path_prefixes.is_empty()
            && feat.path_prefixes.iter().any(|pref| {
                let p_low = pref
                    .trim()
                    .replace('\\', "/")
                    .trim_matches('/')
                    .to_ascii_lowercase();
                !p_low.is_empty()
                    && lower_files
                        .iter()
                        .any(|tf| taskflow_proto::path_matches_prefix(tf, &p_low))
            });
        let kw_hit = !feat.match_keywords.is_empty()
            && feat.match_keywords.iter().any(|kw| {
                let k_low = kw.trim().to_ascii_lowercase();
                !k_low.is_empty() && lower_files.iter().any(|tf| tf.contains(&k_low))
            });
        if repo_hit || prefix_hit || kw_hit || no_change_signals {
            hit_indices.push((std::cmp::Reverse(feat.weight), idx));
        }
    }
    hit_indices.sort_by_key(|&(rev_w, idx)| (rev_w, idx));

    let mut out = Vec::new();
    let mut seen = HashSet::new();
    // Pass 1: prioritize top 4 specs per matched feature in weight/order priority.
    for &(_, idx) in &hit_indices {
        for sf in manifest.feature_context_map[idx].spec_files.iter().take(4) {
            if out.len() >= 12 {
                return out;
            }
            let clean = sf.trim();
            if !clean.is_empty() && seen.insert(clean.to_ascii_lowercase()) {
                out.push(clean.to_string());
            }
        }
    }
    // Pass 2: fill remaining budget with [4..] specs in weight/order priority.
    for &(_, idx) in &hit_indices {
        for sf in manifest.feature_context_map[idx].spec_files.iter().skip(4) {
            if out.len() >= 12 {
                return out;
            }
            let clean = sf.trim();
            if !clean.is_empty() && seen.insert(clean.to_ascii_lowercase()) {
                out.push(clean.to_string());
            }
        }
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewSupplementTargetKind {
    ReviewSession,
    RemediationSession,
}

pub fn collect_supplemental_note_attachments(
    notes: &[ReviewSupplementalNote],
) -> Vec<TurnAttachmentRef> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for note in notes {
        for att in &note.attachments {
            let key = att.rel_path.trim().to_string();
            if !key.is_empty() && seen.insert(key) {
                out.push(att.clone());
                if out.len() >= MAX_QUEUED_TURN_ATTACHMENTS {
                    return out;
                }
            }
        }
    }
    out
}

pub fn append_supplemental_notes_section(
    out: &mut String,
    notes: &[ReviewSupplementalNote],
    extra_secrets: &[String],
) {
    if notes.is_empty() {
        return;
    }
    out.push_str("\n## [用户追加评审补充信息]\n");
    out.push_str(
        "以下为评审/收口期间用户补充的上下文信息，请结合核查或落实（仍需严格遵守当前阶段只读/受控边界）：\n",
    );
    let start = notes.len().saturating_sub(16);
    for note in &notes[start..] {
        let content = redact_field(&note.content, 1200, extra_secrets);
        let atts_suffix = if note.attachments.is_empty() {
            String::new()
        } else {
            let names: Vec<String> = note
                .attachments
                .iter()
                .map(|a| redact_field(&a.filename, 120, extra_secrets))
                .collect();
            format!(" [附件: {}]", names.join(", "))
        };
        out.push_str(&format!(
            "- [{}] [{}] ({}): {}{}\n",
            note.note_id, note.stage, note.created_at, content, atts_suffix
        ));
    }
    out.push('\n');
}

pub fn resolve_live_review_supplement_target(
    ws: &Workspace,
    cycle: &WorkspaceReviewCycle,
) -> Option<(String, String, ReviewSupplementTargetKind)> {
    if ws.status != WorkspaceStatus::Active || ws.pending_interaction.is_some() {
        return None;
    }
    match cycle.status {
        WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying => {
            let item_id = cycle
                .current_review_item_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())?;
            let sk = cycle
                .current_review_session_key
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())?;
            Some((
                sk.to_string(),
                item_id.to_string(),
                ReviewSupplementTargetKind::ReviewSession,
            ))
        }
        WorkspaceReviewCycleStatus::Remediating => {
            let item_id = cycle
                .current_remediate_item_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())?;
            let sk = taskflow_proto::sanitize_session_key(&cycle.source_session_key);
            Some((
                sk,
                item_id.to_string(),
                ReviewSupplementTargetKind::RemediationSession,
            ))
        }
        _ => None,
    }
}

pub fn format_live_review_supplement_prompt(
    content: &str,
    kind: ReviewSupplementTargetKind,
) -> String {
    match kind {
        ReviewSupplementTargetKind::ReviewSession => format!(
            "[用户追加评审补充信息]\n{content}\n\n（请结合以上补充信息继续并更新当前独立只读评审结论；仍须严格遵守只读约束并在回复末段输出完整的 ```taskflow-review JSON 块。）"
        ),
        ReviewSupplementTargetKind::RemediationSession => format!(
            "[用户追加评审收口补充信息]\n{content}\n\n（请结合以上补充信息继续当前受控收口修复并完成门禁验证。）"
        ),
    }
}

pub fn prepare_redacted_review_supplemental_note(
    raw_content: &str,
    attachments: Vec<TurnAttachmentRef>,
    stage: WorkspaceReviewCycleStatus,
    extra_secrets: &[String],
) -> TaskFlowResult<ReviewSupplementalNote> {
    let trimmed = raw_content.trim();
    if trimmed.is_empty() && attachments.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "supplemental review note requires non-empty content or at least one attachment".into(),
        ));
    }
    if trimmed.len() > MAX_REVIEW_SUPPLEMENTAL_NOTE_BYTES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "supplemental review note exceeds {MAX_REVIEW_SUPPLEMENTAL_NOTE_BYTES} bytes"
        )));
    }
    validate_turn_attachments(&attachments)?;
    let redacted = if trimmed.is_empty() {
        String::new()
    } else {
        redact_field(trimmed, MAX_REVIEW_SUPPLEMENTAL_NOTE_BYTES, extra_secrets)
    };
    let nonce = Uuid::new_v4().simple().to_string();
    Ok(ReviewSupplementalNote {
        note_id: format!("RVN-{}", nonce[..10].to_ascii_uppercase()),
        content: redacted,
        attachments,
        created_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        stage: stage.as_str().to_string(),
        delivered_live: false,
        delivered_session_key: None,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn deliver_review_supplemental_note_live(
    external: &modorch::ExternalEventHub,
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    ws_id: &str,
    expected_epoch: i64,
    cycle_id: &str,
    note: &ReviewSupplementalNote,
    live_target: Option<(String, String, ReviewSupplementTargetKind)>,
    mut fallback_cycle: WorkspaceReviewCycle,
) -> (WorkspaceReviewCycle, bool, Option<String>) {
    let fallback_msg = "已记录评审补充信息，将在后续评审/收口阶段自动纳入".to_string();
    let Some((target_sk, target_iid, target_kind)) = live_target else {
        let cycle = match repo_handle.acquire() {
            Ok(lease) => lease.get_review_cycle(ws_id, cycle_id).await.ok(),
            Err(_) => None,
        };
        return (cycle.unwrap_or(fallback_cycle), false, Some(fallback_msg));
    };

    let cmd = WorkspaceInputCommand {
        expected_epoch,
        idempotency_key: format!("revnote-{}", note.note_id),
        payload: WorkspaceInputPayload::AppendTurn {
            session_key: target_sk.clone(),
            item_id: Some(target_iid),
            prompt: format_live_review_supplement_prompt(&note.content, target_kind),
            attachments: note.attachments.clone(),
            turn_id: Some(note.note_id.clone()),
            allow_review_context: true,
            review_cycle_id: Some(cycle_id.to_string()),
        },
    };
    let rpc_res = match crate::messages::request_external_wait::<_, Value>(
        external,
        crate::hosting_proxy::HOSTING_PROXY_INPUT,
        modorch::Destination::Component(modorch::ComponentRef::module("hosting-proxy")),
        crate::hosting_proxy::ProxyInputMsg {
            workspace_id: ws_id.to_string(),
            cmd,
            skip_eval_gate_wait: true,
            allow_review_supplement: true,
            expected_review_cycle_id: Some(cycle_id.to_string()),
        },
        modorch::MessageOptions::default(),
    )
    .await
    {
        Ok(h) => match h.wait(Duration::from_secs(22)).await {
            Ok(reply) => {
                crate::messages::decode_reply::<WorkspaceInputAck>(reply).map_err(|e| e.to_string())
            }
            Err(e) => Err(crate::messages::map_hub_err(e).to_string()),
        },
        Err(e) => Err(crate::messages::map_hub_err(e).to_string()),
    };

    match rpc_res {
        Ok(ack) if ack.accepted => {
            if let Ok(lease) = repo_handle.acquire()
                && let Ok(updated) = lease
                    .mark_review_cycle_supplemental_note_delivered(
                        ws_id,
                        cycle_id,
                        &note.note_id,
                        &target_sk,
                    )
                    .await
            {
                return (
                    updated,
                    true,
                    Some("已记录评审补充信息并实时注入当前评审/收口轮".to_string()),
                );
            }
            if let Ok(lease) = repo_handle.acquire()
                && let Ok(latest) = lease.get_review_cycle(ws_id, cycle_id).await
            {
                return (
                    latest,
                    true,
                    Some("已记录评审补充信息并实时注入当前评审/收口轮".to_string()),
                );
            }
            if let Some(target_note) = fallback_cycle
                .supplemental_notes
                .iter_mut()
                .find(|n| n.note_id == note.note_id)
            {
                target_note.delivered_live = true;
                target_note.delivered_session_key = Some(target_sk);
            }
            return (
                fallback_cycle,
                true,
                Some("已记录评审补充信息并实时注入当前评审/收口轮".to_string()),
            );
        }
        Ok(_) => {
            tracing::info!(
                workspace_id = %ws_id,
                cycle_id = %cycle_id,
                note_id = %note.note_id,
                target_session = %target_sk,
                "live review supplement append returned accepted=false; persisted for next stage"
            );
        }
        Err(err) => {
            tracing::info!(
                workspace_id = %ws_id,
                cycle_id = %cycle_id,
                note_id = %note.note_id,
                target_session = %target_sk,
                error = %err,
                "live review supplement append skipped/rejected; persisted for next stage"
            );
        }
    }
    let latest = match repo_handle.acquire() {
        Ok(lease) => lease.get_review_cycle(ws_id, cycle_id).await.ok(),
        Err(_) => None,
    };
    (latest.unwrap_or(fallback_cycle), false, Some(fallback_msg))
}

pub fn current_review_decision_round(cycle: &WorkspaceReviewCycle) -> u8 {
    cycle.round_metrics.len().min(u8::MAX as usize) as u8
}

pub fn prepare_redacted_review_finding_decision(
    action: ReviewFindingDecisionAction,
    raw_opinion: &str,
    raw_idempotency_key: Option<&str>,
    extra_secrets: &[String],
) -> TaskFlowResult<(String, Option<String>)> {
    let trimmed = raw_opinion.trim();
    if trimmed.len() > MAX_REVIEW_FINDING_DECISION_OPINION_BYTES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "finding decision opinion exceeds {MAX_REVIEW_FINDING_DECISION_OPINION_BYTES} bytes"
        )));
    }
    if action == ReviewFindingDecisionAction::Dismiss && trimmed.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "dismissing a review finding requires a non-empty reason".into(),
        ));
    }
    let redacted = if trimmed.is_empty() {
        String::new()
    } else {
        redact_field(
            trimmed,
            MAX_REVIEW_FINDING_DECISION_OPINION_BYTES,
            extra_secrets,
        )
    };
    let clean_idem = match raw_idempotency_key.map(str::trim).filter(|s| !s.is_empty()) {
        Some(k) => {
            if k.len() > MAX_REVIEW_FINDING_DECISION_IDEMPOTENCY_KEY_BYTES {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "idempotency_key exceeds {MAX_REVIEW_FINDING_DECISION_IDEMPOTENCY_KEY_BYTES} bytes"
                )));
            }
            if k.chars().any(|c| c.is_control()) {
                return Err(TaskFlowError::InvalidRequest(
                    "idempotency_key must not contain control characters".into(),
                ));
            }
            Some(k.to_string())
        }
        None => None,
    };
    Ok((redacted, clean_idem))
}

pub struct RemediationFindingSelection<'a> {
    pub to_remediate: Vec<(&'a ReviewFinding, Option<&'a ReviewFindingDecision>)>,
    pub dismissed: Vec<(&'a ReviewFinding, &'a ReviewFindingDecision)>,
}

pub fn select_findings_for_remediation<'a>(
    cycle: &'a WorkspaceReviewCycle,
    policy: &GovernanceReviewPolicy,
    scope: AutoRemediateMode,
) -> RemediationFindingSelection<'a> {
    let cur_round = current_review_decision_round(cycle);
    let mut to_remediate = Vec::new();
    let mut dismissed = Vec::new();
    for f in &cycle.findings {
        let dec = cycle
            .finding_decisions
            .iter()
            .find(|d| d.finding_id == f.id && d.round == cur_round && !d.superseded);
        match dec.map(|d| d.action) {
            Some(ReviewFindingDecisionAction::Dismiss) => {
                if let Some(d) = dec {
                    dismissed.push((f, d));
                }
            }
            Some(ReviewFindingDecisionAction::ConfirmFix) => {
                to_remediate.push((f, dec));
            }
            None => {
                let included = match scope {
                    AutoRemediateMode::AllFindings => true,
                    AutoRemediateMode::BlockingOnly | AutoRemediateMode::Off => {
                        is_severity_blocking(policy, f.severity)
                    }
                };
                if included {
                    to_remediate.push((f, None));
                }
            }
        }
    }
    to_remediate.truncate(REVIEW_MAX_FINDINGS);
    RemediationFindingSelection {
        to_remediate,
        dismissed,
    }
}

pub fn append_finding_decisions_section(
    out: &mut String,
    decisions: &[ReviewFindingDecision],
    current_round: u8,
    extra_secrets: &[String],
) {
    if decisions.is_empty() {
        return;
    }
    let mut key_order: Vec<(String, String)> = Vec::new();
    let mut latest_by_key: HashMap<(String, String), (usize, &ReviewFindingDecision)> =
        HashMap::new();
    for (idx, d) in decisions.iter().enumerate() {
        let key = (
            d.finding_id.to_ascii_lowercase(),
            normalize_review_finding_title(&d.finding_title),
        );
        let rank = (d.round, !d.superseded, d.revision, idx);
        match latest_by_key.get(&key) {
            Some(&(prev_idx, prev)) => {
                let prev_rank = (prev.round, !prev.superseded, prev.revision, prev_idx);
                if rank > prev_rank {
                    latest_by_key.insert(key, (idx, d));
                }
            }
            None => {
                key_order.push(key.clone());
                latest_by_key.insert(key, (idx, d));
            }
        }
    }

    let mut dismissed_lines = Vec::new();
    let mut confirmed_lines = Vec::new();

    for key in key_order {
        let Some(&(_, d)) = latest_by_key.get(&key) else {
            continue;
        };
        match d.action {
            ReviewFindingDecisionAction::Dismiss => {
                let title = if d.finding_title.trim().is_empty() {
                    String::new()
                } else {
                    format!(" {}", redact_field(&d.finding_title, 200, extra_secrets))
                };
                let opinion = redact_field(&d.opinion, 800, extra_secrets);
                dismissed_lines.push(format!(
                    "- [{}]{title} — **DISMISS** (round {}, rev {}): {opinion}（已人工豁免，请勿将原问题反复重报为 P0/P1 阻断项，除非本次新改动引入新的实质缺陷）",
                    d.finding_id, d.round, d.revision
                ));
            }
            ReviewFindingDecisionAction::ConfirmFix => {
                if d.round == current_round && !d.superseded {
                    let opinion = if d.opinion.trim().is_empty() {
                        "按评审建议修复".to_string()
                    } else {
                        redact_field(&d.opinion, 800, extra_secrets)
                    };
                    confirmed_lines.push(format!(
                        "- [{}] — **CONFIRM_FIX** (round {}, rev {}): {opinion}（请核验实现是否已按人工确认意见落实）",
                        d.finding_id, d.round, d.revision
                    ));
                }
            }
        }
    }

    if dismissed_lines.is_empty() && confirmed_lines.is_empty() {
        return;
    }
    out.push_str("\n## [人工逐项裁决记录]\n");
    for line in confirmed_lines {
        out.push_str(&line);
        out.push('\n');
    }
    for line in dismissed_lines {
        out.push_str(&line);
        out.push('\n');
    }
    out.push('\n');
}

/// Builds an isolated, strictly redacted M1 read-only review prompt.
/// Never injects queued turns (`workspace_queued_turns`) or unrelated `draft-*`/`sub-*` status.
#[allow(clippy::too_many_arguments)]
pub fn build_readonly_review_prompt(
    ws: &Workspace,
    policy: &GovernanceReviewPolicy,
    source_kind: WorkspaceReviewSourceKind,
    source_scope_summary: &str,
    trigger_tier: ReviewTriggerTier,
    trigger_reasons: &[String],
    base_commits: &BTreeMap<String, String>,
    target_commits: &BTreeMap<String, String>,
    snapshots: &[WritableRepoSnapshot],
    metrics: &DiffMetrics,
    prior_findings: Option<&[ReviewFinding]>,
    reverify_scope_frozen: bool,
    supplemental_notes: &[ReviewSupplementalNote],
    finding_decisions: &[ReviewFindingDecision],
    current_decision_round: u8,
    extra_secrets: &[String],
) -> String {
    let mut out = String::new();
    out.push_str("# [TaskFlow M1 独立只读对抗评审]\n\n");
    out.push_str(
        "> 严格约束：你当前处于 `AcpPermissionMode::ReadOnly` 隔离 `review-*` 子会话，严禁修改/新建/删除任何文件，严禁执行任何写命令或测试副作用。请只读核对真实代码与真实 diff。\n",
    );
    out.push_str(
        "> 进度播报：主控制台将实时内联呈现你的评审进展，请在关键核查节点输出简短 1 行中文状态播报（例如 `正在分析变更范围与风险面…`、`正在逐项核查并发锁序与持久化边界…`、`正在整理结构化评审结论…`），并在支持步骤工具时维护步骤状态。\n\n",
    );

    out.push_str("## [T0 Charter & ReviewPolicy]\n");
    if !ws.common_goal.trim().is_empty() {
        out.push_str(&format!(
            "- 工作区目标：{}\n",
            redact_field(&ws.common_goal, 600, extra_secrets)
        ));
    }
    out.push_str(&format!(
        "- 阻断级别：{}\n- P2 作 INFO 展示：{}\n- 触发层级：{}\n- 触发原因：{}\n\n",
        policy.blocking_severities.join(", "),
        policy.p2_as_info,
        trigger_tier.as_str(),
        redact_field(&trigger_reasons.join("; "), 400, extra_secrets),
    ));

    let t1_specs = matched_t1_spec_files(ws, &metrics.touched_files, snapshots, base_commits);
    if !t1_specs.is_empty() {
        out.push_str("## [T1 命中设计文档参考]\n");
        for sf in t1_specs {
            out.push_str(&format!("- `{}`\n", redact_field(&sf, 200, extra_secrets)));
        }
        out.push('\n');
    }

    out.push_str("## [本周期变更范围锚点]\n");
    out.push_str(&format!("- 来源类型：{}\n", source_kind.as_str()));
    if !source_scope_summary.trim().is_empty() {
        out.push_str(&format!(
            "- 目标摘要：\n{}\n",
            redact_field(source_scope_summary, 2400, extra_secrets)
        ));
    }

    out.push_str("- 可写仓基线范围：\n");
    if metrics.touched_writable_repos_count > 5 || metrics.total_changed_lines > 2000 {
        out.push_str(&format!(
            "- [INFO · 超大跨仓变更软提示] 本周期涉及 {} 个可写仓、约 {} 行变更（超过 5 仓 / 2000 行建议阈值）；请在评审时重点核查跨仓契约兼容性与遗漏边界，并在总结中提示后续可按仓/子任务拆轮推进以降低评审与回归成本。\n",
            metrics.touched_writable_repos_count, metrics.total_changed_lines
        ));
    }
    for snap in snapshots {
        let base_s = base_commits
            .get(&snap.repo_id)
            .map(String::as_str)
            .unwrap_or("<initial>");
        let tgt_s = target_commits
            .get(&snap.repo_id)
            .map(String::as_str)
            .unwrap_or("<head>");
        out.push_str(&format!(
            "  - repo `{}`: {}..{} (dirty_count={})\n",
            snap.repo_id, base_s, tgt_s, snap.dirty_count
        ));
        if let Some(ref stat) = snap.diff_stat_summary {
            out.push_str(&format!(
                "    diff_stat:\n{}\n",
                redact_field(stat, 1800, extra_secrets)
            ));
        }
    }
    if !metrics.touched_files.is_empty() {
        out.push_str("- 涉及变更文件清单：\n");
        for f in metrics.touched_files.iter().take(48) {
            out.push_str(&format!("  - `{}`\n", redact_field(f, 220, extra_secrets)));
        }
    }

    const REVIEW_PROMPT_DIFF_PATCH_BUDGET_BYTES: usize = 24_576;
    let mut remaining_patch_budget = REVIEW_PROMPT_DIFF_PATCH_BUDGET_BYTES;
    let is_reverify_prompt = prior_findings.is_some();
    for snap in snapshots {
        if remaining_patch_budget == 0 {
            break;
        }
        let Some(ref raw_patch) = snap.diff_patch_preview else {
            continue;
        };
        if raw_patch.trim().is_empty() {
            continue;
        }
        let base_s = base_commits
            .get(&snap.repo_id)
            .map(String::as_str)
            .unwrap_or("<initial>");
        let tgt_s = target_commits
            .get(&snap.repo_id)
            .map(String::as_str)
            .unwrap_or("<head>");
        let patch_excerpt = redact_field(raw_patch, remaining_patch_budget, extra_secrets);
        remaining_patch_budget = remaining_patch_budget.saturating_sub(patch_excerpt.len());
        if is_reverify_prompt {
            out.push_str(&format!(
                "\n### REVERIFYING 收口增量 Diff 预览（repo `{}`: {}..{}）\n````diff\n{}\n````\n",
                snap.repo_id, base_s, tgt_s, patch_excerpt
            ));
        } else {
            out.push_str(&format!(
                "\n### 预内联变更 Diff 预览（repo `{}`: {}..{}）\n````diff\n{}\n````\n",
                snap.repo_id, base_s, tgt_s, patch_excerpt
            ));
        }
        out.push_str(
            "> 如未截断，请直接基于上方 diff 与按需读取上下文核查，无需重复全量执行 `git diff`。\n",
        );
    }

    if let Some(prev) = prior_findings.filter(|f| !f.is_empty()) {
        out.push_str("\n## [REVERIFYING 增量复核要求]\n");
        if reverify_scope_frozen {
            out.push_str(
                "`[SCOPE_FREEZE=true]` 当前已开启复核范围冻结：请仅针对上述上轮 Finding 的修复情况及收口增量提交进行验证与回归核查，禁止对无关历史代码重新扩面提出新 Finding（除非本次修复改动本身直接引入了新的 P0/P1 阻塞缺陷）。\n",
            );
        }
        out.push_str(
            "若当前只读评审会话已延续上轮上下文，无需重复通读未改动历史文件；请聚焦上方收口增量 diff 与上轮 Finding 清单逐项核验。\n",
        );
        out.push_str("请重点核验以下上轮遗留问题是否已彻底修复，并检查是否引入新的 P0/P1 回归：\n");
        for f in prev.iter().take(REVIEW_MAX_FINDINGS) {
            out.push_str(&format!(
                "- [{}][{}] `{}` — {}\n",
                f.id,
                f.severity.as_str(),
                redact_field(&f.file, 160, extra_secrets),
                redact_field(&f.title, 200, extra_secrets),
            ));
        }
    }

    append_finding_decisions_section(
        &mut out,
        finding_decisions,
        current_decision_round,
        extra_secrets,
    );
    append_supplemental_notes_section(&mut out, supplemental_notes, extra_secrets);

    out.push_str("\n## [M1 三维度核查清单]\n");
    out.push_str(
        "1. **正确性、异常分支与边界条件**：状态机合法转换、错误传播、空态/越界/资源清理。\n",
    );
    out.push_str("2. **并发锁序、持久化幂等与安全红线**：跨任务竞态、锁跨 await 风险、SQL 事务边界、路径穿越、密钥/URL 凭证泄露、CSP 零内联脚本。\n");
    out.push_str("3. **T0/T1 契约与测试真实性**：禁止违反 `product_spec_and_ui_invariants.md`、禁止静默改动契约、核对测试断言名实相符。\n");
    out.push_str("4. **完整发现与严格准确性**：首轮请尽量一次扫全所有真实阻断缺陷及同类兄弟位置，勿保留已知问题；每条 P0/P1 必须给出精确代码路径与可复现的失败/竞态/安全场景，风格偏好或非必要重构不得标为 P0/P1（归为 P2 或忽略）。\n\n");
    out.push_str("请在回复末段严格输出单个可机读 JSON 围栏块：\n```taskflow-review\n{\n  \"verdict\": \"LGTM | NEEDS_FIX | BLOCKED\",\n  \"severity_counts\": { \"p0\": 0, \"p1\": 0, \"p2\": 0 },\n  \"summary\": \"一句话总结发现\",\n  \"findings\": [\n    {\n      \"id\": \"F-01\",\n      \"severity\": \"P0 | P1 | P2\",\n      \"category\": \"CONCURRENCY | CORRECTNESS | SECURITY | CONTRACT_DRIFT | TESTS\",\n      \"file\": \"crates/...\",\n      \"line_start\": 10,\n      \"line_end\": 25,\n      \"title\": \"简短标题\",\n      \"evidence\": \"直接源码与行为证据（含精确符号名）\",\n      \"fix_hint\": \"可确定性落地的修复方案\",\n      \"needs_human_decision\": false,\n      \"blocks_auto_remediate_reason\": null\n    }\n  ]\n}\n```\n");
    out
}

fn is_severity_blocking(policy: &GovernanceReviewPolicy, sev: ReviewFindingSeverity) -> bool {
    if policy.blocking_severities.is_empty() {
        return matches!(sev, ReviewFindingSeverity::P0 | ReviewFindingSeverity::P1);
    }
    let target = sev.as_str();
    policy
        .blocking_severities
        .iter()
        .any(|s| s.trim().eq_ignore_ascii_case(target))
}

pub fn build_review_remediation_prompt(
    cycle: &WorkspaceReviewCycle,
    policy: &GovernanceReviewPolicy,
    scope: AutoRemediateMode,
    user_note: Option<&str>,
    extra_secrets: &[String],
) -> String {
    let mut out = String::new();
    let round_label = if cycle.max_remediate_rounds > 0 {
        format!(
            "{}/{}",
            cycle.remediate_round,
            cycle.max_remediate_rounds.max(cycle.remediate_round)
        )
    } else {
        format!("第 {} 轮", cycle.remediate_round)
    };
    out.push_str(&format!(
        "# [自动评审受控收口 {} ({round_label})]\n\n",
        cycle.cycle_id
    ));
    out.push_str("独立只读评审在本周期发现以下问题，请严格针对下列清单排查根因与同类兄弟位置并直接修复、运行相关测试验证，完成后简洁汇报修改与验证结果：\n");
    out.push_str(
        "> 进度播报要求：主控制台会持续向用户展示本轮收口实时进展。请在着手修复每个 Finding 前、以及开始运行测试验证前，输出简短 1 行中文进度说明（例如 `正在修复 [F-01]...`、`正在运行 REQUIRED 门禁测试...`），并善用步骤规划更新进展。\n\n",
    );

    let sel = select_findings_for_remediation(cycle, policy, scope);

    for (f, dec_opt) in &sel.to_remediate {
        let loc = match (f.line_start, f.line_end) {
            (Some(s), Some(e)) => format!("{}:L{s}-L{e}", f.file),
            (Some(s), None) => format!("{}:L{s}", f.file),
            _ => f.file.clone(),
        };
        let decision_line = if let Some(dec) = dec_opt {
            let clean_op = if dec.opinion.trim().is_empty() {
                "按修复建议执行".to_string()
            } else {
                redact_field(&dec.opinion, 800, extra_secrets)
            };
            format!(
                "- 人工确认意见（CONFIRM_FIX · rev {}）：{clean_op}\n",
                dec.revision
            )
        } else {
            String::new()
        };
        out.push_str(&format!(
            "### [{}][{}][{}] {}\n- 位置：`{}`\n- 证据：{}\n- 修复指引：{}\n{decision_line}\n",
            f.id,
            f.severity.as_str(),
            if f.category.trim().is_empty() {
                "CORRECTNESS"
            } else {
                f.category.as_str()
            },
            redact_field(&f.title, 240, extra_secrets),
            redact_field(&loc, 200, extra_secrets),
            redact_field(&f.evidence, 600, extra_secrets),
            redact_field(&f.fix_hint, 600, extra_secrets),
        ));
    }
    if !sel.dismissed.is_empty() {
        out.push_str("## [人工已驳回/豁免条目（勿修改）]\n");
        out.push_str("以下条目已由人工显式驳回或豁免，本轮严禁修改相关逻辑：\n");
        for (f, dec) in &sel.dismissed {
            out.push_str(&format!(
                "- [{}][{}] {} — 豁免理由：{}\n",
                f.id,
                f.severity.as_str(),
                redact_field(&f.title, 200, extra_secrets),
                redact_field(&dec.opinion, 800, extra_secrets),
            ));
        }
        out.push('\n');
    }
    append_supplemental_notes_section(&mut out, &cycle.supplemental_notes, extra_secrets);
    if let Some(note) = user_note.map(str::trim).filter(|s| !s.is_empty()) {
        let redacted_note = redact_field(note, 800, extra_secrets);
        let already_listed = cycle
            .supplemental_notes
            .iter()
            .any(|n| n.content.trim() == redacted_note.trim());
        if !already_listed {
            out.push_str(&format!("## 人工补充指令\n{redacted_note}\n\n"));
        }
    }
    out.push_str("注意：切勿引入新 Cargo 依赖或无关重构；修复后请确认 `REQUIRED` 门禁全绿（工作区已启用的 AgentManagedGuards 会在本轮结束后自动执行，轮内请优先对直接修改的包/测试文件运行定向验证，避免轮末重复执行全仓自动门禁测试或构建）。\n");
    out
}

pub fn find_last_fenced_review_json(raw: &str) -> Option<String> {
    let mut best: Option<String> = None;
    let lines: Vec<&str> = raw.split('\n').collect();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i].trim_end_matches('\r').trim();
        let is_open = if let Some(tag) = line.strip_prefix("```") {
            let clean = tag.trim().to_ascii_lowercase();
            clean == "taskflow-review" || clean == "taskflow_review"
        } else {
            false
        };
        if is_open {
            i += 1;
            let start = i;
            while i < lines.len() {
                let end_line = lines[i].trim_end_matches('\r').trim();
                if end_line == "```" {
                    best = Some(lines[start..i].join("\n"));
                    break;
                }
                i += 1;
            }
        }
        i += 1;
    }
    best
}

fn format_review_report_parse_failure_reason(
    parse_err: &str,
    outcome: Option<&Value>,
    extra_secrets: &[String],
) -> String {
    let raw_preview = outcome.and_then(|v| {
        v.get("review_response_text")
            .and_then(Value::as_str)
            .or_else(|| v.get("response_preview").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
    });
    let snippet = raw_preview
        .map(|s| {
            let single_line: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
            redact_field(&single_line, 200, extra_secrets)
        })
        .filter(|s| !s.is_empty());
    match snippet {
        Some(preview) => format!(
            "独立评审未输出合法 ```taskflow-review 结构化结论 ({parse_err})；原始输出摘要：{preview}；请人工核查"
        ),
        None => {
            format!("独立评审未输出合法 ```taskflow-review 结构化结论 ({parse_err})，请人工核查")
        }
    }
}

/// Repairs common invalid escape sequences and raw control characters inside JSON string literals
/// emitted by LLM reviewers (e.g. `\'`, unescaped regex backslashes like `\d`, or raw newlines),
/// leaving valid RFC 8259 escapes and structural JSON tokens untouched.
fn repair_invalid_json_string_escapes(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 16);
    let mut chars = raw.chars().peekable();
    let mut in_string = false;
    while let Some(ch) = chars.next() {
        if !in_string {
            if ch == '"' {
                in_string = true;
            }
            out.push(ch);
            continue;
        }
        match ch {
            '"' => {
                in_string = false;
                out.push('"');
            }
            '\\' => match chars.peek().copied() {
                Some('"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't') => {
                    out.push('\\');
                    if let Some(esc) = chars.next() {
                        out.push(esc);
                    }
                }
                Some('u') => {
                    let mut clone_it = chars.clone();
                    let _ = clone_it.next(); // 'u'
                    let valid_hex =
                        (0..4).all(|_| clone_it.next().is_some_and(|h| h.is_ascii_hexdigit()));
                    if valid_hex {
                        out.push('\\');
                        out.push(chars.next().unwrap()); // 'u'
                        for _ in 0..4 {
                            out.push(chars.next().unwrap());
                        }
                    } else {
                        out.push_str("\\\\");
                        out.push(chars.next().unwrap()); // 'u'
                    }
                }
                Some('\'') => {
                    let _ = chars.next();
                    out.push('\'');
                }
                Some(other) => {
                    let _ = chars.next();
                    out.push_str("\\\\");
                    out.push(other);
                }
                None => out.push_str("\\\\"),
            },
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            other => out.push(other),
        }
    }
    out
}

fn build_review_format_repair_prompt(cycle: &WorkspaceReviewCycle, parse_err: &str) -> String {
    let compact_err = truncate_utf8_bytes_with_suffix(parse_err.trim(), 320, "…");
    format!(
        "# [TaskFlow 评审结论格式修复 {}]\n\n\
         上一轮你已在该只读会话中完成代码核查，但输出的 ```` ```taskflow-review ```` JSON 未通过 RFC 8259 校验：\n\
         - 解析错误：`{compact_err}`\n\n\
         严格要求：\n\
         1. **直接复用当前会话已掌握的评审结论**，严禁重新扫描仓库、重新执行 diff 或重做全量评审；\n\
         2. 仅输出一个合法的 ```` ```taskflow-review ```` JSON 代码块（字符串内单引号不要加反斜杠 `\\'`，反斜杠本身请写为 `\\\\`，换行请写为 `\\n`）；\n\
         3. 保持只读约束，严禁修改任何文件。",
        cycle.cycle_id
    )
}

pub fn parse_taskflow_review_report(
    outcome: Option<&Value>,
    extra_secrets: &[String],
) -> Result<ParsedReviewReport, String> {
    let Some(val) = outcome else {
        return Err("missing structured_outcome from review subsession".to_string());
    };
    let candidate_json = if let Some(raw_block) = val
        .get("review_report_raw")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        raw_block.to_string()
    } else if let Some(text) = val
        .get("review_response_text")
        .and_then(Value::as_str)
        .or_else(|| val.get("response_preview").and_then(Value::as_str))
    {
        find_last_fenced_review_json(text)
            .ok_or_else(|| "no ```taskflow-review fenced JSON block found".to_string())?
    } else {
        return Err("missing review_report_raw and review_response_text".to_string());
    };

    if candidate_json.len() > REVIEW_REPORT_MAX_BYTES * 2 {
        return Err(format!(
            "review report exceeds hard envelope ({} bytes)",
            candidate_json.len()
        ));
    }

    let raw: RawReviewBlock = match serde_json::from_str(&candidate_json) {
        Ok(parsed) => parsed,
        Err(first_err) => {
            let repaired = repair_invalid_json_string_escapes(&candidate_json);
            serde_json::from_str(&repaired)
                .map_err(|_| format!("invalid taskflow-review JSON: {first_err}"))?
        }
    };
    let mut verdict = ReviewVerdict::parse(&raw.verdict)
        .ok_or_else(|| format!("unknown review verdict '{}'", raw.verdict))?;

    let mut findings = Vec::with_capacity(raw.findings.len());
    let mut seen_ids: HashSet<String> = HashSet::new();
    for (idx, rf) in raw.findings.into_iter().enumerate() {
        let severity = ReviewFindingSeverity::parse(&rf.severity)
            .ok_or_else(|| format!("invalid finding severity '{}'", rf.severity))?;
        let id_clean = rf.id.trim();
        let base_id = if id_clean.is_empty() {
            format!("F-{:02}", idx + 1)
        } else {
            truncate_utf8_bytes_with_suffix(id_clean, 32, "")
        };
        let mut id = base_id.clone();
        if !seen_ids.insert(id.to_ascii_lowercase()) {
            let mut suffix_num = 2usize;
            loop {
                let suffix = format!("-{suffix_num}");
                let max_base = 32usize.saturating_sub(suffix.len());
                let trimmed_base = truncate_utf8_bytes_with_suffix(&base_id, max_base, "");
                let candidate = format!("{trimmed_base}{suffix}");
                if seen_ids.insert(candidate.to_ascii_lowercase()) {
                    id = candidate;
                    break;
                }
                suffix_num += 1;
            }
        }
        findings.push(ReviewFinding {
            id,
            severity,
            category: redact_field(&rf.category, 48, extra_secrets).to_ascii_uppercase(),
            file: redact_field(&rf.file, 260, extra_secrets),
            line_start: rf.line_start,
            line_end: rf.line_end,
            title: redact_field(&rf.title, 260, extra_secrets),
            evidence: redact_field(&rf.evidence, REVIEW_TEXT_FIELD_MAX_BYTES, extra_secrets),
            fix_hint: redact_field(&rf.fix_hint, REVIEW_TEXT_FIELD_MAX_BYTES, extra_secrets),
            needs_human_decision: rf.needs_human_decision,
            blocks_auto_remediate_reason: rf
                .blocks_auto_remediate_reason
                .as_deref()
                .map(|r| redact_field(r, 320, extra_secrets))
                .filter(|r| !r.is_empty()),
        });
    }

    let p0_count = findings
        .iter()
        .filter(|f| f.severity == ReviewFindingSeverity::P0)
        .count() as u32;
    let p1_count = findings
        .iter()
        .filter(|f| f.severity == ReviewFindingSeverity::P1)
        .count() as u32;
    let p2_count = findings
        .iter()
        .filter(|f| f.severity == ReviewFindingSeverity::P2)
        .count() as u32;

    findings.sort_by_key(|f| {
        let gate_rank = if f.needs_human_decision
            || f.blocks_auto_remediate_reason.is_some()
            || finding_requires_dependency_or_schema_migration(f)
        {
            0u8
        } else {
            1u8
        };
        let sev_rank = match f.severity {
            ReviewFindingSeverity::P0 => 0u8,
            ReviewFindingSeverity::P1 => 1u8,
            ReviewFindingSeverity::P2 => 2u8,
        };
        (gate_rank, sev_rank)
    });
    findings.truncate(REVIEW_MAX_FINDINGS);

    if verdict == ReviewVerdict::Lgtm && (p0_count > 0 || p1_count > 0) {
        verdict = ReviewVerdict::NeedsFix;
    }

    let summary = redact_field(&raw.summary, REVIEW_SUMMARY_MAX_BYTES, extra_secrets);
    let serialized_len =
        serde_json::to_vec(&findings).map(|v| v.len()).unwrap_or(0) + summary.len();
    if serialized_len > REVIEW_REPORT_MAX_BYTES {
        return Err(format!(
            "sanitized review report exceeds {} bytes limit",
            REVIEW_REPORT_MAX_BYTES
        ));
    }

    Ok(ParsedReviewReport {
        verdict,
        summary,
        p0_count,
        p1_count,
        p2_count,
        findings,
    })
}

fn finding_requires_dependency_or_schema_migration(f: &ReviewFinding) -> bool {
    let file_low = f.file.replace('\\', "/").to_ascii_lowercase();
    let hint_low = f.fix_hint.replace('\\', "/").to_ascii_lowercase();
    let ev_low = f.evidence.replace('\\', "/").to_ascii_lowercase();
    file_low.ends_with("cargo.toml")
        || file_low.ends_with("cargo.lock")
        || file_low.contains("/migrations/")
        || file_low.starts_with("migrations/")
        || hint_low.contains("cargo.toml")
        || hint_low.contains("cargo.lock")
        || hint_low.contains("sqlx migrate")
        || hint_low.contains("migrations/")
        || hint_low.contains("drop table")
        || ev_low.contains("drop table")
}

/// Evaluates the 6 mandatory Human Escalation gates from v2.12 design Section 6.2.
pub const REVIEW_UNBOUNDED_EMERGENCY_MAX_ROUNDS: u8 = 12;
const REVIEW_UNBOUNDED_EMERGENCY_TOTAL_ROUNDS: u8 = 20;

fn normalize_review_finding_title(raw: &str) -> String {
    raw.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase()
}

fn is_severity_in_remediation_scope(
    policy: &GovernanceReviewPolicy,
    sev: ReviewFindingSeverity,
) -> bool {
    match policy.auto_remediate_mode {
        AutoRemediateMode::AllFindings => true,
        AutoRemediateMode::BlockingOnly | AutoRemediateMode::Off => {
            is_severity_blocking(policy, sev)
        }
    }
}

fn count_matching_severity_issues(
    p0: u32,
    p1: u32,
    p2: u32,
    matches: impl Fn(ReviewFindingSeverity) -> bool,
) -> u32 {
    let mut total = 0u32;
    if matches(ReviewFindingSeverity::P0) {
        total = total.saturating_add(p0);
    }
    if matches(ReviewFindingSeverity::P1) {
        total = total.saturating_add(p1);
    }
    if matches(ReviewFindingSeverity::P2) {
        total = total.saturating_add(p2);
    }
    total
}

fn find_repeated_unresolved_finding<'a>(
    prev: &[ReviewFinding],
    next: &'a [ReviewFinding],
    matches_scope: impl Fn(ReviewFindingSeverity) -> bool,
) -> Option<&'a ReviewFinding> {
    let prev_scoped: Vec<&ReviewFinding> =
        prev.iter().filter(|f| matches_scope(f.severity)).collect();
    for nf in next.iter().filter(|f| matches_scope(f.severity)) {
        let n_file = nf.file.trim().replace('\\', "/").to_ascii_lowercase();
        let n_title = normalize_review_finding_title(&nf.title);
        let n_cat = nf.category.trim().to_ascii_uppercase();
        let n_range = nf.line_start.map(|s| (s, nf.line_end.unwrap_or(s).max(s)));
        for pf in &prev_scoped {
            let p_file = pf.file.trim().replace('\\', "/").to_ascii_lowercase();
            if p_file != n_file {
                continue;
            }
            let p_title = normalize_review_finding_title(&pf.title);
            if !n_title.is_empty() && n_title == p_title {
                return Some(nf);
            }
            let p_cat = pf.category.trim().to_ascii_uppercase();
            let p_range = pf.line_start.map(|s| (s, pf.line_end.unwrap_or(s).max(s)));
            if !n_file.is_empty()
                && !n_cat.is_empty()
                && n_cat == p_cat
                && let (Some((s1, e1)), Some((s2, e2))) = (p_range, n_range)
                && s1 <= e2
                && s2 <= e1
            {
                return Some(nf);
            }
        }
    }
    None
}

fn evaluate_human_escalation_reason(
    cycle: &WorkspaceReviewCycle,
    policy: &GovernanceReviewPolicy,
    report: &ParsedReviewReport,
) -> Option<String> {
    if report.verdict == ReviewVerdict::Blocked {
        return Some("独立评审判定 verdict=BLOCKED，需人工确认决策".to_string());
    }
    let relevant_findings: Vec<&ReviewFinding> = report
        .findings
        .iter()
        .filter(|f| is_severity_in_remediation_scope(policy, f.severity))
        .collect();

    if let Some(hit) = relevant_findings
        .iter()
        .find(|f| f.needs_human_decision || f.blocks_auto_remediate_reason.is_some())
    {
        let extra = hit
            .blocks_auto_remediate_reason
            .as_deref()
            .unwrap_or("需人工拍板架构/产品契约或外部环境");
        return Some(format!("[{}] 需要人工裁决：{extra}", hit.id));
    }

    if let Some(hit) = relevant_findings
        .iter()
        .find(|f| finding_requires_dependency_or_schema_migration(f))
    {
        return Some(format!(
            "[{}] 涉及 Cargo 依赖或数据库 Schema 迁移变更，禁止无人值守自动改写",
            hit.id
        ));
    }

    if policy.auto_remediate_mode == AutoRemediateMode::Off {
        return Some(
            "当前策略 auto_remediate_mode=OFF（仅评审不自动改码），请人工处理发现项".to_string(),
        );
    }

    if report.verdict != ReviewVerdict::Lgtm && relevant_findings.is_empty() {
        return Some(
            "独立评审判定非 LGTM 但缺少当前策略可自动修复条目，需人工确认决策".to_string(),
        );
    }

    if cycle.status == WorkspaceReviewCycleStatus::Reverifying {
        let prev_blocking = count_matching_severity_issues(
            cycle.last_p0_count,
            cycle.last_p1_count,
            cycle.last_p2_count,
            |s| is_severity_blocking(policy, s),
        );
        let new_blocking = count_matching_severity_issues(
            report.p0_count,
            report.p1_count,
            report.p2_count,
            |s| is_severity_blocking(policy, s),
        );
        let prev_scoped = count_matching_severity_issues(
            cycle.last_p0_count,
            cycle.last_p1_count,
            cycle.last_p2_count,
            |s| is_severity_in_remediation_scope(policy, s),
        );
        let new_scoped = count_matching_severity_issues(
            report.p0_count,
            report.p1_count,
            report.p2_count,
            |s| is_severity_in_remediation_scope(policy, s),
        );
        if new_blocking > prev_blocking {
            return Some(format!(
                "增量复核触发恶化熔断：阻断问题数由 {prev_blocking} 增至 {new_blocking}，停止自动收口"
            ));
        }
        if new_scoped > prev_scoped {
            return Some(format!(
                "增量复核触发恶化熔断：待收口问题数由 {prev_scoped} 增至 {new_scoped}，停止自动收口"
            ));
        }
        if new_blocking >= prev_blocking
            && new_blocking > 0
            && let Some(dup) =
                find_repeated_unresolved_finding(&cycle.findings, &report.findings, |s| {
                    is_severity_blocking(policy, s)
                })
        {
            return Some(format!(
                "增量复核检测到未收敛的重复阻断问题 [{}]（{}），阻断数未下降（{prev_blocking} -> {new_blocking}），转交人工裁决",
                dup.id, dup.file
            ));
        }
        if new_scoped >= prev_scoped
            && new_scoped > 0
            && let Some(dup) =
                find_repeated_unresolved_finding(&cycle.findings, &report.findings, |s| {
                    is_severity_in_remediation_scope(policy, s)
                })
        {
            return Some(format!(
                "增量复核检测到未收敛的重复待收口问题 [{}]（{}），问题数未下降（{prev_scoped} -> {new_scoped}），转交人工裁决",
                dup.id, dup.file
            ));
        }
    }

    if cycle.max_remediate_rounds > 0 && cycle.remediate_round >= cycle.max_remediate_rounds {
        return Some(format!(
            "已达自动评审收口轮次上限 ({}/{})，仍有未清零问题需人工处理",
            cycle.remediate_round, cycle.max_remediate_rounds
        ));
    }

    if cycle.max_total_auto_rounds > 0
        && cycle.total_auto_rounds_used >= cycle.max_total_auto_rounds
    {
        return Some(format!(
            "已达联合自动续轮硬上限 ({}/{})，停止自动收口",
            cycle.total_auto_rounds_used, cycle.max_total_auto_rounds
        ));
    }

    if cycle.max_remediate_rounds == 0
        && cycle.remediate_round >= REVIEW_UNBOUNDED_EMERGENCY_MAX_ROUNDS
    {
        return Some(format!(
            "自动评审收口已连续执行 {REVIEW_UNBOUNDED_EMERGENCY_MAX_ROUNDS} 轮仍未收敛，触发极端防失控保护，转交人工裁决"
        ));
    }

    if cycle.max_total_auto_rounds == 0
        && cycle.total_auto_rounds_used >= REVIEW_UNBOUNDED_EMERGENCY_TOTAL_ROUNDS
    {
        return Some(format!(
            "联合自动续轮已连续执行 {REVIEW_UNBOUNDED_EMERGENCY_TOTAL_ROUNDS} 轮仍未收敛，触发极端防失控保护，转交人工裁决"
        ));
    }

    if policy.review_cycle_soft_timeout_secs > 0
        && cycle.remediate_round >= 1
        && let Ok(created_dt) = chrono::DateTime::parse_from_rfc3339(cycle.created_at.trim())
    {
        let elapsed_secs = chrono::Utc::now()
            .signed_duration_since(created_dt.with_timezone(&chrono::Utc))
            .num_seconds();
        if elapsed_secs >= policy.review_cycle_soft_timeout_secs as i64 {
            return Some(format!(
                "单评审周期耗时已达 {}s（超过软超时 {}s），暂停后续自动收口并转交人工裁决",
                elapsed_secs, policy.review_cycle_soft_timeout_secs
            ));
        }
    }

    None
}

async fn check_node_schedulable(
    repo: &TaskFlowRepo,
    transport: &AgentTransport,
    ws: &Workspace,
) -> Option<taskflow_proto::WorkerNodeView> {
    let node_id = ws.assigned_node_id.as_deref()?;
    if repo
        .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
        .await
        .ok()
        .flatten()
        .is_some()
    {
        return None;
    }
    let node = repo.get_node(node_id).await.ok()?;
    if node.node.admin_status != NodeAdminStatus::Online
        || node.node.health_status != NodeHealthStatus::Healthy
        || !transport.is_node_schedulable_transport(&node.node).await
        || is_sim_endpoint(&node.node.endpoint)
    {
        return None;
    }
    Some(node)
}

async fn is_assigned_node_transiently_reconnecting(repo: &TaskFlowRepo, ws: &Workspace) -> bool {
    let Some(node_id) = ws.assigned_node_id.as_deref() else {
        return false;
    };
    let Ok(node) = repo.get_node(node_id).await else {
        return false;
    };
    if is_sim_endpoint(&node.node.endpoint)
        || node.node.health_status == NodeHealthStatus::Unreachable
        || node.node.admin_status == NodeAdminStatus::Offline
    {
        return false;
    }
    if node.node.admin_status == NodeAdminStatus::Online {
        return true;
    }
    node.node.admin_status == NodeAdminStatus::Draining
        && repo
            .get_active_blocking_upgrade_job(UpdateRole::Agent, node_id)
            .await
            .ok()
            .flatten()
            .is_some()
}

fn reconnect_defer_tracker() -> &'static StdMutex<HashMap<String, DateTime<Utc>>> {
    static TRACKER: OnceLock<StdMutex<HashMap<String, DateTime<Utc>>>> = OnceLock::new();
    TRACKER.get_or_init(|| StdMutex::new(HashMap::new()))
}

pub fn should_defer_for_reconnecting_node(
    cycle_age_secs: i64,
    defer_elapsed_secs: u64,
    node_reconnecting: bool,
) -> bool {
    node_reconnecting
        && cycle_age_secs < REVIEW_MAX_HARD_TIMEOUT_SECS
        && defer_elapsed_secs < REVIEW_RECONNECT_DEFER_GRACE_SECS as u64
}

fn clear_reconnect_defer_tracking(cycle_id: &str) {
    if let Ok(mut map) = reconnect_defer_tracker().lock() {
        map.remove(cycle_id);
    }
}

fn within_reconnect_defer_grace(
    cycle_id: &str,
    cycle_age_secs: i64,
    node_reconnecting: bool,
) -> bool {
    if !node_reconnecting {
        clear_reconnect_defer_tracking(cycle_id);
        return false;
    }
    let now = Utc::now();
    let elapsed_secs = if let Ok(mut map) = reconnect_defer_tracker().lock() {
        if map.len() > 2048 && !map.contains_key(cycle_id) {
            let cutoff = REVIEW_RECONNECT_DEFER_GRACE_SECS * 4;
            map.retain(|_, first| (now - *first).num_seconds() < cutoff);
        }
        let first = map.entry(cycle_id.to_string()).or_insert(now);
        u64::try_from((now - *first).num_seconds().max(0)).unwrap_or(0)
    } else {
        0
    };
    should_defer_for_reconnecting_node(cycle_age_secs, elapsed_secs, node_reconnecting)
}

#[doc(hidden)]
pub fn backdate_reconnect_defer_for_test(cycle_id: &str, elapsed_secs: i64) {
    if let Ok(mut map) = reconnect_defer_tracker().lock() {
        let backdated = Utc::now() - chrono::Duration::seconds(elapsed_secs.max(0));
        map.insert(cycle_id.to_string(), backdated);
    }
}

async fn collect_live_snapshots_with_drop(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ws: &Workspace,
    node: &taskflow_proto::WorkerNodeView,
    base_commits: &BTreeMap<String, String>,
) -> Option<Vec<WritableRepoSnapshot>> {
    let git_handle = git_handle?;
    let query = build_git_status_query_for_review(ws, base_commits);
    let live = fetch_live_workspace_git_status(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        ws,
        node,
        &query,
        Duration::from_secs(REVIEW_GIT_STATUS_TIMEOUT_SECS),
    )
    .await
    .ok()?;
    Some(collect_writable_repo_snapshots(ws, &live))
}

pub(crate) fn fallback_snapshots_from_ws(ws: &Workspace) -> Vec<WritableRepoSnapshot> {
    let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled) else {
        return vec![WritableRepoSnapshot {
            repo_id: "workspace".to_string(),
            head_sha: ws
                .node_synced_commit_sha
                .clone()
                .or_else(|| ws.head_commit_sha.clone()),
            dirty_fingerprint: None,
            diff_stat_summary: None,
            diff_patch_preview: None,
            dirty_paths: Vec::new(),
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
        }];
    };
    if pds.is_multi_repo() {
        let mut out = Vec::new();
        for r in pds.effective_repos() {
            if !r.enabled || r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                continue;
            }
            let st = ws
                .data_repos_state
                .iter()
                .find(|s| s.repo_id.eq_ignore_ascii_case(&r.repo_id));
            out.push(WritableRepoSnapshot {
                repo_id: normalize_repo_id(&r.repo_id),
                head_sha: st.and_then(|s| s.head_sha.clone()),
                dirty_fingerprint: None,
                diff_stat_summary: None,
                diff_patch_preview: None,
                dirty_paths: Vec::new(),
                dirty_count: st.map(|s| s.dirty_count).unwrap_or(0),
                cargo_manifest_version_bump_only: None,
                per_file_prod_lines: Default::default(),
            });
        }
        return out;
    }
    if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
        return Vec::new();
    }
    vec![WritableRepoSnapshot {
        repo_id: "default".to_string(),
        head_sha: ws.data_repo_head_sha.clone(),
        dirty_fingerprint: None,
        diff_stat_summary: None,
        diff_patch_preview: None,
        dirty_paths: Vec::new(),
        dirty_count: ws.data_repo_dirty_count,
        cargo_manifest_version_bump_only: None,
        per_file_prod_lines: Default::default(),
    }]
}

async fn purge_review_subsession_best_effort(
    transport: &AgentTransport,
    ws: &Workspace,
    session_key: &str,
) {
    let Some(ref node_id) = ws.assigned_node_id else {
        return;
    };
    if !is_review_subsession_key(session_key) {
        return;
    }
    let cmd = WorkspaceInputCommand {
        expected_epoch: ws.current_epoch,
        idempotency_key: format!(
            "purge-review-{}-{}",
            ws.workspace_id,
            Uuid::new_v4().simple()
        ),
        payload: WorkspaceInputPayload::CloseSession {
            session_key: session_key.to_string(),
            purge: true,
            reclaim_record: None,
        },
    };
    let path = format!("/agent/v1/workspaces/{}/input", ws.workspace_id);
    if let Err(err) = transport
        .post_json(node_id, &path, &cmd, Some(Duration::from_secs(20)))
        .await
    {
        tracing::warn!(
            workspace_id = %ws.workspace_id,
            session_key = %session_key,
            error = %err,
            "best-effort purge of review subsession failed"
        );
    }
}

async fn interrupt_agent_item_best_effort(
    transport: &AgentTransport,
    ws: &Workspace,
    item_id: &str,
) {
    let Some(ref node_id) = ws.assigned_node_id else {
        return;
    };
    let cmd = WorkspaceInputCommand {
        expected_epoch: ws.current_epoch,
        idempotency_key: format!("int-review-{}-{}", item_id, Uuid::new_v4().simple()),
        payload: WorkspaceInputPayload::Interrupt {
            item_id: Some(item_id.to_string()),
        },
    };
    let path = format!("/agent/v1/workspaces/{}/input", ws.workspace_id);
    let _ = transport
        .post_json(node_id, &path, &cmd, Some(Duration::from_secs(10)))
        .await;
}

async fn ensure_cycle_review_work_task(
    repo: &TaskFlowRepo,
    workspace_id: &str,
    cycle_id: &str,
) -> TaskFlowResult<WorkTask> {
    if let Ok(tasks) = repo.list_work_tasks(workspace_id).await {
        if let Some(found) = tasks.into_iter().find(|t| {
            t.task_params
                .get("system_review_cycle_id")
                .and_then(Value::as_str)
                == Some(cycle_id)
        }) {
            return Ok(found);
        }
    }
    let short = cycle_id.chars().take(12).collect::<String>();
    repo.create_work_task(
        workspace_id,
        CreateWorkTaskRequest {
            task_id: None,
            seq_order: Some(900_000),
            name: format!("[自动评审] {short}"),
            goal_description: "独立只读对抗评审（由 WorkspaceReviewCycle 自动托管）".to_string(),
            priority: TaskPriority::P1,
            task_params: serde_json::json!({
                "system_review": true,
                "system_review_cycle_id": cycle_id,
            }),
        },
    )
    .await
}

fn short_cycle_prefix(cycle_id: &str) -> String {
    let cleaned: String = cycle_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(16)
        .collect();
    if cleaned.is_empty() {
        "cycle".to_string()
    } else {
        cleaned
    }
}

fn resolve_review_profile_model_and_thought(
    policy: &GovernanceReviewPolicy,
    ws: &Workspace,
    src_cfg: Option<&AcpDriverConfig>,
    fallback_profile: String,
    trigger_tier: ReviewTriggerTier,
    is_reverify: bool,
) -> (String, Option<String>, Option<String>) {
    let ws_default_profile = ws
        .default_acp_profile
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let src_profile = src_cfg
        .map(|c| c.agent_profile.trim().to_string())
        .filter(|s| !s.is_empty());
    let policy_profile = policy
        .review_agent_profile
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let agent_profile = policy_profile
        .or_else(|| src_profile.clone())
        .unwrap_or(fallback_profile);
    let inherit_from_src = src_profile
        .as_deref()
        .is_some_and(|sp| sp.eq_ignore_ascii_case(&agent_profile));
    let inherit_from_ws = ws_default_profile
        .as_deref()
        .map(|wp| wp.eq_ignore_ascii_case(&agent_profile))
        .unwrap_or_else(|| inherit_from_src || src_profile.is_none());

    let (model, thought_level) = if is_reverify && policy.review_reverify_model.is_some() {
        (
            policy.review_reverify_model.clone(),
            policy.review_reverify_thought_level.clone(),
        )
    } else if !is_reverify
        && trigger_tier == ReviewTriggerTier::Tier1
        && policy.review_tier1_model.is_some()
    {
        (
            policy.review_tier1_model.clone(),
            policy.review_tier1_thought_level.clone(),
        )
    } else {
        let model = policy
            .review_model
            .clone()
            .or_else(|| {
                if inherit_from_src {
                    src_cfg.and_then(|c| c.model.clone())
                } else {
                    None
                }
            })
            .or_else(|| {
                if inherit_from_ws {
                    ws.default_acp_model.clone()
                } else {
                    None
                }
            });
        let stage_thought = if is_reverify {
            policy.review_reverify_thought_level.clone()
        } else if trigger_tier == ReviewTriggerTier::Tier1 {
            policy.review_tier1_thought_level.clone()
        } else {
            None
        };
        let thought_level = stage_thought
            .or_else(|| policy.review_thought_level.clone())
            .or_else(|| {
                if policy.review_model.is_none() && inherit_from_src {
                    src_cfg.and_then(|c| c.thought_level.clone())
                } else {
                    None
                }
            })
            .or_else(|| {
                if policy.review_model.is_none() && inherit_from_ws {
                    ws.default_acp_thought_level.clone()
                } else {
                    None
                }
            });
        (model, thought_level)
    };
    (agent_profile, model, thought_level)
}

#[allow(clippy::too_many_arguments)]
async fn prepare_review_item_for_dispatch(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    dispatch_locks: &WorkspaceDispatchLocks,
    workspace_id: &str,
    cycle_id: &str,
    allowed_from: &[WorkspaceReviewCycleStatus],
    target_cycle_status: WorkspaceReviewCycleStatus,
    round: u8,
    build_prompt: impl FnOnce(&WorkspaceReviewCycle) -> String,
    review_session_key: &str,
    dirty_fp: Option<String>,
    target_commits: BTreeMap<String, String>,
    pending_note: Option<ReviewSupplementalNote>,
    is_format_repair: bool,
) -> TaskFlowResult<(String, Box<Workspace>)> {
    let _dispatch_guard =
        acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let ws = lease.get_workspace(workspace_id).await?;
    if matches!(
        ws.status,
        WorkspaceStatus::Paused
            | WorkspaceStatus::Blocked
            | WorkspaceStatus::Migrating
            | WorkspaceStatus::Unbound
    ) || ws.assigned_node_id.is_none()
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{workspace_id}' status '{}' (node={:?}) cannot dispatch review item",
            ws.status.as_str(),
            ws.assigned_node_id
        )));
    }
    let mut cycle = lease.get_review_cycle(workspace_id, cycle_id).await?;
    if !allowed_from.is_empty() && !allowed_from.contains(&cycle.status) {
        return Err(TaskFlowError::Conflict(format!(
            "review cycle '{cycle_id}' status '{}' cannot dispatch review item",
            cycle.status.as_str()
        )));
    }
    if let Some(blocking_it) = lease
        .list_workspace_items(workspace_id)
        .await?
        .into_iter()
        .find(|it| it.is_blocking_serial_dispatch())
    {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{workspace_id}' has active running/awaiting_input item '{}' ({}, status={}); cannot dispatch review item",
            blocking_it.item_id,
            blocking_it.name,
            blocking_it.status.as_str()
        )));
    }
    if let Some(ref rem_id) = cycle.current_remediate_item_id
        && let Ok(rem_it) = lease.get_task_item(rem_id).await
        && is_rem_item_in_flight_status(rem_it.status)
    {
        return Err(TaskFlowError::Conflict(format!(
            "remediation item '{rem_id}' is still in flight ({}); cannot start reverify",
            rem_it.status.as_str()
        )));
    }
    let is_retry_from_awaiting = allowed_from.contains(&WorkspaceReviewCycleStatus::AwaitingHuman);
    if is_retry_from_awaiting {
        if let Some(other) = lease.get_blocking_review_cycle(workspace_id).await?
            && other.cycle_id != cycle_id
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' already has blocking review cycle '{}'",
                other.cycle_id
            )));
        }
        if cycle.source_kind == WorkspaceReviewSourceKind::ConsoleMultiturn
            && let Ok(src_item) = lease.get_task_item(&cycle.source_item_id).await
            && src_item.is_multiturn_acp()
            && src_item.status != TaskItemStatus::SessionIdle
        {
            return Err(TaskFlowError::Conflict(format!(
                "console multiturn source item '{}' is {}, expected SessionIdle",
                src_item.item_id,
                src_item.status.as_str()
            )));
        }
    }
    if let Some(note_rec) = pending_note {
        let should_persist = cycle
            .supplemental_notes
            .last()
            .is_none_or(|n| n.content.trim() != note_rec.content.trim());
        if should_persist {
            cycle = lease
                .append_review_cycle_supplemental_note(workspace_id, cycle_id, note_rec)
                .await?;
        }
    }
    if is_retry_from_awaiting && let Some(ref prev_rev_id) = cycle.current_review_item_id {
        skip_system_review_item_if_needed(
            &lease,
            prev_rev_id,
            "auto-skipped previous review item before manual retry",
        )
        .await;
    }
    let policy = resolve_effective_review_policy(&lease, &ws).await?;
    let src_cfg = lease
        .get_task_item(&cycle.source_item_id)
        .await
        .ok()
        .and_then(|it| it.acp_driver_config());
    let fallback_profile = if policy
        .review_agent_profile
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        || src_cfg
            .as_ref()
            .is_some_and(|c| !c.agent_profile.trim().is_empty())
    {
        String::new()
    } else {
        crate::control_http::resolve_effective_acp_profile(
            &lease,
            None,
            Some(&ws),
            ws.assigned_node_id.as_deref(),
        )
        .await
    };
    let is_reverify_stage = target_cycle_status == WorkspaceReviewCycleStatus::Reverifying;
    let (agent_profile, model, thought_level) = resolve_review_profile_model_and_thought(
        &policy,
        &ws,
        src_cfg.as_ref(),
        fallback_profile,
        cycle.trigger_tier,
        is_reverify_stage,
    );

    let mut final_prompt = build_prompt(&cycle);
    let missing_notes: Vec<ReviewSupplementalNote> = cycle
        .supplemental_notes
        .iter()
        .filter(|n| !final_prompt.contains(&n.note_id))
        .cloned()
        .collect();
    if !missing_notes.is_empty() {
        let secrets = load_workspace_redaction_secrets(&lease, workspace_id).await;
        append_supplemental_notes_section(&mut final_prompt, &missing_notes, &secrets);
    }
    let review_attachments = collect_supplemental_note_attachments(&cycle.supplemental_notes);

    let drv_cfg = AcpDriverConfig {
        agent_profile,
        session_key: Some(review_session_key.to_string()),
        session_mode: SessionMode::SingleTurn,
        permission_mode: AcpPermissionMode::ReadOnly,
        prompt: final_prompt.clone(),
        extra_args: Vec::new(),
        model,
        thought_level,
        agent_name: Some("AutoReviewer".to_string()),
        attachments: review_attachments,
        system_context: None,
        turn_id: None,
        guard_auto_fix: None,
        review_auto_fix: None,
        review_format_repair: is_format_repair,
    };
    let task = ensure_cycle_review_work_task(&lease, workspace_id, cycle_id).await?;
    let item = lease
        .create_task_item(
            workspace_id,
            &task.task_id,
            CreateTaskItemRequest {
                item_id: None,
                step_index: None,
                depends_on: Vec::new(),
                name: if is_format_repair {
                    format!("评审结论格式修复 r{}", round.max(1))
                } else {
                    format!("独立只读评审 r{}", round.max(1))
                },
                exec_type: "ACP_REVIEW".to_string(),
                driver_mode: ExecutionDriverMode::AcpAgent,
                driver_config: serde_json::to_value(&drv_cfg).ok(),
                exec_command: String::new(),
                quiesce_hook_cmd: None,
                env_overrides: BTreeMap::new(),
                resumable: false,
                cross_platform: true,
            },
        )
        .await?;
    if let Err(err) = lease.enable_task_item_auto_dispatch(&item.item_id).await {
        let _ = lease
            .apply_task_item_action(
                &item.item_id,
                TaskItemAction::Skip,
                Some("rollback orphan review item after auto-dispatch enable failure"),
            )
            .await;
        return Err(err);
    }
    if let Err(err) = lease
        .transition_review_cycle_status_checked(
            workspace_id,
            cycle_id,
            allowed_from,
            review_cycles_repo_patch(
                Some(target_cycle_status),
                Some(Some(item.item_id.clone())),
                Some(Some(review_session_key.to_string())),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Some(None),
                None,
                Some(dirty_fp),
                if target_commits.is_empty() {
                    None
                } else {
                    Some(target_commits)
                },
                Some(false),
            ),
        )
        .await
    {
        let _ = lease
            .apply_task_item_action(
                &item.item_id,
                TaskItemAction::Skip,
                Some("rollback orphan review item after review cycle transition failure"),
            )
            .await;
        return Err(err);
    }
    Ok((item.item_id, Box::new(ws)))
}

#[allow(clippy::too_many_arguments)]
async fn create_and_dispatch_review_item(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    cycle_id: &str,
    allowed_from: &[WorkspaceReviewCycleStatus],
    target_cycle_status: WorkspaceReviewCycleStatus,
    round: u8,
    build_prompt: impl FnOnce(&WorkspaceReviewCycle) -> String,
    snapshots: &[WritableRepoSnapshot],
    pending_note: Option<ReviewSupplementalNote>,
    is_format_repair: bool,
) -> TaskFlowResult<bool> {
    let review_session_key = format!("review-{}", short_cycle_prefix(cycle_id));
    let dirty_fp = combine_dirty_fingerprint(snapshots);
    let target_commits = target_commits_from_snapshots(snapshots);

    let (review_item_id, ws_clone) = Box::pin(prepare_review_item_for_dispatch(
        repo_handle,
        dispatch_locks,
        workspace_id,
        cycle_id,
        allowed_from,
        target_cycle_status,
        round,
        build_prompt,
        &review_session_key,
        dirty_fp,
        target_commits,
        pending_note,
        is_format_repair,
    ))
    .await?;

    match Box::pin(dispatch_next_runnable_item_inner(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        workspace_id,
        Some(&review_item_id),
        true,
    ))
    .await
    {
        Ok(crate::state_ledger::DispatchAttempt::Dispatched) => Ok(true),
        Ok(other) => {
            tracing::warn!(
                workspace_id = %workspace_id,
                cycle_id = %cycle_id,
                review_item_id = %review_item_id,
                ?other,
                "review item was not immediately dispatched"
            );
            purge_review_subsession_best_effort(transport, &ws_clone, &review_session_key).await;
            let _ = mark_item_skipped_and_escalate(
                repo_handle,
                dispatch_locks,
                workspace_id,
                cycle_id,
                &review_item_id,
                &format!("无法立即派发独立评审子会话 ({other:?})，请人工确认后重试或释放队列"),
            )
            .await;
            Ok(false)
        }
        Err(err) => {
            tracing::warn!(
                workspace_id = %workspace_id,
                cycle_id = %cycle_id,
                review_item_id = %review_item_id,
                error = %err,
                "failed dispatching independent review item"
            );
            purge_review_subsession_best_effort(transport, &ws_clone, &review_session_key).await;
            let _ = mark_item_skipped_and_escalate(
                repo_handle,
                dispatch_locks,
                workspace_id,
                cycle_id,
                &review_item_id,
                &format!("派发独立评审子会话失败：{err}"),
            )
            .await;
            Ok(false)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn review_cycles_repo_patch(
    next_status: Option<WorkspaceReviewCycleStatus>,
    current_review_item_id: Option<Option<String>>,
    current_review_session_key: Option<Option<String>>,
    current_remediate_item_id: Option<Option<String>>,
    remediate_round: Option<u8>,
    total_auto_rounds_used: Option<u8>,
    last_verdict: Option<Option<ReviewVerdict>>,
    last_p0_count: Option<u32>,
    last_p1_count: Option<u32>,
    last_p2_count: Option<u32>,
    findings: Option<Vec<ReviewFinding>>,
    escalation_reason: Option<Option<String>>,
    last_summary: Option<Option<String>>,
    dirty_fingerprint_before: Option<Option<String>>,
    review_target_commits: Option<BTreeMap<String, String>>,
    barrier_released: Option<bool>,
) -> taskflow_storage::ReviewCycleTransitionPatch {
    taskflow_storage::ReviewCycleTransitionPatch {
        next_status,
        current_review_item_id,
        current_review_session_key,
        current_remediate_item_id,
        remediate_round,
        total_auto_rounds_used,
        last_verdict,
        last_p0_count,
        last_p1_count,
        last_p2_count,
        findings,
        escalation_reason,
        last_summary,
        dirty_fingerprint_before,
        review_target_commits,
        barrier_released,
        supersede_prior_finding_decisions: false,
    }
}

async fn skip_system_review_item_if_needed(repo: &TaskFlowRepo, item_id: &str, reason: &str) {
    if let Ok(fresh_it) = repo.get_task_item(item_id).await
        && !fresh_it.is_multiturn_acp()
        && matches!(
            fresh_it.exec_type.as_str(),
            "ACP_REVIEW" | "ACP_REVIEW_REMEDIATE"
        )
        && matches!(
            fresh_it.status,
            TaskItemStatus::Pending
                | TaskItemStatus::Ready
                | TaskItemStatus::Running
                | TaskItemStatus::AwaitingInput
                | TaskItemStatus::SessionIdle
                | TaskItemStatus::Paused
                | TaskItemStatus::Failed
        )
    {
        let _ = repo
            .apply_task_item_action(item_id, TaskItemAction::Skip, Some(reason))
            .await;
    }
}

async fn mark_item_skipped_and_escalate(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    dispatch_locks: &WorkspaceDispatchLocks,
    workspace_id: &str,
    cycle_id: &str,
    item_id: &str,
    reason: &str,
) -> TaskFlowResult<()> {
    let _dispatch_guard =
        acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    if let Ok(it) = lease.get_task_item(item_id).await
        && matches!(
            it.status,
            TaskItemStatus::Pending
                | TaskItemStatus::Ready
                | TaskItemStatus::Running
                | TaskItemStatus::AwaitingInput
                | TaskItemStatus::Paused
                | TaskItemStatus::Failed
        )
    {
        let _ = lease
            .apply_task_item_action(item_id, TaskItemAction::Skip, Some(reason))
            .await;
    }
    let cycle = lease.get_review_cycle(workspace_id, cycle_id).await?;
    if !cycle.status.is_terminal() {
        let _ = lease
            .mark_review_cycle_awaiting_human(
                workspace_id,
                cycle_id,
                reason,
                cycle.last_verdict,
                cycle.last_p0_count,
                cycle.last_p1_count,
                cycle.last_p2_count,
                cycle.findings,
            )
            .await;
    }
    Ok(())
}

async fn load_source_scope_summary(
    repo: &TaskFlowRepo,
    cycle_or_item: (&TaskItem, Option<&str>),
) -> String {
    let (item, draft_id_opt) = cycle_or_item;
    let mut parts = Vec::new();
    let mut has_draft_context = false;
    if let Some(draft_id) = draft_id_opt
        && let Ok(draft) = repo.get_draft(draft_id).await
    {
        if let Some(ref title) = draft.title {
            parts.push(format!("关联草案 {}：{title}", draft.draft_id));
        }
        if let Some(ref summary) = draft.organized_summary
            && !summary.trim().is_empty()
        {
            has_draft_context = true;
            parts.push(format!("草案组织摘要：\n{}", summary.trim()));
        } else if !draft.raw_content.trim().is_empty() {
            has_draft_context = true;
            parts.push(format!("草案内容节选：\n{}", draft.raw_content.trim()));
        }
    }
    if !item.exec_command.trim().is_empty() {
        parts.push(format!("来源执行指令：\n{}", item.exec_command.trim()));
    } else if !has_draft_context && let Some(cfg) = item.acp_driver_config() {
        let p = cfg.prompt.trim();
        if !p.is_empty() {
            let truncated = if p.len() > 1200 {
                let mut end = 1200;
                while !p.is_char_boundary(end) {
                    end -= 1;
                }
                format!("{}…", &p[..end])
            } else {
                p.to_string()
            };
            parts.push(format!("来源执行指令：\n{truncated}"));
        }
    }
    if let Some(ref h) = item.turn_harvest
        && !h.summary.trim().is_empty()
    {
        parts.push(format!("TurnHarvest 摘要：\n{}", h.summary.trim()));
    }
    parts.join("\n\n")
}

enum RemediatePlan {
    Console {
        ws: Box<Workspace>,
        source_task: Box<WorkTask>,
        source_item: Box<TaskItem>,
        snapshot: Box<taskflow_storage::SessionIdleAutofixPrepareSnapshot>,
        prompt: String,
        attachments: Vec<TurnAttachmentRef>,
        session_key: String,
        meta: ReviewAutoFixMeta,
        prev_remediate_round: u8,
        prev_total_auto_rounds: u8,
        prev_remediate_item_id: Option<String>,
    },
    WorkTask {
        followup_item_id: String,
    },
}

struct ConsoleRemediatePlanArgs {
    ws: Box<Workspace>,
    source_task: Box<WorkTask>,
    source_item: Box<TaskItem>,
    snapshot: Box<taskflow_storage::SessionIdleAutofixPrepareSnapshot>,
    prompt: String,
    attachments: Vec<TurnAttachmentRef>,
    session_key: String,
    meta: ReviewAutoFixMeta,
    prev_remediate_round: u8,
    prev_total_auto_rounds: u8,
    prev_remediate_item_id: Option<String>,
}

#[allow(clippy::too_many_arguments)]
async fn prepare_review_remediation_plan(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    dispatch_locks: &WorkspaceDispatchLocks,
    workspace_id: &str,
    cycle_id: &str,
    allowed_from: &[WorkspaceReviewCycleStatus],
    scope: AutoRemediateMode,
    user_note: Option<&str>,
) -> TaskFlowResult<RemediatePlan> {
    let plan = {
        let _dispatch_guard =
            acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
        let lease = repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(workspace_id).await?;
        if matches!(
            ws.status,
            WorkspaceStatus::Paused
                | WorkspaceStatus::Blocked
                | WorkspaceStatus::Migrating
                | WorkspaceStatus::Unbound
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' status '{}' cannot dispatch review remediation",
                ws.status.as_str()
            )));
        }
        if let Some(blocking_it) = lease
            .list_workspace_items(workspace_id)
            .await?
            .into_iter()
            .find(|it| it.is_blocking_serial_dispatch())
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' has active running/awaiting_input item '{}' ({}, status={}); retry when idle",
                blocking_it.item_id,
                blocking_it.name,
                blocking_it.status.as_str()
            )));
        }
        let cycle = lease.get_review_cycle(workspace_id, cycle_id).await?;
        let prev_remediate_round = cycle.remediate_round;
        let prev_total_auto_rounds = cycle.total_auto_rounds_used;
        let prev_remediate_item_id = cycle.current_remediate_item_id.clone();
        let policy = resolve_effective_review_policy(&lease, &ws).await?;
        let next_round = cycle.remediate_round.saturating_add(1);
        let next_total = cycle.total_auto_rounds_used.saturating_add(1);
        let secrets = load_workspace_redaction_secrets(&lease, workspace_id).await;
        let mut updated_preview = cycle.clone();
        updated_preview.remediate_round = next_round;
        let prompt =
            build_review_remediation_prompt(&updated_preview, &policy, scope, user_note, &secrets);
        let blocking_ids: Vec<String> = select_findings_for_remediation(&cycle, &policy, scope)
            .to_remediate
            .into_iter()
            .map(|(f, _)| f.id.clone())
            .collect();
        let rem_attachments = collect_supplemental_note_attachments(&cycle.supplemental_notes);
        if blocking_ids.is_empty()
            && cycle.supplemental_notes.is_empty()
            && user_note.map(str::trim).unwrap_or("").is_empty()
        {
            return Err(TaskFlowError::InvalidRequest(
                "review cycle has no matching findings for the requested remediation scope and no user_note"
                    .into(),
            ));
        }
        let src_item = lease.get_task_item(&cycle.source_item_id).await?;
        let source_turn_count = src_item
            .structured_outcome
            .as_ref()
            .and_then(|v| v.get("turn_count"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok());
        let meta = ReviewAutoFixMeta {
            cycle_id: cycle_id.to_string(),
            round: next_round,
            max_rounds: if cycle.max_remediate_rounds == 0 {
                0
            } else {
                cycle.max_remediate_rounds.max(next_round)
            },
            blocking_finding_ids: blocking_ids,
            p0_count: cycle.last_p0_count,
            p1_count: cycle.last_p1_count,
            p2_count: cycle.last_p2_count,
            source_turn_count,
        };

        if cycle.source_kind == WorkspaceReviewSourceKind::ConsoleMultiturn {
            if !src_item.is_multiturn_acp() || src_item.status != TaskItemStatus::SessionIdle {
                return Err(TaskFlowError::Conflict(format!(
                    "console multiturn source item '{}' is {} (multiturn={}), expected SessionIdle",
                    src_item.item_id,
                    src_item.status.as_str(),
                    src_item.is_multiturn_acp()
                )));
            }
            let source_task = lease.get_work_task(&src_item.task_id).await?;
            let snap = lease
                .prepare_session_idle_item_for_review_remediation(
                    workspace_id,
                    &src_item.item_id,
                    ws.current_epoch,
                    ws.context_revision,
                    ws.runtime_seq,
                    meta.clone(),
                    &prompt,
                )
                .await?
                .ok_or_else(|| {
                    TaskFlowError::Conflict(
                        "source SessionIdle item state changed concurrently before review remediation"
                            .into(),
                    )
                })?;
            if let Err(err) = lease
                .transition_review_cycle_status_checked(
                    workspace_id,
                    cycle_id,
                    allowed_from,
                    review_cycles_repo_patch(
                        Some(WorkspaceReviewCycleStatus::Remediating),
                        None,
                        None,
                        Some(Some(src_item.item_id.clone())),
                        Some(next_round),
                        Some(next_total),
                        None,
                        None,
                        None,
                        None,
                        None,
                        Some(None),
                        None,
                        None,
                        None,
                        Some(false),
                    ),
                )
                .await
            {
                let _ = lease
                    .revert_review_remediation_item_to_session_idle(
                        workspace_id,
                        &src_item.item_id,
                        &snap,
                    )
                    .await;
                return Err(err);
            }
            let prepared_item = match lease.get_task_item(&src_item.item_id).await {
                Ok(it) => it,
                Err(err) => {
                    let _ = lease
                        .revert_review_remediation_item_to_session_idle(
                            workspace_id,
                            &src_item.item_id,
                            &snap,
                        )
                        .await;
                    let _ = lease
                        .transition_review_cycle_status_checked(
                            workspace_id,
                            cycle_id,
                            &[WorkspaceReviewCycleStatus::Remediating],
                            review_cycles_repo_patch(
                                Some(WorkspaceReviewCycleStatus::AwaitingHuman),
                                None,
                                None,
                                Some(prev_remediate_item_id.clone()),
                                Some(prev_remediate_round),
                                Some(prev_total_auto_rounds),
                                Some(cycle.last_verdict),
                                Some(cycle.last_p0_count),
                                Some(cycle.last_p1_count),
                                Some(cycle.last_p2_count),
                                Some(cycle.findings.clone()),
                                Some(Some(format!("准备自动收口源任务项失败：{err}"))),
                                None,
                                None,
                                None,
                                Some(false),
                            ),
                        )
                        .await;
                    return Err(err);
                }
            };
            let sk = src_item
                .acp_driver_config()
                .and_then(|c| c.session_key)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| cycle.source_session_key.clone());
            RemediatePlan::Console {
                ws: Box::new(ws),
                source_task: Box::new(source_task),
                source_item: Box::new(prepared_item),
                snapshot: Box::new(snap),
                prompt,
                attachments: rem_attachments,
                session_key: sk,
                meta,
                prev_remediate_round,
                prev_total_auto_rounds,
                prev_remediate_item_id,
            }
        } else {
            let mut drv = src_item.acp_driver_config().unwrap_or_default();
            drv.session_mode = SessionMode::SingleTurn;
            if drv
                .session_key
                .as_deref()
                .is_some_and(is_review_subsession_key)
            {
                drv.session_key = None;
            }
            drv.permission_mode = match drv.permission_mode {
                AcpPermissionMode::ApproveWrites => AcpPermissionMode::ApproveWrites,
                AcpPermissionMode::AutoInWorkspace
                | AcpPermissionMode::ApproveAll
                | AcpPermissionMode::ReadOnly => AcpPermissionMode::AutoInWorkspace,
            };
            drv.prompt = prompt.clone();
            drv.attachments = rem_attachments;
            drv.system_context = None;
            drv.turn_id = None;
            drv.guard_auto_fix = None;
            drv.review_auto_fix = Some(meta);

            let followup_item = lease
                .create_task_item(
                    workspace_id,
                    &cycle.source_task_id,
                    CreateTaskItemRequest {
                        item_id: None,
                        step_index: None,
                        depends_on: Vec::new(),
                        name: format!("评审自动收口 r{next_round}"),
                        exec_type: "ACP_REVIEW_REMEDIATE".to_string(),
                        driver_mode: ExecutionDriverMode::AcpAgent,
                        driver_config: serde_json::to_value(&drv).ok(),
                        exec_command: String::new(),
                        quiesce_hook_cmd: None,
                        env_overrides: BTreeMap::new(),
                        resumable: true,
                        cross_platform: src_item.cross_platform,
                    },
                )
                .await?;
            if let Err(err) = lease
                .enable_task_item_auto_dispatch(&followup_item.item_id)
                .await
            {
                let _ = lease
                    .apply_task_item_action(
                        &followup_item.item_id,
                        TaskItemAction::Skip,
                        Some("rollback orphan remediation item after auto-dispatch failure"),
                    )
                    .await;
                return Err(err);
            }
            if let Err(err) = lease
                .transition_review_cycle_status_checked(
                    workspace_id,
                    cycle_id,
                    allowed_from,
                    review_cycles_repo_patch(
                        Some(WorkspaceReviewCycleStatus::Remediating),
                        None,
                        None,
                        Some(Some(followup_item.item_id.clone())),
                        Some(next_round),
                        Some(next_total),
                        None,
                        None,
                        None,
                        None,
                        None,
                        Some(None),
                        None,
                        None,
                        None,
                        Some(false),
                    ),
                )
                .await
            {
                let _ = lease
                    .apply_task_item_action(
                        &followup_item.item_id,
                        TaskItemAction::Skip,
                        Some("rollback orphan remediation item after review cycle transition failure"),
                    )
                    .await;
                return Err(err);
            }
            RemediatePlan::WorkTask {
                followup_item_id: followup_item.item_id,
            }
        }
    };
    Ok(plan)
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_review_remediation(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    cycle_id: &str,
    allowed_from: &[WorkspaceReviewCycleStatus],
    scope: AutoRemediateMode,
    user_note: Option<&str>,
) -> TaskFlowResult<bool> {
    if scope == AutoRemediateMode::Off {
        return Err(TaskFlowError::InvalidRequest(
            "auto_remediate_mode=OFF forbids remediation dispatch".into(),
        ));
    }

    let plan = Box::pin(prepare_review_remediation_plan(
        repo_handle,
        dispatch_locks,
        workspace_id,
        cycle_id,
        allowed_from,
        scope,
        user_note,
    ))
    .await?;

    match plan {
        RemediatePlan::Console {
            ws,
            source_task,
            source_item,
            snapshot,
            prompt,
            attachments,
            session_key,
            meta,
            prev_remediate_round,
            prev_total_auto_rounds,
            prev_remediate_item_id,
        } => {
            Box::pin(execute_console_multiturn_remediation_plan(
                repo_handle,
                git_handle,
                dispatch_locks,
                transport,
                control_advertise_url,
                workspace_id,
                cycle_id,
                ConsoleRemediatePlanArgs {
                    ws,
                    source_task,
                    source_item,
                    snapshot,
                    prompt,
                    attachments,
                    session_key,
                    meta,
                    prev_remediate_round,
                    prev_total_auto_rounds,
                    prev_remediate_item_id,
                },
            ))
            .await
        }
        RemediatePlan::WorkTask { followup_item_id } => {
            Box::pin(execute_work_task_remediation_plan(
                repo_handle,
                git_handle,
                dispatch_locks,
                transport,
                control_advertise_url,
                workspace_id,
                cycle_id,
                followup_item_id,
            ))
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_console_multiturn_remediation_plan(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    cycle_id: &str,
    args: ConsoleRemediatePlanArgs,
) -> TaskFlowResult<bool> {
    let ConsoleRemediatePlanArgs {
        ws,
        source_task,
        source_item,
        snapshot,
        prompt,
        attachments,
        session_key,
        meta,
        prev_remediate_round,
        prev_total_auto_rounds,
        prev_remediate_item_id,
    } = args;
    let Some(ref node_id) = ws.assigned_node_id else {
        let rolled_back = Box::pin(revert_console_remediate(
            repo_handle,
            dispatch_locks,
            workspace_id,
            &source_item.item_id,
            cycle_id,
            &snapshot,
            false,
            prev_remediate_round,
            prev_total_auto_rounds,
            prev_remediate_item_id,
            "节点离线，无法发送自动收口轮",
        ))
        .await?;
        return Ok(!rolled_back);
    };
    let cfg = source_item.acp_driver_config().unwrap_or_default();
    let attempt_nonce = Uuid::new_v4().simple().to_string();
    let idempotency_key = format!(
        "review-autofix-{workspace_id}-{cycle_id}-{session_key}-rev{}-r{}-{}",
        ws.context_revision,
        meta.round,
        &attempt_nonce[..12]
    );
    let cmd = WorkspaceInputCommand {
        expected_epoch: ws.current_epoch,
        idempotency_key,
        payload: WorkspaceInputPayload::SendTurn {
            session_key: session_key.clone(),
            item_id: Some(source_item.item_id.clone()),
            prompt,
            model: cfg.model,
            thought_level: cfg.thought_level,
            attachments,
            system_context: None,
            turn_id: None,
            guard_auto_fix: None,
            review_auto_fix: Some(meta.clone()),
        },
    };
    let input_path = format!("/agent/v1/workspaces/{workspace_id}/input");
    match transport
        .post_json(node_id, &input_path, &cmd, Some(Duration::from_secs(30)))
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let ack: Option<taskflow_proto::WorkspaceInputAck> = resp.json().await.ok();
            if ack.as_ref().is_some_and(|a| a.deduplicated) {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    cycle_id = %cycle_id,
                    item_id = %source_item.item_id,
                    session_key = %session_key,
                    round = meta.round,
                    "agent unexpectedly reported deduplicated for attempt-scoped console remediation SendTurn; rolling back instead of hanging"
                );
                let rolled_back = Box::pin(revert_console_remediate(
                    repo_handle,
                    dispatch_locks,
                    workspace_id,
                    &source_item.item_id,
                    cycle_id,
                    &snapshot,
                    false,
                    prev_remediate_round,
                    prev_total_auto_rounds,
                    prev_remediate_item_id,
                    "发送自动收口轮被 Agent 静默去重（未拉起新回合）",
                ))
                .await?;
                return Ok(!rolled_back);
            }
            Ok(true)
        }
        Ok(resp) => {
            let st = resp.status();
            let body = resp.text().await.unwrap_or_default();
            if is_recoverable_agent_input_status(st, &body) {
                match Box::pin(post_execute_item_rpc(
                    transport,
                    node_id,
                    workspace_id,
                    ws.current_epoch,
                    ws.instance_token.as_deref(),
                    (*source_task).clone(),
                    (*source_item).clone(),
                ))
                .await
                {
                    Ok(exec_resp) if exec_resp.status().is_success() => return Ok(true),
                    Ok(exec_resp) if exec_resp.status().as_u16() == 404 => {
                        return Box::pin(fallback_execute_or_reactivate_console_remediation(
                            repo_handle,
                            git_handle,
                            dispatch_locks,
                            transport,
                            control_advertise_url,
                            workspace_id,
                            cycle_id,
                            node_id,
                            st,
                            &source_item.item_id,
                            &snapshot,
                            prev_remediate_round,
                            prev_total_auto_rounds,
                            prev_remediate_item_id,
                        ))
                        .await;
                    }
                    Ok(exec_resp) => {
                        let est = exec_resp.status();
                        let ebody = exec_resp.text().await.unwrap_or_default();
                        let rolled_back = Box::pin(revert_console_remediate(
                            repo_handle,
                            dispatch_locks,
                            workspace_id,
                            &source_item.item_id,
                            cycle_id,
                            &snapshot,
                            false,
                            prev_remediate_round,
                            prev_total_auto_rounds,
                            prev_remediate_item_id,
                            &format!("发送自动收口轮失败 ({st} -> execute {est}): {ebody}"),
                        ))
                        .await?;
                        return Ok(!rolled_back);
                    }
                    Err(err) => {
                        let rolled_back = Box::pin(revert_console_remediate(
                            repo_handle,
                            dispatch_locks,
                            workspace_id,
                            &source_item.item_id,
                            cycle_id,
                            &snapshot,
                            false,
                            prev_remediate_round,
                            prev_total_auto_rounds,
                            prev_remediate_item_id,
                            &format!("发送自动收口轮回退执行网络异常 ({st}): {err}"),
                        ))
                        .await?;
                        return Ok(!rolled_back);
                    }
                }
            }
            let rolled_back = Box::pin(revert_console_remediate(
                repo_handle,
                dispatch_locks,
                workspace_id,
                &source_item.item_id,
                cycle_id,
                &snapshot,
                false,
                prev_remediate_round,
                prev_total_auto_rounds,
                prev_remediate_item_id,
                &format!("发送自动收口轮失败 ({st}): {body}"),
            ))
            .await?;
            Ok(!rolled_back)
        }
        Err(err) => {
            let rolled_back = Box::pin(revert_console_remediate(
                repo_handle,
                dispatch_locks,
                workspace_id,
                &source_item.item_id,
                cycle_id,
                &snapshot,
                false,
                prev_remediate_round,
                prev_total_auto_rounds,
                prev_remediate_item_id,
                &format!("发送自动收口轮网络异常：{err}"),
            ))
            .await?;
            Ok(!rolled_back)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn fallback_execute_or_reactivate_console_remediation(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    cycle_id: &str,
    node_id: &str,
    st: reqwest::StatusCode,
    source_item_id: &str,
    snapshot: &taskflow_storage::SessionIdleAutofixPrepareSnapshot,
    prev_remediate_round: u8,
    prev_total_auto_rounds: u8,
    prev_remediate_item_id: Option<String>,
) -> TaskFlowResult<bool> {
    let _dispatch_guard =
        acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
    let mut reactivate_ok = false;
    let mut paused_for_reactivate = false;
    let mut reason = format!("发送自动收口轮失败 ({st}): /items/execute 返回 404 后重激活失败");
    let prepared = if let Ok(lease) = repo_handle.acquire() {
        match lease.get_task_item(source_item_id).await {
            Ok(it)
                if matches!(
                    it.status,
                    TaskItemStatus::AwaitingInput | TaskItemStatus::SessionIdle
                ) =>
            {
                tracing::info!(
                    workspace_id = %workspace_id,
                    cycle_id = %cycle_id,
                    item_id = %source_item_id,
                    item_status = ?it.status,
                    "skipping remediation Pause/Resume reactivation because source item already advanced"
                );
                reactivate_ok = true;
                None
            }
            Ok(it) if it.status != TaskItemStatus::Running => {
                reason = format!(
                    "发送自动收口轮失败 ({st}): 重激活前源项状态为 {:?}（非 RUNNING）",
                    it.status
                );
                None
            }
            Err(err) => {
                reason = format!("发送自动收口轮失败 ({st}): 读取源项失败 {err}");
                None
            }
            Ok(_) => {
                let node_res = lease.get_node(node_id).await;
                if let Ok(node_view) = node_res {
                    if let Err(err) = lease
                        .apply_task_item_action(source_item_id, TaskItemAction::Pause, None)
                        .await
                    {
                        reason = format!("发送自动收口轮失败 ({st}): Pause 回退项失败 {err}");
                        None
                    } else {
                        paused_for_reactivate = true;
                        if let Err(err) = lease
                            .apply_task_item_action(source_item_id, TaskItemAction::Resume, None)
                            .await
                        {
                            reason = format!("发送自动收口轮失败 ({st}): Resume 回退项失败 {err}");
                            None
                        } else if let Ok(fresh_ws) = lease.get_workspace(workspace_id).await {
                            Some((fresh_ws, node_view.node.endpoint))
                        } else {
                            None
                        }
                    }
                } else {
                    None
                }
            }
        }
    } else {
        None
    };
    if let Some((fresh_ws, ep)) = prepared {
        let effective_adv = transport
            .resolve_control_base_for_node(control_advertise_url, node_id)
            .await;
        let (repo_url, base_ref, scoped_tok) = resolve_git_activation_source_async(
            git_handle,
            &fresh_ws.git_source,
            workspace_id,
            node_id,
            fresh_ws.current_epoch,
            effective_adv.as_deref(),
        )
        .await;
        match Box::pin(reactivate_fenced_workspace(
            repo_handle,
            git_handle,
            transport,
            effective_adv.as_deref(),
            &ep,
            workspace_id,
            node_id,
            fresh_ws.current_epoch,
            fresh_ws.instance_token.as_deref(),
            repo_url,
            base_ref,
            scoped_tok,
            Some(source_item_id),
        ))
        .await
        {
            Ok(true) => {
                let confirmed_launched = if let Ok(lease) = repo_handle.acquire() {
                    lease
                        .get_task_item(source_item_id)
                        .await
                        .ok()
                        .is_some_and(|it| {
                            matches!(
                                it.status,
                                TaskItemStatus::Running
                                    | TaskItemStatus::AwaitingInput
                                    | TaskItemStatus::SessionIdle
                            )
                        })
                } else {
                    false
                };
                if confirmed_launched {
                    reactivate_ok = true;
                } else {
                    reason = format!("发送自动收口轮失败 ({st}): 节点重激活后收口项未进入运行态");
                }
            }
            Ok(false) => {
                reason = format!("发送自动收口轮失败 ({st}): 节点重激活未接收收口项");
            }
            Err(err) => {
                reason = format!("发送自动收口轮失败 ({st}): 节点重激活异常 {err}");
            }
        }
    }
    if reactivate_ok {
        return Ok(true);
    }
    let rolled_back = Box::pin(revert_console_remediate_unlocked(
        repo_handle,
        workspace_id,
        source_item_id,
        cycle_id,
        snapshot,
        paused_for_reactivate,
        prev_remediate_round,
        prev_total_auto_rounds,
        prev_remediate_item_id,
        &reason,
    ))
    .await?;
    Ok(!rolled_back)
}

#[allow(clippy::too_many_arguments)]
async fn execute_work_task_remediation_plan(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    cycle_id: &str,
    followup_item_id: String,
) -> TaskFlowResult<bool> {
    match Box::pin(dispatch_next_runnable_item_inner(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        workspace_id,
        Some(&followup_item_id),
        true,
    ))
    .await
    {
        Ok(crate::state_ledger::DispatchAttempt::Dispatched) => Ok(true),
        Ok(other) => {
            let _ = mark_item_skipped_and_escalate(
                repo_handle,
                dispatch_locks,
                workspace_id,
                cycle_id,
                &followup_item_id,
                &format!("无法派发自动收口任务项 ({other:?})"),
            )
            .await;
            Ok(false)
        }
        Err(err) => {
            let _ = mark_item_skipped_and_escalate(
                repo_handle,
                dispatch_locks,
                workspace_id,
                cycle_id,
                &followup_item_id,
                &format!("派发自动收口任务项失败：{err}"),
            )
            .await;
            Ok(false)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn revert_console_remediate(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    dispatch_locks: &WorkspaceDispatchLocks,
    workspace_id: &str,
    item_id: &str,
    cycle_id: &str,
    snapshot: &taskflow_storage::SessionIdleAutofixPrepareSnapshot,
    allow_paused_ready: bool,
    prev_remediate_round: u8,
    prev_total_auto_rounds: u8,
    prev_remediate_item_id: Option<String>,
    reason: &str,
) -> TaskFlowResult<bool> {
    let _dispatch_guard =
        acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
    Box::pin(revert_console_remediate_unlocked(
        repo_handle,
        workspace_id,
        item_id,
        cycle_id,
        snapshot,
        allow_paused_ready,
        prev_remediate_round,
        prev_total_auto_rounds,
        prev_remediate_item_id,
        reason,
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
async fn revert_console_remediate_unlocked(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    workspace_id: &str,
    item_id: &str,
    cycle_id: &str,
    snapshot: &taskflow_storage::SessionIdleAutofixPrepareSnapshot,
    allow_paused_ready: bool,
    prev_remediate_round: u8,
    prev_total_auto_rounds: u8,
    prev_remediate_item_id: Option<String>,
    reason: &str,
) -> TaskFlowResult<bool> {
    let lease = repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let item_reverted = if allow_paused_ready {
        lease
            .revert_autofix_item_after_reactivate_failure(workspace_id, item_id, snapshot)
            .await?
    } else {
        lease
            .revert_review_remediation_item_to_session_idle(workspace_id, item_id, snapshot)
            .await?
    };
    if !item_reverted {
        let cur_st = lease.get_task_item(item_id).await?.status;
        let is_live_or_idle = if allow_paused_ready {
            matches!(
                cur_st,
                TaskItemStatus::Running
                    | TaskItemStatus::AwaitingInput
                    | TaskItemStatus::SessionIdle
            )
        } else {
            matches!(
                cur_st,
                TaskItemStatus::AwaitingInput | TaskItemStatus::SessionIdle
            )
        };
        if is_live_or_idle {
            if allow_paused_ready
                && let Err(err) = lease
                    .heal_blocked_workspace_after_live_reactivate(workspace_id, item_id)
                    .await
            {
                tracing::warn!(
                    workspace_id = %workspace_id,
                    cycle_id = %cycle_id,
                    item_id = %item_id,
                    error = %err,
                    "heal_blocked_workspace_after_live_reactivate failed while skipping remediation rollback"
                );
            }
            tracing::warn!(
                workspace_id = %workspace_id,
                cycle_id = %cycle_id,
                item_id = %item_id,
                item_status = ?cur_st,
                "skipping console remediation cycle rollback because item is already live or idle-suspended"
            );
            return Ok(false);
        }
    }
    let cycle = lease.get_review_cycle(workspace_id, cycle_id).await?;
    if cycle.status == WorkspaceReviewCycleStatus::Remediating {
        match lease
            .transition_review_cycle_status_checked(
                workspace_id,
                cycle_id,
                &[WorkspaceReviewCycleStatus::Remediating],
                review_cycles_repo_patch(
                    Some(WorkspaceReviewCycleStatus::AwaitingHuman),
                    None,
                    None,
                    Some(prev_remediate_item_id),
                    Some(prev_remediate_round),
                    Some(prev_total_auto_rounds),
                    Some(cycle.last_verdict),
                    Some(cycle.last_p0_count),
                    Some(cycle.last_p1_count),
                    Some(cycle.last_p2_count),
                    Some(cycle.findings),
                    Some(Some(reason.trim().to_string())),
                    None,
                    None,
                    None,
                    Some(false),
                ),
            )
            .await
        {
            Ok(_) => {}
            Err(TaskFlowError::Conflict(_)) => {
                let fresh = lease.get_review_cycle(workspace_id, cycle_id).await?;
                if fresh.status == WorkspaceReviewCycleStatus::Remediating {
                    return Err(TaskFlowError::Conflict(format!(
                        "review cycle '{cycle_id}' remained Remediating after rollback"
                    )));
                }
            }
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}

enum CycleLookup {
    ReviewFinished {
        cycle: Box<WorkspaceReviewCycle>,
        ws: Box<Workspace>,
        policy: Box<GovernanceReviewPolicy>,
        node: Option<taskflow_proto::WorkerNodeView>,
        item_outcome: Option<Value>,
        secrets: Vec<String>,
    },
    RemediateFinished {
        cycle: Box<WorkspaceReviewCycle>,
        ws: Box<Workspace>,
        policy: Box<GovernanceReviewPolicy>,
        node: Option<taskflow_proto::WorkerNodeView>,
        source_item: Box<TaskItem>,
        rem_item: Box<TaskItem>,
        secrets: Vec<String>,
    },
    AlreadyBlockingOther,
    EvaluateNewTrigger {
        ws: Box<Workspace>,
        item: Box<TaskItem>,
        policy: Box<GovernanceReviewPolicy>,
        node: Option<taskflow_proto::WorkerNodeView>,
        has_other_blocking: bool,
        source_kind: WorkspaceReviewSourceKind,
        source_draft_id: Option<String>,
        prior_guard_fix_rounds: u8,
        base_commits: BTreeMap<String, String>,
        secrets: Vec<String>,
        source_scope_summary: String,
        recent_cycles: Vec<WorkspaceReviewCycle>,
    },
    SkipFast,
}

/// Main `STATE_COMMIT` Stage-1 orchestrator entrypoint.
#[allow(clippy::too_many_arguments)]
pub async fn maybe_handle_state_commit_review_lifecycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ctx: ReviewCommitContext<'_>,
) -> ReviewCommitDisposition {
    let Some(trigger_item_id) = ctx.trigger_item_id else {
        return ReviewCommitDisposition::NotHandled;
    };

    let lookup = {
        let _dispatch_guard =
            acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
        let Ok(lease) = repo_handle.acquire() else {
            return ReviewCommitDisposition::NotHandled;
        };
        let Ok(ws) = lease.get_workspace(ctx.workspace_id).await else {
            return ReviewCommitDisposition::NotHandled;
        };
        if ctx.req_epoch > 0 && ws.current_epoch != ctx.req_epoch {
            return ReviewCommitDisposition::NotHandled;
        }
        let policy = resolve_effective_review_policy(&lease, &ws)
            .await
            .unwrap_or_default();

        if let Ok(Some(active_cycle)) = lease
            .find_active_review_cycle_by_item(ctx.workspace_id, trigger_item_id)
            .await
        {
            if active_cycle.current_review_item_id.as_deref() == Some(trigger_item_id)
                && matches!(
                    active_cycle.status,
                    WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying
                )
            {
                let item_outcome = lease
                    .get_task_item(trigger_item_id)
                    .await
                    .ok()
                    .and_then(|it| it.structured_outcome);
                let node = check_node_schedulable(&lease, transport, &ws).await;
                let secrets = load_workspace_redaction_secrets(&lease, ctx.workspace_id).await;
                CycleLookup::ReviewFinished {
                    cycle: Box::new(active_cycle),
                    ws: Box::new(ws),
                    policy: Box::new(policy),
                    node,
                    item_outcome,
                    secrets,
                }
            } else if active_cycle.current_remediate_item_id.as_deref() == Some(trigger_item_id)
                && active_cycle.status == WorkspaceReviewCycleStatus::Remediating
            {
                let Ok(rem_item) = lease.get_task_item(trigger_item_id).await else {
                    return ReviewCommitDisposition::BarrierHolding;
                };
                let Ok(source_item) = lease.get_task_item(&active_cycle.source_item_id).await
                else {
                    return ReviewCommitDisposition::BarrierHolding;
                };
                let node = check_node_schedulable(&lease, transport, &ws).await;
                let secrets = load_workspace_redaction_secrets(&lease, ctx.workspace_id).await;
                CycleLookup::RemediateFinished {
                    cycle: Box::new(active_cycle),
                    ws: Box::new(ws),
                    policy: Box::new(policy),
                    node,
                    source_item: Box::new(source_item),
                    rem_item: Box::new(rem_item),
                    secrets,
                }
            } else {
                CycleLookup::AlreadyBlockingOther
            }
        } else if lease
            .get_blocking_review_cycle(ctx.workspace_id)
            .await
            .ok()
            .flatten()
            .is_some()
        {
            CycleLookup::AlreadyBlockingOther
        } else if policy.auto_review_mode == AutoReviewMode::Off {
            CycleLookup::SkipFast
        } else {
            let Ok(item) = lease.get_task_item(trigger_item_id).await else {
                return ReviewCommitDisposition::NotHandled;
            };
            if !trigger_item_matches_converged_commit_status(ctx.req_item_status, item.status)
                || outcome_turn_count_mismatch(
                    ctx.req_structured_outcome,
                    item.structured_outcome.as_ref(),
                )
            {
                return ReviewCommitDisposition::NotHandled;
            }
            let has_other_blocking = lease
                .list_workspace_items(ctx.workspace_id)
                .await
                .map(|items| items.iter().any(|it| it.is_blocking_serial_dispatch()))
                .unwrap_or(true);
            if has_other_blocking {
                return ReviewCommitDisposition::NotHandled;
            }
            let source_draft_id = lease
                .list_dispatched_drafts_by_item(ctx.workspace_id)
                .await
                .ok()
                .and_then(|map| map.get(trigger_item_id).cloned());
            let source_kind = if item.is_multiturn_acp() {
                WorkspaceReviewSourceKind::ConsoleMultiturn
            } else {
                WorkspaceReviewSourceKind::WorkTask
            };
            let prior_guard_fix_rounds = ctx
                .req_structured_outcome
                .and_then(|v| v.get("guard_auto_fix"))
                .and_then(|v| {
                    serde_json::from_value::<taskflow_proto::GuardAutoFixMeta>(v.clone()).ok()
                })
                .map(|g| g.round)
                .unwrap_or(0);
            let node = check_node_schedulable(&lease, transport, &ws).await;
            let mut base_commits = ws.last_reviewed_commits.clone();
            if base_commits.is_empty()
                && let Some(ref did) = source_draft_id
                && let Ok(draft) = lease.get_draft(did).await
            {
                for (k, v) in draft.dispatched_data_repo_heads {
                    if !v.trim().is_empty() {
                        base_commits.insert(k, v);
                    }
                }
                if base_commits.is_empty()
                    && let Some(sha) = draft
                        .dispatched_data_repo_head_sha
                        .as_ref()
                        .or(draft.dispatched_commit_sha.as_ref())
                    && !sha.trim().is_empty()
                {
                    let key = if ws.process_data_store.as_ref().is_some_and(|p| p.enabled) {
                        "default".to_string()
                    } else {
                        "workspace".to_string()
                    };
                    base_commits.insert(key, sha.clone());
                }
            }
            let secrets = load_workspace_redaction_secrets(&lease, ctx.workspace_id).await;
            let source_scope_summary =
                load_source_scope_summary(&lease, (&item, source_draft_id.as_deref())).await;
            let recent_cycles = lease
                .list_workspace_review_cycles(ctx.workspace_id, 5)
                .await
                .unwrap_or_default();
            CycleLookup::EvaluateNewTrigger {
                ws: Box::new(ws),
                item: Box::new(item),
                policy: Box::new(policy),
                node,
                has_other_blocking,
                source_kind,
                source_draft_id,
                prior_guard_fix_rounds,
                base_commits,
                secrets,
                source_scope_summary,
                recent_cycles,
            }
        }
    };

    match lookup {
        CycleLookup::SkipFast => ReviewCommitDisposition::NotHandled,
        CycleLookup::AlreadyBlockingOther => ReviewCommitDisposition::BarrierHolding,
        CycleLookup::ReviewFinished {
            cycle,
            ws,
            policy,
            node,
            item_outcome,
            secrets,
        } => {
            let ws_id_for_rem = ctx.workspace_id;
            match Box::pin(handle_review_finished_lifecycle(
                repo_handle,
                git_handle,
                dispatch_locks,
                transport,
                control_advertise_url,
                ctx,
                cycle,
                ws,
                policy,
                node,
                item_outcome,
                secrets,
            ))
            .await
            {
                ReviewFinishedStep::Done(disp) => disp,
                ReviewFinishedStep::DispatchAutoRemediation {
                    cycle_id,
                    scope,
                    ws,
                    review_sk_opt,
                } => {
                    Box::pin(run_post_review_auto_remediation_dispatch(
                        repo_handle,
                        git_handle,
                        dispatch_locks,
                        transport,
                        control_advertise_url,
                        ws_id_for_rem,
                        &cycle_id,
                        scope,
                        &ws,
                        review_sk_opt.as_deref(),
                    ))
                    .await
                }
            }
        }
        CycleLookup::RemediateFinished {
            cycle,
            ws,
            policy,
            node,
            source_item,
            rem_item,
            secrets,
        } => {
            Box::pin(handle_remediate_finished_lifecycle(
                repo_handle,
                git_handle,
                dispatch_locks,
                transport,
                control_advertise_url,
                ctx,
                cycle,
                ws,
                policy,
                node,
                source_item,
                rem_item,
                secrets,
            ))
            .await
        }
        CycleLookup::EvaluateNewTrigger {
            ws,
            item,
            policy,
            node,
            has_other_blocking,
            source_kind,
            source_draft_id,
            prior_guard_fix_rounds,
            base_commits,
            secrets,
            source_scope_summary,
            recent_cycles,
        } => {
            Box::pin(handle_evaluate_new_review_trigger(
                repo_handle,
                git_handle,
                dispatch_locks,
                transport,
                control_advertise_url,
                ctx,
                ws,
                item,
                policy,
                node,
                has_other_blocking,
                source_kind,
                source_draft_id,
                prior_guard_fix_rounds,
                base_commits,
                secrets,
                source_scope_summary,
                recent_cycles,
            ))
            .await
        }
    }
}

async fn disposition_after_cycle_conflict(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    ws_id: &str,
) -> ReviewCommitDisposition {
    if let Ok(lease) = repo_handle.acquire()
        && lease
            .get_blocking_review_cycle(ws_id)
            .await
            .ok()
            .flatten()
            .is_none()
    {
        return ReviewCommitDisposition::NotHandled;
    }
    ReviewCommitDisposition::BarrierHolding
}

enum ReviewFinishedStep {
    Done(ReviewCommitDisposition),
    DispatchAutoRemediation {
        cycle_id: String,
        scope: AutoRemediateMode,
        ws: Box<Workspace>,
        review_sk_opt: Option<String>,
    },
}

fn review_outcome_has_nonempty_output(outcome: Option<&Value>) -> bool {
    let Some(val) = outcome else {
        return false;
    };
    [
        "review_report_raw",
        "review_response_text",
        "response_preview",
    ]
    .iter()
    .any(|key| {
        val.get(*key)
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
    })
}

#[allow(clippy::too_many_arguments)]
async fn handle_review_finished_lifecycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ctx: ReviewCommitContext<'_>,
    cycle: Box<WorkspaceReviewCycle>,
    ws: Box<Workspace>,
    policy: Box<GovernanceReviewPolicy>,
    node: Option<taskflow_proto::WorkerNodeView>,
    item_outcome: Option<Value>,
    secrets: Vec<String>,
) -> ReviewFinishedStep {
    if !matches!(
        ctx.req_item_status,
        Some(TaskItemStatus::Completed)
            | Some(TaskItemStatus::Failed)
            | Some(TaskItemStatus::Skipped)
    ) {
        return ReviewFinishedStep::Done(ReviewCommitDisposition::BarrierHolding);
    }
    let review_sk_opt = cycle.current_review_session_key.clone();
    let outcome = ctx.req_structured_outcome.or(item_outcome.as_ref());
    let destroyed = outcome
        .and_then(|v| v.get("status"))
        .and_then(Value::as_str)
        == Some("destroyed_session");
    let cancelled = outcome
        .and_then(|v| v.get("stop_reason"))
        .and_then(Value::as_str)
        .is_some_and(|s| {
            let trimmed = s.trim();
            trimmed.eq_ignore_ascii_case("cancelled") || trimmed.eq_ignore_ascii_case("canceled")
        });
    if destroyed || cancelled || ctx.req_item_status != Some(TaskItemStatus::Completed) {
        let reason = ctx
            .req_item_error
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(if cancelled {
                "独立只读评审子会话被取消，请人工确认或重试"
            } else {
                "独立只读评审子会话异常中断或失败，请人工确认或跳过"
            });
        let transitioned = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                let ok = lease
                    .mark_review_cycle_awaiting_human_from(
                        ctx.workspace_id,
                        &cycle.cycle_id,
                        &[cycle.status],
                        reason,
                        cycle.last_verdict,
                        cycle.last_p0_count,
                        cycle.last_p1_count,
                        cycle.last_p2_count,
                        cycle.findings,
                    )
                    .await
                    .is_ok();
                if ok && let Some(ref rev_item_id) = cycle.current_review_item_id {
                    skip_system_review_item_if_needed(
                        &lease,
                        rev_item_id,
                        "auto-skipped failed/interrupted review item on escalation",
                    )
                    .await;
                }
                ok
            } else {
                false
            }
        };
        if let Some(ref sk) = review_sk_opt {
            purge_review_subsession_best_effort(transport, &ws, sk).await;
        }
        return ReviewFinishedStep::Done(if transitioned {
            ReviewCommitDisposition::BarrierHolding
        } else {
            disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await
        });
    }

    let snapshots_opt = if let Some(ref n) = node {
        collect_live_snapshots_with_drop(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            &ws,
            n,
            &cycle.review_base_commits,
        )
        .await
    } else {
        None
    };
    let Some(ref before_fp) = cycle.dirty_fingerprint_before else {
        let transitioned = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                lease
                    .mark_review_cycle_awaiting_human_from(
                        ctx.workspace_id,
                        &cycle.cycle_id,
                        &[cycle.status],
                        "评审前缺少工作树指纹基线，无法验证只读约束，请人工核查或跳过",
                        cycle.last_verdict,
                        cycle.last_p0_count,
                        cycle.last_p1_count,
                        cycle.last_p2_count,
                        cycle.findings,
                    )
                    .await
                    .is_ok()
            } else {
                false
            }
        };
        if let Some(ref sk) = review_sk_opt {
            purge_review_subsession_best_effort(transport, &ws, sk).await;
        }
        return ReviewFinishedStep::Done(if transitioned {
            ReviewCommitDisposition::BarrierHolding
        } else {
            disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await
        });
    };
    let Some(ref snaps) = snapshots_opt else {
        let transitioned = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                lease
                    .mark_review_cycle_awaiting_human_from(
                        ctx.workspace_id,
                        &cycle.cycle_id,
                        &[cycle.status],
                        "评审结束后无法采集一致工作树指纹，为保证只读约束需人工确认",
                        cycle.last_verdict,
                        cycle.last_p0_count,
                        cycle.last_p1_count,
                        cycle.last_p2_count,
                        cycle.findings,
                    )
                    .await
                    .is_ok()
            } else {
                false
            }
        };
        if let Some(ref sk) = review_sk_opt {
            purge_review_subsession_best_effort(transport, &ws, sk).await;
        }
        return ReviewFinishedStep::Done(if transitioned {
            ReviewCommitDisposition::BarrierHolding
        } else {
            disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await
        });
    };
    let after_fp_opt = combine_dirty_fingerprint(snaps);
    let Some(ref after_fp) = after_fp_opt else {
        let transitioned = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                lease
                    .mark_review_cycle_awaiting_human_from(
                        ctx.workspace_id,
                        &cycle.cycle_id,
                        &[cycle.status],
                        "评审结束后无法采集一致工作树指纹，为保证只读约束需人工确认",
                        cycle.last_verdict,
                        cycle.last_p0_count,
                        cycle.last_p1_count,
                        cycle.last_p2_count,
                        cycle.findings,
                    )
                    .await
                    .is_ok()
            } else {
                false
            }
        };
        if let Some(ref sk) = review_sk_opt {
            purge_review_subsession_best_effort(transport, &ws, sk).await;
        }
        return ReviewFinishedStep::Done(if transitioned {
            ReviewCommitDisposition::BarrierHolding
        } else {
            disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await
        });
    };
    if after_fp != before_fp {
        let failed = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                lease
                    .fail_review_cycle_from(
                        ctx.workspace_id,
                        &cycle.cycle_id,
                        &[cycle.status],
                        "[READ_ONLY_REVIEW_VIOLATION] 评审期间检测到工作树产生未预期变更，已作废结论并禁止推进基线",
                    )
                    .await
                    .is_ok()
            } else {
                false
            }
        };
        if let Some(ref sk) = review_sk_opt {
            purge_review_subsession_best_effort(transport, &ws, sk).await;
        }
        return ReviewFinishedStep::Done(if failed {
            ReviewCommitDisposition::BarrierReleased
        } else {
            disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await
        });
    }
    let snap_targets = target_commits_from_snapshots(snaps);
    let pds_enabled = ws.process_data_store.as_ref().is_some_and(|p| p.enabled);
    let target_commit_drifted = if pds_enabled {
        snap_targets != cycle.review_target_commits
    } else {
        let snap_keys: Vec<&str> = snap_targets.keys().map(String::as_str).collect();
        let orig_keys: Vec<&str> = cycle
            .review_target_commits
            .keys()
            .map(String::as_str)
            .collect();
        snap_keys != orig_keys
            || snap_targets
                .get("workspace")
                .is_none_or(|s| s.trim().is_empty())
    };
    if target_commit_drifted {
        let transitioned = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                lease
                    .mark_review_cycle_awaiting_human_from(
                        ctx.workspace_id,
                        &cycle.cycle_id,
                        &[cycle.status],
                        "[TARGET_COMMIT_DRIFT] 评审期间可写仓提交基线发生变化，禁止推进未审提交，请人工核查或跳过",
                        cycle.last_verdict,
                        cycle.last_p0_count,
                        cycle.last_p1_count,
                        cycle.last_p2_count,
                        cycle.findings,
                    )
                    .await
                    .is_ok()
            } else {
                false
            }
        };
        if let Some(ref sk) = review_sk_opt {
            purge_review_subsession_best_effort(transport, &ws, sk).await;
        }
        return ReviewFinishedStep::Done(if transitioned {
            ReviewCommitDisposition::BarrierHolding
        } else {
            disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await
        });
    }

    let report = match parse_taskflow_review_report(outcome, &secrets) {
        Ok(r) => r,
        Err(parse_err) => {
            let already_format_repair = if let Some(tid) = ctx
                .trigger_item_id
                .or(cycle.current_review_item_id.as_deref())
                && let Ok(lease) = repo_handle.acquire()
            {
                lease
                    .get_task_item(tid)
                    .await
                    .ok()
                    .and_then(|it| it.acp_driver_config())
                    .is_some_and(|c| c.review_format_repair)
            } else {
                false
            };
            if !already_format_repair
                && review_sk_opt.is_some()
                && review_outcome_has_nonempty_output(outcome)
                && matches!(
                    cycle.status,
                    WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying
                )
            {
                let repair_round = cycle.remediate_round.saturating_add(1);
                let repair_prompt = build_review_format_repair_prompt(&cycle, &parse_err);
                match Box::pin(create_and_dispatch_review_item(
                    repo_handle,
                    git_handle,
                    dispatch_locks,
                    transport,
                    control_advertise_url,
                    ctx.workspace_id,
                    &cycle.cycle_id,
                    &[cycle.status],
                    cycle.status,
                    repair_round,
                    |_| repair_prompt,
                    snaps,
                    None,
                    true,
                ))
                .await
                {
                    Ok(_) => {
                        return ReviewFinishedStep::Done(ReviewCommitDisposition::BarrierHolding);
                    }
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %ctx.workspace_id,
                            cycle_id = %cycle.cycle_id,
                            error = %err,
                            "review format-repair dispatch failed; escalating to AWAITING_HUMAN"
                        );
                    }
                }
            }
            let reason = format_review_report_parse_failure_reason(&parse_err, outcome, &secrets);
            let transitioned = {
                let _dispatch_guard =
                    acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
                if let Ok(lease) = repo_handle.acquire() {
                    lease
                        .mark_review_cycle_awaiting_human_from(
                            ctx.workspace_id,
                            &cycle.cycle_id,
                            &[cycle.status],
                            &reason,
                            cycle.last_verdict,
                            cycle.last_p0_count,
                            cycle.last_p1_count,
                            cycle.last_p2_count,
                            cycle.findings,
                        )
                        .await
                        .is_ok()
                } else {
                    false
                }
            };
            if let Some(ref sk) = review_sk_opt {
                purge_review_subsession_best_effort(transport, &ws, sk).await;
            }
            return ReviewFinishedStep::Done(if transitioned {
                ReviewCommitDisposition::BarrierHolding
            } else {
                disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await
            });
        }
    };

    let mut target_commits = snap_targets;

    let has_blocking_findings = report
        .findings
        .iter()
        .any(|f| is_severity_blocking(&policy, f.severity));
    let has_any_actionable = !report.findings.is_empty()
        && policy.auto_remediate_mode == AutoRemediateMode::AllFindings
        && report.verdict == ReviewVerdict::NeedsFix;
    let clean_pass = report.verdict == ReviewVerdict::Lgtm
        && report.p0_count == 0
        && report.p1_count == 0
        && !has_blocking_findings
        && !has_any_actionable;
    if clean_pass {
        if let Some(ref sk) = review_sk_opt {
            purge_review_subsession_best_effort(transport, &ws, sk).await;
        }
        if !pds_enabled
            && review_sk_opt.is_some()
            && let Some(ref n) = node
            && let Some(post_snaps) = collect_live_snapshots_with_drop(
                repo_handle,
                git_handle,
                transport,
                control_advertise_url,
                &ws,
                n,
                &cycle.review_base_commits,
            )
            .await
            && combine_dirty_fingerprint(&post_snaps).as_deref() == Some(before_fp.as_str())
        {
            let post_targets = target_commits_from_snapshots(&post_snaps);
            if let Some(post_ws_sha) = post_targets
                .get("workspace")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
            {
                target_commits.insert("workspace".to_string(), post_ws_sha.to_string());
            }
        }
        let completed = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                lease
                    .complete_review_cycle_passed_and_advance_commits_with_summary(
                        ctx.workspace_id,
                        &cycle.cycle_id,
                        report.verdict,
                        report.p0_count,
                        report.p1_count,
                        report.p2_count,
                        report.findings,
                        Some(report.summary.as_str()),
                        &target_commits,
                    )
                    .await
                    .is_ok()
            } else {
                false
            }
        };
        return ReviewFinishedStep::Done(if completed {
            ReviewCommitDisposition::BarrierReleased
        } else {
            disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await
        });
    }

    if let Some(reason) = evaluate_human_escalation_reason(&cycle, &policy, &report) {
        let transitioned = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                lease
                    .mark_review_cycle_awaiting_human_with_new_verdict_from(
                        ctx.workspace_id,
                        &cycle.cycle_id,
                        &[cycle.status],
                        &reason,
                        Some(report.verdict),
                        report.p0_count,
                        report.p1_count,
                        report.p2_count,
                        report.findings,
                        Some(report.summary.as_str()),
                    )
                    .await
                    .is_ok()
            } else {
                false
            }
        };
        // Preserve the warm review-* subsession on clean AWAITING_HUMAN verdict escalations
        // (e.g. P0 confirmation or remediate round cap) so a subsequent manual `POST /remediate`
        // -> `REVERIFYING` turn can warm-resume instead of cold-starting a fresh ~8m review.
        // Cleanup remains guaranteed on PASSED, skip/cancel, manual retry-review, abnormal
        // aborts/parse failures, and the 24h stale open-review TTL sweep.
        return ReviewFinishedStep::Done(if transitioned {
            ReviewCommitDisposition::BarrierHolding
        } else {
            disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await
        });
    }

    let report_summary_opt = (!report.summary.trim().is_empty()).then(|| report.summary.clone());
    let transitioned_to_pending = {
        let _dispatch_guard =
            acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
        if let Ok(lease) = repo_handle.acquire() {
            let mut patch = review_cycles_repo_patch(
                Some(WorkspaceReviewCycleStatus::PendingRemediate),
                None,
                None,
                None,
                None,
                None,
                Some(Some(report.verdict)),
                Some(report.p0_count),
                Some(report.p1_count),
                Some(report.p2_count),
                Some(report.findings),
                None,
                Some(report_summary_opt),
                None,
                None,
                Some(false),
            );
            patch.supersede_prior_finding_decisions = true;
            lease
                .transition_review_cycle_status_checked(
                    ctx.workspace_id,
                    &cycle.cycle_id,
                    &[
                        WorkspaceReviewCycleStatus::Reviewing,
                        WorkspaceReviewCycleStatus::Reverifying,
                    ],
                    patch,
                )
                .await
                .is_ok()
        } else {
            false
        }
    };
    if !transitioned_to_pending {
        if let Some(ref sk) = review_sk_opt {
            let should_purge = repo_handle
                .acquire()
                .ok()
                .map(|lease| (lease, ctx.workspace_id, cycle.cycle_id.clone()));
            if let Some((lease, ws_id_p, cid_p)) = should_purge
                && lease
                    .get_review_cycle(ws_id_p, &cid_p)
                    .await
                    .ok()
                    .is_some_and(|c| {
                        c.status.is_terminal()
                            || c.status == WorkspaceReviewCycleStatus::AwaitingHuman
                    })
            {
                purge_review_subsession_best_effort(transport, &ws, sk).await;
            }
        }
        return ReviewFinishedStep::Done(
            disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await,
        );
    }

    ReviewFinishedStep::DispatchAutoRemediation {
        cycle_id: cycle.cycle_id,
        scope: policy.auto_remediate_mode,
        ws,
        review_sk_opt,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_post_review_auto_remediation_dispatch(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    cycle_id: &str,
    scope: AutoRemediateMode,
    ws: &Workspace,
    review_sk_opt: Option<&str>,
) -> ReviewCommitDisposition {
    match Box::pin(dispatch_review_remediation(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        workspace_id,
        cycle_id,
        &[WorkspaceReviewCycleStatus::PendingRemediate],
        scope,
        None,
    ))
    .await
    {
        Ok(true) => {}
        Ok(false) => {
            if let Some(sk) = review_sk_opt {
                let should_purge = if let Ok(lease) = repo_handle.acquire() {
                    lease
                        .get_review_cycle(workspace_id, cycle_id)
                        .await
                        .ok()
                        .is_some_and(|c| {
                            c.status.is_terminal()
                                || c.status == WorkspaceReviewCycleStatus::AwaitingHuman
                        })
                } else {
                    false
                };
                if should_purge {
                    purge_review_subsession_best_effort(transport, ws, sk).await;
                }
            }
        }
        Err(err) => {
            tracing::warn!(
                workspace_id = %workspace_id,
                cycle_id = %cycle_id,
                error = %err,
                "auto-remediation dispatch failed; escalating cycle to AwaitingHuman"
            );
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
            if let Ok(lease) = repo_handle.acquire()
                && let Ok(fresh) = lease.get_review_cycle(workspace_id, cycle_id).await
            {
                let _ = lease
                    .mark_review_cycle_awaiting_human_from(
                        workspace_id,
                        cycle_id,
                        &[
                            WorkspaceReviewCycleStatus::PendingRemediate,
                            WorkspaceReviewCycleStatus::Remediating,
                        ],
                        &format!("自动派发评审收口失败：{err}"),
                        fresh.last_verdict,
                        fresh.last_p0_count,
                        fresh.last_p1_count,
                        fresh.last_p2_count,
                        fresh.findings,
                    )
                    .await;
            }
            if let Some(sk) = review_sk_opt {
                purge_review_subsession_best_effort(transport, ws, sk).await;
            }
        }
    }
    ReviewCommitDisposition::BarrierHolding
}

#[allow(clippy::too_many_arguments)]
async fn handle_remediate_finished_lifecycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ctx: ReviewCommitContext<'_>,
    cycle: Box<WorkspaceReviewCycle>,
    ws: Box<Workspace>,
    policy: Box<GovernanceReviewPolicy>,
    node: Option<taskflow_proto::WorkerNodeView>,
    source_item: Box<TaskItem>,
    rem_item: Box<TaskItem>,
    secrets: Vec<String>,
) -> ReviewCommitDisposition {
    if matches!(
        ctx.req_item_status,
        Some(TaskItemStatus::Running) | Some(TaskItemStatus::AwaitingInput)
    ) || is_rem_item_in_flight_status(rem_item.status)
    {
        return ReviewCommitDisposition::BarrierHolding;
    }
    if ctx.req_commit_reason == CommitReason::NodeQuiesce
        || matches!(
            ws.status,
            WorkspaceStatus::Paused | WorkspaceStatus::Blocked
        )
    {
        return ReviewCommitDisposition::BarrierHolding;
    }
    if ctx.req_item_status.is_some_and(|st| st != rem_item.status) {
        return ReviewCommitDisposition::BarrierHolding;
    }
    let outcome = ctx
        .req_structured_outcome
        .or(rem_item.structured_outcome.as_ref());
    if outcome_has_mismatched_review_auto_fix(outcome, &cycle)
        || outcome_turn_count_mismatch(
            ctx.req_structured_outcome,
            rem_item.structured_outcome.as_ref(),
        )
    {
        return ReviewCommitDisposition::BarrierHolding;
    }
    let stop_reason = outcome
        .and_then(|v| v.get("stop_reason"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    let outcome_err = outcome
        .and_then(|v| v.get("error"))
        .and_then(Value::as_str)
        .map(str::trim)
        .is_some_and(|e| !e.is_empty());
    let item_err = ctx
        .req_item_error
        .map(str::trim)
        .is_some_and(|e| !e.is_empty());
    let bad_end = item_err
        || outcome_err
        || matches!(stop_reason.as_str(), "cancelled" | "error")
        || !matches!(
            ctx.req_item_status,
            Some(TaskItemStatus::SessionIdle) | Some(TaskItemStatus::Completed)
        );
    if bad_end {
        let (in_flight, transitioned) = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                if lease
                    .get_task_item(&rem_item.item_id)
                    .await
                    .is_ok_and(|fresh| is_rem_item_in_flight_status(fresh.status))
                {
                    (true, true)
                } else {
                    let ok = lease
                        .mark_review_cycle_awaiting_human_from(
                            ctx.workspace_id,
                            &cycle.cycle_id,
                            &[WorkspaceReviewCycleStatus::Remediating],
                            "自动评审收口轮未能正常完成（中止或出错），请人工核查",
                            cycle.last_verdict,
                            cycle.last_p0_count,
                            cycle.last_p1_count,
                            cycle.last_p2_count,
                            cycle.findings,
                        )
                        .await
                        .is_ok();
                    if ok {
                        skip_system_review_item_if_needed(
                            &lease,
                            &rem_item.item_id,
                            "auto-skipped failed remediation item on escalation",
                        )
                        .await;
                    }
                    (false, ok)
                }
            } else {
                (false, false)
            }
        };
        if in_flight || transitioned {
            if !in_flight
                && transitioned
                && let Some(ref sk) = cycle.current_review_session_key
            {
                purge_review_subsession_best_effort(transport, &ws, sk).await;
            }
            return ReviewCommitDisposition::BarrierHolding;
        }
        return disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await;
    }

    let compiled_opt = {
        let Ok(lease) = repo_handle.acquire() else {
            return ReviewCommitDisposition::BarrierHolding;
        };
        lease
            .compile_effective_governance_policy(ctx.workspace_id)
            .await
            .ok()
            .flatten()
    };
    if let Some(ref eff_policy) = compiled_opt {
        let guard_runs: Vec<GuardRunEvidence> = if !ctx.req_guard_runs.is_empty() {
            ctx.req_guard_runs.to_vec()
        } else if let Some(gv) = outcome.and_then(|v| v.get("guard_runs")) {
            serde_json::from_value(gv.clone()).unwrap_or_default()
        } else {
            Vec::new()
        };
        let failed_req = filter_actionable_required_guard_failures(&guard_runs, eff_policy);
        if !failed_req.is_empty() {
            let ids = failed_req
                .iter()
                .map(|g| {
                    crate::draft_triage::format_guard_rule_ref(&g.rule_id, g.repo_id.as_deref())
                })
                .collect::<Vec<_>>()
                .join(", ");
            let (in_flight, transitioned) = {
                let _dispatch_guard =
                    acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
                if let Ok(lease) = repo_handle.acquire() {
                    if lease
                        .get_task_item(&rem_item.item_id)
                        .await
                        .is_ok_and(|fresh| is_rem_item_in_flight_status(fresh.status))
                    {
                        (true, true)
                    } else {
                        let ok = lease
                            .mark_review_cycle_awaiting_human_from(
                                ctx.workspace_id,
                                &cycle.cycle_id,
                                &[WorkspaceReviewCycleStatus::Remediating],
                                &format!(
                                    "自动收口后 REQUIRED 门禁仍失败 [{ids}]，已暂停等待人工处理"
                                ),
                                cycle.last_verdict,
                                cycle.last_p0_count,
                                cycle.last_p1_count,
                                cycle.last_p2_count,
                                cycle.findings,
                            )
                            .await
                            .is_ok();
                        if ok {
                            skip_system_review_item_if_needed(
                                &lease,
                                &rem_item.item_id,
                                "auto-skipped remediation item after REQUIRED guard failure",
                            )
                            .await;
                        }
                        (false, ok)
                    }
                } else {
                    (false, false)
                }
            };
            if in_flight || transitioned {
                if !in_flight
                    && transitioned
                    && let Some(ref sk) = cycle.current_review_session_key
                {
                    purge_review_subsession_best_effort(transport, &ws, sk).await;
                }
                return ReviewCommitDisposition::BarrierHolding;
            }
            return disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await;
        }
    }

    let reverify_scope_frozen =
        policy.recheck_scope_freeze && !cycle.review_target_commits.is_empty();
    let reverify_base_commits: &BTreeMap<String, String> = if reverify_scope_frozen {
        &cycle.review_target_commits
    } else {
        &cycle.review_base_commits
    };
    let snapshots = if let Some(ref n) = node {
        collect_live_snapshots_with_drop(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            &ws,
            n,
            reverify_base_commits,
        )
        .await
        .unwrap_or_else(|| fallback_snapshots_from_ws(&ws))
    } else {
        fallback_snapshots_from_ws(&ws)
    };
    let metrics = compute_diff_metrics(
        &snapshots,
        reverify_base_commits,
        outcome,
        ctx.req_turn_harvest,
        &policy,
        ctx.req_turn_changed_files,
    );
    let target_commits = target_commits_from_snapshots(&snapshots);
    let scope_summary = {
        let Ok(lease) = repo_handle.acquire() else {
            return ReviewCommitDisposition::BarrierHolding;
        };
        load_source_scope_summary(&lease, (&source_item, cycle.source_draft_id.as_deref())).await
    };
    let reverify_round = cycle.remediate_round.saturating_add(1);
    if let Err(err) = Box::pin(create_and_dispatch_review_item(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        ctx.workspace_id,
        &cycle.cycle_id,
        &[WorkspaceReviewCycleStatus::Remediating],
        WorkspaceReviewCycleStatus::Reverifying,
        reverify_round,
        |latest_cycle| {
            build_readonly_review_prompt(
                &ws,
                &policy,
                latest_cycle.source_kind,
                &scope_summary,
                latest_cycle.trigger_tier,
                &latest_cycle.trigger_reasons,
                reverify_base_commits,
                &target_commits,
                &snapshots,
                &metrics,
                Some(&latest_cycle.findings),
                reverify_scope_frozen,
                &latest_cycle.supplemental_notes,
                &latest_cycle.finding_decisions,
                current_review_decision_round(latest_cycle),
                &secrets,
            )
        },
        &snapshots,
        None,
        false,
    ))
    .await
    {
        let (in_flight, transitioned) = {
            let _dispatch_guard =
                acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
            if let Ok(lease) = repo_handle.acquire() {
                if lease
                    .get_task_item(&rem_item.item_id)
                    .await
                    .is_ok_and(|fresh| is_rem_item_in_flight_status(fresh.status))
                {
                    (true, true)
                } else {
                    let ok = lease
                        .mark_review_cycle_awaiting_human_from(
                            ctx.workspace_id,
                            &cycle.cycle_id,
                            &[WorkspaceReviewCycleStatus::Remediating],
                            &format!("创建增量复核任务失败：{err}"),
                            cycle.last_verdict,
                            cycle.last_p0_count,
                            cycle.last_p1_count,
                            cycle.last_p2_count,
                            cycle.findings,
                        )
                        .await
                        .is_ok();
                    (false, ok)
                }
            } else {
                (false, false)
            }
        };
        if !in_flight
            && transitioned
            && let Some(ref sk) = cycle.current_review_session_key
        {
            purge_review_subsession_best_effort(transport, &ws, sk).await;
        }
        if !in_flight && !transitioned {
            return disposition_after_cycle_conflict(repo_handle, ctx.workspace_id).await;
        }
    }
    ReviewCommitDisposition::BarrierHolding
}

fn merge_structured_outcome(
    db_outcome: Option<&Value>,
    req_outcome: Option<&Value>,
) -> Option<Value> {
    match (db_outcome, req_outcome) {
        (Some(Value::Object(db_map)), Some(Value::Object(req_map))) => {
            let mut merged = db_map.clone();
            for (k, v) in req_map {
                if !v.is_null() || !merged.contains_key(k) {
                    merged.insert(k.clone(), v.clone());
                }
            }
            Some(Value::Object(merged))
        }
        (_, Some(req_val)) => Some(req_val.clone()),
        (Some(db_val), None) => Some(db_val.clone()),
        (None, None) => None,
    }
}

fn has_unreviewed_commit_backlog(
    pre_commits: Option<&BTreeMap<String, String>>,
    base_commits: &BTreeMap<String, String>,
) -> bool {
    let Some(pre) = pre_commits else {
        return false;
    };
    let pre_non_empty: Vec<(&str, &str)> = pre
        .iter()
        .map(|(k, v)| (k.as_str(), v.trim()))
        .filter(|(_, v)| !v.is_empty())
        .collect();
    if pre_non_empty.is_empty() {
        return false;
    }
    if base_commits.is_empty() {
        return true;
    }
    pre_non_empty
        .into_iter()
        .any(|(k, v)| base_commits.get(k).map(|b| b.trim()) != Some(v))
}

#[allow(clippy::too_many_arguments)]
async fn handle_evaluate_new_review_trigger(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ctx: ReviewCommitContext<'_>,
    ws: Box<Workspace>,
    item: Box<TaskItem>,
    policy: Box<GovernanceReviewPolicy>,
    node: Option<taskflow_proto::WorkerNodeView>,
    has_other_blocking: bool,
    source_kind: WorkspaceReviewSourceKind,
    source_draft_id: Option<String>,
    prior_guard_fix_rounds: u8,
    base_commits: BTreeMap<String, String>,
    secrets: Vec<String>,
    source_scope_summary: String,
    recent_cycles: Vec<WorkspaceReviewCycle>,
) -> ReviewCommitDisposition {
    if is_review_subsession_key(
        item.acp_driver_config()
            .and_then(|c| c.session_key)
            .as_deref()
            .unwrap_or(""),
    ) || item.exec_type == "ACP_REVIEW"
        || has_other_blocking
        || node.is_none()
        || (ctx.req_context_revision > 0 && ws.context_revision > ctx.req_context_revision)
        || (ctx.req_runtime_seq > 0 && ws.runtime_seq > ctx.req_runtime_seq)
    {
        return ReviewCommitDisposition::NotHandled;
    }
    let merged_outcome =
        merge_structured_outcome(item.structured_outcome.as_ref(), ctx.req_structured_outcome);
    let merged_harvest_owned = merged_outcome
        .as_ref()
        .and_then(|v| v.get("turn_harvest"))
        .and_then(|v| serde_json::from_value::<TurnHarvestRecord>(v.clone()).ok());
    let effective_harvest_ref = ctx.req_turn_harvest.or(merged_harvest_owned.as_ref());
    let eval_ctx = ReviewCommitContext {
        req_structured_outcome: merged_outcome.as_ref(),
        req_turn_harvest: effective_harvest_ref,
        ..ctx
    };
    let outcome = merged_outcome.as_ref();
    let compiled_opt = repo_handle.acquire().ok().map(|lease| async move {
        lease
            .compile_effective_governance_policy(eval_ctx.workspace_id)
            .await
            .ok()
            .flatten()
    });
    let compiled_policy_opt = match compiled_opt {
        Some(fut) => fut.await,
        None => None,
    };
    if let Some(ref eff_policy) = compiled_policy_opt {
        let guard_runs: Vec<GuardRunEvidence> = if !eval_ctx.req_guard_runs.is_empty() {
            eval_ctx.req_guard_runs.to_vec()
        } else if let Some(gv) = outcome.and_then(|v| v.get("guard_runs")) {
            serde_json::from_value(gv.clone()).unwrap_or_default()
        } else {
            Vec::new()
        };
        if !filter_actionable_required_guard_failures(&guard_runs, eff_policy).is_empty() {
            return ReviewCommitDisposition::NotHandled;
        }
    }

    let has_backlog = has_unreviewed_commit_backlog(eval_ctx.req_pre_commit_commits, &base_commits);
    if has_backlog && !turn_changed_files_uncertain(&eval_ctx) {
        let outcome_files = collect_outcome_changed_files(outcome);
        let turn_files: Vec<String> = eval_ctx
            .req_turn_changed_files
            .iter()
            .chain(outcome_files.iter())
            .flat_map(|p| expand_rename_paths(p))
            .collect();
        let effective_harvest = eval_ctx.req_turn_harvest.or(item.turn_harvest.as_ref());
        let change_kind = effective_harvest.and_then(|h| h.change_kind);
        let harvest_blocks_short_circuit = effective_harvest.is_some_and(|h| {
            h.goal_alignment.as_deref().is_some_and(|g| {
                matches!(
                    g.trim().to_ascii_uppercase().as_str(),
                    "PARTIAL" | "BLOCKED"
                )
            }) || h.review_verdict.as_deref().is_some_and(|v| {
                matches!(
                    v.trim().to_ascii_uppercase().as_str(),
                    "NEEDS_FIX" | "BLOCKED"
                )
            })
        });
        let stop_reason = outcome
            .and_then(|v| v.get("stop_reason"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        let outcome_destroyed = outcome
            .and_then(|v| v.get("status"))
            .and_then(Value::as_str)
            == Some("destroyed_session");
        let outcome_error = outcome
            .and_then(|v| v.get("error"))
            .and_then(Value::as_str)
            .map(str::trim)
            .is_some_and(|e| !e.is_empty());
        let item_converged_ok = policy.auto_review_mode != AutoReviewMode::Off
            && prior_guard_fix_rounds == 0
            && !has_other_blocking
            && eval_ctx
                .req_item_error
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
            && !is_session_lifecycle_close_outcome(outcome)
            && !outcome_destroyed
            && !outcome_error
            && !matches!(stop_reason.as_str(), "cancelled" | "error")
            && matches!(
                eval_ctx.req_item_status,
                Some(TaskItemStatus::Completed) | Some(TaskItemStatus::SessionIdle)
            )
            && trigger_item_matches_converged_commit_status(eval_ctx.req_item_status, item.status)
            && (eval_ctx.req_item_status != Some(TaskItemStatus::SessionIdle)
                || eval_ctx.req_commit_reason == CommitReason::IdleSuspend)
            && !outcome_turn_count_mismatch(
                eval_ctx.req_structured_outcome,
                item.structured_outcome.as_ref(),
            )
            && !harvest_blocks_short_circuit;
        if item_converged_ok
            && !turn_files.is_empty()
            && change_kind != Some(TurnChangeKind::Feature)
            && turn_files.iter().all(|p| {
                is_non_code_doc_path(p)
                    || is_vendored_third_party_path(p)
                    || is_release_manifest_path(p)
            })
        {
            let turn_touches_cargo = turn_files.iter().any(|p| is_cargo_file_path(p));
            let per_turn_ok = if !turn_touches_cargo {
                let non_vendor_files: Vec<String> = turn_files
                    .iter()
                    .filter(|p| !is_vendored_third_party_path(p))
                    .cloned()
                    .collect();
                collect_matching_sensitive_paths(&policy.sensitive_path_globs, &non_vendor_files)
                    .is_empty()
            } else if let (Some(n), Some(pre_commits)) =
                (node.as_ref(), eval_ctx.req_pre_commit_commits)
                && let Some(turn_snaps) = collect_live_snapshots_with_drop(
                    repo_handle,
                    git_handle,
                    transport,
                    control_advertise_url,
                    &ws,
                    n,
                    pre_commits,
                )
                .await
            {
                let turn_metrics = compute_diff_metrics(
                    &turn_snaps,
                    pre_commits,
                    outcome,
                    effective_harvest,
                    &policy,
                    eval_ctx.req_turn_changed_files,
                );
                turn_metrics.only_non_code_or_release_bump
            } else {
                false
            };
            if per_turn_ok {
                let _dispatch_guard =
                    acquire_repo_dispatch_lock(repo_handle, dispatch_locks, eval_ctx.workspace_id)
                        .await;
                if let Ok(lease) = repo_handle.acquire()
                    && let Ok(fresh_ws) = lease.get_workspace(eval_ctx.workspace_id).await
                    && (eval_ctx.req_epoch == 0 || fresh_ws.current_epoch == eval_ctx.req_epoch)
                    && (eval_ctx.req_context_revision == 0
                        || fresh_ws.context_revision <= eval_ctx.req_context_revision)
                    && (eval_ctx.req_runtime_seq == 0
                        || fresh_ws.runtime_seq <= eval_ctx.req_runtime_seq)
                    && matches!(
                        fresh_ws.status,
                        WorkspaceStatus::Idle
                            | WorkspaceStatus::Active
                            | WorkspaceStatus::Completed
                    )
                    && lease
                        .get_blocking_review_cycle(eval_ctx.workspace_id)
                        .await
                        .unwrap_or(None)
                        .is_none()
                    && let Ok(fresh_item) = lease.get_task_item(&item.item_id).await
                    && !outcome_turn_count_mismatch(
                        eval_ctx.req_structured_outcome,
                        fresh_item.structured_outcome.as_ref(),
                    )
                {
                    let _ = lease
                        .patch_task_item_structured_outcome_field(
                            &item.item_id,
                            "review_exemption",
                            serde_json::json!({
                                "reason": "docs_or_release_bump_only",
                                "baseline_advanced": false,
                                "backlog_preserved": true,
                                "turn_count": outcome_turn_count(outcome),
                            }),
                        )
                        .await;
                }
                return ReviewCommitDisposition::NotHandled;
            }
        }
    }

    let snapshots = if let Some(ref n) = node {
        collect_live_snapshots_with_drop(
            repo_handle,
            git_handle,
            transport,
            control_advertise_url,
            &ws,
            n,
            &base_commits,
        )
        .await
        .unwrap_or_else(|| fallback_snapshots_from_ws(&ws))
    } else {
        fallback_snapshots_from_ws(&ws)
    };
    let metrics = compute_diff_metrics(
        &snapshots,
        &base_commits,
        outcome,
        eval_ctx.req_turn_harvest,
        &policy,
        eval_ctx.req_turn_changed_files,
    );

    let target_commits = target_commits_from_snapshots(&snapshots);
    let current_dirty_fp = combine_dirty_fingerprint(&snapshots);
    let snapshot_already_handled = is_snapshot_already_handled_by_recent_cycle(
        &recent_cycles,
        &target_commits,
        current_dirty_fp.as_deref(),
    );

    let turn_advanced_commits = match turn_reported_data_repo_advanced(&eval_ctx) {
        Some(true) => true,
        Some(false) => {
            turn_advanced_existing_repo_commits(eval_ctx.req_pre_commit_commits, &target_commits)
        }
        None => turn_advanced_repo_commits(eval_ctx.req_pre_commit_commits, &target_commits),
    };

    let decision = evaluate_auto_review_trigger(
        &ws,
        node.is_some(),
        source_kind,
        &item,
        &eval_ctx,
        &policy,
        has_other_blocking,
        prior_guard_fix_rounds,
        snapshot_already_handled,
        turn_advanced_commits,
        &metrics,
    );

    let (tier, reasons, budget_exhausted) = match decision {
        TriggerDecision::Skip(skip_reason) => {
            let all_targets_have_explicit_base = target_commits
                .keys()
                .all(|k| base_commits.get(k).is_some_and(|v| !v.trim().is_empty()));
            if skip_reason == "docs_or_release_bump_only"
                && !has_backlog
                && !turn_changed_files_uncertain(&eval_ctx)
                && snapshots.iter().all(|s| s.dirty_count == 0)
                && all_targets_have_explicit_base
                && target_commits != base_commits
                && !target_commits.is_empty()
            {
                let _dispatch_guard =
                    acquire_repo_dispatch_lock(repo_handle, dispatch_locks, eval_ctx.workspace_id)
                        .await;
                if let Ok(lease) = repo_handle.acquire()
                    && let Ok(fresh_ws) = lease.get_workspace(eval_ctx.workspace_id).await
                    && (eval_ctx.req_epoch == 0 || fresh_ws.current_epoch == eval_ctx.req_epoch)
                    && (eval_ctx.req_context_revision == 0
                        || fresh_ws.context_revision <= eval_ctx.req_context_revision)
                    && (eval_ctx.req_runtime_seq == 0
                        || fresh_ws.runtime_seq <= eval_ctx.req_runtime_seq)
                    && matches!(
                        fresh_ws.status,
                        WorkspaceStatus::Idle
                            | WorkspaceStatus::Active
                            | WorkspaceStatus::Completed
                    )
                    && lease
                        .get_blocking_review_cycle(eval_ctx.workspace_id)
                        .await
                        .unwrap_or(None)
                        .is_none()
                {
                    let advanced = lease
                        .advance_workspace_reviewed_commits(eval_ctx.workspace_id, &target_commits)
                        .await
                        .unwrap_or(false);
                    let _ = lease
                        .patch_task_item_structured_outcome_field(
                            &item.item_id,
                            "review_exemption",
                            serde_json::json!({
                                "reason": "docs_or_release_bump_only",
                                "baseline_advanced": advanced,
                                "target_commits": target_commits,
                                "turn_count": outcome_turn_count(outcome),
                            }),
                        )
                        .await;
                }
            }
            return ReviewCommitDisposition::NotHandled;
        }
        TriggerDecision::EscalateBudgetExhausted { tier, reasons } => (tier, reasons, true),
        TriggerDecision::Trigger { tier, reasons } => (tier, reasons, false),
    };

    let now_str = Utc::now().to_rfc3339();
    let cycle_id = format!(
        "RCY-{}",
        Uuid::new_v4().simple().to_string()[..12].to_uppercase()
    );
    let session_key = item
        .acp_driver_config()
        .and_then(|c| c.session_key)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "main".to_string());
    let max_rem = policy
        .max_review_fix_rounds
        .min(taskflow_proto::GOVERNANCE_MAX_REVIEW_FIX_ROUNDS_LIMIT);
    let max_tot = policy
        .max_total_auto_rounds
        .min(taskflow_proto::GOVERNANCE_MAX_TOTAL_AUTO_ROUNDS_LIMIT);
    let cycle = WorkspaceReviewCycle {
                cycle_id: cycle_id.clone(),
                workspace_id: ws.workspace_id.clone(),
                source_kind,
                source_task_id: item.task_id.clone(),
                source_item_id: item.item_id.clone(),
                source_session_key: session_key,
                source_draft_id,
                status: if budget_exhausted {
                    WorkspaceReviewCycleStatus::AwaitingHuman
                } else {
                    WorkspaceReviewCycleStatus::PendingReview
                },
                trigger_tier: tier,
                trigger_reasons: reasons.clone(),
                review_base_commits: base_commits.clone(),
                review_target_commits: target_commits.clone(),
                dirty_fingerprint_before: current_dirty_fp,
                current_review_item_id: None,
                current_review_session_key: None,
                current_remediate_item_id: None,
                remediate_round: 0,
                max_remediate_rounds: max_rem,
                total_auto_rounds_used: prior_guard_fix_rounds,
                max_total_auto_rounds: max_tot,
                last_verdict: None,
                last_p0_count: 0,
                last_p1_count: 0,
                last_p2_count: 0,
                initial_p0_count: 0,
                initial_p1_count: 0,
                initial_p2_count: 0,
                round_metrics: Vec::new(),
                findings: Vec::new(),
                escalation_reason: budget_exhausted.then(|| {
                    format!(
                        "门禁自动修复已耗尽全部联合预算 ({prior_guard_fix_rounds}/{max_tot})，直接转交人工审查"
                    )
                }),
                last_summary: None,
                supplemental_notes: vec![],
                finding_decisions: vec![],
                barrier_released: false,
                expected_epoch: ws.current_epoch,
                context_revision: ws.context_revision,
                created_at: now_str.clone(),
                updated_at: now_str,
                finished_at: None,
            };

    {
        let _dispatch_guard =
            acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
        let Ok(lease) = repo_handle.acquire() else {
            return ReviewCommitDisposition::NotHandled;
        };
        let Ok(fresh_ws) = lease.get_workspace(ctx.workspace_id).await else {
            return ReviewCommitDisposition::NotHandled;
        };
        if (eval_ctx.req_epoch > 0 && fresh_ws.current_epoch != eval_ctx.req_epoch)
            || (eval_ctx.req_context_revision > 0
                && fresh_ws.context_revision > eval_ctx.req_context_revision)
            || (eval_ctx.req_runtime_seq > 0 && fresh_ws.runtime_seq > eval_ctx.req_runtime_seq)
            || fresh_ws.assigned_node_id.is_none()
            || !matches!(
                fresh_ws.status,
                WorkspaceStatus::Idle | WorkspaceStatus::Active | WorkspaceStatus::Completed
            )
        {
            return ReviewCommitDisposition::NotHandled;
        }
        let Ok(fresh_item) = lease.get_task_item(&item.item_id).await else {
            return ReviewCommitDisposition::NotHandled;
        };
        if !trigger_item_matches_converged_commit_status(
            eval_ctx.req_item_status,
            fresh_item.status,
        ) || outcome_turn_count_mismatch(
            eval_ctx.req_structured_outcome,
            fresh_item.structured_outcome.as_ref(),
        ) {
            return ReviewCommitDisposition::NotHandled;
        }
        let fresh_policy = resolve_effective_review_policy(&lease, &fresh_ws)
            .await
            .unwrap_or_default();
        if fresh_policy.auto_review_mode == AutoReviewMode::Off {
            return ReviewCommitDisposition::NotHandled;
        }
        let fresh_other_blocking = lease
            .list_workspace_items(ctx.workspace_id)
            .await
            .map(|items| items.iter().any(|it| it.is_blocking_serial_dispatch()))
            .unwrap_or(true);
        if fresh_other_blocking {
            return ReviewCommitDisposition::NotHandled;
        }
        if lease
            .get_blocking_review_cycle(ctx.workspace_id)
            .await
            .unwrap_or(None)
            .is_some()
        {
            return ReviewCommitDisposition::BarrierHolding;
        }
        if let Err(err) = lease.create_review_cycle_if_clear(&cycle).await {
            tracing::info!(
                workspace_id = %ws.workspace_id,
                error = %err,
                "skipped review cycle creation due to concurrent barrier"
            );
            return ReviewCommitDisposition::BarrierHolding;
        }
    }

    if budget_exhausted {
        return ReviewCommitDisposition::BarrierHolding;
    }

    if let Err(err) = Box::pin(create_and_dispatch_review_item(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        ctx.workspace_id,
        &cycle_id,
        &[WorkspaceReviewCycleStatus::PendingReview],
        WorkspaceReviewCycleStatus::Reviewing,
        1,
        |latest_cycle| {
            build_readonly_review_prompt(
                &ws,
                &policy,
                source_kind,
                &source_scope_summary,
                tier,
                &reasons,
                &base_commits,
                &target_commits,
                &snapshots,
                &metrics,
                None,
                false,
                &latest_cycle.supplemental_notes,
                &latest_cycle.finding_decisions,
                current_review_decision_round(latest_cycle),
                &secrets,
            )
        },
        &snapshots,
        None,
        false,
    ))
    .await
    {
        let _dispatch_guard =
            acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ctx.workspace_id).await;
        if let Ok(lease) = repo_handle.acquire() {
            let _ = lease
                .mark_review_cycle_awaiting_human_from(
                    ctx.workspace_id,
                    &cycle_id,
                    &[WorkspaceReviewCycleStatus::PendingReview],
                    &format!("创建独立评审任务失败：{err}"),
                    None,
                    0,
                    0,
                    0,
                    Vec::new(),
                )
                .await;
        }
    }
    ReviewCommitDisposition::BarrierHolding
}

/// Control HTTP / queue-promote action: cancel an active/awaiting review cycle (optionally
/// advancing `last_reviewed_commits` when `advance_baseline=true`), interrupt/purge in-flight review
/// subsession when active, and dispatch queue.
#[allow(clippy::too_many_arguments)]
pub async fn skip_review_cycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    inflight_reclaims: Option<&crate::subsession_lifecycle::WorkspaceReclaimLocks>,
    workspace_id: &str,
    cycle_id: &str,
    reason: Option<&str>,
    advance_baseline: bool,
) -> TaskFlowResult<(WorkspaceReviewCycle, bool, bool)> {
    let pre_live_targets = if advance_baseline {
        let pre_ctx = {
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let ws = lease.get_workspace(workspace_id).await?;
            let before = lease.get_review_cycle(workspace_id, cycle_id).await?;
            if before.review_target_commits.is_empty() && !before.barrier_released {
                let node = check_node_schedulable(&lease, transport, &ws).await;
                Some((ws, before, node))
            } else {
                None
            }
        };
        if let Some((ws, before, Some(node))) = pre_ctx {
            collect_live_snapshots_with_drop(
                repo_handle,
                git_handle,
                transport,
                control_advertise_url,
                &ws,
                &node,
                &before.review_base_commits,
            )
            .await
            .map(|snaps| target_commits_from_snapshots(&snaps))
            .unwrap_or_default()
        } else {
            BTreeMap::new()
        }
    } else {
        BTreeMap::new()
    };

    let (
        cancelled,
        baseline_advanced,
        ws,
        before_status,
        prev_review_item,
        prev_rem_item,
        prev_review_sk,
    ) = {
        let _dispatch_guard =
            acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
        let lease = repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(workspace_id).await?;
        let before = lease.get_review_cycle(workspace_id, cycle_id).await?;
        let fallback_targets = target_commits_from_snapshots(&fallback_snapshots_from_ws(&ws));
        let resolved_targets = if !before.review_target_commits.is_empty() {
            before.review_target_commits.clone()
        } else if before.barrier_released {
            BTreeMap::new()
        } else if !pre_live_targets.is_empty() {
            pre_live_targets
        } else {
            fallback_targets
        };
        let advance_commits_opt =
            (advance_baseline && !resolved_targets.is_empty()).then_some(resolved_targets);
        let default_reason = if advance_commits_opt.is_some() {
            "skipped by user (baseline advanced)"
        } else {
            "skipped by user"
        };
        let (cancelled, baseline_advanced) = lease
            .cancel_review_cycle_by_user_with_baseline_commits(
                workspace_id,
                cycle_id,
                Some(reason.unwrap_or(default_reason)),
                advance_commits_opt.as_ref(),
            )
            .await?;
        (
            cancelled,
            baseline_advanced,
            ws,
            before.status,
            before.current_review_item_id,
            before.current_remediate_item_id,
            before.current_review_session_key,
        )
    };

    if matches!(
        before_status,
        WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying
    ) && let Some(item_id) = prev_review_item.as_deref()
    {
        interrupt_agent_item_best_effort(transport, &ws, item_id).await;
    }
    if before_status == WorkspaceReviewCycleStatus::Remediating
        && let Some(item_id) = prev_rem_item.as_deref()
    {
        interrupt_agent_item_best_effort(transport, &ws, item_id).await;
    }
    if let Some(ref sk) = prev_review_sk {
        purge_review_subsession_best_effort(transport, &ws, sk).await;
    }

    {
        let _dispatch_guard =
            acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
        if let Ok(lease) = repo_handle.acquire() {
            if let Some(ref rev_id) = prev_review_item
                && let Ok(it) = lease.get_task_item(rev_id).await
                && matches!(
                    it.status,
                    TaskItemStatus::Pending
                        | TaskItemStatus::Ready
                        | TaskItemStatus::Running
                        | TaskItemStatus::AwaitingInput
                        | TaskItemStatus::SessionIdle
                        | TaskItemStatus::Paused
                        | TaskItemStatus::Failed
                )
            {
                let _ = lease
                    .apply_task_item_action(
                        rev_id,
                        TaskItemAction::Skip,
                        Some("review cycle skipped by user"),
                    )
                    .await;
            }
            if let Some(ref rem_id) = prev_rem_item
                && let Ok(it) = lease.get_task_item(rem_id).await
                && !it.is_multiturn_acp()
                && matches!(
                    it.status,
                    TaskItemStatus::Pending
                        | TaskItemStatus::Ready
                        | TaskItemStatus::Running
                        | TaskItemStatus::AwaitingInput
                        | TaskItemStatus::Paused
                        | TaskItemStatus::Failed
                )
            {
                let _ = lease
                    .apply_task_item_action(
                        rem_id,
                        TaskItemAction::Skip,
                        Some("review cycle skipped by user"),
                    )
                    .await;
            }
            if let Some(ref rev_id) = prev_review_item {
                lease.clear_pre_checkpoint_settlement_if_matching(workspace_id, Some(rev_id), None);
            }
            if let Some(ref rem_id) = prev_rem_item {
                lease.clear_pre_checkpoint_settlement_if_matching(workspace_id, Some(rem_id), None);
            }
        }
    }

    if let Ok(lease) = repo_handle.acquire() {
        let _ = lease
            .wait_workspace_post_turn_closure_clear(workspace_id, Duration::from_secs(5))
            .await;
    }
    Box::pin(replay_deferred_post_commit_for_review_cycle_source(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        inflight_reclaims,
        workspace_id,
        &cancelled.source_item_id,
        false,
    ))
    .await;

    let dispatched = Box::pin(dispatch_next_runnable_item_inner(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        workspace_id,
        None,
        false,
    ))
    .await
    .is_ok_and(|d| d == crate::state_ledger::DispatchAttempt::Dispatched);

    Ok((cancelled, dispatched, baseline_advanced))
}

/// Control HTTP action: release the queue barrier while leaving an `AWAITING_HUMAN` cycle
/// and its findings preserved (`last_reviewed_commits` untouched).
#[allow(clippy::too_many_arguments)]
pub async fn release_review_cycle_queue(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    inflight_reclaims: Option<&crate::subsession_lifecycle::WorkspaceReclaimLocks>,
    workspace_id: &str,
    cycle_id: &str,
) -> TaskFlowResult<(WorkspaceReviewCycle, bool)> {
    let released = {
        let _dispatch_guard =
            acquire_repo_dispatch_lock(repo_handle, dispatch_locks, workspace_id).await;
        let lease = repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .release_review_cycle_barrier(workspace_id, cycle_id)
            .await?
    };

    if let Ok(lease) = repo_handle.acquire() {
        let _ = lease
            .wait_workspace_post_turn_closure_clear(workspace_id, Duration::from_secs(5))
            .await;
    }
    Box::pin(replay_deferred_post_commit_for_review_cycle_source(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        inflight_reclaims,
        workspace_id,
        &released.source_item_id,
        false,
    ))
    .await;

    let dispatched = Box::pin(dispatch_next_runnable_item_inner(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        workspace_id,
        None,
        false,
    ))
    .await
    .is_ok_and(|d| d == crate::state_ledger::DispatchAttempt::Dispatched);

    Ok((released, dispatched))
}

/// Control HTTP action: explicitly authorize auto-remediation on an `AWAITING_HUMAN` cycle.
#[allow(clippy::too_many_arguments)]
pub async fn manual_remediate_review_cycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    cycle_id: &str,
    scope: Option<AutoRemediateMode>,
    user_note: Option<&str>,
) -> TaskFlowResult<(WorkspaceReviewCycle, bool)> {
    if scope == Some(AutoRemediateMode::Off) {
        return Err(TaskFlowError::InvalidRequest(
            "scope=OFF cannot trigger manual review remediation".into(),
        ));
    }

    let _eval_gate_guard = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (acquired, closure_busy) = {
                let lease = repo_handle
                    .acquire()
                    .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                if lease.is_pre_checkpoint_settlement_in_flight(workspace_id)
                    || lease.is_post_commit_closure_in_flight(workspace_id)
                {
                    (None, true)
                } else if let Some(guard) = lease.try_acquire_review_eval_gate_if_idle(workspace_id)
                {
                    if lease.is_pre_checkpoint_settlement_in_flight(workspace_id)
                        || lease.is_post_commit_closure_in_flight(workspace_id)
                    {
                        drop(guard);
                        (None, true)
                    } else {
                        (Some(guard), false)
                    }
                } else {
                    (None, false)
                }
            };
            if let Some(guard) = acquired {
                break guard;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(TaskFlowError::Conflict(if closure_busy {
                    format!(
                        "workspace '{workspace_id}' is finalizing active task closure; retry shortly"
                    )
                } else {
                    format!(
                        "workspace '{workspace_id}' has a review lifecycle transition in progress; retry shortly"
                    )
                }));
            }
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let _ = lease
                .wait_workspace_post_turn_closure_clear(workspace_id, remaining)
                .await;
        }
    };

    let eff_scope = {
        let lease = repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(workspace_id).await?;
        if matches!(
            ws.status,
            WorkspaceStatus::Paused
                | WorkspaceStatus::Blocked
                | WorkspaceStatus::Migrating
                | WorkspaceStatus::Unbound
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' status '{}' cannot trigger remediation",
                ws.status.as_str()
            )));
        }
        if lease.is_pre_checkpoint_settlement_in_flight(workspace_id) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' is finalizing active task closure; retry shortly"
            )));
        }
        let items = lease.list_workspace_items(workspace_id).await?;
        if let Some(blocking_it) = items.iter().find(|it| it.is_blocking_serial_dispatch()) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' has active running/awaiting_input item '{}' ({}, status={}); retry when idle",
                blocking_it.item_id,
                blocking_it.name,
                blocking_it.status.as_str()
            )));
        }
        let cycle = lease.get_review_cycle(workspace_id, cycle_id).await?;
        if cycle.status != WorkspaceReviewCycleStatus::AwaitingHuman {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' is {}, expected AWAITING_HUMAN",
                cycle.status.as_str()
            )));
        }
        if cycle.source_kind == WorkspaceReviewSourceKind::ConsoleMultiturn
            && let Ok(src_item) = lease.get_task_item(&cycle.source_item_id).await
            && src_item.is_multiturn_acp()
            && src_item.status != TaskItemStatus::SessionIdle
        {
            return Err(TaskFlowError::Conflict(format!(
                "console multiturn source item '{}' is {}, expected SessionIdle",
                src_item.item_id,
                src_item.status.as_str()
            )));
        }
        if check_node_schedulable(&lease, transport, &ws)
            .await
            .is_none()
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' hosting node is offline or busy"
            )));
        }
        let policy = resolve_effective_review_policy(&lease, &ws).await?;
        let chosen = scope.unwrap_or(match policy.auto_remediate_mode {
            AutoRemediateMode::Off => AutoRemediateMode::BlockingOnly,
            other => other,
        });
        let sel = select_findings_for_remediation(&cycle, &policy, chosen);
        if sel.to_remediate.is_empty()
            && cycle.supplemental_notes.is_empty()
            && user_note.map(str::trim).unwrap_or("").is_empty()
        {
            let msg = if !sel.dismissed.is_empty() {
                "all blocking findings have been dismissed; no remediation needed — skip and advance baseline instead"
            } else {
                "review cycle has no matching findings for scope and no user_note to remediate"
            };
            return Err(TaskFlowError::InvalidRequest(msg.into()));
        }
        if let Some(clean_note) = user_note.map(str::trim).filter(|s| !s.is_empty()) {
            let secrets = load_workspace_redaction_secrets(&lease, workspace_id).await;
            let redacted_check =
                redact_field(clean_note, MAX_REVIEW_SUPPLEMENTAL_NOTE_BYTES, &secrets);
            let should_persist = cycle
                .supplemental_notes
                .last()
                .is_none_or(|n| n.content.trim() != redacted_check.trim());
            if should_persist
                && let Ok(note_rec) = prepare_redacted_review_supplemental_note(
                    clean_note,
                    Vec::new(),
                    cycle.status,
                    &secrets,
                )
            {
                let _ = lease
                    .append_review_cycle_supplemental_note(workspace_id, cycle_id, note_rec)
                    .await;
            }
        }
        chosen
    };

    let started = Box::pin(dispatch_review_remediation(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        workspace_id,
        cycle_id,
        &[WorkspaceReviewCycleStatus::AwaitingHuman],
        eff_scope,
        user_note,
    ))
    .await?;

    let updated = {
        let lease = repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_review_cycle(workspace_id, cycle_id).await?
    };
    Ok((updated, started))
}

/// Control HTTP action: re-dispatch an independent read-only review subsession on an
/// `AWAITING_HUMAN` cycle (especially when an earlier review aborted without a structured verdict).
#[allow(clippy::too_many_arguments)]
pub async fn manual_retry_review_cycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    workspace_id: &str,
    cycle_id: &str,
    user_note: Option<&str>,
) -> TaskFlowResult<(WorkspaceReviewCycle, bool)> {
    let _eval_gate_guard = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (acquired, closure_busy) = {
                let lease = repo_handle
                    .acquire()
                    .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
                if lease.is_pre_checkpoint_settlement_in_flight(workspace_id)
                    || lease.is_post_commit_closure_in_flight(workspace_id)
                {
                    (None, true)
                } else if let Some(guard) = lease.try_acquire_review_eval_gate_if_idle(workspace_id)
                {
                    if lease.is_pre_checkpoint_settlement_in_flight(workspace_id)
                        || lease.is_post_commit_closure_in_flight(workspace_id)
                    {
                        drop(guard);
                        (None, true)
                    } else {
                        (Some(guard), false)
                    }
                } else {
                    (None, false)
                }
            };
            if let Some(guard) = acquired {
                break guard;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(TaskFlowError::Conflict(if closure_busy {
                    format!(
                        "workspace '{workspace_id}' is finalizing active task closure; retry shortly"
                    )
                } else {
                    format!(
                        "workspace '{workspace_id}' has a review lifecycle transition in progress; retry shortly"
                    )
                }));
            }
            let lease = repo_handle
                .acquire()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
            let _ = lease
                .wait_workspace_post_turn_closure_clear(workspace_id, remaining)
                .await;
        }
    };

    let (ws, node, cycle, policy, secrets, source_item_opt, scope_summary, pending_note_opt) = {
        let lease = repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(workspace_id).await?;
        if matches!(
            ws.status,
            WorkspaceStatus::Paused
                | WorkspaceStatus::Blocked
                | WorkspaceStatus::Migrating
                | WorkspaceStatus::Unbound
        ) || ws.assigned_node_id.is_none()
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' status '{}' (node={:?}) cannot retry review",
                ws.status.as_str(),
                ws.assigned_node_id
            )));
        }
        if lease.is_pre_checkpoint_settlement_in_flight(workspace_id) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' is finalizing active task closure; retry shortly"
            )));
        }
        let items = lease.list_workspace_items(workspace_id).await?;
        if let Some(blocking_it) = items.iter().find(|it| it.is_blocking_serial_dispatch()) {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' has active running/awaiting_input item '{}' ({}, status={}); retry when idle",
                blocking_it.item_id,
                blocking_it.name,
                blocking_it.status.as_str()
            )));
        }
        let cycle = lease.get_review_cycle(workspace_id, cycle_id).await?;
        if cycle.status != WorkspaceReviewCycleStatus::AwaitingHuman {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' is {}, expected AWAITING_HUMAN",
                cycle.status.as_str()
            )));
        }
        if let Some(other) = lease.get_blocking_review_cycle(workspace_id).await?
            && other.cycle_id != cycle_id
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' already has blocking review cycle '{}'",
                other.cycle_id
            )));
        }
        let source_item_opt = lease.get_task_item(&cycle.source_item_id).await.ok();
        if cycle.source_kind == WorkspaceReviewSourceKind::ConsoleMultiturn
            && let Some(ref src_item) = source_item_opt
            && src_item.is_multiturn_acp()
            && src_item.status != TaskItemStatus::SessionIdle
        {
            return Err(TaskFlowError::Conflict(format!(
                "console multiturn source item '{}' is {}, expected SessionIdle",
                src_item.item_id,
                src_item.status.as_str()
            )));
        }
        let Some(node) = check_node_schedulable(&lease, transport, &ws).await else {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{workspace_id}' hosting node is offline or busy"
            )));
        };
        let policy = resolve_effective_review_policy(&lease, &ws).await?;
        let secrets = load_workspace_redaction_secrets(&lease, workspace_id).await;
        let pending_note_opt =
            if let Some(clean_note) = user_note.map(str::trim).filter(|s| !s.is_empty()) {
                let redacted_check =
                    redact_field(clean_note, MAX_REVIEW_SUPPLEMENTAL_NOTE_BYTES, &secrets);
                let should_persist = cycle
                    .supplemental_notes
                    .last()
                    .is_none_or(|n| n.content.trim() != redacted_check.trim());
                if should_persist {
                    Some(prepare_redacted_review_supplemental_note(
                        clean_note,
                        Vec::new(),
                        cycle.status,
                        &secrets,
                    )?)
                } else {
                    None
                }
            } else {
                None
            };
        let scope_summary = if let Some(ref src_item) = source_item_opt {
            load_source_scope_summary(&lease, (src_item, cycle.source_draft_id.as_deref())).await
        } else {
            String::new()
        };
        (
            ws,
            node,
            cycle,
            policy,
            secrets,
            source_item_opt,
            scope_summary,
            pending_note_opt,
        )
    };

    let Some(snapshots) = collect_live_snapshots_with_drop(
        repo_handle,
        git_handle,
        transport,
        control_advertise_url,
        &ws,
        &node,
        &cycle.review_base_commits,
    )
    .await
    else {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{workspace_id}' failed to collect live git snapshots for retry review; retry shortly"
        )));
    };
    if combine_dirty_fingerprint(&snapshots).is_none() {
        return Err(TaskFlowError::Conflict(format!(
            "workspace '{workspace_id}' live git snapshots missing dirty_fingerprint baseline; cannot safely retry review"
        )));
    }

    if let Some(ref prev_sk) = cycle.current_review_session_key {
        purge_review_subsession_best_effort(transport, &ws, prev_sk).await;
    }

    let metrics = compute_diff_metrics(
        &snapshots,
        &cycle.review_base_commits,
        source_item_opt
            .as_ref()
            .and_then(|it| it.structured_outcome.as_ref()),
        source_item_opt
            .as_ref()
            .and_then(|it| it.turn_harvest.as_ref()),
        &policy,
        &[],
    );
    let target_commits = target_commits_from_snapshots(&snapshots);
    let target_status = if cycle.remediate_round > 0 && cycle.last_verdict.is_some() {
        WorkspaceReviewCycleStatus::Reverifying
    } else {
        WorkspaceReviewCycleStatus::Reviewing
    };
    let round = cycle.remediate_round.saturating_add(1).max(1);
    let reverify_scope_frozen = false;
    let started = Box::pin(create_and_dispatch_review_item(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        workspace_id,
        cycle_id,
        &[WorkspaceReviewCycleStatus::AwaitingHuman],
        target_status,
        round,
        |latest_cycle| {
            let prior_findings =
                (!latest_cycle.findings.is_empty()).then_some(latest_cycle.findings.as_slice());
            build_readonly_review_prompt(
                &ws,
                &policy,
                latest_cycle.source_kind,
                &scope_summary,
                latest_cycle.trigger_tier,
                &latest_cycle.trigger_reasons,
                &latest_cycle.review_base_commits,
                &target_commits,
                &snapshots,
                &metrics,
                prior_findings,
                reverify_scope_frozen,
                &latest_cycle.supplemental_notes,
                &latest_cycle.finding_decisions,
                current_review_decision_round(latest_cycle),
                &secrets,
            )
        },
        &snapshots,
        pending_note_opt,
        false,
    ))
    .await?;

    let updated = {
        let lease = repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease.get_review_cycle(workspace_id, cycle_id).await?
    };
    Ok((updated, started))
}

fn cycle_age_secs(updated_at: &str) -> i64 {
    DateTime::parse_from_rfc3339(updated_at.trim())
        .map(|dt| (Utc::now() - dt.with_timezone(&Utc)).num_seconds().max(0))
        .unwrap_or(0)
}

fn is_recent_rfc3339(ts: &str, now_utc: DateTime<Utc>) -> bool {
    DateTime::parse_from_rfc3339(ts.trim())
        .map(|dt| {
            (now_utc - dt.with_timezone(&Utc)).num_seconds().max(0)
                <= REVIEW_LIVE_ACTIVITY_STALE_SECS
        })
        .unwrap_or(false)
}

pub fn snapshot_confirms_review_item_live(
    snapshot: &HostedWorkspaceSnapshot,
    expected_epoch: i64,
    tracked_item_id: &str,
    expected_session_key: Option<&str>,
    now_utc: DateTime<Utc>,
) -> bool {
    if snapshot.epoch != expected_epoch {
        return false;
    }
    let awaiting_input_on_tracked_item = snapshot.workspace_status
        == WorkspaceStatus::AwaitingInput
        && matches!(
            snapshot.items_runtime_summary.get(tracked_item_id),
            Some((TaskItemStatus::AwaitingInput, _))
        )
        && (snapshot.active_item_id.as_deref() == Some(tracked_item_id)
            || snapshot
                .pending_interaction
                .as_ref()
                .is_some_and(|p| p.item_id == tracked_item_id));
    if awaiting_input_on_tracked_item {
        return true;
    }
    let mut matched_any_session = false;
    for s in &snapshot.sessions {
        let matches_target = match s.active_item_id.as_deref() {
            Some(aid) => aid == tracked_item_id,
            None => expected_session_key.is_some_and(|sk| s.session_key == sk),
        };
        if !matches_target {
            continue;
        }
        matched_any_session = true;
        if !s.status.eq_ignore_ascii_case("RUNNING") {
            continue;
        }
        let session_ts = s.last_activity_at.trim();
        let active_recently = if !session_ts.is_empty() {
            is_recent_rfc3339(session_ts, now_utc)
        } else {
            is_recent_rfc3339(&snapshot.last_activity_at, now_utc)
        };
        if active_recently {
            return true;
        }
    }
    if matched_any_session {
        return false;
    }
    let item_running = snapshot.active_item_id.as_deref() == Some(tracked_item_id)
        || matches!(
            snapshot.items_runtime_summary.get(tracked_item_id),
            Some((TaskItemStatus::Running | TaskItemStatus::AwaitingInput, _))
        );
    item_running && is_recent_rfc3339(&snapshot.last_activity_at, now_utc)
}

async fn probe_review_item_live_on_agent(
    transport: &AgentTransport,
    ws: &Workspace,
    tracked_item_id: &str,
    expected_session_key: Option<&str>,
) -> bool {
    let Some(ref node_id) = ws.assigned_node_id else {
        return false;
    };
    let path = format!("/agent/v1/workspaces/{}/runtime", ws.workspace_id);
    let Ok(resp) = transport
        .get(
            node_id,
            &path,
            &[("tail_lines", "1")],
            Some(Duration::from_secs(REVIEW_RUNTIME_PROBE_TIMEOUT_SECS)),
        )
        .await
    else {
        return false;
    };
    if !resp.status().is_success() {
        return false;
    }
    let Ok(snapshot) = resp.json::<HostedWorkspaceSnapshot>().await else {
        return false;
    };
    snapshot_confirms_review_item_live(
        &snapshot,
        ws.current_epoch,
        tracked_item_id,
        expected_session_key,
        Utc::now(),
    )
}

#[allow(clippy::too_many_arguments)]
async fn escalate_stalled_review_cycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    ws: &Workspace,
    cycle: &WorkspaceReviewCycle,
    reason: &str,
    active_item_opt: Option<&TaskItem>,
    item_skip_reason: Option<&str>,
    purge_session_key: Option<&str>,
) -> bool {
    escalate_stalled_review_cycle_with_options(
        repo_handle,
        dispatch_locks,
        transport,
        ws,
        cycle,
        reason,
        active_item_opt,
        item_skip_reason,
        purge_session_key,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn escalate_stalled_review_cycle_with_options(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    ws: &Workspace,
    cycle: &WorkspaceReviewCycle,
    reason: &str,
    active_item_opt: Option<&TaskItem>,
    item_skip_reason: Option<&str>,
    purge_session_key: Option<&str>,
    rollback_rounds: Option<(u8, u8)>,
) -> bool {
    let ws_id = ws.workspace_id.as_str();
    let expected_status = cycle.status;
    let cycle_id = cycle.cycle_id.as_str();
    let transitioned = {
        let _dispatch_guard = acquire_repo_dispatch_lock(repo_handle, dispatch_locks, ws_id).await;
        let Ok(lease) = repo_handle.acquire() else {
            return false;
        };
        if lease.is_workspace_post_turn_closure_in_flight(ws_id) {
            return false;
        }
        let Ok(fresh_ws) = lease.get_workspace(ws_id).await else {
            return false;
        };
        if fresh_ws
            .assigned_node_id
            .as_deref()
            .is_some_and(|nid| lease.is_workspace_pause_quiescing_any(nid, ws_id))
        {
            return false;
        }
        if fresh_ws.current_epoch != ws.current_epoch || fresh_ws.status != ws.status {
            return false;
        }
        let Ok(fresh_cycle) = lease.get_review_cycle(ws_id, cycle_id).await else {
            return false;
        };
        if fresh_cycle.status != expected_status
            || fresh_cycle.remediate_round != cycle.remediate_round
            || fresh_cycle.updated_at != cycle.updated_at
        {
            return false;
        }
        if let Some(exp_it) = active_item_opt {
            let Ok(fresh_it) = lease.get_task_item(&exp_it.item_id).await else {
                return false;
            };
            if fresh_it.status != exp_it.status || fresh_it.updated_at != exp_it.updated_at {
                return false;
            }
        }
        let ok = if let Some((rb_rem_round, rb_total_auto)) = rollback_rounds {
            lease
                .transition_review_cycle_status_checked(
                    ws_id,
                    cycle_id,
                    &[expected_status],
                    taskflow_storage::ReviewCycleTransitionPatch {
                        next_status: Some(WorkspaceReviewCycleStatus::AwaitingHuman),
                        current_remediate_item_id: Some(None),
                        remediate_round: Some(rb_rem_round),
                        total_auto_rounds_used: Some(rb_total_auto),
                        last_verdict: Some(fresh_cycle.last_verdict),
                        last_p0_count: Some(fresh_cycle.last_p0_count),
                        last_p1_count: Some(fresh_cycle.last_p1_count),
                        last_p2_count: Some(fresh_cycle.last_p2_count),
                        findings: Some(fresh_cycle.findings),
                        escalation_reason: Some(Some(reason.trim().to_string())),
                        barrier_released: Some(false),
                        ..Default::default()
                    },
                )
                .await
                .is_ok()
        } else {
            lease
                .mark_review_cycle_awaiting_human_from(
                    ws_id,
                    cycle_id,
                    &[expected_status],
                    reason,
                    fresh_cycle.last_verdict,
                    fresh_cycle.last_p0_count,
                    fresh_cycle.last_p1_count,
                    fresh_cycle.last_p2_count,
                    fresh_cycle.findings,
                )
                .await
                .is_ok()
        };
        if ok && let (Some(skip_reason), Some(active_it)) = (item_skip_reason, active_item_opt) {
            skip_system_review_item_if_needed(&lease, &active_it.item_id, skip_reason).await;
        }
        ok
    };
    if transitioned {
        let r_low = reason.to_ascii_lowercase();
        let reason_class = if r_low.contains("timeout") || r_low.contains("超时") {
            "soft_timeout"
        } else if r_low.contains("offline")
            || r_low.contains("unreachable")
            || r_low.contains("离线")
        {
            "node_offline"
        } else if r_low.contains("paused") || r_low.contains("blocked") || r_low.contains("暂停")
        {
            "workspace_paused"
        } else if r_low.contains("stall") || r_low.contains("停滞") {
            "item_stalled"
        } else {
            "other"
        };
        transport.notify_review_stall(reason_class);
        clear_reconnect_defer_tracking(cycle_id);
        if !matches!(
            ws.status,
            WorkspaceStatus::Paused | WorkspaceStatus::Blocked
        ) && matches!(
            expected_status,
            WorkspaceReviewCycleStatus::Reviewing
                | WorkspaceReviewCycleStatus::Reverifying
                | WorkspaceReviewCycleStatus::Remediating
        ) && let Some(active_it) = active_item_opt
            && matches!(
                active_it.status,
                TaskItemStatus::Running | TaskItemStatus::AwaitingInput
            )
        {
            interrupt_agent_item_best_effort(transport, ws, &active_it.item_id).await;
        }
        if let Some(sk) = purge_session_key {
            purge_review_subsession_best_effort(transport, ws, sk).await;
        }
    }
    transitioned
}

fn item_outcome_matches_active_remediation(item: &TaskItem, cycle: &WorkspaceReviewCycle) -> bool {
    let Some(val) = item
        .structured_outcome
        .as_ref()
        .and_then(|v| v.get("review_auto_fix"))
    else {
        return false;
    };
    let Ok(meta) = serde_json::from_value::<ReviewAutoFixMeta>(val.clone()) else {
        return false;
    };
    meta.cycle_id == cycle.cycle_id && meta.round == cycle.remediate_round
}

fn is_remediation_item_completed_for_cycle(item: &TaskItem, cycle: &WorkspaceReviewCycle) -> bool {
    (item.status == TaskItemStatus::Completed
        || (item.is_multiturn_acp() && item.status == TaskItemStatus::SessionIdle))
        && item_outcome_matches_active_remediation(item, cycle)
}

fn is_fresh_node_quiesce_for_cycle(
    latest: Option<&taskflow_storage::LatestWorkspaceStateCommit>,
    current_epoch: i64,
    cycle_updated_at: &str,
) -> bool {
    let Some(meta) = latest else {
        return false;
    };
    if meta.commit_reason != CommitReason::NodeQuiesce || meta.epoch != current_epoch {
        return false;
    }
    let Ok(committed_dt) = chrono::DateTime::parse_from_rfc3339(&meta.committed_at) else {
        return false;
    };
    let Ok(cycle_updated_dt) = chrono::DateTime::parse_from_rfc3339(cycle_updated_at) else {
        return false;
    };
    let committed_utc = committed_dt.with_timezone(&Utc);
    let cycle_updated_utc = cycle_updated_dt.with_timezone(&Utc);
    // `authoritative_workspace_states.committed_at` is written with whole-second precision
    // (`now_utc_str()`), while `cycle.updated_at` may carry sub-second precision from
    // `Utc::now().to_rfc3339()`. Normalize to whole seconds in that mixed-precision case
    // so a NodeQuiesce committed in the same second as `cycle.updated_at` is not misclassified
    // as stale due to sub-second truncation.
    if committed_utc.timestamp_subsec_nanos() == 0 && cycle_updated_utc.timestamp_subsec_nanos() > 0
    {
        committed_utc.timestamp() >= cycle_updated_utc.timestamp()
    } else {
        committed_utc >= cycle_updated_utc
    }
}

/// Crash / restart self-healing sweep for `WorkspaceReviewCycle` barriers.
pub async fn recover_stalled_review_cycles(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    inflight_reclaims: Option<&crate::subsession_lifecycle::WorkspaceReclaimLocks>,
) {
    let cycles = {
        let Ok(lease) = repo_handle.acquire() else {
            return;
        };
        lease
            .list_all_in_flight_review_cycles()
            .await
            .unwrap_or_default()
    };

    for cycle in cycles {
        let ws_id = cycle.workspace_id.as_str();
        let (ws_opt, active_item_opt, node_ok, node_reconnecting) = {
            let Ok(lease) = repo_handle.acquire() else {
                continue;
            };
            if lease.is_workspace_post_turn_closure_in_flight(ws_id) {
                continue;
            }
            let ws_res = lease.get_workspace(ws_id).await;
            let Ok(ws) = ws_res else {
                let _ = lease
                    .fail_review_cycle_from(
                        ws_id,
                        &cycle.cycle_id,
                        &[cycle.status],
                        "workspace deleted during review cycle",
                    )
                    .await;
                continue;
            };
            if ws
                .assigned_node_id
                .as_deref()
                .is_some_and(|nid| lease.is_workspace_pause_quiescing_any(nid, ws_id))
            {
                continue;
            }
            let tracked_id = match cycle.status {
                WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying => {
                    cycle.current_review_item_id.as_deref()
                }
                WorkspaceReviewCycleStatus::Remediating => {
                    cycle.current_remediate_item_id.as_deref()
                }
                _ => None,
            };
            let tracked_item = match tracked_id {
                Some(id) => lease.get_task_item(id).await.ok(),
                None => None,
            };
            let node_ok = check_node_schedulable(&lease, transport, &ws)
                .await
                .is_some();
            let node_reconnecting = if node_ok {
                false
            } else {
                is_assigned_node_transiently_reconnecting(&lease, &ws).await
            };
            (ws, tracked_item, node_ok, node_reconnecting)
        };

        if matches!(
            ws_opt.status,
            WorkspaceStatus::Paused | WorkspaceStatus::Blocked
        ) {
            clear_reconnect_defer_tracking(&cycle.cycle_id);
            let is_node_quiesce_pause = if ws_opt.status == WorkspaceStatus::Paused
                && let Ok(lease) = repo_handle.acquire()
            {
                let latest = lease
                    .get_latest_workspace_state_commit_meta(ws_id)
                    .await
                    .ok()
                    .flatten();
                is_fresh_node_quiesce_for_cycle(
                    latest.as_ref(),
                    ws_opt.current_epoch,
                    &cycle.updated_at,
                )
            } else {
                false
            };
            let preserve_review_on_quiesce = is_node_quiesce_pause
                && matches!(
                    cycle.status,
                    WorkspaceReviewCycleStatus::PendingRemediate
                        | WorkspaceReviewCycleStatus::Remediating
                );
            let rem_completed_matching = active_item_opt
                .as_ref()
                .is_some_and(|it| is_remediation_item_completed_for_cycle(it, &cycle));
            let rollback_rounds = if is_node_quiesce_pause
                && cycle.status == WorkspaceReviewCycleStatus::Remediating
                && !rem_completed_matching
            {
                Some((
                    cycle.remediate_round.saturating_sub(1),
                    cycle.total_auto_rounds_used.saturating_sub(1),
                ))
            } else {
                None
            };
            let reason = if preserve_review_on_quiesce {
                if rollback_rounds.is_some() {
                    "节点优雅静默/升级（NODE_QUIESCE）中断了本轮收口，已回退未完成轮次并保留评审上下文，恢复工作区后可继续收口".to_string()
                } else {
                    "节点优雅静默/升级（NODE_QUIESCE）暂停了工作区，已保留评审上下文，恢复工作区后可继续收口".to_string()
                }
            } else {
                format!(
                    "工作区处于 {} 状态，暂停自动评审并等待人工处理",
                    ws_opt.status.as_str()
                )
            };
            let skip_reason = active_item_opt.as_ref().and_then(|it| {
                (!it.is_multiturn_acp()
                    && matches!(it.exec_type.as_str(), "ACP_REVIEW" | "ACP_REVIEW_REMEDIATE"))
                .then_some("stalled/failed system review item skipped on Blocked/Paused escalation")
            });
            let purge_sk = if preserve_review_on_quiesce {
                None
            } else {
                matches!(
                    cycle.status,
                    WorkspaceReviewCycleStatus::Reviewing
                        | WorkspaceReviewCycleStatus::Reverifying
                        | WorkspaceReviewCycleStatus::PendingRemediate
                        | WorkspaceReviewCycleStatus::Remediating
                )
                .then(|| cycle.current_review_session_key.as_deref())
                .flatten()
            };
            escalate_stalled_review_cycle_with_options(
                repo_handle,
                dispatch_locks,
                transport,
                &ws_opt,
                &cycle,
                &reason,
                active_item_opt.as_ref(),
                skip_reason,
                purge_sk,
                rollback_rounds,
            )
            .await;
            continue;
        }

        let age = cycle_age_secs(&cycle.updated_at);
        let item_age = active_item_opt
            .as_ref()
            .map(|it| cycle_age_secs(&it.updated_at))
            .unwrap_or(age);
        let defer_reconnect = if node_ok {
            clear_reconnect_defer_tracking(&cycle.cycle_id);
            false
        } else {
            within_reconnect_defer_grace(&cycle.cycle_id, age, node_reconnecting)
        };

        match cycle.status {
            WorkspaceReviewCycleStatus::PendingReview => {
                if !defer_reconnect && (age >= REVIEW_STALL_GRACE_SECS || !node_ok) {
                    escalate_stalled_review_cycle(
                        repo_handle,
                        dispatch_locks,
                        transport,
                        &ws_opt,
                        &cycle,
                        "PENDING_REVIEW 超时未拉起评审子会话，转为人工确认",
                        None,
                        None,
                        None,
                    )
                    .await;
                }
            }
            WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying => {
                Box::pin(recover_stalled_reviewing_cycle(
                    repo_handle,
                    git_handle,
                    dispatch_locks,
                    transport,
                    control_advertise_url,
                    ws_id,
                    &cycle,
                    &ws_opt,
                    active_item_opt.as_ref(),
                    node_ok,
                    age,
                    item_age,
                    defer_reconnect,
                    inflight_reclaims,
                ))
                .await;
            }
            WorkspaceReviewCycleStatus::PendingRemediate
            | WorkspaceReviewCycleStatus::Remediating => {
                let replay = Box::pin(recover_stalled_remediating_cycle(
                    repo_handle,
                    git_handle,
                    dispatch_locks,
                    transport,
                    control_advertise_url,
                    ws_id,
                    &cycle,
                    &ws_opt,
                    active_item_opt.as_ref(),
                    node_ok,
                    age,
                    item_age,
                    defer_reconnect,
                ))
                .await;
                if let StalledRemediateReplay::Replay {
                    item_status,
                    commit_reason,
                } = replay
                    && let Some(it) = active_item_opt.as_ref()
                {
                    Box::pin(run_stalled_remediation_replay(
                        repo_handle,
                        git_handle,
                        dispatch_locks,
                        transport,
                        control_advertise_url,
                        ws_id,
                        &cycle,
                        &ws_opt,
                        it,
                        item_status,
                        commit_reason,
                    ))
                    .await;
                }
            }
            WorkspaceReviewCycleStatus::Passed
            | WorkspaceReviewCycleStatus::AwaitingHuman
            | WorkspaceReviewCycleStatus::CancelledByUser
            | WorkspaceReviewCycleStatus::Failed => {}
        }
        record_review_recovery_cycle_scan(&cycle.cycle_id);
    }
}

#[allow(clippy::too_many_arguments)]
async fn recover_stalled_reviewing_cycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ws_id: &str,
    cycle: &WorkspaceReviewCycle,
    ws_opt: &Workspace,
    active_item_opt: Option<&TaskItem>,
    node_ok: bool,
    age: i64,
    item_age: i64,
    defer_reconnect: bool,
    inflight_reclaims: Option<&crate::subsession_lifecycle::WorkspaceReclaimLocks>,
) {
    match active_item_opt {
        Some(it)
            if matches!(it.status, TaskItemStatus::Ready | TaskItemStatus::Pending) && node_ok =>
        {
            if age >= REVIEW_STALL_GRACE_SECS {
                escalate_stalled_review_cycle(
                    repo_handle,
                    dispatch_locks,
                    transport,
                    ws_opt,
                    cycle,
                    "评审子会话就绪超时未派发，转为人工确认或跳过",
                    Some(it),
                    Some("stalled ready review item skipped on escalation"),
                    cycle.current_review_session_key.as_deref(),
                )
                .await;
            } else {
                let dispatched = matches!(
                    Box::pin(dispatch_next_runnable_item_inner(
                        repo_handle,
                        git_handle,
                        dispatch_locks,
                        transport,
                        control_advertise_url,
                        ws_id,
                        Some(&it.item_id),
                        true,
                    ))
                    .await,
                    Ok(crate::state_ledger::DispatchAttempt::Dispatched)
                );
                if !dispatched {
                    escalate_stalled_review_cycle(
                        repo_handle,
                        dispatch_locks,
                        transport,
                        ws_opt,
                        cycle,
                        "自愈重新派发独立评审子会话失败或被阻塞，转为人工确认",
                        Some(it),
                        Some("undispatched review item skipped on escalation"),
                        cycle.current_review_session_key.as_deref(),
                    )
                    .await;
                }
            }
        }
        Some(it)
            if matches!(
                it.status,
                TaskItemStatus::Running | TaskItemStatus::AwaitingInput
            ) && !node_ok
                && defer_reconnect =>
        {
            tracing::debug!(
                workspace_id = %ws_id,
                cycle_id = %cycle.cycle_id,
                "sparing running review item during bounded node reconnect grace"
            );
        }
        Some(it)
            if matches!(
                it.status,
                TaskItemStatus::Running | TaskItemStatus::AwaitingInput
            ) && node_ok =>
        {
            let alive = age < REVIEW_STALL_GRACE_SECS * 5
                || (age < REVIEW_MAX_HARD_TIMEOUT_SECS
                    && probe_review_item_live_on_agent(
                        transport,
                        ws_opt,
                        &it.item_id,
                        cycle.current_review_session_key.as_deref(),
                    )
                    .await);
            if alive {
                if age >= REVIEW_STALL_GRACE_SECS * 5 {
                    tracing::debug!(
                        workspace_id = %ws_id,
                        cycle_id = %cycle.cycle_id,
                        age_secs = age,
                        "sparing long-running review cycle confirmed live by agent probe"
                    );
                }
            } else {
                escalate_stalled_review_cycle(
                    repo_handle,
                    dispatch_locks,
                    transport,
                    ws_opt,
                    cycle,
                    "评审子会话心跳中断或重启后失联，保留屏障等待人工裁决或跳过",
                    Some(it),
                    Some("stalled review item skipped on escalation"),
                    cycle.current_review_session_key.as_deref(),
                )
                .await;
            }
        }
        Some(it) if it.status == TaskItemStatus::SessionIdle => {
            let handoff_active = item_age < REVIEW_COMMIT_HANDOFF_GRACE_SECS
                || (!node_ok && defer_reconnect)
                || (item_age < REVIEW_STALL_GRACE_SECS * 2
                    && node_ok
                    && probe_review_item_live_on_agent(
                        transport,
                        ws_opt,
                        &it.item_id,
                        cycle.current_review_session_key.as_deref(),
                    )
                    .await);
            if !handoff_active {
                escalate_stalled_review_cycle(
                    repo_handle,
                    dispatch_locks,
                    transport,
                    ws_opt,
                    cycle,
                    "评审子会话心跳中断或重启后失联，保留屏障等待人工裁决或跳过",
                    Some(it),
                    Some("stalled review item skipped on escalation"),
                    cycle.current_review_session_key.as_deref(),
                )
                .await;
            }
        }
        Some(it) if it.status == TaskItemStatus::Completed => {
            if item_age < REVIEW_COMMIT_HANDOFF_GRACE_SECS {
                // pre_checkpoint / STATE_COMMIT handoff in flight
            } else if !node_ok && defer_reconnect {
                tracing::debug!(
                    workspace_id = %ws_id,
                    cycle_id = %cycle.cycle_id,
                    "deferring Completed review handling until reconnecting agent tunnel finishes"
                );
            } else if it.structured_outcome.is_some() {
                let Some(eval_gate_guard) = repo_handle
                    .acquire()
                    .ok()
                    .and_then(|lease| lease.try_acquire_review_eval_gate_if_idle(ws_id))
                else {
                    return;
                };
                let disposition = Box::pin(maybe_handle_state_commit_review_lifecycle(
                    repo_handle,
                    git_handle,
                    dispatch_locks,
                    transport,
                    control_advertise_url,
                    ReviewCommitContext {
                        workspace_id: ws_id,
                        trigger_item_id: Some(&it.item_id),
                        req_epoch: ws_opt.current_epoch,
                        req_context_revision: ws_opt.context_revision,
                        req_runtime_seq: ws_opt.runtime_seq,
                        req_item_status: Some(TaskItemStatus::Completed),
                        req_commit_reason: CommitReason::TaskOutcome,
                        req_guard_runs: &it.guard_runs,
                        req_structured_outcome: it.structured_outcome.as_ref(),
                        req_turn_harvest: it.turn_harvest.as_ref(),
                        req_item_error: it.last_error.as_deref(),
                        req_turn_changed_files: &[],
                        req_pre_commit_commits: None,
                    },
                ))
                .await;
                drop(eval_gate_guard);
                if disposition == ReviewCommitDisposition::BarrierReleased {
                    let _ = Box::pin(replay_deferred_draft_handover_on_review_pass(
                        repo_handle,
                        git_handle,
                        dispatch_locks,
                        transport,
                        control_advertise_url,
                        inflight_reclaims,
                        ws_id,
                        &it.item_id,
                        false,
                    ))
                    .await;
                    let _ = Box::pin(dispatch_next_runnable_item_inner(
                        repo_handle,
                        git_handle,
                        dispatch_locks,
                        transport,
                        control_advertise_url,
                        ws_id,
                        None,
                        false,
                    ))
                    .await;
                }
                let still_same_status = {
                    let Ok(lease) = repo_handle.acquire() else {
                        return;
                    };
                    lease
                        .get_review_cycle(ws_id, &cycle.cycle_id)
                        .await
                        .ok()
                        .is_some_and(|c| c.status == cycle.status)
                };
                if !still_same_status {
                    return;
                }
                escalate_stalled_review_cycle(
                    repo_handle,
                    dispatch_locks,
                    transport,
                    ws_opt,
                    cycle,
                    "评审子会话心跳中断或重启后失联，保留屏障等待人工裁决或跳过",
                    Some(it),
                    Some("stalled review item skipped on escalation"),
                    cycle.current_review_session_key.as_deref(),
                )
                .await;
            } else {
                escalate_stalled_review_cycle(
                    repo_handle,
                    dispatch_locks,
                    transport,
                    ws_opt,
                    cycle,
                    "评审子会话心跳中断或重启后失联，保留屏障等待人工裁决或跳过",
                    Some(it),
                    Some("stalled review item skipped on escalation"),
                    cycle.current_review_session_key.as_deref(),
                )
                .await;
            }
        }
        _ if !defer_reconnect
            && (age >= REVIEW_STALL_GRACE_SECS
                || active_item_opt.is_none()
                || matches!(
                    active_item_opt.map(|i| i.status),
                    Some(TaskItemStatus::Failed | TaskItemStatus::Skipped)
                )) =>
        {
            escalate_stalled_review_cycle(
                repo_handle,
                dispatch_locks,
                transport,
                ws_opt,
                cycle,
                "评审子会话心跳中断或重启后失联，保留屏障等待人工裁决或跳过",
                active_item_opt,
                Some("stalled review item skipped on escalation"),
                cycle.current_review_session_key.as_deref(),
            )
            .await;
        }
        _ => {}
    }
}

enum StalledRemediateReplay {
    None,
    Replay {
        item_status: TaskItemStatus,
        commit_reason: CommitReason,
    },
}

#[allow(clippy::too_many_arguments)]
async fn run_stalled_remediation_replay(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ws_id: &str,
    cycle: &WorkspaceReviewCycle,
    ws_opt: &Workspace,
    it: &TaskItem,
    item_status: TaskItemStatus,
    commit_reason: CommitReason,
) {
    let Some(eval_gate_guard) = repo_handle
        .acquire()
        .ok()
        .and_then(|lease| lease.try_acquire_review_eval_gate_if_idle(ws_id))
    else {
        return;
    };
    let _ = Box::pin(maybe_handle_state_commit_review_lifecycle(
        repo_handle,
        git_handle,
        dispatch_locks,
        transport,
        control_advertise_url,
        ReviewCommitContext {
            workspace_id: ws_id,
            trigger_item_id: Some(&it.item_id),
            req_epoch: ws_opt.current_epoch,
            req_context_revision: ws_opt.context_revision,
            req_runtime_seq: ws_opt.runtime_seq,
            req_item_status: Some(item_status),
            req_commit_reason: commit_reason,
            req_guard_runs: &it.guard_runs,
            req_structured_outcome: it.structured_outcome.as_ref(),
            req_turn_harvest: it.turn_harvest.as_ref(),
            req_item_error: it.last_error.as_deref(),
            req_turn_changed_files: &[],
            req_pre_commit_commits: None,
        },
    ))
    .await;
    drop(eval_gate_guard);
    let still_same_status = {
        let Ok(lease) = repo_handle.acquire() else {
            return;
        };
        lease
            .get_review_cycle(ws_id, &cycle.cycle_id)
            .await
            .ok()
            .is_some_and(|c| c.status == cycle.status)
    };
    if !still_same_status {
        return;
    }
    escalate_stalled_review_cycle(
        repo_handle,
        dispatch_locks,
        transport,
        ws_opt,
        cycle,
        "自动评审收口轮中断或超时未恢复，转为人工处理",
        Some(it),
        Some("stalled review remediation item skipped on escalation"),
        cycle.current_review_session_key.as_deref(),
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn recover_stalled_remediating_cycle(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    dispatch_locks: &WorkspaceDispatchLocks,
    transport: &AgentTransport,
    control_advertise_url: Option<&str>,
    ws_id: &str,
    cycle: &WorkspaceReviewCycle,
    ws_opt: &Workspace,
    active_item_opt: Option<&TaskItem>,
    node_ok: bool,
    age: i64,
    item_age: i64,
    defer_reconnect: bool,
) -> StalledRemediateReplay {
    match active_item_opt {
        Some(it)
            if matches!(it.status, TaskItemStatus::Ready | TaskItemStatus::Pending) && node_ok =>
        {
            if age >= REVIEW_STALL_GRACE_SECS {
                escalate_stalled_review_cycle(
                    repo_handle,
                    dispatch_locks,
                    transport,
                    ws_opt,
                    cycle,
                    "自动评审收口项就绪超时未派发，转为人工处理",
                    Some(it),
                    Some("stalled ready review remediation item skipped on escalation"),
                    cycle.current_review_session_key.as_deref(),
                )
                .await;
            } else {
                let dispatched = matches!(
                    Box::pin(dispatch_next_runnable_item_inner(
                        repo_handle,
                        git_handle,
                        dispatch_locks,
                        transport,
                        control_advertise_url,
                        ws_id,
                        Some(&it.item_id),
                        true,
                    ))
                    .await,
                    Ok(crate::state_ledger::DispatchAttempt::Dispatched)
                );
                if !dispatched {
                    escalate_stalled_review_cycle(
                        repo_handle,
                        dispatch_locks,
                        transport,
                        ws_opt,
                        cycle,
                        "自愈重新派发自动评审收口项失败或被阻塞，转为人工处理",
                        Some(it),
                        Some("undispatched review remediation item skipped on escalation"),
                        cycle.current_review_session_key.as_deref(),
                    )
                    .await;
                }
            }
        }
        Some(it)
            if matches!(
                it.status,
                TaskItemStatus::Running | TaskItemStatus::AwaitingInput
            ) && !node_ok
                && defer_reconnect =>
        {
            tracing::debug!(
                workspace_id = %ws_id,
                cycle_id = %cycle.cycle_id,
                "sparing running remediation item during bounded node reconnect grace"
            );
        }
        Some(it)
            if matches!(
                it.status,
                TaskItemStatus::Running | TaskItemStatus::AwaitingInput
            ) && node_ok =>
        {
            let alive = age < REVIEW_STALL_GRACE_SECS * 5
                || (age < REVIEW_MAX_HARD_TIMEOUT_SECS
                    && probe_review_item_live_on_agent(
                        transport,
                        ws_opt,
                        &it.item_id,
                        Some(&cycle.source_session_key),
                    )
                    .await);
            if !alive {
                escalate_stalled_review_cycle(
                    repo_handle,
                    dispatch_locks,
                    transport,
                    ws_opt,
                    cycle,
                    "自动评审收口轮中断或超时未恢复，转为人工处理",
                    Some(it),
                    Some("stalled review remediation item skipped on escalation"),
                    cycle.current_review_session_key.as_deref(),
                )
                .await;
            }
        }
        Some(it)
            if cycle.status == WorkspaceReviewCycleStatus::Remediating
                && it.status == TaskItemStatus::SessionIdle =>
        {
            if item_age >= REVIEW_COMMIT_HANDOFF_GRACE_SECS
                && it.is_multiturn_acp()
                && item_outcome_matches_active_remediation(it, cycle)
            {
                if !node_ok && defer_reconnect {
                    tracing::debug!(
                        workspace_id = %ws_id,
                        cycle_id = %cycle.cycle_id,
                        "deferring ConsoleMultiturn SessionIdle remediation replay until reconnect finishes"
                    );
                    return StalledRemediateReplay::None;
                }
                return StalledRemediateReplay::Replay {
                    item_status: TaskItemStatus::SessionIdle,
                    commit_reason: CommitReason::IdleSuspend,
                };
            }
            let handoff_active = item_age < REVIEW_COMMIT_HANDOFF_GRACE_SECS
                || (!node_ok && defer_reconnect)
                || (item_age < REVIEW_STALL_GRACE_SECS * 2
                    && node_ok
                    && probe_review_item_live_on_agent(
                        transport,
                        ws_opt,
                        &it.item_id,
                        Some(&cycle.source_session_key),
                    )
                    .await);
            if !handoff_active {
                escalate_stalled_review_cycle(
                    repo_handle,
                    dispatch_locks,
                    transport,
                    ws_opt,
                    cycle,
                    "自动评审收口轮中断或超时未恢复，转为人工处理",
                    Some(it),
                    Some("stalled review remediation item skipped on escalation"),
                    cycle.current_review_session_key.as_deref(),
                )
                .await;
            }
        }
        Some(it)
            if cycle.status == WorkspaceReviewCycleStatus::Remediating
                && it.status == TaskItemStatus::Completed =>
        {
            if item_age < REVIEW_COMMIT_HANDOFF_GRACE_SECS {
                // STATE_COMMIT handoff in flight
            } else if !node_ok && defer_reconnect {
                tracing::debug!(
                    workspace_id = %ws_id,
                    cycle_id = %cycle.cycle_id,
                    "deferring Completed remediation handling until reconnecting agent tunnel finishes"
                );
            } else if !it.is_multiturn_acp() && it.structured_outcome.is_some() {
                return StalledRemediateReplay::Replay {
                    item_status: TaskItemStatus::Completed,
                    commit_reason: CommitReason::TaskOutcome,
                };
            } else {
                escalate_stalled_review_cycle(
                    repo_handle,
                    dispatch_locks,
                    transport,
                    ws_opt,
                    cycle,
                    "自动评审收口轮中断或超时未恢复，转为人工处理",
                    Some(it),
                    Some("stalled review remediation item skipped on escalation"),
                    cycle.current_review_session_key.as_deref(),
                )
                .await;
            }
        }
        _ if !defer_reconnect
            && (age >= REVIEW_STALL_GRACE_SECS
                || (cycle.status == WorkspaceReviewCycleStatus::Remediating
                    && (active_item_opt.is_none()
                        || matches!(
                            active_item_opt.map(|i| i.status),
                            Some(TaskItemStatus::Failed | TaskItemStatus::Skipped)
                        )))) =>
        {
            escalate_stalled_review_cycle(
                repo_handle,
                dispatch_locks,
                transport,
                ws_opt,
                cycle,
                "自动评审收口轮中断或超时未恢复，转为人工处理",
                active_item_opt,
                Some("stalled review remediation item skipped on escalation"),
                cycle.current_review_session_key.as_deref(),
            )
            .await;
        }
        _ => {}
    }
    StalledRemediateReplay::None
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{
        GitRepoScope, GitRepoSource, GitStatusSource, InteractionTimeoutPolicy, RepoGitStatus,
        WorkspaceRetentionPolicy,
    };

    fn test_ws() -> Workspace {
        Workspace {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: "WS-UNIT-1".into(),
            name: "unit".into(),
            work_dir: "WS-UNIT-1".into(),
            owner_group: "core".into(),
            common_goal: "test goal https://user:supersecret@git.example.com/repo.git".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 128,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Idle,
            assigned_node_id: Some("node-1".into()),
            current_epoch: 1,
            instance_token: None,
            context_revision: 1,
            head_state_id: None,
            head_commit_sha: None,
            context_digest_sha256: None,
            process_data_store: None,
            active_data_dir: None,
            data_repo_branch: None,
            data_repo_head_sha: None,
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: vec![],
            node_synced_commit_sha: None,
            resource_bundle_digest: None,
            node_synced_resource_digest: None,
            shared_context_digest: None,
            node_synced_shared_context_digest: None,
            default_acp_model: None,
            default_acp_thought_level: None,
            active_task_id: None,
            active_item_id: None,
            pending_interaction: None,
            last_error: None,
            runtime_seq: 0,
            metadata_version: 1,
            context_manifest: None,
            governance_policy_revision: 1,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            last_reviewed_commits: BTreeMap::new(),
            auto_review_override: None,
            activating: false,
            pending_transition: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            version: 1,
            created_at: "2026-12-17T00:00:00Z".into(),
            updated_at: "2026-12-17T00:00:00Z".into(),
        }
    }

    fn test_item(sk: &str) -> TaskItem {
        TaskItem {
            item_id: "ITM-1".into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-UNIT-1".into(),
            step_index: 1,
            depends_on: vec![],
            name: "main".into(),
            exec_type: "ACP".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(serde_json::json!({
                "agent_profile": "default",
                "session_key": sk,
                "session_mode": "MULTI_TURN"
            })),
            exec_command: "implement feature".into(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: true,
            status: TaskItemStatus::SessionIdle,
            progress_pct: 100,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-17T00:00:00Z".into(),
            completed_at: None,
        }
    }

    #[test]
    fn trigger_gate_respects_hard_skips_and_tiered_modes() {
        let ws = test_ws();
        let item = test_item("main");
        let ctx = ReviewCommitContext {
            workspace_id: "WS-UNIT-1",
            trigger_item_id: Some("ITM-1"),
            req_epoch: 1,
            req_context_revision: 1,
            req_runtime_seq: 1,
            req_item_status: Some(TaskItemStatus::SessionIdle),
            req_commit_reason: CommitReason::IdleSuspend,
            req_guard_runs: &[],
            req_structured_outcome: None,
            req_turn_harvest: None,
            req_item_error: None,
            req_turn_changed_files: &[],
            req_pre_commit_commits: None,
        };
        let tier1_metrics = DiffMetrics {
            total_changed_lines: 35,
            total_source_files: 2,
            prod_changed_lines: 35,
            prod_source_files: 2,
            touched_files: vec!["crates/a/src/lib.rs".into(), "crates/a/src/m.rs".into()],
            touched_crates_count: 1,
            prod_touched_crates_count: 1,
            touches_frontend_and_backend: false,
            prod_touches_frontend_and_backend: false,
            touched_writable_repos_count: 1,
            hit_sensitive_paths: vec![],
            only_non_code_or_release_bump: false,
            any_code_changes: true,
        };

        let off_policy = GovernanceReviewPolicy::default();
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx,
                &off_policy,
                false,
                0,
                false,
                false,
                &tier1_metrics
            ),
            TriggerDecision::Skip("auto_review_mode_off")
        );

        let mut on_risky = off_policy.clone();
        on_risky.auto_review_mode = AutoReviewMode::OnRisky;
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx,
                &on_risky,
                false,
                0,
                false,
                false,
                &tier1_metrics
            ),
            TriggerDecision::Skip("tier1_accumulating_in_on_risky_mode")
        );

        let mut adaptive = off_policy;
        adaptive.auto_review_mode = AutoReviewMode::Adaptive;
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx,
                &adaptive,
                false,
                0,
                false,
                false,
                &tier1_metrics
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier1,
                ..
            }
        ));

        let rev_item = test_item("review-1234-r1");
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &rev_item,
                &ctx,
                &adaptive,
                false,
                0,
                false,
                false,
                &tier1_metrics
            ),
            TriggerDecision::Skip("review_subsession_origin")
        );
    }

    #[test]
    fn writable_repo_snapshot_excludes_readonly_pull_and_redacts_prompt() {
        let mut ws = test_ws();
        ws.process_data_store = Some(taskflow_proto::ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                taskflow_proto::DataRepoConfig {
                    repo_id: "app".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    git_repo_url: "https://example.invalid/app.git".into(),
                    ..Default::default()
                },
                taskflow_proto::DataRepoConfig {
                    repo_id: "vendor_ro".into(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    git_repo_url: "https://example.invalid/ro.git".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        let dummy_status = RepoGitStatus {
            scope: GitRepoScope::Data,
            enabled: true,
            is_git_repo: true,
            source: GitStatusSource::AgentLive,
            local_path: None,
            branch: Some("master".into()),
            detached_head: false,
            head_sha: Some("aaaa1111".into()),
            has_uncommitted_changes: false,
            dirty_count: 0,
            staged_count: 0,
            unstaged_count: 0,
            untracked_count: 0,
            conflicted_count: 0,
            filtered_runtime_count: 0,
            dirty_sample: vec![],
            has_remote: false,
            remote_name: None,
            remote_url: None,
            remote_ref: None,
            remote_sha: None,
            sync_state: taskflow_proto::GitRemoteSyncState::InSync,
            ahead_count: Some(0),
            behind_count: Some(0),
            remote_checked_live: false,
            remote_checked_at: None,
            diff_stat_summary: Some("crates/app/src/main.rs | 25 ++++++++++".into()),
            diff_patch_preview: None,
            dirty_fingerprint: Some("fp-1".into()),
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
            error: None,
        };
        let gs = WorkspaceGitStatusResponse {
            workspace_id: "WS-UNIT-1".into(),
            node_id: Some("node-1".into()),
            checked_at: "2026-12-17T00:00:00Z".into(),
            workspace_repo: RepoGitStatus::disabled(GitRepoScope::Workspace),
            data_repo: RepoGitStatus::disabled(GitRepoScope::Data),
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            data_repos: vec![
                taskflow_proto::NamedRepoGitStatus {
                    repo_id: "app".into(),
                    display_name: None,
                    mount_path: "app".into(),
                    role: Default::default(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    enabled: true,
                    status: dummy_status.clone(),
                },
                taskflow_proto::NamedRepoGitStatus {
                    repo_id: "vendor_ro".into(),
                    display_name: None,
                    mount_path: "vendor_ro".into(),
                    role: Default::default(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    enabled: true,
                    status: dummy_status,
                },
            ],
        };
        let snaps = collect_writable_repo_snapshots(&ws, &gs);
        assert_eq!(snaps.len(), 1);
        assert_eq!(snaps[0].repo_id, "app");

        let secrets = vec!["my-top-secret-token".to_string()];
        let mut ws_verbatim = ws.clone();
        ws_verbatim.common_goal =
            "test goal https://github.com/muidea/task-flow ssh://git@github.com/muidea/task-flow"
                .into();
        let prompt = build_readonly_review_prompt(
            &ws_verbatim,
            &GovernanceReviewPolicy::default(),
            WorkspaceReviewSourceKind::ConsoleMultiturn,
            "token=my-top-secret-token",
            ReviewTriggerTier::Tier2,
            &["changed_lines=150".into()],
            &BTreeMap::new(),
            &target_commits_from_snapshots(&snaps),
            &snaps,
            &DiffMetrics::default(),
            None,
            false,
            &[],
            &[],
            0,
            &secrets,
        );
        assert!(prompt.contains("https://github.com/muidea/task-flow"));
        assert!(prompt.contains("ssh://git@github.com/muidea/task-flow"));
        assert!(!prompt.contains("my-top-secret-token"));
        assert!(!prompt.contains("workspace_queued_turns"));
    }

    #[test]
    fn parse_review_report_recomputes_counts_redacts_and_checks_escalation() {
        let outcome = serde_json::json!({
            "review_response_text": "notes\n```taskflow-review\n{\n  \"verdict\": \"LGTM\",\n  \"severity_counts\": { \"p0\": 0, \"p1\": 0, \"p2\": 0 },\n  \"summary\": \"found bearer example and bound-review-secret-999\",\n  \"findings\": [\n    {\n      \"id\": \"F-01\",\n      \"severity\": \"P1\",\n      \"category\": \"security\",\n      \"file\": \"crates/a/Cargo.toml\",\n      \"line_start\": 12,\n      \"title\": \"Need dep\",\n      \"evidence\": \"password=hunter2\",\n      \"fix_hint\": \"Edit Cargo.toml to add crate\",\n      \"needs_human_decision\": false\n    }\n  ]\n}\n```"
        });
        let parsed =
            parse_taskflow_review_report(Some(&outcome), &["bound-review-secret-999".to_string()])
                .expect("valid report");
        assert_eq!(parsed.verdict, ReviewVerdict::NeedsFix);
        assert_eq!(parsed.p1_count, 1);
        assert!(parsed.summary.contains("bearer example"));
        assert!(!parsed.summary.contains("bound-review-secret-999"));
        assert!(parsed.summary.contains("[REDACTED]"));
        assert_eq!(parsed.findings[0].evidence, "password=hunter2");

        let cycle = WorkspaceReviewCycle {
            cycle_id: "RCY-1".into(),
            workspace_id: "WS-UNIT-1".into(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: "TSK-1".into(),
            source_item_id: "ITM-1".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::Reviewing,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec![],
            review_base_commits: BTreeMap::new(),
            review_target_commits: BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: Some("ITM-REV".into()),
            current_review_session_key: Some("review-1-r1".into()),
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
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2026-12-17T00:00:00Z".into(),
            updated_at: "2026-12-17T00:00:00Z".into(),
            finished_at: None,
        };
        let esc =
            evaluate_human_escalation_reason(&cycle, &GovernanceReviewPolicy::default(), &parsed);
        assert!(esc.is_some());
        assert!(esc.unwrap().contains("Cargo"));
    }

    #[test]
    fn v212_remediation_parser_metrics_and_trigger_hardening() {
        // 1. Severity prioritization before truncation: 20 P2s + 1 P0 -> P0 retained and Lgtm downgraded.
        let mut raw_findings = Vec::new();
        for i in 0..20 {
            raw_findings.push(serde_json::json!({
                "id": format!("P2-{i}"),
                "severity": "P2",
                "category": "style",
                "file": "crates/a/src/lib.rs",
                "title": "Minor style",
                "evidence": "nit",
                "fix_hint": "format"
            }));
        }
        raw_findings.push(serde_json::json!({
            "id": "P0-CRIT",
            "severity": "P0",
            "category": "security",
            "file": "crates/a/src/auth.rs",
            "title": "Critical auth bypass",
            "evidence": "bypass",
            "fix_hint": "fix auth"
        }));
        let outcome = serde_json::json!({
            "review_response_text": format!(
                "```taskflow-review\n{}\n```",
                serde_json::json!({
                    "verdict": "LGTM",
                    "summary": "mixed findings",
                    "findings": raw_findings
                })
            )
        });
        let parsed = parse_taskflow_review_report(Some(&outcome), &[]).expect("parsed");
        assert_eq!(parsed.findings.len(), REVIEW_MAX_FINDINGS);
        assert_eq!(parsed.findings[0].id, "P0-CRIT");
        assert_eq!(parsed.p0_count, 1);
        assert_eq!(parsed.p2_count, 20);
        assert_eq!(parsed.verdict, ReviewVerdict::NeedsFix);

        // 2. Empty NeedsFix report escalates instead of clean_pass.
        let needs_fix_empty = ParsedReviewReport {
            verdict: ReviewVerdict::NeedsFix,
            summary: "something broke".into(),
            p0_count: 0,
            p1_count: 0,
            p2_count: 0,
            findings: vec![],
        };
        let cyc = WorkspaceReviewCycle {
            cycle_id: "RCY-EMP".into(),
            workspace_id: "WS-UNIT-1".into(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: "TSK-1".into(),
            source_item_id: "ITM-1".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::Reviewing,
            trigger_tier: ReviewTriggerTier::Tier1,
            trigger_reasons: vec![],
            review_base_commits: BTreeMap::new(),
            review_target_commits: BTreeMap::new(),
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
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2026-12-17T00:00:00Z".into(),
            updated_at: "2026-12-17T00:00:00Z".into(),
            finished_at: None,
        };
        assert!(
            evaluate_human_escalation_reason(
                &cyc,
                &GovernanceReviewPolicy::default(),
                &needs_fix_empty
            )
            .is_some()
        );

        // 3. compute_diff_metrics: Cargo.toml sensitive hit not skipped, rename expansion, multi-repo file dedup, fail-closed combine_dirty_fingerprint.
        let policy = GovernanceReviewPolicy::default();
        let snap_a = WritableRepoSnapshot {
            repo_id: "repo_a".into(),
            head_sha: Some("1111".into()),
            dirty_fingerprint: Some("fp-a".into()),
            diff_stat_summary: Some(
                " Cargo.toml | 2 +-\n src/lib.rs | 5 +++++\n crates/{auth_token.rs => plain.rs} | 1 +\n"
                    .into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
        };
        let snap_b = WritableRepoSnapshot {
            repo_id: "repo_b".into(),
            head_sha: Some("2222".into()),
            dirty_fingerprint: None,
            diff_stat_summary: Some(" src/lib.rs | 3 +++\n".into()),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
        };
        assert!(combine_dirty_fingerprint(&[snap_a.clone(), snap_b.clone()]).is_none());
        let metrics = compute_diff_metrics(
            &[snap_a, snap_b],
            &BTreeMap::new(),
            None,
            None,
            &policy,
            &[],
        );
        assert!(!metrics.only_non_code_or_release_bump);
        assert!(
            metrics
                .hit_sensitive_paths
                .iter()
                .any(|p| p == "Cargo.toml")
        );
        assert!(
            metrics
                .hit_sensitive_paths
                .iter()
                .any(|p| p == "crates/auth_token.rs")
        );
        assert_eq!(metrics.total_source_files, 5);

        // 4. evaluate_auto_review_trigger: REQUIRED guard failure skips, max_total_auto_rounds=0 does not pre-exhaust.
        let ws = test_ws();
        let item = test_item("main");
        let failed_guard = GuardRunEvidence {
            rule_id: "clippy".into(),
            rule_name: "clippy".into(),
            enforcement: GuardEnforcementMode::Required,
            status: GuardRunStatus::Failed,
            exit_code: Some(1),
            duration_ms: 10,
            output_tail_redacted: "err".into(),
            matched_files: vec![],
            source_profile_slug: "core".into(),
            repo_id: None,
            executed_at: "2026-12-17T00:00:00Z".into(),
            rule_fingerprint: None,
            skip_reason: None,
        };
        let guard_vec = vec![failed_guard];
        let ctx_fail = ReviewCommitContext {
            workspace_id: "WS-UNIT-1",
            trigger_item_id: Some("ITM-1"),
            req_epoch: 1,
            req_context_revision: 1,
            req_runtime_seq: 1,
            req_item_status: Some(TaskItemStatus::SessionIdle),
            req_commit_reason: CommitReason::IdleSuspend,
            req_guard_runs: &guard_vec,
            req_structured_outcome: None,
            req_turn_harvest: None,
            req_item_error: None,
            req_turn_changed_files: &[],
            req_pre_commit_commits: None,
        };
        let pol_zero = GovernanceReviewPolicy {
            auto_review_mode: AutoReviewMode::Adaptive,
            max_total_auto_rounds: 0,
            ..Default::default()
        };
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_fail,
                &pol_zero,
                false,
                0,
                false,
                false,
                &metrics,
            ),
            TriggerDecision::Skip("required_guard_failed")
        );

        let ctx_ok = ReviewCommitContext {
            req_guard_runs: &[],
            ..ctx_fail
        };
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_ok,
                &pol_zero,
                false,
                0,
                false,
                false,
                &metrics,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));
    }

    #[test]
    fn p0_trigger_skips_research_qa_and_already_handled_snapshots_but_catches_real_edits() {
        let ws = test_ws();
        let item = test_item("main");
        let adaptive = GovernanceReviewPolicy {
            auto_review_mode: AutoReviewMode::Adaptive,
            ..Default::default()
        };
        let tier2_metrics = DiffMetrics {
            total_changed_lines: 220,
            total_source_files: 3,
            prod_changed_lines: 220,
            prod_source_files: 3,
            touched_files: vec!["crates/a/src/lib.rs".into()],
            touched_crates_count: 1,
            prod_touched_crates_count: 1,
            touches_frontend_and_backend: false,
            prod_touches_frontend_and_backend: false,
            touched_writable_repos_count: 1,
            hit_sensitive_paths: vec![],
            only_non_code_or_release_bump: false,
            any_code_changes: true,
        };
        let qa_harvest = TurnHarvestRecord {
            scope: Some("ITM-1".into()),
            goal_alignment: Some("PASS".into()),
            change_kind: Some(TurnChangeKind::ResearchQa),
            summary: "review only".into(),
            review_verdict: Some("LGTM".into()),
            ..Default::default()
        };

        // 1a. Pure RESEARCH_QA with zero changed files on this turn skips even when cumulative metrics > 0.
        let ctx_qa_clean = ReviewCommitContext {
            workspace_id: "WS-UNIT-1",
            trigger_item_id: Some("ITM-1"),
            req_epoch: 1,
            req_context_revision: 2,
            req_runtime_seq: 2,
            req_item_status: Some(TaskItemStatus::SessionIdle),
            req_commit_reason: CommitReason::IdleSuspend,
            req_guard_runs: &[],
            req_structured_outcome: None,
            req_turn_harvest: Some(&qa_harvest),
            req_item_error: None,
            req_turn_changed_files: &[],
            req_pre_commit_commits: None,
        };
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_clean,
                &adaptive,
                false,
                0,
                false,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Skip("research_qa_without_code_changes")
        );

        // 1b. RESEARCH_QA touching only docs/markdown still skips.
        let doc_files = vec!["README.md".to_string(), "docs/notes.md".to_string()];
        let ctx_qa_docs = ReviewCommitContext {
            req_turn_changed_files: &doc_files,
            ..ctx_qa_clean
        };
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_docs,
                &adaptive,
                false,
                0,
                false,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Skip("research_qa_without_code_changes")
        );

        // 1c. Misclassified RESEARCH_QA that actually edited code in THIS turn MUST trigger review.
        let code_files = vec!["crates/a/src/lib.rs".to_string()];
        let ctx_qa_sneaky_code = ReviewCommitContext {
            req_turn_changed_files: &code_files,
            ..ctx_qa_clean
        };
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_sneaky_code,
                &adaptive,
                false,
                0,
                false,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));

        // 1d. P1-3: RESEARCH_QA deleting a source file MUST trigger, whereas deleting docs still skips.
        let del_code_outcome = serde_json::json!({
            "turn_deleted_files": ["crates/auth/src/verify.rs"]
        });
        let ctx_qa_del_code = ReviewCommitContext {
            req_structured_outcome: Some(&del_code_outcome),
            ..ctx_qa_clean
        };
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_del_code,
                &adaptive,
                false,
                0,
                false,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));
        let del_doc_outcome = serde_json::json!({
            "turn_deleted_files": ["docs/old.md"]
        });
        let ctx_qa_del_doc = ReviewCommitContext {
            req_structured_outcome: Some(&del_doc_outcome),
            ..ctx_qa_clean
        };
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_del_doc,
                &adaptive,
                false,
                0,
                false,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Skip("research_qa_without_code_changes")
        );

        // 1e. P1-3: RESEARCH_QA with turn_changed_files_error=true fails closed (triggers) when snapshot_already_handled=false,
        // and still skips when snapshot_already_handled=true.
        let err_outcome = serde_json::json!({
            "turn_changed_files_error": true
        });
        let ctx_qa_err = ReviewCommitContext {
            req_structured_outcome: Some(&err_outcome),
            ..ctx_qa_clean
        };
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_err,
                &adaptive,
                false,
                0,
                false,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_err,
                &adaptive,
                false,
                0,
                true,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Skip("unchanged_since_last_review_cycle")
        );

        // 1f. P1-1/P1-3: RESEARCH_QA with writable repo commit advance MUST trigger (even if dirty docs exist,
        // unless DiffMetrics itself shows docs_or_release_bump_only), whereas BuiltinGit "workspace"
        // checkpoint SHA advances are ignored by turn_advanced_repo_commits.
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_clean,
                &adaptive,
                false,
                0,
                false,
                true,
                &tier2_metrics,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_docs,
                &adaptive,
                false,
                0,
                true,
                true,
                &tier2_metrics,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));
        let docs_only_metrics = DiffMetrics {
            only_non_code_or_release_bump: true,
            any_code_changes: false,
            ..Default::default()
        };
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_docs,
                &adaptive,
                false,
                0,
                true,
                true,
                &docs_only_metrics,
            ),
            TriggerDecision::Skip("docs_or_release_bump_only")
        );
        let mut pre_c = BTreeMap::new();
        pre_c.insert("default".to_string(), "sha-old".to_string());
        let mut post_c = BTreeMap::new();
        post_c.insert("default".to_string(), "sha-new".to_string());
        assert!(turn_advanced_repo_commits(Some(&pre_c), &post_c));
        assert!(!turn_advanced_repo_commits(Some(&pre_c), &pre_c));
        // F-04: Unborn data repository advancing to its first commit must return true,
        // while non-PDS workspace-only pre_commits returning false stays intact.
        assert!(turn_advanced_repo_commits(Some(&BTreeMap::new()), &post_c));
        let mut ws_pre = BTreeMap::new();
        ws_pre.insert("workspace".to_string(), "ws-sha-1".to_string());
        let mut ws_post = BTreeMap::new();
        ws_post.insert("workspace".to_string(), "ws-sha-2".to_string());
        assert!(!turn_advanced_repo_commits(Some(&ws_pre), &ws_post));
        assert!(!turn_advanced_repo_commits(Some(&ws_pre), &post_c));

        // F-04: Agent-reported turn_data_repo_advanced triggers RESEARCH_QA even when heartbeat raced pre_commits == target_commits.
        let adv_outcome = serde_json::json!({ "turn_data_repo_advanced": true });
        let ctx_qa_adv = ReviewCommitContext {
            req_structured_outcome: Some(&adv_outcome),
            ..ctx_qa_clean
        };
        assert_eq!(turn_reported_data_repo_advanced(&ctx_qa_adv), Some(true));
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_adv,
                &adaptive,
                false,
                0,
                true,
                turn_reported_data_repo_advanced(&ctx_qa_adv) == Some(true),
                &tier2_metrics,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));

        // P2-2: Explicit turn_data_repo_advanced=false with empty DB pre_commits (unsynced DB) must
        // keep turn_advanced_existing_repo_commits=false and skip zero-change RESEARCH_QA, whereas
        // an existing tracked repo whose SHA actually changed still triggers, and None keeps legacy.
        let non_adv_outcome = serde_json::json!({ "turn_data_repo_advanced": false });
        let ctx_qa_non_adv = ReviewCommitContext {
            req_structured_outcome: Some(&non_adv_outcome),
            ..ctx_qa_clean
        };
        assert_eq!(
            turn_reported_data_repo_advanced(&ctx_qa_non_adv),
            Some(false)
        );
        assert!(!turn_advanced_existing_repo_commits(
            Some(&BTreeMap::new()),
            &post_c
        ));
        assert!(turn_advanced_existing_repo_commits(Some(&pre_c), &post_c));
        assert!(!turn_advanced_existing_repo_commits(Some(&pre_c), &pre_c));
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_qa_non_adv,
                &adaptive,
                false,
                0,
                false,
                turn_advanced_existing_repo_commits(Some(&BTreeMap::new()), &post_c),
                &tier2_metrics,
            ),
            TriggerDecision::Skip("research_qa_without_code_changes")
        ));

        // 2. is_snapshot_already_handled_by_recent_cycle checks handled statuses & snapshot equality.
        let mut commits = BTreeMap::new();
        commits.insert("default".to_string(), "sha-1".to_string());
        let base_cycle = WorkspaceReviewCycle {
            cycle_id: "RCY-BASE".into(),
            workspace_id: "WS-UNIT-1".into(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: "TSK-1".into(),
            source_item_id: "ITM-1".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::AwaitingHuman,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec![],
            review_base_commits: BTreeMap::new(),
            review_target_commits: commits.clone(),
            dirty_fingerprint_before: Some("fp-1".into()),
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
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: true,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2026-12-17T00:00:00Z".into(),
            updated_at: "2026-12-17T00:00:00Z".into(),
            finished_at: None,
        };
        assert!(is_snapshot_already_handled_by_recent_cycle(
            std::slice::from_ref(&base_cycle),
            &commits,
            Some("fp-1")
        ));
        assert!(!is_snapshot_already_handled_by_recent_cycle(
            std::slice::from_ref(&base_cycle),
            &commits,
            Some("fp-2")
        ));
        assert!(!is_snapshot_already_handled_by_recent_cycle(
            std::slice::from_ref(&base_cycle),
            &commits,
            None
        ));
        assert!(!is_snapshot_already_handled_by_recent_cycle(
            std::slice::from_ref(&base_cycle),
            &commits,
            Some("  ")
        ));
        let mut no_fp_cycle = base_cycle.clone();
        no_fp_cycle.dirty_fingerprint_before = None;
        assert!(!is_snapshot_already_handled_by_recent_cycle(
            &[no_fp_cycle],
            &commits,
            None
        ));
        let mut commits2 = BTreeMap::new();
        commits2.insert("default".to_string(), "sha-2".to_string());
        assert!(!is_snapshot_already_handled_by_recent_cycle(
            std::slice::from_ref(&base_cycle),
            &commits2,
            Some("fp-1")
        ));
        assert!(!is_snapshot_already_handled_by_recent_cycle(
            std::slice::from_ref(&base_cycle),
            &BTreeMap::new(),
            None
        ));

        let mut blocking_ah = base_cycle.clone();
        blocking_ah.barrier_released = false;
        assert!(!is_snapshot_already_handled_by_recent_cycle(
            &[blocking_ah],
            &commits,
            Some("fp-1")
        ));
        for handled_st in [
            WorkspaceReviewCycleStatus::CancelledByUser,
            WorkspaceReviewCycleStatus::Failed,
            WorkspaceReviewCycleStatus::Passed,
        ] {
            let mut c = base_cycle.clone();
            c.status = handled_st;
            c.barrier_released = false;
            assert!(is_snapshot_already_handled_by_recent_cycle(
                &[c],
                &commits,
                Some("fp-1")
            ));
        }

        // 3. P1-2: identical strong (target_commits, Some(dirty_fp)) snapshot skips even if git status
        // still lists pre-existing dirty files; changed snapshot (snapshot_already_handled=false) triggers.
        let ctx_no_edit = ReviewCommitContext {
            req_turn_harvest: None,
            req_turn_changed_files: &[],
            ..ctx_qa_clean
        };
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_no_edit,
                &adaptive,
                false,
                0,
                true,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Skip("unchanged_since_last_review_cycle")
        );
        let fe_files = vec!["frontend/src/app.js".to_string()];
        let ctx_new_edit = ReviewCommitContext {
            req_turn_harvest: None,
            req_turn_changed_files: &fe_files,
            ..ctx_qa_clean
        };
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_new_edit,
                &adaptive,
                false,
                0,
                true,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Skip("unchanged_since_last_review_cycle")
        );
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &item,
                &ctx_new_edit,
                &adaptive,
                false,
                0,
                false,
                false,
                &tier2_metrics,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));
    }

    #[test]
    fn p1_should_defer_for_reconnecting_node_enforces_grace_and_hard_cap() {
        assert!(should_defer_for_reconnecting_node(100, 179, true));
        assert!(!should_defer_for_reconnecting_node(100, 180, true));
        assert!(!should_defer_for_reconnecting_node(3600, 10, true));
        assert!(!should_defer_for_reconnecting_node(100, 10, false));
    }

    #[test]
    fn p2_snapshot_confirms_review_item_live_validates_epoch_activity_and_staleness() {
        let now = DateTime::parse_from_rfc3339("2026-12-18T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let fresh_ts = "2026-12-18T09:57:00Z".to_string(); // 180s ago <= 360s
        let stale_ts = "2026-12-18T09:50:00Z".to_string(); // 600s ago > 360s

        let base_snap = HostedWorkspaceSnapshot {
            workspace_id: "WS-1".into(),
            node_id: "N-1".into(),
            epoch: 3,
            workspace_status: WorkspaceStatus::Active,
            local_context_revision: 10,
            active_task_id: None,
            active_item_id: None,
            active_stage_name: None,
            live_progress_pct: 50,
            driver_mode: Some(ExecutionDriverMode::AcpAgent),
            child_pid: None,
            oldest_buffered_seq: 0,
            latest_output_seq: 0,
            recent_output_tail: vec![],
            pending_interaction: None,
            items_runtime_summary: BTreeMap::new(),
            sessions: vec![taskflow_proto::HostedSessionSummary {
                session_key: "review-cyc1-r1".into(),
                agent_profile: "default".into(),
                acp_session_id: Some("acp-1".into()),
                status: "RUNNING".into(),
                turn_count: 1,
                active_item_id: Some("ITM-REV-1".into()),
                last_activity_at: fresh_ts.clone(),
                ..Default::default()
            }],
            shared_facts_pending: None,
            last_activity_at: stale_ts.clone(),
        };

        assert!(snapshot_confirms_review_item_live(
            &base_snap,
            3,
            "ITM-REV-1",
            Some("review-cyc1-r1"),
            now
        ));

        let mut wrong_epoch = base_snap.clone();
        wrong_epoch.epoch = 2;
        assert!(!snapshot_confirms_review_item_live(
            &wrong_epoch,
            3,
            "ITM-REV-1",
            Some("review-cyc1-r1"),
            now
        ));

        // P1-2a: Stale session last_activity_at must NOT be masked by fresh workspace snapshot.last_activity_at
        // or Running items_runtime_summary.
        let mut stale = base_snap.clone();
        stale.sessions[0].last_activity_at = stale_ts.clone();
        stale.last_activity_at = fresh_ts.clone();
        stale
            .items_runtime_summary
            .insert("ITM-REV-1".into(), (TaskItemStatus::Running, 50));
        assert!(!snapshot_confirms_review_item_live(
            &stale,
            3,
            "ITM-REV-1",
            Some("review-cyc1-r1"),
            now
        ));

        // Empty session last_activity_at safely falls back to fresh workspace last_activity_at.
        let mut empty_sess_ts = base_snap.clone();
        empty_sess_ts.sessions[0].last_activity_at.clear();
        empty_sess_ts.last_activity_at = fresh_ts.clone();
        assert!(snapshot_confirms_review_item_live(
            &empty_sess_ts,
            3,
            "ITM-REV-1",
            Some("review-cyc1-r1"),
            now
        ));

        // P1-2b: Shared session_key "main" with explicit different active_item_id must NOT match "ITM-REM-1".
        let mut shared_other_item = base_snap.clone();
        shared_other_item.sessions[0].session_key = "main".into();
        shared_other_item.sessions[0].active_item_id = Some("ITM-OTHER".into());
        shared_other_item.sessions[0].last_activity_at = fresh_ts.clone();
        assert!(!snapshot_confirms_review_item_live(
            &shared_other_item,
            3,
            "ITM-REM-1",
            Some("main"),
            now
        ));

        // Shared session_key "main" with active_item_id=None matches fallback session_key.
        let mut shared_none_item = shared_other_item;
        shared_none_item.sessions[0].active_item_id = None;
        assert!(snapshot_confirms_review_item_live(
            &shared_none_item,
            3,
            "ITM-REM-1",
            Some("main"),
            now
        ));

        let mut idle = base_snap.clone();
        idle.sessions[0].status = "IDLE".into();
        assert!(!snapshot_confirms_review_item_live(
            &idle,
            3,
            "ITM-REV-1",
            Some("review-cyc1-r1"),
            now
        ));

        let mut summary_live = base_snap.clone();
        summary_live.sessions.clear();
        summary_live
            .items_runtime_summary
            .insert("ITM-REV-1".into(), (TaskItemStatus::Running, 40));
        summary_live.last_activity_at = fresh_ts;
        assert!(snapshot_confirms_review_item_live(
            &summary_live,
            3,
            "ITM-REV-1",
            Some("review-cyc1-r1"),
            now
        ));

        // P2-1: AwaitingInput on tracked_item_id remains live even with stale timestamps.
        let mut awaiting_live = base_snap;
        awaiting_live.workspace_status = WorkspaceStatus::AwaitingInput;
        awaiting_live.active_item_id = Some("ITM-REV-1".into());
        awaiting_live.last_activity_at = stale_ts.clone();
        awaiting_live.sessions[0].last_activity_at = stale_ts;
        awaiting_live
            .items_runtime_summary
            .insert("ITM-REV-1".into(), (TaskItemStatus::AwaitingInput, 50));
        assert!(snapshot_confirms_review_item_live(
            &awaiting_live,
            3,
            "ITM-REV-1",
            Some("review-cyc1-r1"),
            now
        ));
        assert!(!snapshot_confirms_review_item_live(
            &awaiting_live,
            3,
            "ITM-OTHER",
            Some("review-cyc1-r1"),
            now
        ));
        assert!(!snapshot_confirms_review_item_live(
            &awaiting_live,
            99,
            "ITM-REV-1",
            Some("review-cyc1-r1"),
            now
        ));
    }

    #[test]
    fn f01_evaluate_auto_review_trigger_rejects_mismatched_db_status_self_blocking_and_stale_turn_count()
     {
        let ws = test_ws();
        let adaptive = GovernanceReviewPolicy {
            auto_review_mode: AutoReviewMode::Adaptive,
            ..Default::default()
        };
        let metrics = DiffMetrics {
            total_changed_lines: 40,
            total_source_files: 2,
            prod_changed_lines: 40,
            prod_source_files: 2,
            touched_files: vec!["crates/a/src/lib.rs".into()],
            touched_crates_count: 1,
            prod_touched_crates_count: 1,
            touches_frontend_and_backend: false,
            prod_touches_frontend_and_backend: false,
            touched_writable_repos_count: 1,
            hit_sensitive_paths: vec![],
            only_non_code_or_release_bump: false,
            any_code_changes: true,
        };
        let db_outcome = serde_json::json!({ "turn_count": 2 });
        let req_outcome_same = serde_json::json!({ "turn_count": 2 });
        let req_outcome_stale = serde_json::json!({ "turn_count": 1 });

        let ctx_idle = ReviewCommitContext {
            workspace_id: "WS-UNIT-1",
            trigger_item_id: Some("ITM-1"),
            req_epoch: 1,
            req_context_revision: 1,
            req_runtime_seq: 1,
            req_item_status: Some(TaskItemStatus::SessionIdle),
            req_commit_reason: CommitReason::IdleSuspend,
            req_guard_runs: &[],
            req_structured_outcome: Some(&req_outcome_same),
            req_turn_harvest: None,
            req_item_error: None,
            req_turn_changed_files: &[],
            req_pre_commit_commits: None,
        };

        for bad_db in [
            TaskItemStatus::Pending,
            TaskItemStatus::Ready,
            TaskItemStatus::Running,
            TaskItemStatus::AwaitingInput,
            TaskItemStatus::Paused,
            TaskItemStatus::Skipped,
            TaskItemStatus::Failed,
            TaskItemStatus::Completed,
        ] {
            let mut item = test_item("main");
            item.status = bad_db;
            item.structured_outcome = Some(db_outcome.clone());
            assert_eq!(
                evaluate_auto_review_trigger(
                    &ws,
                    true,
                    WorkspaceReviewSourceKind::ConsoleMultiturn,
                    &item,
                    &ctx_idle,
                    &adaptive,
                    false,
                    0,
                    false,
                    false,
                    &metrics,
                ),
                TriggerDecision::Skip("trigger_item_status_mismatch"),
                "expected SessionIdle commit vs DB {bad_db:?} to skip"
            );
        }

        // Completed commit vs SessionIdle DB status also skips.
        let mut idle_item = test_item("main");
        idle_item.structured_outcome = Some(db_outcome.clone());
        let ctx_completed = ReviewCommitContext {
            req_item_status: Some(TaskItemStatus::Completed),
            req_commit_reason: CommitReason::TaskOutcome,
            ..ctx_idle
        };
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::WorkTask,
                &idle_item,
                &ctx_completed,
                &adaptive,
                false,
                0,
                false,
                false,
                &metrics,
            ),
            TriggerDecision::Skip("trigger_item_status_mismatch")
        );

        // Single-turn non-multiturn SessionIdle item is self-blocking even when has_other_blocking=false.
        let mut single_turn_idle = test_item("main");
        single_turn_idle.driver_mode = ExecutionDriverMode::PtyConsole;
        single_turn_idle.driver_config = None;
        single_turn_idle.exec_type = "SHELL".into();
        single_turn_idle.status = TaskItemStatus::SessionIdle;
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::WorkTask,
                &single_turn_idle,
                &ctx_idle,
                &adaptive,
                false,
                0,
                false,
                false,
                &metrics,
            ),
            TriggerDecision::Skip("existing_blocking_item_or_cycle")
        );

        // Stale turn_count vs DB structured_outcome skips.
        let ctx_stale_tc = ReviewCommitContext {
            req_structured_outcome: Some(&req_outcome_stale),
            ..ctx_idle
        };
        assert_eq!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &idle_item,
                &ctx_stale_tc,
                &adaptive,
                false,
                0,
                false,
                false,
                &metrics,
            ),
            TriggerDecision::Skip("stale_turn_count")
        );

        // Matching SessionIdle + matching turn_count triggers cleanly.
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &idle_item,
                &ctx_idle,
                &adaptive,
                false,
                0,
                false,
                false,
                &metrics,
            ),
            TriggerDecision::Trigger { .. }
        ));

        // Matching Completed WorkTask triggers cleanly.
        let mut done_work = single_turn_idle;
        done_work.status = TaskItemStatus::Completed;
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::WorkTask,
                &done_work,
                &ctx_completed,
                &adaptive,
                false,
                0,
                false,
                false,
                &metrics,
            ),
            TriggerDecision::Trigger { .. }
        ));
    }

    #[test]
    fn f02_outcome_has_mismatched_review_auto_fix_filters_stale_rounds_and_preserves_stage0() {
        let cycle = WorkspaceReviewCycle {
            cycle_id: "RCY-F02".into(),
            workspace_id: "WS-UNIT-1".into(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: "TSK-1".into(),
            source_item_id: "ITM-1".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::Remediating,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec![],
            review_base_commits: BTreeMap::new(),
            review_target_commits: BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: None,
            current_remediate_item_id: Some("ITM-1".into()),
            remediate_round: 2,
            max_remediate_rounds: 3,
            total_auto_rounds_used: 2,
            max_total_auto_rounds: 3,
            last_verdict: None,
            last_p0_count: 0,
            last_p1_count: 1,
            last_p2_count: 0,
            initial_p0_count: 0,
            initial_p1_count: 0,
            initial_p2_count: 0,
            round_metrics: Vec::new(),
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2026-12-18T00:00:00Z".into(),
            updated_at: "2026-12-18T00:00:00Z".into(),
            finished_at: None,
        };

        assert!(!outcome_has_mismatched_review_auto_fix(None, &cycle));
        let stage0_outcome = serde_json::json!({
            "driver": "ACP_AGENT",
            "turn_count": 4
        });
        assert!(!outcome_has_mismatched_review_auto_fix(
            Some(&stage0_outcome),
            &cycle
        ));
        let null_raf = serde_json::json!({ "review_auto_fix": null });
        assert!(!outcome_has_mismatched_review_auto_fix(
            Some(&null_raf),
            &cycle
        ));

        let matching = serde_json::json!({
            "review_auto_fix": {
                "cycle_id": "RCY-F02",
                "round": 2,
                "max_rounds": 3,
                "blocking_finding_ids": ["F-1"],
                "p0_count": 0,
                "p1_count": 1,
                "p2_count": 0
            }
        });
        assert!(!outcome_has_mismatched_review_auto_fix(
            Some(&matching),
            &cycle
        ));

        let stale_round = serde_json::json!({
            "review_auto_fix": {
                "cycle_id": "RCY-F02",
                "round": 1,
                "max_rounds": 3
            }
        });
        assert!(outcome_has_mismatched_review_auto_fix(
            Some(&stale_round),
            &cycle
        ));

        let wrong_cycle = serde_json::json!({
            "review_auto_fix": {
                "cycle_id": "RCY-OLD",
                "round": 2,
                "max_rounds": 3
            }
        });
        assert!(outcome_has_mismatched_review_auto_fix(
            Some(&wrong_cycle),
            &cycle
        ));

        let malformed = serde_json::json!({
            "review_auto_fix": "invalid"
        });
        assert!(outcome_has_mismatched_review_auto_fix(
            Some(&malformed),
            &cycle
        ));
    }

    #[test]
    fn v212_pure_cargo_version_bump_exempts_sensitive_cargo_while_dep_change_triggers_tier2() {
        let policy = GovernanceReviewPolicy::default();
        let mut base = BTreeMap::new();
        base.insert("default".to_string(), "1111".to_string());

        let pure_snap = WritableRepoSnapshot {
            repo_id: "default".into(),
            head_sha: Some("2222".into()),
            dirty_fingerprint: Some("fp-clean".into()),
            diff_stat_summary: Some(
                " Cargo.toml | 2 +-\n crates/taskflow-proto/Cargo.toml | 2 +-\n Cargo.lock | 18 +++++++++---------\n README.md | 6 +++---\n 4 files changed, 14 insertions(+), 14 deletions(-)\n"
                    .into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: Some(true),
            per_file_prod_lines: Default::default(),
        };
        let metrics_pure = compute_diff_metrics(
            std::slice::from_ref(&pure_snap),
            &base,
            None,
            None,
            &policy,
            &[],
        );
        assert!(metrics_pure.only_non_code_or_release_bump);
        assert!(metrics_pure.hit_sensitive_paths.is_empty());

        let mut dep_snap = pure_snap.clone();
        dep_snap.cargo_manifest_version_bump_only = Some(false);
        let metrics_dep = compute_diff_metrics(&[dep_snap], &base, None, None, &policy, &[]);
        assert!(!metrics_dep.only_non_code_or_release_bump);
        assert!(
            metrics_dep
                .hit_sensitive_paths
                .iter()
                .any(|p| p == "Cargo.toml")
        );

        let feat_harvest = TurnHarvestRecord {
            change_kind: Some(TurnChangeKind::Feature),
            ..Default::default()
        };
        let metrics_feat =
            compute_diff_metrics(&[pure_snap], &base, None, Some(&feat_harvest), &policy, &[]);
        assert!(!metrics_feat.only_non_code_or_release_bump);
    }

    #[test]
    fn f13_backslash_migration_gate_and_truncation_retention_plus_frozen_reverify_prompt() {
        let mut raw_findings = Vec::new();
        for i in 0..18 {
            raw_findings.push(serde_json::json!({
                "id": format!("P0-{i:02}"),
                "severity": "P0",
                "category": "CORRECTNESS",
                "file": format!("crates/app/src/f{i}.rs"),
                "title": format!("Finding {i}"),
                "evidence": "bug",
                "fix_hint": "fix"
            }));
        }
        raw_findings.push(serde_json::json!({
            "id": "P1-MIG-GATE",
            "severity": "P1",
            "category": "CONTRACT_DRIFT",
            "file": r"crates\taskflow-storage\migrations\0028_extra.sql",
            "title": "Schema migration needed",
            "evidence": "alter table",
            "fix_hint": r"add column in migrations\0028_extra.sql"
        }));
        let outcome = serde_json::json!({
            "review_response_text": format!(
                "```taskflow-review\n{}\n```",
                serde_json::json!({
                    "verdict": "NEEDS_FIX",
                    "summary": "gate test",
                    "findings": raw_findings
                })
            )
        });
        let parsed = parse_taskflow_review_report(Some(&outcome), &[]).expect("parsed");
        assert_eq!(parsed.findings.len(), REVIEW_MAX_FINDINGS);
        assert!(parsed.findings.iter().any(|f| f.id == "P1-MIG-GATE"));
        assert!(finding_requires_dependency_or_schema_migration(
            parsed
                .findings
                .iter()
                .find(|f| f.id == "P1-MIG-GATE")
                .unwrap()
        ));

        let ws = test_ws();
        let frozen_prompt = build_readonly_review_prompt(
            &ws,
            &GovernanceReviewPolicy::default(),
            WorkspaceReviewSourceKind::ConsoleMultiturn,
            "summary",
            ReviewTriggerTier::Tier2,
            &["reason".into()],
            &BTreeMap::new(),
            &BTreeMap::new(),
            &[],
            &DiffMetrics::default(),
            Some(&parsed.findings[..1]),
            true,
            &[],
            &[],
            0,
            &[],
        );
        assert!(frozen_prompt.contains("[SCOPE_FREEZE=true]"));
        assert!(frozen_prompt.contains("进度播报"));
    }

    #[test]
    fn review_fix_p1_01_02_04_09_truncated_diff_multirepo_cargo_deleted_files_and_unfrozen_reverify()
     {
        let ws = test_ws();
        let policy = GovernanceReviewPolicy::default();
        let mut base = BTreeMap::new();
        base.insert("default".to_string(), "1".repeat(40));

        // P1-01/P1-02 (a): truncated diff_stat_summary forces uninspected_gap -> blocks pure release skip.
        let trunc_snap = WritableRepoSnapshot {
            repo_id: "default".into(),
            head_sha: Some("2".repeat(40)),
            dirty_fingerprint: Some("fp-trunc".into()),
            diff_stat_summary: Some(
                " Cargo.toml | 2 +-\n ...[truncated 14 files, 800 bytes]\n".into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: Some(true),
            per_file_prod_lines: Default::default(),
        };
        let metrics_trunc = compute_diff_metrics(&[trunc_snap], &base, None, None, &policy, &[]);
        assert!(!metrics_trunc.only_non_code_or_release_bump);

        // P1-01 (b): multi-repo where repo-b lacks Cargo.toml in diff_stat yet explicitly reports Some(false).
        let mut multi_base = BTreeMap::new();
        multi_base.insert("repo-a".to_string(), "a".repeat(40));
        multi_base.insert("repo-b".to_string(), "b".repeat(40));
        let snap_a = WritableRepoSnapshot {
            repo_id: "repo-a".into(),
            head_sha: Some("c".repeat(40)),
            dirty_fingerprint: Some("fp-a".into()),
            diff_stat_summary: Some(
                " Cargo.toml | 2 +-\n 1 file changed, 1 insertion(+), 1 deletion(-)\n".into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: Some(true),
            per_file_prod_lines: Default::default(),
        };
        let snap_b = WritableRepoSnapshot {
            repo_id: "repo-b".into(),
            head_sha: Some("d".repeat(40)),
            dirty_fingerprint: Some("fp-b".into()),
            diff_stat_summary: Some(
                " README.md | 2 +-\n 1 file changed, 1 insertion(+), 1 deletion(-)\n".into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: Some(false),
            per_file_prod_lines: Default::default(),
        };
        let metrics_multi =
            compute_diff_metrics(&[snap_a, snap_b], &multi_base, None, None, &policy, &[]);
        assert!(!metrics_multi.only_non_code_or_release_bump);

        // P1-04 (c): turn_deleted_files containing .rs is collected and flagged as code change.
        let del_outcome = serde_json::json!({
            "turn_deleted_files": ["crates/auth/src/verify.rs"]
        });
        let collected = collect_outcome_changed_files(Some(&del_outcome));
        assert_eq!(collected, vec!["crates/auth/src/verify.rs".to_string()]);
        assert!(
            !collected
                .iter()
                .all(|p| is_non_code_doc_path(p) || is_release_manifest_path(p))
        );

        // P1-09 (d): is_item_allowed_for_blocking_review_cycle accepts only matching phase + item_id.
        let mut cyc = WorkspaceReviewCycle {
            cycle_id: "RCY-P109".into(),
            workspace_id: "WS-UNIT-1".into(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: "TSK-1".into(),
            source_item_id: "ITM-SRC".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::Reviewing,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec![],
            review_base_commits: base.clone(),
            review_target_commits: base.clone(),
            dirty_fingerprint_before: Some("fp".into()),
            current_review_item_id: Some("ITM-REV".into()),
            current_review_session_key: Some("review-1-r1".into()),
            current_remediate_item_id: Some("ITM-REM".into()),
            remediate_round: 1,
            max_remediate_rounds: 3,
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
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2026-12-17T00:00:00Z".into(),
            updated_at: "2026-12-17T00:00:00Z".into(),
            finished_at: None,
        };
        assert!(crate::state_ledger::is_item_allowed_for_blocking_review_cycle(&cyc, "ITM-REV"));
        assert!(!crate::state_ledger::is_item_allowed_for_blocking_review_cycle(&cyc, "ITM-REM"));
        cyc.status = WorkspaceReviewCycleStatus::Remediating;
        assert!(crate::state_ledger::is_item_allowed_for_blocking_review_cycle(&cyc, "ITM-REM"));
        assert!(!crate::state_ledger::is_item_allowed_for_blocking_review_cycle(&cyc, "ITM-REV"));
        cyc.status = WorkspaceReviewCycleStatus::AwaitingHuman;
        assert!(!crate::state_ledger::is_item_allowed_for_blocking_review_cycle(&cyc, "ITM-REV"));
        assert!(!crate::state_ledger::is_item_allowed_for_blocking_review_cycle(&cyc, "ITM-REM"));

        // (e) recheck_scope_freeze = false omits [SCOPE_FREEZE=true] and preserves full review_base_commits.
        let mut target = BTreeMap::new();
        target.insert("default".to_string(), "3".repeat(40));
        let rev_snap = WritableRepoSnapshot {
            repo_id: "default".into(),
            head_sha: Some("3".repeat(40)),
            dirty_fingerprint: Some("fp-3".into()),
            diff_stat_summary: None,
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
        };
        let finding = ReviewFinding {
            id: "F-1".into(),
            severity: ReviewFindingSeverity::P1,
            category: "BUG".into(),
            file: "crates/a/src/lib.rs".into(),
            line_start: Some(10),
            line_end: None,
            title: "Check".into(),
            evidence: "ev".into(),
            fix_hint: "fix".into(),
            needs_human_decision: false,
            blocks_auto_remediate_reason: None,
        };
        let unfrozen_prompt = build_readonly_review_prompt(
            &ws,
            &policy,
            WorkspaceReviewSourceKind::ConsoleMultiturn,
            "summary",
            ReviewTriggerTier::Tier2,
            &["reason".into()],
            &base,
            &target,
            &[rev_snap],
            &DiffMetrics::default(),
            Some(&[finding]),
            false,
            &[],
            &[],
            0,
            &[],
        );
        assert!(!unfrozen_prompt.contains("[SCOPE_FREEZE=true]"));
        assert!(unfrozen_prompt.contains(&format!("{}..{}", "1".repeat(40), "3".repeat(40))));

        // F-02: is_non_code_doc_path treats .taskflow internal session/context/runtime files as non-code.
        assert!(is_non_code_doc_path(".taskflow/sessions/main.jsonl"));
        assert!(is_non_code_doc_path("./.taskflow/context.json"));
        assert!(is_non_code_doc_path(".taskflow/runtime_state.json"));
        assert!(is_non_code_doc_path(".taskflow/data_repos.json"));
        assert!(is_non_code_doc_path(".taskflow/runtime_epoch"));
        assert!(is_non_code_doc_path(".taskflow/runtime/bin/control"));
        assert!(is_non_code_doc_path(".taskflow/sessions/tmp-1.tmp"));
        assert!(is_non_code_doc_path(".taskflow/outcomes/ITM-1.json"));
        assert!(!is_non_code_doc_path(".taskflow/custom.rs"));
        assert!(!is_non_code_doc_path("crates/x/src/lib.rs"));

        let metrics_taskflow_and_doc = compute_diff_metrics(
            &[WritableRepoSnapshot {
                repo_id: "workspace".into(),
                head_sha: Some("4".repeat(40)),
                dirty_fingerprint: Some("fp-4".into()),
                diff_stat_summary: None,
                diff_patch_preview: None,
                dirty_paths: vec![],
                dirty_count: 0,
                cargo_manifest_version_bump_only: None,
                per_file_prod_lines: Default::default(),
            }],
            &BTreeMap::from([("workspace".to_string(), "3".repeat(40))]),
            None,
            None,
            &policy,
            &[
                ".taskflow/sessions/main.jsonl".to_string(),
                ".taskflow/context.json".to_string(),
                "README.md".to_string(),
            ],
        );
        assert!(metrics_taskflow_and_doc.only_non_code_or_release_bump);
        assert!(!metrics_taskflow_and_doc.any_code_changes);
    }

    #[test]
    fn verified_cargo_version_bump_with_small_test_fix_does_not_escalate_to_sensitive_tier2() {
        let policy = GovernanceReviewPolicy::default();
        let base = BTreeMap::from([("default".to_string(), "1111111".to_string())]);
        let verified_snap = WritableRepoSnapshot {
            repo_id: "default".into(),
            head_sha: Some("2222222".into()),
            dirty_fingerprint: Some("fp-bump-test".into()),
            diff_stat_summary: Some(
                " Cargo.toml | 2 +-\n crates/taskflow-proto/Cargo.toml | 2 +-\n Cargo.lock | 14 +++++++-------\n crates/taskflow-control-mods/tests/integration/flaky.rs | 23 +++++++++++++++++++++++\n 4 files changed, 32 insertions(+), 9 deletions(-)\n"
                    .into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: Some(true),
            per_file_prod_lines: Default::default(),
        };
        let metrics = compute_diff_metrics(
            std::slice::from_ref(&verified_snap),
            &base,
            None,
            None,
            &policy,
            &[],
        );
        assert!(
            metrics.hit_sensitive_paths.is_empty(),
            "verified cargo version bump must not leak Cargo.toml/Cargo.lock into sensitive_hits: {:?}",
            metrics.hit_sensitive_paths
        );
        assert_eq!(metrics.total_source_files, 1);
        assert_eq!(metrics.touched_crates_count, 1);
        assert!(!metrics.only_non_code_or_release_bump);

        let mut dep_change = verified_snap;
        dep_change.cargo_manifest_version_bump_only = Some(false);
        let dep_metrics = compute_diff_metrics(&[dep_change], &base, None, None, &policy, &[]);
        assert!(
            dep_metrics
                .hit_sensitive_paths
                .iter()
                .any(|p| p == "Cargo.toml")
        );
    }

    #[test]
    fn build_readonly_review_prompt_inlines_bounded_diff_patch_for_r1_and_r2_with_redaction() {
        let mut ws = test_ws();
        ws.workspace_id = "WS-PROMPT-DIFF".into();
        ws.name = "Prompt Diff".into();
        ws.common_goal = "ship fast".into();
        let policy = GovernanceReviewPolicy::default();
        let big_patch = format!(
            "diff --git a/crates/a/src/lib.rs b/crates/a/src/lib.rs\n+const SECRET: &str = \"super-secret-xyz\";\n{}",
            "+pub fn line() {}\n".repeat(2000)
        );
        let snap = WritableRepoSnapshot {
            repo_id: "default".into(),
            head_sha: Some("bbb222".into()),
            dirty_fingerprint: Some("fp-diff".into()),
            diff_stat_summary: Some(" crates/a/src/lib.rs | 20 +".into()),
            diff_patch_preview: Some(big_patch),
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
        };
        let base = BTreeMap::from([("default".to_string(), "aaa111".to_string())]);
        let target = BTreeMap::from([("default".to_string(), "bbb222".to_string())]);
        let metrics = DiffMetrics::default();
        let secrets = vec!["super-secret-xyz".to_string()];

        let r1 = build_readonly_review_prompt(
            &ws,
            &policy,
            WorkspaceReviewSourceKind::ConsoleMultiturn,
            "r1 summary",
            ReviewTriggerTier::Tier1,
            &["code_change".to_string()],
            &base,
            &target,
            std::slice::from_ref(&snap),
            &metrics,
            None,
            false,
            &[],
            &[],
            0,
            &secrets,
        );
        assert!(r1.contains("### 预内联变更 Diff 预览（repo `default`: aaa111..bbb222）"));
        assert!(r1.contains("````diff"));
        assert!(r1.contains("\n+pub fn line() {}"));
        assert!(!r1.contains("super-secret-xyz"));
        assert!(r1.contains("...[truncated]"));

        let finding = ReviewFinding {
            id: "F-01".into(),
            severity: ReviewFindingSeverity::P1,
            category: "CORRECTNESS".into(),
            file: "crates/a/src/lib.rs".into(),
            line_start: Some(1),
            line_end: Some(2),
            title: "check".into(),
            evidence: "ev".into(),
            fix_hint: "fix".into(),
            needs_human_decision: false,
            blocks_auto_remediate_reason: None,
        };
        let r2 = build_readonly_review_prompt(
            &ws,
            &policy,
            WorkspaceReviewSourceKind::ConsoleMultiturn,
            "r2 summary",
            ReviewTriggerTier::Tier1,
            &["reverify".to_string()],
            &base,
            &target,
            &[snap],
            &metrics,
            Some(&[finding]),
            true,
            &[],
            &[],
            0,
            &secrets,
        );
        assert!(
            r2.contains("### REVERIFYING 收口增量 Diff 预览（repo `default`: aaa111..bbb222）")
        );
        assert!(!r2.contains("super-secret-xyz"));
    }

    #[test]
    fn convergence_first_escalation_allows_progress_and_stops_on_repeat_worsen_or_cap() {
        let policy = GovernanceReviewPolicy::default();
        let make_finding =
            |id: &str, file: &str, cat: &str, ls: u32, le: u32, title: &str| ReviewFinding {
                id: id.into(),
                severity: ReviewFindingSeverity::P1,
                category: cat.into(),
                file: file.into(),
                line_start: Some(ls),
                line_end: Some(le),
                title: title.into(),
                evidence: "ev".into(),
                fix_hint: "fix".into(),
                needs_human_decision: false,
                blocks_auto_remediate_reason: None,
            };
        let base_cycle =
            |prev_count: u32,
             rem_round: u8,
             max_rem: u8,
             tot_used: u8,
             max_tot: u8,
             prev_findings: Vec<ReviewFinding>| WorkspaceReviewCycle {
                cycle_id: "RCY-CONV".into(),
                workspace_id: "WS-1".into(),
                source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
                source_task_id: "TSK-1".into(),
                source_item_id: "ITM-1".into(),
                source_session_key: "main".into(),
                source_draft_id: None,
                status: WorkspaceReviewCycleStatus::Reverifying,
                trigger_tier: ReviewTriggerTier::Tier1,
                trigger_reasons: vec![],
                review_base_commits: BTreeMap::new(),
                review_target_commits: BTreeMap::new(),
                dirty_fingerprint_before: None,
                current_review_item_id: None,
                current_review_session_key: None,
                current_remediate_item_id: None,
                remediate_round: rem_round,
                max_remediate_rounds: max_rem,
                total_auto_rounds_used: tot_used,
                max_total_auto_rounds: max_tot,
                last_verdict: Some(ReviewVerdict::NeedsFix),
                last_p0_count: 0,
                last_p1_count: prev_count,
                last_p2_count: 0,
                initial_p0_count: 0,
                initial_p1_count: 0,
                initial_p2_count: 0,
                round_metrics: Vec::new(),
                findings: prev_findings,
                escalation_reason: None,
                last_summary: None,
                supplemental_notes: vec![],
                finding_decisions: vec![],
                barrier_released: false,
                expected_epoch: 1,
                context_revision: 1,
                created_at: chrono::Utc::now().to_rfc3339(),
                updated_at: chrono::Utc::now().to_rfc3339(),
                finished_at: None,
            };
        let make_report = |findings: Vec<ReviewFinding>| ParsedReviewReport {
            verdict: ReviewVerdict::NeedsFix,
            p0_count: 0,
            p1_count: findings.len() as u32,
            p2_count: 0,
            summary: "s".into(),
            findings,
        };

        let f_old = make_finding("F-01", "src/a.rs", "CONCURRENCY", 10, 20, "race on lock");
        let f_new_distinct =
            make_finding("F-02", "src/b.rs", "CORRECTNESS", 50, 60, "missing check");
        let f_repeat_same_title =
            make_finding("F-01", "src/a.rs", "CONCURRENCY", 12, 22, "race  on LOCK");
        let f_repeat_overlap = make_finding(
            "F-03",
            "src\\a.rs",
            "concurrency",
            15,
            25,
            "different phrasing",
        );

        // Progress (4 -> 1) continues when unlimited (0, 0).
        let cyc_prog = base_cycle(4, 2, 0, 2, 0, vec![f_old.clone()]);
        assert!(
            evaluate_human_escalation_reason(
                &cyc_prog,
                &policy,
                &make_report(vec![f_new_distinct.clone()])
            )
            .is_none()
        );

        // Distinct new P1 (1 -> 1) continues when unlimited (0, 0).
        let cyc_distinct = base_cycle(1, 2, 0, 2, 0, vec![f_old.clone()]);
        assert!(
            evaluate_human_escalation_reason(
                &cyc_distinct,
                &policy,
                &make_report(vec![f_new_distinct.clone()])
            )
            .is_none()
        );

        // Repeated identical unresolved P1 (1 -> 1) escalates to human.
        let r_dup = evaluate_human_escalation_reason(
            &cyc_distinct,
            &policy,
            &make_report(vec![f_repeat_same_title]),
        )
        .unwrap();
        assert!(r_dup.contains("未收敛的重复阻断问题"));

        let r_ov = evaluate_human_escalation_reason(
            &cyc_distinct,
            &policy,
            &make_report(vec![f_repeat_overlap]),
        )
        .unwrap();
        assert!(r_ov.contains("未收敛的重复阻断问题"));

        // Worsening (1 -> 2) escalates to human.
        let r_worse = evaluate_human_escalation_reason(
            &cyc_distinct,
            &policy,
            &make_report(vec![f_old.clone(), f_new_distinct.clone()]),
        )
        .unwrap();
        assert!(r_worse.contains("恶化熔断"));

        // Emergency runaway cap at round 12 when unlimited.
        let cyc_emergency = base_cycle(4, REVIEW_UNBOUNDED_EMERGENCY_MAX_ROUNDS, 0, 12, 0, vec![]);
        assert!(
            evaluate_human_escalation_reason(
                &cyc_emergency,
                &policy,
                &make_report(vec![f_new_distinct.clone()])
            )
            .is_some()
        );

        // Explicit configured cap max_remediate_rounds=2 is honored.
        let cyc_explicit = base_cycle(4, 2, 2, 2, 0, vec![]);
        assert!(
            evaluate_human_escalation_reason(
                &cyc_explicit,
                &policy,
                &make_report(vec![f_new_distinct])
            )
            .unwrap()
            .contains("自动评审收口轮次上限 (2/2)")
        );

        // Unbounded remediation prompt renders "(第 2 轮)".
        let prompt = build_review_remediation_prompt(
            &base_cycle(1, 2, 0, 2, 0, vec![f_old]),
            &policy,
            AutoRemediateMode::BlockingOnly,
            None,
            &[],
        );
        assert!(prompt.contains("(第 2 轮)"));
        assert!(prompt.contains("AgentManagedGuards"));
    }

    #[test]
    fn all_findings_mode_enforces_p2_worsening_and_repeat_stagnation_fuses() {
        let policy = GovernanceReviewPolicy {
            auto_remediate_mode: AutoRemediateMode::AllFindings,
            max_review_fix_rounds: 0,
            max_total_auto_rounds: 0,
            ..Default::default()
        };
        let make_finding = |id: &str,
                            sev: ReviewFindingSeverity,
                            file: &str,
                            cat: &str,
                            ls: u32,
                            le: u32,
                            title: &str| ReviewFinding {
            id: id.into(),
            severity: sev,
            category: cat.into(),
            file: file.into(),
            line_start: Some(ls),
            line_end: Some(le),
            title: title.into(),
            evidence: "ev".into(),
            fix_hint: "fix".into(),
            needs_human_decision: false,
            blocks_auto_remediate_reason: None,
        };
        let base_cycle =
            |p0: u32, p1: u32, p2: u32, findings: Vec<ReviewFinding>| WorkspaceReviewCycle {
                cycle_id: "RCY-ALL".into(),
                workspace_id: "WS-1".into(),
                source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
                source_task_id: "TSK-1".into(),
                source_item_id: "ITM-1".into(),
                source_session_key: "main".into(),
                source_draft_id: None,
                status: WorkspaceReviewCycleStatus::Reverifying,
                trigger_tier: ReviewTriggerTier::Tier1,
                trigger_reasons: vec![],
                review_base_commits: BTreeMap::new(),
                review_target_commits: BTreeMap::new(),
                dirty_fingerprint_before: None,
                current_review_item_id: None,
                current_review_session_key: None,
                current_remediate_item_id: None,
                remediate_round: 1,
                max_remediate_rounds: 0,
                total_auto_rounds_used: 1,
                max_total_auto_rounds: 0,
                last_verdict: Some(ReviewVerdict::NeedsFix),
                last_p0_count: p0,
                last_p1_count: p1,
                last_p2_count: p2,
                initial_p0_count: 0,
                initial_p1_count: 0,
                initial_p2_count: 0,
                round_metrics: Vec::new(),
                findings,
                escalation_reason: None,
                last_summary: None,
                supplemental_notes: vec![],
                finding_decisions: vec![],
                barrier_released: false,
                expected_epoch: 1,
                context_revision: 1,
                created_at: chrono::Utc::now().to_rfc3339(),
                updated_at: chrono::Utc::now().to_rfc3339(),
                finished_at: None,
            };
        let make_report =
            |p0: u32, p1: u32, p2: u32, findings: Vec<ReviewFinding>| ParsedReviewReport {
                verdict: ReviewVerdict::NeedsFix,
                p0_count: p0,
                p1_count: p1,
                p2_count: p2,
                summary: "s".into(),
                findings,
            };

        let p2_old = make_finding(
            "F-01",
            ReviewFindingSeverity::P2,
            "src/ui.rs",
            "CORRECTNESS",
            10,
            20,
            "stale tooltip text",
        );
        let p2_distinct = make_finding(
            "F-02",
            ReviewFindingSeverity::P2,
            "src/other.rs",
            "TESTS",
            50,
            60,
            "add edge assertion",
        );
        let p2_repeat_title = make_finding(
            "F-01",
            ReviewFindingSeverity::P2,
            "src/ui.rs",
            "CORRECTNESS",
            100,
            110,
            "stale   TOOLTIP text",
        );
        let p2_repeat_overlap = make_finding(
            "F-03",
            ReviewFindingSeverity::P2,
            "src\\ui.rs",
            "correctness",
            15,
            25,
            "rephrased wording",
        );
        let p1_a = make_finding(
            "F-10",
            ReviewFindingSeverity::P1,
            "src/core.rs",
            "CONCURRENCY",
            30,
            40,
            "lock ordering",
        );
        let p1_b = make_finding(
            "F-11",
            ReviewFindingSeverity::P1,
            "src/net.rs",
            "SECURITY",
            70,
            80,
            "unvalidated header",
        );

        // 1. Pure P2 worsening (1 -> 2) escalates immediately.
        let r_worse = evaluate_human_escalation_reason(
            &base_cycle(0, 0, 1, vec![p2_old.clone()]),
            &policy,
            &make_report(0, 0, 2, vec![p2_old.clone(), p2_distinct.clone()]),
        )
        .unwrap();
        assert!(r_worse.contains("恶化熔断"));

        // 2. Pure P2 repeat stagnation (1 -> 1) escalates on same normalized title and on same category + overlapping lines.
        let r_dup_title = evaluate_human_escalation_reason(
            &base_cycle(0, 0, 1, vec![p2_old.clone()]),
            &policy,
            &make_report(0, 0, 1, vec![p2_repeat_title]),
        )
        .unwrap();
        assert!(r_dup_title.contains("未收敛的重复待收口问题"));

        let r_dup_overlap = evaluate_human_escalation_reason(
            &base_cycle(0, 0, 1, vec![p2_old.clone()]),
            &policy,
            &make_report(0, 0, 1, vec![p2_repeat_overlap]),
        )
        .unwrap();
        assert!(r_dup_overlap.contains("未收敛的重复待收口问题"));

        // 3. Pure P2 progress (2 -> 1) and distinct new P2 (1 -> 1) continue remediation.
        assert!(
            evaluate_human_escalation_reason(
                &base_cycle(0, 0, 2, vec![p2_old.clone()]),
                &policy,
                &make_report(0, 0, 1, vec![p2_distinct.clone()])
            )
            .is_none()
        );
        assert!(
            evaluate_human_escalation_reason(
                &base_cycle(0, 0, 1, vec![p2_old]),
                &policy,
                &make_report(0, 0, 1, vec![p2_distinct])
            )
            .is_none()
        );

        // 4. Mixed regression (0 P0, 1 P1, 3 P2 -> 0 P0, 2 P1, 0 P2) escalates on blocking worsening even though total dropped.
        let r_mixed = evaluate_human_escalation_reason(
            &base_cycle(0, 1, 3, vec![p1_a.clone()]),
            &policy,
            &make_report(0, 2, 0, vec![p1_a, p1_b]),
        )
        .unwrap();
        assert!(r_mixed.contains("恶化熔断"));
        assert!(r_mixed.contains("阻断问题数由 1 增至 2"));
    }

    #[test]
    fn format_review_report_parse_failure_reason_appends_redacted_snippet_and_handles_empty() {
        use super::format_review_report_parse_failure_reason;
        use serde_json::json;

        let outcome = json!({
            "review_response_text": "\n⚠ failed to construct executor: plan model not specified\ntoken=sk-secret999\n"
        });
        let msg = format_review_report_parse_failure_reason(
            "no ```taskflow-review fenced JSON block found",
            Some(&outcome),
            &["sk-secret999".to_string()],
        );
        assert!(msg.contains("独立评审未输出合法 ```taskflow-review 结构化结论"));
        assert!(msg.contains("原始输出摘要："));
        assert!(msg.contains("plan model not specified"));
        assert!(!msg.contains("sk-secret999"));
        assert!(!msg.contains('\n'));

        let empty_outcome = json!({ "review_response_text": "   \n  " });
        let fallback_empty =
            format_review_report_parse_failure_reason("missing block", Some(&empty_outcome), &[]);
        assert_eq!(
            fallback_empty,
            "独立评审未输出合法 ```taskflow-review 结构化结论 (missing block)，请人工核查"
        );
        let fallback_none = format_review_report_parse_failure_reason("missing block", None, &[]);
        assert_eq!(
            fallback_none,
            "独立评审未输出合法 ```taskflow-review 结构化结论 (missing block)，请人工核查"
        );
    }

    #[test]
    fn prod_vs_test_diff_weighting_skips_test_bloat_and_fails_closed_on_truncation_or_sensitive() {
        let policy = GovernanceReviewPolicy {
            auto_review_mode: AutoReviewMode::OnRisky,
            diff_lines_threshold: 120,
            diff_files_threshold: 4,
            sensitive_path_globs: vec!["**/secret*".into()],
            ..GovernanceReviewPolicy::default()
        };
        let mut ws = test_ws();
        ws.status = WorkspaceStatus::Idle;
        let mut src_item = test_item("main");
        src_item.status = TaskItemStatus::Completed;
        let ctx = ReviewCommitContext {
            workspace_id: &ws.workspace_id,
            trigger_item_id: Some(&src_item.item_id),
            req_epoch: 1,
            req_context_revision: 1,
            req_runtime_seq: 1,
            req_item_status: Some(TaskItemStatus::Completed),
            req_commit_reason: CommitReason::TaskOutcome,
            req_guard_runs: &[],
            req_structured_outcome: None,
            req_turn_harvest: None,
            req_item_error: None,
            req_turn_changed_files: &[],
            req_pre_commit_commits: None,
        };
        let base = BTreeMap::from([("data".to_string(), "1".repeat(40))]);

        // 1. Small production change (20 lines, 1 crate) + large test additions (200 lines, 3 files) -> skip TIER2 in ON_RISKY.
        let snap_tests = WritableRepoSnapshot {
            repo_id: "data".into(),
            head_sha: Some("2".repeat(40)),
            dirty_fingerprint: Some("fp".into()),
            diff_stat_summary: Some(
                [
                    " crates/taskflow-proto/src/lib.rs | 20 ++++++++++----------",
                    " crates/taskflow-proto/tests/big_e2e.rs | 110 +++++++++++++++",
                    " crates/taskflow-control-mods/src/foo_tests.rs | 50 +++++",
                    " frontend/tests/sample.test.mjs | 40 ++++",
                    " 4 files changed, 200 insertions(+), 20 deletions(-)",
                ]
                .join("\n"),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
        };
        let metrics = compute_diff_metrics(
            std::slice::from_ref(&snap_tests),
            &base,
            None,
            None,
            &policy,
            &[],
        );
        assert_eq!(metrics.total_changed_lines, 220);
        assert_eq!(metrics.prod_changed_lines, 20);
        assert_eq!(metrics.prod_source_files, 1);
        assert_eq!(metrics.prod_touched_crates_count, 1);
        assert!(!metrics.prod_touches_frontend_and_backend);
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &src_item,
                &ctx,
                &policy,
                false,
                0,
                false,
                true,
                &metrics,
            ),
            TriggerDecision::Skip("tier1_accumulating_in_on_risky_mode")
        ));

        // 2. Truncated diff stat MUST fail closed to total_lines / total_source_files -> TIER2.
        let mut snap_trunc = snap_tests;
        snap_trunc.diff_stat_summary = Some(
            [
                " crates/taskflow-proto/src/lib.rs | 20 ++++++++++",
                " ...[truncated 4 files]...",
                " 5 files changed, 200 insertions(+), 20 deletions(-)",
            ]
            .join("\n"),
        );
        let metrics_trunc = compute_diff_metrics(&[snap_trunc], &base, None, None, &policy, &[]);
        assert_eq!(metrics_trunc.prod_changed_lines, 220);
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &src_item,
                &ctx,
                &policy,
                false,
                0,
                false,
                true,
                &metrics_trunc,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));

        // 3. Sensitive path hit even inside test directory STILL triggers TIER2.
        let snap_sens = WritableRepoSnapshot {
            repo_id: "data".into(),
            head_sha: Some("3".repeat(40)),
            dirty_fingerprint: Some("fp".into()),
            diff_stat_summary: Some(
                " crates/taskflow-proto/tests/secret_helper.rs | 5 +++++\n 1 file changed, 5 insertions(+)"
                    .into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: Default::default(),
        };
        let metrics_sens = compute_diff_metrics(&[snap_sens], &base, None, None, &policy, &[]);
        assert_eq!(metrics_sens.prod_changed_lines, 0);
        assert!(!metrics_sens.hit_sensitive_paths.is_empty());
        assert!(matches!(
            evaluate_auto_review_trigger(
                &ws,
                true,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                &src_item,
                &ctx,
                &policy,
                false,
                0,
                false,
                true,
                &metrics_sens,
            ),
            TriggerDecision::Trigger {
                tier: ReviewTriggerTier::Tier2,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn load_source_scope_summary_falls_back_to_truncated_driver_prompt_when_exec_command_empty()
     {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let long_prompt = "中文提示".repeat(250); // > 1200 UTF-8 bytes
        let drv = AcpDriverConfig {
            prompt: long_prompt,
            ..Default::default()
        };
        let item = TaskItem {
            item_id: "ITM-SCOPE-1".into(),
            task_id: "TSK-SCOPE-1".into(),
            workspace_id: "WS-SCOPE-1".into(),
            step_index: 1,
            depends_on: vec![],
            name: "review".into(),
            exec_type: "ACP_REVIEW".into(),
            driver_mode: ExecutionDriverMode::AcpAgent,
            driver_config: Some(serde_json::to_value(&drv).unwrap()),
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: false,
            cross_platform: true,
            status: TaskItemStatus::Completed,
            progress_pct: 100,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-23T00:00:00Z".into(),
            completed_at: Some("2026-12-23T00:00:00Z".into()),
        };
        let summary = load_source_scope_summary(&repo, (&item, None)).await;
        assert!(summary.contains("来源执行指令："));
        assert!(summary.ends_with('…'));
        assert!(summary.len() <= 1300);
    }

    #[test]
    fn v216_per_file_prod_lines_and_soft_timeout_escalation() {
        let policy = GovernanceReviewPolicy {
            auto_review_mode: AutoReviewMode::OnRisky,
            auto_remediate_mode: AutoRemediateMode::BlockingOnly,
            diff_lines_threshold: 200,
            max_review_fix_rounds: 0,
            review_cycle_soft_timeout_secs: 1800,
            ..GovernanceReviewPolicy::default()
        };
        let mut prod_map = BTreeMap::new();
        prod_map.insert("crates/taskflow-proto/src/lib.rs".to_string(), 0u32);
        let snap = WritableRepoSnapshot {
            repo_id: "default".into(),
            head_sha: Some("2".repeat(40)),
            dirty_fingerprint: Some("fp".into()),
            diff_stat_summary: Some(
                " crates/taskflow-proto/src/lib.rs | 120 +++++++++++++++++++++++++++++++++++++\n 1 file changed, 120 insertions(+)\n"
                    .into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: prod_map,
        };
        let base = BTreeMap::from([("default".to_string(), "1".repeat(40))]);
        let metrics = compute_diff_metrics(&[snap], &base, None, None, &policy, &[]);
        assert_eq!(metrics.total_changed_lines, 120);
        assert_eq!(metrics.prod_changed_lines, 0);
        assert_eq!(metrics.prod_source_files, 0);

        let old_ts = (chrono::Utc::now() - chrono::Duration::seconds(2000)).to_rfc3339();
        let mut cycle = WorkspaceReviewCycle {
            cycle_id: "RCY-TO".into(),
            workspace_id: "WS-1".into(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: "TSK-1".into(),
            source_item_id: "ITM-1".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::Reverifying,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec![],
            review_base_commits: BTreeMap::new(),
            review_target_commits: BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: None,
            current_remediate_item_id: None,
            remediate_round: 0,
            max_remediate_rounds: 0,
            total_auto_rounds_used: 0,
            max_total_auto_rounds: 0,
            last_verdict: Some(ReviewVerdict::NeedsFix),
            last_p0_count: 0,
            last_p1_count: 1,
            last_p2_count: 0,
            initial_p0_count: 0,
            initial_p1_count: 1,
            initial_p2_count: 0,
            round_metrics: vec![],
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: 1,
            context_revision: 0,
            created_at: old_ts,
            updated_at: chrono::Utc::now().to_rfc3339(),
            finished_at: None,
        };
        let report = ParsedReviewReport {
            verdict: ReviewVerdict::NeedsFix,
            p0_count: 0,
            p1_count: 1,
            p2_count: 0,
            findings: vec![ReviewFinding {
                id: "F-1".into(),
                severity: ReviewFindingSeverity::P1,
                category: "BUG".into(),
                file: "src/a.rs".into(),
                line_start: Some(1),
                line_end: Some(2),
                title: "issue".into(),
                evidence: "ev".into(),
                fix_hint: "fix".into(),
                needs_human_decision: false,
                blocks_auto_remediate_reason: None,
            }],
            summary: "still needs fix".into(),
        };
        // Round 0 must NOT trigger soft timeout escalation yet.
        assert!(evaluate_human_escalation_reason(&cycle, &policy, &report).is_none());
        // Round 1+ triggers soft timeout escalation.
        cycle.remediate_round = 1;
        let esc = evaluate_human_escalation_reason(&cycle, &policy, &report)
            .expect("round 1+ past soft timeout must escalate");
        assert!(esc.contains("软超时"));
    }

    #[test]
    fn rcy_9fa211_f03_multi_repo_same_rel_path_does_not_overwrite_prod_metrics() {
        let policy = GovernanceReviewPolicy {
            auto_review_mode: AutoReviewMode::OnRisky,
            auto_remediate_mode: AutoRemediateMode::BlockingOnly,
            diff_lines_threshold: 120,
            ..GovernanceReviewPolicy::default()
        };
        let snap_a = WritableRepoSnapshot {
            repo_id: "repo_a".into(),
            head_sha: Some("2".repeat(40)),
            dirty_fingerprint: Some("fp-a".into()),
            diff_stat_summary: Some(
                " src/lib.rs | 200 +++++++++++++++++++++++++++++++++++++\n 1 file changed, 200 insertions(+)\n"
                    .into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: BTreeMap::new(),
        };
        let mut b_prod = BTreeMap::new();
        b_prod.insert("src/lib.rs".to_string(), 0u32);
        let snap_b = WritableRepoSnapshot {
            repo_id: "repo_b".into(),
            head_sha: Some("3".repeat(40)),
            dirty_fingerprint: Some("fp-b".into()),
            diff_stat_summary: Some(
                " src/lib.rs | 50 ++++++++++\n 1 file changed, 50 insertions(+)\n".into(),
            ),
            diff_patch_preview: None,
            dirty_paths: vec![],
            dirty_count: 0,
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: b_prod,
        };
        let base = BTreeMap::from([
            ("repo_a".to_string(), "1".repeat(40)),
            ("repo_b".to_string(), "1".repeat(40)),
        ]);
        let metrics = compute_diff_metrics(&[snap_a, snap_b], &base, None, None, &policy, &[]);
        assert_eq!(metrics.total_changed_lines, 250);
        assert_eq!(metrics.prod_changed_lines, 200);
        assert_eq!(metrics.prod_source_files, 1);
    }

    #[test]
    fn v217_heterogeneous_review_agent_profile_skips_cross_engine_model_inheritance() {
        let mut ws = test_ws();
        ws.default_acp_profile = Some("agy".into());
        ws.default_acp_model = Some("gemini-4-neon".into());
        ws.default_acp_thought_level = Some("high".into());

        let src_cfg = AcpDriverConfig {
            agent_profile: "agy".into(),
            model: Some("gemini-4-neon".into()),
            thought_level: Some("high".into()),
            ..Default::default()
        };

        // Cross-engine review profile without explicit review_model must NOT inherit agy model/thought.
        let cross_policy = GovernanceReviewPolicy {
            review_agent_profile: Some("workorch".into()),
            ..GovernanceReviewPolicy::default()
        };
        assert_eq!(
            resolve_review_profile_model_and_thought(
                &cross_policy,
                &ws,
                Some(&src_cfg),
                "fallback".into(),
                ReviewTriggerTier::Tier2,
                false,
            ),
            ("workorch".into(), None, None)
        );

        // Same-engine review profile inherits source model/thought.
        let same_policy = GovernanceReviewPolicy {
            review_agent_profile: Some("agy".into()),
            ..GovernanceReviewPolicy::default()
        };
        assert_eq!(
            resolve_review_profile_model_and_thought(
                &same_policy,
                &ws,
                Some(&src_cfg),
                "fallback".into(),
                ReviewTriggerTier::Tier2,
                false,
            ),
            (
                "agy".into(),
                Some("gemini-4-neon".into()),
                Some("high".into())
            )
        );

        // Explicit review_model overrides cross-engine profile while still skipping incompatible thought_level.
        let explicit_policy = GovernanceReviewPolicy {
            review_agent_profile: Some("workorch".into()),
            review_model: Some("deepseek-r1".into()),
            ..GovernanceReviewPolicy::default()
        };
        assert_eq!(
            resolve_review_profile_model_and_thought(
                &explicit_policy,
                &ws,
                Some(&src_cfg),
                "fallback".into(),
                ReviewTriggerTier::Tier2,
                false,
            ),
            ("workorch".into(), Some("deepseek-r1".into()), None)
        );
    }

    #[test]
    fn tiered_review_model_routes_tier1_tier2_and_reverify() {
        let mut ws = test_ws();
        ws.default_acp_profile = Some("agy".into());
        ws.default_acp_model = Some("gemini-pro-orchestrator-neon".into());
        let policy = GovernanceReviewPolicy {
            review_agent_profile: Some("agy".into()),
            review_model: Some("gemini-pro-orchestrator-neon".into()),
            review_thought_level: Some("high".into()),
            review_tier1_model: Some("gemini-4-carbon".into()),
            review_tier1_thought_level: Some("medium".into()),
            review_reverify_model: Some("claude-sonnet-5-5".into()),
            review_reverify_thought_level: Some("low".into()),
            ..GovernanceReviewPolicy::default()
        };
        // Tier 2 initial review -> main review_model.
        assert_eq!(
            resolve_review_profile_model_and_thought(
                &policy,
                &ws,
                None,
                "agy".into(),
                ReviewTriggerTier::Tier2,
                false,
            ),
            (
                "agy".into(),
                Some("gemini-pro-orchestrator-neon".into()),
                Some("high".into())
            )
        );
        // Tier 1 initial review -> review_tier1_model.
        assert_eq!(
            resolve_review_profile_model_and_thought(
                &policy,
                &ws,
                None,
                "agy".into(),
                ReviewTriggerTier::Tier1,
                false,
            ),
            (
                "agy".into(),
                Some("gemini-4-carbon".into()),
                Some("medium".into())
            )
        );
        // Reverify (even on Tier 1) -> review_reverify_model wins.
        assert_eq!(
            resolve_review_profile_model_and_thought(
                &policy,
                &ws,
                None,
                "agy".into(),
                ReviewTriggerTier::Tier1,
                true,
            ),
            (
                "agy".into(),
                Some("claude-sonnet-5-5".into()),
                Some("low".into())
            )
        );
        // Fallback when stage model is empty -> uses main review_model (and stage thought override if set).
        let thought_only = GovernanceReviewPolicy {
            review_agent_profile: Some("agy".into()),
            review_model: Some("gemini-4-neon".into()),
            review_thought_level: Some("high".into()),
            review_reverify_thought_level: Some("low".into()),
            ..GovernanceReviewPolicy::default()
        };
        assert_eq!(
            resolve_review_profile_model_and_thought(
                &thought_only,
                &ws,
                None,
                "agy".into(),
                ReviewTriggerTier::Tier2,
                true,
            ),
            (
                "agy".into(),
                Some("gemini-4-neon".into()),
                Some("low".into())
            )
        );
    }

    #[test]
    fn parse_review_report_repairs_invalid_escapes_and_raw_newlines() {
        let outcome = serde_json::json!({
            "review_report_raw": r#"{
  "verdict": "NEEDS_FIX",
  "severity_counts": { "p0": 0, "p1": 1, "p2": 0 },
  "summary": "contains single quote \' escape and regex \d+",
  "findings": [
    {
      "id": "F-01",
      "severity": "P1",
      "category": "CORRECTNESS",
      "file": "a/b.go",
      "line_start": 10,
      "line_end": 12,
      "title": "isSafeLinearGradient rejects ;{}\'\"<>",
      "evidence": "line1
line2 with \s escape",
      "fix_hint": "fix escape",
      "needs_human_decision": false
    }
  ]
}"#
        });
        let parsed = parse_taskflow_review_report(Some(&outcome), &[])
            .expect("repair_invalid_json_string_escapes must recover RCY-EA9A style escapes");
        assert_eq!(parsed.verdict, ReviewVerdict::NeedsFix);
        assert_eq!(parsed.p1_count, 1);
        assert!(parsed.summary.contains("single quote ' escape"));
        assert!(parsed.summary.contains(r"\d+"));
        assert!(parsed.findings[0].title.contains("'\"<>"));
        assert!(parsed.findings[0].evidence.contains("line1\nline2"));
    }

    #[tokio::test]
    async fn load_workspace_redaction_secrets_includes_orchestrator_token_and_redacts_all_surfaces()
    {
        use taskflow_proto::{
            CreateCredentialRequest, CreateWorkspaceRequest, CredentialSecretPayload,
            ResourceBindingTarget, WorkspaceResourceBindingInput,
        };
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let aead_val = "AeadReviewSecret_7766";
        repo.create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-REV-TFO".into()),
            name: "Review AEAD Secret".into(),
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            payload: CredentialSecretPayload::ApiToken {
                token: aead_val.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            },
        })
        .await
        .unwrap();
        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some("WS-REV-TFO".into()),
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    name: "Review Token Workspace".into(),
                    owner_group: "core".into(),
                    common_goal: format!("goal https://github.com/muidea/task-flow {aead_val}"),
                    retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "master".into(),
                    },
                    default_input_timeout: InteractionTimeoutPolicy::KeepWaiting,
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 128,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
                    work_dir: None,
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![WorkspaceResourceBindingInput {
                        binding_id: Some("BND-REV-TFO".into()),
                        target: ResourceBindingTarget::DirectCredential {
                            credential_id: "CRED-REV-TFO".into(),
                            alias: "rev_cred".into(),
                            env_aliases: BTreeMap::new(),
                        },
                        read_only_notice: None,
                    }],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    governance_bindings: vec![],
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap();
        let orch_tok = repo.derive_orchestrator_token(&ws.workspace_id);
        assert!(orch_tok.starts_with("tfo_") && orch_tok.len() >= 8);

        let secrets = load_workspace_redaction_secrets(&repo, &ws.workspace_id).await;
        assert!(secrets.contains(&aead_val.to_string()));
        assert!(secrets.contains(&orch_tok));

        let prompt = build_readonly_review_prompt(
            &ws,
            &GovernanceReviewPolicy::default(),
            WorkspaceReviewSourceKind::ConsoleMultiturn,
            &format!("Basic auth check {orch_tok} and {aead_val}"),
            ReviewTriggerTier::Tier2,
            &["code_change".into()],
            &BTreeMap::new(),
            &BTreeMap::new(),
            &[],
            &DiffMetrics::default(),
            None,
            false,
            &[],
            &[],
            0,
            &secrets,
        );
        assert!(prompt.contains("https://github.com/muidea/task-flow"));
        assert!(prompt.contains("Basic auth"));
        assert!(!prompt.contains(&orch_tok));
        assert!(!prompt.contains(aead_val));

        let outcome = serde_json::json!({
            "review_response_text": format!(
                "```taskflow-review\n{{\"verdict\":\"LGTM\",\"severity_counts\":{{\"p0\":0,\"p1\":0,\"p2\":0}},\"summary\":\"Basic auth ok {orch_tok} {aead_val}\",\"findings\":[]}}\n```"
            )
        });
        let report = parse_taskflow_review_report(Some(&outcome), &secrets).expect("valid report");
        assert!(report.summary.contains("Basic auth ok"));
        assert!(!report.summary.contains(&orch_tok));
        assert!(!report.summary.contains(aead_val));

        let note = prepare_redacted_review_supplemental_note(
            &format!("note https://github.com/muidea/task-flow {orch_tok} {aead_val}"),
            vec![],
            WorkspaceReviewCycleStatus::AwaitingHuman,
            &secrets,
        )
        .expect("valid note");
        assert!(note.content.contains("https://github.com/muidea/task-flow"));
        assert!(!note.content.contains(&orch_tok));
        assert!(!note.content.contains(aead_val));
    }

    #[test]
    fn matched_t1_spec_files_prioritizes_weight_and_top4_and_matches_repo_mounts() {
        let mut ws = test_ws();
        ws.process_data_store = Some(taskflow_proto::ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                taskflow_proto::DataRepoConfig {
                    repo_id: "core-api".into(),
                    mount_path: "services/core".into(),
                    enabled: true,
                    sync_policy: taskflow_proto::DataRepoSyncPolicy::AutoCommitPush,
                    ..Default::default()
                },
                taskflow_proto::DataRepoConfig {
                    repo_id: "web-ui".into(),
                    mount_path: "apps/web".into(),
                    enabled: true,
                    sync_policy: taskflow_proto::DataRepoSyncPolicy::AutoCommitPush,
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        ws.context_manifest = Some(taskflow_proto::WorkspaceContextManifest {
            feature_context_map: vec![
                taskflow_proto::FeatureContextEntry {
                    feature_key: "low-alpha".into(),
                    weight: 65,
                    repo_ids: vec!["web-ui".into()],
                    spec_files: (0..10).map(|i| format!("a/s{i:02}.md")).collect(),
                    ..Default::default()
                },
                taskflow_proto::FeatureContextEntry {
                    feature_key: "high-zeta".into(),
                    weight: 95,
                    repo_ids: vec!["core-api".into()],
                    spec_files: (0..6).map(|i| format!("z/entry_{i:02}.md")).collect(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        });

        // repo_ids matching resolves custom mount path services/core -> core-api (high-zeta only).
        let core_only = matched_t1_spec_files(
            &ws,
            &["services/core/src/main.rs".into()],
            &[],
            &BTreeMap::new(),
        );
        assert_eq!(
            core_only,
            vec![
                "z/entry_00.md",
                "z/entry_01.md",
                "z/entry_02.md",
                "z/entry_03.md",
                "z/entry_04.md",
                "z/entry_05.md",
            ]
        );

        // When both match (or empty touched_files), Pass 1 picks top 4 of high-zeta then top 4 of low-alpha,
        // then Pass 2 fills remaining 4 slots from high-zeta[4..6] then low-alpha[4..6].
        let both = matched_t1_spec_files(
            &ws,
            &[
                "services/core/src/lib.rs".into(),
                "apps/web/src/index.ts".into(),
            ],
            &[],
            &BTreeMap::new(),
        );
        assert_eq!(both.len(), 12);
        assert_eq!(
            &both[..8],
            &[
                "z/entry_00.md",
                "z/entry_01.md",
                "z/entry_02.md",
                "z/entry_03.md",
                "a/s00.md",
                "a/s01.md",
                "a/s02.md",
                "a/s03.md",
            ]
        );
        assert_eq!(
            &both[8..],
            &["z/entry_04.md", "z/entry_05.md", "a/s04.md", "a/s05.md"]
        );

        // F-01: Subrepo snapshots carry unprefixed relative paths (e.g. src/main.rs).
        // Compute diff metrics from snapshots, then verify repo_id and mount-prefixed matching.
        let mut base_commits = BTreeMap::new();
        base_commits.insert("core-api".into(), "aaa111".into());
        base_commits.insert("web-ui".into(), "bbb222".into());
        let snapshots = vec![
            WritableRepoSnapshot {
                repo_id: "core-api".into(),
                head_sha: Some("aaa112".into()),
                dirty_fingerprint: None,
                diff_stat_summary: Some(
                    " src/main.rs | 12 +++---\n 1 file changed, 6 insertions(+), 6 deletions(-)"
                        .into(),
                ),
                diff_patch_preview: None,
                dirty_paths: vec![],
                dirty_count: 0,
                cargo_manifest_version_bump_only: None,
                per_file_prod_lines: BTreeMap::new(),
            },
            WritableRepoSnapshot {
                repo_id: "web-ui".into(),
                head_sha: Some("bbb222".into()),
                dirty_fingerprint: None,
                diff_stat_summary: None,
                diff_patch_preview: None,
                dirty_paths: vec![],
                dirty_count: 0,
                cargo_manifest_version_bump_only: None,
                per_file_prod_lines: BTreeMap::new(),
            },
        ];
        let policy = GovernanceReviewPolicy::default();
        let metrics = compute_diff_metrics(&snapshots, &base_commits, None, None, &policy, &[]);
        assert!(metrics.touched_files.iter().any(|p| p == "src/main.rs"));

        let snap_matched =
            matched_t1_spec_files(&ws, &metrics.touched_files, &snapshots, &base_commits);
        assert_eq!(
            snap_matched,
            vec![
                "z/entry_00.md",
                "z/entry_01.md",
                "z/entry_02.md",
                "z/entry_03.md",
                "z/entry_04.md",
                "z/entry_05.md",
            ]
        );

        let prompt = build_readonly_review_prompt(
            &ws,
            &policy,
            WorkspaceReviewSourceKind::ConsoleMultiturn,
            "retry review",
            ReviewTriggerTier::Tier2,
            &["multi_repo".into()],
            &base_commits,
            &BTreeMap::new(),
            &snapshots,
            &metrics,
            None,
            false,
            &[],
            &[],
            0,
            &[],
        );
        assert!(prompt.contains("z/entry_00.md"));
        assert!(!prompt.contains("a/s00.md"));

        // Prefix-only feature (no repo_ids) matches via injected <mount_path>/<rf>.
        let mut ws_prefix = ws.clone();
        ws_prefix.context_manifest = Some(taskflow_proto::WorkspaceContextManifest {
            feature_context_map: vec![
                taskflow_proto::FeatureContextEntry {
                    feature_key: "core-prefix-only".into(),
                    weight: 85,
                    path_prefixes: vec!["services/core/src".into()],
                    spec_files: vec!["docs/core_prefix.md".into()],
                    ..Default::default()
                },
                taskflow_proto::FeatureContextEntry {
                    feature_key: "web-prefix-only".into(),
                    weight: 85,
                    path_prefixes: vec!["apps/web/src".into()],
                    spec_files: vec!["docs/web_prefix.md".into()],
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        let prefix_matched = matched_t1_spec_files(
            &ws_prefix,
            &metrics.touched_files,
            &snapshots,
            &base_commits,
        );
        assert_eq!(prefix_matched, vec!["docs/core_prefix.md"]);

        // head_changed without diff_stat_summary hits ONLY core-api (must not trigger empty-signal fallback).
        let head_only_snaps = vec![
            WritableRepoSnapshot {
                repo_id: "core-api".into(),
                head_sha: Some("aaa999".into()),
                dirty_fingerprint: None,
                diff_stat_summary: None,
                diff_patch_preview: None,
                dirty_paths: vec![],
                dirty_count: 0,
                cargo_manifest_version_bump_only: None,
                per_file_prod_lines: BTreeMap::new(),
            },
            snapshots[1].clone(),
        ];
        let head_only_metrics =
            compute_diff_metrics(&head_only_snaps, &base_commits, None, None, &policy, &[]);
        assert!(head_only_metrics.touched_files.is_empty());
        let head_only_matched = matched_t1_spec_files(
            &ws,
            &head_only_metrics.touched_files,
            &head_only_snaps,
            &base_commits,
        );
        assert_eq!(
            head_only_matched,
            vec![
                "z/entry_00.md",
                "z/entry_01.md",
                "z/entry_02.md",
                "z/entry_03.md",
                "z/entry_04.md",
                "z/entry_05.md",
            ]
        );
    }

    #[test]
    fn build_readonly_review_prompt_emits_oversized_turn_soft_hint_only_above_thresholds() {
        let mut ws = test_ws();
        ws.workspace_id = "WS-OVERSIZED".into();
        ws.common_goal = "goal".into();
        let policy = GovernanceReviewPolicy::default();
        let render = |repos: u32, lines: u32| {
            let m = DiffMetrics {
                touched_writable_repos_count: repos,
                total_changed_lines: lines,
                ..Default::default()
            };
            build_readonly_review_prompt(
                &ws,
                &policy,
                WorkspaceReviewSourceKind::ConsoleMultiturn,
                "summary",
                ReviewTriggerTier::Tier1,
                &["code".into()],
                &BTreeMap::new(),
                &BTreeMap::new(),
                &[],
                &m,
                None,
                false,
                &[],
                &[],
                0,
                &[],
            )
        };
        assert!(!render(5, 2000).contains("超大跨仓变更软提示"));
        assert!(render(6, 100).contains("超大跨仓变更软提示"));
        assert!(render(1, 2001).contains("超大跨仓变更软提示"));
    }

    #[test]
    fn vendor_paths_excluded_from_prod_metrics_and_sensitive_hits() {
        let snap = WritableRepoSnapshot {
            repo_id: "magicfile".into(),
            head_sha: Some("bbb".into()),
            dirty_fingerprint: None,
            dirty_count: 0,
            diff_stat_summary: Some(concat!(
                " magicfile/vendor/github.com/muidea/magicCas/pkg/client/authorization_catalog_budget.go | 120 ++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++\n",
                " magicfile/node_modules/pkg/index.js | 30 +++++++++++++++\n",
                " 2 files changed, 150 insertions(+)\n"
            ).into()),
            diff_patch_preview: None,
            dirty_paths: vec![],
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: BTreeMap::from([
                ("magicfile/vendor/github.com/muidea/magicCas/pkg/client/authorization_catalog_budget.go".into(), 120),
                ("magicfile/node_modules/pkg/index.js".into(), 30),
            ]),
        };
        let policy = GovernanceReviewPolicy {
            sensitive_path_globs: vec!["**/authorization*.go".into()],
            ..Default::default()
        };
        let m = compute_diff_metrics(
            &[snap],
            &BTreeMap::from([("magicfile".into(), "aaa".into())]),
            None,
            None,
            &policy,
            &[],
        );
        assert!(
            m.hit_sensitive_paths.is_empty(),
            "vendored file must not hit sensitive_paths: {:?}",
            m.hit_sensitive_paths
        );
        assert_eq!(m.total_source_files, 0);
        assert_eq!(m.total_changed_lines, 0);
        assert_eq!(m.prod_source_files, 0);
        assert_eq!(m.prod_changed_lines, 0);
        assert_eq!(m.touched_crates_count, 0);
        assert!(!m.any_code_changes);
        assert!(m.only_non_code_or_release_bump);
        assert!(!has_non_doc_code_path(
            "magicfile/vendor/github.com/muidea/magicCas/pkg/client/authorization_catalog_budget.go"
        ));

        let ws = test_ws();
        let item = test_item("main");
        let ctx = ReviewCommitContext {
            workspace_id: "WS-UNIT-1",
            trigger_item_id: Some("ITM-1"),
            req_epoch: 1,
            req_context_revision: 1,
            req_runtime_seq: 1,
            req_item_status: Some(TaskItemStatus::SessionIdle),
            req_commit_reason: CommitReason::IdleSuspend,
            req_guard_runs: &[],
            req_structured_outcome: None,
            req_turn_harvest: None,
            req_item_error: None,
            req_turn_changed_files: &[],
            req_pre_commit_commits: None,
        };
        for mode in [AutoReviewMode::Adaptive, AutoReviewMode::OnRisky] {
            let mode_policy = GovernanceReviewPolicy {
                auto_review_mode: mode,
                sensitive_path_globs: vec!["**/authorization*.go".into()],
                ..Default::default()
            };
            assert_eq!(
                evaluate_auto_review_trigger(
                    &ws,
                    true,
                    WorkspaceReviewSourceKind::ConsoleMultiturn,
                    &item,
                    &ctx,
                    &mode_policy,
                    false,
                    0,
                    false,
                    false,
                    &m,
                ),
                TriggerDecision::Skip("docs_or_release_bump_only"),
                "pure vendor change must be skipped in mode {mode:?}"
            );
        }

        // Mixed diff (150 vendored lines + 10 prod lines) counts only the 10 non-vendored lines.
        let mixed_snap = WritableRepoSnapshot {
            repo_id: "magicfile".into(),
            head_sha: Some("ccc".into()),
            dirty_fingerprint: None,
            dirty_count: 0,
            diff_stat_summary: Some(concat!(
                " magicfile/vendor/github.com/muidea/magicCas/pkg/client/authorization_catalog_budget.go | 120 ++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++\n",
                " magicfile/node_modules/pkg/index.js | 30 +++++++++++++++\n",
                " magicfile/pkg/service.go | 10 +++++\n",
                " 3 files changed, 160 insertions(+)\n"
            ).into()),
            diff_patch_preview: None,
            dirty_paths: vec![],
            cargo_manifest_version_bump_only: None,
            per_file_prod_lines: BTreeMap::from([
                ("magicfile/vendor/github.com/muidea/magicCas/pkg/client/authorization_catalog_budget.go".into(), 120),
                ("magicfile/node_modules/pkg/index.js".into(), 30),
                ("magicfile/pkg/service.go".into(), 10),
            ]),
        };
        let mixed = compute_diff_metrics(
            &[mixed_snap],
            &BTreeMap::from([("magicfile".into(), "aaa".into())]),
            None,
            None,
            &policy,
            &[],
        );
        assert_eq!(mixed.total_changed_lines, 10);
        assert_eq!(mixed.prod_changed_lines, 10);
        assert_eq!(mixed.total_source_files, 1);
        assert!(mixed.any_code_changes);
        assert!(!mixed.only_non_code_or_release_bump);
    }

    #[test]
    fn parse_dedups_duplicate_finding_ids_and_decisions_drive_remediation_and_reverify_prompts() {
        let outcome = serde_json::json!({
            "review_report_raw": serde_json::json!({
                "verdict": "NEEDS_FIX",
                "summary": "dup ids",
                "findings": [
                    { "id": "F-01", "severity": "P0", "title": "first", "evidence": "e1", "fix_hint": "h1" },
                    { "id": "f-01", "severity": "P1", "title": "second", "evidence": "e2", "fix_hint": "h2" },
                    { "id": "F-01", "severity": "P2", "title": "third", "evidence": "e3", "fix_hint": "h3" }
                ]
            }).to_string()
        });
        let parsed = parse_taskflow_review_report(Some(&outcome), &[]).unwrap();
        let ids: Vec<&str> = parsed.findings.iter().map(|f| f.id.as_str()).collect();
        assert_eq!(ids, vec!["F-01", "f-01-2", "F-01-3"]);

        // Redaction + dismiss mandatory reason + idem validation.
        let secrets = vec!["my-secret-123".to_string()];
        assert!(
            prepare_redacted_review_finding_decision(
                ReviewFindingDecisionAction::Dismiss,
                "   ",
                None,
                &secrets
            )
            .is_err()
        );
        assert!(
            prepare_redacted_review_finding_decision(
                ReviewFindingDecisionAction::ConfirmFix,
                "ok",
                Some("bad\nkey"),
                &secrets
            )
            .is_err()
        );
        let (clean_op, clean_idem) = prepare_redacted_review_finding_decision(
            ReviewFindingDecisionAction::ConfirmFix,
            "use token my-secret-123",
            Some("  idem-ok  "),
            &secrets,
        )
        .unwrap();
        assert!(!clean_op.contains("my-secret-123"));
        assert_eq!(clean_idem.as_deref(), Some("idem-ok"));

        // P2 explicit ConfirmFix promotes into BLOCKING_ONLY remediation; Dismiss excludes and emits section.
        let mut cycle = WorkspaceReviewCycle {
            cycle_id: "RCY-DEC".into(),
            workspace_id: "WS-UNIT-1".into(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: "T-1".into(),
            source_item_id: "I-1".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::AwaitingHuman,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec![],
            review_base_commits: BTreeMap::new(),
            review_target_commits: BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: None,
            current_remediate_item_id: None,
            remediate_round: 0,
            max_remediate_rounds: 2,
            total_auto_rounds_used: 0,
            max_total_auto_rounds: 4,
            last_verdict: Some(ReviewVerdict::NeedsFix),
            last_p0_count: 1,
            last_p1_count: 1,
            last_p2_count: 1,
            initial_p0_count: 1,
            initial_p1_count: 1,
            initial_p2_count: 1,
            round_metrics: vec![taskflow_proto::ReviewRoundMetric {
                round: 0,
                verdict: Some(ReviewVerdict::NeedsFix),
                p0: 1,
                p1: 1,
                p2: 1,
                duration_ms: Some(10),
                finding_ids: vec!["F-01".into(), "f-01-2".into(), "F-01-3".into()],
            }],
            findings: parsed.findings,
            escalation_reason: Some("choice".into()),
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![
                ReviewFindingDecision {
                    finding_id: "F-01".into(),
                    action: ReviewFindingDecisionAction::Dismiss,
                    opinion: "waive with secret my-secret-123".into(),
                    finding_title: "first".into(),
                    round: 1,
                    decided_at: "2026-12-30T06:00:00Z".into(),
                    revision: 1,
                    idempotency_key: None,
                    superseded: false,
                },
                ReviewFindingDecision {
                    finding_id: "F-01-3".into(),
                    action: ReviewFindingDecisionAction::ConfirmFix,
                    opinion: "promote p2 secret my-secret-123".into(),
                    finding_title: "third".into(),
                    round: 1,
                    decided_at: "2026-12-30T06:01:00Z".into(),
                    revision: 2,
                    idempotency_key: None,
                    superseded: false,
                },
                // Stale round 0 decision must not override round 1.
                ReviewFindingDecision {
                    finding_id: "f-01-2".into(),
                    action: ReviewFindingDecisionAction::Dismiss,
                    opinion: "old round dismiss".into(),
                    finding_title: "second".into(),
                    round: 0,
                    decided_at: "2026-12-30T05:00:00Z".into(),
                    revision: 1,
                    idempotency_key: None,
                    superseded: false,
                },
            ],
            barrier_released: false,
            expected_epoch: 1,
            context_revision: 0,
            created_at: "2026-12-30T05:00:00Z".into(),
            updated_at: "2026-12-30T06:01:00Z".into(),
            finished_at: None,
        };
        let policy = GovernanceReviewPolicy {
            auto_remediate_mode: AutoRemediateMode::BlockingOnly,
            ..Default::default()
        };
        let sel = select_findings_for_remediation(&cycle, &policy, AutoRemediateMode::BlockingOnly);
        let rem_ids: Vec<&str> = sel
            .to_remediate
            .iter()
            .map(|(f, _)| f.id.as_str())
            .collect();
        let dis_ids: Vec<&str> = sel.dismissed.iter().map(|(f, _)| f.id.as_str()).collect();
        assert_eq!(rem_ids, vec!["f-01-2", "F-01-3"]);
        assert_eq!(dis_ids, vec!["F-01"]);

        cycle.remediate_round = 1;
        let rem_prompt = build_review_remediation_prompt(
            &cycle,
            &policy,
            AutoRemediateMode::BlockingOnly,
            None,
            &secrets,
        );
        assert!(rem_prompt.contains("人工确认意见（CONFIRM_FIX · rev 2）"));
        assert!(rem_prompt.contains("## [人工已驳回/豁免条目（勿修改）]"));
        assert!(rem_prompt.contains("### [f-01-2][P1]"));
        assert!(rem_prompt.contains("### [F-01-3][P2]"));
        assert!(!rem_prompt.contains("### [F-01][P0]"));
        assert!(!rem_prompt.contains("my-secret-123"));

        let rev_prompt = build_readonly_review_prompt(
            &test_ws(),
            &policy,
            WorkspaceReviewSourceKind::ConsoleMultiturn,
            "summary",
            ReviewTriggerTier::Tier2,
            &[],
            &BTreeMap::new(),
            &BTreeMap::new(),
            &[],
            &DiffMetrics::default(),
            Some(&cycle.findings),
            false,
            &[],
            &cycle.finding_decisions,
            current_review_decision_round(&cycle),
            &secrets,
        );
        assert!(rev_prompt.contains("## [人工逐项裁决记录]"));
        assert!(rev_prompt.contains("[F-01] first — **DISMISS**"));
        assert!(rev_prompt.contains("[F-01-3] — **CONFIRM_FIX**"));
        assert!(!rev_prompt.contains("my-secret-123"));

        // [F-03] Authoritative latest decision resolution:
        // 1) R1 DISMISS overturned by R2 CONFIRM_FIX emits ONLY CONFIRM_FIX (no contradiction).
        // 2) R1 DISMISS ("old reason") updated by R2 DISMISS ("new reason") emits ONLY "new reason".
        // 3) current_round=2 ignores stale R1 CONFIRM_FIX while preserving R1 DISMISS on untouched finding.
        let mut f03_buf = String::new();
        let f03_decisions = vec![
            ReviewFindingDecision {
                finding_id: "F-FLIP".into(),
                action: ReviewFindingDecisionAction::Dismiss,
                opinion: "r1 waived".into(),
                finding_title: "flip bug".into(),
                round: 1,
                decided_at: "2026-12-30T05:00:00Z".into(),
                revision: 1,
                idempotency_key: None,
                superseded: true,
            },
            ReviewFindingDecision {
                finding_id: "F-FLIP".into(),
                action: ReviewFindingDecisionAction::ConfirmFix,
                opinion: "r2 must fix".into(),
                finding_title: "flip bug".into(),
                round: 2,
                decided_at: "2026-12-30T06:00:00Z".into(),
                revision: 1,
                idempotency_key: None,
                superseded: false,
            },
            ReviewFindingDecision {
                finding_id: "F-UPD".into(),
                action: ReviewFindingDecisionAction::Dismiss,
                opinion: "old dismiss reason".into(),
                finding_title: "upd bug".into(),
                round: 1,
                decided_at: "2026-12-30T05:00:00Z".into(),
                revision: 1,
                idempotency_key: None,
                superseded: true,
            },
            ReviewFindingDecision {
                finding_id: "F-UPD".into(),
                action: ReviewFindingDecisionAction::Dismiss,
                opinion: "latest dismiss reason".into(),
                finding_title: "upd bug".into(),
                round: 2,
                decided_at: "2026-12-30T06:00:00Z".into(),
                revision: 1,
                idempotency_key: None,
                superseded: false,
            },
            ReviewFindingDecision {
                finding_id: "F-OLD-FIX".into(),
                action: ReviewFindingDecisionAction::ConfirmFix,
                opinion: "stale confirm from r1".into(),
                finding_title: "old fix".into(),
                round: 1,
                decided_at: "2026-12-30T05:00:00Z".into(),
                revision: 1,
                idempotency_key: None,
                superseded: false,
            },
            ReviewFindingDecision {
                finding_id: "F-KEEP-DIS".into(),
                action: ReviewFindingDecisionAction::Dismiss,
                opinion: "still waived".into(),
                finding_title: "keep dis".into(),
                round: 1,
                decided_at: "2026-12-30T05:00:00Z".into(),
                revision: 1,
                idempotency_key: None,
                superseded: false,
            },
        ];
        append_finding_decisions_section(&mut f03_buf, &f03_decisions, 2, &[]);
        assert!(f03_buf.contains("[F-FLIP] — **CONFIRM_FIX** (round 2, rev 1): r2 must fix"));
        assert!(!f03_buf.contains("r1 waived"));
        assert!(
            f03_buf
                .contains("[F-UPD] upd bug — **DISMISS** (round 2, rev 1): latest dismiss reason")
        );
        assert!(!f03_buf.contains("old dismiss reason"));
        assert!(!f03_buf.contains("F-OLD-FIX"));
        assert!(
            f03_buf.contains("[F-KEEP-DIS] keep dis — **DISMISS** (round 1, rev 1): still waived")
        );
    }

    #[test]
    fn is_fresh_node_quiesce_for_cycle_validates_reason_epoch_and_timestamp() {
        use taskflow_storage::LatestWorkspaceStateCommit;

        let mk = |commit_reason: CommitReason, epoch: i64, committed_at: &str| {
            LatestWorkspaceStateCommit {
                commit_reason,
                epoch,
                committed_at: committed_at.to_string(),
            }
        };

        assert!(!is_fresh_node_quiesce_for_cycle(
            None,
            2,
            "2027-01-02T08:00:05Z"
        ));
        assert!(!is_fresh_node_quiesce_for_cycle(
            Some(&mk(CommitReason::ManualEdit, 2, "2027-01-02T08:00:06Z")),
            2,
            "2027-01-02T08:00:05Z"
        ));
        assert!(!is_fresh_node_quiesce_for_cycle(
            Some(&mk(CommitReason::NodeQuiesce, 1, "2027-01-02T08:00:06Z")),
            2,
            "2027-01-02T08:00:05Z"
        ));
        assert!(!is_fresh_node_quiesce_for_cycle(
            Some(&mk(CommitReason::NodeQuiesce, 2, "2027-01-02T08:00:00Z")),
            2,
            "2027-01-02T08:00:05Z"
        ));
        assert!(!is_fresh_node_quiesce_for_cycle(
            Some(&mk(CommitReason::NodeQuiesce, 2, "not-a-timestamp")),
            2,
            "2027-01-02T08:00:05Z"
        ));
        assert!(is_fresh_node_quiesce_for_cycle(
            Some(&mk(CommitReason::NodeQuiesce, 2, "2027-01-02T08:00:05Z")),
            2,
            "2027-01-02T08:00:05Z"
        ));
        // Whole-second committed_at from now_utc_str() vs sub-second cycle.updated_at in same second.
        assert!(is_fresh_node_quiesce_for_cycle(
            Some(&mk(CommitReason::NodeQuiesce, 2, "2027-01-02T08:00:05Z")),
            2,
            "2027-01-02T08:00:05.850Z"
        ));
        // When both carry sub-second precision, compare exact instants.
        assert!(!is_fresh_node_quiesce_for_cycle(
            Some(&mk(
                CommitReason::NodeQuiesce,
                2,
                "2027-01-02T08:00:05.100Z"
            )),
            2,
            "2027-01-02T08:00:05.500Z"
        ));
    }

    #[test]
    fn is_remediation_item_completed_for_cycle_handles_single_turn_and_multiturn_session_idle() {
        let cycle = WorkspaceReviewCycle {
            cycle_id: "RCY-1".into(),
            workspace_id: "WS-UNIT-1".into(),
            source_kind: WorkspaceReviewSourceKind::ConsoleMultiturn,
            source_task_id: "TSK-1".into(),
            source_item_id: "ITM-1".into(),
            source_session_key: "main".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::Remediating,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec!["unit".into()],
            review_base_commits: BTreeMap::new(),
            review_target_commits: BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: Some("review-1".into()),
            current_remediate_item_id: Some("ITM-1".into()),
            remediate_round: 1,
            max_remediate_rounds: 2,
            total_auto_rounds_used: 1,
            max_total_auto_rounds: 3,
            last_verdict: Some(ReviewVerdict::NeedsFix),
            last_p0_count: 0,
            last_p1_count: 1,
            last_p2_count: 0,
            initial_p0_count: 0,
            initial_p1_count: 1,
            initial_p2_count: 0,
            round_metrics: vec![],
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: 1,
            context_revision: 1,
            created_at: "2027-01-02T08:00:00Z".into(),
            updated_at: "2027-01-02T08:00:00Z".into(),
            finished_at: None,
        };
        let matching_outcome = Some(serde_json::json!({
            "review_auto_fix": { "cycle_id": "RCY-1", "round": 1, "max_rounds": 2 }
        }));
        let wrong_round_outcome = Some(serde_json::json!({
            "review_auto_fix": { "cycle_id": "RCY-1", "round": 0, "max_rounds": 2 }
        }));

        let mut single_turn = test_item("rem-1");
        single_turn.driver_config = Some(serde_json::json!({
            "agent_profile": "default",
            "session_key": "rem-1",
            "session_mode": "SINGLE_TURN"
        }));
        assert!(!single_turn.is_multiturn_acp());
        single_turn.structured_outcome = matching_outcome.clone();
        single_turn.status = TaskItemStatus::Completed;
        assert!(is_remediation_item_completed_for_cycle(
            &single_turn,
            &cycle
        ));
        single_turn.status = TaskItemStatus::SessionIdle;
        assert!(!is_remediation_item_completed_for_cycle(
            &single_turn,
            &cycle
        ));

        let mut multiturn = test_item("main");
        assert!(multiturn.is_multiturn_acp());
        multiturn.structured_outcome = matching_outcome.clone();
        multiturn.status = TaskItemStatus::SessionIdle;
        assert!(is_remediation_item_completed_for_cycle(&multiturn, &cycle));
        multiturn.structured_outcome = wrong_round_outcome;
        assert!(!is_remediation_item_completed_for_cycle(&multiturn, &cycle));
        multiturn.structured_outcome = matching_outcome;
        multiturn.status = TaskItemStatus::Running;
        assert!(!is_remediation_item_completed_for_cycle(&multiturn, &cycle));
    }

    #[tokio::test]
    async fn recover_and_escalate_yield_while_pause_quiescing_is_in_flight() {
        use modorch::{prelude::*, *};
        use std::sync::{Arc, OnceLock};
        use taskflow_proto::{MigrateWorkspaceRequest, MigrationMode};
        use taskflow_storage::TaskFlowRepo;

        struct RepoInit(Arc<TaskFlowRepo>);
        struct RepoInitFactory(Arc<TaskFlowRepo>);
        impl InitiatorFactory for RepoInitFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                ComponentDescriptor::new(ComponentRef::initiator("rev-pq-init"))
            }
            fn create(&self, _cfg: &ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
                Ok(Box::new(RepoInit(self.0.clone())))
            }
        }
        #[async_trait]
        impl Lifecycle for RepoInit {}
        #[async_trait]
        impl Initiator for RepoInit {
            fn descriptor(&self) -> ComponentDescriptor {
                RepoInitFactory(self.0.clone()).descriptor()
            }
            fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
                publisher.publish("repo", self.0.clone())
            }
        }

        type RepoSlot = Arc<OnceLock<ServiceHandle<TaskFlowRepo>>>;
        struct RepoCap(RepoSlot);
        struct RepoCapFactory(RepoSlot);
        impl ModuleFactory for RepoCapFactory {
            fn descriptor(&self) -> ComponentDescriptor {
                let mut d = ComponentDescriptor::new(ComponentRef::module("rev-pq-cap"));
                d.requires = vec![ComponentRef::initiator("rev-pq-init")];
                d
            }
            fn create(&self, _cfg: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
                Ok(Box::new(RepoCap(self.0.clone())))
            }
        }
        #[async_trait]
        impl Lifecycle for RepoCap {
            async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
                let r = ctx
                    .services
                    .get::<TaskFlowRepo>(&ComponentRef::initiator("rev-pq-init"), "repo")?;
                let _ = self.0.set(r);
                Ok(())
            }
        }
        #[async_trait]
        impl Module for RepoCap {
            fn descriptor(&self) -> ComponentDescriptor {
                RepoCapFactory(self.0.clone()).descriptor()
            }
        }

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let slot: RepoSlot = Arc::new(OnceLock::new());
        let mut builder = ApplicationBuilder::new("rev-pq-yield-test");
        builder
            .register_initiator(RepoInitFactory(Arc::new(repo.clone())))
            .unwrap()
            .register_module(RepoCapFactory(slot.clone()))
            .unwrap();
        let mut sel = ComponentSelection::new();
        sel.configure(
            ComponentRef::initiator("rev-pq-init"),
            serde_json::json!({}),
        );
        sel.configure(ComponentRef::module("rev-pq-cap"), serde_json::json!({}));
        let app = builder
            .selection(sel)
            .resolve_dependencies(DependencyResolution::RequireSelected)
            .build()
            .unwrap()
            .start()
            .await
            .unwrap();
        let repo_handle = slot.get().unwrap().clone();
        let dispatch_locks = WorkspaceDispatchLocks::default();
        let transport = AgentTransport::disconnected(String::new());

        repo.upsert_node(taskflow_proto::CreateNodeRequest {
            node_id: Some("node-pq-1".into()),
            name: "PQ Yield Node".into(),
            endpoint: "tunnel://node-pq-1".into(),
            zone: "AZ-1".into(),
            capability_tags: vec![],
            max_slots: 4,
            disk_total_mb: 50000,
            disk_used_mb: 1000,
            host_info: Some(taskflow_proto::HostInfo {
                os_family: "linux".into(),
                arch: "x86_64".into(),
                agent_version: "0.2.0-rc.139".into(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();

        let (ws, _) = repo
            .create_workspace(
                taskflow_proto::CreateWorkspaceRequest {
                    workspace_id: None,
                    name: "pq-yield-ws".into(),
                    owner_group: "qa".into(),
                    common_goal: "yield while pause quiescing".into(),
                    retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "main".into(),
                    },
                    default_input_timeout: Default::default(),
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 128,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: Some("node-pq-1".into()),
                    work_dir: None,
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_profile: None,
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap();
        let ord = repo
            .create_migration_order(
                &ws.workspace_id,
                &MigrateWorkspaceRequest {
                    target_node_id: Some("node-pq-1".into()),
                    mode: MigrationMode::ColdTakeover,
                    operator: "test".into(),
                    reason: "bind node-pq-1".into(),
                    force_takeover: false,
                },
            )
            .await
            .unwrap();
        let (ws_bound, _) = repo
            .atomic_handover_epoch(
                &ws.workspace_id,
                &ord.order_id,
                Some("node-pq-1"),
                WorkspaceStatus::Idle,
            )
            .await
            .unwrap();
        let ws_paused = repo
            .set_workspace_status(&ws.workspace_id, WorkspaceStatus::Paused, None)
            .await
            .unwrap();
        assert_eq!(ws_paused.assigned_node_id.as_deref(), Some("node-pq-1"));
        let now_rfc = Utc::now().to_rfc3339();
        let cycle = WorkspaceReviewCycle {
            cycle_id: "RCY-PQ-YIELD".into(),
            workspace_id: ws.workspace_id.clone(),
            source_kind: WorkspaceReviewSourceKind::WorkTask,
            source_task_id: "TSK-PQ".into(),
            source_item_id: "ITM-PQ".into(),
            source_session_key: "sub-pq".into(),
            source_draft_id: None,
            status: WorkspaceReviewCycleStatus::Remediating,
            trigger_tier: ReviewTriggerTier::Tier2,
            trigger_reasons: vec!["pq yield test".into()],
            review_base_commits: BTreeMap::new(),
            review_target_commits: BTreeMap::new(),
            dirty_fingerprint_before: None,
            current_review_item_id: None,
            current_review_session_key: Some("review-pq".into()),
            current_remediate_item_id: None,
            remediate_round: 1,
            max_remediate_rounds: 2,
            total_auto_rounds_used: 1,
            max_total_auto_rounds: 3,
            last_verdict: Some(ReviewVerdict::NeedsFix),
            last_p0_count: 0,
            last_p1_count: 1,
            last_p2_count: 0,
            initial_p0_count: 0,
            initial_p1_count: 1,
            initial_p2_count: 0,
            round_metrics: vec![],
            findings: vec![],
            escalation_reason: None,
            last_summary: None,
            supplemental_notes: vec![],
            finding_decisions: vec![],
            barrier_released: false,
            expected_epoch: ws_bound.current_epoch,
            context_revision: ws_bound.context_revision,
            created_at: now_rfc.clone(),
            updated_at: now_rfc,
            finished_at: None,
        };
        repo.create_review_cycle_if_clear(&cycle).await.unwrap();

        let pq_guard = repo_handle
            .acquire()
            .unwrap()
            .enter_workspace_pause_quiescing("node-pq-1", &ws.workspace_id);
        recover_stalled_review_cycles(&repo_handle, None, &dispatch_locks, &transport, None, None)
            .await;
        assert_eq!(
            repo.get_review_cycle(&ws.workspace_id, "RCY-PQ-YIELD")
                .await
                .unwrap()
                .status,
            WorkspaceReviewCycleStatus::Remediating
        );
        assert!(
            !escalate_stalled_review_cycle_with_options(
                &repo_handle,
                &dispatch_locks,
                &transport,
                &ws_paused,
                &cycle,
                "should yield while quiescing",
                None,
                None,
                None,
                None,
            )
            .await
        );

        drop(pq_guard);
        recover_stalled_review_cycles(&repo_handle, None, &dispatch_locks, &transport, None, None)
            .await;
        assert_eq!(
            repo.get_review_cycle(&ws.workspace_id, "RCY-PQ-YIELD")
                .await
                .unwrap()
                .status,
            WorkspaceReviewCycleStatus::AwaitingHuman
        );

        let _ = app.shutdown_checked(ShutdownOptions::default()).await;
    }
}
