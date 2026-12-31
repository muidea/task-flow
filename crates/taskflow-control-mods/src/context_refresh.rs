use chrono::{SecondsFormat, Utc};
use modorch::ServiceHandle;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use taskflow_proto::{
    AgentContextRefreshAuditStartRequest, AgentContextRefreshAuditStartResponse,
    AgentContextRefreshAuditStatusResponse, AgentVerifyPathItem, AgentVerifyPathKind,
    AgentVerifyPathsRequest, AgentVerifyPathsResponse, ApplyWorkspaceGovernanceActionRequest,
    ApplyWorkspaceGovernanceActionResponse, AutoRemediateMode, AutoReviewMode,
    ContextAutoRefreshPolicy, ContextRefreshApplyRequest, ContextRefreshApplyResponse,
    ContextRefreshAuditJob, ContextRefreshAuditStatus, ContextRefreshFileSignal,
    ContextRefreshPreviewRequest, ContextRefreshPreviewResponse, ContextRefreshStaleDocHint,
    DataRepoSyncPolicy, EffectiveGovernancePolicy, FeatureContextEntry, GitRepoSource,
    GovernanceAuditSuggestion, GovernanceDiagnosticItem, GuardCwdScope, GuardEnforcementMode,
    GuardRunEvidence, GuardRunStatus, HostedWorkspaceSnapshot, NodeAdminStatus, NodeHealthStatus,
    PatchWorkspaceRequest, PendingFeatureProposal, StartContextRefreshAuditRequest, TaskFlowError,
    TaskFlowResult, TaskItem, TaskItemStatus, TurnChangeKind, TurnHarvestRecord, Workspace,
    WorkspaceContextFile, WorkspaceContextManifest, WorkspaceFileContentResponse,
    WorkspaceFileTreeResponse, WorkspaceStatus, decode_bounded_utf8_preview,
};
use taskflow_storage::TaskFlowRepo;
use uuid::Uuid;

use crate::agent_transport::AgentTransport;
use crate::builtin_git::{BuiltinGitService, WorkspaceFileOp};
use crate::control_http::{
    AgentFetchOutcome, AppHttpError, HttpState, commit_context_refresh_files_and_patch_metadata,
    fetch_agent_json_with_fallback, resolve_workspace_file_target,
};

const MAX_TIER0_FILES: usize = 8;
const MAX_TIER2_FILES: usize = 6;
const MAX_SYNTH_FEATURES_BASE: usize = 16;
const MAX_SYNTH_FEATURE_SPECS: usize = 12;
const MAX_SYNTH_FEATURE_KEYWORDS: usize = 16;
const MAX_SYNTH_FEATURE_PREFIXES: usize = 8;
const MAX_FEATURE_ITEMS: usize = 16;
const MAX_FEATURE_KEYS: usize = 64;
const MAX_PENDING_PROPOSALS: usize = 6;
const T2_DOC_SIZE_WARN_BYTES: u64 = 200 * 1024;
const ANCHOR_BASE_BUDGET: usize = taskflow_proto::GOVERNANCE_DEFAULT_ANCHOR_BUDGET;
const ANCHOR_GOV_BUDGET: usize = taskflow_proto::GOVERNANCE_EXPANDED_ANCHOR_BUDGET;
const MAX_STALE_DOC_SCAN_DOCS: usize = 8;
const MAX_STALE_DOC_BYTES: usize = 64 * 1024;
const MAX_AUDIT_JSON_BYTES: usize = 64 * 1024;
const MAX_AUDIT_PROMPT_BYTES: usize = 32 * 1024;
const DEFAULT_AUDIT_TIMEOUT_SECS: u64 = 300;
const MAX_AUDIT_TIMEOUT_SECS: u64 = 600;
const MAX_VERIFY_PATHS_BATCH: usize = 256;
const MAX_VERIFY_PATHS_TOTAL: usize = 1536;

// ---------------------------------------------------------------------------
// Shared path, tier & archive helpers (also used by workspace_cleanup.rs)
// ---------------------------------------------------------------------------

pub(crate) fn is_ignored_scan_path(path: &str) -> bool {
    let lower = path.trim().replace('\\', "/").to_ascii_lowercase();
    lower.is_empty()
        || lower == ".git"
        || lower.starts_with(".git/")
        || lower == ".taskflow"
        || lower.starts_with(".taskflow/")
        || lower == "tmp"
        || lower.starts_with("tmp/")
        || lower == ".gitignore"
        || lower.starts_with("runtime/shared/")
        || lower.starts_with("tmp/runtime/shared/")
}

pub(crate) fn is_locked_or_dir_locked(path: &str, locked_set: &HashSet<String>) -> bool {
    let clean = path
        .trim()
        .replace('\\', "/")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    locked_set.contains(&clean)
        || locked_set
            .iter()
            .any(|l| !l.is_empty() && clean.starts_with(&format!("{l}/")))
}

pub(crate) fn normalize_scan_rel_path(path: &str) -> String {
    let mut clean = path.trim().replace('\\', "/");
    while let Some(rest) = clean.strip_prefix("./") {
        clean = rest.to_string();
    }
    clean
}

pub(crate) fn normalize_manifest_rel_key(path: &str) -> String {
    normalize_scan_rel_path(path)
        .trim_end_matches('/')
        .to_ascii_lowercase()
}

pub(crate) fn track_manifest_entry(
    path: &str,
    tracked_paths: &mut HashSet<String>,
    tracked_dir_prefixes: &mut Vec<String>,
) {
    let norm = normalize_manifest_rel_key(path);
    if norm.is_empty() {
        return;
    }
    tracked_paths.insert(norm.clone());
    let prefix = format!("{norm}/");
    if !tracked_dir_prefixes
        .iter()
        .any(|existing| existing == &prefix)
    {
        tracked_dir_prefixes.push(prefix);
    }
}

pub(crate) fn is_path_tracked(
    path: &str,
    tracked_paths: &HashSet<String>,
    tracked_dir_prefixes: &[String],
) -> bool {
    let norm = normalize_manifest_rel_key(path);
    if norm.is_empty() {
        return true;
    }
    tracked_paths.contains(&norm) || tracked_dir_prefixes.iter().any(|p| norm.starts_with(p))
}

pub(crate) fn is_valid_safe_manifest_path(raw: &str) -> bool {
    if raw != raw.trim() || raw.chars().count() > 256 || raw.chars().any(|c| c.is_control()) {
        return false;
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    let clean = trimmed.replace('\\', "/");
    if clean.ends_with('/') {
        return false;
    }
    !clean.starts_with('/')
        && clean.chars().nth(1) != Some(':')
        && !clean.split('/').any(|s| {
            s.is_empty()
                || s != s.trim()
                || matches!(
                    s.to_ascii_lowercase().as_str(),
                    "." | ".." | ".git" | ".taskflow"
                )
        })
}

pub(crate) fn is_protected_script_or_config(path: &str) -> bool {
    let low = normalize_scan_rel_path(path).to_ascii_lowercase();
    [
        ".sh", ".py", ".ps1", ".js", ".mjs", ".ts", ".tsx", ".toml", ".json", ".yaml", ".yml",
        ".lock", ".sql", ".rs", ".go",
    ]
    .iter()
    .any(|ext| low.ends_with(ext))
}

pub(crate) fn is_archive_move_eligible_path(path: &str) -> bool {
    let norm = normalize_scan_rel_path(path);
    let low = norm.to_ascii_lowercase();
    if is_protected_script_or_config(&norm) || low.starts_with("artifacts/archive/") {
        return false;
    }
    let in_artifacts_root = low
        .strip_prefix("artifacts/")
        .is_some_and(|rest| !rest.is_empty() && !rest.contains('/'));
    let in_docs_root = low
        .strip_prefix("docs/")
        .is_some_and(|rest| !rest.is_empty() && !rest.contains('/'));
    (in_artifacts_root || in_docs_root)
        && (low.ends_with(".html")
            || low.ends_with(".htm")
            || low.ends_with(".md")
            || low.ends_with(".markdown"))
}

pub(crate) fn is_valid_archive_move_target(from_path: &str, to_path: &str) -> bool {
    let from_norm = normalize_scan_rel_path(from_path);
    let to_norm = normalize_scan_rel_path(to_path);
    let Some(base_name) = from_norm.rsplit('/').next().filter(|s| !s.is_empty()) else {
        return false;
    };
    is_valid_safe_manifest_path(&to_norm) && to_norm == format!("artifacts/archive/{base_name}")
}

pub(crate) fn is_t3_archive_candidate(
    path: &str,
    completed_draft_ids: &HashSet<String>,
) -> Option<String> {
    let lower = path.to_ascii_lowercase();
    let file_name = lower.rsplit('/').next().unwrap_or(&lower);
    if let Some(rest) = lower.strip_prefix("drafts/") {
        let dir_id = rest.split('/').next().unwrap_or("");
        if let Some(drf) = dir_id.strip_prefix("drf-").filter(|s| !s.is_empty()) {
            let upper = format!("DRF-{}", drf.to_ascii_uppercase());
            if completed_draft_ids.contains(&upper) {
                return Some("关联草案已人工验收结单，建议归档至 T3（零自动注入）".into());
            }
        }
    }
    if lower.starts_with("docs/releases/")
        || lower.contains("/docs/releases/")
        || file_name.starts_with("release-note-")
        || file_name.starts_with("release_note_")
    {
        return Some("历史版本发布说明，建议归档至 T3".into());
    }
    if (lower.starts_with("artifacts/report_")
        || file_name.starts_with("report_")
        || file_name.ends_with("_evaluation.md")
        || file_name.ends_with("_complete_report.md")
        || file_name.ends_with("_improvement_summary.md")
        || file_name.ends_with("_audit_report.md"))
        && lower.ends_with(".md")
    {
        return Some("历史排查/评审/总结/评估报告，建议归档至 T3".into());
    }
    if lower.ends_with(".html") || lower.ends_with(".htm") {
        return Some("静态交互原型文件，建议归档至 T3".into());
    }
    None
}

fn is_t0_charter_candidate(path: &str) -> bool {
    let lower = normalize_scan_rel_path(path).to_ascii_lowercase();
    let file_name = lower.rsplit('/').next().unwrap_or(&lower);
    if !(lower.ends_with(".md") || lower.ends_with(".markdown"))
        || lower.starts_with("drafts/")
        || lower.starts_with("docs/releases/")
        || lower.contains("/docs/releases/")
        || lower.starts_with("artifacts/archive/")
    {
        return false;
    }
    file_name == "agents.md"
        || file_name == "claude.md"
        || file_name.contains("invariant")
        || file_name.contains("charter")
        || file_name.contains("constitution")
        || file_name.contains("product_spec")
}

fn is_t2_index_candidate(path: &str) -> bool {
    let lower = normalize_scan_rel_path(path).to_ascii_lowercase();
    let file_name = lower.rsplit('/').next().unwrap_or(&lower);
    if !(lower.ends_with(".md") || lower.ends_with(".markdown"))
        || lower.starts_with("drafts/")
        || lower.starts_with("docs/releases/")
        || lower.contains("/docs/releases/")
        || lower.starts_with("artifacts/archive/")
    {
        return false;
    }
    // Prefer root-level or artifacts/ top-level indexes; skip deep sub-dir READMEs.
    let segs = lower.split('/').count();
    if segs > 2 {
        return false;
    }
    file_name == "readme.md"
        || file_name.contains("checklist")
        || file_name.contains("delivery_status")
        || file_name.contains("roadmap")
        || file_name == "status.md"
}

fn is_legacy_v1_design_doc(path: &str) -> bool {
    let lower = normalize_scan_rel_path(path).to_ascii_lowercase();
    let file_name = lower.rsplit('/').next().unwrap_or(&lower);
    (lower.ends_with(".md") || lower.ends_with(".markdown"))
        && (file_name.starts_with("design_v1.")
            || file_name.starts_with("design_v1_")
            || file_name.starts_with("design-v1.")
            || file_name.starts_with("design-v1-"))
}

fn is_active_design_doc_path(path: &str) -> bool {
    let norm = normalize_scan_rel_path(path);
    let low = norm.to_ascii_lowercase();
    if !(low.ends_with(".md") || low.ends_with(".markdown")) || is_legacy_v1_design_doc(&norm) {
        return false;
    }
    let Some(fname) = low
        .strip_prefix("artifacts/")
        .or_else(|| low.strip_prefix("docs/"))
    else {
        return false;
    };
    !fname.contains('/') && (fname.starts_with("design_") || fname.starts_with("design-"))
}

fn is_markdown_or_doc_path(path: &str) -> bool {
    let low = path.to_ascii_lowercase();
    low.ends_with(".md")
        || low.ends_with(".markdown")
        || low.ends_with(".html")
        || low.ends_with(".htm")
}

fn is_active_inventory_doc_path(path: &str) -> bool {
    let norm = normalize_scan_rel_path(path);
    let low = norm.to_ascii_lowercase();
    if !(low.ends_with(".md") || low.ends_with(".markdown")) {
        return false;
    }
    !(low.starts_with("drafts/")
        || low.starts_with("subsessions/")
        || low.starts_with("artifacts/archive/")
        || low.starts_with("docs/releases/")
        || low.contains("/docs/releases/")
        || low.starts_with("docs/prototypes/")
        || low.contains("/docs/prototypes/"))
}

// ---------------------------------------------------------------------------
// Explicit vault secret redaction (exact literal matching only; no heuristic guessing)
// ---------------------------------------------------------------------------

pub(crate) fn redact_explicit_secrets_exact(text: &str, extra_secrets: &[String]) -> String {
    if text.is_empty() || extra_secrets.is_empty() {
        return text.to_string();
    }
    let mut ordered: Vec<String> = Vec::new();
    for secret in extra_secrets {
        let trim_s = secret.trim();
        if trim_s.chars().count() < 4 {
            continue;
        }
        ordered.push(trim_s.to_string());
        if trim_s.contains('\n') || trim_s.contains('\r') {
            let lf = trim_s.replace("\r\n", "\n").replace('\r', "\n");
            if lf.chars().count() >= 4 {
                ordered.push(lf.clone());
            }
            let crlf = lf.replace('\n', "\r\n");
            if crlf.chars().count() >= 4 {
                ordered.push(crlf);
            }
        }
    }
    ordered.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    ordered.dedup();
    if ordered.is_empty() || !ordered.iter().any(|sec| text.contains(sec.as_str())) {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut i = 0usize;
    while i < text.len() {
        let rest = &text[i..];
        if let Some(matched) = ordered.iter().find(|sec| rest.starts_with(sec.as_str())) {
            out.push_str("[REDACTED]");
            i += matched.len();
        } else {
            let ch = rest.chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

pub(crate) fn sanitize_excerpt_inline_secrets(text: &str, extra_secrets: &[String]) -> String {
    redact_explicit_secrets_exact(text, extra_secrets)
}

/// Preserves exact newlines, CRLF endings, indentation, URLs, identifiers, and prose verbatim
/// while redacting only explicit managed secrets passed via `extra_secrets`.
pub(crate) fn sanitize_document_inline_secrets_preserve_layout(
    text: &str,
    extra_secrets: &[String],
) -> String {
    redact_explicit_secrets_exact(text, extra_secrets)
}

fn is_safe_manifest_test_command(cmd: &str) -> bool {
    let trimmed = cmd.trim();
    if trimmed.is_empty()
        || trimmed.chars().count() > 200
        || trimmed.chars().any(|c| c.is_control())
    {
        return false;
    }
    let subcmds = taskflow_proto::split_shell_subcommands(trimmed);
    if subcmds.len() != 1 {
        return false;
    }
    let sub = &subcmds[0];
    !(sub.contains('|')
        || sub.contains("$(")
        || sub.contains('`')
        || sub.contains('>')
        || sub.contains('<')
        || sub.contains("rm -rf"))
}

// ---------------------------------------------------------------------------
// Turn classification & item/slug helpers
// ---------------------------------------------------------------------------

fn is_placeholder_harvest_doc(doc: &str) -> bool {
    let t = doc.trim().to_ascii_lowercase();
    t.is_empty() || matches!(t.as_str(), "-" | "none" | "n/a" | "null" | "无")
}

fn is_substantive_commit_hint(raw: &str) -> bool {
    let clean = raw.trim();
    if clean.is_empty() {
        return false;
    }
    let low = clean.to_ascii_lowercase();
    !matches!(
        low.as_str(),
        "-" | "none" | "n/a" | "na" | "null" | "无" | "暂无" | "无改动" | "未修改"
    ) && !low.contains("unchanged")
        && !low.contains("read-only")
        && !low.contains("readonly")
        && !low.contains("no change")
}

fn derive_dir_prefix_candidate(rel_path: &str) -> Option<String> {
    let clean = normalize_scan_rel_path(rel_path);
    let segs: Vec<&str> = clean.split('/').filter(|s| !s.is_empty()).collect();
    if segs.len() < 2 {
        return None;
    }
    if matches!(
        segs[0].to_ascii_lowercase().as_str(),
        "artifacts" | "docs" | "drafts" | "subsessions"
    ) {
        return None;
    }
    let take = if segs.len() >= 3 && matches!(segs[0], "crates" | "bins" | "services" | "packages")
    {
        2
    } else {
        1
    };
    Some(segs[..take].join("/"))
}

fn extract_item_turn_changed_files(it: &TaskItem) -> Vec<String> {
    it.structured_outcome
        .as_ref()
        .and_then(|v| v.get("turn_changed_files"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(normalize_scan_rel_path)
        .filter(|p| !p.is_empty())
        .collect()
}

pub(crate) fn classify_turn_change_kind(
    harvest: Option<&TurnHarvestRecord>,
    changed_files: &[String],
    text_hint: &str,
) -> TurnChangeKind {
    if let Some(kind) = harvest.and_then(|h| h.change_kind) {
        return kind;
    }
    let has_docs = harvest.is_some_and(|h| {
        h.deliverables
            .workspace_docs
            .iter()
            .any(|d| !is_placeholder_harvest_doc(d))
    });
    let has_commit = harvest.is_some_and(|h| {
        h.deliverables
            .data_repo_commit
            .as_deref()
            .is_some_and(is_substantive_commit_hint)
            || h.deliverables
                .data_repo_commits
                .values()
                .any(|v| is_substantive_commit_hint(v))
    });
    let has_tag = harvest.is_some_and(|h| {
        h.deliverables
            .release_tag
            .as_deref()
            .is_some_and(|t| !is_placeholder_harvest_doc(t))
    });
    if changed_files.is_empty() && !has_docs && !has_commit && !has_tag {
        return TurnChangeKind::ResearchQa;
    }
    let has_design_doc = changed_files
        .iter()
        .chain(
            harvest
                .map(|h| &h.deliverables.workspace_docs)
                .into_iter()
                .flatten(),
        )
        .any(|p| {
            let low = normalize_scan_rel_path(p).to_ascii_lowercase();
            (low.starts_with("artifacts/design_") || low.starts_with("docs/design_"))
                && (low.ends_with(".md") || low.ends_with(".markdown"))
        });
    let has_report_doc = changed_files
        .iter()
        .chain(
            harvest
                .map(|h| &h.deliverables.workspace_docs)
                .into_iter()
                .flatten(),
        )
        .any(|p| {
            let low = normalize_scan_rel_path(p).to_ascii_lowercase();
            low.starts_with("artifacts/report_") || low.starts_with("docs/report_")
        });
    let hint_low = text_hint.to_ascii_lowercase();
    let bugfix_cue = [
        "bugfix",
        "hotfix",
        "fix",
        "race",
        "regression",
        "修复",
        "故障",
        "阻塞",
        "排查",
        "竞态",
    ]
    .iter()
    .any(|tok| taskflow_proto::keyword_matches_text(&hint_low, tok));
    if (has_report_doc || bugfix_cue) && !has_design_doc {
        return TurnChangeKind::Bugfix;
    }
    let code_dirs: HashSet<String> = changed_files
        .iter()
        .filter_map(|p| derive_dir_prefix_candidate(p))
        .collect();
    if has_design_doc
        || (code_dirs.len() == 1 && changed_files.len() >= 2 && hint_low.contains("新增"))
    {
        return TurnChangeKind::Feature;
    }
    TurnChangeKind::RefactorOps
}

fn item_session_key(it: &TaskItem) -> &str {
    it.driver_config
        .as_ref()
        .and_then(|v| v.get("session_key"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
}

fn item_activity_timestamp(it: &TaskItem) -> Option<chrono::DateTime<Utc>> {
    it.completed_at
        .as_deref()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s.trim()).ok())
        .or_else(|| chrono::DateTime::parse_from_rfc3339(it.updated_at.trim()).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn normalize_feature_slug_token(raw: &str) -> String {
    raw.trim()
        .to_ascii_lowercase()
        .replace('_', "-")
        .split('-')
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("-")
}

fn is_valid_version_token(ver_part: &str) -> bool {
    let body = ver_part
        .strip_prefix('v')
        .or_else(|| ver_part.strip_prefix('V'))
        .unwrap_or("");
    !body.is_empty()
        && body.chars().all(|c| c.is_ascii_digit() || c == '.')
        && body.chars().any(|c| c.is_ascii_digit())
}

fn derive_full_doc_slug(doc_path: &str) -> Option<String> {
    let norm = normalize_scan_rel_path(doc_path);
    let file_name = norm.rsplit('/').next()?;
    let low = file_name.to_ascii_lowercase();
    let stem = low
        .strip_suffix(".markdown")
        .or_else(|| low.strip_suffix(".md"))?;
    let rest = stem
        .strip_prefix("design_")
        .or_else(|| stem.strip_prefix("design-"))?;
    let segs: Vec<&str> = rest.split(['_', '-']).filter(|s| !s.is_empty()).collect();
    if segs.is_empty() {
        return None;
    }
    let start = if is_valid_version_token(segs[0]) && segs.len() >= 2 {
        1
    } else {
        0
    };
    let slug = segs[start..].join("-");
    (!slug.is_empty()).then_some(slug)
}

fn strip_profile_rev_suffix(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some((base, suffix)) = trimmed.rsplit_once('@')
        && suffix.len() > 3
        && suffix
            .as_bytes()
            .get(..3)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"rev"))
        && suffix.as_bytes()[3..].iter().all(u8::is_ascii_digit)
    {
        let clean = base.trim();
        if !clean.is_empty() {
            return clean;
        }
    }
    trimmed
}

fn normalize_enum_fields_in_object(obj: &mut serde_json::Map<String, Value>) {
    if let Some(val) = obj.get("cwd_scope").and_then(Value::as_str)
        && let Some(parsed) = GuardCwdScope::parse(val)
    {
        obj.insert("cwd_scope".into(), Value::String(parsed.as_str().into()));
    }
    if let Some(val) = obj.get("enforcement").and_then(Value::as_str)
        && let Some(parsed) = GuardEnforcementMode::parse(val)
    {
        obj.insert("enforcement".into(), Value::String(parsed.as_str().into()));
    }
    if let Some(val) = obj.get("auto_review_mode").and_then(Value::as_str)
        && let Some(parsed) = AutoReviewMode::parse(val)
    {
        obj.insert(
            "auto_review_mode".into(),
            Value::String(parsed.as_str().into()),
        );
    }
    if let Some(val) = obj.get("auto_remediate_mode").and_then(Value::as_str)
        && let Some(parsed) = AutoRemediateMode::parse(val)
    {
        obj.insert(
            "auto_remediate_mode".into(),
            Value::String(parsed.as_str().into()),
        );
    }
}

fn canonicalize_guard_patch_aliases(obj: &mut serde_json::Map<String, Value>) {
    for (alias, canonical) in [("globs", "file_globs"), ("markers", "repo_marker_files")] {
        if let Some(val) = obj.remove(alias)
            && !obj.contains_key(canonical)
        {
            obj.insert(canonical.to_string(), val);
        }
    }
}

fn normalize_repo_selector_field_in_object(obj: &mut serde_json::Map<String, Value>) {
    if let Some(val) = obj.get("repo_selector")
        && let Ok(norm) = taskflow_proto::normalize_repo_selector_json_value(val)
    {
        match norm {
            Some(s) => {
                obj.insert("repo_selector".into(), Value::String(s));
            }
            None => {
                obj.insert("repo_selector".into(), Value::Null);
            }
        }
    }
}

fn normalize_governance_suggestion_patch(patch: &mut Value) {
    let Some(obj) = patch.as_object_mut() else {
        return;
    };
    normalize_enum_fields_in_object(obj);
    canonicalize_guard_patch_aliases(obj);
    normalize_repo_selector_field_in_object(obj);
    for nested_key in ["rule", "guard_rule"] {
        if let Some(sub) = obj.get_mut(nested_key).and_then(Value::as_object_mut) {
            normalize_enum_fields_in_object(sub);
            canonicalize_guard_patch_aliases(sub);
            normalize_repo_selector_field_in_object(sub);
        }
    }
}

fn is_path_under_writable_repo_mount(
    doc_path: &str,
    repo_mounts: &[(String, String)],
    readonly_mounts: &HashSet<String>,
) -> bool {
    if repo_mounts.is_empty() {
        return false;
    }
    let norm_doc = normalize_manifest_rel_key(doc_path);
    repo_mounts.iter().any(|(_, mount)| {
        let ml = normalize_scan_rel_path(mount)
            .trim_end_matches('/')
            .to_ascii_lowercase();
        !ml.is_empty()
            && !readonly_mounts.contains(&ml)
            && (norm_doc == ml || norm_doc.starts_with(&format!("{ml}/")))
    })
}

fn truncate_feature_key_slug(raw: &str, max_chars: usize) -> String {
    let mut clipped: String = raw.trim().chars().take(max_chars).collect();
    clipped = clipped
        .trim_matches(|c: char| !c.is_alphanumeric())
        .to_string();
    clipped
}

fn match_unique_feature_idx_by_repo_mount(
    doc_path: &str,
    repo_mounts: &[(String, String)],
    readonly_mounts: &HashSet<String>,
    features: &[FeatureContextEntry],
) -> Option<usize> {
    if repo_mounts.is_empty() {
        return None;
    }
    let norm_doc = normalize_manifest_rel_key(doc_path);
    let mut best_repo_id: Option<&str> = None;
    let mut best_len = 0usize;
    for (repo_id, mount) in repo_mounts {
        let ml = normalize_scan_rel_path(mount)
            .trim_end_matches('/')
            .to_ascii_lowercase();
        if ml.is_empty() || readonly_mounts.contains(&ml) {
            continue;
        }
        if (norm_doc == ml || norm_doc.starts_with(&format!("{ml}/"))) && ml.len() > best_len {
            best_len = ml.len();
            best_repo_id = Some(repo_id.as_str());
        }
    }
    let repo_id = best_repo_id?;
    let mut key_hits = features
        .iter()
        .enumerate()
        .filter(|(_, f)| f.feature_key.trim().eq_ignore_ascii_case(repo_id))
        .map(|(idx, _)| idx);
    if let Some(first) = key_hits.next()
        && key_hits.next().is_none()
    {
        return Some(first);
    }
    let mut repo_hits = features
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            f.repo_ids
                .iter()
                .any(|rid| rid.trim().eq_ignore_ascii_case(repo_id))
        })
        .map(|(idx, _)| idx);
    if let Some(first) = repo_hits.next()
        && repo_hits.next().is_none()
    {
        return Some(first);
    }
    None
}

fn assign_unassigned_doc_feature_key(
    doc_path: &str,
    is_data: bool,
    ws_basenames: &HashSet<String>,
    repo_mounts: &[(String, String)],
    readonly_mounts: &HashSet<String>,
    features: &[FeatureContextEntry],
) -> Option<String> {
    let base_low = doc_path
        .rsplit('/')
        .next()
        .unwrap_or(doc_path)
        .to_ascii_lowercase();
    let under_writable_mount =
        is_data && is_path_under_writable_repo_mount(doc_path, repo_mounts, readonly_mounts);
    if is_data && !under_writable_mount && ws_basenames.contains(&base_low) {
        return None;
    }
    let is_generic_repo_entry = matches!(
        base_low.as_str(),
        "readme.md" | "agents.md" | "claude.md" | "index.md"
    );
    let matched_idx = if under_writable_mount && is_generic_repo_entry {
        match_unique_feature_idx_by_repo_mount(doc_path, repo_mounts, readonly_mounts, features)
    } else {
        match_unique_feature_idx_by_doc_slug(doc_path, features)
            .or_else(|| {
                let stem = base_low
                    .strip_suffix(".markdown")
                    .or_else(|| base_low.strip_suffix(".md"))
                    .unwrap_or(&base_low);
                let mut hit_idx: Option<usize> = None;
                for (idx, feat) in features.iter().enumerate() {
                    let matched = taskflow_proto::keyword_matches_text(stem, &feat.feature_key)
                        || feat
                            .match_keywords
                            .iter()
                            .any(|kw| taskflow_proto::keyword_matches_text(stem, kw));
                    if matched {
                        if hit_idx.is_some() {
                            return None;
                        }
                        hit_idx = Some(idx);
                    }
                }
                hit_idx
            })
            .or_else(|| {
                match_unique_feature_idx_by_repo_mount(
                    doc_path,
                    repo_mounts,
                    readonly_mounts,
                    features,
                )
            })
    }?;
    Some(features[matched_idx].feature_key.clone())
}

fn match_unique_feature_idx_by_doc_slug(
    doc_path: &str,
    features: &[FeatureContextEntry],
) -> Option<usize> {
    let doc_slug = derive_full_doc_slug(doc_path)?;
    let mut best_len = 0usize;
    let mut best_idx: Option<usize> = None;
    let mut tied = false;
    for (idx, f) in features.iter().enumerate() {
        let fkey = normalize_feature_slug_token(&f.feature_key);
        if fkey.is_empty() {
            continue;
        }
        let matches = doc_slug == fkey
            || doc_slug
                .strip_prefix(&fkey)
                .is_some_and(|tail| tail.starts_with('-'));
        if !matches {
            continue;
        }
        if fkey.len() > best_len {
            best_len = fkey.len();
            best_idx = Some(idx);
            tied = false;
        } else if fkey.len() == best_len {
            tied = true;
        }
    }
    (!tied).then_some(best_idx).flatten()
}

fn feature_matches_text_or_paths(
    entry: &FeatureContextEntry,
    text_lower: &str,
    paths: &[String],
) -> Vec<String> {
    let mut hits = Vec::new();
    let fkey = entry.feature_key.trim();
    if !fkey.is_empty() && taskflow_proto::keyword_matches_text(text_lower, fkey) {
        hits.push(fkey.to_string());
    }
    for kw in &entry.match_keywords {
        let clean = kw.trim();
        if !clean.is_empty()
            && !taskflow_proto::is_noisy_generic_feature_keyword(clean)
            && taskflow_proto::keyword_matches_text(text_lower, clean)
        {
            hits.push(clean.to_string());
        }
    }
    for pref in &entry.path_prefixes {
        let clean = pref.trim();
        if clean.is_empty() {
            continue;
        }
        if paths
            .iter()
            .any(|p| taskflow_proto::path_matches_prefix(p, clean))
        {
            hits.push(clean.to_string());
        }
    }
    hits
}

// ---------------------------------------------------------------------------
// Compact excerpt extraction & read-only stale doc detection
// ---------------------------------------------------------------------------

fn clip_chars(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let mut out: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

async fn read_ws_or_data_doc(
    s: &HttpState,
    ws: &Workspace,
    doc_path: &str,
    scope: &str,
    live_node_id: Option<&str>,
    is_builtin_git: bool,
    max_bytes: usize,
) -> Option<String> {
    if scope == "workspace"
        && is_builtin_git
        && let Ok(gl) = s.git_handle.acquire()
        && let Some(ref sha) = ws.head_commit_sha
        && let Ok(Some(bytes)) = gl
            .read_file_at_commit(&ws.workspace_id, sha, doc_path)
            .await
    {
        if bytes.len() <= max_bytes {
            return String::from_utf8(bytes).ok();
        }
        let slice = &bytes[..bytes.len().min(max_bytes)];
        return Some(decode_bounded_utf8_preview(slice, false, true));
    }
    if let Some(nid) = live_node_id {
        let url_path = format!("/agent/v1/workspaces/{}/files/content", ws.workspace_id);
        let query = vec![
            ("path", doc_path.to_string()),
            ("scope", scope.to_string()),
            ("work_dir", ws.work_dir.clone()),
            ("max_bytes", max_bytes.to_string()),
        ];
        if let Ok(AgentFetchOutcome::Ok(resp)) = tokio::time::timeout(
            Duration::from_secs(2),
            fetch_agent_json_with_fallback::<WorkspaceFileContentResponse>(
                s, nid, &url_path, &query, true,
            ),
        )
        .await
            && !resp.is_binary
            && let Some(txt) = resp.content
        {
            return Some(txt);
        }
    }
    None
}

fn resolve_relative_markdown_target(doc_path: &str, raw_target: &str) -> Option<String> {
    let trimmed = raw_target.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('#')
        || trimmed.starts_with('/')
        || trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || trimmed.starts_with("mailto:")
        || trimmed.starts_with("file://")
        || trimmed.starts_with("conversation://")
        || trimmed.starts_with("data:")
    {
        return None;
    }
    let without_anchor = trimmed
        .split(['#', '?'])
        .next()
        .unwrap_or(trimmed)
        .trim()
        .trim_matches(|c| matches!(c, '<' | '>'));
    if without_anchor.is_empty() {
        return None;
    }
    let base_dir = normalize_scan_rel_path(doc_path);
    let mut parts: Vec<String> = match base_dir.rsplit_once('/') {
        Some((dir, _)) => dir.split('/').map(str::to_string).collect(),
        None => Vec::new(),
    };
    for seg in without_anchor.replace('\\', "/").split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            s => parts.push(s.to_string()),
        }
    }
    (!parts.is_empty()).then(|| parts.join("/"))
}

fn count_broken_relative_links(
    content: &str,
    doc_path: &str,
    ws_file_keys: &HashSet<String>,
    data_file_keys: &HashSet<String>,
    comp: &ScanCompleteness<'_>,
) -> usize {
    let mut broken = 0usize;
    let mut in_fence = false;
    for line in content.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }
        let mut rest = line;
        while let Some(mid) = rest.find("](") {
            let after = &rest[mid + 2..];
            let Some(end) = after.find(')') else {
                break;
            };
            let raw_target = after[..end].split_whitespace().next().unwrap_or("");
            if let Some(target_norm) = resolve_relative_markdown_target(doc_path, raw_target) {
                let key = normalize_manifest_rel_key(&target_norm);
                let exists = ws_file_keys.contains(&key)
                    || data_file_keys.contains(&key)
                    || ws_file_keys
                        .iter()
                        .any(|k| k.starts_with(&format!("{key}/")))
                    || data_file_keys
                        .iter()
                        .any(|k| k.starts_with(&format!("{key}/")));
                if !exists {
                    // When scan is incomplete or targets an unprobed PDS path, do not false-positive as dead.
                    let scope = classify_manifest_path_scope(
                        &target_norm,
                        comp.pds_enabled,
                        comp.repo_mounts,
                    );
                    let unverified_data_target = match scope {
                        ManifestPathScope::Workspace => {
                            comp.ws_truncated || comp.scan_source == "EMPTY"
                        }
                        ManifestPathScope::SingleDataRepo => {
                            !comp.data_probed
                                || (key.starts_with("docs/")
                                    && (!comp.data_docs_probed || comp.single_data_docs_truncated))
                                || !key.starts_with("docs/")
                        }
                        ManifestPathScope::MultiDataRepo { mount_path, .. } => {
                            let ml = mount_path.to_ascii_lowercase();
                            if key.starts_with(&format!("{ml}/docs/")) {
                                !comp.probed_multi_docs_mounts.contains(&ml)
                            } else {
                                true
                            }
                        }
                    };
                    if !unverified_data_target {
                        broken += 1;
                    }
                }
            }
            rest = &after[end + 1..];
        }
    }
    broken
}

fn parse_rc_semver(tag: &str) -> Option<(u64, u64, u64, u64)> {
    let clean = tag.trim().strip_prefix('v').unwrap_or(tag.trim());
    let (core, rc) = match clean.split_once("-rc.") {
        Some((c, r)) => (c, r.parse::<u64>().ok()?),
        None => (clean, u64::MAX),
    };
    let mut nums = core.split('.');
    let major = nums.next()?.parse::<u64>().ok()?;
    let minor = nums.next()?.parse::<u64>().ok()?;
    let patch = nums.next()?.parse::<u64>().ok()?;
    if nums.next().is_some() {
        return None;
    }
    Some((major, minor, patch, rc))
}

fn find_latest_release_tag(
    data_files: &BTreeMap<String, u64>,
    repo_mount: Option<&str>,
) -> Option<String> {
    let prefix = match repo_mount.map(normalize_scan_rel_path) {
        Some(m) if !m.is_empty() => format!(
            "{}/docs/releases/",
            m.trim_end_matches('/').to_ascii_lowercase()
        ),
        _ => "docs/releases/".to_string(),
    };
    let mut best: Option<((u64, u64, u64, u64), String)> = None;
    for path in data_files.keys() {
        let low = normalize_scan_rel_path(path).to_ascii_lowercase();
        let fname = if let Some(f) = low.strip_prefix(&prefix) {
            f
        } else if repo_mount.is_none()
            && let Some((_, rest)) = low.split_once("/docs/releases/")
        {
            rest
        } else {
            continue;
        };
        if fname.contains('/') {
            continue;
        }
        let Some(tag) = fname.strip_suffix(".md") else {
            continue;
        };
        if let Some(key) = parse_rc_semver(tag)
            && best.as_ref().is_none_or(|(bk, _)| key > *bk)
        {
            best = Some((key, tag.to_string()));
        }
    }
    best.map(|(_, t)| t)
}

fn is_historical_or_comparison_line(line_low: &str) -> bool {
    line_low.starts_with('|')
        || line_low.contains("升级自")
        || line_low.contains("较 v")
        || line_low.contains("前序")
        || line_low.contains("旧版")
        || line_low.contains("归档")
        || line_low.contains("archive/")
        || line_low.contains("tag obj")
        || line_low.contains("tag object")
        || line_low.contains("标签对象")
        || line_low.contains("history")
        || line_low.contains("changelog")
}

fn detect_stale_version_or_sha(
    content: &str,
    latest_tag: Option<&str>,
    head_sha: Option<&str>,
) -> Option<String> {
    let head_short = head_sha
        .map(str::trim)
        .filter(|s| s.len() >= 7 && s.chars().all(|c| c.is_ascii_hexdigit()))
        .map(|s| s[..7].to_ascii_lowercase());
    let latest_ver = latest_tag.and_then(|t| parse_rc_semver(t).map(|k| (k, t)));
    for line in content.lines().take(30) {
        let trimmed = line.trim();
        let low = trimmed.to_ascii_lowercase();
        if is_historical_or_comparison_line(&low) {
            continue;
        }
        if let Some((latest_key, latest_str)) = latest_ver
            && (low.contains("基线")
                || low.contains("版本")
                || low.contains("release")
                || low.contains("latest"))
            && !low.contains(&latest_str.to_ascii_lowercase())
        {
            for tok in
                trimmed.split(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '-')))
            {
                if tok.starts_with('v')
                    && tok.len() >= 6
                    && let Some(k) = parse_rc_semver(tok)
                    && k < latest_key
                {
                    return Some(format!(
                        "文档头部引用版本 `{tok}` 落后于当前最新发行说明 `{latest_str}`"
                    ));
                }
            }
        }
        if let Some(ref hs) = head_short
            && (low.contains("基线") || low.contains("head") || low.contains("commit"))
            && !low.contains(hs.as_str())
        {
            for seg in trimmed.split('`').skip(1).step_by(2) {
                let s = seg.trim().to_ascii_lowercase();
                if (7..=12).contains(&s.len())
                    && s.chars().all(|c| c.is_ascii_hexdigit())
                    && !s.starts_with(hs.as_str())
                    && !hs.starts_with(&s[..7])
                {
                    return Some(format!(
                        "文档头部引用提交 `{s}` 与当前数据仓 HEAD `{hs}` 不一致"
                    ));
                }
            }
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn detect_stale_doc_hints(
    s: &HttpState,
    ws: &Workspace,
    manifest: &WorkspaceContextManifest,
    ws_files: &BTreeMap<String, u64>,
    data_files: &BTreeMap<String, u64>,
    comp: &ScanCompleteness<'_>,
    multi_repo_heads: &BTreeMap<String, String>,
    live_node_id: Option<&str>,
    is_builtin_git: bool,
) -> Vec<ContextRefreshStaleDocHint> {
    let mut hints = Vec::new();
    let ws_keys: HashSet<String> = ws_files
        .keys()
        .map(|k| normalize_manifest_rel_key(k))
        .collect();
    let data_keys: HashSet<String> = data_files
        .keys()
        .map(|k| normalize_manifest_rel_key(k))
        .collect();

    // 1) Check oversized T2 index docs (> 200 KiB) in both $WS and $DATA
    for p in &manifest.tier2_index_files {
        let norm = normalize_scan_rel_path(p);
        let scope = classify_manifest_path_scope(&norm, comp.pds_enabled, comp.repo_mounts);
        let sz_opt = ws_files
            .get(&norm)
            .or_else(|| data_files.get(&norm))
            .copied();
        if let Some(sz) = sz_opt
            && sz > T2_DOC_SIZE_WARN_BYTES
        {
            hints.push(ContextRefreshStaleDocHint {
                path: norm,
                kind: "OVERSIZED_T2".into(),
                summary: format!(
                    "T2 索引文档体积达 {} KiB（建议 ≤ 200 KiB，可将早期章节拆分归档）",
                    sz / 1024
                ),
                size_bytes: sz,
                dead_links_count: 0,
                repo_id: scope.repo_id_opt().map(str::to_string),
            });
        }
    }

    // 2) Check broken relative links & stale version/SHA refs in T0/T2 markdown docs across $WS and $DATA
    let mut checked = HashSet::new();
    let mut targets: Vec<(String, &'static str, Option<String>, Option<String>)> = Vec::new();
    for p in manifest
        .tier0_charter_files
        .iter()
        .chain(manifest.tier2_index_files.iter())
    {
        if targets.len() >= MAX_STALE_DOC_SCAN_DOCS {
            break;
        }
        let norm = normalize_scan_rel_path(p);
        let low = norm.to_ascii_lowercase();
        if !(low.ends_with(".md") || low.ends_with(".markdown")) {
            continue;
        }
        if !checked.insert(normalize_manifest_rel_key(&norm)) {
            continue;
        }
        if ws_files.contains_key(&norm) {
            targets.push((norm, "workspace", None, None));
        } else if data_files.contains_key(&norm) {
            let scope = classify_manifest_path_scope(&norm, comp.pds_enabled, comp.repo_mounts);
            let (rid, mount) = match scope {
                ManifestPathScope::MultiDataRepo {
                    repo_id,
                    mount_path,
                } => (Some(repo_id), Some(mount_path)),
                _ => (Some("default".to_string()), None),
            };
            targets.push((norm, "data", rid, mount));
        }
    }

    for (doc_path, io_scope, repo_id_opt, mount_opt) in targets {
        let Some(content) = read_ws_or_data_doc(
            s,
            ws,
            &doc_path,
            io_scope,
            live_node_id,
            is_builtin_git,
            MAX_STALE_DOC_BYTES,
        )
        .await
        else {
            continue;
        };
        let sz = ws_files
            .get(&doc_path)
            .or_else(|| data_files.get(&doc_path))
            .copied()
            .unwrap_or(0);
        let dead = count_broken_relative_links(&content, &doc_path, &ws_keys, &data_keys, comp);
        if dead > 0 {
            hints.push(ContextRefreshStaleDocHint {
                path: doc_path.clone(),
                kind: "DEAD_LINKS".into(),
                summary: format!("检测到 {dead} 处失效相对链接"),
                size_bytes: sz,
                dead_links_count: dead,
                repo_id: repo_id_opt.clone(),
            });
        }
        let latest_tag = find_latest_release_tag(data_files, mount_opt.as_deref());
        let target_head = repo_id_opt
            .as_deref()
            .and_then(|rid| multi_repo_heads.get(rid))
            .map(String::as_str)
            .or(ws.data_repo_head_sha.as_deref());
        if let Some(ref_msg) =
            detect_stale_version_or_sha(&content, latest_tag.as_deref(), target_head)
        {
            hints.push(ContextRefreshStaleDocHint {
                path: doc_path,
                kind: "STALE_REF".into(),
                summary: ref_msg,
                size_bytes: sz,
                dead_links_count: 0,
                repo_id: repo_id_opt,
            });
        }
    }

    hints
}

// ---------------------------------------------------------------------------
// Unified path scope classifier & scan completeness helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum ManifestPathScope {
    Workspace,
    SingleDataRepo,
    MultiDataRepo { repo_id: String, mount_path: String },
}

impl ManifestPathScope {
    fn repo_id_opt(&self) -> Option<&str> {
        match self {
            Self::Workspace => None,
            Self::SingleDataRepo => Some("default"),
            Self::MultiDataRepo { repo_id, .. } => Some(repo_id.as_str()),
        }
    }
}

fn classify_manifest_path_scope(
    norm_path: &str,
    pds_enabled: bool,
    repo_mounts: &[(String, String)],
) -> ManifestPathScope {
    let low = normalize_scan_rel_path(norm_path).to_ascii_lowercase();
    if low.starts_with("artifacts/")
        || low.starts_with("drafts/")
        || low.starts_with("subsessions/")
        || low.starts_with("outcomes/")
        || low.starts_with(".taskflow/")
    {
        return ManifestPathScope::Workspace;
    }
    if !pds_enabled {
        return ManifestPathScope::Workspace;
    }
    if !repo_mounts.is_empty()
        && let Some((rid, mount)) = repo_mounts
            .iter()
            .filter_map(|(r, m)| {
                let clean_m = normalize_scan_rel_path(m).trim_end_matches('/').to_string();
                let ml = clean_m.to_ascii_lowercase();
                (!ml.is_empty() && (low == ml || low.starts_with(&format!("{ml}/"))))
                    .then_some((ml.len(), (r.clone(), clean_m)))
            })
            .max_by_key(|(len, _)| *len)
            .map(|(_, pair)| pair)
    {
        return ManifestPathScope::MultiDataRepo {
            repo_id: rid.to_ascii_lowercase(),
            mount_path: mount,
        };
    }
    if low == "readme.md" && !repo_mounts.is_empty() {
        return ManifestPathScope::Workspace;
    }
    if repo_mounts.is_empty()
        && (low.starts_with("docs/")
            || low.starts_with("crates/")
            || low.starts_with("src/")
            || low.starts_with("frontend/")
            || low.starts_with("scripts/")
            || low.starts_with("bins/"))
    {
        return ManifestPathScope::SingleDataRepo;
    }
    ManifestPathScope::Workspace
}

struct ScanCompleteness<'a> {
    scan_source: &'a str,
    ws_truncated: bool,
    pds_enabled: bool,
    data_probed: bool,
    data_docs_probed: bool,
    single_data_docs_truncated: bool,
    probed_multi_docs_mounts: &'a HashSet<String>,
    is_multi_repo: bool,
    repo_mounts: &'a [(String, String)],
}

fn locked_path_confirmed_exists(
    raw_path: &str,
    ws_files: &BTreeMap<String, u64>,
    data_files: &BTreeMap<String, u64>,
    comp: &ScanCompleteness<'_>,
) -> bool {
    let trimmed = raw_path.trim();
    let is_explicit_dir = trimmed.ends_with('/') || trimmed.ends_with('\\');
    let dir_key = normalize_manifest_rel_key(trimmed.trim_end_matches(['/', '\\']));
    let dir_has_scanned_child = !dir_key.is_empty() && {
        let prefix = format!("{dir_key}/");
        ws_files
            .keys()
            .chain(data_files.keys())
            .any(|k| normalize_manifest_rel_key(k).starts_with(&prefix))
    };
    if is_explicit_dir {
        if dir_has_scanned_child {
            return true;
        }
        if comp.scan_source == "EMPTY" || comp.ws_truncated {
            return true;
        }
        return path_confirmed_exists(
            trimmed.trim_end_matches(['/', '\\']),
            ws_files,
            data_files,
            comp,
        );
    }
    path_confirmed_exists(raw_path, ws_files, data_files, comp) || dir_has_scanned_child
}

fn path_confirmed_exists(
    raw_path: &str,
    ws_files: &BTreeMap<String, u64>,
    data_files: &BTreeMap<String, u64>,
    comp: &ScanCompleteness<'_>,
) -> bool {
    let norm = normalize_scan_rel_path(raw_path);
    if ws_files.contains_key(&norm) || data_files.contains_key(&norm) {
        return true;
    }
    let key = normalize_manifest_rel_key(&norm);
    if ws_files
        .keys()
        .chain(data_files.keys())
        .any(|k| normalize_manifest_rel_key(k) == key)
    {
        return true;
    }
    // Fail-closed: if scan is empty/truncated, assume unverified path may exist.
    if comp.scan_source == "EMPTY" || comp.ws_truncated {
        return true;
    }
    let low = norm.to_ascii_lowercase();
    if low.starts_with("artifacts/")
        || low.starts_with("drafts/")
        || low.starts_with("subsessions/")
        || low.starts_with(".taskflow/")
    {
        return false;
    }
    if !comp.pds_enabled {
        return false;
    }
    if comp.is_multi_repo {
        let matched_mount = comp
            .repo_mounts
            .iter()
            .map(|(_, m)| {
                normalize_scan_rel_path(m)
                    .trim_end_matches('/')
                    .to_ascii_lowercase()
            })
            .filter(|m| !m.is_empty() && (low == *m || low.starts_with(&format!("{m}/"))))
            .max_by_key(|m| m.len());
        let Some(m) = matched_mount else {
            return true;
        };
        if low.starts_with(&format!("{m}/docs/")) {
            return !comp.probed_multi_docs_mounts.contains(&m);
        }
        return true;
    }
    if low.starts_with("docs/") {
        return !comp.data_probed || !comp.data_docs_probed || comp.single_data_docs_truncated;
    }
    if low.contains('/') {
        return true;
    }
    !comp.data_probed
}

fn collect_manifest_dead_links(
    manifest: &WorkspaceContextManifest,
    ws_files: &BTreeMap<String, u64>,
    data_files: &BTreeMap<String, u64>,
    comp: &ScanCompleteness<'_>,
) -> Vec<String> {
    let mut dead = Vec::new();
    let mut seen = HashSet::new();
    for p in manifest
        .tier0_charter_files
        .iter()
        .chain(manifest.tier2_index_files.iter())
        .chain(
            manifest
                .feature_context_map
                .iter()
                .flat_map(|f| f.spec_files.iter()),
        )
    {
        if !path_confirmed_exists(p, ws_files, data_files, comp) {
            let norm = normalize_scan_rel_path(p);
            if seen.insert(normalize_manifest_rel_key(&norm)) {
                dead.push(norm);
            }
        }
    }
    dead
}

// ---------------------------------------------------------------------------
// Zero-token RULE synthesis & LLM-first single-shot synthesis
// ---------------------------------------------------------------------------

fn compute_synth_feature_cap(current_feature_count: usize, writable_repo_count: usize) -> usize {
    MAX_SYNTH_FEATURES_BASE
        .max(writable_repo_count.saturating_mul(2))
        .max(current_feature_count.saturating_add(4))
        .min(MAX_FEATURE_KEYS)
}

fn spec_doc_entry_priority(path: &str) -> u8 {
    let norm = normalize_scan_rel_path(path);
    let low = norm.to_ascii_lowercase();
    let base = low.rsplit('/').next().unwrap_or(&low);
    if matches!(base, "readme.md" | "agents.md" | "index.md" | "claude.md") {
        return 0;
    }
    if [
        "overview",
        "architecture",
        "spec",
        "contract",
        "invariants",
        "design",
    ]
    .iter()
    .any(|kw| base.contains(kw))
    {
        return 1;
    }
    2
}

fn build_rule_manifest(
    current: &WorkspaceContextManifest,
    ws_files: &BTreeMap<String, u64>,
    data_files: &BTreeMap<String, u64>,
    repo_mounts: &[(String, String)],
    readonly_mounts: &HashSet<String>,
    comp: &ScanCompleteness<'_>,
) -> (WorkspaceContextManifest, Vec<String>) {
    let mut next = current.clone();
    let mut changes = Vec::new();

    if comp.scan_source != "EMPTY" && !comp.ws_truncated {
        if !next.tier3_archive_files.is_empty() {
            changes.push(format!(
                "T3 已改为隐式零注入，移除 {} 条显式归档路径",
                next.tier3_archive_files.len()
            ));
            next.tier3_archive_files.clear();
        }
        let before_locked = next.locked_paths.len();
        next.locked_paths
            .retain(|p| locked_path_confirmed_exists(p, ws_files, data_files, comp));
        if next.locked_paths.len() < before_locked {
            changes.push(format!(
                "清理 {} 条已不存在的 locked_paths 保护项",
                before_locked - next.locked_paths.len()
            ));
        }
    }

    // 1) Prune confirmed dead links from manifest
    let before_t0 = next.tier0_charter_files.len();
    next.tier0_charter_files
        .retain(|p| path_confirmed_exists(p, ws_files, data_files, comp));
    if next.tier0_charter_files.len() < before_t0 {
        changes.push(format!(
            "清理 {} 条失效 T0 文档引用",
            before_t0 - next.tier0_charter_files.len()
        ));
    }

    let before_t2 = next.tier2_index_files.len();
    next.tier2_index_files
        .retain(|p| path_confirmed_exists(p, ws_files, data_files, comp));
    if next.tier2_index_files.len() < before_t2 {
        changes.push(format!(
            "清理 {} 条失效 T2 索引引用",
            before_t2 - next.tier2_index_files.len()
        ));
    }

    let mut pruned_specs = 0usize;
    for feat in &mut next.feature_context_map {
        let before = feat.spec_files.len();
        feat.spec_files
            .retain(|p| path_confirmed_exists(p, ws_files, data_files, comp));
        pruned_specs += before - feat.spec_files.len();
    }
    if pruned_specs > 0 {
        changes.push(format!("清理 {pruned_specs} 条失效 T1 规范引用"));
    }

    // 2) Blank/uninitialized manifest seeding
    let is_blank = next.tier0_charter_files.is_empty()
        && next.feature_context_map.is_empty()
        && next.last_refreshed_at.is_none();
    if is_blank && comp.scan_source != "EMPTY" {
        let all_docs: BTreeSet<String> =
            ws_files.keys().chain(data_files.keys()).cloned().collect();
        let mut t2_added = 0usize;
        for p in &all_docs {
            if next.tier0_charter_files.len() < 6 && is_t0_charter_candidate(p) {
                next.tier0_charter_files.push(p.clone());
            } else if next.tier2_index_files.len() < 4
                && is_t2_index_candidate(p)
                && !next
                    .tier2_index_files
                    .iter()
                    .any(|x| normalize_manifest_rel_key(x) == normalize_manifest_rel_key(p))
            {
                next.tier2_index_files.push(p.clone());
                t2_added += 1;
            }
        }
        if !next.tier0_charter_files.is_empty() {
            changes.push(format!(
                "初始化 {} 份 T0 核心宪法文档",
                next.tier0_charter_files.len()
            ));
        }
        if t2_added > 0 {
            changes.push(format!("初始化 {t2_added} 份 T2 活跃索引文档"));
        }

        if !repo_mounts.is_empty() {
            for (rid, mount) in repo_mounts {
                if next.feature_context_map.len() >= MAX_FEATURE_KEYS {
                    break;
                }
                let mount_clean = normalize_scan_rel_path(mount)
                    .trim_end_matches('/')
                    .to_string();
                if !mount_clean.is_empty()
                    && readonly_mounts.contains(&mount_clean.to_ascii_lowercase())
                {
                    continue;
                }
                let rid_low = rid.trim().to_ascii_lowercase();
                let rid_ok = !rid_low.is_empty()
                    && rid_low.len() <= 32
                    && rid_low.as_bytes()[0].is_ascii_alphanumeric()
                    && rid_low.bytes().all(|b| {
                        b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_'
                    });
                let path_prefixes = if is_valid_safe_manifest_path(&mount_clean) {
                    vec![mount_clean.clone()]
                } else {
                    Vec::new()
                };
                let mut specs: Vec<String> = data_files
                    .keys()
                    .map(|p| normalize_scan_rel_path(p))
                    .filter(|norm| {
                        !mount_clean.is_empty()
                            && taskflow_proto::path_matches_prefix(norm, &mount_clean)
                            && is_active_inventory_doc_path(norm)
                    })
                    .collect();
                specs.sort_by(|a, b| {
                    (
                        spec_doc_entry_priority(a),
                        a.matches('/').count(),
                        a.to_ascii_lowercase(),
                    )
                        .cmp(&(
                            spec_doc_entry_priority(b),
                            b.matches('/').count(),
                            b.to_ascii_lowercase(),
                        ))
                });
                specs.truncate(4);
                next.feature_context_map.push(FeatureContextEntry {
                    feature_key: rid.clone(),
                    match_keywords: vec![rid_low.clone()],
                    spec_files: specs,
                    repo_ids: if rid_ok { vec![rid_low] } else { Vec::new() },
                    path_prefixes,
                    weight: 80,
                    ..Default::default()
                });
            }
        } else {
            for p in &all_docs {
                if next.feature_context_map.len() >= 8 {
                    break;
                }
                if is_active_design_doc_path(p)
                    && let Some(slug) = derive_full_doc_slug(p)
                {
                    let key = truncate_feature_key_slug(&slug, 48);
                    if !key.is_empty()
                        && !next
                            .feature_context_map
                            .iter()
                            .any(|f| f.feature_key.eq_ignore_ascii_case(&key))
                    {
                        let kws: Vec<String> = key
                            .split('-')
                            .filter(|s| {
                                s.len() >= 3 && !taskflow_proto::is_noisy_generic_feature_keyword(s)
                            })
                            .take(4)
                            .map(str::to_string)
                            .collect();
                        next.feature_context_map.push(FeatureContextEntry {
                            feature_key: key,
                            match_keywords: kws,
                            spec_files: vec![p.clone()],
                            weight: 80,
                            ..Default::default()
                        });
                    }
                }
            }
        }
        if !next.feature_context_map.is_empty() {
            changes.push(format!(
                "初始化 {} 项 T1 特性映射",
                next.feature_context_map.len()
            ));
        }
    }

    dedup_pending_proposals_against_features(&mut next);
    if changes.is_empty() {
        changes.push("现有清单引用有效，未检测到需自动增删的结构变更".into());
    }
    (next, changes)
}

/// Compile-time witness set of paths physically confirmed to exist (either from a
/// full scan or from Agent `POST /agent/v1/workspaces/{ws_id}/files/verify-paths`).
#[derive(Default)]
struct VerifiedPathSet {
    valid_files: HashSet<String>,
    valid_prefixes: HashSet<String>,
}

impl VerifiedPathSet {
    #[cfg(test)]
    fn from_maps(ws_files: &BTreeMap<String, u64>, data_files: &BTreeMap<String, u64>) -> Self {
        let mut valid_files = HashSet::new();
        let mut valid_prefixes = HashSet::new();
        for raw in ws_files.keys().chain(data_files.keys()) {
            let norm = normalize_scan_rel_path(raw);
            let key = normalize_manifest_rel_key(&norm);
            if !key.is_empty() {
                valid_files.insert(key.clone());
                valid_prefixes.insert(key.clone());
                let mut cur = key.as_str();
                while let Some((parent, _)) = cur.rsplit_once('/') {
                    if !valid_prefixes.insert(parent.to_string()) {
                        break;
                    }
                    cur = parent;
                }
            }
        }
        Self {
            valid_files,
            valid_prefixes,
        }
    }

    fn merge_verify_results(&mut self, resp: &AgentVerifyPathsResponse) {
        for res in &resp.results {
            if !res.exists {
                continue;
            }
            let key = normalize_manifest_rel_key(&res.path);
            if key.is_empty() {
                continue;
            }
            if !res.is_dir {
                self.valid_files.insert(key.clone());
            }
            self.valid_prefixes.insert(key);
        }
    }

    fn contains_file(&self, norm: &str) -> bool {
        self.valid_files.contains(&normalize_manifest_rel_key(norm))
    }

    fn contains_prefix(&self, norm: &str) -> bool {
        self.valid_prefixes
            .contains(&normalize_manifest_rel_key(norm))
    }
}

fn sanitize_string_list(
    raw: Option<&Value>,
    max_len: usize,
    validator: impl Fn(&str) -> bool,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let Some(arr) = raw.and_then(Value::as_array) else {
        return out;
    };
    for v in arr {
        if out.len() >= max_len {
            break;
        }
        let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        if validator(s) && seen.insert(s.to_ascii_lowercase()) {
            out.push(s.to_string());
        }
    }
    out
}

fn is_forbidden_manifest_doc_path(norm: &str) -> bool {
    let low = norm.to_ascii_lowercase();
    low == ".git"
        || low.starts_with(".git/")
        || low.contains("/.git/")
        || low == ".taskflow"
        || low.starts_with(".taskflow/")
        || low.contains("/.taskflow/")
        || low.starts_with("drafts/")
        || low.starts_with("subsessions/")
        || low.starts_with("artifacts/archive/")
        || low.starts_with("docs/releases/")
        || low.contains("/docs/releases/")
        || low.starts_with("docs/prototypes/")
        || low.contains("/docs/prototypes/")
        || low.starts_with("runtime/shared/")
        || low.starts_with("tmp/runtime/shared/")
}

fn is_canonical_repo_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

pub(crate) fn canonical_feature_stem(raw: &str) -> String {
    let mut s = raw
        .trim()
        .to_ascii_lowercase()
        .trim_matches(|c: char| !c.is_ascii_alphanumeric())
        .to_string();
    // Strip trailing version suffix like `-v1`, `-v1.0`, `_v2.1`, `-v3`
    if let Some(pos) = s.rfind(['-', '_']) {
        let tail = &s[pos + 1..];
        if let Some(ver) = tail.strip_prefix('v')
            && !ver.is_empty()
            && ver.bytes().all(|b| b.is_ascii_digit() || b == b'.')
            && ver.chars().next().is_some_and(|c| c.is_ascii_digit())
            && !ver.ends_with('.')
        {
            let stem = s[..pos].trim_matches(|c: char| !c.is_ascii_alphanumeric());
            if stem.len() >= 3 {
                s = stem.to_string();
            }
        }
    }
    s
}

fn merge_feature_entry_into(dst: &mut FeatureContextEntry, src: FeatureContextEntry) {
    let mut kw_seen: HashSet<String> = dst
        .match_keywords
        .iter()
        .map(|k| k.to_ascii_lowercase())
        .collect();
    for kw in src.match_keywords {
        if dst.match_keywords.len() >= MAX_SYNTH_FEATURE_KEYWORDS
            || !kw_seen.insert(kw.to_ascii_lowercase())
        {
            continue;
        }
        dst.match_keywords.push(kw);
    }
    let mut spec_seen: HashSet<String> = dst
        .spec_files
        .iter()
        .map(|p| normalize_manifest_rel_key(p))
        .collect();
    for sp in src.spec_files {
        if dst.spec_files.len() >= MAX_SYNTH_FEATURE_SPECS
            || !spec_seen.insert(normalize_manifest_rel_key(&sp))
        {
            continue;
        }
        dst.spec_files.push(sp);
    }
    let mut pref_seen: HashSet<String> = dst
        .path_prefixes
        .iter()
        .map(|p| normalize_manifest_rel_key(p))
        .collect();
    for pf in src.path_prefixes {
        if dst.path_prefixes.len() >= MAX_SYNTH_FEATURE_PREFIXES
            || !pref_seen.insert(normalize_manifest_rel_key(&pf))
        {
            continue;
        }
        dst.path_prefixes.push(pf);
    }
    let mut repo_seen: HashSet<String> = dst
        .repo_ids
        .iter()
        .map(|r| r.to_ascii_lowercase())
        .collect();
    for rid in src.repo_ids {
        if dst.repo_ids.len() >= MAX_FEATURE_ITEMS || !repo_seen.insert(rid.to_ascii_lowercase()) {
            continue;
        }
        dst.repo_ids.push(rid);
    }
    let mut cmd_seen: HashSet<String> = dst
        .test_commands
        .iter()
        .map(|c| c.trim().to_ascii_lowercase())
        .collect();
    for cmd in src.test_commands {
        let norm = cmd.trim().to_ascii_lowercase();
        if dst.test_commands.len() >= 4 || norm.is_empty() || !cmd_seen.insert(norm) {
            continue;
        }
        dst.test_commands.push(cmd);
    }
    dst.weight = dst.weight.max(src.weight);
    dst.locked |= src.locked;
}

fn dedup_pending_proposals_against_features(manifest: &mut WorkspaceContextManifest) {
    let mut seen_keys: HashSet<String> = manifest
        .feature_context_map
        .iter()
        .flat_map(|f| {
            [
                f.feature_key.trim().to_ascii_lowercase(),
                canonical_feature_stem(&f.feature_key),
            ]
        })
        .filter(|s| !s.is_empty())
        .collect();
    manifest.pending_feature_proposals.retain(|prop| {
        let k = prop.entry.feature_key.trim().to_ascii_lowercase();
        let stem = canonical_feature_stem(&prop.entry.feature_key);
        if k.is_empty() || seen_keys.contains(&k) || (!stem.is_empty() && seen_keys.contains(&stem))
        {
            return false;
        }
        seen_keys.insert(k);
        if !stem.is_empty() {
            seen_keys.insert(stem);
        }
        true
    });
}

#[allow(clippy::too_many_arguments)]
fn validate_and_merge_synthesized_manifest(
    audit_json: &Value,
    current: &WorkspaceContextManifest,
    ws_files: &BTreeMap<String, u64>,
    data_files: &BTreeMap<String, u64>,
    repo_mounts: &[(String, String)],
    readonly_mounts: &HashSet<String>,
    comp: &ScanCompleteness<'_>,
    verified: &VerifiedPathSet,
    extra_secrets: &[String],
) -> (WorkspaceContextManifest, Option<String>, Vec<String>) {
    let mut next = current.clone();
    if comp.scan_source != "EMPTY" && !comp.ws_truncated {
        next.tier3_archive_files.clear();
        next.locked_paths
            .retain(|p| locked_path_confirmed_exists(p, ws_files, data_files, comp));
    }
    let valid_existing_doc_path = |p: &str| -> bool {
        let norm = normalize_scan_rel_path(p);
        is_valid_safe_manifest_path(&norm)
            && !is_ignored_scan_path(&norm)
            && path_confirmed_exists(&norm, ws_files, data_files, comp)
    };
    let current_valid_keys: HashSet<String> = current
        .tier0_charter_files
        .iter()
        .chain(current.tier2_index_files.iter())
        .chain(
            current
                .feature_context_map
                .iter()
                .flat_map(|f| f.spec_files.iter()),
        )
        .map(|p| normalize_scan_rel_path(p))
        .filter(|norm| valid_existing_doc_path(norm))
        .map(|norm| normalize_manifest_rel_key(&norm))
        .collect();
    let valid_new_doc_path = |p: &str| -> bool {
        let norm = normalize_scan_rel_path(p);
        let key = normalize_manifest_rel_key(&norm);
        is_valid_safe_manifest_path(&norm)
            && !is_ignored_scan_path(&norm)
            && !is_forbidden_manifest_doc_path(&norm)
            && (verified.contains_file(&norm) || current_valid_keys.contains(&key))
    };
    let valid_new_prefix = |raw_p: &str| -> Option<String> {
        let norm = normalize_scan_rel_path(raw_p)
            .trim_end_matches('/')
            .to_string();
        if !is_valid_safe_manifest_path(&norm)
            || is_ignored_scan_path(&norm)
            || is_forbidden_manifest_doc_path(&norm)
        {
            return None;
        }
        let existed = current.feature_context_map.iter().any(|f| {
            f.path_prefixes
                .iter()
                .any(|p| normalize_manifest_rel_key(p) == normalize_manifest_rel_key(&norm))
        });
        (verified.contains_prefix(&norm) || existed).then_some(norm)
    };
    let valid_repo_canonical: HashMap<String, String> = repo_mounts
        .iter()
        .filter_map(|(r, _)| {
            let low = r.trim().to_ascii_lowercase();
            is_canonical_repo_id(&low).then(|| (low.clone(), low))
        })
        .collect();
    let normalized_secrets: Vec<String> = extra_secrets
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| s.chars().count() >= 4)
        .collect();
    let contains_explicit_secret = |s: &str| -> bool {
        normalized_secrets
            .iter()
            .any(|sec| s.contains(sec.as_str()))
    };
    let sanitize_kw = |kw: &str| -> bool {
        kw.chars().count() <= 48
            && !kw.chars().any(|c| c.is_control())
            && !contains_explicit_secret(kw)
            && !taskflow_proto::is_noisy_generic_feature_keyword(kw)
    };

    // T0: start with existing valid T0 paths (never auto-drop), then add verified new paths.
    let mut t0 = Vec::new();
    let mut t0_seen = HashSet::new();
    for p in &current.tier0_charter_files {
        let norm = normalize_scan_rel_path(p);
        if valid_existing_doc_path(&norm) && t0_seen.insert(normalize_manifest_rel_key(&norm)) {
            t0.push(norm);
        }
    }
    if let Some(arr) = audit_json
        .get("tier0_charter_files")
        .and_then(Value::as_array)
    {
        for v in arr {
            if t0.len() >= MAX_TIER0_FILES {
                break;
            }
            if let Some(raw) = v.as_str() {
                let norm = normalize_scan_rel_path(raw);
                if valid_new_doc_path(&norm) && t0_seen.insert(normalize_manifest_rel_key(&norm)) {
                    t0.push(norm);
                }
            }
        }
    }
    next.tier0_charter_files = t0;

    // T2: verified list (capped at MAX_TIER2_FILES), fallback to current valid T2 if empty.
    let mut t2 = Vec::new();
    let mut t2_seen = HashSet::new();
    if let Some(arr) = audit_json
        .get("tier2_index_files")
        .and_then(Value::as_array)
    {
        for v in arr {
            if t2.len() >= MAX_TIER2_FILES {
                break;
            }
            if let Some(raw) = v.as_str() {
                let norm = normalize_scan_rel_path(raw);
                if valid_new_doc_path(&norm) && t2_seen.insert(normalize_manifest_rel_key(&norm)) {
                    t2.push(norm);
                }
            }
        }
    }
    if t2.is_empty() && !current.tier2_index_files.is_empty() {
        for p in &current.tier2_index_files {
            let norm = normalize_scan_rel_path(p);
            if t2.len() < MAX_TIER2_FILES
                && valid_existing_doc_path(&norm)
                && t2_seen.insert(normalize_manifest_rel_key(&norm))
            {
                t2.push(norm);
            }
        }
    }
    next.tier2_index_files = t2;

    // T1 features: validated list from audit, preserving locked current entries and pruning dead links on fallback.
    let mut locked_by_exact: HashMap<String, &FeatureContextEntry> = HashMap::new();
    let mut locked_by_trunc: HashMap<String, &FeatureContextEntry> = HashMap::new();
    let mut locked_by_stem: HashMap<String, &FeatureContextEntry> = HashMap::new();
    for f in current.feature_context_map.iter().filter(|f| f.locked) {
        let exact = f.feature_key.trim().to_ascii_lowercase();
        if !exact.is_empty() {
            locked_by_exact.entry(exact).or_insert(f);
        }
        let trunc = truncate_feature_key_slug(&f.feature_key, 48).to_ascii_lowercase();
        if !trunc.is_empty() {
            locked_by_trunc.entry(trunc).or_insert(f);
        }
        let stem = canonical_feature_stem(&f.feature_key);
        if !stem.is_empty() {
            locked_by_stem.entry(stem).or_insert(f);
        }
    }
    let writable_repo_count = repo_mounts
        .iter()
        .filter(|(_, m)| {
            let ml = normalize_scan_rel_path(m)
                .trim_end_matches('/')
                .to_ascii_lowercase();
            ml.is_empty() || !readonly_mounts.contains(&ml)
        })
        .count();
    let feat_cap =
        compute_synth_feature_cap(current.feature_context_map.len(), writable_repo_count);
    let mut features: Vec<FeatureContextEntry> = Vec::new();
    let mut feat_seen = HashSet::new();
    let mut feat_idx_by_stem: HashMap<String, usize> = HashMap::new();
    if let Some(arr) = audit_json.get("features").and_then(Value::as_array) {
        for fval in arr {
            let Some(raw_key) = fval.get("feature_key").and_then(Value::as_str) else {
                continue;
            };
            let raw_low = raw_key.trim().to_ascii_lowercase();
            let key = truncate_feature_key_slug(raw_key, 48);
            let key_low = key.to_ascii_lowercase();
            let key_stem = canonical_feature_stem(&key);
            if key.is_empty()
                || key.chars().any(|c| c.is_control() || c.is_whitespace())
                || contains_explicit_secret(&key)
            {
                continue;
            }
            let locked_cur = locked_by_exact
                .get(&raw_low)
                .or_else(|| locked_by_exact.get(&key_low))
                .or_else(|| locked_by_trunc.get(&key_low))
                .or_else(|| {
                    (!key_stem.is_empty())
                        .then(|| locked_by_stem.get(&key_stem))
                        .flatten()
                })
                .copied();
            let effective_key = locked_cur
                .map(|c| c.feature_key.clone())
                .unwrap_or_else(|| key.clone());
            let effective_key_low = effective_key.trim().to_ascii_lowercase();
            let effective_stem = canonical_feature_stem(&effective_key);
            let merge_target_idx = if feat_seen.contains(&effective_key_low) {
                features
                    .iter()
                    .position(|f| f.feature_key.trim().eq_ignore_ascii_case(&effective_key))
            } else if feat_seen.contains(&key_low) {
                features
                    .iter()
                    .position(|f| f.feature_key.trim().eq_ignore_ascii_case(&key))
            } else {
                (!effective_stem.is_empty())
                    .then(|| feat_idx_by_stem.get(&effective_stem).copied())
                    .flatten()
                    .or_else(|| {
                        (!key_stem.is_empty())
                            .then(|| feat_idx_by_stem.get(&key_stem).copied())
                            .flatten()
                    })
            };
            if merge_target_idx.is_none() && features.len() >= feat_cap {
                continue;
            }
            let weight = if let Some(cur_locked) = locked_cur {
                cur_locked.weight
            } else {
                fval.get("weight")
                    .and_then(Value::as_u64)
                    .map(|w| w.clamp(60, 95) as u8)
                    .unwrap_or(80)
            };
            let repo_ids = if valid_repo_canonical.is_empty() {
                Vec::new()
            } else {
                let mut out_repos = Vec::new();
                let mut seen_repos = HashSet::new();
                if let Some(rarr) = fval.get("repo_ids").and_then(Value::as_array) {
                    for rv in rarr {
                        if out_repos.len() >= MAX_FEATURE_ITEMS {
                            break;
                        }
                        if let Some(raw_r) = rv.as_str() {
                            let low_r = raw_r.trim().to_ascii_lowercase();
                            if let Some(canon) = valid_repo_canonical.get(&low_r)
                                && seen_repos.insert(canon.clone())
                            {
                                out_repos.push(canon.clone());
                            }
                        }
                    }
                }
                out_repos
            };
            let mut path_prefixes = Vec::new();
            let mut seen_prefixes = HashSet::new();
            if let Some(parr) = fval.get("path_prefixes").and_then(Value::as_array) {
                for pv in parr {
                    if path_prefixes.len() >= MAX_SYNTH_FEATURE_PREFIXES {
                        break;
                    }
                    if let Some(raw_p) = pv.as_str()
                        && let Some(norm) = valid_new_prefix(raw_p)
                        && seen_prefixes.insert(norm.to_ascii_lowercase())
                    {
                        path_prefixes.push(norm);
                    }
                }
            }
            let match_keywords = sanitize_string_list(
                fval.get("match_keywords"),
                MAX_SYNTH_FEATURE_KEYWORDS,
                sanitize_kw,
            );
            let mut spec_files = Vec::new();
            let mut spec_seen = HashSet::new();
            if let Some(cur_locked) = locked_cur {
                for raw_sp in &cur_locked.spec_files {
                    if spec_files.len() >= MAX_SYNTH_FEATURE_SPECS {
                        break;
                    }
                    let norm = normalize_scan_rel_path(raw_sp);
                    if valid_existing_doc_path(&norm)
                        && spec_seen.insert(normalize_manifest_rel_key(&norm))
                    {
                        spec_files.push(norm);
                    }
                }
            }
            if let Some(sarr) = fval.get("spec_files").and_then(Value::as_array) {
                for sv in sarr {
                    if spec_files.len() >= MAX_SYNTH_FEATURE_SPECS {
                        break;
                    }
                    if let Some(raw_sp) = sv.as_str() {
                        let norm = normalize_scan_rel_path(raw_sp);
                        if valid_new_doc_path(&norm)
                            && spec_seen.insert(normalize_manifest_rel_key(&norm))
                        {
                            spec_files.push(norm);
                        }
                    }
                }
            }
            let mut test_commands = Vec::new();
            let mut cmd_seen = HashSet::new();
            if let Some(cur_locked) = locked_cur {
                for cmd in &cur_locked.test_commands {
                    let norm = cmd.trim().to_ascii_lowercase();
                    if test_commands.len() < 4 && !norm.is_empty() && cmd_seen.insert(norm) {
                        test_commands.push(cmd.clone());
                    }
                }
            }
            for cmd in sanitize_string_list(fval.get("test_commands"), 4, |cmd| {
                is_safe_manifest_test_command(cmd) && !contains_explicit_secret(cmd)
            }) {
                let norm = cmd.trim().to_ascii_lowercase();
                if test_commands.len() < 4 && !norm.is_empty() && cmd_seen.insert(norm) {
                    test_commands.push(cmd);
                }
            }
            let entry = FeatureContextEntry {
                feature_key: effective_key.clone(),
                match_keywords,
                spec_files,
                test_commands,
                weight,
                locked: locked_cur.is_some(),
                repo_ids,
                path_prefixes,
            };
            if let Some(tidx) = merge_target_idx {
                if locked_cur.is_some() {
                    features[tidx].feature_key = effective_key.clone();
                    features[tidx].weight = weight;
                }
                merge_feature_entry_into(&mut features[tidx], entry);
                feat_seen.insert(effective_key_low);
                feat_seen.insert(key_low);
                if !effective_stem.is_empty() {
                    feat_idx_by_stem.insert(effective_stem, tidx);
                }
                if !key_stem.is_empty() {
                    feat_idx_by_stem.insert(key_stem, tidx);
                }
            } else {
                feat_seen.insert(effective_key_low);
                feat_seen.insert(key_low);
                let next_idx = features.len();
                if !effective_stem.is_empty() {
                    feat_idx_by_stem.insert(effective_stem, next_idx);
                }
                if !key_stem.is_empty() {
                    feat_idx_by_stem.insert(key_stem, next_idx);
                }
                features.push(entry);
            }
        }
    }
    if !features.is_empty() {
        for cur_feat in &current.feature_context_map {
            if !cur_feat.locked {
                continue;
            }
            let key_low = cur_feat.feature_key.trim().to_ascii_lowercase();
            let trunc_low =
                truncate_feature_key_slug(&cur_feat.feature_key, 48).to_ascii_lowercase();
            let key_stem = canonical_feature_stem(&cur_feat.feature_key);
            let existing_idx = if feat_seen.contains(&key_low) {
                features.iter().position(|f| {
                    f.feature_key
                        .trim()
                        .eq_ignore_ascii_case(&cur_feat.feature_key)
                })
            } else if !trunc_low.is_empty() && feat_seen.contains(&trunc_low) {
                features.iter().position(|f| {
                    truncate_feature_key_slug(&f.feature_key, 48).eq_ignore_ascii_case(&trunc_low)
                })
            } else if !key_stem.is_empty() {
                feat_idx_by_stem.get(&key_stem).copied()
            } else {
                None
            };
            let mut preserved = cur_feat.clone();
            preserved
                .spec_files
                .retain(|p| valid_existing_doc_path(&normalize_scan_rel_path(p)));
            if let Some(tidx) = existing_idx {
                features[tidx].feature_key = preserved.feature_key.clone();
                features[tidx].weight = preserved.weight;
                merge_feature_entry_into(&mut features[tidx], preserved);
                feat_seen.insert(key_low);
                if !trunc_low.is_empty() {
                    feat_seen.insert(trunc_low);
                }
                if !key_stem.is_empty() {
                    feat_idx_by_stem.insert(key_stem, tidx);
                }
            } else if features.len() < MAX_FEATURE_KEYS {
                let next_idx = features.len();
                feat_seen.insert(key_low);
                if !trunc_low.is_empty() {
                    feat_seen.insert(trunc_low);
                }
                if !key_stem.is_empty() {
                    feat_idx_by_stem.insert(key_stem, next_idx);
                }
                features.push(preserved);
            }
        }
        next.feature_context_map = features;
    } else {
        for cur_feat in &mut next.feature_context_map {
            cur_feat
                .spec_files
                .retain(|p| valid_existing_doc_path(&normalize_scan_rel_path(p)));
        }
    }
    dedup_pending_proposals_against_features(&mut next);

    // Append-only verified recommended_locked_paths (cap 64, never drops existing valid locks).
    let mut locked_seen: HashSet<String> = next
        .locked_paths
        .iter()
        .map(|p| normalize_manifest_rel_key(p))
        .collect();
    if let Some(arr) = audit_json
        .get("recommended_locked_paths")
        .and_then(Value::as_array)
    {
        for v in arr {
            if next.locked_paths.len() >= 64 {
                break;
            }
            if let Some(raw) = v.as_str() {
                let norm = normalize_scan_rel_path(raw);
                if !norm.is_empty()
                    && valid_new_doc_path(&norm)
                    && !contains_explicit_secret(&norm)
                    && locked_seen.insert(normalize_manifest_rel_key(&norm))
                {
                    next.locked_paths.push(norm);
                }
            }
        }
    }

    let suggested_goal = audit_json
        .get("suggested_common_goal")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| clip_chars(&sanitize_excerpt_inline_secrets(s, extra_secrets), 240));

    let change_summary = sanitize_string_list(audit_json.get("change_summary"), 6, |s| {
        s.chars().count() <= 200 && !s.chars().any(|c| c.is_control())
    })
    .into_iter()
    .map(|s| sanitize_excerpt_inline_secrets(&s, extra_secrets))
    .collect();

    (next, suggested_goal, change_summary)
}

// ---------------------------------------------------------------------------
// Backend-authoritative anchor preview renderer (SSOT via taskflow-proto::anchor)
// ---------------------------------------------------------------------------

fn render_anchor_preview_for_manifest(
    ws: &Workspace,
    manifest: &WorkspaceContextManifest,
    gov_policy: Option<&EffectiveGovernancePolicy>,
    shared_facts: Option<&Value>,
) -> (String, usize) {
    let is_multi_repo = ws
        .process_data_store
        .as_ref()
        .is_some_and(|p| p.enabled && p.is_multi_repo());
    let total_budget = if gov_policy.is_some() {
        ANCHOR_GOV_BUDGET
    } else {
        ANCHOR_BASE_BUDGET
    };
    let tw = manifest.tier_weights;
    let header = taskflow_proto::ANCHOR_HEADER;
    let footer =
        taskflow_proto::format_harvest_contract_line("TSK-*", is_multi_repo, gov_policy.is_some());

    let mut ranked: Vec<&FeatureContextEntry> = manifest.feature_context_map.iter().collect();
    ranked.sort_by(|a, b| {
        b.weight
            .cmp(&a.weight)
            .then_with(|| a.feature_key.cmp(&b.feature_key))
    });
    let top_matched: Vec<&FeatureContextEntry> = ranked.into_iter().take(3).collect();

    let t0_policy_line = gov_policy
        .map(|pol| {
            let active_slugs: Vec<String> =
                pol.source_profiles.iter().map(|p| p.slug.clone()).collect();
            taskflow_proto::build_context_aware_t0_policy_anchor(pol, &active_slugs, true)
        })
        .filter(|s| !s.is_empty());
    let t0_policy_overhead = t0_policy_line
        .as_ref()
        .map(|s| s.chars().count() + 1)
        .unwrap_or(0);
    let fixed_overhead = header.chars().count() + footer.chars().count() + 4 + t0_policy_overhead;
    let (t0_budget, t1_budget, t2_budget) =
        taskflow_proto::compute_anchor_tier_budgets(total_budget, fixed_overhead, tw);

    let t0_line = taskflow_proto::format_t0_charter_anchor_line(
        tw.t0,
        &ws.common_goal,
        &manifest.tier0_charter_files,
        &manifest.charter_notes,
        false,
        t0_budget,
    );

    let (feat_desc, guard_desc) = taskflow_proto::format_t1_features_and_guards_with_platform(
        manifest,
        &top_matched,
        gov_policy,
        true,
        |platforms| {
            platforms.is_empty()
                || platforms
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(std::env::consts::OS))
        },
    );
    let t1_segments: Vec<String> = feat_desc
        .map(|fd| fd.split("; ").map(str::to_string).collect())
        .unwrap_or_default();
    let t1_prefix = format!("[T1 Scope (Weight {})]", tw.t1);
    let t1_line = if t1_segments.is_empty() && guard_desc.is_none() {
        None
    } else {
        Some(taskflow_proto::fit_t1_features_whole_boundary(
            &t1_prefix,
            &t1_segments,
            guard_desc.as_deref(),
            t1_budget.max(200),
        ))
    };

    let recent_items: Vec<String> = shared_facts
        .and_then(|sf| sf.get("recent_deliveries"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .rev()
                .take(3)
                .filter_map(|e| {
                    let tid = e.get("task_id").and_then(Value::as_str).unwrap_or("");
                    let sum = e
                        .get("summary")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    if sum.is_empty() {
                        None
                    } else {
                        Some(format!(
                            "{tid}: {}",
                            taskflow_proto::clip_anchor_chars_budget(sum, 60)
                        ))
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    let t2_line = taskflow_proto::format_t2_memory_anchor_line(
        tw.t2,
        &manifest.tier2_index_files,
        &manifest.pinned_t2_notes,
        &recent_items,
        t2_budget,
    );

    let mut lines = vec![header.to_string(), t0_line];
    if let Some(pol_line) = t0_policy_line {
        lines.push(pol_line);
    }
    if let Some(t1) = t1_line {
        lines.push(t1);
    }
    lines.push(t2_line);
    lines.push(footer);

    let full = lines.join("\n");
    (
        if full.chars().count() <= total_budget {
            full
        } else {
            clip_chars(&full, total_budget)
        },
        total_budget,
    )
}

// ---------------------------------------------------------------------------
// Public preview & apply entrypoints
// ---------------------------------------------------------------------------

async fn collect_extra_secrets(repo: &TaskFlowRepo, ws_id: &str) -> Vec<String> {
    let mut extra_secrets: Vec<String> = repo
        .build_workspace_resources_payload(ws_id)
        .await
        .map(|p| {
            p.redaction_secrets
                .into_iter()
                .map(|e| e.value)
                .filter(|v| v.trim().chars().count() >= 4)
                .collect()
        })
        .unwrap_or_default();
    let orch = repo.derive_orchestrator_token(ws_id);
    let orch_trimmed = orch.trim();
    if orch_trimmed.chars().count() >= 4 {
        extra_secrets.push(orch_trimmed.to_string());
    }
    extra_secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    extra_secrets.dedup();
    extra_secrets
}

fn collect_repo_mounts(ws: &Workspace) -> Vec<(String, String)> {
    ws.process_data_store
        .as_ref()
        .filter(|p| p.enabled && p.is_multi_repo())
        .map(|p| {
            p.effective_repos()
                .into_iter()
                .map(|r| {
                    (
                        r.repo_id.clone(),
                        normalize_scan_rel_path(&r.effective_mount_path()),
                    )
                })
                .filter(|(_, m)| !m.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn collect_readonly_mounts(ws: &Workspace) -> HashSet<String> {
    ws.process_data_store
        .as_ref()
        .filter(|p| p.enabled && p.is_multi_repo())
        .map(|p| {
            p.effective_repos()
                .into_iter()
                .filter(|r| !r.enabled || r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull)
                .map(|r| {
                    normalize_scan_rel_path(&r.effective_mount_path())
                        .trim_end_matches('/')
                        .to_ascii_lowercase()
                })
                .filter(|m| !m.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn collect_multi_repo_heads(ws: &Workspace) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    if let Some(ref pds) = ws.process_data_store
        && pds.enabled
        && pds.is_multi_repo()
    {
        for st in &ws.data_repos_state {
            if let Some(ref sha) = st.head_sha
                && !sha.trim().is_empty()
            {
                out.insert(st.repo_id.to_ascii_lowercase(), sha.trim().to_string());
            }
        }
    } else if let Some(ref sha) = ws.data_repo_head_sha
        && !sha.trim().is_empty()
    {
        out.insert("default".to_string(), sha.trim().to_string());
    }
    out
}

fn extract_guard_runs_from_item(it: &TaskItem) -> Vec<GuardRunEvidence> {
    if !it.guard_runs.is_empty() {
        return it.guard_runs.clone();
    }
    let Some(val) = it.structured_outcome.as_ref() else {
        return Vec::new();
    };
    let arr_opt = val
        .get("guard_runs")
        .or_else(|| val.get("latest_guard_runs"))
        .and_then(Value::as_array);
    let Some(arr) = arr_opt else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|v| serde_json::from_value::<GuardRunEvidence>(v.clone()).ok())
        .collect()
}

#[derive(Debug, Default)]
struct WritableFrontendProbe {
    probed: bool,
    subpaths: HashSet<String>,
}

async fn probe_writable_frontend_dir(
    s: &HttpState,
    node_id: &str,
    url_path: &str,
    work_dir: &str,
    repo_mount: Option<&str>,
    out: &mut WritableFrontendProbe,
) {
    let fe_dir = match repo_mount {
        Some(m) => format!("{m}/frontend"),
        None => "frontend".to_string(),
    };
    let fe_query = vec![
        ("scope", "data".to_string()),
        ("dir", fe_dir.clone()),
        ("recursive", "false".to_string()),
        ("include_hidden", "false".to_string()),
        ("work_dir", work_dir.to_string()),
        ("limit", "100".to_string()),
    ];
    let AgentFetchOutcome::Ok(fe_tree) =
        fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
            s, node_id, url_path, &fe_query, true,
        )
        .await
    else {
        return;
    };
    out.probed = true;
    let mut has_tests_dir = false;
    let mut has_src_dir = false;
    for ent in fe_tree.entries {
        let name_low = ent
            .name
            .trim()
            .trim_end_matches(['/', '\\'])
            .to_ascii_lowercase();
        if name_low.is_empty() {
            continue;
        }
        if ent.is_dir {
            if name_low == "tests" {
                has_tests_dir = true;
            } else if name_low == "src" {
                has_src_dir = true;
            }
        } else {
            out.subpaths.insert(format!("frontend/{name_low}"));
        }
    }
    for (present, sub_name) in [(has_tests_dir, "tests"), (has_src_dir, "src")] {
        if !present {
            continue;
        }
        let sub_query = vec![
            ("scope", "data".to_string()),
            ("dir", format!("{fe_dir}/{sub_name}")),
            ("recursive", "false".to_string()),
            ("include_hidden", "false".to_string()),
            ("work_dir", work_dir.to_string()),
            ("limit", "50".to_string()),
        ];
        if let AgentFetchOutcome::Ok(sub_tree) = fetch_agent_json_with_fallback::<
            WorkspaceFileTreeResponse,
        >(s, node_id, url_path, &sub_query, true)
        .await
        {
            for ent in sub_tree.entries {
                if ent.is_dir {
                    continue;
                }
                let name_low = ent
                    .name
                    .trim()
                    .trim_end_matches(['/', '\\'])
                    .to_ascii_lowercase();
                if !name_low.is_empty() {
                    out.subpaths
                        .insert(format!("frontend/{sub_name}/{name_low}"));
                }
            }
        }
    }
}

fn marker_present(
    raw_marker: &str,
    writable_markers: &HashSet<String>,
    data_files: &BTreeMap<String, u64>,
    fe_probe: &WritableFrontendProbe,
) -> bool {
    let norm = raw_marker
        .trim()
        .replace('\\', "/")
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    if norm.is_empty() {
        return true;
    }
    if !norm.contains('/') {
        return writable_markers.contains(&norm);
    }
    if norm.starts_with("frontend/") && fe_probe.probed {
        return fe_probe.subpaths.contains(&norm);
    }
    let suffix = format!("/{norm}");
    if data_files.keys().any(|p| {
        let k = normalize_manifest_rel_key(p);
        k == norm || k.ends_with(&suffix)
    }) {
        return true;
    }
    let top = norm.split('/').next().unwrap_or("");
    !top.is_empty() && writable_markers.contains(top)
}

fn guard_platforms_overlap(a: &[String], b: &[String]) -> bool {
    let norm = |list: &[String]| -> Option<HashSet<String>> {
        let mut set = HashSet::new();
        for raw in list {
            let p = raw.trim().to_ascii_lowercase();
            if p.is_empty() {
                continue;
            }
            if p == "*" || p == "all" {
                return None;
            }
            set.insert(p);
        }
        if set.is_empty() { None } else { Some(set) }
    };
    match (norm(a), norm(b)) {
        (None, _) | (_, None) => true,
        (Some(sa), Some(sb)) => sa.iter().any(|p| sb.contains(p)),
    }
}

fn parse_repo_selector_parts(raw: Option<&str>) -> (Vec<String>, Vec<String>) {
    let mut includes = Vec::new();
    let mut excludes = Vec::new();
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty() && *s != "*") else {
        return (includes, excludes);
    };
    for part in trimmed.split(',') {
        let item = part.trim();
        if item.is_empty() {
            continue;
        }
        if let Some(rest) = item.strip_prefix('!') {
            let pat = rest
                .trim()
                .replace('\\', "/")
                .trim_matches('/')
                .to_ascii_lowercase();
            if !pat.is_empty() {
                excludes.push(pat);
            }
        } else {
            let pat = item
                .replace('\\', "/")
                .trim_matches('/')
                .to_ascii_lowercase();
            if !pat.is_empty() {
                includes.push(pat);
            }
        }
    }
    (includes, excludes)
}

fn selector_glob_patterns_overlap(a: &str, b: &str) -> bool {
    if a == b || a == "*" || b == "*" {
        return true;
    }
    let a_has_wild = a.contains('*');
    let b_has_wild = b.contains('*');
    match (a_has_wild, b_has_wild) {
        (false, false) => a == b,
        (true, false) => taskflow_proto::repo_selector_matches(a, b, b),
        (false, true) => taskflow_proto::repo_selector_matches(b, a, a),
        (true, true) => {
            let ap = a.split('*').next().unwrap_or("");
            let bp = b.split('*').next().unwrap_or("");
            ap.starts_with(bp) || bp.starts_with(ap)
        }
    }
}

fn selector_excludes_all_of(excludes: &[String], target_inc: &str) -> bool {
    if target_inc.contains('*') {
        excludes.iter().any(|ex| ex == target_inc || ex == "*")
    } else {
        excludes
            .iter()
            .any(|ex| taskflow_proto::repo_selector_matches(ex, target_inc, target_inc))
    }
}

fn repo_selectors_overlap(scope: GuardCwdScope, raw_a: Option<&str>, raw_b: Option<&str>) -> bool {
    if scope != GuardCwdScope::DataRepo {
        return true;
    }
    let (inc_a, exc_a) = parse_repo_selector_parts(raw_a);
    let (inc_b, exc_b) = parse_repo_selector_parts(raw_b);
    match (inc_a.is_empty(), inc_b.is_empty()) {
        (true, true) => !(exc_a.iter().any(|e| e == "*") || exc_b.iter().any(|e| e == "*")),
        (true, false) => inc_b.iter().any(|ib| !selector_excludes_all_of(&exc_a, ib)),
        (false, true) => inc_a.iter().any(|ia| !selector_excludes_all_of(&exc_b, ia)),
        (false, false) => inc_a.iter().any(|ia| {
            !selector_excludes_all_of(&exc_b, ia)
                && inc_b.iter().any(|ib| {
                    !selector_excludes_all_of(&exc_a, ib) && selector_glob_patterns_overlap(ia, ib)
                })
        }),
    }
}

pub(crate) fn find_duplicate_guard_command_groups(
    rules: &[taskflow_proto::EffectiveGuardRule],
) -> Vec<(GuardCwdScope, String, Vec<String>)> {
    let mut buckets: BTreeMap<
        (u8, String),
        (GuardCwdScope, Vec<&taskflow_proto::EffectiveGuardRule>),
    > = BTreeMap::new();
    for rule in rules {
        if !rule.auto_run {
            continue;
        }
        let norm_cmd = normalize_guard_command_for_dedup(&rule.command);
        if norm_cmd.is_empty() {
            continue;
        }
        let scope_ord = match rule.cwd_scope {
            GuardCwdScope::DataRoot => 0,
            GuardCwdScope::DataRepo => 1,
            GuardCwdScope::Workspace => 2,
        };
        buckets
            .entry((scope_ord, norm_cmd))
            .or_insert_with(|| (rule.cwd_scope, Vec::new()))
            .1
            .push(rule);
    }
    let mut groups = Vec::new();
    for ((_, norm_cmd), (scope, list)) in buckets {
        let n = list.len();
        if n < 2 {
            continue;
        }
        let mut visited = vec![false; n];
        for start in 0..n {
            if visited[start] {
                continue;
            }
            let mut stack = vec![start];
            visited[start] = true;
            let mut comp = Vec::new();
            while let Some(i) = stack.pop() {
                comp.push(i);
                for j in 0..n {
                    if visited[j] {
                        continue;
                    }
                    if guard_platforms_overlap(&list[i].platforms, &list[j].platforms)
                        && repo_selectors_overlap(
                            scope,
                            list[i].repo_selector.as_deref(),
                            list[j].repo_selector.as_deref(),
                        )
                    {
                        visited[j] = true;
                        stack.push(j);
                    }
                }
            }
            if comp.len() >= 2 {
                comp.sort_unstable();
                let ids = comp.into_iter().map(|i| list[i].rule_id.clone()).collect();
                groups.push((scope, norm_cmd.clone(), ids));
            }
        }
    }
    groups
}

fn normalize_guard_command_for_dedup(cmd: &str) -> String {
    let collapsed = cmd
        .split_whitespace()
        .filter(|tok| *tok != "--no-print-directory")
        .collect::<Vec<_>>()
        .join(" ");
    collapsed.to_ascii_lowercase()
}

fn rule_is_language_specific_data_repo(rule: &taskflow_proto::EffectiveGuardRule) -> bool {
    if rule.cwd_scope != GuardCwdScope::DataRepo {
        return false;
    }
    let cmd_low = rule.command.to_ascii_lowercase();
    let globs_low: Vec<String> = rule
        .file_globs
        .iter()
        .map(|g| g.to_ascii_lowercase())
        .collect();
    let glob_hits = globs_low.iter().any(|g| {
        [
            ".go",
            "go.mod",
            "makefile",
            ".rs",
            "cargo.toml",
            "package.json",
        ]
        .iter()
        .any(|p| g.contains(p))
    });
    let cmd_hits = [
        "go test",
        "go vet",
        "make test",
        "cargo ",
        "npm ",
        "yarn ",
        "pnpm ",
    ]
    .iter()
    .any(|p| cmd_low.contains(p));
    glob_hits || cmd_hits
}

fn diagnose_readonly_stack_profile_bindings(
    gov_policy: Option<&EffectiveGovernancePolicy>,
    writable_markers: &HashSet<String>,
    readonly_mounts: &HashSet<String>,
    data_files: &BTreeMap<String, u64>,
    writable_frontend_probe: &WritableFrontendProbe,
) -> Vec<GovernanceDiagnosticItem> {
    let Some(pol) = gov_policy else {
        return Vec::new();
    };
    let ro_prefixes: Vec<String> = readonly_mounts
        .iter()
        .map(|ro| {
            normalize_scan_rel_path(ro)
                .trim_end_matches('/')
                .to_ascii_lowercase()
        })
        .filter(|s| !s.is_empty())
        .collect();
    if ro_prefixes.is_empty() {
        return Vec::new();
    }
    let writable_data_files: BTreeMap<String, u64> = data_files
        .iter()
        .filter(|(p, _)| {
            let k = normalize_manifest_rel_key(p);
            !ro_prefixes
                .iter()
                .any(|ro| k == *ro || k.starts_with(&format!("{ro}/")))
        })
        .map(|(p, sz)| (p.clone(), *sz))
        .collect();

    #[derive(Default)]
    struct ProfileRoAgg {
        display_slug: String,
        any_hits_writable: bool,
        any_hits_readonly: bool,
        first_ro_rule_id: Option<String>,
        readonly_markers: Vec<String>,
        seen_markers: HashSet<String>,
    }

    let mut slug_order: Vec<String> = Vec::new();
    let mut by_slug: HashMap<String, ProfileRoAgg> = HashMap::new();
    for rule in &pol.guard_rules {
        if rule.cwd_scope != GuardCwdScope::DataRepo || rule.repo_marker_files.is_empty() {
            continue;
        }
        let slug_low = rule.source_profile_slug.trim().to_ascii_lowercase();
        if slug_low.is_empty() {
            continue;
        }
        let agg = by_slug.entry(slug_low.clone()).or_insert_with(|| {
            slug_order.push(slug_low.clone());
            ProfileRoAgg {
                display_slug: rule.source_profile_slug.clone(),
                ..Default::default()
            }
        });
        let hits_writable = rule.repo_marker_files.iter().any(|m| {
            marker_present(
                m,
                writable_markers,
                &writable_data_files,
                writable_frontend_probe,
            )
        });
        if hits_writable {
            agg.any_hits_writable = true;
            continue;
        }
        let hits_readonly = ro_prefixes.iter().any(|ro| {
            rule.repo_marker_files.iter().any(|m| {
                let m_low = m
                    .trim()
                    .replace('\\', "/")
                    .trim_start_matches("./")
                    .trim_end_matches('/')
                    .to_ascii_lowercase();
                if m_low.is_empty() {
                    return false;
                }
                let ro_exact = format!("{ro}/{m_low}");
                let ro_dir = format!("{ro_exact}/");
                data_files.keys().any(|p| {
                    let k = normalize_manifest_rel_key(p);
                    k == ro_exact || k.starts_with(&ro_dir)
                })
            })
        });
        if hits_readonly {
            agg.any_hits_readonly = true;
            if agg.first_ro_rule_id.is_none() {
                agg.first_ro_rule_id = Some(rule.rule_id.clone());
            }
            for m in &rule.repo_marker_files {
                let ml = m.trim().to_ascii_lowercase();
                if !ml.is_empty() && agg.seen_markers.insert(ml) {
                    agg.readonly_markers.push(m.clone());
                }
            }
        }
    }

    let mut diags = Vec::new();
    for slug_low in slug_order {
        let Some(agg) = by_slug.get(&slug_low) else {
            continue;
        };
        if !agg.any_hits_writable && agg.any_hits_readonly {
            diags.push(GovernanceDiagnosticItem {
                code: "READONLY_STACK_PROFILE_BOUND".into(),
                severity: "WARN".into(),
                profile_id: Some(agg.display_slug.clone()),
                rule_id: agg.first_ro_rule_id.clone(),
                summary: format!(
                    "规程 `{}` 仅命中 READ_ONLY_PULL 只读依赖仓",
                    agg.display_slug
                ),
                detail: format!(
                    "规程 `{}` 的 marker {:?} 在全部可写子仓中 0 命中，仅存在于只读依赖仓。",
                    agg.display_slug, agg.readonly_markers
                ),
                suggested_action: Some(
                    "建议解绑该技术栈规程，或通过 repo_selector 显式限定目标可写子仓".into(),
                ),
                current_timeout_secs: None,
            });
        }
    }
    diags
}

fn diagnose_governance_rules_deterministic(
    gov_policy: Option<&EffectiveGovernancePolicy>,
    writable_markers: &HashSet<String>,
    writable_marker_repos: &HashMap<String, Vec<String>>,
    data_files: &BTreeMap<String, u64>,
    fe_probe: &WritableFrontendProbe,
    recent_items: &[TaskItem],
) -> Vec<GovernanceDiagnosticItem> {
    #[derive(Default, Clone, Copy)]
    struct RuleDiagStats {
        total: usize,
        skipped_no_match: usize,
        marker_mismatch_skips: usize,
        no_changed_files_skips: usize,
        unknown_skips: usize,
        timed_out: usize,
        missing_tool: usize,
    }
    let mut diags = Vec::new();
    let mut stats_by_rule: HashMap<String, RuleDiagStats> = HashMap::new();
    let mut durations_by_rule: HashMap<String, Vec<u64>> = HashMap::new();
    let mut missing_manifest_fail_by_rule: HashMap<String, (usize, String)> = HashMap::new();
    let mut sample_infra_tail: HashMap<String, String> = HashMap::new();
    let multi_repo_detected = {
        let mut repos = HashSet::new();
        for list in writable_marker_repos.values() {
            for r in list {
                let norm = r.trim().to_ascii_lowercase();
                if !norm.is_empty() {
                    repos.insert(norm);
                }
            }
        }
        repos.len() > 1
    };
    let current_fp_by_rule: HashMap<String, String> = gov_policy
        .map(|pol| {
            pol.guard_rules
                .iter()
                .map(|r| (r.rule_id.trim().to_ascii_lowercase(), r.spec_fingerprint()))
                .collect()
        })
        .unwrap_or_default();
    for it in recent_items.iter().take(10) {
        for g in extract_guard_runs_from_item(it) {
            let key = g.rule_id.trim().to_ascii_lowercase();
            if let Some(run_fp) = g
                .rule_fingerprint
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && let Some(cur_fp) = current_fp_by_rule.get(&key)
                && run_fp != cur_fp
            {
                continue;
            }
            let entry = stats_by_rule.entry(key.clone()).or_default();
            entry.total += 1;
            if g.status == GuardRunStatus::SkippedNoMatch {
                entry.skipped_no_match += 1;
                let eff_reason = g.skip_reason.or_else(|| {
                    taskflow_proto::GuardSkipReason::infer_from_output_tail(&g.output_tail_redacted)
                });
                match eff_reason {
                    Some(taskflow_proto::GuardSkipReason::MarkerMismatch) => {
                        entry.marker_mismatch_skips += 1;
                    }
                    Some(taskflow_proto::GuardSkipReason::NoChangedFiles) => {
                        entry.no_changed_files_skips += 1;
                    }
                    Some(
                        taskflow_proto::GuardSkipReason::NoAffectedTarget
                        | taskflow_proto::GuardSkipReason::ReadOnlyRepo
                        | taskflow_proto::GuardSkipReason::DataStoreUnavailable,
                    ) => {}
                    None | Some(taskflow_proto::GuardSkipReason::Other) => {
                        entry.unknown_skips += 1;
                    }
                }
            }
            if matches!(
                g.status,
                GuardRunStatus::Passed | GuardRunStatus::Failed | GuardRunStatus::TimedOut
            ) && g.duration_ms > 0
            {
                durations_by_rule
                    .entry(key.clone())
                    .or_default()
                    .push(g.duration_ms);
            }
            if g.status == GuardRunStatus::TimedOut {
                entry.timed_out += 1;
                sample_infra_tail
                    .entry(key.clone())
                    .or_insert_with(|| clip_chars(&g.output_tail_redacted, 160));
            }
            let tail_low = g.output_tail_redacted.to_ascii_lowercase();
            if tail_low.contains("[missing_tool:")
                || (tail_low.contains("spawnsync") && tail_low.contains("enoent"))
            {
                entry.missing_tool += 1;
                sample_infra_tail
                    .entry(key.clone())
                    .or_insert_with(|| clip_chars(&g.output_tail_redacted, 160));
            }
            if matches!(g.status, GuardRunStatus::Failed | GuardRunStatus::Error)
                && (tail_low.contains("could not find `cargo.toml`")
                    || tail_low.contains("could not find 'cargo.toml'")
                    || tail_low.contains("no rule to make target")
                    || tail_low.contains("go.mod file not found"))
            {
                let mm = missing_manifest_fail_by_rule
                    .entry(key)
                    .or_insert_with(|| (0, clip_chars(&g.output_tail_redacted, 160)));
                mm.0 += 1;
            }
        }
    }

    if let Some(pol) = gov_policy {
        let mut seen_diag = HashSet::new();
        for rule in &pol.guard_rules {
            let rid_low = rule.rule_id.trim().to_ascii_lowercase();
            let st = stats_by_rule.get(&rid_low).copied().unwrap_or_default();

            if rule.auto_run
                && rule.cwd_scope == GuardCwdScope::DataRepo
                && rule.file_globs.is_empty()
                && seen_diag.insert(format!("empty_globs:{rid_low}"))
            {
                diags.push(GovernanceDiagnosticItem {
                    code: "EMPTY_FILE_GLOBS_GUARD".into(),
                    severity: "WARN".into(),
                    profile_id: Some(rule.source_profile_slug.clone()),
                    rule_id: Some(rule.rule_id.clone()),
                    summary: format!("规程 `{}` 未配置 file_globs", rule.rule_id),
                    detail: "启用自动执行的 DATA_REPO 规则未配置 file_globs，每轮将在全部可写仓无条件执行，易导致超时与冗余耗时。".into(),
                    suggested_action: Some("建议补充 file_globs 与 repo_marker_files，或配置 repo_selector 收窄触发范围".into()),
                    current_timeout_secs: None,
                });
            }
            if multi_repo_detected
                && rule.auto_run
                && rule.repo_marker_files.is_empty()
                && rule_is_language_specific_data_repo(rule)
                && seen_diag.insert(format!("missing_marker:{rid_low}"))
            {
                diags.push(GovernanceDiagnosticItem {
                    code: "MISSING_REPO_MARKER_FILES".into(),
                    severity: "WARN".into(),
                    profile_id: Some(rule.source_profile_slug.clone()),
                    rule_id: Some(rule.rule_id.clone()),
                    summary: format!("多仓规则 `{}` 缺少 repo_marker_files", rule.rule_id),
                    detail: "该规则匹配特定语言/构建工具，但未声明 repo_marker_files，在多仓混合工作区易误命中无关子仓。".into(),
                    suggested_action: Some("建议补充 repo_marker_files（如 [\"go.mod\", \"Makefile\"] / [\"Cargo.toml\"] / [\"package.json\"]）".into()),
                    current_timeout_secs: None,
                });
            }

            let marker_missing =
                if !writable_markers.is_empty() && !rule.repo_marker_files.is_empty() {
                    !rule
                        .repo_marker_files
                        .iter()
                        .any(|m| marker_present(m, writable_markers, data_files, fe_probe))
                } else {
                    false
                };
            let root_pkg_mismatch = !writable_markers.contains("frontend")
                && (writable_markers.contains("package.json")
                    || writable_markers.contains("astro.config.mjs")
                    || writable_markers.contains("astro.config.ts")
                    || writable_markers.contains("astro.config.mts")
                    || writable_markers.contains("vite.config.ts")
                    || writable_markers.contains("vite.config.js")
                    || writable_markers.contains("next.config.mjs")
                    || writable_markers.contains("next.config.js"));
            let has_writable_fe_pkg_json = fe_probe.subpaths.contains("frontend/package.json")
                || data_files.keys().any(|p| {
                    let norm = normalize_manifest_rel_key(p);
                    norm == "frontend/package.json" || norm.ends_with("/frontend/package.json")
                });
            let has_writable_fe_run_mjs = fe_probe.subpaths.contains("frontend/tests/run.mjs")
                || data_files.keys().any(|p| {
                    let norm = normalize_manifest_rel_key(p);
                    norm == "frontend/tests/run.mjs" || norm.ends_with("/frontend/tests/run.mjs")
                });
            let frontend_pkg_mismatch = has_writable_fe_pkg_json && !has_writable_fe_run_mjs;
            let is_fe_zero_build_mismatch = !writable_markers.is_empty()
                && rule
                    .source_profile_slug
                    .eq_ignore_ascii_case("frontend-web")
                && (root_pkg_mismatch || frontend_pkg_mismatch);
            let marker_verified_present = !marker_missing
                && !rule.repo_marker_files.is_empty()
                && !writable_markers.is_empty();
            let always_skipped = st.marker_mismatch_skips >= 3
                || (st.total >= 3
                    && st.skipped_no_match == st.total
                    && (st.marker_mismatch_skips + st.unknown_skips > 0
                        || (!marker_verified_present && st.no_changed_files_skips > 0)));
            if (marker_missing || is_fe_zero_build_mismatch || always_skipped)
                && seen_diag.insert(format!("skip:{rid_low}"))
            {
                let detail = if is_fe_zero_build_mismatch && frontend_pkg_mismatch {
                    "当前可写仓库虽含 frontend/ 目录，但存在 frontend/package.json 且缺少零构建测试入口 frontend/tests/run.mjs。".to_string()
                } else if is_fe_zero_build_mismatch {
                    "当前可写仓库不含零构建 frontend/ 原生目录，但存在 package.json/Astro/Vite/Next 工程标记。".to_string()
                } else if marker_missing {
                    format!(
                        "规则要求 marker {:?}，但在当前可写仓根标记 {:?} 中均未检测到。",
                        rule.repo_marker_files,
                        writable_markers.iter().take(8).collect::<Vec<_>>()
                    )
                } else if st.marker_mismatch_skips > 0 {
                    format!(
                        "近期出现 {} 次 MARKER_MISMATCH 跳过（总跳过 {}/{}）。",
                        st.marker_mismatch_skips, st.skipped_no_match, st.total
                    )
                } else {
                    format!(
                        "近 {} 轮执行全部为 SKIPPED_NO_MATCH（100% 未命中）。",
                        st.total
                    )
                };
                let suggested_action = if is_fe_zero_build_mismatch {
                    "推荐解绑 `frontend-web` 并改绑 `node-web-project`（或匹配实际技术栈的规程）"
                } else {
                    "请核对绑定 Profile 或补充正确的 repo_marker_files / file_globs"
                };
                diags.push(GovernanceDiagnosticItem {
                    code: "RULE_ALWAYS_SKIPPED_MARKER_MISMATCH".into(),
                    severity: "WARN".into(),
                    profile_id: Some(rule.source_profile_slug.clone()),
                    rule_id: Some(rule.rule_id.clone()),
                    summary: format!("规程 `{}` 疑似与当前仓库结构失配", rule.rule_id),
                    detail,
                    suggested_action: Some(suggested_action.into()),
                    current_timeout_secs: None,
                });
            }

            if (st.timed_out > 0 || st.missing_tool > 0)
                && seen_diag.insert(format!("infra:{rid_low}"))
            {
                let sample = sample_infra_tail.get(&rid_low).cloned().unwrap_or_default();
                diags.push(GovernanceDiagnosticItem {
                    code: "INFRA_TOOL_OR_TIMEOUT_LOOP".into(),
                    severity: "ERROR".into(),
                    profile_id: Some(rule.source_profile_slug.clone()),
                    rule_id: Some(rule.rule_id.clone()),
                    summary: format!(
                        "规程 `{}` 近期出现 {} 次超时 / {} 次缺工具故障",
                        rule.rule_id, st.timed_out, st.missing_tool
                    ),
                    detail: if sample.is_empty() {
                        "该类失败属于宿主机环境或重型构建超时，已建议拆分 test/build 并触发 GuardAutoFix 熔断。"
                            .into()
                    } else {
                        sample
                    },
                    suggested_action: Some(
                        "检查宿主 PATH 工具链（如 yarn/pnpm）或将重型构建拆分为 ADVISORY 规则"
                            .into(),
                    ),
                    current_timeout_secs: None,
                });
            }

            let mm_stat = missing_manifest_fail_by_rule.get(&rid_low);
            let mm_count = mm_stat.map(|(c, _)| *c).unwrap_or(0);
            let unguarded_multi_repo_rule = multi_repo_detected
                && rule.cwd_scope == GuardCwdScope::DataRepo
                && rule.file_globs.is_empty()
                && rule.repo_marker_files.is_empty()
                && rule
                    .repo_selector
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or("")
                    .is_empty();
            if (mm_count >= 2 || unguarded_multi_repo_rule)
                && seen_diag.insert(format!("overbroad:{rid_low}"))
            {
                let detail = if mm_count >= 2 {
                    format!(
                        "规则近期在 {mm_count} 次执行中报缺失构建入口/目标（样本：{}）。",
                        mm_stat.map(|(_, s)| s.as_str()).unwrap_or("")
                    )
                } else {
                    "多仓 DATA_REPO 规则未配置 file_globs、repo_marker_files 或 repo_selector，易扇出误报。"
                        .to_string()
                };
                diags.push(GovernanceDiagnosticItem {
                    code: "RULE_OVERBROAD_MULTI_REPO_FANOUT".into(),
                    severity: "WARN".into(),
                    profile_id: Some(rule.source_profile_slug.clone()),
                    rule_id: Some(rule.rule_id.clone()),
                    summary: format!("规程 `{}` 存在多仓扇出或缺失入口文件误报风险", rule.rule_id),
                    detail,
                    suggested_action: Some(
                        "请补充 file_globs 与 repo_marker_files（或 repo_selector），或改绑内置栈规程（如 rust-workspace / go-* / node-web-project）".into(),
                    ),
                    current_timeout_secs: None,
                });
            }

            if let Some(durs_raw) = durations_by_rule.get(&rid_low)
                && durs_raw.len() >= 2
            {
                let mut durs = durs_raw.clone();
                durs.sort_unstable();
                let median_ms = durs[durs.len() / 2];
                let timeout_ms_threshold = rule.timeout_secs.saturating_mul(750);
                if (median_ms >= 90_000 || median_ms >= timeout_ms_threshold)
                    && seen_diag.insert(format!("heavy:{rid_low}"))
                {
                    let median_secs = (median_ms as f64) / 1000.0;
                    diags.push(GovernanceDiagnosticItem {
                        code: "GUARD_HEAVY_DURATION_WARNING".into(),
                        severity: "INFO".into(),
                        profile_id: Some(rule.source_profile_slug.clone()),
                        rule_id: Some(rule.rule_id.clone()),
                        summary: format!(
                            "门禁 `{}` 近期耗时偏重（中位数 {:.1}s / 上限 {}s）",
                            rule.rule_id, median_secs, rule.timeout_secs
                        ),
                        detail: format!(
                            "近 {} 次有效执行中位数约 {:.1}s，已达到重型耗时提示阈值（>= 90s 或 >= timeout_secs 的 75%）。",
                            durs.len(),
                            median_secs
                        ),
                        suggested_action: Some(
                            "可按需上调 timeout_secs（最高 600s），或收窄 file_globs / 拆分为独立轻重检查以降低多仓轮次耗时".into(),
                        ),
                        current_timeout_secs: Some(rule.timeout_secs.min(u32::MAX as u64) as u32),
                    });
                }
            }
        }
        for (scope, norm_cmd, rule_ids) in find_duplicate_guard_command_groups(&pol.guard_rules) {
            if seen_diag.insert(format!(
                "dup_cmd:{}:{norm_cmd}:{}",
                scope.as_str(),
                rule_ids.join(",")
            )) {
                diags.push(GovernanceDiagnosticItem {
                    code: "DUPLICATE_GUARD_COMMAND".into(),
                    severity: "WARN".into(),
                    profile_id: None,
                    rule_id: rule_ids.first().cloned(),
                    summary: format!("检测到重复门禁命令（{} 条规则）", rule_ids.len()),
                    detail: format!(
                        "规则 {:?} 使用了相同的归一化命令 `{}`，可能在同一轮次重复执行。",
                        rule_ids, norm_cmd
                    ),
                    suggested_action: Some(
                        "建议删除工作区级冗余自定义规则或禁用重叠内置规则".into(),
                    ),
                    current_timeout_secs: None,
                });
            }
        }
    }

    // Check stack marker files present without any matching guard rule.
    if !writable_markers.is_empty() {
        let rules = gov_policy.map(|p| p.guard_rules.as_slice()).unwrap_or(&[]);
        for (marker, label) in [
            ("cargo.toml", "Rust (Cargo.toml)"),
            ("package.json", "Node/Web (package.json)"),
            ("go.mod", "Go (go.mod)"),
        ] {
            if writable_markers.contains(marker) {
                let covered = rules.iter().any(|r| {
                    let marker_hit = r
                        .repo_marker_files
                        .iter()
                        .any(|m| m.eq_ignore_ascii_case(marker));
                    let cmd_low = r.command.to_ascii_lowercase();
                    let rid_low = r.rule_id.to_ascii_lowercase();
                    let slug_low = r.source_profile_slug.to_ascii_lowercase();
                    let globs_low: Vec<String> = r
                        .file_globs
                        .iter()
                        .map(|g| g.to_ascii_lowercase())
                        .collect();
                    let rid_has_token = |tok: &str| rid_low.split(['-', '_']).any(|seg| seg == tok);
                    let slug_has_token =
                        |tok: &str| slug_low.split(['-', '_']).any(|seg| seg == tok);
                    let slug_or_rid_has_token =
                        |tok: &str| rid_has_token(tok) || slug_has_token(tok);
                    match marker {
                        "cargo.toml" => {
                            marker_hit
                                || globs_low
                                    .iter()
                                    .any(|g| g.contains(".rs") || g.contains("cargo.toml"))
                                || cmd_low.contains("cargo")
                                || cmd_low.contains("rustc")
                                || slug_or_rid_has_token("rust")
                                || slug_or_rid_has_token("cargo")
                        }
                        "package.json" => {
                            let is_pure_go_or_rust_globs = !globs_low.is_empty()
                                && globs_low.iter().all(|g| {
                                    g.contains(".go")
                                        || g.contains("go.mod")
                                        || g.contains("go.sum")
                                        || g.contains(".rs")
                                        || g.contains("cargo.toml")
                                        || g == "makefile"
                                        || g.ends_with("/makefile")
                                });
                            marker_hit
                                || globs_low.iter().any(|g| {
                                    [
                                        "package.json",
                                        ".js",
                                        ".mjs",
                                        ".cjs",
                                        ".ts",
                                        ".tsx",
                                        ".jsx",
                                        ".vue",
                                        ".astro",
                                        "web/",
                                        "frontend/",
                                    ]
                                    .iter()
                                    .any(|pat| g.contains(pat))
                                        || g == "web"
                                        || g == "frontend"
                                })
                                || ["node", "npm", "pnpm", "yarn"]
                                    .iter()
                                    .any(|pat| cmd_low.contains(pat))
                                || [
                                    "node", "nodejs", "npm", "pnpm", "yarn", "frontend", "astro",
                                    "vite", "vue", "react", "next",
                                ]
                                .iter()
                                .any(|tok| slug_or_rid_has_token(tok))
                                || (rid_has_token("web") && !is_pure_go_or_rust_globs)
                        }
                        _ => {
                            marker_hit
                                || globs_low.iter().any(|g| {
                                    g.contains(".go")
                                        || g.contains("go.mod")
                                        || g.contains("go.sum")
                                })
                                || cmd_low.contains("go ")
                                || cmd_low.contains("gofmt")
                                || cmd_low.contains("golangci")
                                || slug_or_rid_has_token("go")
                                || slug_or_rid_has_token("golang")
                        }
                    }
                });
                if !covered {
                    let detail = match writable_marker_repos.get(marker) {
                        Some(repos) if !repos.is_empty() => {
                            let listed = repos
                                .iter()
                                .take(4)
                                .map(|r| format!("{}/", r.trim_end_matches('/')))
                                .collect::<Vec<_>>()
                                .join("、");
                            let suffix = if repos.len() > 4 { " 等" } else { "" };
                            let pretty_marker = match marker {
                                "cargo.toml" => "Cargo.toml",
                                "package.json" => "package.json",
                                _ => "go.mod",
                            };
                            format!(
                                "在可写仓 {listed}{suffix} 检测到 {pretty_marker}，但当前有效治理策略未包含对应技术栈的自动门禁规则。"
                            )
                        }
                        _ => "当前工作区有效治理策略未包含对应技术栈的自动门禁规则。".into(),
                    };
                    diags.push(GovernanceDiagnosticItem {
                        code: "STACK_PROFILE_UNBOUND".into(),
                        severity: "INFO".into(),
                        profile_id: None,
                        rule_id: None,
                        summary: format!("检测到 {label} 但未绑定匹配门禁规程"),
                        detail,
                        suggested_action: Some(
                            "建议前往工作区治理设置绑定对应技术栈 Profile".into(),
                        ),
                        current_timeout_secs: None,
                    });
                }
            }
        }
    }

    diags
}

pub(crate) async fn preview_workspace_context_refresh(
    s: &HttpState,
    ws_id: &str,
    req: ContextRefreshPreviewRequest,
) -> Result<ContextRefreshPreviewResponse, AppHttpError> {
    let (ws, node, can_live) = resolve_workspace_file_target(s, ws_id).await?;
    let wants_legacy_llm = req.mode.trim().eq_ignore_ascii_case("LLM");
    let (extra_secrets, all_items, gov_policy, latest_audit_job) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let extra_secrets = collect_extra_secrets(&lease, &ws.workspace_id).await;
        let all_items = lease.list_workspace_items(ws_id).await.unwrap_or_default();
        let gov_policy = lease
            .compile_effective_governance_policy(&ws.workspace_id)
            .await
            .ok()
            .flatten();
        let latest_audit_job = lease
            .get_latest_context_refresh_audit_job(&ws.workspace_id)
            .await
            .ok()
            .flatten()
            .map(Box::new);
        (extra_secrets, all_items, gov_policy, latest_audit_job)
    };
    let _ = extra_secrets;
    let mut all_items = all_items;
    let repo_mounts = collect_repo_mounts(&ws);
    let readonly_mounts = collect_readonly_mounts(&ws);
    let multi_repo_heads = collect_multi_repo_heads(&ws);
    let current_manifest = ws.context_manifest.clone().unwrap_or_default();
    let is_builtin_git = matches!(ws.git_source, GitRepoSource::BuiltinManaged { .. });
    all_items.retain(|it| {
        matches!(
            it.status,
            TaskItemStatus::Completed | TaskItemStatus::SessionIdle
        ) && !taskflow_proto::is_review_subsession_key(item_session_key(it))
            && (it.turn_harvest.is_some() || it.structured_outcome.is_some())
    });
    all_items.sort_by(|a, b| {
        item_activity_timestamp(b)
            .cmp(&item_activity_timestamp(a))
            .then_with(|| b.updated_at.cmp(&a.updated_at))
            .then_with(|| b.item_id.cmp(&a.item_id))
    });

    let mut warnings = Vec::new();
    if wants_legacy_llm {
        warnings.push(
            "无状态 HTTP LLM 预采样已退役，已自动回退为确定性 RULE 快检；请使用异步只读 ACP 深度巡检。"
                .into(),
        );
    }

    // Fast path: when caller only supplies an edited draft_manifest to re-render the
    // backend-authoritative anchor preview without rescanning files, return immediately.
    if let Some(ref draft_manifest) = req.draft_manifest {
        let mut safe_draft = draft_manifest.clone();
        if let Err(err) = taskflow_storage::validate_context_manifest(&safe_draft) {
            warnings.push(format!("草稿校验提示：{err}"));
            safe_draft = current_manifest.clone();
        }
        let shared_facts_opt = if is_builtin_git
            && let Ok(gl) = s.git_handle.acquire()
            && let Some(ref sha) = ws.head_commit_sha
            && let Ok(Some(ctx_bytes)) = gl
                .read_file_at_commit(&ws.workspace_id, sha, ".taskflow/context.json")
                .await
        {
            serde_json::from_slice::<WorkspaceContextFile>(&ctx_bytes)
                .ok()
                .map(|c| c.shared_facts)
        } else {
            None
        };
        let mut ws_for_preview = ws.clone();
        if let Some(ref draft_goal) = req.draft_common_goal {
            let trimmed = draft_goal.trim();
            if !trimmed.is_empty() {
                ws_for_preview.common_goal = trimmed.to_string();
            }
        }
        let (anchor_preview, anchor_preview_budget) = render_anchor_preview_for_manifest(
            &ws_for_preview,
            &safe_draft,
            gov_policy.as_ref(),
            shared_facts_opt.as_ref(),
        );
        return Ok(ContextRefreshPreviewResponse {
            workspace_id: ws.workspace_id,
            metadata_version: ws.metadata_version.max(1),
            workspace_status: ws.status,
            scan_source: "DRAFT_PREVIEW".into(),
            effective_mode: "RULE".into(),
            llm_available: false,
            llm_endpoint_label: None,
            data_repo_branch: ws.data_repo_branch,
            data_repo_head_sha: ws.data_repo_head_sha,
            multi_repo_heads,
            data_hotspots: vec![],
            common_goal: ws.common_goal,
            current_manifest,
            proposed_manifest: safe_draft,
            unassigned_docs: vec![],
            workspace_file_candidates: vec![],
            warnings,
            shared_context_hints: vec![],
            suggested_common_goal: None,
            llm_error_detail: None,
            anchor_preview,
            anchor_preview_budget,
            change_summary: vec![],
            dead_links: vec![],
            stale_doc_hints: vec![],
            governance_diagnostics: vec![],
            latest_audit_job,
            implicit_t3_docs_count: 0,
            scanned_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        });
    }

    let mut ws_files: BTreeMap<String, u64> = BTreeMap::new();
    let mut scan_source = "EMPTY".to_string();
    let mut ws_scan_truncated = false;
    let mut live_shared_facts_pending: Option<Value> = None;

    if can_live && let Some(ref n) = node {
        let url_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
        let query = vec![
            ("scope", "workspace".to_string()),
            ("recursive", "true".to_string()),
            ("include_hidden", "false".to_string()),
            ("hide_ignored", "true".to_string()),
            ("work_dir", ws.work_dir.clone()),
            ("limit", "2000".to_string()),
        ];
        match fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
            s,
            &n.node.node_id,
            &url_path,
            &query,
            true,
        )
        .await
        {
            AgentFetchOutcome::Ok(tree) => {
                scan_source = "LIVE_NODE".to_string();
                ws_scan_truncated = tree.truncated;
                if ws_scan_truncated {
                    warnings.push(
                        "在线工作区文件树已达扫描上限（truncated），已保守保留既有清单路径不清理。"
                            .into(),
                    );
                }
                for ent in tree.entries {
                    let norm_ent = normalize_scan_rel_path(&ent.path);
                    if !ent.is_dir && !norm_ent.is_empty() && !is_ignored_scan_path(&norm_ent) {
                        ws_files.insert(norm_ent, ent.size_bytes);
                    }
                }
            }
            AgentFetchOutcome::Fallback(reason) => {
                warnings.push(format!("在线节点目录扫描回退至 Git 快照：{reason}"));
            }
            AgentFetchOutcome::Fatal(err) => {
                tracing::warn!(
                    workspace_id = %ws.workspace_id,
                    error = %err.0,
                    "live workspace tree scan failed during context refresh preview"
                );
                warnings.push("在线节点文件树扫描失败，已降级使用 Git 快照。".into());
            }
        }

        let runtime_path = format!("/agent/v1/workspaces/{}/runtime", ws.workspace_id);
        let runtime_query = vec![("tail_lines", "1".to_string())];
        if let AgentFetchOutcome::Ok(snap) =
            fetch_agent_json_with_fallback::<HostedWorkspaceSnapshot>(
                s,
                &n.node.node_id,
                &runtime_path,
                &runtime_query,
                true,
            )
            .await
        {
            live_shared_facts_pending = snap.shared_facts_pending;
        }
    }

    let mut context_json: Option<WorkspaceContextFile> = None;
    if is_builtin_git
        && let Ok(gl) = s.git_handle.acquire()
        && let Some(ref sha) = ws.head_commit_sha
    {
        if scan_source != "LIVE_NODE"
            && let Ok(list) = gl.list_files_at_commit(&ws.workspace_id, sha).await
        {
            scan_source = "GIT_SNAPSHOT".to_string();
            for ent in list {
                let norm_ent = normalize_scan_rel_path(&ent.path);
                if !norm_ent.is_empty() && !is_ignored_scan_path(&norm_ent) {
                    ws_files.insert(norm_ent, ent.size_bytes);
                }
            }
        }
        if let Ok(Some(ctx_bytes)) = gl
            .read_file_at_commit(&ws.workspace_id, sha, ".taskflow/context.json")
            .await
        {
            context_json = serde_json::from_slice(&ctx_bytes).ok();
        }
    }

    if scan_source == "GIT_SNAPSHOT" {
        warnings.push("工作区当前离线或未绑定在线节点，已基于 BuiltinGit 最新快照盘点。".into());
    } else if scan_source == "EMPTY" {
        warnings.push("当前无法扫描工作区盘面，已保守保留既有清单路径。".into());
    }

    // Best-effort data repo topology, root markers & docs/ scan
    let pds_ref = ws.process_data_store.as_ref().filter(|c| c.enabled);
    let pds_is_multi_repo = pds_ref.is_some_and(|c| c.is_multi_repo());
    let mut data_files: BTreeMap<String, u64> = BTreeMap::new();
    let mut data_hotspots = Vec::new();
    let mut writable_markers: HashSet<String> = HashSet::new();
    let mut writable_marker_repos: HashMap<String, Vec<String>> = HashMap::new();
    let mut data_probed = false;
    let mut data_docs_probed = false;
    let mut single_data_docs_truncated = false;
    let mut probed_multi_docs_mounts: HashSet<String> = HashSet::new();

    let record_root_marker = |ent_name: &str, markers: &mut HashSet<String>| {
        let low = ent_name
            .trim()
            .trim_end_matches(['/', '\\'])
            .to_ascii_lowercase();
        if !low.is_empty() {
            markers.insert(low);
        }
    };

    let mut writable_frontend_probe = WritableFrontendProbe::default();
    if req.include_data_repo_signals
        && let Some(pds) = pds_ref
        && can_live
        && let Some(ref n) = node
    {
        let url_path = format!("/agent/v1/workspaces/{}/files/tree", ws.workspace_id);
        if pds.is_multi_repo() {
            let repos = pds.effective_repos();
            let per_repo_limit = (1200usize / repos.len().max(1)).clamp(100, 300);
            for repo in repos.into_iter().take(16) {
                let mount = normalize_scan_rel_path(&repo.effective_mount_path());
                if mount.is_empty() {
                    continue;
                }
                let is_writable =
                    repo.enabled && repo.sync_policy != DataRepoSyncPolicy::ReadOnlyPull;
                let r_query = vec![
                    ("scope", "data".to_string()),
                    ("dir", mount.clone()),
                    ("recursive", "false".to_string()),
                    ("include_hidden", "false".to_string()),
                    ("work_dir", ws.work_dir.clone()),
                    ("limit", "100".to_string()),
                ];
                if let AgentFetchOutcome::Ok(r_tree) =
                    fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
                        s,
                        &n.node.node_id,
                        &url_path,
                        &r_query,
                        true,
                    )
                    .await
                {
                    data_probed = true;
                    let mut has_docs_dir = false;
                    let mut has_frontend_dir = false;
                    for ent in r_tree.entries {
                        let norm_ent = normalize_scan_rel_path(&ent.path);
                        if norm_ent.is_empty() || is_ignored_scan_path(&norm_ent) {
                            continue;
                        }
                        if is_writable {
                            record_root_marker(&ent.name, &mut writable_markers);
                            let low = ent
                                .name
                                .trim()
                                .trim_end_matches(['/', '\\'])
                                .to_ascii_lowercase();
                            if !low.is_empty() {
                                let repos_vec = writable_marker_repos.entry(low).or_default();
                                if !repos_vec.iter().any(|r| r.eq_ignore_ascii_case(&mount)) {
                                    repos_vec.push(mount.clone());
                                }
                            }
                        }
                        if ent.is_dir && ent.name.eq_ignore_ascii_case("docs") {
                            has_docs_dir = true;
                        }
                        if ent.is_dir && ent.name.eq_ignore_ascii_case("frontend") {
                            has_frontend_dir = true;
                        }
                        if ent.is_dir
                            && matches!(
                                ent.name.as_str(),
                                "crates" | "frontend" | "docs" | "scripts" | "src" | "apps" | "web"
                            )
                        {
                            data_hotspots.push(format!("{}/", norm_ent.trim_end_matches('/')));
                        } else if !ent.is_dir {
                            data_files.insert(norm_ent.clone(), ent.size_bytes);
                            if matches!(
                                ent.name.as_str(),
                                "Cargo.toml" | "package.json" | "go.mod" | "Makefile"
                            ) {
                                data_hotspots.push(norm_ent);
                            }
                        }
                    }
                    if is_writable && has_frontend_dir {
                        probe_writable_frontend_dir(
                            s,
                            &n.node.node_id,
                            &url_path,
                            &ws.work_dir,
                            Some(&mount),
                            &mut writable_frontend_probe,
                        )
                        .await;
                    }
                    if !has_docs_dir && !r_tree.truncated {
                        data_docs_probed = true;
                        probed_multi_docs_mounts.insert(mount.to_ascii_lowercase());
                        continue;
                    }
                    let docs_query = vec![
                        ("scope", "data".to_string()),
                        ("dir", format!("{mount}/docs")),
                        ("recursive", "true".to_string()),
                        ("include_hidden", "false".to_string()),
                        ("hide_ignored", "true".to_string()),
                        ("work_dir", ws.work_dir.clone()),
                        ("limit", per_repo_limit.to_string()),
                    ];
                    if let AgentFetchOutcome::Ok(docs_tree) =
                        fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
                            s,
                            &n.node.node_id,
                            &url_path,
                            &docs_query,
                            true,
                        )
                        .await
                    {
                        data_docs_probed = true;
                        if !docs_tree.truncated {
                            probed_multi_docs_mounts.insert(mount.to_ascii_lowercase());
                        }
                        for ent in docs_tree.entries {
                            let norm_ent = normalize_scan_rel_path(&ent.path);
                            if !ent.is_dir
                                && !norm_ent.is_empty()
                                && !is_ignored_scan_path(&norm_ent)
                            {
                                data_files.insert(norm_ent, ent.size_bytes);
                            }
                        }
                    }
                }
            }
        } else {
            let is_writable = pds.sync_policy != DataRepoSyncPolicy::ReadOnlyPull;
            let root_query = vec![
                ("scope", "data".to_string()),
                ("dir", String::new()),
                ("recursive", "false".to_string()),
                ("include_hidden", "false".to_string()),
                ("work_dir", ws.work_dir.clone()),
                ("limit", "100".to_string()),
            ];
            if let AgentFetchOutcome::Ok(r_tree) =
                fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
                    s,
                    &n.node.node_id,
                    &url_path,
                    &root_query,
                    true,
                )
                .await
            {
                data_probed = true;
                let mut has_frontend_dir = false;
                for ent in r_tree.entries {
                    let norm_ent = normalize_scan_rel_path(&ent.path);
                    if norm_ent.is_empty() || is_ignored_scan_path(&norm_ent) {
                        continue;
                    }
                    if is_writable {
                        record_root_marker(&ent.name, &mut writable_markers);
                    }
                    if ent.is_dir && ent.name.eq_ignore_ascii_case("frontend") {
                        has_frontend_dir = true;
                    }
                    if ent.is_dir
                        && matches!(
                            ent.name.as_str(),
                            "crates" | "frontend" | "docs" | "scripts" | "src" | "apps" | "web"
                        )
                    {
                        data_hotspots.push(format!("{}/", norm_ent.trim_end_matches('/')));
                    } else if !ent.is_dir {
                        data_files.insert(norm_ent.clone(), ent.size_bytes);
                        if matches!(
                            ent.name.as_str(),
                            "Cargo.toml" | "package.json" | "go.mod" | "Makefile"
                        ) {
                            data_hotspots.push(norm_ent);
                        }
                    }
                }
                if is_writable && has_frontend_dir {
                    probe_writable_frontend_dir(
                        s,
                        &n.node.node_id,
                        &url_path,
                        &ws.work_dir,
                        None,
                        &mut writable_frontend_probe,
                    )
                    .await;
                }
            }
            let docs_query = vec![
                ("scope", "data".to_string()),
                ("dir", "docs".to_string()),
                ("recursive", "true".to_string()),
                ("include_hidden", "false".to_string()),
                ("hide_ignored", "true".to_string()),
                ("work_dir", ws.work_dir.clone()),
                ("limit", "1000".to_string()),
            ];
            if let AgentFetchOutcome::Ok(docs_tree) =
                fetch_agent_json_with_fallback::<WorkspaceFileTreeResponse>(
                    s,
                    &n.node.node_id,
                    &url_path,
                    &docs_query,
                    true,
                )
                .await
            {
                data_docs_probed = true;
                single_data_docs_truncated = docs_tree.truncated;
                for ent in docs_tree.entries {
                    let norm_ent = normalize_scan_rel_path(&ent.path);
                    if !ent.is_dir && !norm_ent.is_empty() && !is_ignored_scan_path(&norm_ent) {
                        data_files.insert(norm_ent, ent.size_bytes);
                    }
                }
            }
        }
    }

    let comp = ScanCompleteness {
        scan_source: &scan_source,
        ws_truncated: ws_scan_truncated,
        pds_enabled: pds_ref.is_some(),
        data_probed,
        data_docs_probed,
        single_data_docs_truncated,
        probed_multi_docs_mounts: &probed_multi_docs_mounts,
        is_multi_repo: pds_is_multi_repo,
        repo_mounts: &repo_mounts,
    };

    let dead_links = collect_manifest_dead_links(&current_manifest, &ws_files, &data_files, &comp);
    let mut governance_diagnostics = diagnose_governance_rules_deterministic(
        gov_policy.as_ref(),
        &writable_markers,
        &writable_marker_repos,
        &data_files,
        &writable_frontend_probe,
        &all_items,
    );
    governance_diagnostics.extend(diagnose_readonly_stack_profile_bindings(
        gov_policy.as_ref(),
        &writable_markers,
        &readonly_mounts,
        &data_files,
        &writable_frontend_probe,
    ));

    let live_node_id = node
        .as_ref()
        .map(|n| n.node.node_id.as_str())
        .filter(|_| can_live);
    let (proposed_manifest, change_summary) = build_rule_manifest(
        &current_manifest,
        &ws_files,
        &data_files,
        &repo_mounts,
        &readonly_mounts,
        &comp,
    );

    let (implicit_t3_docs_count, unassigned_docs) = collect_implicit_t3_and_unassigned_docs(
        &proposed_manifest,
        &ws_files,
        &data_files,
        &repo_mounts,
        &readonly_mounts,
    );

    let stale_doc_hints = detect_stale_doc_hints(
        s,
        &ws,
        &proposed_manifest,
        &ws_files,
        &data_files,
        &comp,
        &multi_repo_heads,
        live_node_id,
        is_builtin_git,
    )
    .await;

    let shared_facts_ref = live_shared_facts_pending
        .as_ref()
        .or_else(|| context_json.as_ref().map(|c| &c.shared_facts));
    let (anchor_preview, anchor_preview_budget) = render_anchor_preview_for_manifest(
        &ws,
        &proposed_manifest,
        gov_policy.as_ref(),
        shared_facts_ref,
    );

    let workspace_file_candidates: Vec<String> = ws_files
        .keys()
        .chain(data_files.keys())
        .filter(|p| {
            let l = p.to_ascii_lowercase();
            !l.starts_with("runtime/shared/")
                && !l.starts_with("tmp/runtime/shared/")
                && (l.ends_with(".md") || l.ends_with(".markdown") || l.ends_with(".txt"))
        })
        .cloned()
        .collect::<BTreeSet<String>>()
        .into_iter()
        .take(200)
        .collect();

    let mut shared_context_hints: Vec<String> = Vec::new();
    if let Ok(lease) = s.repo_handle.acquire()
        && let Ok(sc_bindings) = lease
            .list_workspace_shared_context_bindings(&ws.workspace_id)
            .await
        && !sc_bindings.is_empty()
    {
        let git_opt = s.git_handle.acquire().ok();
        if let Ok(eval) = crate::shared_context_sync::resolve_workspace_shared_context(
            &lease,
            git_opt.as_deref(),
            &ws,
            None,
        )
        .await
        {
            for upd in eval.payload.upstream_updates {
                let hint = format!("共享上下文锁版可更新：{upd}");
                warnings.push(hint.clone());
                shared_context_hints.push(hint);
            }
        }
        if ws.shared_context_digest != ws.node_synced_shared_context_digest {
            let hint =
                "共享上下文存在待同步变更（pending_sync），将在工作区空闲时自动下发。".to_string();
            warnings.push(hint.clone());
            shared_context_hints.push(hint);
        }
    }

    let unassigned_core_count = unassigned_docs
        .iter()
        .filter(|d| {
            d.path
                .trim_start_matches('/')
                .to_ascii_lowercase()
                .starts_with("artifacts/")
        })
        .count() as u32;
    let mut t2_docs_seen: HashSet<String> = HashSet::new();
    let mut t2_docs_bytes: u64 = 0;
    for (p, sz) in &ws_files {
        let k = normalize_manifest_rel_key(p);
        let is_t2 = k == "readme.md"
            || current_manifest
                .tier2_index_files
                .iter()
                .any(|t| normalize_manifest_rel_key(t) == k);
        if is_t2 && t2_docs_seen.insert(k) {
            t2_docs_bytes = t2_docs_bytes.saturating_add(*sz);
        }
    }
    let readonly_bound_profiles: Vec<String> = governance_diagnostics
        .iter()
        .filter(|d| d.code == "READONLY_STACK_PROFILE_BOUND")
        .filter_map(|d| d.profile_id.clone())
        .collect();
    let missing_marker_rule_ids: Vec<String> = governance_diagnostics
        .iter()
        .filter(|d| d.code == "MISSING_REPO_MARKER_FILES")
        .filter_map(|d| d.rule_id.clone())
        .collect();
    if let Ok(lease) = s.repo_handle.acquire()
        && let Err(err) = lease
            .merge_workspace_diagnostic_snapshot_full(
                &ws.workspace_id,
                &taskflow_proto::WorkspaceDiagnosticSnapshot {
                    tmp_dir_bytes: None,
                    git_dir_bytes: None,
                    unassigned_core_docs_count: Some(unassigned_core_count),
                    session_jsonl_bytes: None,
                    t2_docs_bytes: (!ws_files.is_empty()).then_some(t2_docs_bytes),
                    seq_wrap_detected: None,
                    readonly_bound_profiles: Some(readonly_bound_profiles),
                    missing_marker_rule_ids: Some(missing_marker_rule_ids),
                    agent_captured_at: None,
                    context_refresh_captured_at: None,
                    captured_at: String::new(),
                },
            )
            .await
    {
        tracing::warn!(
            workspace_id = %ws.workspace_id,
            error = %err,
            "failed caching context refresh diagnostic snapshot"
        );
    }

    Ok(ContextRefreshPreviewResponse {
        workspace_id: ws.workspace_id,
        metadata_version: ws.metadata_version.max(1),
        workspace_status: ws.status,
        scan_source,
        effective_mode: "RULE".into(),
        llm_available: false,
        llm_endpoint_label: None,
        data_repo_branch: ws.data_repo_branch,
        data_repo_head_sha: ws.data_repo_head_sha,
        multi_repo_heads,
        data_hotspots,
        common_goal: ws.common_goal,
        current_manifest,
        proposed_manifest,
        unassigned_docs,
        workspace_file_candidates,
        warnings,
        shared_context_hints,
        suggested_common_goal: None,
        llm_error_detail: None,
        anchor_preview,
        anchor_preview_budget,
        change_summary,
        dead_links,
        stale_doc_hints,
        governance_diagnostics,
        latest_audit_job,
        implicit_t3_docs_count,
        scanned_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    })
}

// ---------------------------------------------------------------------------
// v2.18 Async ReadOnly ACP Deep Context & Governance Audit Orchestration
// ---------------------------------------------------------------------------

const ALLOWED_GOV_SUGGESTION_KINDS: [&str; 5] = [
    "BIND_PROFILE",
    "UNBIND_PROFILE",
    "OVERRIDE_GUARD",
    "ADD_GUARD_RULE",
    "REVIEW_POLICY_TUNE",
];

fn extract_context_refresh_json_block(raw: &str) -> Result<Value, String> {
    let mut best_json: Option<String> = None;
    let marker = "```taskflow-context-refresh";
    let mut search = raw;
    while let Some(pos) = search.find(marker) {
        let after = &search[pos + marker.len()..];
        let body_start = after.find('\n').map(|i| i + 1).unwrap_or(0);
        let body = &after[body_start..];
        if let Some(end) = body.find("```") {
            let candidate = body[..end].trim();
            if candidate.len() <= MAX_AUDIT_JSON_BYTES {
                best_json = Some(candidate.to_string());
            } else {
                return Err("taskflow-context-refresh JSON block exceeds 64 KiB limit".into());
            }
            search = &body[end + 3..];
        } else {
            break;
        }
    }
    let text = best_json.ok_or_else(|| {
        "ACP 只读巡检未输出有效的 ```taskflow-context-refresh JSON 结构化报告".to_string()
    })?;
    serde_json::from_str::<Value>(&text)
        .map_err(|e| format!("解析 taskflow-context-refresh JSON 失败：{e}"))
}

fn sanitize_json_string_values(val: &mut Value, extra_secrets: &[String]) {
    match val {
        Value::String(s) => {
            *s = sanitize_excerpt_inline_secrets(s, extra_secrets);
        }
        Value::Array(arr) => {
            for item in arr {
                sanitize_json_string_values(item, extra_secrets);
            }
        }
        Value::Object(map) => {
            for v in map.values_mut() {
                sanitize_json_string_values(v, extra_secrets);
            }
        }
        _ => {}
    }
}

fn render_compact_manifest_for_audit_prompt(
    manifest: Option<&WorkspaceContextManifest>,
    extra_secrets: &[String],
) -> String {
    let Some(m) = manifest else {
        return "{}".to_string();
    };
    let mut val = match serde_json::to_value(m) {
        Ok(v) => v,
        Err(_) => return "{}".to_string(),
    };
    sanitize_json_string_values(&mut val, extra_secrets);
    let mut compact = serde_json::to_string(&val).unwrap_or_else(|_| "{}".to_string());
    if compact.chars().count() <= 14_000 {
        return compact;
    }

    // Graceful compaction preserving every feature_key / locked / weight / repo_ids as valid JSON.
    if let Some(obj) = val.as_object_mut() {
        if let Some(arr) = obj.get_mut("drift_hints").and_then(Value::as_array_mut) {
            arr.clear();
        }
        if let Some(feats) = obj
            .get_mut("feature_context_map")
            .and_then(Value::as_array_mut)
        {
            for feat in feats.iter_mut() {
                if let Some(kws) = feat.get_mut("match_keywords").and_then(Value::as_array_mut) {
                    kws.truncate(8);
                }
            }
        }
    }
    compact = serde_json::to_string(&val).unwrap_or_else(|_| "{}".to_string());
    if compact.chars().count() <= 16_000 {
        return compact;
    }

    if let Some(obj) = val.as_object_mut()
        && let Some(feats) = obj
            .get_mut("feature_context_map")
            .and_then(Value::as_array_mut)
    {
        for feat in feats.iter_mut() {
            if let Some(prefs) = feat.get_mut("path_prefixes").and_then(Value::as_array_mut) {
                prefs.truncate(8);
            }
            if let Some(specs) = feat.get_mut("spec_files").and_then(Value::as_array_mut) {
                specs.truncate(12);
            }
        }
    }
    compact = serde_json::to_string(&val).unwrap_or_else(|_| "{}".to_string());
    if compact.chars().count() <= 18_000 {
        compact
    } else {
        clip_chars(&compact, 18_000)
    }
}

#[allow(clippy::too_many_arguments)]
fn build_context_refresh_audit_prompt(
    ws: &Workspace,
    gov_policy: Option<&EffectiveGovernancePolicy>,
    recent_items: &[TaskItem],
    recent_cycles_summary: &[String],
    focus_hint: Option<&str>,
    workspace_was_active: bool,
    extra_secrets: &[String],
    timeout_secs: u64,
) -> String {
    let repos_desc = if let Some(ref pds) = ws.process_data_store
        && pds.enabled
        && pds.is_multi_repo()
    {
        pds.effective_repos()
            .into_iter()
            .map(|r| {
                format!(
                    "- repo_id=`{}` mount=`{}` branch=`{}` write_mode=`{}`{}",
                    r.repo_id,
                    r.effective_mount_path(),
                    if r.base_ref.trim().is_empty() {
                        "default"
                    } else {
                        r.base_ref.as_str()
                    },
                    if !r.enabled || r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                        "READ_ONLY_PULL"
                    } else {
                        "WRITABLE"
                    },
                    if !r.enabled || r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                        "（只读参考仓，禁止作为主可写文档归属）"
                    } else {
                        ""
                    }
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    } else if ws.process_data_store.as_ref().is_some_and(|p| p.enabled) {
        format!(
            "- 单仓 PDS branch=`{}` head=`{}`",
            ws.data_repo_branch.as_deref().unwrap_or("default"),
            ws.data_repo_head_sha.as_deref().unwrap_or("unknown")
        )
    } else {
        "- 无独立 Process Data Store（仅工作区仓库）".to_string()
    };

    let manifest_json =
        render_compact_manifest_for_audit_prompt(ws.context_manifest.as_ref(), extra_secrets);

    let mut guard_stats: HashMap<String, (usize, usize, usize, usize, String)> = HashMap::new();
    for it in recent_items.iter().take(10) {
        for g in extract_guard_runs_from_item(it) {
            let e = guard_stats
                .entry(g.rule_id.clone())
                .or_insert((0, 0, 0, 0, String::new()));
            e.0 += 1;
            match g.status {
                GuardRunStatus::Passed => e.1 += 1,
                GuardRunStatus::SkippedNoMatch => e.2 += 1,
                GuardRunStatus::TimedOut => {
                    e.3 += 1;
                    if e.4.is_empty() {
                        e.4 = clip_chars(
                            &sanitize_excerpt_inline_secrets(
                                &g.output_tail_redacted,
                                extra_secrets,
                            )
                            .replace(['\r', '\n'], " "),
                            120,
                        );
                    }
                }
                GuardRunStatus::Failed | GuardRunStatus::Error if e.4.is_empty() => {
                    e.4 = clip_chars(
                        &sanitize_excerpt_inline_secrets(&g.output_tail_redacted, extra_secrets)
                            .replace(['\r', '\n'], " "),
                        120,
                    );
                }
                _ => {}
            }
        }
    }
    let gov_block = if let Some(pol) = gov_policy {
        let profiles = pol
            .source_profiles
            .iter()
            .map(|p| format!("{}@rev{}", p.slug, p.revision))
            .collect::<Vec<_>>()
            .join(", ");
        let rules = pol
            .guard_rules
            .iter()
            .take(12)
            .map(|r| {
                let st = guard_stats.get(&r.rule_id).cloned().unwrap_or_default();
                format!(
                    "- rule=`{}` enforcement=\"{}\" cwd=\"{}\" markers={:?} globs={:?} timeout={}s | 近10轮: total={} pass={} skip={} timeout={} {}",
                    r.rule_id,
                    r.enforcement.as_str(),
                    r.cwd_scope.as_str(),
                    r.repo_marker_files,
                    r.file_globs.iter().take(4).collect::<Vec<_>>(),
                    r.timeout_secs,
                    st.0,
                    st.1,
                    st.2,
                    st.3,
                    if st.4.is_empty() {
                        String::new()
                    } else {
                        format!("sample=`{}`", st.4)
                    }
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        format!("已绑定 Profiles: {profiles}\n生效 guard_rules:\n{rules}")
    } else {
        "未绑定治理 Profile。".to_string()
    };

    let turns_block = recent_items
        .iter()
        .take(5)
        .map(|it| {
            let sum = it
                .turn_harvest
                .as_ref()
                .map(|h| h.summary.as_str())
                .unwrap_or(it.name.as_str());
            let docs = it
                .turn_harvest
                .as_ref()
                .map(|h| h.deliverables.workspace_docs.join(","))
                .unwrap_or_default();
            format!(
                "- [{}] {} {}",
                it.task_id,
                clip_chars(&sanitize_excerpt_inline_secrets(sum, extra_secrets), 120),
                if docs.is_empty() {
                    String::new()
                } else {
                    format!("(docs: {docs})")
                }
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let cycles_block = if recent_cycles_summary.is_empty() {
        "- 近期无独立评审记录".to_string()
    } else {
        recent_cycles_summary
            .iter()
            .take(3)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    };

    let safe_focus = focus_hint
        .map(|f| {
            clip_chars(
                &sanitize_excerpt_inline_secrets(f.trim(), extra_secrets),
                512,
            )
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "全面核对 T0–T2 上下文清单、深层文档、死链与三层规程匹配性".into());

    let writable_repo_count = ws
        .process_data_store
        .as_ref()
        .filter(|p| p.enabled && p.is_multi_repo())
        .map(|p| {
            p.effective_repos()
                .into_iter()
                .filter(|r| r.enabled && r.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
                .count()
        })
        .unwrap_or(0);
    let current_feat_count = ws
        .context_manifest
        .as_ref()
        .map(|m| m.feature_context_map.len())
        .unwrap_or(0);
    let feat_cap = compute_synth_feature_cap(current_feat_count, writable_repo_count);

    let raw_prompt = format!(
        "你处于隔离只读 ACP 上下文与治理巡检会话（permission_mode=read_only）。严禁修改、新建或删除任何文件！\n\
重要指令（覆盖宿主 `/plan` 默认流程）：即使宿主 ACP 自动启用了 `plan` 模式，也**禁止**创建任何计划文档/Artifact，**禁止**调用 `exit_plan_mode` 或等待人工审批；请直接在最终普通回复末尾输出唯一标签为 `taskflow-context-refresh` 的 fenced JSON 代码块。\n\
时间与探索预算：本次巡检硬超时为 **{timeout_secs}s**，请力争在 **60–90s、3–5 轮批量并行工具调用（总计 ≤ 12 次）**内收口！\n\
探索边界：仅检查目录树、构建入口元文件（`AGENTS.md`、`README.md`、`Cargo.toml`、`package.json`、`go.mod`、`Makefile`）与文档目录（`artifacts/`、`docs/`、多仓深层 `docs/`）；**严禁逐行深读大体积业务源码实现或反查 TaskFlow 校验器源码**。第 3 节已提供完整 `context_manifest`，无需重读 `.taskflow/context.json`，请以增量纠偏为主。\n\n\
## 1. 工作区基础信息\n- workspace_id: `{}`\n- name: `{}`\n- goal: {}\n- status: `{:?}` (workspace_was_active={})\n\n\
## 2. 多仓拓扑\n{}\n\n\
## 3. 当前 context_manifest（紧凑完整 JSON，请保留 locked=true 特性与 locked_paths）\n```json\n{}\n```\n\n\
## 4. 三层规程有效视图与近 10 轮门禁遥测\n{}\n\n\
## 5. 近 5 轮执行摘要与评审周期\n{}\n{}\n\n\
## 6. 本次聚焦提示\n{}\n\n\
## 输出契约与硬限额（无需再去源码反查）\n完成后请在回复末尾输出唯一一个 fenced JSON 代码块，标签必须为 `taskflow-context-refresh`（禁止调用 `exit_plan_mode` 或写计划文件）：\n```taskflow-context-refresh\n{{\n  \"suggested_common_goal\": null,\n  \"tier0_charter_files\": [\"...\"],\n  \"tier2_index_files\": [\"...\"],\n  \"features\": [{{\"feature_key\":\"...\",\"match_keywords\":[\"...\"],\"path_prefixes\":[\"...\"],\"repo_ids\":[\"...\"],\"spec_files\":[\"...\"],\"test_commands\":[],\"weight\":80,\"locked\":false}}],\n  \"recommended_locked_paths\": [],\n  \"stale_doc_hints\": [{{\"path\":\"...\",\"repo_id\":null,\"kind\":\"STALE_REF\",\"detail\":\"...\"}}],\n  \"governance_suggestions\": [{{\"suggestion_id\":\"GS-01\",\"kind\":\"UNBIND_PROFILE\",\"target_profile_id\":\"...\",\"rule_id\":null,\"summary\":\"...\",\"rationale\":\"...\",\"suggested_patch\":{{}}}}],\n  \"change_summary\": [\"...\"]\n}}\n```\n硬性限额与红线：\n- `tier0_charter_files` ≤ 8、`tier2_index_files` ≤ 6、`features` ≤ {feat_cap}（必须保留全部 `locked=true` 与 `locked_paths`）；\n- 多仓工作区请按**可写子仓/独立业务域**拆分特性并填准 `repo_ids`/`path_prefixes`（禁止把无关子仓文档混入同一特性）；每个特性的 `spec_files` 请把入口/索引/核心契约文档（如 `README.md`、`AGENTS.md`、`index.md`、`overview`/`architecture`/`spec`/`contract`）排在前 2–4 位（仅前 4 篇内联注入锚点）；\n- 对重要但暂未纳入 T0/T1/T2 的现存文档，可放入可选字段 `recommended_locked_paths`（仅追加保护、总量 ≤ 64，须通过物理路径核验且不得包含禁引目录）；\n- 单特性 `spec_files` ≤ 12、`match_keywords` ≤ 16（避开泛词/纯版本号）、`path_prefixes` ≤ 8（去尾 `/`）、`weight` 1..=100；\n- `test_commands` 仅允许只读验证命令（禁止 shell 管道、重定向或 `&&`/`;` 链式符号）；\n- 只引用真实存在的相对路径；禁止引用 `drafts/`、`subsessions/`、`artifacts/archive/`、`docs/releases/`、`docs/prototypes/`、`.git/`、`.taskflow/`；\n- `governance_suggestions[].kind` 仅限 `BIND_PROFILE | UNBIND_PROFILE | OVERRIDE_GUARD | ADD_GUARD_RULE | REVIEW_POLICY_TUNE`；\n\
- 多仓工作区请优先使用 `BIND_PROFILE` 复用内置栈规程（如 `rust-workspace`、`go-*`、`node-web-project`），不要在 `core-engineering` 下挂裸规则；任何 `cwd_scope=DATA_REPO` 的 `ADD_GUARD_RULE` 必须显式提供 `file_globs` 与 `repo_marker_files`（或 `repo_selector`）；\n\
- `suggested_patch` 枚举须使用大写下划线（`cwd_scope`: `DATA_REPO | DATA_ROOT | WORKSPACE` 默认 `DATA_REPO`、`enforcement`: `REQUIRED | ADVISORY`、`platforms`: `linux`/`windows`、`auto_review_mode`: `OFF | ON_RISKY | ADAPTIVE`、`auto_remediate_mode`: `OFF | BLOCKING_ONLY | ALL_FINDINGS`），`rule_id` 使用小写连字符且 `target_profile_id` 填写不含 `@revN` 的 profile `slug` 或 `profile_id`；\n\
- `suggested_patch` 守卫规则键名须严格使用 `file_globs`（字符串数组）、`repo_marker_files`（字符串数组）、`repo_selector`（逗号分隔的单字符串或 `null`，如 `\"repo-a,repo-b\"` 或 `\"magic*,!magicwebportal\"`，禁止数组/对象）、`timeout_secs`（10..=600）、`enforcement`、`auto_run`、`command`（禁止使用 `globs`/`markers` 简写）。",
        ws.workspace_id,
        ws.name,
        clip_chars(
            &sanitize_excerpt_inline_secrets(&ws.common_goal, extra_secrets),
            260
        ),
        ws.status,
        workspace_was_active,
        repos_desc,
        manifest_json,
        gov_block,
        turns_block,
        cycles_block,
        safe_focus
    );
    clip_chars(&raw_prompt, MAX_AUDIT_PROMPT_BYTES)
}

fn collect_implicit_t3_and_unassigned_docs(
    proposed_manifest: &WorkspaceContextManifest,
    ws_files: &BTreeMap<String, u64>,
    data_files: &BTreeMap<String, u64>,
    repo_mounts: &[(String, String)],
    readonly_mounts: &HashSet<String>,
) -> (usize, Vec<ContextRefreshFileSignal>) {
    let mut active_norms = HashSet::new();
    let mut active_prefixes = Vec::new();
    for p in proposed_manifest
        .tier0_charter_files
        .iter()
        .chain(proposed_manifest.tier2_index_files.iter())
        .chain(
            proposed_manifest
                .feature_context_map
                .iter()
                .flat_map(|f| f.spec_files.iter()),
        )
    {
        track_manifest_entry(p, &mut active_norms, &mut active_prefixes);
    }
    let locked_set: HashSet<String> = proposed_manifest
        .locked_paths
        .iter()
        .map(|p| normalize_manifest_rel_key(p))
        .filter(|k| !k.is_empty())
        .collect();

    let ws_basename_sizes: HashSet<(String, u64)> = ws_files
        .iter()
        .filter_map(|(p, &sz)| {
            let base = p.rsplit('/').next()?.to_ascii_lowercase();
            Some((base, sz))
        })
        .collect();
    let ws_basenames: HashSet<String> = ws_basename_sizes
        .iter()
        .map(|(base, _)| base.clone())
        .collect();
    let empty_completed_drafts: HashSet<String> = HashSet::new();
    let mut seen_doc_keys: HashSet<String> = HashSet::new();
    let mut implicit_t3_docs_count = 0usize;
    let mut unassigned_docs = Vec::new();
    for (p, sz, is_data) in ws_files
        .iter()
        .map(|(p, &sz)| (p, sz, false))
        .chain(data_files.iter().map(|(p, &sz)| (p, sz, true)))
    {
        if !is_markdown_or_doc_path(p) || is_ignored_scan_path(p) {
            continue;
        }
        let norm_key = normalize_manifest_rel_key(p);
        if !seen_doc_keys.insert(norm_key.clone()) {
            continue;
        }
        if is_data
            && readonly_mounts
                .iter()
                .any(|rm| norm_key == *rm || norm_key.starts_with(&format!("{rm}/")))
        {
            continue;
        }
        let base_low = p
            .rsplit('/')
            .next()
            .unwrap_or(p.as_str())
            .to_ascii_lowercase();
        if is_data && ws_basename_sizes.contains(&(base_low.clone(), sz)) {
            continue;
        }
        if !is_path_tracked(p, &active_norms, &active_prefixes) {
            implicit_t3_docs_count += 1;
            if !is_locked_or_dir_locked(p, &locked_set)
                && is_active_inventory_doc_path(p)
                && is_t3_archive_candidate(p, &empty_completed_drafts).is_none()
                && unassigned_docs.len() < 12
            {
                let suggested_feature_key = assign_unassigned_doc_feature_key(
                    p,
                    is_data,
                    &ws_basenames,
                    repo_mounts,
                    readonly_mounts,
                    &proposed_manifest.feature_context_map,
                );
                unassigned_docs.push(ContextRefreshFileSignal {
                    path: p.clone(),
                    exists: true,
                    size_bytes: sz,
                    suggested_tier: "UNASSIGNED".into(),
                    status: "UNASSIGNED".into(),
                    locked: false,
                    reason: "未纳入 T0–T2，默认隐式归入 T3（零自动注入）".into(),
                    suggested_feature_key,
                    title_excerpt: None,
                });
            }
        }
    }
    (implicit_t3_docs_count, unassigned_docs)
}

fn collect_candidate_verify_items(audit_json: &Value) -> Vec<AgentVerifyPathItem> {
    let mut items: Vec<AgentVerifyPathItem> = Vec::new();
    let mut index_by_key: HashMap<String, usize> = HashMap::new();
    let mut push_item = |raw: &str, kind: AgentVerifyPathKind| -> bool {
        let norm = normalize_scan_rel_path(raw)
            .trim_end_matches('/')
            .to_string();
        if !is_valid_safe_manifest_path(&norm) || is_forbidden_manifest_doc_path(&norm) {
            return false;
        }
        let key = normalize_manifest_rel_key(&norm);
        if let Some(&idx) = index_by_key.get(&key) {
            // Upgrade File -> FileOrDir so the same path requested as both a doc and prefix
            // still returns exact `is_dir` once without duplicating or losing file eligibility.
            if kind == AgentVerifyPathKind::FileOrDir {
                items[idx].kind = AgentVerifyPathKind::FileOrDir;
            }
            return false;
        }
        if items.len() >= MAX_VERIFY_PATHS_TOTAL {
            return false;
        }
        index_by_key.insert(key, items.len());
        items.push(AgentVerifyPathItem { path: norm, kind });
        true
    };

    for field in ["tier0_charter_files", "tier2_index_files"] {
        if let Some(arr) = audit_json.get(field).and_then(Value::as_array) {
            let mut count = 0usize;
            for v in arr {
                if count >= 16 {
                    break;
                }
                if let Some(s) = v.as_str()
                    && push_item(s, AgentVerifyPathKind::File)
                {
                    count += 1;
                }
            }
        }
    }
    if let Some(arr) = audit_json.get("features").and_then(Value::as_array) {
        for f in arr.iter().take(MAX_FEATURE_KEYS) {
            if let Some(specs) = f.get("spec_files").and_then(Value::as_array) {
                let mut count = 0usize;
                for v in specs {
                    if count >= MAX_SYNTH_FEATURE_SPECS {
                        break;
                    }
                    if let Some(s) = v.as_str()
                        && push_item(s, AgentVerifyPathKind::File)
                    {
                        count += 1;
                    }
                }
            }
            if let Some(prefs) = f.get("path_prefixes").and_then(Value::as_array) {
                let mut count = 0usize;
                for v in prefs {
                    if count >= MAX_SYNTH_FEATURE_PREFIXES {
                        break;
                    }
                    if let Some(s) = v.as_str()
                        && push_item(s, AgentVerifyPathKind::FileOrDir)
                    {
                        count += 1;
                    }
                }
            }
        }
    }
    if let Some(arr) = audit_json
        .get("recommended_locked_paths")
        .and_then(Value::as_array)
    {
        let mut count = 0usize;
        for v in arr {
            if count >= 64 {
                break;
            }
            if let Some(s) = v.as_str()
                && push_item(s, AgentVerifyPathKind::File)
            {
                count += 1;
            }
        }
    }
    if let Some(arr) = audit_json.get("stale_doc_hints").and_then(Value::as_array) {
        let mut count = 0usize;
        for h in arr {
            if count >= 32 {
                break;
            }
            if let Some(s) = h.get("path").and_then(Value::as_str)
                && push_item(s, AgentVerifyPathKind::File)
            {
                count += 1;
            }
        }
    }
    items
}

async fn verify_candidate_path_items_chunked<F, Fut>(
    items: &[AgentVerifyPathItem],
    mut send_chunk: F,
) -> Result<VerifiedPathSet, String>
where
    F: FnMut(Vec<AgentVerifyPathItem>) -> Fut,
    Fut: std::future::Future<Output = Result<AgentVerifyPathsResponse, String>>,
{
    let mut verified = VerifiedPathSet::default();
    for chunk in items.chunks(MAX_VERIFY_PATHS_BATCH) {
        let parsed = send_chunk(chunk.to_vec()).await?;
        verified.merge_verify_results(&parsed);
    }
    Ok(verified)
}

async fn verify_candidate_paths_via_agent(
    transport: &AgentTransport,
    node_id: &str,
    ws: &Workspace,
    audit_json: &Value,
) -> Result<VerifiedPathSet, String> {
    let items = collect_candidate_verify_items(audit_json);
    if items.is_empty() {
        return Ok(VerifiedPathSet::default());
    }
    let path = format!(
        "/agent/v1/workspaces/{}/files/verify-paths",
        ws.workspace_id
    );
    let work_dir = ws.work_dir.clone();
    verify_candidate_path_items_chunked(&items, |chunk| {
        let path = path.clone();
        let req = AgentVerifyPathsRequest {
            work_dir: Some(work_dir.clone()),
            items: chunk,
            scope_filter: None,
        };
        async move {
            let resp = transport
                .post_json(node_id, &path, &req, Some(Duration::from_secs(15)))
                .await
                .map_err(|e| format!("物理路径核验 RPC 失败：{e}"))?;
            if !resp.status().is_success() {
                return Err(format!(
                    "节点路径核验接口返回 HTTP {}",
                    resp.status().as_u16()
                ));
            }
            resp.json::<AgentVerifyPathsResponse>()
                .await
                .map_err(|e| format!("解析节点路径核验响应失败：{e}"))
        }
    })
    .await
}

fn parse_governance_suggestions(
    audit_json: &Value,
    extra_secrets: &[String],
) -> Vec<GovernanceAuditSuggestion> {
    let mut out = Vec::new();
    let Some(arr) = audit_json
        .get("governance_suggestions")
        .and_then(Value::as_array)
    else {
        return out;
    };
    for (idx, val) in arr.iter().take(12).enumerate() {
        let kind = val
            .get("kind")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_uppercase())
            .unwrap_or_default();
        if !ALLOWED_GOV_SUGGESTION_KINDS.contains(&kind.as_str()) {
            continue;
        }
        let summary = val
            .get("summary")
            .and_then(Value::as_str)
            .map(|s| clip_chars(&sanitize_excerpt_inline_secrets(s, extra_secrets), 240))
            .unwrap_or_default();
        if summary.is_empty() {
            continue;
        }
        let rationale = val
            .get("rationale")
            .and_then(Value::as_str)
            .map(|s| clip_chars(&sanitize_excerpt_inline_secrets(s, extra_secrets), 400))
            .unwrap_or_default();
        let sid = val
            .get("suggestion_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| clip_chars(s, 32))
            .unwrap_or_else(|| format!("GS-{:02}", idx + 1));
        out.push(GovernanceAuditSuggestion {
            suggestion_id: sid,
            kind,
            target_profile_id: val
                .get("target_profile_id")
                .and_then(Value::as_str)
                .map(|s| clip_chars(strip_profile_rev_suffix(s), 64))
                .filter(|s| !s.is_empty()),
            rule_id: val
                .get("rule_id")
                .and_then(Value::as_str)
                .map(|s| clip_chars(&s.trim().replace('_', "-").to_ascii_lowercase(), 64))
                .filter(|s| !s.is_empty()),
            summary,
            rationale,
            suggested_patch: val.get("suggested_patch").cloned().map(|mut patch| {
                sanitize_json_string_values(&mut patch, extra_secrets);
                normalize_governance_suggestion_patch(&mut patch);
                patch
            }),
        });
    }
    out
}

fn parse_audit_stale_doc_hints(
    audit_json: &Value,
    verified: &VerifiedPathSet,
    extra_secrets: &[String],
) -> Vec<ContextRefreshStaleDocHint> {
    let mut out = Vec::new();
    let Some(arr) = audit_json.get("stale_doc_hints").and_then(Value::as_array) else {
        return out;
    };
    for val in arr.iter().take(16) {
        let Some(raw_p) = val.get("path").and_then(Value::as_str) else {
            continue;
        };
        let norm = normalize_scan_rel_path(raw_p);
        if !is_valid_safe_manifest_path(&norm)
            || is_forbidden_manifest_doc_path(&norm)
            || !verified.contains_file(&norm)
        {
            continue;
        }
        let kind = val
            .get("kind")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_uppercase())
            .filter(|s| matches!(s.as_str(), "STALE_REF" | "DEAD_LINKS" | "OVERSIZED_T2"))
            .unwrap_or_else(|| "STALE_REF".into());
        let detail = val
            .get("detail")
            .or_else(|| val.get("summary"))
            .and_then(Value::as_str)
            .map(|s| clip_chars(&sanitize_excerpt_inline_secrets(s, extra_secrets), 240))
            .unwrap_or_default();
        if detail.is_empty() {
            continue;
        }
        out.push(ContextRefreshStaleDocHint {
            path: norm,
            kind,
            summary: detail,
            size_bytes: 0,
            dead_links_count: 0,
            repo_id: val
                .get("repo_id")
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| is_canonical_repo_id(s)),
        });
    }
    out
}

pub(crate) async fn start_workspace_context_refresh_audit(
    s: &HttpState,
    ws_id: &str,
    req: StartContextRefreshAuditRequest,
) -> Result<ContextRefreshAuditJob, AppHttpError> {
    let (ws, node_opt, can_live) = resolve_workspace_file_target(s, ws_id).await?;
    if matches!(
        ws.status,
        WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
    ) {
        return Err(TaskFlowError::Conflict(format!(
            "工作区当前处于 {:?} 状态，无法启动隔离只读 ACP 巡检（请先启动/恢复工作区；确定性 RULE 快检仍可用）",
            ws.status
        ))
        .into());
    }
    let Some(node) = node_opt.filter(|_| can_live) else {
        return Err(TaskFlowError::Conflict(
            "托管计算节点当前离线或不可达，无法启动隔离只读 ACP 巡检（确定性 RULE 快检仍可用）"
                .into(),
        )
        .into());
    };
    let node_id = node.node.node_id.clone();
    let timeout_secs = req
        .timeout_secs
        .unwrap_or(DEFAULT_AUDIT_TIMEOUT_SECS)
        .clamp(30, MAX_AUDIT_TIMEOUT_SECS);
    let workspace_was_active = matches!(ws.status, WorkspaceStatus::Active);
    let job_id = format!(
        "CRF-{}",
        Uuid::new_v4().simple().to_string()[..12].to_uppercase()
    );
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);

    let (prompt, agent_profile, extra_secrets) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let extra_secrets = collect_extra_secrets(&lease, &ws.workspace_id).await;
        let gov_policy = lease
            .compile_effective_governance_policy(&ws.workspace_id)
            .await
            .ok()
            .flatten();
        let mut items = lease
            .list_workspace_items(&ws.workspace_id)
            .await
            .unwrap_or_default();
        items.retain(|it| {
            matches!(
                it.status,
                TaskItemStatus::Completed | TaskItemStatus::SessionIdle
            ) && !taskflow_proto::is_review_subsession_key(item_session_key(it))
        });
        items.sort_by(|a, b| {
            item_activity_timestamp(b)
                .cmp(&item_activity_timestamp(a))
                .then_with(|| b.updated_at.cmp(&a.updated_at))
        });
        let recent_cycles = lease
            .list_workspace_review_cycles(&ws.workspace_id, 3)
            .await
            .unwrap_or_default();
        let cycle_summaries: Vec<String> = recent_cycles
            .into_iter()
            .map(|c| {
                format!(
                    "- cycle={} status={:?} verdict={:?} P0/P1/P2={}/{}/{}",
                    c.cycle_id,
                    c.status,
                    c.last_verdict,
                    c.last_p0_count,
                    c.last_p1_count,
                    c.last_p2_count
                )
            })
            .collect();
        let prompt = build_context_refresh_audit_prompt(
            &ws,
            gov_policy.as_ref(),
            &items,
            &cycle_summaries,
            req.focus_hint.as_deref(),
            workspace_was_active,
            &extra_secrets,
            timeout_secs,
        );
        let eff_profile = req
            .agent_profile
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| ws.default_acp_profile.clone());
        let job = ContextRefreshAuditJob {
            job_id: job_id.clone(),
            workspace_id: ws.workspace_id.clone(),
            status: ContextRefreshAuditStatus::Running,
            agent_profile: eff_profile.clone(),
            model_id: req.model_id.clone().filter(|s| !s.trim().is_empty()),
            focus_hint: req
                .focus_hint
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| clip_chars(&sanitize_excerpt_inline_secrets(s, &extra_secrets), 512)),
            base_metadata_version: ws.metadata_version.max(1),
            workspace_was_active,
            phase: "STARTING".into(),
            tool_calls_count: 0,
            recent_steps: vec![],
            proposal: None,
            governance_suggestions: vec![],
            warnings: vec![],
            error_message: None,
            created_at: now.clone(),
            updated_at: now.clone(),
            finished_at: None,
        };
        lease.create_context_refresh_audit_job(&job).await?;
        (prompt, eff_profile, extra_secrets)
    };

    // Lease is dropped before any Agent RPC call!
    let start_req = AgentContextRefreshAuditStartRequest {
        job_id: job_id.clone(),
        workspace_id: ws.workspace_id.clone(),
        agent_profile: agent_profile.clone(),
        model_id: req.model_id.clone().filter(|s| !s.trim().is_empty()),
        prompt,
        timeout_secs,
    };
    let start_path = format!(
        "/agent/v1/workspaces/{}/context-refresh/audit",
        ws.workspace_id
    );
    let start_resp = s
        .transport
        .post_json(
            &node_id,
            &start_path,
            &start_req,
            Some(Duration::from_secs(15)),
        )
        .await;
    match start_resp {
        Ok(resp) if resp.status().is_success() => {
            let _ = resp.json::<AgentContextRefreshAuditStartResponse>().await;
        }
        Ok(resp) if resp.status().as_u16() == 404 => {
            let msg = "当前计算节点版本不支持异步只读 ACP 深度巡检，请先升级节点；确定性 RULE 快检仍可正常使用。";
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .fail_context_refresh_audit_job(&ws.workspace_id, &job_id, msg)
                    .await;
            }
            return Err(TaskFlowError::Conflict(msg.into()).into());
        }
        Ok(resp) => {
            let code = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            let msg = format!(
                "启动节点只读 ACP 巡检失败 (HTTP {code}): {}",
                clip_chars(&sanitize_excerpt_inline_secrets(&body, &extra_secrets), 240)
            );
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .fail_context_refresh_audit_job(&ws.workspace_id, &job_id, &msg)
                    .await;
            }
            return Err(TaskFlowError::Conflict(msg).into());
        }
        Err(err) => {
            let msg = format!("连接节点启动只读 ACP 巡检失败：{err}");
            if let Ok(lease) = s.repo_handle.acquire() {
                let _ = lease
                    .fail_context_refresh_audit_job(&ws.workspace_id, &job_id, &msg)
                    .await;
            }
            return Err(TaskFlowError::Conflict(msg).into());
        }
    }

    // Spawn background supervisor loop (never holds DB lease across Agent RPCs).
    let repo_handle = s.repo_handle.clone();
    let transport = s.transport.clone();
    let self_inspection = s.self_inspection.clone();
    let audit_profile_label = req
        .agent_profile
        .as_deref()
        .or(ws.default_acp_profile.as_deref())
        .unwrap_or("default")
        .to_string();
    let ws_clone = ws.clone();
    let sup_job_id = job_id.clone();
    let sup_node_id = node_id.clone();
    tokio::spawn(async move {
        let status_path = format!(
            "/agent/v1/workspaces/{}/context-refresh/audit/{}",
            ws_clone.workspace_id, sup_job_id
        );
        let max_polls = (timeout_secs / 2).saturating_add(20).max(30);
        let mut finalized = false;
        for _ in 0..max_polls {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let still_running = {
                let Ok(lease) = repo_handle.acquire() else {
                    break;
                };
                lease
                    .get_context_refresh_audit_job(&ws_clone.workspace_id, &sup_job_id)
                    .await
                    .is_ok_and(|j| j.status == ContextRefreshAuditStatus::Running)
            };
            if !still_running {
                finalized = true;
                break;
            }

            let resp = match transport
                .get(
                    &sup_node_id,
                    &status_path,
                    &[],
                    Some(Duration::from_secs(10)),
                )
                .await
            {
                Ok(r) if r.status().is_success() => r,
                Ok(r) if r.status().as_u16() == 404 => {
                    if let Ok(lease) = repo_handle.acquire() {
                        let _ = lease
                            .fail_context_refresh_audit_job(
                                &ws_clone.workspace_id,
                                &sup_job_id,
                                "节点已重启或巡检状态已回收",
                            )
                            .await;
                    }
                    finalized = true;
                    break;
                }
                _ => continue,
            };
            let Ok(st) = resp.json::<AgentContextRefreshAuditStatusResponse>().await else {
                continue;
            };
            if st.status == ContextRefreshAuditStatus::Running {
                if let Ok(lease) = repo_handle.acquire() {
                    let _ = lease
                        .update_context_refresh_audit_progress(
                            &ws_clone.workspace_id,
                            &sup_job_id,
                            &st.phase,
                            st.tool_calls_count,
                            &st.recent_steps,
                        )
                        .await;
                }
                continue;
            }
            if st.status != ContextRefreshAuditStatus::Running
                && (st.tool_calls_count > 0 || !st.recent_steps.is_empty())
                && let Ok(lease) = repo_handle.acquire()
            {
                let _ = lease
                    .update_context_refresh_audit_progress(
                        &ws_clone.workspace_id,
                        &sup_job_id,
                        &st.phase,
                        st.tool_calls_count,
                        &st.recent_steps,
                    )
                    .await;
            }
            if st.status == ContextRefreshAuditStatus::Cancelled {
                if let Ok(lease) = repo_handle.acquire() {
                    let _ = lease
                        .transition_context_refresh_audit_status(
                            &ws_clone.workspace_id,
                            &sup_job_id,
                            ContextRefreshAuditStatus::Cancelled,
                        )
                        .await;
                }
                finalized = true;
                break;
            }
            if st.status != ContextRefreshAuditStatus::Completed {
                let err_msg = st
                    .error_message
                    .unwrap_or_else(|| "隔离只读 ACP 巡检执行失败".into());
                let err_low = err_msg.to_ascii_lowercase();
                if err_low.contains("timeout")
                    || err_low.contains("timed out")
                    || err_msg.contains("超时")
                {
                    self_inspection
                        .counters
                        .record_audit_timeout(&audit_profile_label)
                        .await;
                }
                if let Ok(lease) = repo_handle.acquire() {
                    let _ = lease
                        .fail_context_refresh_audit_job(
                            &ws_clone.workspace_id,
                            &sup_job_id,
                            &err_msg,
                        )
                        .await;
                }
                finalized = true;
                break;
            }

            let raw_out = st.raw_output_redacted.unwrap_or_default();
            let audit_json = match extract_context_refresh_json_block(&raw_out) {
                Ok(v) => v,
                Err(msg) => {
                    if let Ok(lease) = repo_handle.acquire() {
                        let _ = lease
                            .fail_context_refresh_audit_job(
                                &ws_clone.workspace_id,
                                &sup_job_id,
                                &msg,
                            )
                            .await;
                    }
                    finalized = true;
                    break;
                }
            };

            let verified = match verify_candidate_paths_via_agent(
                &transport,
                &sup_node_id,
                &ws_clone,
                &audit_json,
            )
            .await
            {
                Ok(v) => v,
                Err(msg) => {
                    if let Ok(lease) = repo_handle.acquire() {
                        let _ = lease
                            .fail_context_refresh_audit_job(
                                &ws_clone.workspace_id,
                                &sup_job_id,
                                &msg,
                            )
                            .await;
                    }
                    finalized = true;
                    break;
                }
            };

            let (fresh_ws, gov_policy, secrets) = {
                let Ok(lease) = repo_handle.acquire() else {
                    break;
                };
                let Ok(w) = lease.get_workspace(&ws_clone.workspace_id).await else {
                    break;
                };
                let gp = lease
                    .compile_effective_governance_policy(&ws_clone.workspace_id)
                    .await
                    .ok()
                    .flatten();
                let secs = collect_extra_secrets(&lease, &ws_clone.workspace_id).await;
                (w, gp, secs)
            };

            let repo_mounts = collect_repo_mounts(&fresh_ws);
            let readonly_mounts = collect_readonly_mounts(&fresh_ws);
            let current_manifest = fresh_ws.context_manifest.clone().unwrap_or_default();
            let ws_files = BTreeMap::new();
            let data_files = BTreeMap::new();
            let empty_probed = HashSet::new();
            let comp = ScanCompleteness {
                scan_source: "EMPTY",
                ws_truncated: false,
                pds_enabled: fresh_ws
                    .process_data_store
                    .as_ref()
                    .is_some_and(|p| p.enabled),
                data_probed: false,
                data_docs_probed: false,
                single_data_docs_truncated: false,
                probed_multi_docs_mounts: &empty_probed,
                is_multi_repo: !repo_mounts.is_empty(),
                repo_mounts: &repo_mounts,
            };
            let (proposed_manifest, suggested_common_goal, change_summary) =
                validate_and_merge_synthesized_manifest(
                    &audit_json,
                    &current_manifest,
                    &ws_files,
                    &data_files,
                    &repo_mounts,
                    &readonly_mounts,
                    &comp,
                    &verified,
                    &secrets,
                );
            let governance_suggestions = parse_governance_suggestions(&audit_json, &secrets);
            let stale_doc_hints = parse_audit_stale_doc_hints(&audit_json, &verified, &secrets);
            let (anchor_preview, anchor_preview_budget) = render_anchor_preview_for_manifest(
                &fresh_ws,
                &proposed_manifest,
                gov_policy.as_ref(),
                None,
            );
            let mut warnings = Vec::new();
            if workspace_was_active {
                warnings.push(
                    "本次巡检在工作区 ACTIVE 期间并行只读执行，应用前请确认最新改动未冲突。".into(),
                );
            }
            let proposal = ContextRefreshPreviewResponse {
                workspace_id: fresh_ws.workspace_id.clone(),
                metadata_version: fresh_ws.metadata_version.max(1),
                workspace_status: fresh_ws.status,
                scan_source: "ACP_AUDIT".into(),
                effective_mode: "ACP_AUDIT".into(),
                llm_available: false,
                llm_endpoint_label: None,
                data_repo_branch: fresh_ws.data_repo_branch.clone(),
                data_repo_head_sha: fresh_ws.data_repo_head_sha.clone(),
                multi_repo_heads: collect_multi_repo_heads(&fresh_ws),
                data_hotspots: vec![],
                common_goal: fresh_ws.common_goal.clone(),
                current_manifest,
                proposed_manifest,
                unassigned_docs: vec![],
                workspace_file_candidates: vec![],
                warnings: warnings.clone(),
                shared_context_hints: vec![],
                suggested_common_goal,
                llm_error_detail: None,
                anchor_preview,
                anchor_preview_budget,
                change_summary,
                dead_links: vec![],
                stale_doc_hints,
                governance_diagnostics: vec![],
                latest_audit_job: None,
                implicit_t3_docs_count: 0,
                scanned_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            };
            if let Ok(lease) = repo_handle.acquire() {
                let _ = lease
                    .complete_context_refresh_audit_job(
                        &ws_clone.workspace_id,
                        &sup_job_id,
                        &proposal,
                        &governance_suggestions,
                        &warnings,
                    )
                    .await;
            }
            finalized = true;
            break;
        }
        if !finalized {
            self_inspection
                .counters
                .record_audit_timeout(&audit_profile_label)
                .await;
            if let Ok(lease) = repo_handle.acquire() {
                let _ = lease
                    .fail_context_refresh_audit_job(
                        &ws_clone.workspace_id,
                        &sup_job_id,
                        "隔离只读 ACP 巡检轮询超时，已强制中止",
                    )
                    .await;
            }
            let cancel_path = format!(
                "/agent/v1/workspaces/{}/context-refresh/audit/{}/cancel",
                ws_clone.workspace_id, sup_job_id
            );
            let _ = transport
                .post_json(
                    &sup_node_id,
                    &cancel_path,
                    &serde_json::json!({}),
                    Some(Duration::from_secs(5)),
                )
                .await;
        }
    });

    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(lease.get_context_refresh_audit_job(ws_id, &job_id).await?)
}

pub(crate) async fn get_latest_workspace_context_refresh_audit(
    s: &HttpState,
    ws_id: &str,
) -> Result<Option<ContextRefreshAuditJob>, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(lease.get_latest_context_refresh_audit_job(ws_id).await?)
}

pub(crate) async fn get_workspace_context_refresh_audit(
    s: &HttpState,
    ws_id: &str,
    job_id: &str,
) -> Result<ContextRefreshAuditJob, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(lease.get_context_refresh_audit_job(ws_id, job_id).await?)
}

pub(crate) async fn cancel_workspace_context_refresh_audit(
    s: &HttpState,
    ws_id: &str,
    job_id: &str,
) -> Result<ContextRefreshAuditJob, AppHttpError> {
    let (node_opt, job) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let ws = lease.get_workspace(ws_id).await?;
        let job = lease.get_context_refresh_audit_job(ws_id, job_id).await?;
        (ws.assigned_node_id, job)
    };
    if job.status == ContextRefreshAuditStatus::Running
        && let Some(node_id) = node_opt
        && s.transport.is_tunnel_connected(&node_id).await
    {
        let cancel_path =
            format!("/agent/v1/workspaces/{ws_id}/context-refresh/audit/{job_id}/cancel");
        let _ = s
            .transport
            .post_empty(&node_id, &cancel_path, Some(Duration::from_secs(5)))
            .await;
    }
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(lease
        .transition_context_refresh_audit_status(
            ws_id,
            job_id,
            ContextRefreshAuditStatus::Cancelled,
        )
        .await?)
}

pub(crate) async fn discard_workspace_context_refresh_audit(
    s: &HttpState,
    ws_id: &str,
    job_id: &str,
) -> Result<ContextRefreshAuditJob, AppHttpError> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(lease
        .transition_context_refresh_audit_status(
            ws_id,
            job_id,
            ContextRefreshAuditStatus::Discarded,
        )
        .await?)
}

pub(crate) async fn apply_workspace_context_refresh(
    s: &HttpState,
    ws_id: &str,
    req: ContextRefreshApplyRequest,
) -> Result<ContextRefreshApplyResponse, AppHttpError> {
    if req.reanchor_only
        && (req.common_goal.is_some()
            || req.context_manifest.is_some()
            || req.create_starter_charter)
    {
        return Err(TaskFlowError::InvalidRequest(
            "reanchor_only cannot be combined with manifest, goal, or starter charter actions"
                .into(),
        )
        .into());
    }

    let now_str = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let (cur_ws, candidate_node_pre) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;

        let cur_ws = lease.get_workspace(ws_id).await?;
        if let Some(expected_ver) = req.expected_metadata_version
            && expected_ver != cur_ws.metadata_version
        {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{ws_id}' metadata_version changed concurrently (expected v{expected_ver}, current v{})",
                cur_ws.metadata_version
            ))
            .into());
        }

        let cand = if !matches!(
            cur_ws.status,
            WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
        ) && cur_ws.current_epoch > 0
            && let Some(ref node_id) = cur_ws.assigned_node_id
            && let Ok(node) = lease.get_node(node_id).await
            && node.node.admin_status != NodeAdminStatus::Offline
            && node.node.health_status == NodeHealthStatus::Healthy
            && !node.node.endpoint.trim().is_empty()
            && !taskflow_proto::is_sim_endpoint(&node.node.endpoint)
        {
            Some(node_id.clone())
        } else {
            None
        };
        (cur_ws, cand)
    };

    let is_builtin_git = matches!(cur_ws.git_source, GitRepoSource::BuiltinManaged { .. });
    let online_node_target_pre = match candidate_node_pre {
        Some(node_id) if s.transport.is_tunnel_connected(&node_id).await => Some(node_id),
        _ => None,
    };

    let mut warnings = Vec::new();
    let mut starter_charter_written = false;
    let mut offline_pruned_deliveries = 0usize;
    let mut workspace_commit_sha = None;

    let mut updated = if req.reanchor_only {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        lease
            .bump_workspace_metadata_version_cas(ws_id, req.expected_metadata_version)
            .await?
    } else {
        let mut manifest = req
            .context_manifest
            .clone()
            .or_else(|| cur_ws.context_manifest.clone())
            .unwrap_or_default();
        manifest.drift_hints.clear();
        manifest.last_refreshed_at = Some(now_str.clone());
        manifest.last_refresh_mode = Some(
            req.refresh_mode
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("MANUAL")
                .to_ascii_uppercase(),
        );

        let mut file_ops = Vec::new();
        let wants_offline_sanitize = online_node_target_pre.is_none()
            && is_builtin_git
            && matches!(
                cur_ws.status,
                WorkspaceStatus::Idle
                    | WorkspaceStatus::Unbound
                    | WorkspaceStatus::Completed
                    | WorkspaceStatus::Paused
            );
        if wants_offline_sanitize {
            let keep_active_repo_ids = cur_ws
                .process_data_store
                .as_ref()
                .filter(|p| p.enabled && p.is_multi_repo())
                .map(|p| p.effective_repos().into_iter().map(|r| r.repo_id).collect());
            file_ops.push(WorkspaceFileOp::SanitizeContextJson {
                prune_recent_delivery_keys: Vec::new(),
                rebuild_t2_memory: true,
                keep_active_repo_ids,
                prune_reclaimed_subsessions: true,
            });
        }

        let mut want_starter_charter = false;
        if req.create_starter_charter {
            let can_write_starter = matches!(
                cur_ws.status,
                WorkspaceStatus::Unbound | WorkspaceStatus::Idle | WorkspaceStatus::Completed
            ) && is_builtin_git;
            let head_has_charter = if is_builtin_git
                && let Ok(gl) = s.git_handle.acquire()
                && let Some(ref sha) = cur_ws.head_commit_sha
            {
                gl.list_files_at_commit(&cur_ws.workspace_id, sha)
                    .await
                    .map(|list| {
                        list.iter()
                            .any(|e| normalize_manifest_rel_key(&e.path) == "artifacts/charter.md")
                    })
                    .unwrap_or(false)
            } else {
                false
            };
            if !can_write_starter {
                warnings.push(
                    "仅支持 BuiltinGit 工作区在空闲/未绑定状态生成初始 artifacts/charter.md，已安全跳过。"
                        .into(),
                );
            } else if head_has_charter {
                warnings.push("工作区已存在 artifacts/charter.md，未覆盖现有内容。".into());
                if !manifest
                    .tier0_charter_files
                    .iter()
                    .any(|p| normalize_manifest_rel_key(p) == "artifacts/charter.md")
                    && manifest.tier0_charter_files.len() < 32
                {
                    manifest
                        .tier0_charter_files
                        .push("artifacts/charter.md".to_string());
                }
            } else {
                want_starter_charter = true;
                let effective_goal = req
                    .common_goal
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(cur_ws.common_goal.trim());
                let mut content = format!(
                    "# 工作区核心宪法与开发边界（{}）\n\n## 全局目标\n\n{}\n\n## 核心红线与补充约束\n\n",
                    cur_ws.name, effective_goal
                );
                if manifest.charter_notes.is_empty() {
                    content.push_str("- 严禁未经核验擅自修改 T0 核心架构与安全不变量。\n");
                } else {
                    for n in &manifest.charter_notes {
                        content.push_str(&format!("- {}\n", n.trim()));
                    }
                }
                file_ops.push(WorkspaceFileOp::CreateIfMissing {
                    path: "artifacts/charter.md".into(),
                    content,
                });
                if !manifest
                    .tier0_charter_files
                    .iter()
                    .any(|p| normalize_manifest_rel_key(p) == "artifacts/charter.md")
                    && manifest.tier0_charter_files.len() < 32
                {
                    manifest
                        .tier0_charter_files
                        .push("artifacts/charter.md".to_string());
                }
            }
        }

        let goal_changed = req
            .common_goal
            .as_ref()
            .is_some_and(|g| g.trim() != cur_ws.common_goal.trim());
        let auto_dispatch = matches!(
            cur_ws.status,
            WorkspaceStatus::Idle | WorkspaceStatus::Completed
        );
        let (patched, commit_outcome) = commit_context_refresh_files_and_patch_metadata(
            s,
            ws_id,
            file_ops,
            cur_ws.head_commit_sha.as_deref(),
            "chore(context): apply streamlined context refresh and hygiene",
            auto_dispatch,
            req.expected_metadata_version,
            req.common_goal.clone(),
            Some(manifest),
        )
        .await?;
        if let Some(outcome) = commit_outcome {
            workspace_commit_sha = Some(outcome.commit_sha.clone());
            if want_starter_charter {
                starter_charter_written = true;
            }
            if wants_offline_sanitize {
                offline_pruned_deliveries = outcome.pruned_delivery_count;
            }
            if !outcome.conflicts.is_empty() || outcome.pending_sync {
                warnings.push(format!(
                    "已原子提交上下文更新（{}），节点文件同步状态：{}",
                    &outcome.commit_sha[..outcome.commit_sha.len().min(8)],
                    if outcome.message.trim().is_empty() {
                        "pending_sync / conflicts".to_string()
                    } else {
                        outcome.message
                    }
                ));
            }
        }
        if goal_changed {
            s.triage_coord
                .notify_workspace_catalog_changed("workspace_context_refreshed");
        }
        patched
    };

    let (candidate_node_id, gov_update) = {
        let lease = s
            .repo_handle
            .acquire()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let _ = lease
            .update_workspace_harvest_audit(&updated.workspace_id, None)
            .await;

        let cand = if !matches!(
            updated.status,
            WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
        ) && updated.current_epoch > 0
            && let Some(ref node_id) = updated.assigned_node_id
            && let Ok(node) = lease.get_node(node_id).await
            && node.node.admin_status != NodeAdminStatus::Offline
            && node.node.health_status == NodeHealthStatus::Healthy
            && !node.node.endpoint.trim().is_empty()
            && !taskflow_proto::is_sim_endpoint(&node.node.endpoint)
        {
            Some(node_id.clone())
        } else {
            None
        };

        let gov_update = match crate::control_http::resolve_governance_sync_update(&lease, &updated)
            .await
        {
            Ok(up) => up,
            Err(err) => {
                tracing::warn!(
                    workspace_id = %updated.workspace_id,
                    error = %err,
                    "compile_effective_governance_policy failed on apply_workspace_context_refresh; skipping governance payload"
                );
                crate::control_http::GovernanceSyncUpdate::Skip
            }
        };
        (cand, gov_update)
    };
    let online_node_target = match candidate_node_id {
        Some(node_id) if s.transport.is_tunnel_connected(&node_id).await => Some(node_id),
        _ => None,
    };

    let auto_hygiene = !req.reanchor_only;
    let (agent_sync_status, checkpoint_triggered, reanchor_scheduled, pruned_delivery_count) =
        if let Some(ref target_node_id) = online_node_target {
            let (sync_resp_opt, synced_gov_rev) =
                crate::control_http::send_workspace_metadata_sync_to_endpoint_full(
                    &s.transport,
                    target_node_id,
                    &updated,
                    req.force_reanchor,
                    auto_hygiene,
                    Vec::new(),
                    gov_update,
                    auto_hygiene,
                )
                .await;
            if let Some(sync_resp) = sync_resp_opt {
                if synced_gov_rev.is_some() || sync_resp.checkpoint_triggered {
                    if let Ok(lease) = s.repo_handle.acquire() {
                        if let Some(rev) = synced_gov_rev {
                            let _ = lease
                                .mark_workspace_governance_synced(&updated.workspace_id, rev)
                                .await;
                        }
                        if sync_resp.checkpoint_triggered
                            && let Ok(fresh_ws) = lease.get_workspace(ws_id).await
                        {
                            updated = fresh_ws;
                        }
                    }
                }
                let status_str = if sync_resp.checkpoint_triggered {
                    "SYNCED_AND_CHECKPOINTED"
                } else {
                    "SYNCED_DEFERRED_CHECKPOINT"
                };
                (
                    status_str.to_string(),
                    sync_resp.checkpoint_triggered,
                    sync_resp.reanchor_scheduled,
                    sync_resp.pruned_delivery_count,
                )
            } else {
                warnings.push(
                    "热同步在线计算节点未成功，新配置已持久化至 Control；将在下次心跳/激活自动拉齐。"
                        .into(),
                );
                ("SYNC_FAILED_DEFERRED".to_string(), false, false, 0)
            }
        } else {
            (
                "DEFERRED_UNTIL_ACTIVE".to_string(),
                false,
                false,
                offline_pruned_deliveries,
            )
        };

    // Never auto-apply governance_suggestions; only mark the linked audit job as APPLIED.
    if !req.reanchor_only
        && let Some(audit_job_id) = req
            .audit_job_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
        && let Ok(lease) = s.repo_handle.acquire()
        && let Err(err) = lease
            .transition_context_refresh_audit_status(
                ws_id,
                audit_job_id,
                ContextRefreshAuditStatus::Applied,
            )
            .await
    {
        warnings.push(format!("已应用清单，但更新巡检任务状态提示：{err}"));
    }

    Ok(ContextRefreshApplyResponse {
        metadata_version: updated.metadata_version.max(1),
        workspace: updated,
        agent_sync_status,
        checkpoint_triggered,
        reanchor_scheduled,
        pruned_delivery_count,
        starter_charter_written,
        workspace_commit_sha,
        warnings,
        applied_at: now_str,
    })
}

pub(crate) async fn apply_workspace_governance_action(
    s: &HttpState,
    ws_id: &str,
    req: ApplyWorkspaceGovernanceActionRequest,
) -> TaskFlowResult<ApplyWorkspaceGovernanceActionResponse> {
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let outcome = lease
        .apply_workspace_governance_action_atomic(ws_id, &req)
        .await?;
    let sync_status = if outcome.changed {
        if req.sync_if_online {
            let ws_key = outcome.workspace.workspace_id.clone();
            let (_dispatched, pending) =
                crate::resource_sync::propagate_workspace_resource_updates(
                    &lease,
                    &s.transport,
                    std::slice::from_ref(&ws_key),
                )
                .await;
            if pending > 0 {
                tracing::warn!(
                    workspace_id = %ws_key,
                    pending,
                    "propagate_workspace_resource_updates left pending updates after apply_workspace_governance_action"
                );
            }
            crate::resource_sync::broadcast_governance_policy_updates(
                &lease,
                &s.transport,
                std::slice::from_ref(&ws_key),
            )
            .await
            .into_iter()
            .next()
            .map(|r| match r.detail {
                Some(d) if !d.is_empty() && r.status != "SYNCED" => format!("{}: {}", r.status, d),
                _ => r.status,
            })
        } else {
            None
        }
    } else {
        Some("UNCHANGED".into())
    };
    Ok(ApplyWorkspaceGovernanceActionResponse {
        workspace_id: outcome.workspace.workspace_id.clone(),
        applied_kind: outcome.applied_kind,
        summary: outcome.summary,
        governance: Some(outcome.governance),
        workspace: Some(outcome.workspace),
        sync_status,
        warnings: outcome.warnings,
    })
}

// ---------------------------------------------------------------------------
// Streamlined background auto-calibration (Target-EMA + implicit T3 + no HybridLlm)
// ---------------------------------------------------------------------------

pub(crate) enum AutoCalibrateTrigger {
    WorkspaceIdleMilestone,
    TurnCompleted {
        #[allow(dead_code)]
        item_id: Option<String>,
        turn_id: Option<String>,
        harvest: Option<Box<TurnHarvestRecord>>,
        changed_files: Vec<String>,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct AutoCalibrateSummary {
    pub archived_t3_count: usize,
    pub attached_specs_count: usize,
    pub adjusted_weights_count: usize,
    pub pruned_specs_count: usize,
    pub drift_hints_count: usize,
    pub pending_proposals_added: usize,
    pub agent_synced: bool,
}

static AUTO_CAL_LAST_ATTEMPT: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();
static AUTO_CAL_INFLIGHT: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

struct AutoCalInflightGuard {
    ws_id: String,
}

impl Drop for AutoCalInflightGuard {
    fn drop(&mut self) {
        if let Ok(mut set) = AUTO_CAL_INFLIGHT
            .get_or_init(|| Mutex::new(HashSet::new()))
            .lock()
        {
            set.remove(&self.ws_id);
        }
    }
}

fn push_bounded_drift_hint(hints: &mut Vec<String>, raw: String) {
    if hints.len() >= 8 {
        return;
    }
    let clean: String = raw
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .chars()
        .take(156)
        .collect();
    if !clean.is_empty() && !hints.iter().any(|h| h == &clean) {
        hints.push(clean);
    }
}

fn compute_target_ema_weight(current: u8, locked: bool, weighted_score: usize, max_cap: u8) -> u8 {
    if locked {
        return current;
    }
    let cap = max_cap.clamp(60, 95);
    let target = match weighted_score {
        s if s >= 14 => cap.min(95),
        s if s >= 9 => cap.min(89),
        s if s >= 5 => cap.min(82),
        s if s >= 2 => cap.min(74),
        s if s >= 1 => 68u8,
        _ => 60u8,
    };
    let cur = current.clamp(60, cap);
    if target > cur {
        cur.saturating_add((target - cur).min(6))
    } else if target < cur {
        cur.saturating_sub((cur - target).min(6))
    } else {
        cur
    }
}

fn build_turn_feature_proposal(
    manifest: &WorkspaceContextManifest,
    changed_files: &[String],
    harvest: Option<&TurnHarvestRecord>,
    turn_id: Option<&str>,
    writable_repo_mounts: &[(String, String)],
) -> Option<PendingFeatureProposal> {
    if manifest.pending_feature_proposals.len() >= MAX_PENDING_PROPOSALS {
        return None;
    }
    let design_doc = changed_files
        .iter()
        .chain(
            harvest
                .map(|h| &h.deliverables.workspace_docs)
                .into_iter()
                .flatten(),
        )
        .find(|p| {
            is_active_design_doc_path(p) && is_valid_safe_manifest_path(&normalize_scan_rel_path(p))
        })
        .map(|p| normalize_scan_rel_path(p));
    let raw_slug = design_doc
        .as_deref()
        .and_then(derive_full_doc_slug)
        .or_else(|| {
            changed_files
                .iter()
                .find_map(|p| derive_dir_prefix_candidate(p))
                .map(|d| d.replace('/', "-"))
        })?;
    let key = truncate_feature_key_slug(&raw_slug, 48);
    if key.is_empty()
        || key.chars().any(|c| c.is_control())
        || manifest
            .feature_context_map
            .iter()
            .any(|f| f.feature_key.eq_ignore_ascii_case(&key))
        || manifest
            .pending_feature_proposals
            .iter()
            .any(|p| p.entry.feature_key.eq_ignore_ascii_case(&key))
    {
        return None;
    }
    let mut prefixes = Vec::new();
    let mut seen_pref = HashSet::new();
    for p in changed_files {
        if prefixes.len() >= 4 {
            break;
        }
        if let Some(d) = derive_dir_prefix_candidate(p) {
            let norm = normalize_scan_rel_path(&d)
                .trim_end_matches('/')
                .to_string();
            if is_valid_safe_manifest_path(&norm)
                && seen_pref.insert(normalize_manifest_rel_key(&norm))
            {
                prefixes.push(norm);
            }
        }
    }
    let kws: Vec<String> = key
        .split('-')
        .filter(|s| s.len() >= 3 && !taskflow_proto::is_noisy_generic_feature_keyword(s))
        .take(6)
        .map(str::to_string)
        .collect();
    let mut specs = Vec::new();
    if let Some(ref d) = design_doc
        && is_valid_safe_manifest_path(d)
    {
        specs.push(d.clone());
    }
    let mut evidence = Vec::new();
    let mut seen_ev = HashSet::new();
    if let Some(ref d) = design_doc
        && is_valid_safe_manifest_path(d)
        && seen_ev.insert(normalize_manifest_rel_key(d))
    {
        evidence.push(d.clone());
    }
    for p in changed_files {
        if evidence.len() >= 6 {
            break;
        }
        let norm = normalize_scan_rel_path(p);
        if is_valid_safe_manifest_path(&norm) && seen_ev.insert(normalize_manifest_rel_key(&norm)) {
            evidence.push(norm);
        }
    }
    let reason = harvest
        .map(|h| clip_chars(&h.summary, 120))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "检测到新增特性轮次未命中既有 T1 映射".into());
    let mut repo_ids = Vec::new();
    let mut seen_repos = HashSet::new();
    if !writable_repo_mounts.is_empty() {
        for p in changed_files {
            if let ManifestPathScope::MultiDataRepo { repo_id, .. } =
                classify_manifest_path_scope(p, true, writable_repo_mounts)
                && is_canonical_repo_id(&repo_id)
                && seen_repos.insert(repo_id.clone())
                && repo_ids.len() < MAX_FEATURE_ITEMS
            {
                repo_ids.push(repo_id);
            }
        }
    }
    Some(PendingFeatureProposal {
        entry: FeatureContextEntry {
            feature_key: key,
            match_keywords: kws,
            spec_files: specs,
            path_prefixes: prefixes,
            repo_ids,
            weight: 80,
            ..Default::default()
        },
        reason,
        source_turn_id: turn_id.map(str::to_string),
        evidence_paths: evidence,
        proposed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
    })
}

fn attach_turn_design_docs(manifest: &mut WorkspaceContextManifest, all_paths: &[String]) -> usize {
    let mut attached = 0usize;
    for raw_p in all_paths {
        let norm = normalize_scan_rel_path(raw_p);
        if !is_active_design_doc_path(&norm) || !is_valid_safe_manifest_path(&norm) {
            continue;
        }
        let Some(idx) = match_unique_feature_idx_by_doc_slug(&norm, &manifest.feature_context_map)
        else {
            continue;
        };
        let feat = &mut manifest.feature_context_map[idx];
        if feat.locked || feat.spec_files.len() >= MAX_FEATURE_ITEMS {
            continue;
        }
        let norm_key = normalize_manifest_rel_key(&norm);
        if !feat
            .spec_files
            .iter()
            .any(|s| normalize_manifest_rel_key(s) == norm_key)
        {
            feat.spec_files.push(norm);
            attached += 1;
        }
    }
    attached
}

fn apply_turn_completed_delta_to_manifest(
    manifest: &mut WorkspaceContextManifest,
    kind: TurnChangeKind,
    text_lower: &str,
    all_paths: &[String],
    proposal_opt: Option<&PendingFeatureProposal>,
) -> AutoCalibrateSummary {
    let mut summary = AutoCalibrateSummary::default();
    if kind == TurnChangeKind::ResearchQa {
        return summary;
    }
    let max_cap = manifest.tier_weights.t0.saturating_sub(5).clamp(80, 95);
    let mut matched_indices = HashSet::new();
    for (idx, f) in manifest.feature_context_map.iter().enumerate() {
        if !feature_matches_text_or_paths(f, text_lower, all_paths).is_empty() {
            matched_indices.insert(idx);
        }
    }
    for (idx, f) in manifest.feature_context_map.iter_mut().enumerate() {
        if f.locked {
            continue;
        }
        let prev = f.weight;
        if matched_indices.contains(&idx) {
            f.weight = f.weight.saturating_add(2).min(max_cap);
        } else if f.weight > 90 {
            f.weight = f.weight.saturating_sub(2).max(70);
        } else if f.weight > 82 {
            f.weight = f.weight.saturating_sub(1).max(70);
        }
        if f.weight != prev {
            summary.adjusted_weights_count += 1;
        }
    }
    summary.attached_specs_count = attach_turn_design_docs(manifest, all_paths);
    if kind == TurnChangeKind::Feature
        && matched_indices.is_empty()
        && let Some(prop) = proposal_opt
        && manifest.pending_feature_proposals.len() < MAX_PENDING_PROPOSALS
        && !manifest
            .feature_context_map
            .iter()
            .any(|f| f.feature_key.eq_ignore_ascii_case(&prop.entry.feature_key))
        && !manifest.pending_feature_proposals.iter().any(|p| {
            p.entry
                .feature_key
                .eq_ignore_ascii_case(&prop.entry.feature_key)
        })
    {
        manifest.pending_feature_proposals.push(prop.clone());
        summary.pending_proposals_added += 1;
    }
    summary
}

fn apply_idle_milestone_to_manifest(
    next_manifest: &mut WorkspaceContextManifest,
    completed_acp: &[TaskItem],
    ws_files_opt: Option<&BTreeMap<String, u64>>,
    pds_enabled: bool,
    repo_mounts: &[(String, String)],
    data_files_opt: Option<&BTreeMap<String, u64>>,
) -> AutoCalibrateSummary {
    let mut summary = AutoCalibrateSummary::default();
    let max_cap = next_manifest
        .tier_weights
        .t0
        .saturating_sub(5)
        .clamp(80, 95);

    // Hot window (latest 5 turns, weight 2x) + warm window (turns 6..20, weight 1x)
    for feat in &mut next_manifest.feature_context_map {
        if feat.locked {
            continue;
        }
        let mut weighted_score = 0usize;
        for (idx, it) in completed_acp.iter().take(20).enumerate() {
            let mult = if idx < 5 { 2usize } else { 1usize };
            let changed = extract_item_turn_changed_files(it);
            let txt = format!(
                "{}\n{}",
                it.name,
                it.turn_harvest
                    .as_ref()
                    .map(|h| h.summary.as_str())
                    .unwrap_or("")
            )
            .to_ascii_lowercase();
            let hits = feature_matches_text_or_paths(feat, &txt, &changed);
            if !hits.is_empty() {
                let code_hit = feat.path_prefixes.iter().any(|pref| {
                    changed
                        .iter()
                        .any(|c| taskflow_proto::path_matches_prefix(c, pref))
                });
                weighted_score += mult * if code_hit { 3 } else { 1 };
            }
        }
        let next_w = compute_target_ema_weight(feat.weight, feat.locked, weighted_score, max_cap);
        if next_w != feat.weight {
            feat.weight = next_w;
            summary.adjusted_weights_count += 1;
        }
    }

    // Recompute concise drift_hints
    let mut hints = Vec::new();
    if next_manifest.tier0_charter_files.is_empty()
        && next_manifest.tier2_index_files.is_empty()
        && next_manifest.feature_context_map.is_empty()
    {
        push_bounded_drift_hint(
            &mut hints,
            "context_manifest 尚未初始化，建议执行「强制刷新上下文」初始化 T0–T2".into(),
        );
    }
    for feat in &next_manifest.feature_context_map {
        if feat.match_keywords.is_empty() && feat.path_prefixes.is_empty() {
            push_bounded_drift_hint(
                &mut hints,
                format!(
                    "死特性 `{}` 缺少关键词与路径前缀，无法自动路由",
                    feat.feature_key
                ),
            );
        }
    }
    if let Some(ws_files) = ws_files_opt {
        for p in &next_manifest.tier2_index_files {
            let norm = normalize_scan_rel_path(p);
            if let Some(&sz) = ws_files.get(&norm)
                && sz > T2_DOC_SIZE_WARN_BYTES
            {
                push_bounded_drift_hint(
                    &mut hints,
                    format!(
                        "T2 索引 `{norm}` 达 {} KiB（建议 ≤ 200 KiB 拆分归档）",
                        sz / 1024
                    ),
                );
            }
        }
        for p in &next_manifest.tier0_charter_files {
            let norm = normalize_scan_rel_path(p);
            let scope = classify_manifest_path_scope(&norm, pds_enabled, repo_mounts);
            let exists = match scope {
                ManifestPathScope::Workspace => ws_files.contains_key(&norm),
                ManifestPathScope::SingleDataRepo | ManifestPathScope::MultiDataRepo { .. } => {
                    match data_files_opt {
                        Some(df) => {
                            let key = normalize_manifest_rel_key(&norm);
                            df.keys().any(|k| normalize_manifest_rel_key(k) == key)
                        }
                        // No $DATA snapshot available during offline idle calibration: stay conservative.
                        None => true,
                    }
                }
            };
            if !exists {
                push_bounded_drift_hint(&mut hints, format!("T0 文档 `{norm}` 在快照中未找到"));
            }
        }
    }
    hints.truncate(8);
    next_manifest.drift_hints = hints;
    next_manifest.last_auto_calibrated_at =
        Some(Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true));
    summary.drift_hints_count = next_manifest.drift_hints.len();
    summary
}

pub(crate) async fn maybe_auto_calibrate_workspace_context(
    repo_handle: &ServiceHandle<TaskFlowRepo>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    ws_id: &str,
    trigger: AutoCalibrateTrigger,
) -> Option<AutoCalibrateSummary> {
    let repo = repo_handle.acquire().ok()?.clone();
    maybe_auto_calibrate_workspace_context_with_repo(
        &repo,
        git_handle,
        Some(transport),
        ws_id,
        trigger,
        5,
        1800,
    )
    .await
}

pub(crate) async fn maybe_auto_calibrate_workspace_context_with_repo(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: Option<&AgentTransport>,
    ws_id: &str,
    trigger: AutoCalibrateTrigger,
    min_completed_turns: usize,
    cooldown_secs: i64,
) -> Option<AutoCalibrateSummary> {
    let is_idle_milestone = matches!(trigger, AutoCalibrateTrigger::WorkspaceIdleMilestone);
    if is_idle_milestone
        && cooldown_secs > 0
        && let Ok(map) = AUTO_CAL_LAST_ATTEMPT
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
        && let Some(prev) = map.get(ws_id)
        && prev.elapsed() < Duration::from_secs(cooldown_secs as u64)
    {
        return None;
    }
    let inserted = AUTO_CAL_INFLIGHT
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .map(|mut s| s.insert(ws_id.to_string()))
        .unwrap_or(false);
    if !inserted {
        return None;
    }
    let _inflight_guard = AutoCalInflightGuard {
        ws_id: ws_id.to_string(),
    };

    let ws = repo.get_workspace(ws_id).await.ok()?;
    if ws.status == WorkspaceStatus::Migrating {
        return None;
    }
    let orig_manifest = ws.context_manifest.clone()?;
    // Legacy HybridLlm is treated identically to Deterministic (no background LLM call).
    if orig_manifest.auto_refresh_policy == ContextAutoRefreshPolicy::Off {
        return None;
    }

    let pds_enabled = ws.process_data_store.as_ref().is_some_and(|p| p.enabled);
    let repo_mounts = collect_repo_mounts(&ws);
    let readonly_mounts = collect_readonly_mounts(&ws);
    let writable_repo_mounts: Vec<(String, String)> = repo_mounts
        .iter()
        .filter(|(_, m)| {
            let ml = normalize_scan_rel_path(m)
                .trim_end_matches('/')
                .to_ascii_lowercase();
            !readonly_mounts.contains(&ml)
        })
        .cloned()
        .collect();

    let mut next_manifest = orig_manifest.clone();
    let summary = match &trigger {
        AutoCalibrateTrigger::TurnCompleted {
            turn_id,
            harvest,
            changed_files,
            ..
        } => {
            let norm_changed: Vec<String> = changed_files
                .iter()
                .map(|p| normalize_scan_rel_path(p))
                .filter(|p| !p.is_empty() && !is_ignored_scan_path(p))
                .collect();
            let mut all_paths = norm_changed.clone();
            if let Some(th) = harvest.as_deref() {
                for d in &th.deliverables.workspace_docs {
                    let norm = normalize_scan_rel_path(d);
                    if !is_placeholder_harvest_doc(&norm)
                        && !all_paths.iter().any(|p| p.eq_ignore_ascii_case(&norm))
                    {
                        all_paths.push(norm);
                    }
                }
            }
            let text_buf = harvest
                .as_deref()
                .map(|h| h.summary.as_str())
                .unwrap_or("")
                .to_lowercase();
            let kind = classify_turn_change_kind(harvest.as_deref(), &norm_changed, &text_buf);
            if kind == TurnChangeKind::ResearchQa {
                return None;
            }
            let proposal_opt = (kind == TurnChangeKind::Feature)
                .then(|| {
                    build_turn_feature_proposal(
                        &next_manifest,
                        &norm_changed,
                        harvest.as_deref(),
                        turn_id.as_deref(),
                        &writable_repo_mounts,
                    )
                })
                .flatten();
            apply_turn_completed_delta_to_manifest(
                &mut next_manifest,
                kind,
                &text_buf,
                &all_paths,
                proposal_opt.as_ref(),
            )
        }
        AutoCalibrateTrigger::WorkspaceIdleMilestone => {
            if matches!(
                ws.status,
                WorkspaceStatus::Active
                    | WorkspaceStatus::AwaitingInput
                    | WorkspaceStatus::Migrating
            ) {
                return None;
            }
            let items = repo.list_workspace_items(ws_id).await.unwrap_or_default();
            if items.iter().any(|it| it.is_blocking_serial_dispatch()) {
                return None;
            }
            let mut completed_acp: Vec<TaskItem> = items
                .into_iter()
                .filter(|it| {
                    matches!(
                        it.status,
                        TaskItemStatus::Completed | TaskItemStatus::SessionIdle
                    ) && it.driver_mode == taskflow_proto::ExecutionDriverMode::AcpAgent
                })
                .collect();
            if completed_acp.len() < min_completed_turns {
                return None;
            }
            completed_acp.sort_by(|a, b| {
                item_activity_timestamp(b)
                    .cmp(&item_activity_timestamp(a))
                    .then_with(|| b.updated_at.cmp(&a.updated_at))
            });
            let ws_files_opt: Option<BTreeMap<String, u64>> = if let Some(gh) = git_handle
                && let Ok(gl) = gh.acquire()
                && let Some(ref sha) = ws.head_commit_sha
                && let Ok(list) = gl.list_files_at_commit(ws_id, sha).await
            {
                Some(
                    list.into_iter()
                        .map(|e| (normalize_scan_rel_path(&e.path), e.size_bytes))
                        .collect(),
                )
            } else {
                None
            };
            if let Ok(mut map) = AUTO_CAL_LAST_ATTEMPT
                .get_or_init(|| Mutex::new(HashMap::new()))
                .lock()
            {
                map.insert(ws_id.to_string(), Instant::now());
            }
            apply_idle_milestone_to_manifest(
                &mut next_manifest,
                &completed_acp,
                ws_files_opt.as_ref(),
                pds_enabled,
                &repo_mounts,
                None,
            )
        }
    };

    if next_manifest == orig_manifest {
        return Some(summary);
    }

    let patched = repo
        .patch_workspace_with_expected_metadata_version(
            ws_id,
            Some(ws.metadata_version),
            PatchWorkspaceRequest {
                context_manifest: Some(next_manifest),
                ..Default::default()
            },
        )
        .await;
    let updated_ws = match patched {
        Ok(ws) => ws,
        Err(err) => {
            tracing::warn!(
                workspace_id = %ws_id,
                error = %err,
                "auto-calibrate failed persisting context_manifest"
            );
            return Some(summary);
        }
    };

    let mut out = summary;
    if let Some(tr) = transport
        && !matches!(
            updated_ws.status,
            WorkspaceStatus::Unbound | WorkspaceStatus::Paused | WorkspaceStatus::Migrating
        )
        && updated_ws.current_epoch > 0
        && let Some(ref nid) = updated_ws.assigned_node_id
        && tr.is_tunnel_connected(nid).await
    {
        let (resp_opt, _) = crate::control_http::send_workspace_metadata_sync_to_endpoint_full(
            tr,
            nid,
            &updated_ws,
            false,
            false,
            Vec::new(),
            crate::control_http::GovernanceSyncUpdate::Skip,
            false,
        )
        .await;
        out.agent_synced = resp_opt.is_some();
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use taskflow_proto::GuardEnforcementMode;

    fn test_ws() -> Workspace {
        Workspace {
            workspace_id: "WS-CTX-1".into(),
            name: "Context Test".into(),
            work_dir: "ws-ctx-1".into(),
            owner_group: "core".into(),
            common_goal: "TaskFlow development".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            status: WorkspaceStatus::Idle,
            assigned_node_id: None,
            current_epoch: 1,
            instance_token: None,
            context_revision: 1,
            head_state_id: None,
            head_commit_sha: None,
            context_digest_sha256: None,
            process_data_store: None,
            active_data_dir: None,
            data_repo_branch: None,
            data_repo_head_sha: Some("abcdef1234567890abcdef1234567890abcdef12".into()),
            data_repo_dirty_count: 0,
            data_disk_used_mb: 0,
            data_repos_state: vec![],
            node_synced_commit_sha: None,
            resource_bundle_digest: None,
            node_synced_resource_digest: None,
            shared_context_digest: None,
            node_synced_shared_context_digest: None,
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            active_task_id: None,
            active_item_id: None,
            pending_interaction: None,
            last_error: None,
            runtime_seq: 0,
            metadata_version: 1,
            context_manifest: None,
            governance_policy_revision: 0,
            last_harvest_audit: None,
            last_harvest_audited_at: None,
            last_reviewed_commits: BTreeMap::new(),
            auto_review_override: None,
            migrated_out_meta: None,
            portability_pending_creds: Vec::new(),
            activating: false,
            pending_transition: None,
            version: 1,
            created_at: "2026-12-25T00:00:00Z".into(),
            updated_at: "2026-12-25T00:00:00Z".into(),
        }
    }

    #[test]
    fn secret_redactors_mask_only_explicit_secrets_and_preserve_layout() {
        let raw = "line1\r\nAuthorization: Bearer sk-1234567890abcdef\r\nBasic auth\r\nhttps://user:pass@example.com/repo\r\nhttps://github.com/muidea/task-flow\r\n-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----\r\ntoken=custom_secret_val\r\n";
        let scrubbed_layout = sanitize_document_inline_secrets_preserve_layout(
            raw,
            &["custom_secret_val".to_string()],
        );
        assert!(scrubbed_layout.contains("\r\n"));
        assert!(scrubbed_layout.contains("Authorization: Bearer sk-1234567890abcdef"));
        assert!(scrubbed_layout.contains("Basic auth"));
        assert!(scrubbed_layout.contains("https://user:pass@example.com/repo"));
        assert!(scrubbed_layout.contains("https://github.com/muidea/task-flow"));
        assert!(scrubbed_layout.contains("-----BEGIN PRIVATE KEY-----"));
        assert!(!scrubbed_layout.contains("custom_secret_val"));
        assert!(scrubbed_layout.contains("token=[REDACTED]"));

        let compact = sanitize_excerpt_inline_secrets(raw, &["custom_secret_val".to_string()]);
        assert_eq!(compact, scrubbed_layout);
    }

    #[test]
    fn rule_mode_seeds_blank_manifest_and_prunes_dead_links_with_implicit_t3() {
        let mut ws_files = BTreeMap::new();
        ws_files.insert("README.md".into(), 1200);
        ws_files.insert("artifacts/product_spec.md".into(), 2400);
        ws_files.insert("artifacts/design_auth.md".into(), 1500);
        ws_files.insert("artifacts/report_old.md".into(), 900);
        let data_files = BTreeMap::new();
        let mounts = HashSet::new();
        let comp = ScanCompleteness {
            scan_source: "LIVE_NODE",
            ws_truncated: false,
            pds_enabled: false,
            data_probed: true,
            data_docs_probed: true,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &mounts,
            is_multi_repo: false,
            repo_mounts: &[],
        };

        let empty_readonly = HashSet::new();
        let (seeded, summary) = build_rule_manifest(
            &WorkspaceContextManifest::default(),
            &ws_files,
            &data_files,
            &[],
            &empty_readonly,
            &comp,
        );
        assert_eq!(
            seeded.tier0_charter_files,
            vec!["artifacts/product_spec.md"]
        );
        assert_eq!(seeded.tier2_index_files, vec!["README.md"]);
        assert_eq!(seeded.feature_context_map.len(), 1);
        assert_eq!(seeded.feature_context_map[0].feature_key, "auth");
        assert!(seeded.tier3_archive_files.is_empty());
        assert!(!summary.is_empty());

        let stale = WorkspaceContextManifest {
            tier0_charter_files: vec![
                "artifacts/product_spec.md".into(),
                "artifacts/gone.md".into(),
            ],
            tier2_index_files: vec!["README.md".into(), "missing.md".into()],
            tier3_archive_files: vec!["artifacts/report_old.md".into()],
            ..Default::default()
        };
        let (pruned, _) =
            build_rule_manifest(&stale, &ws_files, &data_files, &[], &empty_readonly, &comp);
        assert_eq!(
            pruned.tier0_charter_files,
            vec!["artifacts/product_spec.md"]
        );
        assert_eq!(pruned.tier2_index_files, vec!["README.md"]);
        assert!(pruned.tier3_archive_files.is_empty());
    }

    #[test]
    fn llm_synthesis_validator_protects_t0_strips_noise_and_rejects_unsafe_commands() {
        let current = WorkspaceContextManifest {
            tier0_charter_files: vec!["artifacts/spec.md".into()],
            tier2_index_files: vec!["README.md".into()],
            ..Default::default()
        };
        let mut ws_files = BTreeMap::new();
        ws_files.insert("artifacts/spec.md".into(), 100);
        ws_files.insert("README.md".into(), 100);
        ws_files.insert("artifacts/design_billing.md".into(), 100);
        let mut data_files = BTreeMap::new();
        data_files.insert("crates/billing/lib.rs".into(), 100);
        let mounts = HashSet::new();
        let comp = ScanCompleteness {
            scan_source: "LIVE_NODE",
            ws_truncated: false,
            pds_enabled: false,
            data_probed: true,
            data_docs_probed: true,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &mounts,
            is_multi_repo: false,
            repo_mounts: &[],
        };
        let llm_json = json!({
            "suggested_common_goal": "Billing & Core",
            "tier0_charter_files": ["artifacts/nonexistent.md", "../escape.md"],
            "tier2_index_files": ["README.md"],
            "features": [
                {
                    "feature_key": "billing",
                    "weight": 999,
                    "match_keywords": ["billing", "workspace", "bound_vault_secret_1234", "sk-demo-keyword"],
                    "path_prefixes": ["crates/billing", "../bad"],
                    "spec_files": ["artifacts/design_billing.md", "artifacts/missing.md"],
                    "test_commands": [
                        "cargo test -p billing",
                        "cargo test redact",
                        "TOKEN=bound_vault_secret_1234 cargo test",
                        "rm -rf / && echo hi"
                    ]
                },
                {
                    "feature_key": "leak_tfo_tok_987654",
                    "weight": 80,
                    "match_keywords": ["billing"],
                    "path_prefixes": [],
                    "spec_files": [],
                    "test_commands": ["cargo test"]
                }
            ],
            "change_summary": ["整理 billing 特性"]
        });
        let verified = VerifiedPathSet::from_maps(&ws_files, &data_files);
        let empty_readonly = HashSet::new();
        let (out, goal, summary) = validate_and_merge_synthesized_manifest(
            &llm_json,
            &current,
            &ws_files,
            &data_files,
            &[],
            &empty_readonly,
            &comp,
            &verified,
            &[
                "bound_vault_secret_1234".to_string(),
                "tfo_tok_987654".to_string(),
            ],
        );
        assert_eq!(out.tier0_charter_files, vec!["artifacts/spec.md"]);
        assert_eq!(out.tier2_index_files, vec!["README.md"]);
        assert_eq!(out.feature_context_map.len(), 1);
        let f = &out.feature_context_map[0];
        assert_eq!(f.weight, 95);
        assert_eq!(f.match_keywords, vec!["billing", "sk-demo-keyword"]);
        assert_eq!(f.path_prefixes, vec!["crates/billing"]);
        assert_eq!(f.spec_files, vec!["artifacts/design_billing.md"]);
        assert_eq!(
            f.test_commands,
            vec!["cargo test -p billing", "cargo test redact"]
        );
        assert_eq!(goal.as_deref(), Some("Billing & Core"));
        assert_eq!(summary, vec!["整理 billing 特性"]);
    }

    #[test]
    fn target_ema_and_turn_completed_cool_saturated_weights_and_never_auto_add_feature() {
        let mut m = WorkspaceContextManifest {
            feature_context_map: vec![
                FeatureContextEntry {
                    feature_key: "alpha".into(),
                    match_keywords: vec!["alpha".into()],
                    weight: 96,
                    ..Default::default()
                },
                FeatureContextEntry {
                    feature_key: "beta".into(),
                    match_keywords: vec!["beta".into()],
                    weight: 96,
                    locked: true,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let prop = build_turn_feature_proposal(
            &m,
            &["artifacts/design_gamma.md".into()],
            None,
            Some("TRN-1"),
            &[],
        )
        .unwrap();
        let sum = apply_turn_completed_delta_to_manifest(
            &mut m,
            TurnChangeKind::Feature,
            "brand new gamma",
            &["artifacts/design_gamma.md".into()],
            Some(&prop),
        );
        // Alpha cools by -2 (unlocked > 90); Beta stays locked at 96; gamma goes to pending proposals, NOT feature_context_map.
        assert_eq!(m.feature_context_map[0].weight, 94);
        assert_eq!(m.feature_context_map[1].weight, 96);
        assert_eq!(m.feature_context_map.len(), 2);
        assert_eq!(m.pending_feature_proposals.len(), 1);
        assert_eq!(sum.pending_proposals_added, 1);

        // Target-EMA brings cold feature down toward 60 by max step 6 and separates high weights.
        assert_eq!(compute_target_ema_weight(95, false, 0, 95), 89);
        assert_eq!(compute_target_ema_weight(96, true, 0, 95), 96);
        assert_eq!(compute_target_ema_weight(70, false, 14, 95), 76);
        assert_eq!(compute_target_ema_weight(82, false, 10, 95), 88);
        assert_eq!(compute_target_ema_weight(80, false, 5, 95), 82);
    }

    #[test]
    fn stale_ref_and_anchor_preview_work_cleanly() {
        let mut data_files = BTreeMap::new();
        data_files.insert("docs/releases/v0.2.0-rc.108.md".into(), 1000);
        data_files.insert("docs/releases/v0.2.0-rc.83.md".into(), 1000);
        assert_eq!(
            find_latest_release_tag(&data_files, None).as_deref(),
            Some("v0.2.0-rc.108")
        );
        let stale_msg = detect_stale_version_or_sha(
            "当前基线版本 v0.2.0-rc.83 (`d7bc7e9`)",
            Some("v0.2.0-rc.108"),
            Some("3583757284ceb242d282137d63cc62ef09fb8e7f"),
        );
        assert!(stale_msg.is_some());

        let ws = test_ws();
        let manifest = WorkspaceContextManifest {
            tier0_charter_files: vec!["artifacts/spec.md".into()],
            tier2_index_files: vec!["README.md".into()],
            ..Default::default()
        };
        let (preview, budget) = render_anchor_preview_for_manifest(&ws, &manifest, None, None);
        assert_eq!(budget, ANCHOR_BASE_BUDGET);
        assert!(preview.contains("[TaskFlow Goal & Contract Anchor]"));
        assert!(preview.contains("artifacts/spec.md"));
        assert!(preview.contains("README.md"));
        assert!(preview.chars().count() <= budget);
    }

    #[test]
    fn design_doc_slug_auto_attaches_unique_prefix_match() {
        let mut m = WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "workorch-acp".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let attached = attach_turn_design_docs(
            &mut m,
            &["artifacts/design_v2.17_workorch_acp_routing.md".into()],
        );
        assert_eq!(attached, 1);
        assert_eq!(
            m.feature_context_map[0].spec_files,
            vec!["artifacts/design_v2.17_workorch_acp_routing.md"]
        );
    }

    #[test]
    fn path_confirmed_exists_preserves_unscanned_data_code_and_flags_missing_docs() {
        let mut ws_files = BTreeMap::new();
        ws_files.insert("artifacts/spec.md".into(), 100);
        let mut data_files = BTreeMap::new();
        data_files.insert("docs/present.md".into(), 100);
        let empty_mounts: HashSet<String> = HashSet::new();
        let comp = ScanCompleteness {
            scan_source: "LIVE_NODE",
            ws_truncated: false,
            pds_enabled: true,
            data_probed: true,
            data_docs_probed: true,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &empty_mounts,
            is_multi_repo: false,
            repo_mounts: &[],
        };
        assert!(path_confirmed_exists(
            "artifacts/spec.md",
            &ws_files,
            &data_files,
            &comp
        ));
        assert!(path_confirmed_exists(
            "crates/core/lib.rs",
            &ws_files,
            &data_files,
            &comp
        ));
        assert!(path_confirmed_exists(
            "docs/present.md",
            &ws_files,
            &data_files,
            &comp
        ));
        assert!(!path_confirmed_exists(
            "artifacts/missing.md",
            &ws_files,
            &data_files,
            &comp
        ));
        assert!(!path_confirmed_exists(
            "docs/missing.md",
            &ws_files,
            &data_files,
            &comp
        ));

        let mut probed_multi = HashSet::new();
        probed_multi.insert("services/api".to_string());
        let mounts = vec![("api".to_string(), "services/api".to_string())];
        let multi_comp = ScanCompleteness {
            scan_source: "LIVE_NODE",
            ws_truncated: false,
            pds_enabled: true,
            data_probed: true,
            data_docs_probed: true,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &probed_multi,
            is_multi_repo: true,
            repo_mounts: &mounts,
        };
        assert!(path_confirmed_exists(
            "services/api/src/lib.rs",
            &ws_files,
            &data_files,
            &multi_comp
        ));
        assert!(!path_confirmed_exists(
            "services/api/docs/missing.md",
            &ws_files,
            &data_files,
            &multi_comp
        ));
        assert!(path_confirmed_exists(
            "services/web/docs/unprobed.md",
            &ws_files,
            &data_files,
            &multi_comp
        ));
    }

    #[test]
    fn rcy_f01_llm_validator_rejects_hallucinated_and_forbidden_paths_under_pds_and_truncation() {
        let mut ws_files = BTreeMap::new();
        ws_files.insert("artifacts/spec.md".into(), 100);
        ws_files.insert("README.md".into(), 100);
        ws_files.insert("drafts/DRF-1/DRAFT.md".into(), 100);
        ws_files.insert("subsessions/sub-1/BRIEF.md".into(), 100);
        ws_files.insert("artifacts/archive/old.md".into(), 100);
        ws_files.insert("runtime/shared/x.md".into(), 100);
        let mut data_files = BTreeMap::new();
        data_files.insert("docs/guide.md".into(), 100);
        data_files.insert("docs/releases/v0.2.0.md".into(), 100);
        data_files.insert("services/api/docs/releases/v1.md".into(), 100);
        data_files.insert("docs/prototypes/p1.html".into(), 100);

        let current = WorkspaceContextManifest {
            tier0_charter_files: vec!["artifacts/spec.md".into()],
            tier2_index_files: vec!["README.md".into()],
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "core".into(),
                spec_files: vec!["crates/core/existing.rs".into()],
                ..Default::default()
            }],
            ..Default::default()
        };

        let llm_json = json!({
            "tier0_charter_files": [
                "specs/hallucinated.md",
                "drafts/DRF-1/DRAFT.md",
                "subsessions/sub-1/BRIEF.md",
                "artifacts/archive/old.md",
                "docs/releases/v0.2.0.md",
                "services/api/docs/releases/v1.md",
                "docs/prototypes/p1.html",
                "runtime/shared/x.md",
                "docs/guide.md"
            ],
            "tier2_index_files": ["specs/hallucinated.md", "README.md"],
            "features": [{
                "feature_key": "api",
                "spec_files": [
                    "services/api/src/fake.rs",
                    "specs/hallucinated.md",
                    "drafts/DRF-1/DRAFT.md",
                    "docs/releases/v0.2.0.md",
                    "docs/prototypes/p1.html",
                    "docs/guide.md"
                ]
            }]
        });

        let empty_mounts: HashSet<String> = HashSet::new();
        let mounts = vec![("api".to_string(), "services/api".to_string())];
        for comp in [
            ScanCompleteness {
                scan_source: "LIVE_NODE",
                ws_truncated: false,
                pds_enabled: true,
                data_probed: true,
                data_docs_probed: true,
                single_data_docs_truncated: false,
                probed_multi_docs_mounts: &empty_mounts,
                is_multi_repo: false,
                repo_mounts: &[],
            },
            ScanCompleteness {
                scan_source: "LIVE_NODE",
                ws_truncated: false,
                pds_enabled: true,
                data_probed: true,
                data_docs_probed: true,
                single_data_docs_truncated: false,
                probed_multi_docs_mounts: &empty_mounts,
                is_multi_repo: true,
                repo_mounts: &mounts,
            },
            ScanCompleteness {
                scan_source: "LIVE_NODE",
                ws_truncated: true,
                pds_enabled: true,
                data_probed: false,
                data_docs_probed: false,
                single_data_docs_truncated: true,
                probed_multi_docs_mounts: &empty_mounts,
                is_multi_repo: false,
                repo_mounts: &[],
            },
        ] {
            let verified = VerifiedPathSet::from_maps(&ws_files, &data_files);
            let empty_readonly = HashSet::new();
            let (out, _, _) = validate_and_merge_synthesized_manifest(
                &llm_json,
                &current,
                &ws_files,
                &data_files,
                comp.repo_mounts,
                &empty_readonly,
                &comp,
                &verified,
                &[],
            );
            assert_eq!(
                out.tier0_charter_files,
                vec!["artifacts/spec.md", "docs/guide.md"]
            );
            assert_eq!(out.tier2_index_files, vec!["README.md"]);
            assert_eq!(out.feature_context_map[0].spec_files, vec!["docs/guide.md"]);
            assert!(taskflow_storage::validate_context_manifest(&out).is_ok());
        }
    }

    #[test]
    fn rcy_f02_llm_validator_normalizes_prefixes_repos_preserves_locked_and_dedups_proposals() {
        let mut ws_files = BTreeMap::new();
        ws_files.insert("artifacts/spec.md".into(), 100);
        ws_files.insert("README.md".into(), 100);
        ws_files.insert("artifacts/locked_spec.md".into(), 100);
        let data_files = BTreeMap::new();
        let mounts = vec![("api".to_string(), "services/api".to_string())];
        let empty_probed = HashSet::new();
        let comp = ScanCompleteness {
            scan_source: "LIVE_NODE",
            ws_truncated: false,
            pds_enabled: true,
            data_probed: true,
            data_docs_probed: true,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &empty_probed,
            is_multi_repo: true,
            repo_mounts: &mounts,
        };
        let current = WorkspaceContextManifest {
            tier0_charter_files: vec!["artifacts/spec.md".into()],
            tier2_index_files: vec!["README.md".into()],
            feature_context_map: vec![
                FeatureContextEntry {
                    feature_key: "locked-keep".into(),
                    weight: 91,
                    locked: true,
                    spec_files: vec!["artifacts/locked_spec.md".into()],
                    ..Default::default()
                },
                FeatureContextEntry {
                    feature_key: "locked-omitted".into(),
                    weight: 88,
                    locked: true,
                    spec_files: vec![
                        "artifacts/locked_spec.md".into(),
                        "artifacts/dead.md".into(),
                    ],
                    ..Default::default()
                },
            ],
            pending_feature_proposals: vec![
                PendingFeatureProposal {
                    entry: FeatureContextEntry {
                        feature_key: "NEW-API".into(),
                        ..Default::default()
                    },
                    reason: "collides with LLM feature".into(),
                    source_turn_id: None,
                    evidence_paths: vec![],
                    proposed_at: "2026-12-25T00:00:00Z".into(),
                },
                PendingFeatureProposal {
                    entry: FeatureContextEntry {
                        feature_key: "Unique-Prop".into(),
                        ..Default::default()
                    },
                    reason: "keep".into(),
                    source_turn_id: None,
                    evidence_paths: vec![],
                    proposed_at: "2026-12-25T00:00:00Z".into(),
                },
            ],
            ..Default::default()
        };
        let llm_json = json!({
            "tier0_charter_files": ["artifacts/spec.md"],
            "tier2_index_files": ["README.md"],
            "features": [
                {
                    "feature_key": "new-api",
                    "weight": 82,
                    "repo_ids": ["API", "api", "UNKNOWN"],
                    "path_prefixes": ["./crates/foo", "crates//foo", "C:/foo", ".git/x", "crates/bar/", "crates/bar"],
                    "match_keywords": ["billing"],
                    "spec_files": []
                },
                {
                    "feature_key": "locked-keep",
                    "weight": 60,
                    "spec_files": []
                }
            ]
        });

        let mut verified_map = ws_files.clone();
        verified_map.insert("crates/foo/lib.rs".into(), 1);
        verified_map.insert("crates/bar/lib.rs".into(), 1);
        let verified = VerifiedPathSet::from_maps(&verified_map, &data_files);
        let empty_readonly = HashSet::new();
        let (out, _, _) = validate_and_merge_synthesized_manifest(
            &llm_json,
            &current,
            &ws_files,
            &data_files,
            &mounts,
            &empty_readonly,
            &comp,
            &verified,
            &[],
        );
        taskflow_storage::validate_context_manifest(&out).expect("must satisfy storage validator");

        let api_feat = out
            .feature_context_map
            .iter()
            .find(|f| f.feature_key == "new-api")
            .unwrap();
        assert_eq!(api_feat.repo_ids, vec!["api"]);
        assert_eq!(api_feat.path_prefixes, vec!["crates/foo", "crates/bar"]);

        let locked_keep = out
            .feature_context_map
            .iter()
            .find(|f| f.feature_key == "locked-keep")
            .unwrap();
        assert!(locked_keep.locked);
        assert_eq!(locked_keep.weight, 91);
        assert_eq!(locked_keep.spec_files, vec!["artifacts/locked_spec.md"]);

        let locked_omitted = out
            .feature_context_map
            .iter()
            .find(|f| f.feature_key == "locked-omitted")
            .unwrap();
        assert!(locked_omitted.locked);
        assert_eq!(locked_omitted.spec_files, vec!["artifacts/locked_spec.md"]);

        assert_eq!(out.pending_feature_proposals.len(), 1);
        assert_eq!(
            out.pending_feature_proposals[0].entry.feature_key,
            "Unique-Prop"
        );
    }

    #[test]
    fn rcy_f03_drift_hints_cap_at_8_and_proposal_paths_pass_storage_validation() {
        let mut hints = Vec::new();
        for i in 0..12 {
            push_bounded_drift_hint(&mut hints, format!("drift source #{i}"));
        }
        assert_eq!(hints.len(), 8);

        let mut manifest = WorkspaceContextManifest {
            tier0_charter_files: (0..10)
                .map(|i| format!("artifacts/missing_{i}.md"))
                .collect(),
            tier2_index_files: vec!["README.md".into()],
            drift_hints: hints,
            ..Default::default()
        };
        let mut ws_files = BTreeMap::new();
        ws_files.insert("README.md".into(), 100);
        let _ =
            apply_idle_milestone_to_manifest(&mut manifest, &[], Some(&ws_files), false, &[], None);
        assert_eq!(manifest.drift_hints.len(), 8);
        taskflow_storage::validate_context_manifest(&manifest).expect("8 hints must validate");

        let changed = vec![
            "../escape.md".to_string(),
            ".git/config".to_string(),
            "C:/win/file.md".to_string(),
            "artifacts/design_v2.18_new_panel.md".to_string(),
            "ARTIFACTS/DESIGN_V2.18_NEW_PANEL.MD".to_string(),
            "crates/foo/src/lib.rs".to_string(),
            "crates/FOO/src/lib.rs".to_string(),
        ];
        let prop = build_turn_feature_proposal(&manifest, &changed, None, Some("turn-1"), &[])
            .expect("should build proposal");
        manifest.pending_feature_proposals.push(prop);
        taskflow_storage::validate_context_manifest(&manifest)
            .expect("proposal paths must pass storage validation");

        let mut feat_m = WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "new-panel".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let attached = attach_turn_design_docs(
            &mut feat_m,
            &[
                "../artifacts/design_v2.18_new_panel.md".into(),
                "C:/artifacts/design_v2.18_new_panel.md".into(),
                "artifacts/design_v2.18_new_panel.md".into(),
            ],
        );
        assert_eq!(attached, 1);
        taskflow_storage::validate_context_manifest(&feat_m)
            .expect("attached spec path must pass storage validation");
    }

    #[test]
    fn explicit_multiline_secret_redacts_lf_and_crlf_while_preserving_unmanaged_pem() {
        let managed_key = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAsecret\n-----END RSA PRIVATE KEY-----";
        let raw_crlf = "before\r\n-----BEGIN RSA PRIVATE KEY-----\r\nMIIEowIBAAKCAQEAsecret\r\n-----END RSA PRIVATE KEY-----\r\nafter";
        let scrubbed =
            sanitize_document_inline_secrets_preserve_layout(raw_crlf, &[managed_key.to_string()]);
        assert_eq!(scrubbed, "before\r\n[REDACTED]\r\nafter");
        assert!(!scrubbed.contains("PRIVATE KEY"));
        assert!(!scrubbed.contains("secret"));

        let unmanaged =
            "before\n-----BEGIN PUBLIC KEY-----\nEXAMPLE\n-----END PUBLIC KEY-----\nafter";
        assert_eq!(
            sanitize_document_inline_secrets_preserve_layout(unmanaged, &[]),
            unmanaged
        );
    }

    #[test]
    fn idle_milestone_recognizes_multi_repo_data_t0() {
        let mut ws_files = BTreeMap::new();
        ws_files.insert("README.md".into(), 100);
        let mut data_files = BTreeMap::new();
        data_files.insert("magicplatform/AGENTS.md".into(), 500);
        let mounts = vec![("magicplatform".into(), "magicplatform".into())];
        let mut manifest = WorkspaceContextManifest {
            tier0_charter_files: vec!["magicplatform/AGENTS.md".into()],
            tier2_index_files: vec!["README.md".into()],
            ..Default::default()
        };
        apply_idle_milestone_to_manifest(
            &mut manifest,
            &[],
            Some(&ws_files),
            true,
            &mounts,
            Some(&data_files),
        );
        assert!(
            manifest.drift_hints.is_empty(),
            "multi-repo $DATA T0 doc must not trigger false drift: {:?}",
            manifest.drift_hints
        );
        // Offline without $DATA snapshot also stays conservative.
        apply_idle_milestone_to_manifest(&mut manifest, &[], Some(&ws_files), true, &mounts, None);
        assert!(manifest.drift_hints.is_empty());
        taskflow_storage::validate_context_manifest(&manifest).unwrap();
    }

    #[test]
    fn stale_doc_hints_handles_multi_repo_semver_and_skips_history_rows() {
        let mut data_files = BTreeMap::new();
        data_files.insert("magicwebsite/docs/releases/v2.3.0.md".into(), 100);
        data_files.insert("magicwebsite/docs/releases/v2.1.0.md".into(), 100);
        assert_eq!(
            find_latest_release_tag(&data_files, Some("magicwebsite")).as_deref(),
            Some("v2.3.0")
        );
        assert!(
            detect_stale_version_or_sha(
                "当前基线版本 v2.1.0",
                Some("v2.3.0"),
                Some("abcdef1234567890"),
            )
            .is_some()
        );
        assert!(
            detect_stale_version_or_sha(
                "| 版本 | 变更 |\n升级自 v2.1.0 -> v2.3.0\n标签对象 `1234567`",
                Some("v2.3.0"),
                Some("abcdef1234567890"),
            )
            .is_none()
        );
    }

    #[test]
    fn rule_and_audit_preserve_valid_locked_paths_and_infer_repo_ids() {
        let mut ws_files = BTreeMap::new();
        ws_files.insert("artifacts/spec.md".into(), 100);
        ws_files.insert("README.md".into(), 100);
        let data_files = BTreeMap::new();
        let probed = HashSet::new();
        let comp = ScanCompleteness {
            scan_source: "LIVE_NODE",
            ws_truncated: false,
            pds_enabled: true,
            data_probed: true,
            data_docs_probed: true,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &probed,
            is_multi_repo: true,
            repo_mounts: &[("web".into(), "magicwebsite".into())],
        };
        let cur = WorkspaceContextManifest {
            tier0_charter_files: vec!["artifacts/spec.md".into()],
            tier2_index_files: vec!["README.md".into()],
            locked_paths: vec![
                "artifacts/".into(),
                "artifacts/spec.md".into(),
                "artifacts/deleted.md".into(),
            ],
            ..Default::default()
        };
        let empty_readonly = HashSet::new();
        let (rule_out, _) = build_rule_manifest(
            &cur,
            &ws_files,
            &data_files,
            comp.repo_mounts,
            &empty_readonly,
            &comp,
        );
        assert_eq!(
            rule_out.locked_paths,
            vec!["artifacts/", "artifacts/spec.md"]
        );
        taskflow_storage::validate_context_manifest(&rule_out).unwrap();

        let prop = build_turn_feature_proposal(
            &cur,
            &["magicwebsite/src/pages/index.astro".into()],
            None,
            Some("TRN-2"),
            comp.repo_mounts,
        )
        .unwrap();
        assert_eq!(prop.entry.repo_ids, vec!["web"]);
        let mut with_prop = rule_out.clone();
        with_prop.pending_feature_proposals.push(prop);
        taskflow_storage::validate_context_manifest(&with_prop).unwrap();
    }

    #[test]
    fn anchor_preview_matches_ssot_components_and_single_line_goal() {
        let mut ws = test_ws();
        ws.common_goal = "Line 1 goal\n\nLine 2 goal".into();
        let manifest = WorkspaceContextManifest {
            tier0_charter_files: vec!["artifacts/spec.md".into()],
            tier2_index_files: vec!["README.md".into()],
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "alpha".into(),
                weight: 90,
                test_commands: vec!["cargo test -p alpha".into()],
                spec_files: vec!["artifacts/design_alpha.md".into()],
                ..Default::default()
            }],
            ..Default::default()
        };
        let gov = EffectiveGovernancePolicy {
            workspace_id: "WS-CTX-1".into(),
            policy_revision: 3,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "[T0 Policy (rev=3 · core)] SelfCheck: 1) Check locks | StopRule: block=P0/P1; P2=INFO; LGTM可收口".into(),
            source_profiles: vec![taskflow_proto::EffectiveProfileSourceSummary {
                profile_id: "gov-core".into(),
                slug: "core".into(),
                name: "Core".into(),
                category: taskflow_proto::GovernanceProfileCategory::Core,
                revision: 1,
                latest_revision: 1,
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                update_available: false,
            }],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec!["Check locks".into()],
            review_policy: taskflow_proto::GovernanceReviewPolicy::default(),
            guard_rules: vec![taskflow_proto::EffectiveGuardRule {
                rule_id: "rust-fmt".into(),
                name: "fmt".into(),
                file_globs: vec!["**/*.rs".into()],
                cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                repo_selector: None,
                repo_marker_files: vec!["Cargo.toml".into()],
                command: "cargo fmt --check".into(),
                enforcement: GuardEnforcementMode::Required,
                auto_run: true,
                timeout_secs: 60,
                platforms: vec![],
                required_tools: vec![],
                source_profile_id: "gov-core".into(),
                source_profile_slug: "core".into(),
                covers_rule_tags: Vec::new(),
            }],
            materializations: vec![],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        let (preview, budget) =
            render_anchor_preview_for_manifest(&ws, &manifest, Some(&gov), None);
        assert_eq!(budget, ANCHOR_GOV_BUDGET);
        assert!(preview.contains("Goal: Line 1 goal Line 2 goal"));
        assert!(preview.contains("StopRule:"));
        assert!(preview.contains("Guard: cargo test -p alpha; AgentManagedGuards(rust-fmt)"));
        assert!(preview.contains("review_verdict"));
    }

    #[test]
    fn governance_diagnostics_flags_marker_mismatch_and_infra_loops() {
        let mut markers = HashSet::new();
        markers.insert("package.json".into());
        markers.insert("astro.config.mjs".into());
        let gov = EffectiveGovernancePolicy {
            workspace_id: "WS-1".into(),
            policy_revision: 1,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "[T0 Policy (rev=3 · core)] SelfCheck: 1) Check locks | StopRule: block=P0/P1; P2=INFO; LGTM可收口".into(),
            source_profiles: vec![],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: taskflow_proto::GovernanceReviewPolicy::default(),
            materializations: vec![],
            guard_rules: vec![
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "fe-syntax".into(),
                    name: "fe".into(),
                    file_globs: vec!["frontend/**/*.js".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["frontend/".into()],
                    command: "node --check frontend/src/app.js".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-frontend-web".into(),
                    source_profile_slug: "frontend-web".into(),
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "node-build".into(),
                    name: "build".into(),
                    file_globs: vec!["**/*.ts".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["package.json".into()],
                    command: "yarn build".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 300,
                    platforms: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-node-web-project".into(),
                    source_profile_slug: "node-web-project".into(),
                    covers_rule_tags: Vec::new(),
                },
            ],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        let it = TaskItem {
            item_id: "ITM-1".into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-1".into(),
            step_index: 1,
            depends_on: vec![],
            name: "turn".into(),
            exec_type: "ACP".into(),
            driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
            driver_config: None,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: true,
            status: TaskItemStatus::Completed,
            progress_pct: 100,
            structured_outcome: Some(json!({
                "guard_runs": [
                    {
                        "rule_id": "node-build",
                        "rule_name": "build",
                        "source_profile_slug": "node-web-project",
                        "enforcement": "REQUIRED",
                        "status": "TIMED_OUT",
                        "duration_ms": 300000,
                        "output_tail_redacted": "spawnSync yarn ENOENT",
                        "executed_at": "2026-12-25T00:00:00Z"
                    }
                ]
            })),
            turn_harvest: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-25T00:00:00Z".into(),
            completed_at: None,
        };
        let empty_data = BTreeMap::new();
        let empty_repos = HashMap::new();
        let diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &empty_repos,
            &empty_data,
            &WritableFrontendProbe::default(),
            &[it],
        );
        assert!(
            diags
                .iter()
                .any(|d| d.code == "RULE_ALWAYS_SKIPPED_MARKER_MISMATCH")
        );
        assert!(diags.iter().any(|d| d.code == "INFRA_TOOL_OR_TIMEOUT_LOOP"));
    }

    #[test]
    fn diagnose_emits_overbroad_multi_repo_fanout_only_for_unguarded_or_missing_manifest_rules() {
        let mut marker_repos = HashMap::new();
        marker_repos.insert("cargo.toml".to_string(), vec!["magicdatahub".to_string()]);
        marker_repos.insert(
            "go.mod".to_string(),
            vec!["magiccommon".to_string(), "magicrunner".to_string()],
        );
        let markers: HashSet<String> = ["cargo.toml", "go.mod"]
            .into_iter()
            .map(String::from)
            .collect();
        let gov = EffectiveGovernancePolicy {
            workspace_id: "WS-MULTI".into(),
            policy_revision: 1,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "[T0]".into(),
            source_profiles: vec![],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: taskflow_proto::GovernanceReviewPolicy::default(),
            materializations: vec![],
            guard_rules: vec![
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "bare-cargo".into(),
                    name: "bare-cargo".into(),
                    source_profile_id: "gov-core-engineering".into(),
                    source_profile_slug: "core-engineering".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    command: "cargo test --workspace --lib".into(),
                    file_globs: vec![],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec![],
                    timeout_secs: 240,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "scoped-cargo".into(),
                    name: "scoped-cargo".into(),
                    source_profile_id: "gov-rust-workspace".into(),
                    source_profile_slug: "rust-workspace".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    command: "cargo test --workspace --lib".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["Cargo.toml".into()],
                    timeout_secs: 240,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "manifest-miss-rule".into(),
                    name: "manifest-miss-rule".into(),
                    source_profile_id: "gov-core-engineering".into(),
                    source_profile_slug: "core-engineering".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    command: "cargo test".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["Cargo.toml".into()],
                    timeout_secs: 240,
                    platforms: vec![],
                    required_tools: vec![],
                    covers_rule_tags: Vec::new(),
                },
            ],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        let it = TaskItem {
            item_id: "ITM-MULTI".into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-MULTI".into(),
            step_index: 1,
            depends_on: vec![],
            name: "test".into(),
            exec_type: "ACP".into(),
            driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
            driver_config: None,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: true,
            status: TaskItemStatus::Completed,
            progress_pct: 100,
            structured_outcome: Some(serde_json::json!({
                "guard_runs": [
                    {
                        "rule_id": "manifest-miss-rule",
                        "rule_name": "manifest-miss-rule",
                        "source_profile_slug": "core-engineering",
                        "enforcement": "ADVISORY",
                        "status": "FAILED",
                        "duration_ms": 20,
                        "output_tail_redacted": "error: could not find 'Cargo.toml' in /repo",
                        "executed_at": "2026-12-27T00:00:00Z"
                    },
                    {
                        "rule_id": "manifest-miss-rule",
                        "rule_name": "manifest-miss-rule",
                        "source_profile_slug": "core-engineering",
                        "enforcement": "ADVISORY",
                        "status": "FAILED",
                        "duration_ms": 21,
                        "output_tail_redacted": "error: could not find `Cargo.toml` in /repo2",
                        "executed_at": "2026-12-27T00:00:01Z"
                    }
                ]
            })),
            turn_harvest: None,
            guard_runs: vec![],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-27T00:00:00Z".into(),
            completed_at: None,
        };
        let diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &marker_repos,
            &BTreeMap::new(),
            &WritableFrontendProbe::default(),
            &[it],
        );
        let fanout_ids: Vec<&str> = diags
            .iter()
            .filter(|d| d.code == "RULE_OVERBROAD_MULTI_REPO_FANOUT")
            .filter_map(|d| d.rule_id.as_deref())
            .collect();
        assert!(fanout_ids.contains(&"bare-cargo"));
        assert!(fanout_ids.contains(&"manifest-miss-rule"));
        assert!(!fanout_ids.contains(&"scoped-cargo"));
    }

    #[test]
    fn rcy_f03_healthy_taskflow_markers_avoid_false_positive_and_read_item_guard_runs() {
        let mut markers = HashSet::new();
        for m in [
            "cargo.toml",
            "crates",
            "frontend",
            "scripts",
            "web",
            "pyproject.toml",
        ] {
            markers.insert(m.to_string());
        }
        let data_files = BTreeMap::new();
        let gov = EffectiveGovernancePolicy {
            workspace_id: "WS-TF".into(),
            policy_revision: 6,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "[T0 Policy]".into(),
            source_profiles: vec![],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: taskflow_proto::GovernanceReviewPolicy::default(),
            materializations: vec![],
            guard_rules: vec![
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "rust-lib-unit".into(),
                    name: "rust".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["Cargo.toml".into()],
                    command: "cargo test --workspace --lib --locked".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 180,
                    platforms: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-rust-workspace".into(),
                    source_profile_slug: "rust-workspace".into(),
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "fe-syntax-and-tests".into(),
                    name: "fe".into(),
                    file_globs: vec!["frontend/**/*.js".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["frontend/src/app.js".into()],
                    command: "node --check frontend/src/app.js".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-frontend-web".into(),
                    source_profile_slug: "frontend-web".into(),
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "fe-csp-inline-scan".into(),
                    name: "csp".into(),
                    file_globs: vec!["frontend/index.html".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["frontend/index.html".into()],
                    command: "node frontend/tests/run.mjs".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-frontend-web".into(),
                    source_profile_slug: "frontend-web".into(),
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "custom-web".into(),
                    name: "custom".into(),
                    file_globs: vec!["web/**/*".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["web".into(), "pyproject.toml".into()],
                    command: "pytest".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    timeout_secs: 60,
                    platforms: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-custom".into(),
                    source_profile_slug: "custom".into(),
                    covers_rule_tags: Vec::new(),
                },
            ],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        // Healthy repo with empty items => zero false positives!
        let empty_repos = HashMap::new();
        let healthy_diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &empty_repos,
            &data_files,
            &WritableFrontendProbe::default(),
            &[],
        );
        assert!(
            healthy_diags.is_empty(),
            "healthy repo must not emit false diagnostics: {healthy_diags:?}"
        );

        // TaskItem.guard_runs populated with structured_outcome == None must be read directly.
        let mk_item = |id: &str, rule_id: &str, status: GuardRunStatus, tail: &str| TaskItem {
            item_id: id.into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-TF".into(),
            step_index: 1,
            depends_on: vec![],
            name: "turn".into(),
            exec_type: "ACP".into(),
            driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
            driver_config: None,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: true,
            status: TaskItemStatus::Completed,
            progress_pct: 100,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: vec![GuardRunEvidence {
                rule_id: rule_id.into(),
                rule_name: rule_id.into(),
                source_profile_slug: "custom".into(),
                enforcement: GuardEnforcementMode::Required,
                status,
                exit_code: Some(1),
                duration_ms: 1000,
                matched_files: vec![],
                repo_id: None,
                output_tail_redacted: tail.into(),
                executed_at: "2026-12-25T00:00:00Z".into(),
                rule_fingerprint: None,
                skip_reason: None,
            }],
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-25T00:00:00Z".into(),
            completed_at: None,
        };
        let items = vec![
            mk_item("I1", "custom-web", GuardRunStatus::SkippedNoMatch, ""),
            mk_item("I2", "custom-web", GuardRunStatus::SkippedNoMatch, ""),
            mk_item("I3", "custom-web", GuardRunStatus::SkippedNoMatch, ""),
            mk_item(
                "I4",
                "fe-syntax-and-tests",
                GuardRunStatus::Failed,
                "[MISSING_TOOL: pnpm] missing",
            ),
        ];
        let diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &empty_repos,
            &data_files,
            &WritableFrontendProbe::default(),
            &items,
        );
        assert!(
            diags
                .iter()
                .any(|d| d.code == "RULE_ALWAYS_SKIPPED_MARKER_MISMATCH"
                    && d.rule_id.as_deref() == Some("custom-web")),
            "expected 3-turn skipped diagnostic from TaskItem.guard_runs: {diags:?}"
        );
        assert!(
            diags.iter().any(|d| d.code == "INFRA_TOOL_OR_TIMEOUT_LOOP"
                && d.rule_id.as_deref() == Some("fe-syntax-and-tests")),
            "expected infra diagnostic from TaskItem.guard_runs: {diags:?}"
        );

        // RCY-D5B16433B35E F-02: probed frontend/ with frontend/package.json and no run.mjs flags mismatch
        // and marker_present does not fall back to top-level "frontend" marker.
        let mut fe_pkg_probe = WritableFrontendProbe {
            probed: true,
            subpaths: HashSet::new(),
        };
        fe_pkg_probe
            .subpaths
            .insert("frontend/package.json".to_string());
        fe_pkg_probe
            .subpaths
            .insert("frontend/index.html".to_string());
        assert!(!marker_present(
            "frontend/tests/run.mjs",
            &markers,
            &data_files,
            &fe_pkg_probe
        ));
        let mut fe_only_gov = gov.clone();
        fe_only_gov
            .guard_rules
            .retain(|r| r.rule_id == "fe-syntax-and-tests");
        let mut pkg_check_gov = fe_only_gov.clone();
        pkg_check_gov
            .guard_rules
            .push(taskflow_proto::EffectiveGuardRule {
                rule_id: "rust-fmt".into(),
                name: "rust-fmt".into(),
                file_globs: vec!["**/*.rs".into()],
                cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                repo_selector: None,
                repo_marker_files: vec!["go.mod".into()],
                command: "cargo fmt --check".into(),
                enforcement: GuardEnforcementMode::Required,
                auto_run: true,
                timeout_secs: 60,
                platforms: vec![],
                required_tools: vec![],
                source_profile_id: "gov-rust-workspace".into(),
                source_profile_slug: "rust-workspace".into(),
                covers_rule_tags: Vec::new(),
            });
        let pkg_diags = diagnose_governance_rules_deterministic(
            Some(&pkg_check_gov),
            &markers,
            &empty_repos,
            &data_files,
            &fe_pkg_probe,
            &[],
        );
        let fe_diag = pkg_diags
            .iter()
            .find(|d| {
                d.code == "RULE_ALWAYS_SKIPPED_MARKER_MISMATCH"
                    && d.rule_id.as_deref() == Some("fe-syntax-and-tests")
            })
            .expect("frontend/package.json without run.mjs must warn");
        assert!(fe_diag.detail.contains("frontend/package.json"));
        assert!(
            fe_diag
                .suggested_action
                .as_deref()
                .unwrap_or("")
                .contains("node-web-project"),
            "expected node-web-project recommendation: {fe_diag:?}"
        );
        let rust_diag = pkg_diags
            .iter()
            .find(|d| {
                d.code == "RULE_ALWAYS_SKIPPED_MARKER_MISMATCH"
                    && d.rule_id.as_deref() == Some("rust-fmt")
            })
            .expect("non-frontend-web rule missing marker must warn");
        assert!(
            rust_diag.detail.contains("规则要求 marker") && rust_diag.detail.contains("go.mod"),
            "expected marker-missing detail for rust-fmt: {rust_diag:?}"
        );
        assert!(
            !rust_diag.detail.contains("frontend/package.json"),
            "non-frontend-web rule must not be polluted by frontend/package.json text: {rust_diag:?}"
        );
        assert!(
            !rust_diag
                .suggested_action
                .as_deref()
                .unwrap_or("")
                .contains("node-web-project"),
            "non-frontend-web rule must not recommend node-web-project: {rust_diag:?}"
        );

        // Authentic TaskFlow layout (index.html, src/app.js, tests/run.mjs, no frontend/package.json) stays clean.
        let mut tf_fe_probe = WritableFrontendProbe {
            probed: true,
            subpaths: HashSet::new(),
        };
        for p in [
            "frontend/index.html",
            "frontend/src/app.js",
            "frontend/tests/run.mjs",
        ] {
            tf_fe_probe.subpaths.insert(p.to_string());
        }
        let tf_markers: HashSet<String> = ["frontend".to_string()].into_iter().collect();
        assert!(marker_present(
            "frontend/tests/run.mjs",
            &tf_markers,
            &data_files,
            &tf_fe_probe
        ));
        let tf_diags = diagnose_governance_rules_deterministic(
            Some(&fe_only_gov),
            &tf_markers,
            &empty_repos,
            &data_files,
            &tf_fe_probe,
            &[],
        );
        assert!(
            tf_diags.is_empty(),
            "healthy TaskFlow frontend layout must produce zero diagnostics: {tf_diags:?}"
        );
    }

    #[test]
    fn context_refresh_json_extractor_and_gov_suggestion_allowlist() {
        let raw = "Done\n```taskflow-context-refresh\n{\"tier0_charter_files\":[],\"governance_suggestions\":[{\"kind\":\"UNBIND_PROFILE\",\"summary\":\"unbind fe\"},{\"kind\":\"ARBITRARY_DROP\",\"summary\":\"evil\"}]}\n```\n";
        let val = extract_context_refresh_json_block(raw).unwrap();
        let sug = parse_governance_suggestions(&val, &[]);
        assert_eq!(sug.len(), 1);
        assert_eq!(sug[0].kind, "UNBIND_PROFILE");
    }

    #[test]
    fn stack_profile_unbound_recognizes_makefile_go_rules_and_names_rust_repo() {
        let mut markers = HashSet::new();
        markers.insert("go.mod".to_string());
        markers.insert("cargo.toml".to_string());
        let mut marker_repos = HashMap::new();
        marker_repos.insert("go.mod".to_string(), vec!["magicplatform".to_string()]);
        marker_repos.insert("cargo.toml".to_string(), vec!["magicdatahub".to_string()]);

        let gov = EffectiveGovernancePolicy {
            workspace_id: "WS-7F".into(),
            policy_revision: 6,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "a".into(),
            source_profiles: vec![],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: taskflow_proto::GovernanceReviewPolicy::default(),
            materializations: vec![],
            guard_rules: vec![taskflow_proto::EffectiveGuardRule {
                rule_id: "go-unit-tests".into(),
                name: "Go tests".into(),
                enforcement: GuardEnforcementMode::Advisory,
                auto_run: true,
                file_globs: vec!["**/*.go".into(), "go.mod".into()],
                cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                repo_selector: None,
                command: "make --no-print-directory test".into(),
                timeout_secs: 180,
                platforms: vec![],
                repo_marker_files: vec![],
                required_tools: vec![],
                source_profile_id: "gov-go-web-makefile".into(),
                source_profile_slug: "go-web-makefile".into(),
                covers_rule_tags: Vec::new(),
            }],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };

        let diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &marker_repos,
            &BTreeMap::new(),
            &WritableFrontendProbe::default(),
            &[],
        );
        assert!(
            !diags
                .iter()
                .any(|d| d.code == "STACK_PROFILE_UNBOUND" && d.summary.contains("go.mod")),
            "Makefile go-web-makefile rule must cover go.mod: {diags:?}"
        );
        let rust_diag = diags
            .iter()
            .find(|d| d.code == "STACK_PROFILE_UNBOUND" && d.summary.contains("Cargo.toml"))
            .expect("expected Rust STACK_PROFILE_UNBOUND diagnostic");
        assert!(
            rust_diag.detail.contains("magicdatahub/"),
            "expected offending repo name in detail: {:?}",
            rust_diag.detail
        );

        // RCY-44DEA80A4F62 F-03: go-web-makefile with ONLY pure Go rule must NOT swallow package.json!
        let mut go_and_pkg_markers = HashSet::new();
        go_and_pkg_markers.insert("go.mod".to_string());
        go_and_pkg_markers.insert("package.json".to_string());
        let mut go_and_pkg_repos = HashMap::new();
        go_and_pkg_repos.insert("go.mod".to_string(), vec!["magicplatform".to_string()]);
        go_and_pkg_repos.insert(
            "package.json".to_string(),
            vec!["magicwebportal".to_string()],
        );
        let diags_pkg = diagnose_governance_rules_deterministic(
            Some(&gov),
            &go_and_pkg_markers,
            &go_and_pkg_repos,
            &BTreeMap::new(),
            &WritableFrontendProbe::default(),
            &[],
        );
        assert!(
            !diags_pkg
                .iter()
                .any(|d| d.code == "STACK_PROFILE_UNBOUND" && d.summary.contains("go.mod")),
            "go-unit-tests must cover go.mod: {diags_pkg:?}"
        );
        let pkg_diag = diags_pkg
            .iter()
            .find(|d| d.code == "STACK_PROFILE_UNBOUND" && d.summary.contains("package.json"))
            .expect("go-web-makefile pure Go rule must NOT suppress package.json diagnostic");
        assert!(
            pkg_diag.detail.contains("magicwebportal/"),
            "expected offending repo name in package.json detail: {:?}",
            pkg_diag.detail
        );

        // Adding a real web-node-check-test rule covers package.json cleanly.
        let mut gov_with_web = gov;
        gov_with_web
            .guard_rules
            .push(taskflow_proto::EffectiveGuardRule {
                rule_id: "web-node-check-test".into(),
                name: "Web checks".into(),
                enforcement: GuardEnforcementMode::Required,
                auto_run: true,
                file_globs: vec!["web/**".into()],
                cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                repo_selector: None,
                command: "make --no-print-directory node-check".into(),
                timeout_secs: 180,
                platforms: vec![],
                repo_marker_files: vec![],
                required_tools: vec![],
                source_profile_id: "gov-go-web-makefile".into(),
                source_profile_slug: "go-web-makefile".into(),
                covers_rule_tags: Vec::new(),
            });
        let diags_covered = diagnose_governance_rules_deterministic(
            Some(&gov_with_web),
            &go_and_pkg_markers,
            &go_and_pkg_repos,
            &BTreeMap::new(),
            &WritableFrontendProbe::default(),
            &[],
        );
        assert!(
            !diags_covered
                .iter()
                .any(|d| d.code == "STACK_PROFILE_UNBOUND"),
            "expected both go.mod and package.json covered: {diags_covered:?}"
        );
        assert!(
            diags_covered
                .iter()
                .all(|d| d.code == "MISSING_REPO_MARKER_FILES"),
            "only MISSING_REPO_MARKER_FILES expected for multi-repo rule without markers: {diags_covered:?}"
        );
    }

    #[test]
    fn inline_secret_redaction_skips_heuristics_and_masks_only_explicit_vault_secrets() {
        let sample = "repo https://github.com/muidea/task-flow and disk-usage /sk-demo Basic auth password=demo token sk-1234567890abcdef";
        assert_eq!(sanitize_excerpt_inline_secrets(sample, &[]), sample);

        let scrubbed = sanitize_excerpt_inline_secrets(
            &format!("{sample} vault=vault_bound_secret_9876"),
            &["vault_bound_secret_9876".to_string()],
        );
        assert!(scrubbed.contains("https://github.com/muidea/task-flow"));
        assert!(scrubbed.contains("disk-usage"));
        assert!(scrubbed.contains("/sk-demo"));
        assert!(scrubbed.contains("Basic auth"));
        assert!(scrubbed.contains("password=demo"));
        assert!(scrubbed.contains("sk-1234567890abcdef"));
        assert!(!scrubbed.contains("vault_bound_secret_9876"));
        assert!(scrubbed.contains("vault=[REDACTED]"));
    }

    #[test]
    fn audit_prompt_keeps_large_compact_manifest_intact_with_budget_and_plan_override() {
        let mut features = Vec::new();
        for i in 1..=12 {
            features.push(FeatureContextEntry {
                feature_key: format!("feature-{i:02}"),
                match_keywords: (0..12).map(|k| format!("keyword_{i}_{k}")).collect(),
                spec_files: (0..4)
                    .map(|s| format!("artifacts/design_feature_{i:02}_part_{s}.md"))
                    .collect(),
                path_prefixes: (0..4)
                    .map(|p| format!("crates/mod_{i:02}/src/part_{p}.rs"))
                    .collect(),
                repo_ids: vec![],
                test_commands: vec![format!("cargo test -p mod_{i:02} --lib")],
                weight: 80,
                locked: i == 12,
            });
        }
        let manifest = WorkspaceContextManifest {
            tier0_charter_files: vec!["artifacts/product_spec_and_ui_invariants.md".into()],
            tier2_index_files: vec!["README.md".into()],
            feature_context_map: features,
            ..Default::default()
        };
        let pretty_len = serde_json::to_string_pretty(&manifest).unwrap().len();
        assert!(
            pretty_len > 10_000,
            "fixture pretty JSON must exceed 10KB, got {pretty_len}"
        );

        let mut ws = test_ws();
        ws.common_goal = "taskflow项目开发管理 https://github.com/muidea/task-flow".into();
        ws.context_manifest = Some(manifest);

        let prompt = build_context_refresh_audit_prompt(
            &ws,
            None,
            &[],
            &[],
            Some("check note sk-1234567890abcdef and vault_bound_secret_9876"),
            false,
            &["vault_bound_secret_9876".to_string()],
            300,
        );
        assert!(
            prompt.contains("300s"),
            "prompt must include timeout_secs budget: {prompt}"
        );
        assert!(
            prompt.contains("禁止") && prompt.contains("exit_plan_mode"),
            "prompt must override /plan behavior: {prompt}"
        );
        assert!(
            prompt.contains("https://github.com/muidea/task-flow"),
            "prompt must keep task-flow URL intact: {prompt}"
        );
        assert!(
            prompt.contains("sk-1234567890abcdef"),
            "prompt must preserve non-managed text verbatim: {prompt}"
        );
        assert!(
            !prompt.contains("vault_bound_secret_9876"),
            "prompt must redact explicit managed secret: {prompt}"
        );

        let marker = "## 3. 当前 context_manifest";
        let sec3 = prompt.split(marker).nth(1).expect("section 3 missing");
        let json_start = sec3.find("```json\n").expect("json fence missing") + "```json\n".len();
        let json_end = sec3[json_start..]
            .find("\n```")
            .expect("json closing fence missing");
        let parsed: WorkspaceContextManifest =
            serde_json::from_str(&sec3[json_start..json_start + json_end])
                .expect("manifest JSON inside prompt must remain valid and complete");
        assert_eq!(parsed.feature_context_map.len(), 12);
        assert_eq!(parsed.feature_context_map[11].feature_key, "feature-12");
        assert!(parsed.feature_context_map[11].locked);
    }

    #[tokio::test]
    async fn collect_extra_secrets_includes_orchestrator_token_and_redacts_audit_and_patch() {
        use taskflow_proto::{
            CreateCredentialRequest, CreateWorkspaceRequest, CredentialSecretPayload,
            GitRepoSource, InteractionTimeoutPolicy, ResourceBindingTarget, TaskPriority,
            WorkspaceResourceBindingInput, WorkspaceRetentionPolicy,
        };
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let aead_val = "AuditVaultSecret_5544";
        repo.create_credential(CreateCredentialRequest {
            credential_id: Some("CRED-CR-TFO".into()),
            name: "Audit AEAD Secret".into(),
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
                    workspace_id: Some("WS-CR-TFO".into()),
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    name: "Audit Token Workspace".into(),
                    owner_group: "core".into(),
                    common_goal: "taskflow https://github.com/muidea/task-flow".into(),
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
                        binding_id: Some("BND-CR-TFO".into()),
                        target: ResourceBindingTarget::DirectCredential {
                            credential_id: "CRED-CR-TFO".into(),
                            alias: "cr_cred".into(),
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

        let secrets = collect_extra_secrets(&repo, &ws.workspace_id).await;
        assert!(secrets.contains(&aead_val.to_string()));
        assert!(secrets.contains(&orch_tok));

        let prompt = build_context_refresh_audit_prompt(
            &ws,
            None,
            &[],
            &[],
            Some(&format!("focus {orch_tok} and {aead_val}")),
            false,
            &secrets,
            300,
        );
        assert!(prompt.contains("https://github.com/muidea/task-flow"));
        assert!(!prompt.contains(&orch_tok));
        assert!(!prompt.contains(aead_val));

        let audit_json = json!({
            "governance_suggestions": [{
                "suggestion_id": "GS-01",
                "kind": "OVERRIDE_GUARD",
                "rule_id": "r1",
                "summary": format!("adjust {orch_tok}"),
                "rationale": format!("keep {aead_val}"),
                "suggested_patch": { "command": format!("echo {orch_tok} && echo {aead_val}") }
            }]
        });
        let suggestions = parse_governance_suggestions(&audit_json, &secrets);
        assert_eq!(suggestions.len(), 1);
        assert!(!suggestions[0].summary.contains(&orch_tok));
        assert!(!suggestions[0].rationale.contains(aead_val));
        let patch_str = serde_json::to_string(&suggestions[0].suggested_patch).unwrap();
        assert!(!patch_str.contains(&orch_tok));
        assert!(!patch_str.contains(aead_val));
        assert!(patch_str.contains("[REDACTED]"));
    }

    #[tokio::test]
    async fn parse_governance_suggestions_normalizes_enums_and_profile_rev_and_prompt_avoids_debug_enum()
     {
        use taskflow_proto::{
            CreateWorkspaceRequest, GitRepoSource, InteractionTimeoutPolicy, TaskPriority,
            WorkspaceRetentionPolicy,
        };
        let audit_json = json!({
            "governance_suggestions": [
                {
                    "suggestion_id": "GS-SH",
                    "kind": "ADD_GUARD_RULE",
                    "target_profile_id": "core-engineering@rev1",
                    "rule_id": "scripts_bash_syntax",
                    "summary": "Add bash -n check",
                    "rationale": "Guard shell scripts",
                    "suggested_patch": {
                        "cwd_scope": "DataRoot",
                        "enforcement": "Advisory",
                        "command": "bash -n scripts/*.sh"
                    }
                },
                {
                    "suggestion_id": "GS-REV",
                    "kind": "REVIEW_POLICY_TUNE",
                    "summary": "Tune review policy",
                    "suggested_patch": {
                        "auto_review_mode": "OnRisky",
                        "auto_remediate_mode": "BlockingOnly",
                        "rule": {
                            "cwd_scope": "DataRepo",
                            "enforcement": "Required"
                        }
                    }
                },
                {
                    "suggestion_id": "GS-BAD",
                    "kind": "ADD_GUARD_RULE",
                    "summary": "Keep invalid enum for apply error",
                    "suggested_patch": {
                        "cwd_scope": "UNKNOWN_SCOPE"
                    }
                }
            ]
        });
        let suggestions = parse_governance_suggestions(&audit_json, &[]);
        assert_eq!(suggestions.len(), 3);
        assert_eq!(
            suggestions[0].target_profile_id.as_deref(),
            Some("core-engineering")
        );
        assert_eq!(
            suggestions[0].rule_id.as_deref(),
            Some("scripts-bash-syntax")
        );
        let p0 = suggestions[0].suggested_patch.as_ref().unwrap();
        assert_eq!(p0["cwd_scope"], "DATA_ROOT");
        assert_eq!(p0["enforcement"], "ADVISORY");

        let p1 = suggestions[1].suggested_patch.as_ref().unwrap();
        assert_eq!(p1["auto_review_mode"], "ON_RISKY");
        assert_eq!(p1["auto_remediate_mode"], "BLOCKING_ONLY");
        assert_eq!(p1["rule"]["cwd_scope"], "DATA_REPO");
        assert_eq!(p1["rule"]["enforcement"], "REQUIRED");

        let p2 = suggestions[2].suggested_patch.as_ref().unwrap();
        assert_eq!(p2["cwd_scope"], "UNKNOWN_SCOPE");

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some("WS-PROMPT-ENUM".into()),
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    name: "Prompt Enum Test".into(),
                    owner_group: "core".into(),
                    common_goal: "Goal".into(),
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
                    resource_bindings: vec![],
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
        let gov = EffectiveGovernancePolicy {
            workspace_id: ws.workspace_id.clone(),
            policy_revision: 1,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "[T0 Policy]".into(),
            source_profiles: vec![taskflow_proto::EffectiveProfileSourceSummary {
                profile_id: "gov-core".into(),
                slug: "core-engineering".into(),
                name: "Core".into(),
                category: taskflow_proto::GovernanceProfileCategory::Core,
                revision: 1,
                latest_revision: 1,
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                update_available: false,
            }],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: taskflow_proto::GovernanceReviewPolicy::default(),
            guard_rules: vec![taskflow_proto::EffectiveGuardRule {
                rule_id: "rust-fmt".into(),
                name: "fmt".into(),
                file_globs: vec!["**/*.rs".into()],
                cwd_scope: GuardCwdScope::DataRepo,
                repo_selector: None,
                repo_marker_files: vec![],
                command: "cargo fmt --check".into(),
                enforcement: GuardEnforcementMode::Required,
                auto_run: true,
                timeout_secs: 60,
                platforms: vec![],
                required_tools: vec![],
                source_profile_id: "gov-core".into(),
                source_profile_slug: "core-engineering".into(),
                covers_rule_tags: Vec::new(),
            }],
            materializations: vec![],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        let prompt =
            build_context_refresh_audit_prompt(&ws, Some(&gov), &[], &[], None, false, &[], 300);
        assert!(!prompt.contains("env=`Required`"));
        assert!(prompt.contains("enforcement=\"REQUIRED\" cwd=\"DATA_REPO\""));
        assert!(prompt.contains("DATA_REPO | DATA_ROOT | WORKSPACE"));
        assert!(prompt.contains("不含 `@revN`"));
    }

    #[test]
    fn assign_unassigned_doc_feature_key_matches_multi_repo_mount_and_preserves_full_owner() {
        let mk_feat = |key: &str, repos: Vec<&str>, specs_len: usize| FeatureContextEntry {
            feature_key: key.into(),
            match_keywords: vec![],
            spec_files: (0..specs_len).map(|i| format!("docs/s{i}.md")).collect(),
            test_commands: vec![],
            weight: 80,
            locked: false,
            repo_ids: repos.into_iter().map(str::to_string).collect(),
            path_prefixes: vec![],
        };
        let features = vec![
            mk_feat("alpha", vec!["magicbase"], 2),
            mk_feat("beta", vec!["magicplatform"], 16),
        ];
        let repo_mounts = vec![
            ("magicplatform".to_string(), "magicplatform".to_string()),
            ("magicbase".to_string(), "magicbase".to_string()),
        ];
        let readonly = HashSet::new();
        let ws_bases = HashSet::new();

        // Even when features[1] (beta) is already full (16/16) and features[0] (alpha) is not (2/16),
        // ownership must stay Some("beta") so frontend marks it full instead of falling back to alpha.
        assert_eq!(
            assign_unassigned_doc_feature_key(
                "artifacts/design_beta_extra.md",
                false,
                &ws_bases,
                &repo_mounts,
                &readonly,
                &features,
            )
            .as_deref(),
            Some("beta")
        );
        // Multi-repo mount match also keeps owner even when already full at 16/16.
        assert_eq!(
            assign_unassigned_doc_feature_key(
                "magicplatform/docs/one.md",
                true,
                &ws_bases,
                &repo_mounts,
                &readonly,
                &features,
            )
            .as_deref(),
            Some("beta")
        );
        assert_eq!(
            assign_unassigned_doc_feature_key(
                "magicbase/docs/guide.md",
                true,
                &ws_bases,
                &repo_mounts,
                &readonly,
                &features,
            )
            .as_deref(),
            Some("alpha")
        );

        // Multi-repo sub-repo README.md must NOT be suppressed by a root $WS/README.md basename collision,
        // while single-repo mirrored README.md stays None.
        let mut ws_bases_with_readme = HashSet::new();
        ws_bases_with_readme.insert("readme.md".to_string());
        assert_eq!(
            assign_unassigned_doc_feature_key(
                "magicbase/README.md",
                true,
                &ws_bases_with_readme,
                &repo_mounts,
                &readonly,
                &features,
            )
            .as_deref(),
            Some("alpha")
        );
        assert_eq!(
            assign_unassigned_doc_feature_key(
                "README.md",
                true,
                &ws_bases_with_readme,
                &[],
                &readonly,
                &features,
            ),
            None
        );

        // Feature key truncation trims trailing punctuation while preserving Unicode letters/digits.
        assert_eq!(
            truncate_feature_key_slug("unified-authorization-governance-convergence-v2.0-spec", 48),
            "unified-authorization-governance-convergence-v2"
        );
        assert_eq!(truncate_feature_key_slug("权限管理", 48), "权限管理");
        assert_eq!(
            truncate_feature_key_slug("auth-权限管理-v2.", 48),
            "auth-权限管理-v2"
        );
        assert_eq!(
            truncate_feature_key_slug(&format!("{}-{}", "模".repeat(47), "尾"), 48),
            "模".repeat(47)
        );

        // Governance patch alias normalization converts globs/markers -> canonical keys and normalizes repo_selector.
        let mut patch = serde_json::json!({
            "globs": ["**/*.go"],
            "markers": ["go.mod"],
            "repo_selector": ["magicrust", "magiccore"],
            "enforcement": "Advisory",
            "rule": {
                "globs": ["scripts/**"],
                "markers": ["Makefile"],
                "repo_selector": { "include": ["magic*"], "exclude": ["magicwebportal"] }
            },
            "guard_rule": {
                "repo_selector": []
            }
        });
        normalize_governance_suggestion_patch(&mut patch);
        assert_eq!(patch["file_globs"], serde_json::json!(["**/*.go"]));
        assert_eq!(patch["repo_marker_files"], serde_json::json!(["go.mod"]));
        assert_eq!(
            patch["repo_selector"],
            serde_json::json!("magicrust,magiccore")
        );
        assert!(patch.get("globs").is_none() && patch.get("markers").is_none());
        assert_eq!(
            patch["rule"]["file_globs"],
            serde_json::json!(["scripts/**"])
        );
        assert_eq!(
            patch["rule"]["repo_marker_files"],
            serde_json::json!(["Makefile"])
        );
        assert_eq!(
            patch["rule"]["repo_selector"],
            serde_json::json!("magic*,!magicwebportal")
        );
        assert!(patch["guard_rule"]["repo_selector"].is_null());

        // Invalid repo_selector values remain untouched so governance apply rejects them fail-closed.
        let mut bad_bool = serde_json::json!({ "repo_selector": true });
        normalize_governance_suggestion_patch(&mut bad_bool);
        assert_eq!(bad_bool["repo_selector"], serde_json::json!(true));
        let mut bad_obj = serde_json::json!({ "rule": { "repo_selector": { "unknown": ["a"] } } });
        normalize_governance_suggestion_patch(&mut bad_obj);
        assert_eq!(
            bad_obj["rule"]["repo_selector"],
            serde_json::json!({ "unknown": ["a"] })
        );
    }

    #[test]
    fn compute_synth_feature_cap_and_build_rule_manifest_scale_beyond_8_skip_readonly_and_prioritize_entries()
     {
        assert_eq!(compute_synth_feature_cap(0, 0), 16);
        assert_eq!(compute_synth_feature_cap(5, 10), 20);
        assert_eq!(compute_synth_feature_cap(15, 2), 19);
        assert_eq!(compute_synth_feature_cap(62, 40), 64);

        let mut repo_mounts = Vec::new();
        let mut data_files = BTreeMap::new();
        for i in 0..10 {
            let rid = format!("repo-{i:02}");
            repo_mounts.push((rid.clone(), rid.clone()));
            data_files.insert(format!("{rid}/docs/zebra_notes.md"), 100);
            data_files.insert(format!("{rid}/docs/alpha_misc.md"), 100);
            data_files.insert(format!("{rid}/docs/architecture_overview.md"), 100);
            data_files.insert(format!("{rid}/docs/deep/index.md"), 100);
            data_files.insert(format!("{rid}/docs/README.md"), 100);
            data_files.insert(format!("{rid}/docs/api_contract.md"), 100);
        }
        repo_mounts.push(("ref-only".into(), "ref-only".into()));
        data_files.insert("ref-only/docs/README.md".into(), 100);
        let mut readonly = HashSet::new();
        readonly.insert("ref-only".to_string());

        let ws_files = BTreeMap::new();
        let probed = HashSet::new();
        let comp = ScanCompleteness {
            scan_source: "LIVE_NODE",
            ws_truncated: false,
            pds_enabled: true,
            data_probed: true,
            data_docs_probed: true,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &probed,
            is_multi_repo: true,
            repo_mounts: &repo_mounts,
        };
        let (seeded, _) = build_rule_manifest(
            &WorkspaceContextManifest::default(),
            &ws_files,
            &data_files,
            &repo_mounts,
            &readonly,
            &comp,
        );
        assert_eq!(seeded.feature_context_map.len(), 10);
        assert!(
            seeded
                .feature_context_map
                .iter()
                .all(|f| f.feature_key != "ref-only")
        );
        assert_eq!(
            seeded.feature_context_map[0].spec_files,
            vec![
                "repo-00/docs/README.md",
                "repo-00/docs/deep/index.md",
                "repo-00/docs/api_contract.md",
                "repo-00/docs/architecture_overview.md",
            ]
        );
    }

    #[test]
    fn recommended_locked_paths_are_append_only_verified_deduped_and_capped_at_64() {
        let mut ws_files = BTreeMap::new();
        ws_files.insert("artifacts/existing_lock.md".into(), 100);
        ws_files.insert("artifacts/new_verified.md".into(), 100);
        ws_files.insert("drafts/DRF-1/DRAFT.md".into(), 100);
        let data_files = BTreeMap::new();
        let probed = HashSet::new();
        let comp = ScanCompleteness {
            scan_source: "LIVE_NODE",
            ws_truncated: false,
            pds_enabled: false,
            data_probed: true,
            data_docs_probed: true,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &probed,
            is_multi_repo: false,
            repo_mounts: &[],
        };
        let mut current = WorkspaceContextManifest {
            tier0_charter_files: vec!["artifacts/existing_lock.md".into()],
            locked_paths: vec!["artifacts/existing_lock.md".into()],
            ..Default::default()
        };
        let audit_json = json!({
            "recommended_locked_paths": [
                "artifacts/EXISTING_LOCK.md",
                "artifacts/new_verified.md",
                "artifacts/unverified_ghost.md",
                "drafts/DRF-1/DRAFT.md",
                "artifacts/secret_tok_9999.md"
            ]
        });
        let verified = VerifiedPathSet::from_maps(&ws_files, &data_files);
        let readonly = HashSet::new();
        let (out, _, _) = validate_and_merge_synthesized_manifest(
            &audit_json,
            &current,
            &ws_files,
            &data_files,
            &[],
            &readonly,
            &comp,
            &verified,
            &["secret_tok_9999".to_string()],
        );
        assert_eq!(
            out.locked_paths,
            vec!["artifacts/existing_lock.md", "artifacts/new_verified.md"]
        );

        // Enforce 64-entry cap and dynamic feature cap prompt output.
        let mut many_verified = ws_files.clone();
        let mut recs = Vec::new();
        for i in 0..70 {
            let p = format!("artifacts/keep_{i:02}.md");
            many_verified.insert(p.clone(), 100);
            recs.push(p);
        }
        current.locked_paths = (0..63)
            .map(|i| format!("artifacts/keep_{i:02}.md"))
            .collect();
        let verified_many = VerifiedPathSet::from_maps(&many_verified, &data_files);
        let (capped, _, _) = validate_and_merge_synthesized_manifest(
            &json!({ "recommended_locked_paths": recs }),
            &current,
            &many_verified,
            &data_files,
            &[],
            &readonly,
            &comp,
            &verified_many,
            &[],
        );
        assert_eq!(capped.locked_paths.len(), 64);

        let mut ws = test_ws();
        ws.process_data_store = Some(taskflow_proto::ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: (0..10)
                .map(|i| taskflow_proto::DataRepoConfig {
                    repo_id: format!("r{i}"),
                    mount_path: format!("r{i}"),
                    enabled: true,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
        let prompt = build_context_refresh_audit_prompt(&ws, None, &[], &[], None, false, &[], 300);
        assert!(prompt.contains("`features` ≤ 20"));
        assert!(prompt.contains("\"recommended_locked_paths\": []"));
    }

    #[tokio::test]
    async fn verify_candidate_paths_bounds_fields_and_chunks_beyond_256() {
        let bloated_t0: Vec<String> = (0..200)
            .map(|i| format!("artifacts/t0_{i:03}.md"))
            .collect();
        let features: Vec<Value> = (0..30)
            .map(|fi| {
                let specs: Vec<String> = (0..10)
                    .map(|si| format!("repo-{fi:02}/docs/s{si:02}.md"))
                    .collect();
                json!({
                    "feature_key": format!("feat-{fi:02}"),
                    "spec_files": specs,
                    "path_prefixes": [format!("repo-{fi:02}/src")]
                })
            })
            .collect();
        let rec_locks: Vec<String> = (0..8)
            .map(|i| format!("artifacts/lock_{i:02}.md"))
            .collect();
        let stale_hints: Vec<Value> = (0..4)
            .map(|i| json!({ "path": format!("docs/stale_{i:02}.md") }))
            .collect();
        let audit_json = json!({
            "tier0_charter_files": bloated_t0,
            "features": features,
            "recommended_locked_paths": rec_locks,
            "stale_doc_hints": stale_hints,
        });

        let items = collect_candidate_verify_items(&audit_json);
        // 16 (tier0 capped) + 30 * (10 + 1) + 8 + 4 = 358 > 256
        assert_eq!(items.len(), 358);
        assert!(items.iter().any(|it| it.path == "artifacts/t0_015.md"));
        assert!(!items.iter().any(|it| it.path == "artifacts/t0_016.md"));
        assert!(items.iter().any(|it| it.path == "repo-29/docs/s09.md"));
        assert!(items.iter().any(|it| it.path == "repo-29/src"));
        assert!(items.iter().any(|it| it.path == "artifacts/lock_07.md"));
        assert!(items.iter().any(|it| it.path == "docs/stale_03.md"));

        let mut chunk_sizes = Vec::new();
        let verified = verify_candidate_path_items_chunked(&items, |chunk| {
            chunk_sizes.push(chunk.len());
            async move {
                Ok(AgentVerifyPathsResponse {
                    results: chunk
                        .into_iter()
                        .map(|it| taskflow_proto::AgentVerifyPathResult {
                            path: it.path,
                            exists: true,
                            is_dir: it.kind == AgentVerifyPathKind::FileOrDir,
                            scope: None,
                            repo_id: None,
                            reason: None,
                        })
                        .collect(),
                })
            }
        })
        .await
        .expect("chunked verify must succeed");
        assert_eq!(chunk_sizes, vec![256, 102]);
        assert!(verified.contains_file("repo-29/docs/s09.md"));
        assert!(verified.contains_prefix("repo-29/src"));
        assert!(verified.contains_file("artifacts/lock_07.md"));
        assert!(verified.contains_file("docs/stale_03.md"));

        let repo_mounts: Vec<(String, String)> = (0..30)
            .map(|fi| (format!("repo-{fi:02}"), format!("repo-{fi:02}")))
            .collect();
        let comp = ScanCompleteness {
            scan_source: "EMPTY",
            ws_truncated: false,
            pds_enabled: true,
            data_probed: false,
            data_docs_probed: false,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &HashSet::new(),
            is_multi_repo: true,
            repo_mounts: &repo_mounts,
        };
        let (out, _, _) = validate_and_merge_synthesized_manifest(
            &audit_json,
            &WorkspaceContextManifest::default(),
            &BTreeMap::new(),
            &BTreeMap::new(),
            &repo_mounts,
            &HashSet::new(),
            &comp,
            &verified,
            &[],
        );
        assert_eq!(out.feature_context_map.len(), 30);
        assert_eq!(out.feature_context_map[29].feature_key, "feat-29");
        assert!(
            out.feature_context_map[29]
                .spec_files
                .contains(&"repo-29/docs/s09.md".to_string())
        );
        assert!(
            out.locked_paths
                .contains(&"artifacts/lock_07.md".to_string())
        );
    }

    #[test]
    fn unassigned_docs_excludes_locked_files_and_dirs_without_starving_data_docs() {
        let mut ws_files = BTreeMap::new();
        let mut locked_paths = Vec::new();
        for i in 0..12 {
            let p = format!("artifacts/a_locked_{i:02}.md");
            ws_files.insert(p.clone(), 120);
            locked_paths.push(p);
        }
        for i in 0..3 {
            ws_files.insert(format!("artifacts/keep/dir_doc_{i:02}.md"), 120);
        }
        locked_paths.push("artifacts/keep/".into());

        let mut data_files = BTreeMap::new();
        data_files.insert("magicbase/docs/new-guide.md".into(), 200);

        let manifest = WorkspaceContextManifest {
            locked_paths,
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "magicbase".into(),
                repo_ids: vec!["magicbase".into()],
                ..Default::default()
            }],
            ..Default::default()
        };
        let repo_mounts = vec![("magicbase".to_string(), "magicbase".to_string())];
        let readonly = HashSet::new();

        let (implicit_t3_count, unassigned) = collect_implicit_t3_and_unassigned_docs(
            &manifest,
            &ws_files,
            &data_files,
            &repo_mounts,
            &readonly,
        );
        assert_eq!(implicit_t3_count, 16);
        assert_eq!(unassigned.len(), 1);
        assert_eq!(unassigned[0].path, "magicbase/docs/new-guide.md");
        assert_eq!(
            unassigned[0].suggested_feature_key.as_deref(),
            Some("magicbase")
        );
    }

    #[test]
    fn diagnose_governance_rules_emits_heavy_duration_warning_for_two_or_more_samples() {
        let gov = EffectiveGovernancePolicy {
            workspace_id: "WS-1".into(),
            policy_revision: 1,
            compiled_hash: "h-heavy".into(),
            t0_compiled_anchor: String::new(),
            source_profiles: vec![],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: Default::default(),
            materializations: vec![],
            guard_rules: vec![
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "single-sample".into(),
                    name: "single".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["Cargo.toml".into()],
                    command: "cargo test".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 120,
                    platforms: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-rust".into(),
                    source_profile_slug: "rust-workspace".into(),
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "heavy-median".into(),
                    name: "heavy".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                    repo_selector: None,
                    repo_marker_files: vec!["Cargo.toml".into()],
                    command: "cargo test --workspace".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    timeout_secs: 120,
                    platforms: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-rust".into(),
                    source_profile_slug: "rust-workspace".into(),
                    covers_rule_tags: Vec::new(),
                },
            ],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        let mk_ev = |rule_id: &str, status: GuardRunStatus, duration_ms: u64| {
            taskflow_proto::GuardRunEvidence {
                rule_id: rule_id.into(),
                rule_name: rule_id.into(),
                source_profile_slug: "rust-workspace".into(),
                enforcement: GuardEnforcementMode::Required,
                status,
                exit_code: Some(0),
                duration_ms,
                matched_files: vec![],
                repo_id: None,
                output_tail_redacted: String::new(),
                executed_at: "2026-12-27T00:00:00Z".into(),
                rule_fingerprint: None,
                skip_reason: None,
            }
        };
        let mk_item = |id: &str, runs: Vec<taskflow_proto::GuardRunEvidence>| TaskItem {
            item_id: id.into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-1".into(),
            step_index: 1,
            depends_on: vec![],
            name: id.into(),
            exec_type: "ACP".into(),
            driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
            driver_config: None,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: true,
            status: taskflow_proto::TaskItemStatus::Completed,
            progress_pct: 100,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: runs,
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-27T00:00:00Z".into(),
            completed_at: Some("2026-12-27T00:00:00Z".into()),
        };
        let items = vec![
            mk_item(
                "ITM-1",
                vec![
                    mk_ev("single-sample", GuardRunStatus::Passed, 110_000),
                    mk_ev("single-sample", GuardRunStatus::SkippedNoMatch, 110_000),
                    mk_ev("heavy-median", GuardRunStatus::Passed, 95_000),
                ],
            ),
            mk_item(
                "ITM-2",
                vec![mk_ev("heavy-median", GuardRunStatus::Failed, 92_000)],
            ),
        ];
        let markers = HashSet::from(["cargo.toml".to_string()]);
        let diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &HashMap::new(),
            &BTreeMap::new(),
            &WritableFrontendProbe::default(),
            &items,
        );
        let heavy: Vec<_> = diags
            .iter()
            .filter(|d| d.code == "GUARD_HEAVY_DURATION_WARNING")
            .collect();
        assert_eq!(heavy.len(), 1);
        assert_eq!(heavy[0].rule_id.as_deref(), Some("heavy-median"));
        assert_eq!(heavy[0].severity, "INFO");
        assert_eq!(heavy[0].current_timeout_secs, Some(120));
    }

    #[test]
    fn diagnose_governance_rules_filters_stale_rule_fingerprint_runs() {
        let rule = taskflow_proto::EffectiveGuardRule {
            rule_id: "cargo-check".into(),
            name: "Cargo Check".into(),
            file_globs: vec!["**/*.rs".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec!["Cargo.toml".into()],
            command: "cargo check --workspace".into(),
            enforcement: GuardEnforcementMode::Required,
            auto_run: true,
            timeout_secs: 120,
            platforms: vec![],
            required_tools: vec![],
            source_profile_id: "gov-rust".into(),
            source_profile_slug: "rust-workspace".into(),
            covers_rule_tags: Vec::new(),
        };
        let current_fp = rule.spec_fingerprint();
        let gov = EffectiveGovernancePolicy {
            policy_revision: 2,
            guard_rules: vec![rule],
            ..Default::default()
        };
        let mk_ev = |status: GuardRunStatus,
                     duration_ms: u64,
                     tail: &str,
                     fp: Option<&str>|
         -> taskflow_proto::GuardRunEvidence {
            taskflow_proto::GuardRunEvidence {
                rule_id: "cargo-check".into(),
                rule_name: "Cargo Check".into(),
                source_profile_slug: "rust-workspace".into(),
                enforcement: GuardEnforcementMode::Required,
                status,
                exit_code: Some(1),
                duration_ms,
                matched_files: vec![],
                repo_id: None,
                output_tail_redacted: tail.into(),
                executed_at: "2026-12-27T00:00:00Z".into(),
                rule_fingerprint: fp.map(str::to_string),
                skip_reason: None,
            }
        };
        let mk_item = |id: &str, runs: Vec<taskflow_proto::GuardRunEvidence>| TaskItem {
            item_id: id.into(),
            task_id: "TSK-1".into(),
            workspace_id: "WS-1".into(),
            step_index: 1,
            depends_on: vec![],
            name: id.into(),
            exec_type: "ACP".into(),
            driver_mode: taskflow_proto::ExecutionDriverMode::AcpAgent,
            driver_config: None,
            exec_command: String::new(),
            quiesce_hook_cmd: None,
            env_overrides: BTreeMap::new(),
            resumable: true,
            cross_platform: true,
            status: taskflow_proto::TaskItemStatus::Completed,
            progress_pct: 100,
            structured_outcome: None,
            turn_harvest: None,
            guard_runs: runs,
            outcome_acknowledged_at: None,
            superseded_by_item_id: None,
            outcome_ack_note: None,
            last_error: None,
            started_at: None,
            updated_at: "2026-12-27T00:00:00Z".into(),
            completed_at: Some("2026-12-27T00:00:00Z".into()),
        };
        let markers = HashSet::from(["cargo.toml".to_string()]);
        let stale_fp = Some("000000000000");
        let stale_items = vec![mk_item(
            "ITM-1",
            vec![
                mk_ev(GuardRunStatus::SkippedNoMatch, 100_000, "", stale_fp),
                mk_ev(GuardRunStatus::SkippedNoMatch, 100_000, "", stale_fp),
                mk_ev(GuardRunStatus::SkippedNoMatch, 100_000, "", stale_fp),
                mk_ev(GuardRunStatus::TimedOut, 120_000, "timed out", stale_fp),
                mk_ev(GuardRunStatus::TimedOut, 120_000, "timed out", stale_fp),
                mk_ev(
                    GuardRunStatus::Failed,
                    100_000,
                    "could not find `Cargo.toml`",
                    stale_fp,
                ),
                mk_ev(
                    GuardRunStatus::Failed,
                    100_000,
                    "could not find `Cargo.toml`",
                    stale_fp,
                ),
            ],
        )];
        let stale_diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &HashMap::new(),
            &BTreeMap::new(),
            &WritableFrontendProbe::default(),
            &stale_items,
        );
        for code in [
            "RULE_ALWAYS_SKIPPED_MARKER_MISMATCH",
            "INFRA_TOOL_OR_TIMEOUT_LOOP",
            "RULE_OVERBROAD_MULTI_REPO_FANOUT",
            "GUARD_HEAVY_DURATION_WARNING",
        ] {
            assert!(
                !stale_diags.iter().any(|d| d.code == code),
                "stale fingerprint run must not trigger {code}: {stale_diags:?}"
            );
        }

        // Structured skip_reason convergence: 3x NoAffectedTarget or 3x NoChangedFiles with marker present
        // must NOT warn RULE_ALWAYS_SKIPPED_MARKER_MISMATCH, while 3x MarkerMismatch MUST warn.
        let mk_skip_ev = |reason: taskflow_proto::GuardSkipReason| {
            let mut ev = mk_ev(
                GuardRunStatus::SkippedNoMatch,
                0,
                "skipped",
                Some(&current_fp),
            );
            ev.skip_reason = Some(reason);
            ev
        };
        for reason in [
            taskflow_proto::GuardSkipReason::NoAffectedTarget,
            taskflow_proto::GuardSkipReason::NoChangedFiles,
        ] {
            let benign_items = vec![mk_item(
                "ITM-B",
                vec![mk_skip_ev(reason), mk_skip_ev(reason), mk_skip_ev(reason)],
            )];
            let benign_diags = diagnose_governance_rules_deterministic(
                Some(&gov),
                &markers,
                &HashMap::new(),
                &BTreeMap::new(),
                &WritableFrontendProbe::default(),
                &benign_items,
            );
            assert!(
                !benign_diags
                    .iter()
                    .any(|d| d.code == "RULE_ALWAYS_SKIPPED_MARKER_MISMATCH"),
                "benign {reason:?} with marker present must not warn: {benign_diags:?}"
            );
        }
        let mm_items = vec![mk_item(
            "ITM-MM",
            vec![
                mk_skip_ev(taskflow_proto::GuardSkipReason::MarkerMismatch),
                mk_skip_ev(taskflow_proto::GuardSkipReason::MarkerMismatch),
                mk_skip_ev(taskflow_proto::GuardSkipReason::MarkerMismatch),
            ],
        )];
        let mm_diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &HashMap::new(),
            &BTreeMap::new(),
            &WritableFrontendProbe::default(),
            &mm_items,
        );
        assert!(
            mm_diags
                .iter()
                .any(|d| d.code == "RULE_ALWAYS_SKIPPED_MARKER_MISMATCH"
                    && d.detail.contains("MARKER_MISMATCH")),
            "3x MarkerMismatch must warn: {mm_diags:?}"
        );

        // Matching fingerprint and legacy None/empty fingerprint runs continue to trigger diagnostics.
        let matching_items = vec![mk_item(
            "ITM-2",
            vec![
                mk_ev(GuardRunStatus::Passed, 100_000, "", Some(&current_fp)),
                mk_ev(GuardRunStatus::TimedOut, 105_000, "timed out", None),
            ],
        )];
        let match_diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &HashMap::new(),
            &BTreeMap::new(),
            &WritableFrontendProbe::default(),
            &matching_items,
        );
        assert!(
            match_diags
                .iter()
                .any(|d| d.code == "INFRA_TOOL_OR_TIMEOUT_LOOP")
        );
        assert!(
            match_diags
                .iter()
                .any(|d| d.code == "GUARD_HEAVY_DURATION_WARNING")
        );
    }

    #[test]
    fn governance_diagnostics_detect_empty_globs_dup_cmd_missing_markers_and_readonly_stack() {
        let gov = EffectiveGovernancePolicy {
            workspace_id: "WS-MULTI".into(),
            policy_revision: 1,
            compiled_hash: "h".into(),
            t0_compiled_anchor: String::new(),
            source_profiles: vec![],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: taskflow_proto::GovernanceReviewPolicy::default(),
            materializations: vec![],
            guard_rules: vec![
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "platform-governance-check".into(),
                    name: "custom make test".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    file_globs: vec![],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    command: "make test".into(),
                    timeout_secs: 120,
                    platforms: vec![],
                    repo_marker_files: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-core".into(),
                    source_profile_slug: "workspace:core-engineering".into(),
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "go-unit-tests".into(),
                    name: "go unit tests".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    file_globs: vec!["**/*.go".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    command: "make --no-print-directory test".into(),
                    timeout_secs: 180,
                    platforms: vec![],
                    repo_marker_files: vec![],
                    required_tools: vec![],
                    source_profile_id: "gov-go".into(),
                    source_profile_slug: "go-web-makefile".into(),
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "rust-fmt".into(),
                    name: "rust fmt".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    command: "cargo fmt --check".into(),
                    timeout_secs: 120,
                    platforms: vec![],
                    repo_marker_files: vec!["Cargo.toml".into()],
                    required_tools: vec![],
                    source_profile_id: "gov-rust".into(),
                    source_profile_slug: "rust-workspace".into(),
                    covers_rule_tags: Vec::new(),
                },
            ],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        let markers = HashSet::from(["go.mod".to_string(), "makefile".to_string()]);
        let marker_repos = HashMap::from([(
            "go.mod".to_string(),
            vec!["magicrunner".to_string(), "magiccas".to_string()],
        )]);
        let data_files = BTreeMap::from([("magicdatahub/Cargo.toml".to_string(), 100u64)]);
        let readonly_mounts = HashSet::from(["magicdatahub".to_string()]);

        let mut diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &markers,
            &marker_repos,
            &data_files,
            &WritableFrontendProbe::default(),
            &[],
        );
        diags.extend(diagnose_readonly_stack_profile_bindings(
            Some(&gov),
            &markers,
            &readonly_mounts,
            &data_files,
            &WritableFrontendProbe::default(),
        ));
        let codes: HashSet<&str> = diags.iter().map(|d| d.code.as_str()).collect();
        for expected in [
            "EMPTY_FILE_GLOBS_GUARD",
            "DUPLICATE_GUARD_COMMAND",
            "MISSING_REPO_MARKER_FILES",
            "READONLY_STACK_PROFILE_BOUND",
        ] {
            assert!(codes.contains(expected), "missing {expected} in {codes:?}");
        }
    }

    #[test]
    fn canonical_feature_stem_merges_versioned_duplicates_and_trims_trailing_dots() {
        assert_eq!(
            truncate_feature_key_slug("unified-authorization-governance-convergence-v2.", 48),
            "unified-authorization-governance-convergence-v2"
        );
        assert_eq!(
            canonical_feature_stem("application-usage-visibility-scope-v1.0"),
            canonical_feature_stem("application-usage-visibility-scope")
        );
        let mut manifest = WorkspaceContextManifest {
            feature_context_map: vec![FeatureContextEntry {
                feature_key: "application-usage-visibility-scope".into(),
                match_keywords: vec!["visibility".into()],
                spec_files: vec!["a.md".into()],
                weight: 80,
                ..Default::default()
            }],
            pending_feature_proposals: vec![taskflow_proto::PendingFeatureProposal {
                entry: FeatureContextEntry {
                    feature_key: "application-usage-visibility-scope-v1.0".into(),
                    match_keywords: vec!["scope".into()],
                    spec_files: vec!["b.md".into()],
                    weight: 80,
                    ..Default::default()
                },
                reason: "dup".into(),
                source_turn_id: None,
                evidence_paths: vec![],
                proposed_at: "2026-12-28T00:00:00Z".into(),
            }],
            ..Default::default()
        };
        dedup_pending_proposals_against_features(&mut manifest);
        assert!(manifest.pending_feature_proposals.is_empty());
    }

    #[test]
    fn rcy_971e_f02_merge_test_commands_and_dedup_locked_stem_and_truncated_keys() {
        // 1) merge_feature_entry_into merges test_commands case-insensitively with cap 4.
        let mut dst = FeatureContextEntry {
            feature_key: "auth-scope".into(),
            test_commands: vec!["cargo test -p a".into(), "cargo test -p b".into()],
            ..Default::default()
        };
        let src = FeatureContextEntry {
            feature_key: "auth-scope-v1.0".into(),
            test_commands: vec![
                "CARGO TEST -P A".into(),
                "cargo test -p c".into(),
                "cargo test -p d".into(),
                "cargo test -p e".into(),
            ],
            ..Default::default()
        };
        merge_feature_entry_into(&mut dst, src);
        assert_eq!(
            dst.test_commands,
            vec![
                "cargo test -p a",
                "cargo test -p b",
                "cargo test -p c",
                "cargo test -p d"
            ]
        );

        let ws_files = BTreeMap::from([("artifacts/locked_spec.md".to_string(), 100u64)]);
        let data_files = BTreeMap::from([("crates/a/lib.rs".to_string(), 50u64)]);
        let mounts: Vec<(String, String)> = vec![];
        let empty_probed = HashSet::new();
        let comp = ScanCompleteness {
            scan_source: "LIVE",
            ws_truncated: false,
            pds_enabled: false,
            data_probed: true,
            data_docs_probed: true,
            single_data_docs_truncated: false,
            probed_multi_docs_mounts: &empty_probed,
            is_multi_repo: false,
            repo_mounts: &mounts,
        };
        let verified = VerifiedPathSet::from_maps(&ws_files, &data_files);
        let empty_ro = HashSet::new();
        let long_locked_key =
            "very-long-locked-feature-key-spanning-past-forty-eight-characters-total";
        let current = WorkspaceContextManifest {
            feature_context_map: vec![
                FeatureContextEntry {
                    feature_key: "auth-scope".into(),
                    weight: 91,
                    locked: true,
                    spec_files: vec!["artifacts/locked_spec.md".into()],
                    test_commands: vec!["cargo test -p auth".into()],
                    ..Default::default()
                },
                FeatureContextEntry {
                    feature_key: long_locked_key.into(),
                    weight: 89,
                    locked: true,
                    spec_files: vec!["artifacts/locked_spec.md".into()],
                    test_commands: vec!["cargo test -p long".into()],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        // 2) audit returns versioned alias before exact key, plus truncated long locked key.
        let llm_both = json!({
            "features": [
                {
                    "feature_key": "auth-scope-v1.0",
                    "weight": 70,
                    "test_commands": ["cargo test -p auth-v1"]
                },
                {
                    "feature_key": "auth-scope",
                    "weight": 75,
                    "test_commands": ["cargo test -p auth-exact", "CARGO TEST -P AUTH"]
                },
                {
                    "feature_key": truncate_feature_key_slug(long_locked_key, 48),
                    "weight": 65,
                    "test_commands": ["cargo test -p long-extra"]
                }
            ]
        });
        let (out_both, _, _) = validate_and_merge_synthesized_manifest(
            &llm_both,
            &current,
            &ws_files,
            &data_files,
            &mounts,
            &empty_ro,
            &comp,
            &verified,
            &[],
        );
        assert_eq!(out_both.feature_context_map.len(), 2);
        let auth_both = out_both
            .feature_context_map
            .iter()
            .find(|f| f.feature_key == "auth-scope")
            .expect("locked feature_key auth-scope preserved");
        assert!(auth_both.locked);
        assert_eq!(auth_both.weight, 91);
        assert_eq!(
            auth_both.test_commands,
            vec![
                "cargo test -p auth",
                "cargo test -p auth-v1",
                "cargo test -p auth-exact"
            ]
        );
        let long_both = out_both
            .feature_context_map
            .iter()
            .find(|f| f.feature_key == long_locked_key)
            .expect("locked >48 char feature_key preserved without duplicate");
        assert!(long_both.locked);
        assert_eq!(long_both.weight, 89);
        assert_eq!(
            long_both.test_commands,
            vec!["cargo test -p long", "cargo test -p long-extra"]
        );

        // 3) audit returns ONLY versioned alias auth-scope-v1.0.
        let llm_alias_only = json!({
            "features": [
                {
                    "feature_key": "auth-scope-v1.0",
                    "weight": 70,
                    "test_commands": ["cargo test -p auth-only-alias"]
                }
            ]
        });
        let (out_alias, _, _) = validate_and_merge_synthesized_manifest(
            &llm_alias_only,
            &current,
            &ws_files,
            &data_files,
            &mounts,
            &empty_ro,
            &comp,
            &verified,
            &[],
        );
        assert_eq!(out_alias.feature_context_map.len(), 2);
        let auth_alias = out_alias
            .feature_context_map
            .iter()
            .find(|f| f.feature_key == "auth-scope")
            .expect("single alias merged into locked auth-scope");
        assert_eq!(
            auth_alias.test_commands,
            vec!["cargo test -p auth", "cargo test -p auth-only-alias"]
        );
    }

    #[test]
    fn rcy_971e_f03_readonly_stack_profile_slash_markers_and_mixed_profile_aggregation() {
        let gov = EffectiveGovernancePolicy {
            workspace_id: "WS-RO-F03".into(),
            policy_revision: 1,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "a".into(),
            source_profiles: vec![],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: taskflow_proto::GovernanceReviewPolicy::default(),
            materializations: vec![],
            guard_rules: vec![
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "fe-syntax-and-tests".into(),
                    name: "fe tests".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    file_globs: vec!["frontend/**".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    command: "node frontend/tests/run.mjs".into(),
                    timeout_secs: 120,
                    platforms: vec![],
                    repo_marker_files: vec![
                        "frontend/index.html".into(),
                        "frontend/tests/run.mjs".into(),
                    ],
                    required_tools: vec![],
                    source_profile_id: "gov-fe".into(),
                    source_profile_slug: "frontend-web".into(),
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "web-pkg-check".into(),
                    name: "web pkg".into(),
                    enforcement: GuardEnforcementMode::Advisory,
                    auto_run: true,
                    file_globs: vec!["**/*.js".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    command: "npm test".into(),
                    timeout_secs: 120,
                    platforms: vec![],
                    repo_marker_files: vec!["package.json".into()],
                    required_tools: vec![],
                    source_profile_id: "gov-mixed".into(),
                    source_profile_slug: "go-web-makefile".into(),
                    covers_rule_tags: Vec::new(),
                },
                taskflow_proto::EffectiveGuardRule {
                    rule_id: "go-unit-tests".into(),
                    name: "go test".into(),
                    enforcement: GuardEnforcementMode::Required,
                    auto_run: true,
                    file_globs: vec!["**/*.go".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
                    repo_selector: None,
                    command: "go test ./...".into(),
                    timeout_secs: 120,
                    platforms: vec![],
                    repo_marker_files: vec!["go.mod".into()],
                    required_tools: vec![],
                    source_profile_id: "gov-mixed".into(),
                    source_profile_slug: "go-web-makefile".into(),
                    covers_rule_tags: Vec::new(),
                },
            ],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        let writable_markers = HashSet::from(["go.mod".to_string()]);
        let readonly_mounts = HashSet::from(["taskflow-ref".to_string()]);
        let data_files = BTreeMap::from([
            ("taskflow-ref/frontend/index.html".to_string(), 100u64),
            ("taskflow-ref/frontend/tests/run.mjs".to_string(), 100u64),
            ("taskflow-ref/package.json".to_string(), 50u64),
            ("app/go.mod".to_string(), 30u64),
        ]);

        for probe in [
            WritableFrontendProbe::default(),
            WritableFrontendProbe {
                probed: true,
                subpaths: HashSet::new(),
            },
        ] {
            let diags = diagnose_readonly_stack_profile_bindings(
                Some(&gov),
                &writable_markers,
                &readonly_mounts,
                &data_files,
                &probe,
            );
            let slugs: Vec<&str> = diags
                .iter()
                .map(|d| d.profile_id.as_deref().unwrap_or(""))
                .collect();
            assert_eq!(
                slugs,
                vec!["frontend-web"],
                "expected only frontend-web flagged (mixed go-web-makefile must NOT flag), probe.probed={}: {diags:?}",
                probe.probed
            );
        }
    }

    #[test]
    fn f05_duplicate_guard_command_respects_repo_selector_and_platforms() {
        let mk = |id: &str, sel: Option<&str>, plats: &[&str]| taskflow_proto::EffectiveGuardRule {
            rule_id: id.into(),
            name: id.into(),
            source_profile_id: "p1".into(),
            source_profile_slug: "core".into(),
            file_globs: vec!["**/*.rs".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: sel.map(str::to_string),
            repo_marker_files: vec![],
            command: "cargo test".into(),
            enforcement: taskflow_proto::GuardEnforcementMode::Advisory,
            auto_run: true,
            timeout_secs: 60,
            platforms: plats.iter().map(|s| (*s).to_string()).collect(),
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        };
        let disjoint = vec![
            mk("a-linux", Some("svc-a"), &["linux"]),
            mk("b-linux", Some("svc-b"), &["linux"]),
            mk("a-win", Some("svc-a"), &["windows"]),
        ];
        assert!(find_duplicate_guard_command_groups(&disjoint).is_empty());

        let negated_pair = vec![
            mk("a-linux", Some("svc-a"), &["linux"]),
            mk("not-a", Some("!svc-a"), &["linux"]),
        ];
        assert!(find_duplicate_guard_command_groups(&negated_pair).is_empty());

        let overlap = vec![
            mk("a-linux", Some("svc-a"), &["linux"]),
            mk("star-all", Some("*"), &[]),
        ];
        let groups = find_duplicate_guard_command_groups(&overlap);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].2, vec!["a-linux", "star-all"]);

        let gov = taskflow_proto::EffectiveGovernancePolicy {
            workspace_id: "WS-DUP".into(),
            policy_revision: 1,
            compiled_hash: "h".into(),
            t0_compiled_anchor: "a".into(),
            source_profiles: vec![],
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: taskflow_proto::GovernanceReviewPolicy::default(),
            materializations: vec![],
            guard_rules: disjoint,
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
        };
        let diags = diagnose_governance_rules_deterministic(
            Some(&gov),
            &HashSet::new(),
            &HashMap::new(),
            &BTreeMap::new(),
            &WritableFrontendProbe::default(),
            &[],
        );
        assert!(
            !diags.iter().any(|d| d.code == "DUPLICATE_GUARD_COMMAND"),
            "disjoint repo_selector / platforms must not emit DUPLICATE_GUARD_COMMAND: {diags:?}"
        );
    }
}
