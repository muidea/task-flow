//! v2.21 Phase 3 unified governance & shared-knowledge proposal engine and HTTP routes.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use axum::{
    Json,
    extract::{Path, Query, State},
    http::HeaderMap,
};
use serde::Deserialize;
use taskflow_proto::{
    ApplyProposalRequest, AutomationPolicySettings, CreateSharedKnowledgePackRequest,
    GOVERNANCE_MAX_CHARTER_RULES, GOVERNANCE_MAX_P0_INVARIANTS_PER_PROFILE,
    GOVERNANCE_MAX_PREFLIGHT_ITEMS, GovernanceKnowledgeProposal, GovernanceKnowledgeProposalKind,
    GovernanceProfile, GovernanceProfileSpec, GovernanceVersionMode, GuardEnforcementMode,
    ListProposalsResponse, ProposalDryRunResult, ProposalStatus, ProposalTargetKind,
    RejectProposalRequest, SelfInspectionFinding, SharedBindingSyncHealth,
    SharedKnowledgeEntryInput, SharedKnowledgePack, SharedVersionMode, TaskFlowError,
    TaskFlowResult, UpdateAutomationPolicySettingsRequest, UpdateGovernanceProfileRequest,
    UpdateSharedKnowledgePackRequest, UpsertPendingProposalInput, WorkspaceGovernanceBindingInput,
    WorkspaceSharedContextBindingInput,
};
use taskflow_storage::TaskFlowRepo;
use tokio::sync::Mutex;

use crate::{
    agent_transport::AgentTransport,
    builtin_git::BuiltinGitService,
    control_http::{AppHttpError, HttpState, check_admin_auth},
    shared_context_sync::{recompute_and_propagate_shared_context_updates, scrub_shared_text},
};
use modorch::ServiceHandle;

const SHARED_PACK_AUTO_PROMOTE_SOFT_BUDGET_BYTES: usize =
    taskflow_proto::MAX_KNOWLEDGE_PACK_TOTAL_BYTES / 2;

fn promote_export_blob_priority_score(path: &str) -> u8 {
    let norm = path.trim().replace('\\', "/");
    let low = norm.to_ascii_lowercase();
    let file_name = low.rsplit('/').next().unwrap_or(&low);
    if !low.contains('/') && file_name == "readme.md" {
        return 0;
    }
    if [
        "review-",
        "review_",
        "archive/",
        "changelog",
        "history",
        "draft",
        "scratch",
        "notes",
        "report",
    ]
    .iter()
    .any(|kw| low.contains(kw))
    {
        return 4;
    }
    if [
        "contract",
        "spec",
        "invariant",
        "schema",
        "api",
        "baseline",
        "architecture",
        "protocol",
        "delivery_status",
    ]
    .iter()
    .any(|kw| low.contains(kw))
    {
        return 1;
    }
    if low.starts_with("docs/") || low.starts_with("artifacts/") {
        return 2;
    }
    3
}

fn proposal_op_mutex() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

#[derive(Debug, Clone, Deserialize, Default)]
pub(crate) struct ListProposalsQuery {
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub offset: Option<usize>,
}

fn estimate_profile_t0_chars(spec: &GovernanceProfileSpec) -> usize {
    let p0_chars: usize = spec.p0_invariants.iter().map(|s| s.chars().count()).sum();
    let charter_chars: usize = spec.charter_rules.iter().map(|s| s.chars().count()).sum();
    let preflight_chars: usize = spec
        .preflight_checklist
        .iter()
        .map(|s| s.chars().count())
        .sum();
    p0_chars
        .saturating_add(charter_chars)
        .saturating_add(preflight_chars)
}

fn extract_replace_target_index(
    proposal: &GovernanceKnowledgeProposal,
    req: Option<&ApplyProposalRequest>,
) -> Option<usize> {
    req.and_then(|r| r.replace_target_index).or_else(|| {
        proposal
            .diff_json
            .get("replace_target_index")
            .and_then(serde_json::Value::as_u64)
            .map(|v| v as usize)
    })
}

fn scan_json_strings_for_redaction(value: &serde_json::Value, secrets: &[String]) -> usize {
    match value {
        serde_json::Value::String(s) => scrub_shared_text(s, secrets).1,
        serde_json::Value::Array(arr) => arr
            .iter()
            .map(|v| scan_json_strings_for_redaction(v, secrets))
            .sum(),
        serde_json::Value::Object(map) => map
            .values()
            .map(|v| scan_json_strings_for_redaction(v, secrets))
            .sum(),
        _ => 0,
    }
}

fn apply_rule_merge_to_spec(
    spec: &mut GovernanceProfileSpec,
    diff: &serde_json::Value,
    replace_idx: Option<usize>,
) -> Result<(), (bool, String)> {
    let section = diff
        .get("section")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("charter_rules");
    let new_item = diff
        .get("item")
        .or_else(|| diff.get("value"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            (
                false,
                "diff_json missing non-empty 'item' string".to_string(),
            )
        })?;

    let (target_list, cap, label) = match section {
        "p0_invariants" => (
            &mut spec.p0_invariants,
            GOVERNANCE_MAX_P0_INVARIANTS_PER_PROFILE,
            "p0_invariants",
        ),
        "preflight_checklist" => (
            &mut spec.preflight_checklist,
            GOVERNANCE_MAX_PREFLIGHT_ITEMS,
            "preflight_checklist",
        ),
        _ => (
            &mut spec.charter_rules,
            GOVERNANCE_MAX_CHARTER_RULES,
            "charter_rules",
        ),
    };

    if target_list.iter().any(|existing| existing == new_item) {
        return Ok(());
    }
    if let Some(idx) = replace_idx {
        if idx >= target_list.len() {
            return Err((
                false,
                format!(
                    "replace_target_index {idx} out of bounds for {label} (len={})",
                    target_list.len()
                ),
            ));
        }
        target_list[idx] = new_item.to_string();
        Ok(())
    } else if target_list.len() >= cap {
        Err((
            true,
            format!(
                "{label} is already at capacity ({cap}); specify replace_target_index to merge or replace an existing item"
            ),
        ))
    } else {
        target_list.push(new_item.to_string());
        Ok(())
    }
}

fn apply_rule_retire_to_spec(spec: &mut GovernanceProfileSpec, diff: &serde_json::Value) {
    let section = diff
        .get("section")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("charter_rules");
    let remove_idx = diff
        .get("index")
        .or_else(|| diff.get("replace_target_index"))
        .and_then(serde_json::Value::as_u64)
        .map(|v| v as usize);
    let remove_item = diff
        .get("item")
        .and_then(serde_json::Value::as_str)
        .map(str::trim);
    let list = match section {
        "preflight_checklist" => &mut spec.preflight_checklist,
        _ => &mut spec.charter_rules,
    };
    if let Some(idx) = remove_idx {
        if idx < list.len() {
            list.remove(idx);
        }
    } else if let Some(val) = remove_item {
        list.retain(|x| x != val);
    }
}

fn apply_marker_fix_to_spec(spec: &mut GovernanceProfileSpec, diff: &serde_json::Value) {
    let rule_id = diff
        .get("rule_id")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let markers: Vec<String> = diff
        .get("repo_marker_files")
        .and_then(serde_json::Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(serde_json::Value::as_str)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    if markers.is_empty() {
        return;
    }
    for gr in &mut spec.guard_rules {
        if rule_id.is_empty() || gr.rule_id == rule_id {
            gr.repo_marker_files = markers.clone();
        }
    }
}

fn to_binding_inputs(
    bindings: Vec<taskflow_proto::WorkspaceSharedContextBinding>,
) -> Vec<WorkspaceSharedContextBindingInput> {
    bindings
        .into_iter()
        .map(|b| WorkspaceSharedContextBindingInput {
            alias: b.alias,
            source: b.source,
            match_keywords: b.match_keywords,
            sort_order: b.sort_order,
            read_only_notice: b.read_only_notice,
        })
        .collect()
}

fn to_gov_binding_inputs(
    bindings: Vec<taskflow_proto::WorkspaceGovernanceBindingView>,
) -> Vec<WorkspaceGovernanceBindingInput> {
    bindings
        .into_iter()
        .map(|b| WorkspaceGovernanceBindingInput {
            profile_id: b.profile_id,
            version_mode: b.version_mode,
            pinned_revision: b.pinned_revision,
            enabled: b.enabled,
            disabled_guard_rule_ids: b.disabled_guard_rule_ids,
            extra_charter_rules: b.extra_charter_rules,
            guard_overrides: b.guard_overrides,
            extra_guard_rules: b.extra_guard_rules,
            sort_order: b.sort_order,
        })
        .collect()
}

/// Pending post-commit remote broadcasts executed ONLY after releasing `proposal_op_mutex()`.
#[derive(Debug, Default)]
struct PendingProposalFanout {
    gov_ws_ids: Vec<String>,
    shared_ws_ids: Vec<String>,
}

async fn execute_proposal_fanout(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    fanout: PendingProposalFanout,
) {
    if !fanout.gov_ws_ids.is_empty() {
        let _ = crate::resource_sync::broadcast_governance_policy_updates(
            repo,
            transport,
            &fanout.gov_ws_ids,
        )
        .await;
    }
    if !fanout.shared_ws_ids.is_empty() {
        let _ = Box::pin(recompute_and_propagate_shared_context_updates(
            repo,
            git_handle,
            transport,
            &fanout.shared_ws_ids,
        ))
        .await;
    }
}

/// Simulates baseline revision check, secret redaction, capacity/merge rules, and budget impact.
pub async fn dry_run_proposal(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    proposal: &GovernanceKnowledgeProposal,
    req: Option<&ApplyProposalRequest>,
) -> TaskFlowResult<ProposalDryRunResult> {
    let mut out = ProposalDryRunResult {
        ok: true,
        budget_ok: true,
        affected_workspace_ids: proposal.affected_workspace_ids.clone(),
        ..Default::default()
    };

    let target_pack = if proposal.target_kind == ProposalTargetKind::KnowledgePack
        && proposal.kind != GovernanceKnowledgeProposalKind::SharedPackPromoteFromExport
    {
        repo.get_shared_knowledge_pack(&proposal.target_id).await?
    } else {
        None
    };

    let mut secret_ws: BTreeSet<String> = proposal.affected_workspace_ids.iter().cloned().collect();
    if proposal.target_kind == ProposalTargetKind::WorkspaceBinding
        && !proposal.target_id.trim().is_empty()
    {
        secret_ws.insert(proposal.target_id.clone());
    }
    if let Some(ref pack) = target_pack
        && let Some(ref meta) = pack.origin_metadata
        && !meta.origin_workspace_id.trim().is_empty()
    {
        secret_ws.insert(meta.origin_workspace_id.trim().to_string());
    }
    let mut secrets = Vec::new();
    for ws_id in &secret_ws {
        secrets.extend(
            crate::shared_context_sync::collect_workspace_redaction_secrets(repo, ws_id).await,
        );
    }
    secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    secrets.dedup();
    let redaction_hits = scan_json_strings_for_redaction(&proposal.diff_json, &secrets);
    out.redaction_hits = redaction_hits;
    if redaction_hits > 0 {
        out.ok = false;
        out.errors.push(format!(
            "secret redaction hit ({redaction_hits}) detected in proposal payload"
        ));
    }

    match proposal.target_kind {
        ProposalTargetKind::GovernanceProfile => {
            let Some(detail) = repo
                .get_governance_profile_detail(&proposal.target_id)
                .await?
            else {
                out.ok = false;
                out.errors.push(format!(
                    "target governance profile '{}' not found",
                    proposal.target_id
                ));
                return Ok(out);
            };
            let profile = detail.profile;
            if proposal.base_revision > 0 && profile.revision != proposal.base_revision {
                out.conflict = true;
                out.ok = false;
                out.errors.push(format!(
                    "revision conflict: proposal base r{} != current r{}",
                    proposal.base_revision, profile.revision
                ));
            }
            out.t0_chars_before = estimate_profile_t0_chars(&profile.spec);
            let mut sim_spec = profile.spec.clone();
            match proposal.kind {
                GovernanceKnowledgeProposalKind::GovRuleMergeOrAdd => {
                    let r_idx = extract_replace_target_index(proposal, req);
                    if let Err((needs_replace, msg)) =
                        apply_rule_merge_to_spec(&mut sim_spec, &proposal.diff_json, r_idx)
                    {
                        out.requires_replace_target = needs_replace;
                        out.ok = false;
                        out.budget_ok = !needs_replace && out.budget_ok;
                        out.errors.push(msg);
                    }
                }
                GovernanceKnowledgeProposalKind::GovRuleRetireSubsumed => {
                    apply_rule_retire_to_spec(&mut sim_spec, &proposal.diff_json);
                }
                GovernanceKnowledgeProposalKind::GovRuleMarkerFix => {
                    apply_marker_fix_to_spec(&mut sim_spec, &proposal.diff_json);
                }
                _ => {}
            }
            out.t0_chars_after = estimate_profile_t0_chars(&sim_spec);
            if let Err(err) = taskflow_proto::validate_governance_profile_spec(&sim_spec) {
                out.ok = false;
                out.budget_ok = false;
                out.errors.push(err);
            }
        }
        ProposalTargetKind::KnowledgePack => {
            if proposal.kind == GovernanceKnowledgeProposalKind::SharedPackPromoteFromExport {
                // Creating or updating a promoted pack from export snapshot.
                out.binding_bytes_after = proposal
                    .budget_impact_json
                    .get("binding_bytes_after")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
            } else {
                let Some(pack) = target_pack else {
                    out.ok = false;
                    out.errors.push(format!(
                        "target knowledge pack '{}' not found",
                        proposal.target_id
                    ));
                    return Ok(out);
                };
                if proposal.base_revision > 0 && pack.revision != proposal.base_revision {
                    out.conflict = true;
                    out.ok = false;
                    out.errors.push(format!(
                        "revision conflict: proposal base r{} != current r{}",
                        proposal.base_revision, pack.revision
                    ));
                }
                let before_bytes: u64 = pack
                    .entries
                    .iter()
                    .map(|e| e.content_markdown.len() as u64)
                    .sum();
                out.binding_bytes_before = before_bytes;
                let has_explicit_entries = proposal
                    .diff_json
                    .get("entries")
                    .is_some_and(|v| !v.is_null());
                if has_explicit_entries {
                    match serde_json::from_value::<Vec<SharedKnowledgeEntryInput>>(
                        proposal.diff_json.get("entries").cloned().unwrap(),
                    ) {
                        Ok(entries) => {
                            let after_bytes: u64 = entries
                                .iter()
                                .map(|e| e.content_markdown.len() as u64)
                                .sum();
                            out.binding_bytes_after = after_bytes;
                            if after_bytes > taskflow_proto::MAX_KNOWLEDGE_PACK_TOTAL_BYTES as u64 {
                                out.budget_ok = false;
                                out.ok = false;
                                out.errors.push(format!(
                                    "knowledge pack size ({after_bytes} B) exceeds limit ({} B)",
                                    taskflow_proto::MAX_KNOWLEDGE_PACK_TOTAL_BYTES
                                ));
                            }
                        }
                        Err(err) => {
                            out.ok = false;
                            out.budget_ok = false;
                            out.errors
                                .push(format!("invalid proposal entries payload: {err}"));
                        }
                    }
                } else if proposal.kind
                    == GovernanceKnowledgeProposalKind::SharedPackAutoRefreshBlocked
                    && pack.origin_metadata.is_some()
                {
                    let Some(gh) = git_handle else {
                        out.ok = false;
                        out.errors.push(
                            "builtin-git service unavailable to validate upstream origin pack"
                                .to_string(),
                        );
                        return Ok(out);
                    };
                    let git_lease = gh.acquire().map_err(|e| {
                        TaskFlowError::Internal(format!("builtin-git acquire: {e}"))
                    })?;
                    match crate::shared_context_sync::load_and_validate_origin_pack_refresh(
                        repo, &git_lease, &pack,
                    )
                    .await
                    {
                        Ok(cand) => {
                            out.binding_bytes_after = cand.total_bytes;
                            if cand.total_bytes
                                > taskflow_proto::MAX_KNOWLEDGE_PACK_TOTAL_BYTES as u64
                            {
                                out.budget_ok = false;
                                out.ok = false;
                                out.errors.push(format!(
                                    "knowledge pack size ({} B) exceeds limit ({} B)",
                                    cand.total_bytes,
                                    taskflow_proto::MAX_KNOWLEDGE_PACK_TOTAL_BYTES
                                ));
                            }
                        }
                        Err(reason) => {
                            out.ok = false;
                            if reason.contains("secret redaction hit") {
                                out.redaction_hits = out.redaction_hits.max(1);
                            }
                            if reason.contains("exceeds") {
                                out.budget_ok = false;
                            }
                            out.errors.push(reason);
                        }
                    }
                } else {
                    out.binding_bytes_after = before_bytes;
                }
            }
        }
        ProposalTargetKind::WorkspaceBinding => {
            let consumer_ws = match repo.get_workspace(&proposal.target_id).await {
                Ok(ws) => ws,
                Err(TaskFlowError::NotFound(_)) => {
                    out.ok = false;
                    out.errors.push(format!(
                        "target workspace '{}' not found",
                        proposal.target_id
                    ));
                    return Ok(out);
                }
                Err(err) => return Err(err),
            };
            if proposal.kind == GovernanceKnowledgeProposalKind::GovAutoBindWorkspace {
                let pid = proposal
                    .diff_json
                    .get("profile_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                match pid {
                    Some(pid) => {
                        if repo.get_governance_profile_detail(pid).await?.is_none() {
                            out.ok = false;
                            out.errors
                                .push(format!("governance profile '{pid}' not found"));
                            return Ok(out);
                        }
                    }
                    None => {
                        out.ok = false;
                        out.errors
                            .push("GovAutoBindWorkspace missing diff_json.profile_id".to_string());
                        return Ok(out);
                    }
                }
            } else if proposal.kind == GovernanceKnowledgeProposalKind::SharedBindingAutoAttach {
                let Some(binding_val) = proposal.diff_json.get("binding").cloned() else {
                    out.ok = false;
                    out.errors
                        .push("SharedBindingAutoAttach missing diff_json.binding".to_string());
                    return Ok(out);
                };
                let new_b: WorkspaceSharedContextBindingInput =
                    match serde_json::from_value(binding_val) {
                        Ok(b) => b,
                        Err(e) => {
                            out.ok = false;
                            out.errors
                                .push(format!("invalid SharedBindingAutoAttach binding: {e}"));
                            return Ok(out);
                        }
                    };
                let alias = match taskflow_proto::validate_shared_alias(&new_b.alias) {
                    Ok(a) => a,
                    Err(e) => {
                        out.ok = false;
                        out.errors.push(e.to_string());
                        return Ok(out);
                    }
                };
                if let Err(e) =
                    taskflow_proto::validate_and_normalize_match_keywords(&new_b.match_keywords)
                {
                    out.ok = false;
                    out.errors.push(e.to_string());
                    return Ok(out);
                }
                let cur_bindings = repo
                    .list_workspace_shared_context_bindings(&proposal.target_id)
                    .await?;
                if cur_bindings
                    .iter()
                    .any(|b| b.alias.eq_ignore_ascii_case(&alias))
                {
                    out.warnings.push(format!(
                        "工作区 '{}' 已存在同名共享绑定 '{}'，应用将保持幂等无变更",
                        proposal.target_id, alias
                    ));
                } else if cur_bindings.len() + 1 > taskflow_proto::MAX_WORKSPACE_SHARED_BINDINGS {
                    out.ok = false;
                    out.errors.push(format!(
                        "shared context bindings exceed limit ({} > {})",
                        cur_bindings.len() + 1,
                        taskflow_proto::MAX_WORKSPACE_SHARED_BINDINGS
                    ));
                    return Ok(out);
                }
                match &new_b.source {
                    taskflow_proto::SharedContextBindingSource::WorkspaceExport {
                        source_workspace_id,
                        version_mode,
                        pinned_commit_sha,
                        selected_paths,
                        ..
                    } => {
                        let clean_src = source_workspace_id.trim();
                        if clean_src.is_empty() || clean_src == proposal.target_id {
                            out.ok = false;
                            out.errors.push(
                                "workspace cannot bind to an empty or self context export"
                                    .to_string(),
                            );
                            return Ok(out);
                        }
                        let src_ws = match repo.get_workspace(clean_src).await {
                            Ok(ws) => ws,
                            Err(TaskFlowError::NotFound(_)) => {
                                out.ok = false;
                                out.errors
                                    .push(format!("source workspace '{clean_src}' not found"));
                                return Ok(out);
                            }
                            Err(err) => return Err(err),
                        };
                        let Some(export_policy) = repo
                            .get_workspace_context_export_if_enabled(clean_src)
                            .await?
                        else {
                            out.ok = false;
                            out.errors.push(format!(
                                "SHARED_CONTEXT_ACCESS_DENIED: 上游工作区 '{clean_src}' 未开启上下文导出，请先在 '{clean_src}' 开启导出并授权给 '{}'",
                                proposal.target_id
                            ));
                            return Ok(out);
                        };
                        if !taskflow_proto::is_export_visible_to_workspace(
                            export_policy.enabled,
                            export_policy.visibility,
                            clean_src,
                            &src_ws.owner_group,
                            &export_policy.allowed_consumer_workspace_ids,
                            &proposal.target_id,
                            &consumer_ws.owner_group,
                        ) {
                            out.ok = false;
                            out.errors.push(format!(
                                "SHARED_CONTEXT_ACCESS_DENIED: 上游工作区 '{clean_src}' 导出可见性 ({}) 未授权给目标工作区 '{}'",
                                export_policy.visibility.as_str(),
                                proposal.target_id
                            ));
                            return Ok(out);
                        }
                        match version_mode {
                            SharedVersionMode::FollowLatest => {}
                            SharedVersionMode::PinnedCommit => {
                                let Some(raw_sha) = pinned_commit_sha.as_deref() else {
                                    out.ok = false;
                                    out.errors.push(format!(
                                        "binding '{alias}' requires pinned_commit_sha for PINNED_COMMIT"
                                    ));
                                    return Ok(out);
                                };
                                if let Err(e) = taskflow_proto::validate_pinned_commit_sha(raw_sha)
                                {
                                    out.ok = false;
                                    out.errors.push(e.to_string());
                                    return Ok(out);
                                }
                            }
                            SharedVersionMode::PinnedRevision => {
                                out.ok = false;
                                out.errors.push(format!(
                                    "binding '{alias}': WORKSPACE_EXPORT does not support PINNED_REVISION"
                                ));
                                return Ok(out);
                            }
                        }
                        for raw_p in selected_paths {
                            let p = raw_p.trim().replace('\\', "/");
                            if p.is_empty() {
                                continue;
                            }
                            if !taskflow_proto::is_exportable_workspace_path(&p) {
                                out.ok = false;
                                out.errors.push(format!(
                                    "binding '{alias}': selected path '{raw_p}' is not exportable"
                                ));
                                return Ok(out);
                            }
                        }
                    }
                    taskflow_proto::SharedContextBindingSource::KnowledgePack {
                        pack_id,
                        version_mode,
                        pinned_revision,
                    } => {
                        let clean_pack = pack_id.trim();
                        let Some(pack) = repo.get_shared_knowledge_pack(clean_pack).await? else {
                            out.ok = false;
                            out.errors
                                .push(format!("shared knowledge pack '{clean_pack}' not found"));
                            return Ok(out);
                        };
                        if !taskflow_proto::is_pack_visible_to_workspace(
                            pack.visibility,
                            &pack.owner_group,
                            &pack.allowed_workspace_ids,
                            &proposal.target_id,
                            &consumer_ws.owner_group,
                        ) {
                            out.ok = false;
                            out.errors.push(format!(
                                "SHARED_CONTEXT_ACCESS_DENIED: shared knowledge pack '{clean_pack}' is not visible to workspace '{}'",
                                proposal.target_id
                            ));
                            return Ok(out);
                        }
                        match version_mode {
                            SharedVersionMode::FollowLatest => {}
                            SharedVersionMode::PinnedRevision => {
                                let Some(rev) = *pinned_revision else {
                                    out.ok = false;
                                    out.errors.push(format!(
                                        "binding '{alias}' requires pinned_revision for PINNED_REVISION"
                                    ));
                                    return Ok(out);
                                };
                                if repo
                                    .get_shared_knowledge_pack_revision(clean_pack, rev)
                                    .await?
                                    .is_none()
                                {
                                    out.ok = false;
                                    out.errors.push(format!(
                                        "knowledge pack '{clean_pack}' revision {rev} not found"
                                    ));
                                    return Ok(out);
                                }
                            }
                            SharedVersionMode::PinnedCommit => {
                                out.ok = false;
                                out.errors.push(format!(
                                    "binding '{alias}': KNOWLEDGE_PACK does not support PINNED_COMMIT"
                                ));
                                return Ok(out);
                            }
                        }
                    }
                }
            } else if proposal.kind == GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene {
                let action = proposal
                    .diff_json
                    .get("action")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let profile_id = proposal
                    .diff_json
                    .get("profile_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let rule_id = proposal
                    .diff_json
                    .get("rule_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let (Some(action), Some(profile_id)) = (action, profile_id) else {
                    out.ok = false;
                    out.errors.push(
                        "GovWorkspaceGuardHygiene missing diff_json.{action,profile_id}"
                            .to_string(),
                    );
                    return Ok(out);
                };
                if action != "UNBIND_MISMATCHED_PROFILE" && rule_id.is_none() {
                    out.ok = false;
                    out.errors.push(
                        "GovWorkspaceGuardHygiene missing diff_json.{action,profile_id,rule_id}"
                            .to_string(),
                    );
                    return Ok(out);
                }
                let rule_id = rule_id.unwrap_or("");
                let cur_gov = repo.get_workspace_governance(&proposal.target_id).await?;
                if action == "UNBIND_MISMATCHED_PROFILE" {
                    let rep_pid_opt = proposal
                        .diff_json
                        .get("replace_with_profile_id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    if let Some(rep_pid) = rep_pid_opt {
                        match repo.get_governance_profile_detail(rep_pid).await? {
                            None => {
                                out.ok = false;
                                out.errors.push(format!(
                                    "replacement governance profile '{rep_pid}' not found"
                                ));
                                return Ok(out);
                            }
                            Some(d) if !d.profile.enabled => {
                                out.ok = false;
                                out.errors.push(format!(
                                    "replacement governance profile '{rep_pid}' is disabled"
                                ));
                                return Ok(out);
                            }
                            Some(_) => {}
                        }
                    }
                    let has_old = cur_gov.bindings.iter().any(|b| b.profile_id == profile_id);
                    let already_has_rep = rep_pid_opt.is_none_or(|rp| {
                        cur_gov
                            .bindings
                            .iter()
                            .any(|b| b.enabled && b.profile_id == rp)
                    });
                    if !has_old && already_has_rep {
                        out.warnings.push(format!(
                            "工作区 '{}' 当前未绑定规程 '{profile_id}'，应用将保持幂等无变更",
                            proposal.target_id
                        ));
                    }
                    return Ok(out);
                }
                let Some(binding) = cur_gov.bindings.iter().find(|b| b.profile_id == profile_id)
                else {
                    out.ok = false;
                    out.errors.push(format!(
                        "workspace '{}' is not bound to governance profile '{profile_id}'",
                        proposal.target_id
                    ));
                    return Ok(out);
                };
                match action {
                    "REMOVE_DUPLICATE_EXTRA_GUARD_RULE" => {
                        if !binding
                            .extra_guard_rules
                            .iter()
                            .any(|r| r.rule_id == rule_id)
                        {
                            out.warnings.push(format!(
                                "工作区 '{}' 规程 '{profile_id}' 已不存在扩展门禁规则 '{rule_id}'，应用将保持幂等无变更",
                                proposal.target_id
                            ));
                        }
                    }
                    "PATCH_EMPTY_GUARD_FILE_GLOBS" => {
                        let globs_valid = proposal
                            .diff_json
                            .get("file_globs")
                            .and_then(serde_json::Value::as_array)
                            .is_some_and(|arr| {
                                !arr.is_empty()
                                    && arr
                                        .iter()
                                        .all(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
                            });
                        if !globs_valid {
                            out.ok = false;
                            out.errors.push(
                                "PATCH_EMPTY_GUARD_FILE_GLOBS requires non-empty diff_json.file_globs"
                                    .to_string(),
                            );
                            return Ok(out);
                        }
                        match binding
                            .extra_guard_rules
                            .iter()
                            .find(|r| r.rule_id == rule_id)
                        {
                            None => out.warnings.push(format!(
                                "工作区 '{}' 规程 '{profile_id}' 已不存在扩展门禁规则 '{rule_id}'，应用将保持幂等无变更",
                                proposal.target_id
                            )),
                            Some(rule) if !rule.file_globs.is_empty() => out.warnings.push(format!(
                                "工作区 '{}' 扩展门禁规则 '{rule_id}' 已配置 file_globs，应用将保持幂等无变更",
                                proposal.target_id
                            )),
                            Some(_) => {}
                        }
                    }
                    other => {
                        out.ok = false;
                        out.errors.push(format!(
                            "unsupported GovWorkspaceGuardHygiene action '{other}'"
                        ));
                        return Ok(out);
                    }
                }
            } else if matches!(
                proposal.kind,
                GovernanceKnowledgeProposalKind::SharedBindingColdCleanup
                    | GovernanceKnowledgeProposalKind::SharedBindingUnpinUpgrade
            ) {
                let alias = proposal
                    .diff_json
                    .get("alias")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let Some(alias) = alias else {
                    out.ok = false;
                    out.errors.push(format!(
                        "{} missing diff_json.alias",
                        proposal.kind.as_str()
                    ));
                    return Ok(out);
                };
                let cur_bindings = repo
                    .list_workspace_shared_context_bindings(&proposal.target_id)
                    .await?;
                if !cur_bindings
                    .iter()
                    .any(|b| b.alias.eq_ignore_ascii_case(alias))
                {
                    out.warnings.push(format!(
                        "工作区 '{}' 当前已不存在共享绑定 '{}'，应用将保持幂等无变更",
                        proposal.target_id, alias
                    ));
                }
            }
            if !out
                .affected_workspace_ids
                .iter()
                .any(|w| w == &proposal.target_id)
            {
                out.affected_workspace_ids.push(proposal.target_id.clone());
            }
            out.binding_bytes_before = proposal
                .budget_impact_json
                .get("binding_bytes_before")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            out.binding_bytes_after = proposal
                .budget_impact_json
                .get("binding_bytes_after")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(out.binding_bytes_before);
        }
    }
    Ok(out)
}

async fn apply_profile_proposal_db(
    repo: &TaskFlowRepo,
    proposal: &GovernanceKnowledgeProposal,
    replace_idx: Option<usize>,
) -> TaskFlowResult<(Option<i64>, serde_json::Value, PendingProposalFanout)> {
    let detail = repo
        .get_governance_profile_detail(&proposal.target_id)
        .await?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "governance profile '{}' not found",
                proposal.target_id
            ))
        })?;
    let p: GovernanceProfile = detail.profile;
    let snapshot = serde_json::json!({
        "kind": "GOVERNANCE_PROFILE",
        "profile_id": p.profile_id,
        "name": p.name,
        "category": p.category,
        "owner_group": p.owner_group,
        "tags": p.tags,
        "description": p.description,
        "enabled": p.enabled,
        "spec": p.spec,
        "auto_attach_rules": p.auto_attach_rules,
    });
    let mut next_spec = p.spec.clone();
    match proposal.kind {
        GovernanceKnowledgeProposalKind::GovRuleMergeOrAdd => {
            apply_rule_merge_to_spec(&mut next_spec, &proposal.diff_json, replace_idx)
                .map_err(|(_, msg)| TaskFlowError::InvalidRequest(msg))?;
        }
        GovernanceKnowledgeProposalKind::GovRuleRetireSubsumed => {
            apply_rule_retire_to_spec(&mut next_spec, &proposal.diff_json);
        }
        GovernanceKnowledgeProposalKind::GovRuleMarkerFix => {
            apply_marker_fix_to_spec(&mut next_spec, &proposal.diff_json);
        }
        _ => {}
    }
    let (updated, follow_ws_ids, _) = repo
        .update_governance_profile(
            &p.profile_id,
            UpdateGovernanceProfileRequest {
                name: p.name,
                category: p.category,
                owner_group: p.owner_group,
                tags: p.tags,
                description: p.description,
                enabled: p.enabled,
                spec: next_spec,
                change_note: format!("applied proposal {}", proposal.proposal_id),
                auto_sync: true,
                auto_attach_rules: p.auto_attach_rules,
                clear_auto_attach_rules: false,
            },
        )
        .await?;
    Ok((
        Some(updated.revision),
        snapshot,
        PendingProposalFanout {
            gov_ws_ids: follow_ws_ids,
            shared_ws_ids: Vec::new(),
        },
    ))
}

async fn apply_pack_proposal_db(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    proposal: &GovernanceKnowledgeProposal,
) -> TaskFlowResult<(Option<i64>, serde_json::Value, PendingProposalFanout)> {
    if proposal.kind == GovernanceKnowledgeProposalKind::SharedPackPromoteFromExport {
        let req_val = proposal
            .diff_json
            .get("create_request")
            .cloned()
            .ok_or_else(|| {
                TaskFlowError::InvalidRequest(
                    "SHARED_PACK_PROMOTE_FROM_EXPORT missing diff_json.create_request".into(),
                )
            })?;
        let mut req: CreateSharedKnowledgePackRequest = serde_json::from_value(req_val)
            .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid create_request: {e}")))?;
        if let Some(ref mut meta) = req.origin_metadata
            && meta.origin_content_digest.trim().is_empty()
            && !meta.origin_rel_paths.is_empty()
            && let Some(gh) = git_handle
        {
            let git_svc = gh
                .acquire()
                .map_err(|e| TaskFlowError::Internal(format!("builtin-git acquire: {e}")))?;
            let ws = repo.get_workspace(&meta.origin_workspace_id).await?;
            if let Some(ref head_sha) = ws.head_commit_sha
                && let Some(digest) =
                    crate::self_inspection::compute_origin_paths_digest_from_builtin_git(
                        &git_svc,
                        &meta.origin_workspace_id,
                        head_sha,
                        &meta.origin_rel_paths,
                    )
                    .await?
            {
                meta.origin_content_digest = digest;
            }
            if meta.synced_at.trim().is_empty() {
                meta.synced_at =
                    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            }
        }
        let pack = repo.create_shared_knowledge_pack(req).await?;
        let snapshot = serde_json::json!({
            "kind": "CREATED_KNOWLEDGE_PACK",
            "pack_id": pack.pack_id,
        });
        return Ok((
            Some(pack.revision),
            snapshot,
            PendingProposalFanout::default(),
        ));
    }

    let pack: SharedKnowledgePack = repo
        .get_shared_knowledge_pack(&proposal.target_id)
        .await?
        .ok_or_else(|| {
            TaskFlowError::NotFound(format!("knowledge pack '{}' not found", proposal.target_id))
        })?;
    let snapshot = serde_json::json!({
        "kind": "KNOWLEDGE_PACK",
        "pack_id": pack.pack_id,
        "entries": pack.entries.iter().map(|e| serde_json::json!({
            "path": e.path,
            "title": e.title,
            "content_markdown": e.content_markdown,
        })).collect::<Vec<_>>(),
        "origin_metadata": pack.origin_metadata,
        "auto_attach_rules": pack.auto_attach_rules,
    });
    let explicit_entries: Option<Vec<SharedKnowledgeEntryInput>> = proposal
        .diff_json
        .get("entries")
        .filter(|v| !v.is_null())
        .map(|v| {
            serde_json::from_value(v.clone()).map_err(|e| {
                TaskFlowError::InvalidRequest(format!("invalid proposal entries payload: {e}"))
            })
        })
        .transpose()?;
    let mut next_entries = explicit_entries;
    let mut next_origin = pack.origin_metadata.clone();
    if next_entries.is_none()
        && proposal.kind == GovernanceKnowledgeProposalKind::SharedPackAutoRefreshBlocked
        && next_origin.is_some()
    {
        let gh = git_handle.ok_or_else(|| {
            TaskFlowError::Internal(
                "builtin-git service unavailable to refresh upstream origin pack".into(),
            )
        })?;
        let git_lease = gh
            .acquire()
            .map_err(|e| TaskFlowError::Internal(format!("builtin-git acquire: {e}")))?;
        let cand = crate::shared_context_sync::load_and_validate_origin_pack_refresh(
            repo, &git_lease, &pack,
        )
        .await
        .map_err(TaskFlowError::InvalidRequest)?;
        next_entries = Some(cand.entries);
        if let Some(ref mut meta) = next_origin {
            meta.origin_content_digest = cand.new_digest;
            meta.synced_at = cand.synced_at;
        }
    }
    if let Some(ref mut meta) = next_origin {
        meta.auto_sync_paused = false;
        meta.last_auto_sync_error = None;
    }
    let (updated, affected_ws_ids) = repo
        .update_shared_knowledge_pack(
            &pack.pack_id,
            UpdateSharedKnowledgePackRequest {
                entries: next_entries,
                origin_metadata: next_origin,
                ..Default::default()
            },
        )
        .await?;
    Ok((
        Some(updated.revision),
        snapshot,
        PendingProposalFanout {
            gov_ws_ids: Vec::new(),
            shared_ws_ids: affected_ws_ids,
        },
    ))
}

async fn apply_workspace_binding_proposal_db(
    repo: &TaskFlowRepo,
    proposal: &GovernanceKnowledgeProposal,
    is_auto_applied: bool,
) -> TaskFlowResult<(Option<i64>, serde_json::Value, PendingProposalFanout)> {
    let ws_id = proposal.target_id.trim();
    match proposal.kind {
        GovernanceKnowledgeProposalKind::GovAutoBindWorkspace => {
            let cur_gov = repo.get_workspace_governance(ws_id).await?;
            let snapshot = serde_json::json!({
                "kind": "WORKSPACE_GOV_BINDINGS",
                "workspace_id": ws_id,
                "bindings": to_gov_binding_inputs(cur_gov.bindings.clone()),
            });
            let mut inputs = to_gov_binding_inputs(cur_gov.bindings);
            let mut gov_ws_ids = Vec::new();
            if let Some(pid) = proposal
                .diff_json
                .get("profile_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && !inputs.iter().any(|b| b.profile_id == pid)
            {
                let next_order = inputs.iter().map(|b| b.sort_order).max().unwrap_or(-1) + 1;
                let diff_enforcement_is_advisory = proposal
                    .diff_json
                    .get("enforcement")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|e| e.trim().eq_ignore_ascii_case("ADVISORY"));
                let force_advisory = is_auto_applied || diff_enforcement_is_advisory;
                let repo_sel = proposal
                    .diff_json
                    .get("repo_selector")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let detail = repo
                    .get_governance_profile_detail(pid)
                    .await?
                    .ok_or_else(|| {
                        TaskFlowError::NotFound(format!("governance profile '{pid}' not found"))
                    })?;
                let mut guard_overrides = Vec::new();
                if force_advisory || repo_sel.is_some() {
                    for gr in &detail.profile.spec.guard_rules {
                        let rs = if gr.cwd_scope == taskflow_proto::GuardCwdScope::DataRepo {
                            repo_sel.clone()
                        } else {
                            None
                        };
                        let enf = force_advisory.then_some(GuardEnforcementMode::Advisory);
                        if rs.is_some() || enf.is_some() {
                            guard_overrides.push(taskflow_proto::WorkspaceGuardRuleOverride {
                                rule_id: gr.rule_id.clone(),
                                repo_selector: rs,
                                enforcement: enf,
                                ..Default::default()
                            });
                        }
                    }
                }
                inputs.push(WorkspaceGovernanceBindingInput {
                    profile_id: pid.to_string(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides,
                    extra_guard_rules: vec![],
                    sort_order: next_order,
                });
                repo.put_workspace_governance_bindings(ws_id, &inputs)
                    .await?;
                gov_ws_ids.push(ws_id.to_string());
            }
            Ok((
                None,
                snapshot,
                PendingProposalFanout {
                    gov_ws_ids,
                    shared_ws_ids: Vec::new(),
                },
            ))
        }
        GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene => {
            let cur_gov = repo.get_workspace_governance(ws_id).await?;
            let snapshot = serde_json::json!({
                "kind": "WORKSPACE_GOV_BINDINGS",
                "workspace_id": ws_id,
                "bindings": to_gov_binding_inputs(cur_gov.bindings.clone()),
            });
            let mut inputs = to_gov_binding_inputs(cur_gov.bindings);
            let action = proposal
                .diff_json
                .get("action")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let profile_id = proposal
                .diff_json
                .get("profile_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let rule_id = proposal
                .diff_json
                .get("rule_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let mut changed = false;
            if action == "UNBIND_MISMATCHED_PROFILE" {
                let before = inputs.len();
                inputs.retain(|b| b.profile_id != profile_id);
                if inputs.len() != before {
                    changed = true;
                }
                if let Some(rep_pid) = proposal
                    .diff_json
                    .get("replace_with_profile_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    && !inputs.iter().any(|b| b.enabled && b.profile_id == rep_pid)
                {
                    let Some(rep_detail) = repo.get_governance_profile_detail(rep_pid).await?
                    else {
                        return Err(TaskFlowError::Conflict(format!(
                            "replacement governance profile '{rep_pid}' is missing or disabled"
                        )));
                    };
                    if !rep_detail.profile.enabled {
                        return Err(TaskFlowError::Conflict(format!(
                            "replacement governance profile '{rep_pid}' is missing or disabled"
                        )));
                    }
                    if let Some(existing) = inputs.iter_mut().find(|b| b.profile_id == rep_pid) {
                        existing.enabled = true;
                        changed = true;
                    } else {
                        let next_order = inputs
                            .iter()
                            .map(|b| b.sort_order)
                            .max()
                            .unwrap_or(-1)
                            .saturating_add(1);
                        inputs.push(WorkspaceGovernanceBindingInput {
                            profile_id: rep_pid.to_string(),
                            version_mode: GovernanceVersionMode::FollowLatest,
                            pinned_revision: None,
                            enabled: true,
                            disabled_guard_rule_ids: Vec::new(),
                            extra_charter_rules: Vec::new(),
                            guard_overrides: Vec::new(),
                            extra_guard_rules: Vec::new(),
                            sort_order: next_order,
                        });
                        changed = true;
                    }
                }
            } else if let Some(binding) = inputs.iter_mut().find(|b| b.profile_id == profile_id) {
                match action {
                    "REMOVE_DUPLICATE_EXTRA_GUARD_RULE" => {
                        let before = binding.extra_guard_rules.len();
                        binding.extra_guard_rules.retain(|r| r.rule_id != rule_id);
                        changed = binding.extra_guard_rules.len() != before;
                    }
                    "PATCH_EMPTY_GUARD_FILE_GLOBS" => {
                        let globs: Vec<String> = proposal
                            .diff_json
                            .get("file_globs")
                            .and_then(serde_json::Value::as_array)
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|v| v.as_str().map(str::trim))
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string)
                                    .collect()
                            })
                            .unwrap_or_default();
                        if !globs.is_empty()
                            && let Some(rule) = binding
                                .extra_guard_rules
                                .iter_mut()
                                .find(|r| r.rule_id == rule_id && r.file_globs.is_empty())
                        {
                            rule.file_globs = globs;
                            changed = true;
                        }
                    }
                    _ => {}
                }
            }
            let mut gov_ws_ids = Vec::new();
            if changed {
                repo.put_workspace_governance_bindings(ws_id, &inputs)
                    .await?;
                gov_ws_ids.push(ws_id.to_string());
            }
            Ok((
                None,
                snapshot,
                PendingProposalFanout {
                    gov_ws_ids,
                    shared_ws_ids: Vec::new(),
                },
            ))
        }
        GovernanceKnowledgeProposalKind::SharedBindingColdCleanup => {
            let cur = repo.list_workspace_shared_context_bindings(ws_id).await?;
            let snapshot = serde_json::json!({
                "kind": "WORKSPACE_SHARED_BINDINGS",
                "workspace_id": ws_id,
                "bindings": to_binding_inputs(cur.clone()),
            });
            let alias = proposal
                .diff_json
                .get("alias")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let next: Vec<WorkspaceSharedContextBindingInput> = to_binding_inputs(cur)
                .into_iter()
                .filter(|b| !b.alias.eq_ignore_ascii_case(alias))
                .collect();
            repo.replace_workspace_shared_context_bindings(ws_id, &next)
                .await?;
            Ok((
                None,
                snapshot,
                PendingProposalFanout {
                    gov_ws_ids: Vec::new(),
                    shared_ws_ids: vec![ws_id.to_string()],
                },
            ))
        }
        GovernanceKnowledgeProposalKind::SharedBindingUnpinUpgrade => {
            let cur = repo.list_workspace_shared_context_bindings(ws_id).await?;
            let snapshot = serde_json::json!({
                "kind": "WORKSPACE_SHARED_BINDINGS",
                "workspace_id": ws_id,
                "bindings": to_binding_inputs(cur.clone()),
            });
            let alias = proposal
                .diff_json
                .get("alias")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let mut next = to_binding_inputs(cur);
            for b in &mut next {
                if b.alias.eq_ignore_ascii_case(alias) {
                    match &mut b.source {
                        taskflow_proto::SharedContextBindingSource::KnowledgePack {
                            version_mode,
                            pinned_revision,
                            ..
                        } => {
                            *version_mode = SharedVersionMode::FollowLatest;
                            *pinned_revision = None;
                        }
                        taskflow_proto::SharedContextBindingSource::WorkspaceExport {
                            version_mode,
                            pinned_commit_sha,
                            ..
                        } => {
                            *version_mode = SharedVersionMode::FollowLatest;
                            *pinned_commit_sha = None;
                        }
                    }
                }
            }
            repo.replace_workspace_shared_context_bindings(ws_id, &next)
                .await?;
            Ok((
                None,
                snapshot,
                PendingProposalFanout {
                    gov_ws_ids: Vec::new(),
                    shared_ws_ids: vec![ws_id.to_string()],
                },
            ))
        }
        GovernanceKnowledgeProposalKind::SharedBindingAutoAttach => {
            let cur = repo.list_workspace_shared_context_bindings(ws_id).await?;
            let snapshot = serde_json::json!({
                "kind": "WORKSPACE_SHARED_BINDINGS",
                "workspace_id": ws_id,
                "bindings": to_binding_inputs(cur.clone()),
            });
            let mut next = to_binding_inputs(cur);
            let mut shared_ws_ids = Vec::new();
            if let Some(binding_val) = proposal.diff_json.get("binding").cloned() {
                let new_b: WorkspaceSharedContextBindingInput = serde_json::from_value(binding_val)
                    .map_err(|e| {
                        TaskFlowError::InvalidRequest(format!("invalid binding payload: {e}"))
                    })?;
                if !next
                    .iter()
                    .any(|b| b.alias.eq_ignore_ascii_case(&new_b.alias))
                {
                    next.push(new_b);
                    repo.replace_workspace_shared_context_bindings(ws_id, &next)
                        .await?;
                    shared_ws_ids.push(ws_id.to_string());
                }
            }
            Ok((
                None,
                snapshot,
                PendingProposalFanout {
                    gov_ws_ids: Vec::new(),
                    shared_ws_ids,
                },
            ))
        }
        _ => {
            let cur = repo.list_workspace_shared_context_bindings(ws_id).await?;
            Ok((
                None,
                serde_json::json!({
                    "kind": "WORKSPACE_SHARED_BINDINGS",
                    "workspace_id": ws_id,
                    "bindings": to_binding_inputs(cur),
                }),
                PendingProposalFanout::default(),
            ))
        }
    }
}

async fn restore_proposal_snapshot_db(
    repo: &TaskFlowRepo,
    proposal: &GovernanceKnowledgeProposal,
    snapshot: &serde_json::Value,
) -> TaskFlowResult<PendingProposalFanout> {
    let snap_kind = snapshot
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    match snap_kind {
        "GOVERNANCE_PROFILE" => {
            let pid = snapshot
                .get("profile_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(&proposal.target_id);
            let spec_val = snapshot.get("spec").cloned().ok_or_else(|| {
                TaskFlowError::Internal("corrupt rollback snapshot: missing spec".into())
            })?;
            let spec: GovernanceProfileSpec = serde_json::from_value(spec_val)
                .map_err(|e| TaskFlowError::Internal(format!("corrupt rollback spec: {e}")))?;
            let cat_val = snapshot.get("category").cloned().ok_or_else(|| {
                TaskFlowError::Internal("corrupt rollback snapshot: missing category".into())
            })?;
            let category = serde_json::from_value(cat_val)
                .map_err(|e| TaskFlowError::Internal(format!("corrupt rollback category: {e}")))?;
            let name = snapshot
                .get("name")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(pid)
                .to_string();
            let owner_group = snapshot
                .get("owner_group")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("default")
                .to_string();
            let tags = snapshot
                .get("tags")
                .filter(|v| !v.is_null())
                .map(|v| {
                    serde_json::from_value(v.clone())
                        .map_err(|e| TaskFlowError::Internal(format!("corrupt rollback tags: {e}")))
                })
                .transpose()?
                .unwrap_or_default();
            let description = snapshot
                .get("description")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .to_string();
            let enabled = snapshot
                .get("enabled")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(true);
            let auto_attach_rules = snapshot
                .get("auto_attach_rules")
                .filter(|v| !v.is_null())
                .map(|v| {
                    serde_json::from_value(v.clone()).map_err(|e| {
                        TaskFlowError::Internal(format!("corrupt rollback auto_attach_rules: {e}"))
                    })
                })
                .transpose()?;
            let (_, follow_ws_ids, _) = repo
                .update_governance_profile(
                    pid,
                    UpdateGovernanceProfileRequest {
                        name,
                        category,
                        owner_group,
                        tags,
                        description,
                        enabled,
                        spec,
                        change_note: format!("rollback proposal {}", proposal.proposal_id),
                        auto_sync: true,
                        clear_auto_attach_rules: auto_attach_rules.is_none(),
                        auto_attach_rules,
                    },
                )
                .await?;
            Ok(PendingProposalFanout {
                gov_ws_ids: follow_ws_ids,
                shared_ws_ids: Vec::new(),
            })
        }
        "KNOWLEDGE_PACK" => {
            let pack_id = snapshot
                .get("pack_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(&proposal.target_id);
            let entries: Option<Vec<SharedKnowledgeEntryInput>> = snapshot
                .get("entries")
                .filter(|v| !v.is_null())
                .map(|v| {
                    serde_json::from_value(v.clone()).map_err(|e| {
                        TaskFlowError::Internal(format!("corrupt rollback pack entries: {e}"))
                    })
                })
                .transpose()?;
            let origin_metadata = snapshot
                .get("origin_metadata")
                .filter(|v| !v.is_null())
                .map(|v| {
                    serde_json::from_value(v.clone()).map_err(|e| {
                        TaskFlowError::Internal(format!(
                            "corrupt rollback pack origin_metadata: {e}"
                        ))
                    })
                })
                .transpose()?;
            let auto_attach_rules = snapshot
                .get("auto_attach_rules")
                .filter(|v| !v.is_null())
                .map(|v| {
                    serde_json::from_value(v.clone()).map_err(|e| {
                        TaskFlowError::Internal(format!(
                            "corrupt rollback pack auto_attach_rules: {e}"
                        ))
                    })
                })
                .transpose()?;
            let (_, affected_ws_ids) = repo
                .update_shared_knowledge_pack(
                    pack_id,
                    UpdateSharedKnowledgePackRequest {
                        entries,
                        origin_metadata,
                        auto_attach_rules: auto_attach_rules.clone(),
                        clear_auto_attach_rules: auto_attach_rules.is_none(),
                        ..Default::default()
                    },
                )
                .await?;
            Ok(PendingProposalFanout {
                gov_ws_ids: Vec::new(),
                shared_ws_ids: affected_ws_ids,
            })
        }
        "CREATED_KNOWLEDGE_PACK" => {
            let pack_id = snapshot
                .get("pack_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    TaskFlowError::Internal(
                        "corrupt rollback snapshot: missing pack_id for CREATED_KNOWLEDGE_PACK"
                            .into(),
                    )
                })?;
            match repo.delete_shared_knowledge_pack(pack_id).await {
                Ok(()) | Err(TaskFlowError::NotFound(_)) => Ok(PendingProposalFanout::default()),
                Err(err) => Err(err),
            }
        }
        "WORKSPACE_SHARED_BINDINGS" => {
            let ws_id = snapshot
                .get("workspace_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(&proposal.target_id);
            let bindings_val = snapshot.get("bindings").ok_or_else(|| {
                TaskFlowError::Internal(
                    "corrupt rollback snapshot: missing bindings for WORKSPACE_SHARED_BINDINGS"
                        .into(),
                )
            })?;
            let bindings: Vec<WorkspaceSharedContextBindingInput> =
                serde_json::from_value(bindings_val.clone()).map_err(|e| {
                    TaskFlowError::Internal(format!(
                        "corrupt rollback WORKSPACE_SHARED_BINDINGS: {e}"
                    ))
                })?;
            repo.replace_workspace_shared_context_bindings(ws_id, &bindings)
                .await?;
            Ok(PendingProposalFanout {
                gov_ws_ids: Vec::new(),
                shared_ws_ids: vec![ws_id.to_string()],
            })
        }
        "WORKSPACE_GOV_BINDINGS" => {
            let ws_id = snapshot
                .get("workspace_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(&proposal.target_id);
            let bindings_val = snapshot.get("bindings").ok_or_else(|| {
                TaskFlowError::Internal(
                    "corrupt rollback snapshot: missing bindings for WORKSPACE_GOV_BINDINGS".into(),
                )
            })?;
            let bindings: Vec<WorkspaceGovernanceBindingInput> =
                serde_json::from_value(bindings_val.clone()).map_err(|e| {
                    TaskFlowError::Internal(format!("corrupt rollback WORKSPACE_GOV_BINDINGS: {e}"))
                })?;
            repo.put_workspace_governance_bindings(ws_id, &bindings)
                .await?;
            Ok(PendingProposalFanout {
                gov_ws_ids: vec![ws_id.to_string()],
                shared_ws_ids: Vec::new(),
            })
        }
        other => Err(TaskFlowError::Internal(format!(
            "unsupported rollback snapshot kind '{other}'"
        ))),
    }
}

/// Resolves the effective autonomy level for a proposal input while strictly enforcing
/// mandatory-L2 safety clamps (never downgrades high-impact kinds below L2).
pub fn resolve_effective_proposal_autonomy(
    settings: &AutomationPolicySettings,
    inp: &UpsertPendingProposalInput,
) -> taskflow_proto::AutonomyLevel {
    use taskflow_proto::AutonomyLevel;
    let mandatory_l2 = match inp.kind {
        GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene
        | GovernanceKnowledgeProposalKind::SharedPackAutoRefreshBlocked
        | GovernanceKnowledgeProposalKind::SharedPackPromoteFromExport
        | GovernanceKnowledgeProposalKind::SharedBindingUnpinUpgrade
        | GovernanceKnowledgeProposalKind::SharedBindingColdCleanup => true,
        GovernanceKnowledgeProposalKind::GovRuleMergeOrAdd => {
            let sec = inp
                .diff_json
                .get("section")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("charter_rules")
                .trim();
            matches!(sec, "p0_invariants" | "guard_rules")
        }
        _ => false,
    };
    if mandatory_l2 {
        return AutonomyLevel::L2HumanApprovalRequired;
    }
    let resolved = settings
        .kind_autonomy_overrides
        .get(inp.kind.as_str())
        .copied()
        .or(match inp.kind {
            GovernanceKnowledgeProposalKind::GovAutoBindWorkspace
            | GovernanceKnowledgeProposalKind::SharedBindingAutoAttach => {
                Some(settings.auto_bind_autonomy_level)
            }
            _ => None,
        })
        .unwrap_or(inp.autonomy_level);
    match resolved {
        // Proposal-mutating kinds always go through Dry-Run + rollback snapshot (L1), never silent L0.
        AutonomyLevel::L0AutoSilent => AutonomyLevel::L1AutoVerifiedRollbackable,
        other => other,
    }
}

/// Upserts a proposal with effective autonomy resolved from `automation_policy_settings`.
/// If the effective autonomy is `L1_AUTO_VERIFIED_ROLLBACKABLE` and `transport` is available,
/// executes Dry-Run + apply with `ProposalStatus::AutoApplied`; on failure, leaves `PENDING` safely.
pub async fn upsert_and_maybe_auto_apply_proposal(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: Option<&AgentTransport>,
    mut inp: UpsertPendingProposalInput,
) -> TaskFlowResult<Option<GovernanceKnowledgeProposal>> {
    let settings = repo.get_automation_policy_settings().await?;
    let eff = resolve_effective_proposal_autonomy(&settings, &inp);
    inp.autonomy_level = eff;
    let Some((prop, _)) = repo
        .upsert_pending_governance_knowledge_proposal(&inp)
        .await?
    else {
        return Ok(None);
    };
    if eff == taskflow_proto::AutonomyLevel::L1AutoVerifiedRollbackable
        && prop.status == ProposalStatus::Pending
        && let Some(tr) = transport
    {
        match apply_proposal_with_status(
            repo,
            git_handle,
            tr,
            &prop.proposal_id,
            None,
            ProposalStatus::AutoApplied,
        )
        .await
        {
            Ok(applied) => return Ok(Some(applied)),
            Err(err) => {
                tracing::warn!(
                    proposal_id = %prop.proposal_id,
                    kind = %prop.kind.as_str(),
                    error = %err,
                    "L1 auto-apply failed Dry-Run/apply; leaving proposal PENDING for human review"
                );
            }
        }
    }
    Ok(Some(prop))
}

/// Applies a PENDING proposal under the serialization mutex (DB mutations only),
/// then broadcasts remote Agent updates AFTER releasing the mutex.
pub async fn apply_proposal(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    proposal_id: &str,
    req: Option<&ApplyProposalRequest>,
) -> TaskFlowResult<GovernanceKnowledgeProposal> {
    apply_proposal_with_status(
        repo,
        git_handle,
        transport,
        proposal_id,
        req,
        ProposalStatus::ApprovedApplied,
    )
    .await
}

/// Applies a PENDING proposal recording `target_status` (`APPROVED_APPLIED` or `AUTO_APPLIED`).
pub async fn apply_proposal_with_status(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    proposal_id: &str,
    req: Option<&ApplyProposalRequest>,
    target_status: ProposalStatus,
) -> TaskFlowResult<GovernanceKnowledgeProposal> {
    let guard = proposal_op_mutex().lock().await;
    let proposal = repo
        .get_governance_knowledge_proposal(proposal_id)
        .await?
        .ok_or_else(|| TaskFlowError::NotFound(format!("proposal '{proposal_id}' not found")))?;
    if proposal.status != ProposalStatus::Pending {
        return Err(TaskFlowError::Conflict(format!(
            "proposal '{proposal_id}' is already {}",
            proposal.status.as_str()
        )));
    }
    let dry = dry_run_proposal(repo, git_handle, &proposal, req).await?;
    if dry.conflict {
        return Err(TaskFlowError::Conflict(dry.errors.join("; ")));
    }
    if !dry.ok {
        return Err(TaskFlowError::InvalidRequest(dry.errors.join("; ")));
    }
    let replace_idx = extract_replace_target_index(&proposal, req);
    let (applied_rev, snapshot, fanout) = match proposal.target_kind {
        ProposalTargetKind::GovernanceProfile => {
            apply_profile_proposal_db(repo, &proposal, replace_idx).await?
        }
        ProposalTargetKind::KnowledgePack => {
            apply_pack_proposal_db(repo, git_handle, &proposal).await?
        }
        ProposalTargetKind::WorkspaceBinding => {
            apply_workspace_binding_proposal_db(
                repo,
                &proposal,
                target_status == ProposalStatus::AutoApplied,
            )
            .await?
        }
    };
    let updated = match repo
        .claim_and_mark_proposal_applied(proposal_id, target_status, applied_rev, Some(&snapshot))
        .await
    {
        Ok(Some(p)) => p,
        Ok(None) => {
            if let Err(rb_err) = restore_proposal_snapshot_db(repo, &proposal, &snapshot).await {
                tracing::error!(
                    proposal_id = %proposal_id,
                    error = %rb_err,
                    "failed compensating proposal snapshot after concurrent status mismatch"
                );
            }
            return Err(TaskFlowError::Conflict(format!(
                "proposal '{proposal_id}' state changed concurrently"
            )));
        }
        Err(err) => {
            if let Err(rb_err) = restore_proposal_snapshot_db(repo, &proposal, &snapshot).await {
                tracing::error!(
                    proposal_id = %proposal_id,
                    error = %rb_err,
                    "failed compensating proposal snapshot after DB error"
                );
            }
            return Err(err);
        }
    };
    drop(guard);
    execute_proposal_fanout(repo, git_handle, transport, fanout).await;
    Ok(updated)
}

/// Rolls back an AUTO_APPLIED or APPROVED_APPLIED proposal using its captured snapshot
/// (DB mutations only inside the mutex; remote broadcasts run outside the mutex).
pub async fn rollback_proposal(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    proposal_id: &str,
) -> TaskFlowResult<GovernanceKnowledgeProposal> {
    let guard = proposal_op_mutex().lock().await;
    let proposal = repo
        .get_governance_knowledge_proposal(proposal_id)
        .await?
        .ok_or_else(|| TaskFlowError::NotFound(format!("proposal '{proposal_id}' not found")))?;
    if !matches!(
        proposal.status,
        ProposalStatus::AutoApplied | ProposalStatus::ApprovedApplied
    ) {
        return Err(TaskFlowError::Conflict(format!(
            "proposal '{proposal_id}' status {} cannot be rolled back",
            proposal.status.as_str()
        )));
    }
    let snapshot = proposal.rollback_snapshot_json.clone().ok_or_else(|| {
        TaskFlowError::Conflict(format!("proposal '{proposal_id}' has no rollback snapshot"))
    })?;
    let fanout = restore_proposal_snapshot_db(repo, &proposal, &snapshot).await?;
    let updated = repo
        .mark_proposal_rolled_back(proposal_id)
        .await?
        .ok_or_else(|| {
            TaskFlowError::Conflict(format!(
                "proposal '{proposal_id}' could not be marked ROLLED_BACK"
            ))
        })?;
    drop(guard);
    execute_proposal_fanout(repo, git_handle, transport, fanout).await;
    Ok(updated)
}

/// Emits a deduped mandatory-L2 proposal when `$DATA` export snapshots hit secret redaction.
pub async fn emit_data_export_redaction_blocked_proposal(
    repo: &TaskFlowRepo,
    upstream_ws_id: &str,
    blocked_files: &[(String, String, usize)],
) {
    let summary_list: Vec<String> = blocked_files
        .iter()
        .map(|(rid, path, hits)| format!("{rid}/{path} ({hits} hits)"))
        .collect();
    let inp = UpsertPendingProposalInput {
        fingerprint: format!("data_export_redaction_blocked:{upstream_ws_id}"),
        kind: GovernanceKnowledgeProposalKind::SharedPackAutoRefreshBlocked,
        autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
        target_kind: ProposalTargetKind::WorkspaceBinding,
        target_id: upstream_ws_id.to_string(),
        title: format!("$DATA 契约导出命中敏感信息已阻断（{upstream_ws_id}）"),
        summary: format!(
            "工作区 {upstream_ws_id} 上报的 $DATA 导出快照命中敏感信息，已 Fail-Closed 清空对应文件 content 与 headings：{}",
            summary_list.join(", ")
        ),
        diff_json: serde_json::json!({
            "action": "REVIEW_DATA_EXPORT_SECRETS",
            "workspace_id": upstream_ws_id,
            "blocked_files": blocked_files
                .iter()
                .map(|(rid, path, hits)| serde_json::json!({
                    "repo_id": rid,
                    "rel_path": path,
                    "hits": hits,
                }))
                .collect::<Vec<_>>(),
        }),
        affected_workspace_ids: vec![upstream_ws_id.to_string()],
        budget_impact_json: serde_json::json!({}),
        reason_evidence_json: serde_json::json!({
            "source": "DATA_EXPORT_REDACTION_FAIL_CLOSED",
            "blocked_count": blocked_files.len(),
        }),
        base_revision: 0,
    };
    if let Err(err) = repo
        .upsert_pending_governance_knowledge_proposal(&inp)
        .await
    {
        tracing::warn!(
            workspace_id = %upstream_ws_id,
            error = %err,
            "failed emitting data export redaction blocked proposal"
        );
    }
}

/// Emits a deduped mandatory-L2 `SharedPackAutoRefreshBlocked` proposal when origin auto-sync
/// pauses Fail-Closed (secret hit, oversize, non-UTF8, or empty upstream).
pub async fn emit_pack_auto_refresh_blocked_proposal(
    repo: &TaskFlowRepo,
    pack: &SharedKnowledgePack,
    reason: &str,
    affected_workspace_ids: Vec<String>,
) {
    let inp = UpsertPendingProposalInput {
        fingerprint: format!("pack_auto_sync_blocked:{}", pack.pack_id),
        kind: GovernanceKnowledgeProposalKind::SharedPackAutoRefreshBlocked,
        autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
        target_kind: ProposalTargetKind::KnowledgePack,
        target_id: pack.pack_id.clone(),
        title: format!("溯源知识包 '{}' 自动刷新已暂停", pack.name),
        summary: format!(
            "知识包 {} (r{}) 自动同步因 Fail-Closed 守卫暂停：{reason}",
            pack.slug, pack.revision
        ),
        diff_json: serde_json::json!({
            "action": "RESUME_OR_REVIEW_PACK",
            "pack_id": pack.pack_id,
            "pack_slug": pack.slug,
            "reason": reason,
        }),
        affected_workspace_ids,
        budget_impact_json: serde_json::json!({
            "t0_chars_before": 0,
            "t0_chars_after": 0,
            "binding_bytes_before": pack.entries.iter().map(|e| e.content_markdown.len() as u64).sum::<u64>(),
            "binding_bytes_after": pack.entries.iter().map(|e| e.content_markdown.len() as u64).sum::<u64>(),
        }),
        reason_evidence_json: serde_json::json!({
            "source": "ORIGIN_AUTO_SYNC_FAIL_CLOSED",
            "error": reason,
        }),
        base_revision: pack.revision,
    };
    if let Err(err) = repo
        .upsert_pending_governance_knowledge_proposal(&inp)
        .await
    {
        tracing::warn!(
            pack_id = %pack.pack_id,
            error = %err,
            "failed emitting SharedPackAutoRefreshBlocked proposal"
        );
    }
}

fn sanitize_slug_fragment(raw: &str) -> String {
    let mut out = String::new();
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
        } else if !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "ws".to_string()
    } else {
        trimmed.chars().take(40).collect()
    }
}

fn rule_contains_tag(rule_text: &str, tag_low: &str) -> bool {
    let low = rule_text.to_ascii_lowercase();
    let needle = format!("[tag:{tag_low}]");
    low.contains(&needle)
}

async fn refresh_cached_profile(
    repo: &TaskFlowRepo,
    enabled_profiles: &mut [GovernanceProfile],
    profile_id: &str,
) {
    if let Ok(Some(detail)) = repo.get_governance_profile_detail(profile_id).await
        && let Some(slot) = enabled_profiles
            .iter_mut()
            .find(|p| p.profile_id == profile_id)
    {
        *slot = detail.profile;
    }
}

/// Serializes stale `PENDING` expiration with `apply_proposal_with_status` / `rollback_proposal` /
/// `reject_proposal_http`, re-verifying prerequisites under `proposal_op_mutex()` before expiring.
/// Never hold the returned guard across `upsert_and_maybe_auto_apply_proposal`.
async fn try_expire_stale_silo_proposal_locked(
    repo: &TaskFlowRepo,
    consumer_ws: &str,
    owner_ws: &str,
    fp: &str,
) {
    let _guard = proposal_op_mutex().lock().await;
    let consumer_rec = match repo.get_workspace(consumer_ws).await {
        Ok(ws) => Some(ws),
        Err(TaskFlowError::NotFound(_)) => None,
        Err(err) => {
            tracing::warn!(
                fingerprint = %fp,
                workspace_id = %consumer_ws,
                error = %err,
                "skipping stale proposal expiration due to consumer workspace lookup error"
            );
            return;
        }
    };
    let owner_rec = match repo.get_workspace(owner_ws).await {
        Ok(ws) => Some(ws),
        Err(TaskFlowError::NotFound(_)) => None,
        Err(err) => {
            tracing::warn!(
                fingerprint = %fp,
                workspace_id = %owner_ws,
                error = %err,
                "skipping stale proposal expiration due to owner workspace lookup error"
            );
            return;
        }
    };
    let expire_reason = match (consumer_rec.as_ref(), owner_rec.as_ref()) {
        (Some(c), Some(o)) => {
            let export_opt = match repo.get_workspace_context_export_if_enabled(owner_ws).await {
                Ok(opt) => opt,
                Err(err) => {
                    tracing::warn!(
                        fingerprint = %fp,
                        owner_ws = %owner_ws,
                        error = %err,
                        "skipping stale proposal expiration due to context export lookup error"
                    );
                    return;
                }
            };
            let visible = export_opt.as_ref().is_some_and(|pol| {
                taskflow_proto::is_export_visible_to_workspace(
                    pol.enabled,
                    pol.visibility,
                    owner_ws,
                    &o.owner_group,
                    &pol.allowed_consumer_workspace_ids,
                    consumer_ws,
                    &c.owner_group,
                )
            });
            if !visible {
                Some(
                    "上游工作区未开启上下文导出或未授权当前工作区，暂不可直接挂载；请先在上游工作区配置导出权限",
                )
            } else {
                let bindings = match repo
                    .list_workspace_shared_context_bindings(consumer_ws)
                    .await
                {
                    Ok(list) => list,
                    Err(err) => {
                        tracing::warn!(
                            fingerprint = %fp,
                            consumer_ws = %consumer_ws,
                            error = %err,
                            "skipping stale proposal expiration due to shared bindings lookup error"
                        );
                        return;
                    }
                };
                let already_bound = bindings.iter().any(|b| {
                    matches!(
                        &b.source,
                        taskflow_proto::SharedContextBindingSource::WorkspaceExport {
                            source_workspace_id, ..
                        } if source_workspace_id == owner_ws
                    )
                });
                if already_bound {
                    Some("目标工作区已挂载上游工作区只读共享上下文")
                } else {
                    None
                }
            }
        }
        _ => Some("相关工作区已不存在，清理陈旧共享上下文挂载提案"),
    };
    if let Some(reason) = expire_reason
        && let Err(err) = repo
            .expire_stale_pending_proposal_by_fingerprint(fp, reason)
            .await
    {
        tracing::warn!(
            fingerprint = %fp,
            error = %err,
            "failed expiring stale SharedBindingAutoAttach proposal"
        );
    }
}

/// Serializes stale `PENDING` expiration for `UNBIND_MISMATCHED_PROFILE` proposals under
/// `proposal_op_mutex()`. Never hold the mutex across Agent RPC calls or upserts.
async fn try_expire_stale_unbind_mismatch_proposal_locked(
    repo: &TaskFlowRepo,
    ws_id: &str,
    profile_id: &str,
    fp: &str,
) {
    let _guard = proposal_op_mutex().lock().await;
    let expire_reason = match repo.get_workspace_governance(ws_id).await {
        Ok(ws_gov) => {
            if !ws_gov
                .bindings
                .iter()
                .any(|b| b.enabled && b.profile_id == profile_id)
            {
                Some("目标工作区已解绑或禁用该失配规程，清理陈旧提案")
            } else {
                None
            }
        }
        Err(TaskFlowError::NotFound(_)) => Some("目标工作区已不存在，清理陈旧失配规程提案"),
        Err(err) => {
            tracing::warn!(
                fingerprint = %fp,
                workspace_id = %ws_id,
                profile_id = %profile_id,
                error = %err,
                "skipping stale UNBIND_MISMATCHED_PROFILE expiration due to governance lookup error"
            );
            return;
        }
    };
    if let Some(reason) = expire_reason
        && let Err(err) = repo
            .expire_stale_pending_proposal_by_fingerprint(fp, reason)
            .await
    {
        tracing::warn!(
            fingerprint = %fp,
            error = %err,
            "failed expiring stale UNBIND_MISMATCHED_PROFILE proposal"
        );
    }
}

/// Actively sweeps all `PENDING` `UNBIND_MISMATCHED_PROFILE` proposals whose target workspace
/// no longer exists or has unbound/disabled the mismatched profile (because `self_inspection`
/// filters unbound workspaces out of `workspace_skip_stats` before emitting findings).
async fn sweep_stale_unbind_mismatch_proposals(repo: &TaskFlowRepo) {
    let mut candidates: Vec<(String, String, String)> = Vec::new();
    let mut offset = 0usize;
    loop {
        let page = match repo
            .list_governance_knowledge_proposals(
                Some(ProposalStatus::Pending),
                Some(GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene),
                None,
                None,
                200,
                offset,
            )
            .await
        {
            Ok(p) => p,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    offset,
                    "failed listing pending UNBIND_MISMATCHED_PROFILE proposals during stale sweep"
                );
                break;
            }
        };
        let page_len = page.proposals.len();
        for p in page.proposals {
            if p.diff_json
                .get("action")
                .and_then(serde_json::Value::as_str)
                != Some("UNBIND_MISMATCHED_PROFILE")
            {
                continue;
            }
            let Some(profile_id) = p
                .diff_json
                .get("profile_id")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            candidates.push((p.target_id, profile_id.to_string(), p.fingerprint));
        }
        offset = offset.saturating_add(page_len);
        if page_len == 0 || offset >= page.total as usize {
            break;
        }
    }
    for (ws_id, profile_id, fp) in candidates {
        match repo.get_workspace_governance(&ws_id).await {
            Ok(ws_gov) => {
                if ws_gov
                    .bindings
                    .iter()
                    .any(|b| b.enabled && b.profile_id == profile_id)
                {
                    continue;
                }
                try_expire_stale_unbind_mismatch_proposal_locked(repo, &ws_id, &profile_id, &fp)
                    .await;
            }
            Err(TaskFlowError::NotFound(_)) => {
                try_expire_stale_unbind_mismatch_proposal_locked(repo, &ws_id, &profile_id, &fp)
                    .await;
            }
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws_id,
                    profile_id = %profile_id,
                    fingerprint = %fp,
                    error = %err,
                    "skipping stale UNBIND_MISMATCHED_PROFILE sweep item due to governance lookup error"
                );
            }
        }
    }
}

/// Serializes post-RPC recheck and upsert of `UNBIND_MISMATCHED_PROFILE` proposals under
/// `proposal_op_mutex()`. Safe because `GovWorkspaceGuardHygiene` is always `L2HumanApprovalRequired`
/// and never re-enters `apply_proposal_with_status`.
#[allow(clippy::too_many_arguments)]
async fn upsert_unbind_mismatch_proposal_locked(
    repo: &TaskFlowRepo,
    ws_id: &str,
    prof: &GovernanceProfile,
    rule_id: &str,
    mismatched_rules: &[String],
    fp: &str,
    finding_code: &str,
    finding_fingerprint: &str,
    probe_outcome: ReplacementProbeOutcome,
) -> TaskFlowResult<Option<GovernanceKnowledgeProposal>> {
    let _guard = proposal_op_mutex().lock().await;
    let cur_gov = match repo.get_workspace_governance(ws_id).await {
        Ok(g) => g,
        Err(TaskFlowError::NotFound(_)) => {
            if let Err(err) = repo
                .expire_stale_pending_proposal_by_fingerprint(
                    fp,
                    "目标工作区已不存在，清理陈旧失配规程提案",
                )
                .await
            {
                tracing::warn!(
                    fingerprint = %fp,
                    workspace_id = %ws_id,
                    error = %err,
                    "failed expiring stale UNBIND_MISMATCHED_PROFILE proposal for missing workspace"
                );
            }
            return Ok(None);
        }
        Err(err) => return Err(err),
    };
    if !cur_gov
        .bindings
        .iter()
        .any(|b| b.enabled && b.profile_id == prof.profile_id)
    {
        if let Err(err) = repo
            .expire_stale_pending_proposal_by_fingerprint(
                fp,
                "目标工作区已解绑或禁用该失配规程，清理陈旧提案",
            )
            .await
        {
            tracing::warn!(
                fingerprint = %fp,
                workspace_id = %ws_id,
                profile_id = %prof.profile_id,
                error = %err,
                "failed expiring stale UNBIND_MISMATCHED_PROFILE proposal after concurrent unbind"
            );
        }
        return Ok(None);
    }
    let effective_replacement: Option<(String, String)> = match probe_outcome {
        ReplacementProbeOutcome::Found {
            profile_id,
            profile_name,
        } => {
            if cur_gov
                .bindings
                .iter()
                .any(|b| b.enabled && b.profile_id == profile_id)
            {
                None
            } else {
                match repo.get_governance_profile_detail(&profile_id).await? {
                    Some(d) if d.profile.enabled => {
                        let name = if d.profile.name.trim().is_empty() {
                            profile_name
                        } else {
                            d.profile.name
                        };
                        Some((profile_id, name))
                    }
                    _ => None,
                }
            }
        }
        ReplacementProbeOutcome::ConfirmedAbsent => None,
        ReplacementProbeOutcome::Unavailable => {
            if let Some(existing) = repo.get_pending_proposal_by_fingerprint(fp).await?
                && let Some(rep_id) = existing
                    .diff_json
                    .get("replace_with_profile_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                && !cur_gov
                    .bindings
                    .iter()
                    .any(|b| b.enabled && b.profile_id == rep_id)
            {
                match repo.get_governance_profile_detail(rep_id).await? {
                    Some(d) if d.profile.enabled => Some((rep_id.to_string(), d.profile.name)),
                    _ => None,
                }
            } else {
                None
            }
        }
    };
    let already_has_node_web = cur_gov
        .bindings
        .iter()
        .any(|b| b.enabled && b.profile_id == "gov-node-web-project");
    let (title, summary, replace_with_profile_id) = if let Some((ref rep_id, ref rep_name)) =
        effective_replacement
    {
        (
            format!(
                "建议将工作区 {ws_id} 失配内置规程 '{}' 改绑为 '{rep_name}'",
                prof.name
            ),
            format!(
                "内置规程 '{}'（{}）在工作区 {ws_id} 持续因 repo_marker_files 不匹配被跳过，且在数据仓检测到 package.json，建议人工确认后解绑并改绑 '{rep_name}'（{rep_id}）。",
                prof.name, prof.profile_id
            ),
            serde_json::json!(rep_id),
        )
    } else {
        let hint = if prof.profile_id == "gov-frontend-web" && !already_has_node_web {
            "（若为 package.json 工程建议改绑 gov-node-web-project）"
        } else {
            ""
        };
        (
            format!("建议解绑工作区 {ws_id} 失配内置规程 '{}'", prof.name),
            format!(
                "内置规程 '{}'（{}）在工作区 {ws_id} 持续因 repo_marker_files 不匹配被跳过，建议人工确认后解绑{hint}。",
                prof.name, prof.profile_id
            ),
            serde_json::Value::Null,
        )
    };
    let unbind_inp = UpsertPendingProposalInput {
        fingerprint: fp.to_string(),
        kind: GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene,
        autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
        target_kind: ProposalTargetKind::WorkspaceBinding,
        target_id: ws_id.to_string(),
        title,
        summary,
        diff_json: serde_json::json!({
            "action": "UNBIND_MISMATCHED_PROFILE",
            "profile_id": prof.profile_id,
            "rule_id": rule_id,
            "mismatched_rule_ids": mismatched_rules,
            "replace_with_profile_id": replace_with_profile_id,
        }),
        affected_workspace_ids: vec![ws_id.to_string()],
        budget_impact_json: serde_json::json!({}),
        reason_evidence_json: serde_json::json!({
            "source": "SELF_INSPECTION",
            "finding_code": finding_code,
            "fingerprint": finding_fingerprint,
            "rule_id": rule_id,
            "basis": "marker_mismatch",
        }),
        base_revision: 0,
    };
    Ok(repo
        .upsert_pending_governance_knowledge_proposal(&unbind_inp)
        .await?
        .map(|(p, _)| p))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ReplacementProbeOutcome {
    Found {
        profile_id: String,
        profile_name: String,
    },
    ConfirmedAbsent,
    Unavailable,
}

/// Best-effort probe for a concrete replacement governance profile when `gov-frontend-web`
/// mismatches a workspace's `$DATA` directory. Only suggests `gov-node-web-project` when root
/// `package.json` is confirmed present in writable `$DATA`.
async fn probe_workspace_replacement_profile_for_mismatch(
    repo: &TaskFlowRepo,
    transport: Option<&AgentTransport>,
    ws_id: &str,
    mismatched_profile_id: &str,
    enabled_profiles: &[GovernanceProfile],
    ws_gov: &taskflow_proto::WorkspaceGovernanceResponse,
) -> ReplacementProbeOutcome {
    if mismatched_profile_id != "gov-frontend-web" {
        return ReplacementProbeOutcome::ConfirmedAbsent;
    }
    let Some(rep_prof) = enabled_profiles
        .iter()
        .find(|p| p.profile_id == "gov-node-web-project")
    else {
        return ReplacementProbeOutcome::ConfirmedAbsent;
    };
    if ws_gov
        .bindings
        .iter()
        .any(|b| b.enabled && b.profile_id == "gov-node-web-project")
    {
        return ReplacementProbeOutcome::ConfirmedAbsent;
    }
    let ws = match repo.get_workspace(ws_id).await {
        Ok(w) => w,
        Err(TaskFlowError::NotFound(_)) => return ReplacementProbeOutcome::ConfirmedAbsent,
        Err(_) => return ReplacementProbeOutcome::Unavailable,
    };
    let Some(pds) = ws.process_data_store.as_ref().filter(|p| p.enabled) else {
        return ReplacementProbeOutcome::ConfirmedAbsent;
    };
    let is_multi = pds.is_multi_repo();
    if !is_multi && pds.sync_policy == taskflow_proto::DataRepoSyncPolicy::ReadOnlyPull {
        return ReplacementProbeOutcome::ConfirmedAbsent;
    }
    let mut probe_paths = BTreeSet::new();
    if is_multi {
        for r in pds.effective_repos() {
            if r.enabled && r.sync_policy != taskflow_proto::DataRepoSyncPolicy::ReadOnlyPull {
                let mount = r
                    .effective_mount_path()
                    .replace('\\', "/")
                    .trim_matches('/')
                    .to_string();
                if !mount.is_empty() && probe_paths.len() < 64 {
                    probe_paths.insert(format!("{mount}/package.json"));
                }
            }
        }
    } else {
        probe_paths.insert("package.json".to_string());
    }
    if probe_paths.is_empty() {
        return ReplacementProbeOutcome::ConfirmedAbsent;
    }
    if matches!(
        ws.status,
        taskflow_proto::WorkspaceStatus::Unbound
            | taskflow_proto::WorkspaceStatus::Paused
            | taskflow_proto::WorkspaceStatus::Migrating
    ) || ws.current_epoch <= 0
    {
        return ReplacementProbeOutcome::Unavailable;
    }
    let Some(tr) = transport else {
        return ReplacementProbeOutcome::Unavailable;
    };
    let Some(node_id) = ws.assigned_node_id.as_deref() else {
        return ReplacementProbeOutcome::Unavailable;
    };
    let Ok(nv) = repo.get_node(node_id).await else {
        return ReplacementProbeOutcome::Unavailable;
    };
    let ep = nv.node.endpoint.trim();
    if ep.is_empty()
        || taskflow_proto::is_sim_endpoint(ep)
        || nv.node.admin_status != taskflow_proto::NodeAdminStatus::Online
        || nv.node.health_status != taskflow_proto::NodeHealthStatus::Healthy
        || !tr.is_tunnel_connected(node_id).await
    {
        return ReplacementProbeOutcome::Unavailable;
    }
    let req = taskflow_proto::AgentVerifyPathsRequest {
        work_dir: Some(ws.work_dir.clone()),
        items: probe_paths
            .into_iter()
            .map(|path| taskflow_proto::AgentVerifyPathItem {
                path,
                kind: taskflow_proto::AgentVerifyPathKind::FileOrDir,
            })
            .collect(),
        scope_filter: Some("data".to_string()),
    };
    let rpc_path = format!(
        "/agent/v1/workspaces/{}/files/verify-paths",
        ws.workspace_id
    );
    let resp = match tr
        .post_json(
            node_id,
            &rpc_path,
            &req,
            Some(std::time::Duration::from_secs(5)),
        )
        .await
    {
        Ok(r) if r.status().is_success() => r,
        _ => return ReplacementProbeOutcome::Unavailable,
    };
    let parsed: taskflow_proto::AgentVerifyPathsResponse = match resp.json().await {
        Ok(p) => p,
        Err(_) => return ReplacementProbeOutcome::Unavailable,
    };
    if parsed.results.is_empty()
        || parsed
            .results
            .iter()
            .all(|r| r.reason.as_deref() == Some("root unavailable"))
    {
        return ReplacementProbeOutcome::Unavailable;
    }
    if parsed
        .results
        .into_iter()
        .any(|r| r.exists && r.scope.as_deref() == Some("data"))
    {
        ReplacementProbeOutcome::Found {
            profile_id: "gov-node-web-project".to_string(),
            profile_name: rep_prof.name.clone(),
        }
    } else {
        ReplacementProbeOutcome::ConfirmedAbsent
    }
}

fn infer_default_file_globs_for_guard_rule(command: &str, markers: &[String]) -> Vec<String> {
    let cmd_low = command.to_ascii_lowercase();
    let has_marker = |name: &str| markers.iter().any(|m| m.eq_ignore_ascii_case(name));
    let globs: &[&str] = if cmd_low.contains("cargo") || has_marker("Cargo.toml") {
        &["**/*.rs", "Cargo.toml", "Cargo.lock"]
    } else if cmd_low.contains("go test")
        || cmd_low.contains("go vet")
        || cmd_low.contains("go build")
        || has_marker("go.mod")
    {
        &["**/*.go", "go.mod", "go.sum", "Makefile"]
    } else if cmd_low.contains("pnpm")
        || cmd_low.contains("yarn")
        || cmd_low.contains("npm")
        || cmd_low.contains("vitest")
        || cmd_low.contains("jest")
        || cmd_low.contains("eslint")
        || cmd_low.contains("tsc")
        || cmd_low.contains("node ")
        || has_marker("package.json")
    {
        &[
            "**/*.js",
            "**/*.mjs",
            "**/*.cjs",
            "**/*.ts",
            "**/*.tsx",
            "**/*.jsx",
            "package.json",
        ]
    } else if cmd_low.contains("pytest")
        || cmd_low.contains("ruff")
        || cmd_low.contains("mypy")
        || cmd_low.contains("python")
        || has_marker("pyproject.toml")
        || has_marker("requirements.txt")
    {
        &["**/*.py", "pyproject.toml"]
    } else if cmd_low.contains("make") || has_marker("Makefile") {
        &[
            "**/*.go", "**/*.rs", "**/*.py", "**/*.js", "**/*.ts", "Makefile",
        ]
    } else {
        &[]
    };
    globs.iter().map(|s| (*s).to_string()).collect()
}

/// Best-effort conversion of Stage 1 self-inspection findings and governance/knowledge drift scans
/// into deduped proposals across all 10 `GovernanceKnowledgeProposalKind` variants.
#[derive(Debug, Clone, serde::Serialize)]
pub struct EmittedSelfInspectionProposal {
    pub proposal_id: String,
    pub kind: String,
    pub status: String,
    pub target_id: String,
    pub title: String,
}

pub async fn emit_proposals_from_self_inspection_findings(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: Option<&AgentTransport>,
    inspected_workspace_ids: &[String],
    findings: &[SelfInspectionFinding],
) -> Vec<EmittedSelfInspectionProposal> {
    let git_lease = git_handle.and_then(|gh| match gh.acquire() {
        Ok(l) => Some(l),
        Err(err) => {
            tracing::warn!(
                error = %err,
                "failed acquiring builtin-git lease while emitting self-inspection proposals"
            );
            None
        }
    });
    emit_proposals_from_self_inspection_findings_inner(
        repo,
        git_lease.as_deref(),
        git_handle,
        transport,
        inspected_workspace_ids,
        findings,
    )
    .await
}

async fn emit_proposals_from_self_inspection_findings_inner(
    repo: &TaskFlowRepo,
    git_svc: Option<&BuiltinGitService>,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: Option<&AgentTransport>,
    inspected_workspace_ids: &[String],
    findings: &[SelfInspectionFinding],
) -> Vec<EmittedSelfInspectionProposal> {
    let mut emitted = Vec::new();
    sweep_stale_unbind_mismatch_proposals(repo).await;
    let settings = repo
        .get_automation_policy_settings()
        .await
        .unwrap_or_default();
    let mut enabled_profiles = repo
        .list_governance_profiles(None, Some(true), None)
        .await
        .unwrap_or_default();

    // Track workspace-local extra rules proposed for duplicate removal so EMPTY_FILE_GLOBS_GUARD
    // does not emit a conflicting patch proposal on the same rule.
    let mut deduped_ws_rules: BTreeSet<(String, String)> = BTreeSet::new();
    let mut ws_gov_hygiene_inputs: Vec<UpsertPendingProposalInput> = Vec::new();
    for f in findings {
        if f.code != "DUPLICATE_GUARD_COMMAND" {
            continue;
        }
        let Some(ws_id) = f
            .affected_workspace_ids
            .first()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let gov = match repo.get_workspace_governance(ws_id).await {
            Ok(g) => g,
            Err(TaskFlowError::NotFound(_)) => continue,
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws_id,
                    error = %err,
                    "failed reading workspace governance for DUPLICATE_GUARD_COMMAND; skipping"
                );
                continue;
            }
        };
        let Some(groups) = f
            .evidence
            .get("duplicate_groups")
            .and_then(serde_json::Value::as_array)
        else {
            continue;
        };
        for group_val in groups {
            let Some(arr) = group_val.as_array() else {
                continue;
            };
            let ids: Vec<&str> = arr
                .iter()
                .filter_map(|v| v.as_str().map(str::trim))
                .filter(|s| !s.is_empty())
                .collect();
            if ids.len() < 2 {
                continue;
            }
            let target = ids.iter().find_map(|rid| {
                gov.bindings.iter().find_map(|b| {
                    b.extra_guard_rules
                        .iter()
                        .any(|r| r.rule_id == *rid)
                        .then_some((b.profile_id.clone(), (*rid).to_string()))
                })
            });
            let Some((profile_id, rule_id)) = target else {
                continue;
            };
            if !deduped_ws_rules.insert((ws_id.to_string(), rule_id.clone())) {
                continue;
            }
            let duplicate_with: Vec<String> = ids
                .iter()
                .filter(|rid| **rid != rule_id)
                .map(|s| (*s).to_string())
                .collect();
            ws_gov_hygiene_inputs.push(UpsertPendingProposalInput {
                fingerprint: format!("si_ws_guard_dup:{ws_id}:{rule_id}"),
                kind: GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene,
                autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                target_kind: ProposalTargetKind::WorkspaceBinding,
                target_id: ws_id.to_string(),
                title: format!("移除工作区 {ws_id} 重复扩展门禁规则 {rule_id}"),
                summary: format!(
                    "规程 '{profile_id}' 的扩展规则 '{rule_id}' 与 {:?} 命令规范化重复，建议删除冗余规则降低门禁耗时。",
                    duplicate_with
                ),
                diff_json: serde_json::json!({
                    "action": "REMOVE_DUPLICATE_EXTRA_GUARD_RULE",
                    "profile_id": profile_id,
                    "rule_id": rule_id,
                    "duplicate_with": duplicate_with,
                }),
                affected_workspace_ids: vec![ws_id.to_string()],
                budget_impact_json: serde_json::json!({}),
                reason_evidence_json: serde_json::json!({
                    "source": "SELF_INSPECTION",
                    "finding_code": f.code,
                    "fingerprint": f.finding_fingerprint,
                }),
                base_revision: 0,
            });
        }
    }
    for f in findings {
        if f.code != "EMPTY_FILE_GLOBS_GUARD" {
            continue;
        }
        let Some(ws_id) = f
            .affected_workspace_ids
            .first()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let gov = match repo.get_workspace_governance(ws_id).await {
            Ok(g) => g,
            Err(TaskFlowError::NotFound(_)) => continue,
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws_id,
                    error = %err,
                    "failed reading workspace governance for EMPTY_FILE_GLOBS_GUARD; skipping"
                );
                continue;
            }
        };
        let Some(rule_ids) = f
            .evidence
            .get("rule_ids")
            .and_then(serde_json::Value::as_array)
        else {
            continue;
        };
        for rid_val in rule_ids {
            let Some(rule_id) = rid_val.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                continue;
            };
            if deduped_ws_rules.contains(&(ws_id.to_string(), rule_id.to_string())) {
                continue;
            }
            let found = gov.bindings.iter().find_map(|b| {
                b.extra_guard_rules
                    .iter()
                    .find(|r| r.rule_id == rule_id && r.file_globs.is_empty())
                    .map(|r| {
                        (
                            b.profile_id.clone(),
                            r.command.clone(),
                            r.repo_marker_files.clone(),
                        )
                    })
            });
            let Some((profile_id, cmd, markers)) = found else {
                continue;
            };
            let inferred_globs = infer_default_file_globs_for_guard_rule(&cmd, &markers);
            if inferred_globs.is_empty() {
                continue;
            }
            ws_gov_hygiene_inputs.push(UpsertPendingProposalInput {
                fingerprint: format!("si_ws_guard_globs:{ws_id}:{rule_id}"),
                kind: GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene,
                autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                target_kind: ProposalTargetKind::WorkspaceBinding,
                target_id: ws_id.to_string(),
                title: format!("为工作区 {ws_id} 扩展门禁规则 {rule_id} 补齐 file_globs"),
                summary: format!(
                    "规程 '{profile_id}' 的扩展规则 '{rule_id}' 未限定 file_globs，建议补齐为 {:?} 避免任意变更误触发。",
                    inferred_globs
                ),
                diff_json: serde_json::json!({
                    "action": "PATCH_EMPTY_GUARD_FILE_GLOBS",
                    "profile_id": profile_id,
                    "rule_id": rule_id,
                    "file_globs": inferred_globs,
                }),
                affected_workspace_ids: vec![ws_id.to_string()],
                budget_impact_json: serde_json::json!({}),
                reason_evidence_json: serde_json::json!({
                    "source": "SELF_INSPECTION",
                    "finding_code": f.code,
                    "fingerprint": f.finding_fingerprint,
                }),
                base_revision: 0,
            });
        }
    }
    for inp in ws_gov_hygiene_inputs {
        match upsert_and_maybe_auto_apply_proposal(repo, git_handle, transport, inp).await {
            Ok(Some(applied)) => {
                emitted.push(EmittedSelfInspectionProposal {
                    proposal_id: applied.proposal_id,
                    kind: applied.kind.as_str().to_string(),
                    status: applied.status.as_str().to_string(),
                    target_id: applied.target_id,
                    title: applied.title,
                });
            }
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed emitting GovWorkspaceGuardHygiene proposal"
                );
            }
        }
    }

    for f in findings {
        let inp_opt = match f.code.as_str() {
            "SHARED_PACK_ORIGIN_DRIFT" => {
                let pack_id = f
                    .evidence
                    .get("pack_id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("");
                if pack_id.is_empty() {
                    None
                } else {
                    Some(UpsertPendingProposalInput {
                        fingerprint: format!("si_pack_drift:{pack_id}"),
                        kind: GovernanceKnowledgeProposalKind::SharedPackAutoRefreshBlocked,
                        autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                        target_kind: ProposalTargetKind::KnowledgePack,
                        target_id: pack_id.to_string(),
                        title: f.title.clone(),
                        summary: f.summary.clone(),
                        diff_json: f.evidence.clone(),
                        affected_workspace_ids: f.affected_workspace_ids.clone(),
                        budget_impact_json: serde_json::json!({}),
                        reason_evidence_json: serde_json::json!({
                            "source": "SELF_INSPECTION",
                            "finding_code": f.code,
                            "fingerprint": f.finding_fingerprint,
                        }),
                        base_revision: 0,
                    })
                }
            }
            "SHARED_REPO_CONTEXT_SILO" => {
                let consumer_ws = f
                    .evidence
                    .get("consumer_ws_id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .trim();
                let owner_ws = f
                    .evidence
                    .get("owner_ws_id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .trim();
                if consumer_ws.is_empty() || owner_ws.is_empty() {
                    None
                } else {
                    'silo: {
                        let fp = format!("si_repo_silo:{consumer_ws}:{owner_ws}");
                        let consumer_rec = match repo.get_workspace(consumer_ws).await {
                            Ok(ws) => Some(ws),
                            Err(TaskFlowError::NotFound(_)) => None,
                            Err(err) => {
                                tracing::warn!(
                                    fingerprint = %fp,
                                    workspace_id = %consumer_ws,
                                    error = %err,
                                    "failed reading consumer workspace for SHARED_REPO_CONTEXT_SILO; skipping"
                                );
                                break 'silo None;
                            }
                        };
                        let owner_rec = match repo.get_workspace(owner_ws).await {
                            Ok(ws) => Some(ws),
                            Err(TaskFlowError::NotFound(_)) => None,
                            Err(err) => {
                                tracing::warn!(
                                    fingerprint = %fp,
                                    workspace_id = %owner_ws,
                                    error = %err,
                                    "failed reading owner workspace for SHARED_REPO_CONTEXT_SILO; skipping"
                                );
                                break 'silo None;
                            }
                        };
                        let (Some(consumer_rec), Some(owner_rec)) = (consumer_rec, owner_rec)
                        else {
                            try_expire_stale_silo_proposal_locked(repo, consumer_ws, owner_ws, &fp)
                                .await;
                            break 'silo None;
                        };
                        let export_policy_opt = match repo
                            .get_workspace_context_export_if_enabled(owner_ws)
                            .await
                        {
                            Ok(opt) => opt,
                            Err(err) => {
                                tracing::warn!(
                                    fingerprint = %fp,
                                    owner_ws = %owner_ws,
                                    error = %err,
                                    "failed reading context export for SHARED_REPO_CONTEXT_SILO; skipping"
                                );
                                break 'silo None;
                            }
                        };
                        let Some(export_policy) = export_policy_opt.filter(|pol| {
                            taskflow_proto::is_export_visible_to_workspace(
                                pol.enabled,
                                pol.visibility,
                                owner_ws,
                                &owner_rec.owner_group,
                                &pol.allowed_consumer_workspace_ids,
                                consumer_ws,
                                &consumer_rec.owner_group,
                            )
                        }) else {
                            try_expire_stale_silo_proposal_locked(repo, consumer_ws, owner_ws, &fp)
                                .await;
                            break 'silo None;
                        };
                        let cur_bindings = match repo
                            .list_workspace_shared_context_bindings(consumer_ws)
                            .await
                        {
                            Ok(list) => list,
                            Err(err) => {
                                tracing::warn!(
                                    fingerprint = %fp,
                                    consumer_ws = %consumer_ws,
                                    error = %err,
                                    "failed listing shared bindings for SHARED_REPO_CONTEXT_SILO; skipping"
                                );
                                break 'silo None;
                            }
                        };
                        let already_bound = cur_bindings.iter().any(|b| {
                            matches!(
                                &b.source,
                                taskflow_proto::SharedContextBindingSource::WorkspaceExport {
                                    source_workspace_id, ..
                                } if source_workspace_id == owner_ws
                            )
                        });
                        if already_bound {
                            try_expire_stale_silo_proposal_locked(repo, consumer_ws, owner_ws, &fp)
                                .await;
                            break 'silo None;
                        }
                        if cur_bindings.len() >= taskflow_proto::MAX_WORKSPACE_SHARED_BINDINGS {
                            break 'silo None;
                        }
                        let mut match_keywords: Vec<String> = Vec::new();
                        if let Some(arr) = f
                            .evidence
                            .get("shared_repo_urls")
                            .and_then(serde_json::Value::as_array)
                        {
                            for u in arr {
                                if let Some(raw_u) = u.as_str()
                                    && let Some(seg) = raw_u
                                        .trim()
                                        .trim_end_matches('/')
                                        .trim_end_matches(".git")
                                        .rsplit(['/', ':'])
                                        .next()
                                        .map(|s| s.trim().to_ascii_lowercase())
                                    && !seg.is_empty()
                                    && !match_keywords.contains(&seg)
                                {
                                    match_keywords.push(seg);
                                    if match_keywords.len() >= 8 {
                                        break;
                                    }
                                }
                            }
                        }
                        let owner_ws_slug = sanitize_slug_fragment(owner_ws);
                        let pick_base_alias = || {
                            for raw in [owner_rec.name.as_str(), owner_rec.work_dir.as_str()] {
                                if raw.trim().eq_ignore_ascii_case(owner_ws) {
                                    continue;
                                }
                                let cand = sanitize_slug_fragment(raw);
                                if cand == owner_ws_slug {
                                    continue;
                                }
                                if cand.len() >= 2
                                    && !matches!(cand.as_str(), "ws" | "item")
                                    && taskflow_proto::validate_shared_alias(&cand).is_ok()
                                {
                                    return cand;
                                }
                            }
                            if let Some(kw) = match_keywords.first() {
                                let cand = sanitize_slug_fragment(kw);
                                if cand.len() >= 2
                                    && !matches!(cand.as_str(), "ws" | "item")
                                    && taskflow_proto::validate_shared_alias(&cand).is_ok()
                                {
                                    return cand;
                                }
                            }
                            owner_ws_slug.clone()
                        };
                        let base_alias = pick_base_alias();
                        let existing_aliases: BTreeSet<String> = cur_bindings
                            .iter()
                            .map(|b| b.alias.to_ascii_lowercase())
                            .collect();
                        let mut alias = base_alias.clone();
                        let mut seq = 2usize;
                        while existing_aliases.contains(&alias.to_ascii_lowercase()) {
                            let suff = format!("-{seq}");
                            let max_base = 40usize.saturating_sub(suff.len());
                            let prefix: String = base_alias.chars().take(max_base).collect();
                            alias = format!("{}{suff}", prefix.trim_end_matches('-'));
                            seq += 1;
                        }
                        if taskflow_proto::validate_shared_alias(&alias).is_err() {
                            alias = owner_ws_slug;
                        }
                        let binding_bytes_after: u64 = export_policy
                            .data_export_snapshots
                            .iter()
                            .flat_map(|s| s.files.iter())
                            .map(|file| file.size_bytes)
                            .sum();
                        let binding_input = WorkspaceSharedContextBindingInput {
                            alias,
                            source: taskflow_proto::SharedContextBindingSource::WorkspaceExport {
                                source_workspace_id: owner_ws.to_string(),
                                version_mode: SharedVersionMode::FollowLatest,
                                pinned_commit_sha: None,
                                selected_paths: Vec::new(),
                                include_delivery_summary: true,
                            },
                            match_keywords,
                            sort_order: 0,
                            read_only_notice: None,
                        };
                        let binding_json = serde_json::to_value(&binding_input).unwrap_or_default();
                        Some(UpsertPendingProposalInput {
                            fingerprint: fp,
                            kind: GovernanceKnowledgeProposalKind::SharedBindingAutoAttach,
                            autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                            target_kind: ProposalTargetKind::WorkspaceBinding,
                            target_id: consumer_ws.to_string(),
                            title: f.title.clone(),
                            summary: f.summary.clone(),
                            diff_json: serde_json::json!({
                                "action": "ATTACH_WORKSPACE_EXPORT",
                                "binding": binding_json,
                            }),
                            affected_workspace_ids: f.affected_workspace_ids.clone(),
                            budget_impact_json: serde_json::json!({
                                "binding_bytes_before": 0,
                                "binding_bytes_after": binding_bytes_after,
                                "per_binding_max_bytes": settings.per_binding_max_bytes,
                                "upstream_export_revision": export_policy.export_revision,
                            }),
                            reason_evidence_json: serde_json::json!({
                                "source": "SELF_INSPECTION",
                                "finding_code": f.code,
                                "fingerprint": f.finding_fingerprint,
                            }),
                            base_revision: 0,
                        })
                    }
                }
            }
            "SHARED_BINDING_ZERO_HIT_ZOMBIE" => {
                let alias = f
                    .evidence
                    .get("alias")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .trim();
                let ws_id = f
                    .affected_workspace_ids
                    .first()
                    .map(String::as_str)
                    .unwrap_or("");
                if alias.is_empty() || ws_id.is_empty() {
                    None
                } else {
                    let alias_low = alias.to_ascii_lowercase();
                    Some(UpsertPendingProposalInput {
                        fingerprint: format!("cold_cleanup:{ws_id}:{alias_low}"),
                        kind: GovernanceKnowledgeProposalKind::SharedBindingColdCleanup,
                        autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                        target_kind: ProposalTargetKind::WorkspaceBinding,
                        target_id: ws_id.to_string(),
                        title: f.title.clone(),
                        summary: f.summary.clone(),
                        diff_json: serde_json::json!({
                            "alias": alias,
                            "reason": "SHARED_BINDING_ZERO_HIT_ZOMBIE",
                        }),
                        affected_workspace_ids: vec![ws_id.to_string()],
                        budget_impact_json: serde_json::json!({}),
                        reason_evidence_json: serde_json::json!({
                            "source": "SELF_INSPECTION",
                            "finding_code": f.code,
                            "fingerprint": f.finding_fingerprint,
                        }),
                        base_revision: 0,
                    })
                }
            }
            "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED" => {
                let rule_id = f
                    .evidence
                    .get("rule_id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .trim();
                if rule_id.is_empty() {
                    None
                } else {
                    let target = enabled_profiles.iter().find_map(|p| {
                        let gr = p.spec.guard_rules.iter().find(|g| g.rule_id == rule_id)?;
                        let inferred =
                            taskflow_proto::infer_implicit_stack_markers_for_command(&gr.command);
                        if inferred.is_empty() || inferred == gr.repo_marker_files {
                            return None;
                        }
                        Some((p.profile_id.clone(), inferred))
                    });
                    if let Some((pid, inferred)) = target {
                        refresh_cached_profile(repo, &mut enabled_profiles, &pid).await;
                        enabled_profiles
                            .iter()
                            .find(|p| p.profile_id == pid)
                            .map(|prof| UpsertPendingProposalInput {
                                fingerprint: format!("si_marker_fix:{}:{rule_id}", prof.profile_id),
                                kind: GovernanceKnowledgeProposalKind::GovRuleMarkerFix,
                                autonomy_level:
                                    taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                                target_kind: ProposalTargetKind::GovernanceProfile,
                                target_id: prof.profile_id.clone(),
                                title: format!(
                                    "为规程 '{}' 规则 {rule_id} 补齐 marker 过滤",
                                    prof.name
                                ),
                                summary: f.summary.clone(),
                                diff_json: serde_json::json!({
                                    "rule_id": rule_id,
                                    "repo_marker_files": inferred,
                                }),
                                affected_workspace_ids: f.affected_workspace_ids.clone(),
                                budget_impact_json: serde_json::json!({}),
                                reason_evidence_json: serde_json::json!({
                                    "source": "SELF_INSPECTION",
                                    "finding_code": f.code,
                                    "fingerprint": f.finding_fingerprint,
                                }),
                                base_revision: prof.revision,
                            })
                    } else {
                        if let Some(prof) = enabled_profiles.iter().find(|p| {
                            p.is_builtin
                                && p.spec.guard_rules.iter().any(|g| {
                                    g.rule_id == rule_id && !g.repo_marker_files.is_empty()
                                })
                        }) && let Some(skip_stats) = f
                            .evidence
                            .get("workspace_skip_stats")
                            .and_then(serde_json::Value::as_object)
                        {
                            let mismatched_rules: Vec<String> = prof
                                .spec
                                .guard_rules
                                .iter()
                                .filter(|g| !g.repo_marker_files.is_empty())
                                .map(|g| g.rule_id.clone())
                                .collect();
                            for (ws_id, stats_val) in skip_stats {
                                if stats_val.get("basis").and_then(serde_json::Value::as_str)
                                    != Some("marker_mismatch")
                                {
                                    continue;
                                }
                                let fp =
                                    format!("si_ws_unbind_mismatch:{ws_id}:{}", prof.profile_id);
                                let ws_gov = match repo.get_workspace_governance(ws_id).await {
                                    Ok(g) => g,
                                    Err(TaskFlowError::NotFound(_)) => {
                                        try_expire_stale_unbind_mismatch_proposal_locked(
                                            repo,
                                            ws_id,
                                            &prof.profile_id,
                                            &fp,
                                        )
                                        .await;
                                        continue;
                                    }
                                    Err(err) => {
                                        tracing::warn!(
                                            workspace_id = %ws_id,
                                            profile_id = %prof.profile_id,
                                            error = %err,
                                            "failed reading workspace governance for UNBIND_MISMATCHED_PROFILE; skipping"
                                        );
                                        continue;
                                    }
                                };
                                if !ws_gov
                                    .bindings
                                    .iter()
                                    .any(|b| b.enabled && b.profile_id == prof.profile_id)
                                {
                                    try_expire_stale_unbind_mismatch_proposal_locked(
                                        repo,
                                        ws_id,
                                        &prof.profile_id,
                                        &fp,
                                    )
                                    .await;
                                    continue;
                                }
                                let probe_outcome =
                                    probe_workspace_replacement_profile_for_mismatch(
                                        repo,
                                        transport,
                                        ws_id,
                                        &prof.profile_id,
                                        &enabled_profiles,
                                        &ws_gov,
                                    )
                                    .await;
                                match upsert_unbind_mismatch_proposal_locked(
                                    repo,
                                    ws_id,
                                    prof,
                                    rule_id,
                                    &mismatched_rules,
                                    &fp,
                                    &f.code,
                                    &f.finding_fingerprint,
                                    probe_outcome,
                                )
                                .await
                                {
                                    Ok(Some(applied)) => {
                                        emitted.push(EmittedSelfInspectionProposal {
                                            proposal_id: applied.proposal_id,
                                            kind: applied.kind.as_str().to_string(),
                                            status: applied.status.as_str().to_string(),
                                            target_id: applied.target_id,
                                            title: applied.title,
                                        });
                                    }
                                    Ok(None) => {}
                                    Err(err) => {
                                        tracing::warn!(
                                            workspace_id = %ws_id,
                                            profile_id = %prof.profile_id,
                                            error = %err,
                                            "failed emitting UNBIND_MISMATCHED_PROFILE proposal"
                                        );
                                    }
                                }
                            }
                        }
                        None
                    }
                }
            }
            "RECURRING_REVIEW_FINDING_TO_CHARTER" => {
                let pattern = f
                    .evidence
                    .get("pattern")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .trim();
                if pattern.is_empty() {
                    None
                } else {
                    let mut counts = std::collections::BTreeMap::<String, usize>::new();
                    for ws_id in &f.affected_workspace_ids {
                        if let Ok(gov) = repo.get_workspace_governance(ws_id).await {
                            for b in gov.bindings {
                                if b.enabled {
                                    *counts.entry(b.profile_id).or_default() += 1;
                                }
                            }
                        }
                    }
                    let target_pid = counts
                        .into_iter()
                        .max_by_key(|(_, c)| *c)
                        .map(|(pid, _)| pid);
                    let selected_pid = target_pid
                        .and_then(|pid| {
                            enabled_profiles
                                .iter()
                                .find(|p| p.profile_id == pid)
                                .map(|p| p.profile_id.clone())
                        })
                        .or_else(|| enabled_profiles.first().map(|p| p.profile_id.clone()));
                    if let Some(pid) = selected_pid {
                        refresh_cached_profile(repo, &mut enabled_profiles, &pid).await;
                        enabled_profiles
                            .iter()
                            .find(|p| p.profile_id == pid)
                            .map(|p| {
                                let raw_item = format!("高频评审防回归：{pattern}");
                                let item: String = raw_item.chars().take(120).collect();
                                let fp_hash =
                                    &taskflow_proto::compute_sha256_hex(pattern.as_bytes())[..12];
                                UpsertPendingProposalInput {
                                    fingerprint: format!(
                                        "si_recurring_charter:{}:{fp_hash}",
                                        p.profile_id
                                    ),
                                    kind: GovernanceKnowledgeProposalKind::GovRuleMergeOrAdd,
                                    autonomy_level:
                                        taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                                    target_kind: ProposalTargetKind::GovernanceProfile,
                                    target_id: p.profile_id.clone(),
                                    title: format!("沉淀高频评审教训至规程 '{}'", p.name),
                                    summary: f.summary.clone(),
                                    diff_json: serde_json::json!({
                                        "section": "charter_rules",
                                        "item": item,
                                    }),
                                    affected_workspace_ids: f.affected_workspace_ids.clone(),
                                    budget_impact_json: serde_json::json!({}),
                                    reason_evidence_json: serde_json::json!({
                                        "source": "SELF_INSPECTION",
                                        "finding_code": f.code,
                                        "fingerprint": f.finding_fingerprint,
                                        "pattern": pattern,
                                    }),
                                    base_revision: p.revision,
                                }
                            })
                    } else {
                        None
                    }
                }
            }
            "HIGH_CONSUMPTION_EXPORT_PACK_CANDIDATE" => {
                let upstream_ws_id = f
                    .affected_workspace_ids
                    .first()
                    .map(String::as_str)
                    .unwrap_or("")
                    .trim();
                if upstream_ws_id.is_empty() {
                    None
                } else if let Some((ws, policy)) = match repo.get_workspace(upstream_ws_id).await {
                    Ok(ws) => match repo
                        .get_workspace_context_export_if_enabled(upstream_ws_id)
                        .await
                    {
                        Ok(opt) => Some((ws, opt.unwrap_or_default())),
                        Err(err) => {
                            tracing::warn!(
                                workspace_id = %upstream_ws_id,
                                error = %err,
                                "failed reading context export for HIGH_CONSUMPTION_EXPORT_PACK_CANDIDATE; skipping"
                            );
                            None
                        }
                    },
                    Err(TaskFlowError::NotFound(_)) => None,
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %upstream_ws_id,
                            error = %err,
                            "failed reading workspace for HIGH_CONSUMPTION_EXPORT_PACK_CANDIDATE; skipping"
                        );
                        None
                    }
                } {
                    let secrets = crate::shared_context_sync::collect_workspace_redaction_secrets(
                        repo,
                        upstream_ws_id,
                    )
                    .await;
                    let mut entries = Vec::new();
                    let mut origin_rel_paths = Vec::new();
                    let mut omitted_paths = Vec::new();
                    let mut candidate_count = 0usize;
                    let mut total_bytes = 0usize;
                    let mut origin_content_digest = String::new();
                    if let Some(git_svc) = git_svc
                        && let Some(ref head_sha) = ws.head_commit_sha
                        && let Ok(blobs) = git_svc
                            .list_tree_blobs_at_commit(upstream_ws_id, head_sha)
                            .await
                    {
                        let mut candidates: Vec<(String, String)> = Vec::new();
                        for b in blobs {
                            if !b.is_regular_file()
                                || b.is_symlink()
                                || !taskflow_proto::is_exportable_workspace_path(&b.path)
                                || !taskflow_proto::matches_export_policy_path(
                                    &b.path,
                                    &policy.export_globs,
                                    &policy.exclude_globs,
                                )
                            {
                                continue;
                            }
                            let Ok(Some(bytes)) = git_svc
                                .read_file_at_commit(upstream_ws_id, head_sha, &b.path)
                                .await
                            else {
                                continue;
                            };
                            if bytes.len() > taskflow_proto::MAX_SHARED_DOC_BYTES
                                || taskflow_proto::validate_shared_text_bytes(&bytes, &b.path)
                                    .is_err()
                            {
                                continue;
                            }
                            let raw_txt = String::from_utf8_lossy(&bytes);
                            let (scrubbed, hits) = scrub_shared_text(&raw_txt, &secrets);
                            if hits > 0 {
                                continue;
                            }
                            candidates.push((b.path, scrubbed));
                        }
                        candidate_count = candidates.len();
                        candidates.sort_by(|(pa, ca), (pb, cb)| {
                            promote_export_blob_priority_score(pa)
                                .cmp(&promote_export_blob_priority_score(pb))
                                .then_with(|| ca.len().cmp(&cb.len()))
                                .then_with(|| pa.cmp(pb))
                        });
                        for (path, scrubbed) in candidates {
                            if entries.len() >= taskflow_proto::MAX_KNOWLEDGE_PACK_ENTRIES {
                                omitted_paths.push(path);
                                continue;
                            }
                            let next_total = total_bytes.saturating_add(scrubbed.len());
                            if !entries.is_empty()
                                && next_total > SHARED_PACK_AUTO_PROMOTE_SOFT_BUDGET_BYTES
                            {
                                omitted_paths.push(path);
                                continue;
                            }
                            if next_total > taskflow_proto::MAX_KNOWLEDGE_PACK_TOTAL_BYTES {
                                omitted_paths.push(path);
                                continue;
                            }
                            total_bytes = next_total;
                            let title = path.rsplit('/').next().unwrap_or(&path).to_string();
                            origin_rel_paths.push(path.clone());
                            entries.push(SharedKnowledgeEntryInput {
                                path,
                                title,
                                content_markdown: scrubbed,
                            });
                        }
                        if !origin_rel_paths.is_empty() {
                            match crate::self_inspection::compute_origin_paths_digest_from_builtin_git(
                                git_svc,
                                upstream_ws_id,
                                head_sha,
                                &origin_rel_paths,
                            )
                            .await
                            {
                                Ok(Some(d)) => origin_content_digest = d,
                                Ok(None) => {}
                                Err(err) => {
                                    tracing::warn!(
                                        workspace_id = %upstream_ws_id,
                                        error = %err,
                                        "failed computing origin_content_digest for promoted export pack candidate"
                                    );
                                }
                            }
                        }
                    }
                    if entries.is_empty() {
                        let fallback_md =
                            format!("# Promoted Export: {upstream_ws_id}\n\n{}\n", f.summary);
                        total_bytes = fallback_md.len();
                        entries.push(SharedKnowledgeEntryInput {
                            path: "README.md".into(),
                            title: format!("Export from {upstream_ws_id}"),
                            content_markdown: fallback_md,
                        });
                    }
                    let origin_meta = (!origin_rel_paths.is_empty()).then(|| {
                        taskflow_proto::SharedPackOriginMetadata {
                            origin_workspace_id: upstream_ws_id.to_string(),
                            origin_rel_paths,
                            origin_content_digest,
                            synced_at: chrono::Utc::now()
                                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                            sync_mode: settings.origin_default_sync_mode,
                            last_auto_sync_error: None,
                            auto_sync_paused: false,
                        }
                    });
                    let max_total = taskflow_proto::MAX_KNOWLEDGE_PACK_TOTAL_BYTES;
                    let utilization_pct =
                        ((total_bytes as f64 / max_total as f64) * 1000.0).round() / 10.0;
                    let soft_utilization_pct = ((total_bytes as f64
                        / SHARED_PACK_AUTO_PROMOTE_SOFT_BUDGET_BYTES as f64)
                        * 1000.0)
                        .round()
                        / 10.0;
                    let omitted_paths_count = omitted_paths.len();
                    let omitted_paths_sample: Vec<String> =
                        omitted_paths.into_iter().take(12).collect();
                    let slug = format!("export-{}", sanitize_slug_fragment(upstream_ws_id));
                    let create_req = CreateSharedKnowledgePackRequest {
                        slug,
                        name: format!("{} 导出知识包", ws.name),
                        owner_group: Some(ws.owner_group),
                        tags: vec!["promoted-export".into()],
                        description: f.summary.clone(),
                        visibility: taskflow_proto::KnowledgeVisibility::OwnerGroup,
                        allowed_workspace_ids: Vec::new(),
                        entries: entries.clone(),
                        origin_metadata: origin_meta,
                        auto_attach_rules: None,
                    };
                    Some(UpsertPendingProposalInput {
                        fingerprint: format!("si_promote_export:{upstream_ws_id}"),
                        kind: GovernanceKnowledgeProposalKind::SharedPackPromoteFromExport,
                        autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                        target_kind: ProposalTargetKind::KnowledgePack,
                        target_id: upstream_ws_id.to_string(),
                        title: f.title.clone(),
                        summary: f.summary.clone(),
                        diff_json: serde_json::json!({ "create_request": create_req }),
                        affected_workspace_ids: f.affected_workspace_ids.clone(),
                        budget_impact_json: serde_json::json!({
                            "entry_count": entries.len(),
                            "candidate_count": candidate_count,
                            "total_bytes": total_bytes,
                            "soft_budget_bytes": SHARED_PACK_AUTO_PROMOTE_SOFT_BUDGET_BYTES,
                            "max_total_bytes": max_total,
                            "utilization_pct": utilization_pct,
                            "soft_utilization_pct": soft_utilization_pct,
                            "omitted_paths_count": omitted_paths_count,
                        }),
                        reason_evidence_json: serde_json::json!({
                            "source": "SELF_INSPECTION",
                            "finding_code": f.code,
                            "fingerprint": f.finding_fingerprint,
                            "soft_budget_applied": omitted_paths_count > 0,
                            "omitted_paths_sample": omitted_paths_sample,
                        }),
                        base_revision: 0,
                    })
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(inp) = inp_opt {
            match upsert_and_maybe_auto_apply_proposal(repo, git_handle, transport, inp).await {
                Ok(Some(applied)) => {
                    if applied.status == ProposalStatus::AutoApplied
                        && applied.target_kind == ProposalTargetKind::GovernanceProfile
                    {
                        refresh_cached_profile(repo, &mut enabled_profiles, &applied.target_id)
                            .await;
                    }
                    emitted.push(EmittedSelfInspectionProposal {
                        proposal_id: applied.proposal_id,
                        kind: applied.kind.as_str().to_string(),
                        status: applied.status.as_str().to_string(),
                        target_id: applied.target_id,
                        title: applied.title,
                    });
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(
                        finding_code = %f.code,
                        error = %err,
                        "failed emitting proposal from self-inspection finding"
                    );
                }
            }
        }
    }

    // Subsumed rule retirement scan (GovRuleRetireSubsumed).
    for idx in 0..enabled_profiles.len() {
        let pid = enabled_profiles[idx].profile_id.clone();
        refresh_cached_profile(repo, &mut enabled_profiles, &pid).await;
        let prof = enabled_profiles[idx].clone();
        let mut current_rev = prof.revision;
        let mut covered_tags: Vec<(String, String)> = Vec::new();
        for gr in &prof.spec.guard_rules {
            if gr.enforcement == GuardEnforcementMode::Required {
                for tag in &gr.covers_rule_tags {
                    let tl = tag.trim().to_ascii_lowercase();
                    if !tl.is_empty() {
                        covered_tags.push((tl, gr.rule_id.clone()));
                    }
                }
            }
        }
        if covered_tags.is_empty() {
            continue;
        }
        for (section, rules) in [
            ("charter_rules", &prof.spec.charter_rules),
            ("preflight_checklist", &prof.spec.preflight_checklist),
        ] {
            for rule_text in rules {
                let Some((_, by_rule)) = covered_tags
                    .iter()
                    .find(|(tag_low, _)| rule_contains_tag(rule_text, tag_low))
                else {
                    continue;
                };
                let sha12 = &taskflow_proto::compute_sha256_hex(rule_text.as_bytes())[..12];
                let inp = UpsertPendingProposalInput {
                    fingerprint: format!(
                        "gov_retire_subsumed:{}:{section}:{sha12}",
                        prof.profile_id
                    ),
                    kind: GovernanceKnowledgeProposalKind::GovRuleRetireSubsumed,
                    autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                    target_kind: ProposalTargetKind::GovernanceProfile,
                    target_id: prof.profile_id.clone(),
                    title: format!("退役已被门禁 {by_rule} 覆盖的冗余规则（{}）", prof.name),
                    summary: format!(
                        "规则“{}”已被 REQUIRED 门禁 '{by_rule}' 覆盖，建议从 {section} 退役以缩减 T0 占用。",
                        rule_text
                    ),
                    diff_json: serde_json::json!({
                        "section": section,
                        "item": rule_text,
                        "subsumed_by_rule_id": by_rule,
                    }),
                    affected_workspace_ids: Vec::new(),
                    budget_impact_json: serde_json::json!({}),
                    reason_evidence_json: serde_json::json!({
                        "source": "SELF_INSPECTION_SUBSUMED_SCAN",
                        "subsumed_by_rule_id": by_rule,
                    }),
                    base_revision: current_rev,
                };
                match upsert_and_maybe_auto_apply_proposal(repo, git_handle, transport, inp).await {
                    Ok(Some(applied)) => {
                        if applied.status == ProposalStatus::AutoApplied {
                            refresh_cached_profile(repo, &mut enabled_profiles, &pid).await;
                            current_rev = enabled_profiles[idx].revision;
                        }
                        emitted.push(EmittedSelfInspectionProposal {
                            proposal_id: applied.proposal_id,
                            kind: applied.kind.as_str().to_string(),
                            status: applied.status.as_str().to_string(),
                            target_id: applied.target_id,
                            title: applied.title,
                        });
                    }
                    Ok(None) => {}
                    Err(err) => {
                        tracing::warn!(
                            profile_id = %prof.profile_id,
                            error = %err,
                            "failed emitting GovRuleRetireSubsumed proposal"
                        );
                    }
                }
            }
        }
    }

    // Outdated pinned shared binding scan (SharedBindingUnpinUpgrade, mandatory L2).
    for ws_id in inspected_workspace_ids {
        let bindings = match repo.list_workspace_shared_context_bindings(ws_id).await {
            Ok(list) => list,
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws_id,
                    error = %err,
                    "failed listing shared bindings during unpin scan; skipping workspace"
                );
                continue;
            }
        };
        for b in bindings {
            let alias_low = b.alias.to_ascii_lowercase();
            let inp_opt = match b.source {
                taskflow_proto::SharedContextBindingSource::KnowledgePack {
                    pack_id,
                    version_mode: SharedVersionMode::PinnedRevision,
                    pinned_revision: Some(pinned),
                } => match repo.get_shared_knowledge_pack(&pack_id).await {
                    Ok(Some(pack)) if pack.revision.saturating_sub(pinned) >= 2 => {
                        Some(UpsertPendingProposalInput {
                            fingerprint: format!("shared_unpin:{ws_id}:{alias_low}"),
                            kind: GovernanceKnowledgeProposalKind::SharedBindingUnpinUpgrade,
                            autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                            target_kind: ProposalTargetKind::WorkspaceBinding,
                            target_id: ws_id.clone(),
                            title: format!("升级过期锁版共享知识包 '{}' ({})", b.alias, ws_id),
                            summary: format!(
                                "绑定 '{}' 锁定在 r{pinned}，知识包 '{}' 最新已至 r{}。",
                                b.alias, pack.slug, pack.revision
                            ),
                            diff_json: serde_json::json!({
                                "alias": b.alias,
                                "pack_id": pack_id,
                                "pinned_revision": pinned,
                                "latest_revision": pack.revision,
                            }),
                            affected_workspace_ids: vec![ws_id.clone()],
                            budget_impact_json: serde_json::json!({}),
                            reason_evidence_json: serde_json::json!({
                                "source": "SELF_INSPECTION_UNPIN_SCAN",
                            }),
                            base_revision: 0,
                        })
                    }
                    Ok(_) => None,
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %ws_id,
                            pack_id = %pack_id,
                            error = %err,
                            "failed reading shared knowledge pack during unpin scan"
                        );
                        None
                    }
                },
                taskflow_proto::SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id,
                    version_mode: SharedVersionMode::PinnedCommit,
                    pinned_commit_sha: Some(pin_sha),
                    ..
                } => match repo.get_workspace(&source_workspace_id).await {
                    Ok(src_ws)
                        if src_ws
                            .head_commit_sha
                            .as_deref()
                            .is_some_and(|h| h != pin_sha) =>
                    {
                        let head_sha = src_ws.head_commit_sha.unwrap_or_default();
                        Some(UpsertPendingProposalInput {
                            fingerprint: format!("shared_unpin:{ws_id}:{alias_low}"),
                            kind: GovernanceKnowledgeProposalKind::SharedBindingUnpinUpgrade,
                            autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                            target_kind: ProposalTargetKind::WorkspaceBinding,
                            target_id: ws_id.clone(),
                            title: format!("升级过期锁版工作区导出 '{}' ({})", b.alias, ws_id),
                            summary: format!(
                                "绑定 '{}' 锁定在 {}，上游工作区 {} 最新提交为 {}。",
                                b.alias,
                                &pin_sha[..pin_sha.len().min(7)],
                                source_workspace_id,
                                &head_sha[..head_sha.len().min(7)]
                            ),
                            diff_json: serde_json::json!({
                                "alias": b.alias,
                                "source_workspace_id": source_workspace_id,
                                "pinned_commit_sha": pin_sha,
                                "latest_commit_sha": head_sha,
                            }),
                            affected_workspace_ids: vec![ws_id.clone()],
                            budget_impact_json: serde_json::json!({}),
                            reason_evidence_json: serde_json::json!({
                                "source": "SELF_INSPECTION_UNPIN_SCAN",
                            }),
                            base_revision: 0,
                        })
                    }
                    Ok(_) | Err(TaskFlowError::NotFound(_)) => None,
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %ws_id,
                            source_workspace_id = %source_workspace_id,
                            error = %err,
                            "failed reading source workspace during unpin scan"
                        );
                        None
                    }
                },
                _ => None,
            };
            if let Some(inp) = inp_opt {
                match upsert_and_maybe_auto_apply_proposal(repo, git_handle, transport, inp).await {
                    Ok(Some(applied)) => {
                        emitted.push(EmittedSelfInspectionProposal {
                            proposal_id: applied.proposal_id,
                            kind: applied.kind.as_str().to_string(),
                            status: applied.status.as_str().to_string(),
                            target_id: applied.target_id,
                            title: applied.title,
                        });
                    }
                    Ok(None) => {}
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %ws_id,
                            error = %err,
                            "failed emitting SharedBindingUnpinUpgrade proposal"
                        );
                    }
                }
            }
        }
    }
    emitted
}

pub(crate) async fn list_proposals_http(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Query(q): Query<ListProposalsQuery>,
) -> Result<Json<ListProposalsResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let status = q.status.as_deref().and_then(ProposalStatus::parse);
    let kind = q
        .kind
        .as_deref()
        .and_then(GovernanceKnowledgeProposalKind::parse);
    let resp = lease
        .list_governance_knowledge_proposals(
            status,
            kind,
            q.target_id.as_deref(),
            q.workspace_id.as_deref(),
            q.limit.unwrap_or(50),
            q.offset.unwrap_or(0),
        )
        .await?;
    Ok(Json(resp))
}

pub(crate) async fn get_proposal_http(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(proposal_id): Path<String>,
) -> Result<Json<GovernanceKnowledgeProposal>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let p = lease
        .get_governance_knowledge_proposal(&proposal_id)
        .await?
        .ok_or_else(|| TaskFlowError::NotFound(format!("proposal '{proposal_id}' not found")))?;
    Ok(Json(p))
}

pub(crate) async fn dry_run_proposal_http(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(proposal_id): Path<String>,
    body: Option<Json<ApplyProposalRequest>>,
) -> Result<Json<ProposalDryRunResult>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let p = lease
        .get_governance_knowledge_proposal(&proposal_id)
        .await?
        .ok_or_else(|| TaskFlowError::NotFound(format!("proposal '{proposal_id}' not found")))?;
    let res =
        dry_run_proposal(&lease, Some(&s.git_handle), &p, body.as_ref().map(|b| &b.0)).await?;
    Ok(Json(res))
}

pub(crate) async fn apply_proposal_http(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(proposal_id): Path<String>,
    body: Option<Json<ApplyProposalRequest>>,
) -> Result<Json<GovernanceKnowledgeProposal>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let updated = apply_proposal(
        &lease,
        Some(&s.git_handle),
        &s.transport,
        &proposal_id,
        body.as_ref().map(|b| &b.0),
    )
    .await?;
    Ok(Json(updated))
}

pub(crate) async fn reject_proposal_http(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(proposal_id): Path<String>,
    body: Option<Json<RejectProposalRequest>>,
) -> Result<Json<GovernanceKnowledgeProposal>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let _guard = proposal_op_mutex().lock().await;
    let updated = lease
        .mark_proposal_rejected(&proposal_id, req.cooldown_hours, req.reason.as_deref())
        .await?
        .ok_or_else(|| {
            TaskFlowError::Conflict(format!("proposal '{proposal_id}' not found or not PENDING"))
        })?;
    Ok(Json(updated))
}

pub(crate) async fn rollback_proposal_http(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(proposal_id): Path<String>,
) -> Result<Json<GovernanceKnowledgeProposal>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let updated =
        rollback_proposal(&lease, Some(&s.git_handle), &s.transport, &proposal_id).await?;
    Ok(Json(updated))
}

pub(crate) async fn get_automation_settings_http(
    State(s): State<HttpState>,
    headers: HeaderMap,
) -> Result<Json<AutomationPolicySettings>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.get_automation_policy_settings().await?))
}

pub(crate) async fn put_automation_settings_http(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Json(req): Json<UpdateAutomationPolicySettingsRequest>,
) -> Result<Json<AutomationPolicySettings>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    Ok(Json(lease.update_automation_policy_settings(&req).await?))
}

#[allow(dead_code)]
fn _keep_sync_health_import(_: SharedBindingSyncHealth) {}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{CreateWorkspaceRequest, GitRepoSource};

    #[tokio::test]
    async fn rcy_055e_f08_corrupt_snapshot_fails_closed_and_preserves_bindings() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo.create_workspace(
            CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: Some("WS-F08-RB".into()),
                name: "WS F08".into(),
                work_dir: None,
                owner_group: "core".into(),
                common_goal: "test".into(),
                retention_policy: Default::default(),
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "master".into(),
                },
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                priority: Default::default(),
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                process_data_store: None,
                seed_files: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                auto_review_override: None,
                context_manifest: None,
                governance_bindings: vec![],
                resource_bindings: vec![],
            },
            None,
        )
        .await
        .unwrap();
        let pack = repo
            .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
                slug: "f08-keep-pack".into(),
                name: "F08 Keep".into(),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: taskflow_proto::KnowledgeVisibility::AllWorkspaces,
                allowed_workspace_ids: vec![],
                entries: vec![SharedKnowledgeEntryInput {
                    path: "a.md".into(),
                    title: "A".into(),
                    content_markdown: "# A".into(),
                }],
                origin_metadata: None,
                auto_attach_rules: None,
            })
            .await
            .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-F08-RB",
            &[WorkspaceSharedContextBindingInput {
                alias: "keep".into(),
                source: taskflow_proto::SharedContextBindingSource::KnowledgePack {
                    pack_id: pack.pack_id.clone(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_revision: None,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();
        let (prop, _) = repo
            .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
                fingerprint: "f08-corrupt-fp".into(),
                kind: GovernanceKnowledgeProposalKind::SharedBindingColdCleanup,
                autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                target_kind: ProposalTargetKind::WorkspaceBinding,
                target_id: "WS-F08-RB".into(),
                title: "F08 corrupt".into(),
                summary: "corrupt snapshot".into(),
                diff_json: serde_json::json!({}),
                affected_workspace_ids: vec!["WS-F08-RB".into()],
                budget_impact_json: serde_json::json!({}),
                reason_evidence_json: serde_json::json!({}),
                base_revision: 0,
            })
            .await
            .unwrap()
            .unwrap();

        let err = restore_proposal_snapshot_db(
            &repo,
            &prop,
            &serde_json::json!({
                "kind": "WORKSPACE_SHARED_BINDINGS",
                "workspace_id": "WS-F08-RB",
                "bindings": "not-an-array"
            }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, TaskFlowError::Internal(_)));

        let err_missing = restore_proposal_snapshot_db(
            &repo,
            &prop,
            &serde_json::json!({
                "kind": "WORKSPACE_SHARED_BINDINGS",
                "workspace_id": "WS-F08-RB"
            }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err_missing, TaskFlowError::Internal(_)));

        let err_pack_id = restore_proposal_snapshot_db(
            &repo,
            &prop,
            &serde_json::json!({
                "kind": "CREATED_KNOWLEDGE_PACK",
                "pack_id": ""
            }),
        )
        .await
        .unwrap_err();
        assert!(matches!(err_pack_id, TaskFlowError::Internal(_)));

        let still = repo
            .list_workspace_shared_context_bindings("WS-F08-RB")
            .await
            .unwrap();
        assert_eq!(still.len(), 1);
        assert_eq!(still[0].alias, "keep");
    }

    #[tokio::test]
    async fn v221_all_nine_proposal_producers_and_l1_auto_apply_work() {
        use taskflow_proto::{
            AutonomyLevel, CreateGovernanceProfileRequest, GovernanceGuardRule,
            GovernanceProfileCategory, GovernanceVersionMode, GuardCwdScope,
            SelfInspectionDimension, SelfInspectionSeverity, UpdateWorkspaceContextExportRequest,
            WorkspaceExportVisibility, WorkspaceGovernanceBindingInput,
        };
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected(String::new());

        // Enable L1 auto-apply ONLY for GovRuleMarkerFix; mandatory L2 must stay clamped.
        let mut overrides = std::collections::BTreeMap::new();
        overrides.insert(
            "GOV_RULE_MARKER_FIX".to_string(),
            AutonomyLevel::L1AutoVerifiedRollbackable,
        );
        repo.update_automation_policy_settings(&UpdateAutomationPolicySettingsRequest {
            kind_autonomy_overrides: overrides,
            ..Default::default()
        })
        .await
        .unwrap();

        let prof = repo
            .create_governance_profile(CreateGovernanceProfileRequest {
                slug: "prod-scan-prof".into(),
                name: "Producer Scan Profile".into(),
                category: GovernanceProfileCategory::Stack,
                owner_group: "core".into(),
                tags: vec![],
                description: String::new(),
                enabled: true,
                spec: GovernanceProfileSpec {
                    p0_invariants: vec![],
                    charter_rules: vec!["Run formatter [tag:rust-fmt] before commit".into()],
                    preflight_checklist: vec![],
                    guard_rules: vec![GovernanceGuardRule {
                        rule_id: "g-cargo".into(),
                        name: "Cargo fmt".into(),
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
                        covers_rule_tags: vec!["rust-fmt".into()],
                    }],
                    playbook_markdown: String::new(),
                    review_policy: Default::default(),
                },
                auto_attach_rules: None,
            })
            .await
            .unwrap();

        let mk_ws = |id: &str| CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some(id.into()),
            name: id.into(),
            work_dir: None,
            owner_group: "core".into(),
            common_goal: "test".into(),
            retention_policy: Default::default(),
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: Default::default(),
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            process_data_store: None,
            seed_files: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            auto_review_override: None,
            context_manifest: None,
            governance_bindings: vec![],
            resource_bindings: vec![],
        };
        repo.create_workspace(mk_ws("WS-PROD-UP"), None)
            .await
            .unwrap();
        repo.create_workspace(mk_ws("WS-PROD-DN"), None)
            .await
            .unwrap();
        repo.upsert_workspace_context_export(
            "WS-PROD-UP",
            UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: WorkspaceExportVisibility::OwnerGroup,
                export_globs: vec!["docs/**".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let pack = repo
            .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
                slug: "pinned-old-pack".into(),
                name: "Pinned Old Pack".into(),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: taskflow_proto::KnowledgeVisibility::AllWorkspaces,
                allowed_workspace_ids: vec![],
                entries: vec![SharedKnowledgeEntryInput {
                    path: "a.md".into(),
                    title: "A".into(),
                    content_markdown: "# v1".into(),
                }],
                origin_metadata: None,
                auto_attach_rules: None,
            })
            .await
            .unwrap();
        // Bump pack to r3 so pinned r1 lags by 2 revisions.
        for v in ["v2", "v3"] {
            repo.update_shared_knowledge_pack(
                &pack.pack_id,
                UpdateSharedKnowledgePackRequest {
                    entries: Some(vec![SharedKnowledgeEntryInput {
                        path: "a.md".into(),
                        title: "A".into(),
                        content_markdown: format!("# {v}"),
                    }]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        repo.put_workspace_governance_bindings(
            "WS-PROD-DN",
            &[WorkspaceGovernanceBindingInput {
                profile_id: prof.profile_id.clone(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 0,
            }],
        )
        .await
        .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-PROD-DN",
            &[WorkspaceSharedContextBindingInput {
                alias: "pinpack".into(),
                source: taskflow_proto::SharedContextBindingSource::KnowledgePack {
                    pack_id: pack.pack_id.clone(),
                    version_mode: SharedVersionMode::PinnedRevision,
                    pinned_revision: Some(1),
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();

        let mk_finding = |code: &str, fp: &str, ws_ids: Vec<&str>, evidence: serde_json::Value| {
            SelfInspectionFinding {
                finding_fingerprint: fp.into(),
                dimension: SelfInspectionDimension::Governance,
                code: code.into(),
                severity: SelfInspectionSeverity::P2,
                title: format!("Title {code}"),
                summary: format!("Summary {code}"),
                affected_workspace_ids: ws_ids.into_iter().map(str::to_string).collect(),
                occurrences: 3,
                classification: None,
                confidence: None,
                evidence_refs: vec![],
                recommended_action: Some("MONITOR".into()),
                evidence,
                status: taskflow_proto::SelfInspectionFindingStatus::default(),
                snoozed_until: None,
                note: None,
                linked_draft_id: None,
                linked_todo_id: None,
                reopened_from_draft_id: None,
                occurrence_count: 3,
            }
        };
        let findings = vec![
            mk_finding(
                "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED",
                "fp-marker",
                vec!["WS-PROD-DN"],
                serde_json::json!({ "rule_id": "g-cargo" }),
            ),
            mk_finding(
                "RECURRING_REVIEW_FINDING_TO_CHARTER",
                "fp-rec",
                vec!["WS-PROD-DN"],
                serde_json::json!({ "pattern": "SECURITY|check auth header" }),
            ),
            mk_finding(
                "HIGH_CONSUMPTION_EXPORT_PACK_CANDIDATE",
                "fp-promo",
                vec!["WS-PROD-UP"],
                serde_json::json!({}),
            ),
            mk_finding(
                "SHARED_BINDING_ZERO_HIT_ZOMBIE",
                "fp-zombie",
                vec!["WS-PROD-DN"],
                serde_json::json!({ "alias": "pinpack" }),
            ),
        ];

        emit_proposals_from_self_inspection_findings(
            &repo,
            None,
            Some(&transport),
            &["WS-PROD-DN".to_string()],
            &findings,
        )
        .await;

        let all = repo
            .list_governance_knowledge_proposals(None, None, None, None, 50, 0)
            .await
            .unwrap();
        let find_kind = |k: GovernanceKnowledgeProposalKind| {
            all.proposals
                .iter()
                .find(|p| p.kind == k)
                .unwrap_or_else(|| panic!("missing proposal kind {k:?} in {:?}", all.proposals))
        };

        // L1 override auto-applied GovRuleMarkerFix with rollback snapshot!
        let marker_p = find_kind(GovernanceKnowledgeProposalKind::GovRuleMarkerFix);
        assert_eq!(marker_p.status, ProposalStatus::AutoApplied);
        assert!(marker_p.rollback_snapshot_json.is_some());
        let updated_prof = repo
            .get_governance_profile_detail(&prof.profile_id)
            .await
            .unwrap()
            .unwrap()
            .profile;
        assert!(
            updated_prof.spec.guard_rules[0]
                .repo_marker_files
                .iter()
                .any(|m| m == "Cargo.toml")
        );

        // Remaining kinds stay PENDING (L2) and carry fresh base_revision matching post-L1 profile rev.
        let merge_p = find_kind(GovernanceKnowledgeProposalKind::GovRuleMergeOrAdd);
        assert_eq!(merge_p.status, ProposalStatus::Pending);
        assert_eq!(merge_p.target_id, prof.profile_id);
        assert_eq!(merge_p.base_revision, updated_prof.revision);
        let merge_dry = dry_run_proposal(&repo, None, merge_p, None).await.unwrap();
        assert!(
            merge_dry.ok && !merge_dry.conflict,
            "expected same-round GovRuleMergeOrAdd dry-run clean, got {merge_dry:?}"
        );
        let retire_p = find_kind(GovernanceKnowledgeProposalKind::GovRuleRetireSubsumed);
        assert_eq!(retire_p.status, ProposalStatus::Pending);
        assert_eq!(retire_p.target_id, prof.profile_id);
        assert_eq!(retire_p.base_revision, updated_prof.revision);
        let retire_dry = dry_run_proposal(&repo, None, retire_p, None).await.unwrap();
        assert!(
            retire_dry.ok && !retire_dry.conflict,
            "expected same-round GovRuleRetireSubsumed dry-run clean, got {retire_dry:?}"
        );
        assert_eq!(
            find_kind(GovernanceKnowledgeProposalKind::SharedPackPromoteFromExport).status,
            ProposalStatus::Pending
        );
        assert_eq!(
            find_kind(GovernanceKnowledgeProposalKind::SharedBindingUnpinUpgrade).status,
            ProposalStatus::Pending
        );
        assert_eq!(
            find_kind(GovernanceKnowledgeProposalKind::SharedBindingColdCleanup).status,
            ProposalStatus::Pending
        );

        // Mandatory L2 clamp: P0 GovRuleMergeOrAdd can never downgrade to L1.
        let p0_inp = UpsertPendingProposalInput {
            fingerprint: "clamp-p0".into(),
            kind: GovernanceKnowledgeProposalKind::GovRuleMergeOrAdd,
            autonomy_level: AutonomyLevel::L1AutoVerifiedRollbackable,
            target_kind: ProposalTargetKind::GovernanceProfile,
            target_id: prof.profile_id.clone(),
            title: "P0 clamp".into(),
            summary: "must clamp to L2".into(),
            diff_json: serde_json::json!({ "section": "p0_invariants", "item": "Rule" }),
            affected_workspace_ids: vec![],
            budget_impact_json: serde_json::json!({}),
            reason_evidence_json: serde_json::json!({}),
            base_revision: 1,
        };
        let settings = repo.get_automation_policy_settings().await.unwrap();
        assert_eq!(
            resolve_effective_proposal_autonomy(&settings, &p0_inp),
            AutonomyLevel::L2HumanApprovalRequired
        );
    }

    #[tokio::test]
    async fn rcy_90bb_f05_fail_closed_and_auto_apply_forces_advisory() {
        use taskflow_proto::{CreateGovernanceProfileRequest, GovernanceProfileCategory};
        let tmp = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite://{}", tmp.path().join("f05.db").display());
        let repo = TaskFlowRepo::connect(&db_url).await.unwrap();
        let transport = AgentTransport::disconnected(String::new());
        let ws = taskflow_proto::CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-F05-UNIT".into()),
            name: "F05 Unit".into(),
            work_dir: None,
            owner_group: "core".into(),
            common_goal: "f05".into(),
            retention_policy: Default::default(),
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: Default::default(),
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            process_data_store: None,
            seed_files: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            auto_review_override: None,
            context_manifest: None,
            governance_bindings: vec![],
            resource_bindings: vec![],
        };
        repo.create_workspace(ws, None).await.unwrap();
        let prof = repo
            .create_governance_profile(CreateGovernanceProfileRequest {
                slug: "f05-req-clamp".into(),
                name: "F05 Req Clamp".into(),
                category: GovernanceProfileCategory::Stack,
                owner_group: "core".into(),
                tags: vec![],
                description: String::new(),
                enabled: true,
                spec: GovernanceProfileSpec {
                    guard_rules: vec![taskflow_proto::GovernanceGuardRule {
                        rule_id: "g-req".into(),
                        name: "Required Guard".into(),
                        file_globs: vec!["**/*.rs".into()],
                        cwd_scope: taskflow_proto::GuardCwdScope::Workspace,
                        repo_selector: None,
                        repo_marker_files: vec![],
                        command: "cargo check".into(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 60,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: vec![],
                    }],
                    ..Default::default()
                },
                auto_attach_rules: None,
            })
            .await
            .unwrap();

        // 1) AutoApplied ALWAYS clamps REQUIRED guard to ADVISORY even if diff_json sets REQUIRED.
        let (prop_clamp, _) = repo
            .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
                fingerprint: "f05-auto-clamp".into(),
                kind: GovernanceKnowledgeProposalKind::GovAutoBindWorkspace,
                autonomy_level: taskflow_proto::AutonomyLevel::L1AutoVerifiedRollbackable,
                target_kind: ProposalTargetKind::WorkspaceBinding,
                target_id: "WS-F05-UNIT".into(),
                title: "Auto bind clamp".into(),
                summary: "must force ADVISORY".into(),
                diff_json: serde_json::json!({
                    "profile_id": prof.profile_id,
                    "enforcement": "REQUIRED"
                }),
                affected_workspace_ids: vec!["WS-F05-UNIT".into()],
                budget_impact_json: serde_json::json!({}),
                reason_evidence_json: serde_json::json!({}),
                base_revision: 0,
            })
            .await
            .unwrap()
            .unwrap();
        let applied = apply_proposal_with_status(
            &repo,
            None,
            &transport,
            &prop_clamp.proposal_id,
            None,
            ProposalStatus::AutoApplied,
        )
        .await
        .unwrap();
        assert_eq!(applied.status, ProposalStatus::AutoApplied);
        let gov = repo.get_workspace_governance("WS-F05-UNIT").await.unwrap();
        assert_eq!(gov.bindings.len(), 1);
        assert_eq!(
            gov.bindings[0].guard_overrides[0].enforcement,
            Some(GuardEnforcementMode::Advisory)
        );

        // 2) Missing governance profile fails closed (NotFound) and writes zero bindings.
        let (prop_missing, _) = repo
            .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
                fingerprint: "f05-missing-prof".into(),
                kind: GovernanceKnowledgeProposalKind::GovAutoBindWorkspace,
                autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                target_kind: ProposalTargetKind::WorkspaceBinding,
                target_id: "WS-F05-UNIT".into(),
                title: "Missing profile".into(),
                summary: "must fail closed".into(),
                diff_json: serde_json::json!({
                    "profile_id": "gp-does-not-exist",
                    "enforcement": "ADVISORY"
                }),
                affected_workspace_ids: vec!["WS-F05-UNIT".into()],
                budget_impact_json: serde_json::json!({}),
                reason_evidence_json: serde_json::json!({}),
                base_revision: 0,
            })
            .await
            .unwrap()
            .unwrap();
        let dry_missing = dry_run_proposal(&repo, None, &prop_missing, None)
            .await
            .unwrap();
        assert!(
            !dry_missing.ok && dry_missing.errors.iter().any(|e| e.contains("not found")),
            "expected dry_run_proposal to fail closed for missing profile, got {dry_missing:?}"
        );
        let err = apply_workspace_binding_proposal_db(&repo, &prop_missing, true)
            .await
            .unwrap_err();
        assert!(
            matches!(err, TaskFlowError::NotFound(_)),
            "expected NotFound for missing profile, got {err:?}"
        );
        let gov_after = repo.get_workspace_governance("WS-F05-UNIT").await.unwrap();
        assert_eq!(gov_after.bindings.len(), 1);
    }

    #[tokio::test]
    async fn rcy_90bb_f02_multi_retire_l1_and_builtin_git_promote_digest() {
        use taskflow_proto::{
            AutonomyLevel, CommitReason, CreateGovernanceProfileRequest, GovernanceGuardRule,
            GovernanceProfileCategory, GuardCwdScope, SelfInspectionDimension,
            SelfInspectionSeverity, UpdateWorkspaceContextExportRequest, WorkspaceExportVisibility,
        };
        let tmp = tempfile::tempdir().unwrap();
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected(String::new());
        let git_svc = BuiltinGitService::new(crate::BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            keep_recent_epochs: 1,
            default_token_ttl_secs: 600,
            ..Default::default()
        })
        .unwrap();

        let mut overrides = std::collections::BTreeMap::new();
        overrides.insert(
            "GOV_RULE_RETIRE_SUBSUMED".to_string(),
            AutonomyLevel::L1AutoVerifiedRollbackable,
        );
        repo.update_automation_policy_settings(&UpdateAutomationPolicySettingsRequest {
            kind_autonomy_overrides: overrides,
            ..Default::default()
        })
        .await
        .unwrap();

        let prof = repo
            .create_governance_profile(CreateGovernanceProfileRequest {
                slug: "multi-retire-prof".into(),
                name: "Multi Retire Profile".into(),
                category: GovernanceProfileCategory::Stack,
                owner_group: "core".into(),
                tags: vec![],
                description: String::new(),
                enabled: true,
                spec: GovernanceProfileSpec {
                    p0_invariants: vec![],
                    charter_rules: vec![
                        "Run formatter [tag:rust-fmt] before commit".into(),
                        "Run clippy [tag:rust-clippy] before commit".into(),
                    ],
                    preflight_checklist: vec![],
                    guard_rules: vec![
                        GovernanceGuardRule {
                            rule_id: "g-fmt".into(),
                            name: "Fmt".into(),
                            file_globs: vec!["**/*.rs".into()],
                            cwd_scope: GuardCwdScope::DataRepo,
                            repo_selector: None,
                            repo_marker_files: vec!["Cargo.toml".into()],
                            command: "cargo fmt --check".into(),
                            enforcement: GuardEnforcementMode::Required,
                            auto_run: true,
                            timeout_secs: 60,
                            platforms: vec![],
                            required_tools: vec![],
                            covers_rule_tags: vec!["rust-fmt".into()],
                        },
                        GovernanceGuardRule {
                            rule_id: "g-clippy".into(),
                            name: "Clippy".into(),
                            file_globs: vec!["**/*.rs".into()],
                            cwd_scope: GuardCwdScope::DataRepo,
                            repo_selector: None,
                            repo_marker_files: vec!["Cargo.toml".into()],
                            command: "cargo clippy -- -D warnings".into(),
                            enforcement: GuardEnforcementMode::Required,
                            auto_run: true,
                            timeout_secs: 60,
                            platforms: vec![],
                            required_tools: vec![],
                            covers_rule_tags: vec!["rust-clippy".into()],
                        },
                    ],
                    playbook_markdown: String::new(),
                    review_policy: Default::default(),
                },
                auto_attach_rules: None,
            })
            .await
            .unwrap();

        repo.create_workspace(
            CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: Some("WS-F02-GIT".into()),
                name: "F02 Git".into(),
                work_dir: None,
                owner_group: "core".into(),
                common_goal: "f02".into(),
                retention_policy: Default::default(),
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "master".into(),
                },
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                priority: Default::default(),
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                process_data_store: None,
                seed_files: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                auto_review_override: None,
                context_manifest: None,
                governance_bindings: vec![],
                resource_bindings: vec![],
            },
            None,
        )
        .await
        .unwrap();
        repo.upsert_workspace_context_export(
            "WS-F02-GIT",
            UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: WorkspaceExportVisibility::OwnerGroup,
                export_globs: vec!["docs/**".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        git_svc.ensure_repo("WS-F02-GIT").await.unwrap();
        let c1 = git_svc
            .commit_workspace_files(
                "WS-F02-GIT",
                "master",
                None,
                0,
                1,
                "goal",
                &taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                &[taskflow_proto::WorkspaceSeedFile {
                    path: "docs/api.md".into(),
                    content: "# API\nv1".into(),
                }],
                &[],
                "seed api",
            )
            .await
            .unwrap();
        repo.record_control_context_commit(
            "WS-F02-GIT",
            0,
            1,
            "master",
            &c1.commit_sha,
            &"b".repeat(64),
            CommitReason::Init,
        )
        .await
        .unwrap();

        let expected_digest = crate::self_inspection::compute_origin_paths_digest_from_builtin_git(
            &git_svc,
            "WS-F02-GIT",
            &c1.commit_sha,
            &["docs/api.md".to_string()],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(expected_digest.len(), 16);

        let promo_finding = SelfInspectionFinding {
            finding_fingerprint: "fp-f02-git-promo".into(),
            dimension: SelfInspectionDimension::Governance,
            code: "HIGH_CONSUMPTION_EXPORT_PACK_CANDIDATE".into(),
            severity: SelfInspectionSeverity::P2,
            title: "Promote WS-F02-GIT".into(),
            summary: "high consumption export".into(),
            affected_workspace_ids: vec!["WS-F02-GIT".into()],
            occurrences: 3,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: Some("MONITOR".into()),
            evidence: serde_json::json!({}),
            status: taskflow_proto::SelfInspectionFindingStatus::default(),
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 3,
        };

        emit_proposals_from_self_inspection_findings_inner(
            &repo,
            Some(&git_svc),
            None,
            Some(&transport),
            &[],
            &[promo_finding],
        )
        .await;

        let all = repo
            .list_governance_knowledge_proposals(None, None, None, None, 50, 0)
            .await
            .unwrap();
        let retired: Vec<_> = all
            .proposals
            .iter()
            .filter(|p| p.kind == GovernanceKnowledgeProposalKind::GovRuleRetireSubsumed)
            .collect();
        assert_eq!(
            retired.len(),
            2,
            "expected 2 GovRuleRetireSubsumed proposals, got {retired:?}"
        );
        assert!(
            retired
                .iter()
                .all(|p| p.status == ProposalStatus::AutoApplied),
            "expected both GovRuleRetireSubsumed proposals AUTO_APPLIED without 409, got {retired:?}"
        );
        let updated_prof = repo
            .get_governance_profile_detail(&prof.profile_id)
            .await
            .unwrap()
            .unwrap()
            .profile;
        assert_eq!(updated_prof.revision, 3);
        assert!(updated_prof.spec.charter_rules.is_empty());

        let promo = all
            .proposals
            .iter()
            .find(|p| p.kind == GovernanceKnowledgeProposalKind::SharedPackPromoteFromExport)
            .unwrap();
        let promo_digest = promo
            .diff_json
            .pointer("/create_request/origin_metadata/origin_content_digest")
            .and_then(serde_json::Value::as_str)
            .unwrap();
        assert_eq!(promo_digest, expected_digest);
    }

    #[tokio::test]
    async fn shared_binding_auto_attach_validates_export_visibility_and_self_heals_stale_pending() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected(String::new());
        let mk_ws = |id: &str, name: &str, owner: &str, work_dir: &str| CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some(id.into()),
            name: name.into(),
            owner_group: owner.into(),
            common_goal: "test".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some(work_dir.into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        };
        repo.create_workspace(
            mk_ws(
                "WS-OWNER",
                "magicDataHub模块开发和管理",
                "team-a",
                "WS-OWNER",
            ),
            None,
        )
        .await
        .unwrap();
        repo.create_workspace(
            mk_ws("WS-CONS", "Magic Platform", "team-b", "magic-platform"),
            None,
        )
        .await
        .unwrap();

        // Pre-seed a stale PENDING SharedBindingAutoAttach proposal while owner export is DISABLED.
        let stale_inp = UpsertPendingProposalInput {
            fingerprint: "si_repo_silo:WS-CONS:WS-OWNER".into(),
            kind: GovernanceKnowledgeProposalKind::SharedBindingAutoAttach,
            autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::WorkspaceBinding,
            target_id: "WS-CONS".into(),
            title: "stale".into(),
            summary: "stale".into(),
            diff_json: serde_json::json!({
                "action": "ATTACH_WORKSPACE_EXPORT",
                "binding": {
                    "alias": "ws-owner",
                    "source": {
                        "kind": "WORKSPACE_EXPORT",
                        "source_workspace_id": "WS-OWNER",
                        "version_mode": "FOLLOW_LATEST",
                        "include_delivery_summary": true
                    },
                    "match_keywords": [],
                    "sort_order": 0
                }
            }),
            affected_workspace_ids: vec!["WS-CONS".into(), "WS-OWNER".into()],
            budget_impact_json: serde_json::json!({}),
            reason_evidence_json: serde_json::json!({ "source": "SELF_INSPECTION" }),
            base_revision: 0,
        };
        let (stale_prop, _) = repo
            .upsert_pending_governance_knowledge_proposal(&stale_inp)
            .await
            .unwrap()
            .unwrap();

        // dry_run MUST reject disabled upstream export.
        let dry_disabled = dry_run_proposal(&repo, None, &stale_prop, None)
            .await
            .unwrap();
        assert!(!dry_disabled.ok);
        assert!(
            dry_disabled
                .errors
                .iter()
                .any(|e| e.contains("SHARED_CONTEXT_ACCESS_DENIED"))
        );

        // dry_run MUST reject self-binding and invalid alias.
        let mut self_prop = stale_prop.clone();
        self_prop.diff_json["binding"]["source"]["source_workspace_id"] =
            serde_json::json!("WS-CONS");
        assert!(
            !dry_run_proposal(&repo, None, &self_prop, None)
                .await
                .unwrap()
                .ok
        );
        let mut bad_alias = stale_prop.clone();
        bad_alias.diff_json["binding"]["alias"] = serde_json::json!("bad/alias");
        assert!(
            !dry_run_proposal(&repo, None, &bad_alias, None)
                .await
                .unwrap()
                .ok
        );

        // Emit while export is disabled: emits 0 and auto-expires stale PENDING with no cooldown.
        let silo_finding = SelfInspectionFinding {
            finding_fingerprint: "fp-silo".into(),
            dimension: taskflow_proto::SelfInspectionDimension::Knowledge,
            code: "SHARED_REPO_CONTEXT_SILO".into(),
            severity: taskflow_proto::SelfInspectionSeverity::P2,
            title: "silo".into(),
            summary: "silo".into(),
            affected_workspace_ids: vec!["WS-CONS".into(), "WS-OWNER".into()],
            occurrences: 1,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: Some("OPEN_SHARED_CONTEXT".into()),
            evidence: serde_json::json!({
                "consumer_ws_id": "WS-CONS",
                "owner_ws_id": "WS-OWNER",
                "shared_repo_urls": ["github.com/muidea/magicdatahub"]
            }),
            status: taskflow_proto::SelfInspectionFindingStatus::default(),
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 1,
        };
        let emitted_none = emit_proposals_from_self_inspection_findings_inner(
            &repo,
            None,
            None,
            Some(&transport),
            &["WS-CONS".into()],
            std::slice::from_ref(&silo_finding),
        )
        .await;
        assert!(emitted_none.is_empty());
        let expired = repo
            .get_governance_knowledge_proposal(&stale_prop.proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(expired.status, ProposalStatus::Rejected);
        assert!(expired.cooldown_until.is_none());

        // Enable export for EXPLICIT_WORKSPACES WITHOUT WS-CONS -> dry_run fails and emits 0.
        repo.upsert_workspace_context_export(
            "WS-OWNER",
            taskflow_proto::UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: taskflow_proto::WorkspaceExportVisibility::ExplicitWorkspaces,
                allowed_consumer_workspace_ids: vec!["WS-OTHER".into()],
                export_globs: vec!["artifacts/*.md".into()],
                exclude_globs: vec![],
                include_delivery_summary: true,
                summary_max_entries: 5,
                data_repo_exports: vec![],
            },
        )
        .await
        .unwrap();
        let dry_unauth = dry_run_proposal(&repo, None, &stale_prop, None)
            .await
            .unwrap();
        assert!(!dry_unauth.ok);
        assert!(
            dry_unauth
                .errors
                .iter()
                .any(|e| e.contains("SHARED_CONTEXT_ACCESS_DENIED"))
        );
        let emitted_unauth = emit_proposals_from_self_inspection_findings_inner(
            &repo,
            None,
            None,
            Some(&transport),
            &["WS-CONS".into()],
            std::slice::from_ref(&silo_finding),
        )
        .await;
        assert!(emitted_unauth.is_empty());

        // Authorize WS-CONS -> re-emit immediately succeeds with readable alias, keywords & budget.
        repo.upsert_workspace_context_export(
            "WS-OWNER",
            taskflow_proto::UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: taskflow_proto::WorkspaceExportVisibility::ExplicitWorkspaces,
                allowed_consumer_workspace_ids: vec!["WS-CONS".into()],
                export_globs: vec!["artifacts/*.md".into()],
                exclude_globs: vec![],
                include_delivery_summary: true,
                summary_max_entries: 5,
                data_repo_exports: vec![],
            },
        )
        .await
        .unwrap();
        let emitted_ok = emit_proposals_from_self_inspection_findings_inner(
            &repo,
            None,
            None,
            Some(&transport),
            &["WS-CONS".into()],
            std::slice::from_ref(&silo_finding),
        )
        .await;
        assert_eq!(emitted_ok.len(), 1);
        let prop = repo
            .get_governance_knowledge_proposal(&emitted_ok[0].proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prop.status, ProposalStatus::Pending);
        assert_eq!(
            prop.diff_json
                .pointer("/binding/alias")
                .and_then(serde_json::Value::as_str),
            Some("magicdatahub")
        );
        assert_eq!(
            prop.diff_json
                .pointer("/binding/match_keywords")
                .and_then(serde_json::Value::as_array)
                .map(|a| a.len()),
            Some(1)
        );
        assert!(
            prop.budget_impact_json
                .get("per_binding_max_bytes")
                .is_some()
        );
        let mut bad_ver = prop.clone();
        bad_ver.diff_json["binding"]["source"]["version_mode"] =
            serde_json::json!("PINNED_REVISION");
        let dry_bad_ver = dry_run_proposal(&repo, None, &bad_ver, None).await.unwrap();
        assert!(!dry_bad_ver.ok);
        assert!(
            dry_bad_ver
                .errors
                .iter()
                .any(|e| e.contains("PINNED_REVISION"))
        );
        let mut bad_path = prop.clone();
        bad_path.diff_json["binding"]["source"]["selected_paths"] =
            serde_json::json!(["../secrets.env"]);
        let dry_bad_path = dry_run_proposal(&repo, None, &bad_path, None)
            .await
            .unwrap();
        assert!(!dry_bad_path.ok);
        assert!(
            dry_bad_path
                .errors
                .iter()
                .any(|e| e.contains("not exportable"))
        );
        let dry_ok = dry_run_proposal(&repo, None, &prop, None).await.unwrap();
        assert!(dry_ok.ok, "expected authorized dry-run ok, got {dry_ok:?}");
        let applied = apply_proposal(&repo, None, &transport, &prop.proposal_id, None)
            .await
            .unwrap();
        assert_eq!(applied.status, ProposalStatus::ApprovedApplied);
    }

    #[tokio::test]
    async fn rcy_46ec_f01_stale_expire_serializes_with_proposal_mutex_and_rechecks_under_lock() {
        let mk_ws = |id: &str, name: &str| CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some(id.into()),
            name: name.into(),
            owner_group: "team-a".into(),
            common_goal: "test".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some(id.into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        };
        let mk_silo_finding = |consumer: &str, owner: &str| SelfInspectionFinding {
            finding_fingerprint: format!("fp-{consumer}-{owner}"),
            dimension: taskflow_proto::SelfInspectionDimension::Knowledge,
            code: "SHARED_REPO_CONTEXT_SILO".into(),
            severity: taskflow_proto::SelfInspectionSeverity::P2,
            title: "silo".into(),
            summary: "silo".into(),
            affected_workspace_ids: vec![consumer.into(), owner.into()],
            occurrences: 1,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: Some("OPEN_SHARED_CONTEXT".into()),
            evidence: serde_json::json!({
                "consumer_ws_id": consumer,
                "owner_ws_id": owner,
                "shared_repo_urls": ["git@github.com:org/shared-lib.git"]
            }),
            status: taskflow_proto::SelfInspectionFindingStatus::default(),
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 1,
        };
        let mk_pending = |consumer: &str, owner: &str| UpsertPendingProposalInput {
            fingerprint: format!("si_repo_silo:{consumer}:{owner}"),
            kind: GovernanceKnowledgeProposalKind::SharedBindingAutoAttach,
            autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::WorkspaceBinding,
            target_id: consumer.into(),
            title: "attach".into(),
            summary: "attach".into(),
            diff_json: serde_json::json!({
                "action": "ATTACH_WORKSPACE_EXPORT",
                "binding": {
                    "alias": "shared-lib",
                    "source": {
                        "kind": "WORKSPACE_EXPORT",
                        "source_workspace_id": owner,
                        "version_mode": "FOLLOW_LATEST",
                        "include_delivery_summary": true
                    },
                    "match_keywords": [],
                    "sort_order": 0
                }
            }),
            affected_workspace_ids: vec![consumer.into(), owner.into()],
            budget_impact_json: serde_json::json!({}),
            reason_evidence_json: serde_json::json!({ "source": "SELF_INSPECTION" }),
            base_revision: 0,
        };

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected(String::new());

        // Case 1: concurrent apply race — expiration waits on proposal_op_mutex() and never overwrites APPROVED_APPLIED.
        repo.create_workspace(mk_ws("WS-OWNER", "Owner"), None)
            .await
            .unwrap();
        repo.create_workspace(mk_ws("WS-CONS", "Consumer"), None)
            .await
            .unwrap();
        repo.upsert_workspace_context_export(
            "WS-OWNER",
            taskflow_proto::UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: taskflow_proto::WorkspaceExportVisibility::ExplicitWorkspaces,
                allowed_consumer_workspace_ids: vec!["WS-CONS".into()],
                export_globs: vec!["artifacts/*.md".into()],
                exclude_globs: vec![],
                include_delivery_summary: true,
                summary_max_entries: 5,
                data_repo_exports: vec![],
            },
        )
        .await
        .unwrap();
        let (prop, _) = repo
            .upsert_pending_governance_knowledge_proposal(&mk_pending("WS-CONS", "WS-OWNER"))
            .await
            .unwrap()
            .unwrap();

        let held = proposal_op_mutex().lock().await;
        // Simulate tx #1 of apply_proposal_with_status (binding written before proposal status commit).
        repo.replace_workspace_shared_context_bindings(
            "WS-CONS",
            &[WorkspaceSharedContextBindingInput {
                alias: "shared-lib".into(),
                source: taskflow_proto::SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-OWNER".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: Vec::new(),
                    include_delivery_summary: true,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();

        let repo_c = repo.clone();
        let tr_c = transport.clone();
        let f1 = mk_silo_finding("WS-CONS", "WS-OWNER");
        let task1 = tokio::spawn(async move {
            emit_proposals_from_self_inspection_findings_inner(
                &repo_c,
                None,
                None,
                Some(&tr_c),
                &["WS-CONS".into()],
                &[f1],
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let mid1 = repo
            .get_governance_knowledge_proposal(&prop.proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            mid1.status,
            ProposalStatus::Pending,
            "expiration must wait on proposal_op_mutex()"
        );
        // Simulate tx #2 of apply_proposal_with_status.
        let claimed = repo
            .claim_and_mark_proposal_applied(
                &prop.proposal_id,
                ProposalStatus::ApprovedApplied,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(claimed.is_some());
        drop(held);
        let emitted1 = task1.await.unwrap();
        assert!(emitted1.is_empty());
        let after1 = repo
            .get_governance_knowledge_proposal(&prop.proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after1.status, ProposalStatus::ApprovedApplied);

        // Case 2: lock-recheck recovery — export enabled while waiting on mutex aborts expiration.
        repo.create_workspace(mk_ws("WS-OWNER-2", "Owner2"), None)
            .await
            .unwrap();
        repo.create_workspace(mk_ws("WS-CONS-2", "Consumer2"), None)
            .await
            .unwrap();
        let (prop2, _) = repo
            .upsert_pending_governance_knowledge_proposal(&mk_pending("WS-CONS-2", "WS-OWNER-2"))
            .await
            .unwrap()
            .unwrap();

        let held2 = proposal_op_mutex().lock().await;
        let repo_c2 = repo.clone();
        let tr_c2 = transport.clone();
        let f2 = mk_silo_finding("WS-CONS-2", "WS-OWNER-2");
        let task2 = tokio::spawn(async move {
            emit_proposals_from_self_inspection_findings_inner(
                &repo_c2,
                None,
                None,
                Some(&tr_c2),
                &["WS-CONS-2".into()],
                &[f2],
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        repo.upsert_workspace_context_export(
            "WS-OWNER-2",
            taskflow_proto::UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: taskflow_proto::WorkspaceExportVisibility::ExplicitWorkspaces,
                allowed_consumer_workspace_ids: vec!["WS-CONS-2".into()],
                export_globs: vec!["artifacts/*.md".into()],
                exclude_globs: vec![],
                include_delivery_summary: true,
                summary_max_entries: 5,
                data_repo_exports: vec![],
            },
        )
        .await
        .unwrap();
        drop(held2);
        let emitted2 = task2.await.unwrap();
        assert!(emitted2.is_empty());
        let after2 = repo
            .get_governance_knowledge_proposal(&prop2.proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after2.status, ProposalStatus::Pending);

        // Case 3: L1 auto-apply does not deadlock with stale-expiration mutex scoping.
        repo.create_workspace(mk_ws("WS-OWNER-3", "Owner3"), None)
            .await
            .unwrap();
        repo.create_workspace(mk_ws("WS-CONS-3", "Consumer3"), None)
            .await
            .unwrap();
        repo.upsert_workspace_context_export(
            "WS-OWNER-3",
            taskflow_proto::UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: taskflow_proto::WorkspaceExportVisibility::ExplicitWorkspaces,
                allowed_consumer_workspace_ids: vec!["WS-CONS-3".into()],
                export_globs: vec!["artifacts/*.md".into()],
                exclude_globs: vec![],
                include_delivery_summary: true,
                summary_max_entries: 5,
                data_repo_exports: vec![],
            },
        )
        .await
        .unwrap();
        repo.update_automation_policy_settings(
            &taskflow_proto::UpdateAutomationPolicySettingsRequest {
                auto_bind_autonomy_level: Some(
                    taskflow_proto::AutonomyLevel::L1AutoVerifiedRollbackable,
                ),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let f3 = mk_silo_finding("WS-CONS-3", "WS-OWNER-3");
        let emitted3 = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            emit_proposals_from_self_inspection_findings_inner(
                &repo,
                None,
                None,
                Some(&transport),
                &["WS-CONS-3".into()],
                &[f3],
            ),
        )
        .await
        .expect("L1 auto-apply must not deadlock");
        assert_eq!(emitted3.len(), 1);
        let after3 = repo
            .get_governance_knowledge_proposal(&emitted3[0].proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after3.status, ProposalStatus::AutoApplied);
    }

    #[tokio::test]
    async fn rcy_46ec_f02_storage_errors_do_not_false_expire_or_mask_dry_run() {
        let mk_ws = |id: &str, name: &str| CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some(id.into()),
            name: name.into(),
            owner_group: "team-a".into(),
            common_goal: "test".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some(id.into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        };
        let mk_silo_finding = |consumer: &str, owner: &str| SelfInspectionFinding {
            finding_fingerprint: format!("fp-{consumer}-{owner}"),
            dimension: taskflow_proto::SelfInspectionDimension::Knowledge,
            code: "SHARED_REPO_CONTEXT_SILO".into(),
            severity: taskflow_proto::SelfInspectionSeverity::P2,
            title: "silo".into(),
            summary: "silo".into(),
            affected_workspace_ids: vec![consumer.into(), owner.into()],
            occurrences: 1,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: Some("OPEN_SHARED_CONTEXT".into()),
            evidence: serde_json::json!({
                "consumer_ws_id": consumer,
                "owner_ws_id": owner,
                "shared_repo_urls": ["git@github.com:org/shared-lib.git"]
            }),
            status: taskflow_proto::SelfInspectionFindingStatus::default(),
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 1,
        };
        let mk_pending = |consumer: &str, owner: &str| UpsertPendingProposalInput {
            fingerprint: format!("si_repo_silo:{consumer}:{owner}"),
            kind: GovernanceKnowledgeProposalKind::SharedBindingAutoAttach,
            autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::WorkspaceBinding,
            target_id: consumer.into(),
            title: "attach".into(),
            summary: "attach".into(),
            diff_json: serde_json::json!({
                "action": "ATTACH_WORKSPACE_EXPORT",
                "binding": {
                    "alias": "shared-lib",
                    "source": {
                        "kind": "WORKSPACE_EXPORT",
                        "source_workspace_id": owner,
                        "version_mode": "FOLLOW_LATEST",
                        "include_delivery_summary": true
                    },
                    "match_keywords": [],
                    "sort_order": 0
                }
            }),
            affected_workspace_ids: vec![consumer.into(), owner.into()],
            budget_impact_json: serde_json::json!({}),
            reason_evidence_json: serde_json::json!({ "source": "SELF_INSPECTION" }),
            base_revision: 0,
        };

        // 1. workspace_context_exports DB error leaves PENDING intact and dry_run returns Err.
        let repo_exp = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let tr = AgentTransport::disconnected(String::new());
        repo_exp
            .create_workspace(mk_ws("WS-OWNER", "Owner"), None)
            .await
            .unwrap();
        repo_exp
            .create_workspace(mk_ws("WS-CONS", "Consumer"), None)
            .await
            .unwrap();
        repo_exp
            .upsert_workspace_context_export(
                "WS-OWNER",
                taskflow_proto::UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: taskflow_proto::WorkspaceExportVisibility::ExplicitWorkspaces,
                    allowed_consumer_workspace_ids: vec!["WS-CONS".into()],
                    export_globs: vec!["artifacts/*.md".into()],
                    exclude_globs: vec![],
                    include_delivery_summary: true,
                    summary_max_entries: 5,
                    data_repo_exports: vec![],
                },
            )
            .await
            .unwrap();
        let (prop_exp, _) = repo_exp
            .upsert_pending_governance_knowledge_proposal(&mk_pending("WS-CONS", "WS-OWNER"))
            .await
            .unwrap()
            .unwrap();
        repo_exp
            .drop_shared_context_table_for_in_memory_test("workspace_context_exports")
            .await
            .unwrap();
        let emitted_exp = emit_proposals_from_self_inspection_findings_inner(
            &repo_exp,
            None,
            None,
            Some(&tr),
            &["WS-CONS".into()],
            &[mk_silo_finding("WS-CONS", "WS-OWNER")],
        )
        .await;
        assert!(emitted_exp.is_empty());
        assert_eq!(
            repo_exp
                .get_governance_knowledge_proposal(&prop_exp.proposal_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            ProposalStatus::Pending
        );
        assert!(
            dry_run_proposal(&repo_exp, None, &prop_exp, None)
                .await
                .is_err()
        );

        // 2. workspace_shared_context_bindings DB error emits 0 without bypassing checks.
        let repo_bind = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo_bind
            .create_workspace(mk_ws("WS-OWNER", "Owner"), None)
            .await
            .unwrap();
        repo_bind
            .create_workspace(mk_ws("WS-CONS", "Consumer"), None)
            .await
            .unwrap();
        repo_bind
            .upsert_workspace_context_export(
                "WS-OWNER",
                taskflow_proto::UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: taskflow_proto::WorkspaceExportVisibility::ExplicitWorkspaces,
                    allowed_consumer_workspace_ids: vec!["WS-CONS".into()],
                    export_globs: vec!["artifacts/*.md".into()],
                    exclude_globs: vec![],
                    include_delivery_summary: true,
                    summary_max_entries: 5,
                    data_repo_exports: vec![],
                },
            )
            .await
            .unwrap();
        repo_bind
            .drop_shared_context_table_for_in_memory_test("workspace_shared_context_bindings")
            .await
            .unwrap();
        let emitted_bind = emit_proposals_from_self_inspection_findings_inner(
            &repo_bind,
            None,
            None,
            Some(&tr),
            &["WS-CONS".into()],
            &[mk_silo_finding("WS-CONS", "WS-OWNER")],
        )
        .await;
        assert!(emitted_bind.is_empty());
        assert_eq!(
            repo_bind
                .list_governance_knowledge_proposals(None, None, None, None, 20, 0)
                .await
                .unwrap()
                .total,
            0
        );

        // 3a. workspaces DB error propagates Err in dry_run and does NOT expire PENDING.
        let repo_ws = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo_ws
            .create_workspace(mk_ws("WS-OWNER", "Owner"), None)
            .await
            .unwrap();
        repo_ws
            .create_workspace(mk_ws("WS-CONS", "Consumer"), None)
            .await
            .unwrap();
        let (prop_ws, _) = repo_ws
            .upsert_pending_governance_knowledge_proposal(&mk_pending("WS-CONS", "WS-OWNER"))
            .await
            .unwrap()
            .unwrap();
        repo_ws
            .drop_shared_context_table_for_in_memory_test("workspaces")
            .await
            .unwrap();
        assert!(
            dry_run_proposal(&repo_ws, None, &prop_ws, None)
                .await
                .is_err()
        );
        let emitted_ws = emit_proposals_from_self_inspection_findings_inner(
            &repo_ws,
            None,
            None,
            Some(&tr),
            &["WS-CONS".into()],
            &[mk_silo_finding("WS-CONS", "WS-OWNER")],
        )
        .await;
        assert!(emitted_ws.is_empty());
        assert_eq!(
            repo_ws
                .get_governance_knowledge_proposal(&prop_ws.proposal_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            ProposalStatus::Pending
        );

        // 3b. Genuine NotFound returns Ok(!out.ok) with not-found message and expires stale PENDING.
        let repo_nf = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo_nf
            .create_workspace(mk_ws("WS-CONS", "Consumer"), None)
            .await
            .unwrap();
        let (prop_nf, _) = repo_nf
            .upsert_pending_governance_knowledge_proposal(&mk_pending("WS-CONS", "WS-MISSING"))
            .await
            .unwrap()
            .unwrap();
        let dry_nf = dry_run_proposal(&repo_nf, None, &prop_nf, None)
            .await
            .unwrap();
        assert!(!dry_nf.ok);
        assert!(
            dry_nf
                .errors
                .iter()
                .any(|e| e.contains("source workspace 'WS-MISSING' not found"))
        );
        let emitted_nf = emit_proposals_from_self_inspection_findings_inner(
            &repo_nf,
            None,
            None,
            Some(&tr),
            &["WS-CONS".into()],
            &[mk_silo_finding("WS-CONS", "WS-MISSING")],
        )
        .await;
        assert!(emitted_nf.is_empty());
        assert_eq!(
            repo_nf
                .get_governance_knowledge_proposal(&prop_nf.proposal_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            ProposalStatus::Rejected
        );
    }

    #[tokio::test]
    async fn gov_workspace_guard_hygiene_emits_dry_runs_applies_and_rolls_back() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let tr = AgentTransport::disconnected(String::new());
        let mk_ws = |id: &str| CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some(id.into()),
            name: id.into(),
            owner_group: "team-a".into(),
            common_goal: "test".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some(id.into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        };
        repo.create_workspace(mk_ws("WS-HYG"), None).await.unwrap();
        repo.put_workspace_governance_bindings(
            "WS-HYG",
            &[WorkspaceGovernanceBindingInput {
                profile_id: "gov-core-engineering".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![
                    taskflow_proto::GovernanceGuardRule {
                        rule_id: "dup-extra".into(),
                        name: "dup-extra".into(),
                        file_globs: vec![],
                        cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["Makefile".into()],
                        command: "make test".into(),
                        enforcement: GuardEnforcementMode::Advisory,
                        auto_run: true,
                        timeout_secs: 60,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: vec![],
                    },
                    taskflow_proto::GovernanceGuardRule {
                        rule_id: "cargo-no-glob".into(),
                        name: "cargo-no-glob".into(),
                        file_globs: vec![],
                        cwd_scope: taskflow_proto::GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["Cargo.toml".into()],
                        command: "cargo check".into(),
                        enforcement: GuardEnforcementMode::Advisory,
                        auto_run: true,
                        timeout_secs: 60,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: vec![],
                    },
                ],
                sort_order: 0,
            }],
        )
        .await
        .unwrap();

        let mk_f = |code: &str, fp: &str, evidence: serde_json::Value| SelfInspectionFinding {
            finding_fingerprint: fp.into(),
            dimension: taskflow_proto::SelfInspectionDimension::Governance,
            code: code.into(),
            severity: taskflow_proto::SelfInspectionSeverity::P2,
            title: code.into(),
            summary: code.into(),
            affected_workspace_ids: vec!["WS-HYG".into()],
            occurrences: 1,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            recommended_action: Some("OPEN_GOVERNANCE_SETTINGS".into()),
            evidence,
            status: taskflow_proto::SelfInspectionFindingStatus::default(),
            snoozed_until: None,
            note: None,
            linked_draft_id: None,
            linked_todo_id: None,
            reopened_from_draft_id: None,
            occurrence_count: 1,
        };
        let findings = vec![
            mk_f(
                "DUPLICATE_GUARD_COMMAND",
                "fp-dup",
                serde_json::json!({ "duplicate_groups": [["dup-extra", "go-unit-tests"]] }),
            ),
            mk_f(
                "EMPTY_FILE_GLOBS_GUARD",
                "fp-empty",
                serde_json::json!({ "rule_ids": ["dup-extra", "cargo-no-glob"] }),
            ),
        ];

        let emitted = emit_proposals_from_self_inspection_findings_inner(
            &repo,
            None,
            None,
            Some(&tr),
            &["WS-HYG".into()],
            &findings,
        )
        .await;
        // dup-extra gets REMOVE_DUPLICATE_EXTRA_GUARD_RULE (no conflicting PATCH); cargo-no-glob gets PATCH_EMPTY_GUARD_FILE_GLOBS.
        assert_eq!(emitted.len(), 2);
        let all = repo
            .list_governance_knowledge_proposals(None, None, None, Some("WS-HYG"), 20, 0)
            .await
            .unwrap();
        let dup_p = all
            .proposals
            .iter()
            .find(|p| p.fingerprint == "si_ws_guard_dup:WS-HYG:dup-extra")
            .unwrap();
        let glob_p = all
            .proposals
            .iter()
            .find(|p| p.fingerprint == "si_ws_guard_globs:WS-HYG:cargo-no-glob")
            .unwrap();
        assert!(
            !all.proposals
                .iter()
                .any(|p| p.fingerprint == "si_ws_guard_globs:WS-HYG:dup-extra")
        );
        assert_eq!(dup_p.status, ProposalStatus::Pending);
        assert_eq!(glob_p.status, ProposalStatus::Pending);
        assert!(dry_run_proposal(&repo, None, dup_p, None).await.unwrap().ok);
        assert!(
            dry_run_proposal(&repo, None, glob_p, None)
                .await
                .unwrap()
                .ok
        );

        let applied_dup = apply_proposal(&repo, None, &tr, &dup_p.proposal_id, None)
            .await
            .unwrap();
        assert_eq!(applied_dup.status, ProposalStatus::ApprovedApplied);
        let applied_glob = apply_proposal(&repo, None, &tr, &glob_p.proposal_id, None)
            .await
            .unwrap();
        assert_eq!(applied_glob.status, ProposalStatus::ApprovedApplied);

        let gov_after = repo.get_workspace_governance("WS-HYG").await.unwrap();
        let extra_after = &gov_after.bindings[0].extra_guard_rules;
        assert_eq!(extra_after.len(), 1);
        assert_eq!(extra_after[0].rule_id, "cargo-no-glob");
        assert_eq!(
            extra_after[0].file_globs,
            vec!["**/*.rs", "Cargo.toml", "Cargo.lock"]
        );

        let rb_glob = rollback_proposal(&repo, None, &tr, &glob_p.proposal_id)
            .await
            .unwrap();
        assert_eq!(rb_glob.status, ProposalStatus::RolledBack);
        let gov_rb = repo.get_workspace_governance("WS-HYG").await.unwrap();
        assert!(
            gov_rb.bindings[0].extra_guard_rules[0]
                .file_globs
                .is_empty()
        );
    }

    #[tokio::test]
    async fn batch2_unbind_mismatched_builtin_proposal_and_rollback() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let tr = AgentTransport::disconnected(String::new());
        let ws = CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-FE-BAD".into()),
            name: "Astro Site".into(),
            owner_group: "core".into(),
            common_goal: "test".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("WS-FE-BAD".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        };
        repo.create_workspace(ws, None).await.unwrap();
        repo.put_workspace_governance_bindings(
            "WS-FE-BAD",
            &[
                WorkspaceGovernanceBindingInput {
                    profile_id: "gov-core-engineering".into(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 0,
                },
                WorkspaceGovernanceBindingInput {
                    profile_id: "gov-frontend-web".into(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 1,
                },
            ],
        )
        .await
        .unwrap();

        let finding = SelfInspectionFinding {
            finding_fingerprint: "fp-fe-mismatch".into(),
            dimension: taskflow_proto::SelfInspectionDimension::Governance,
            code: "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED".into(),
            severity: taskflow_proto::SelfInspectionSeverity::P1,
            title: "fe-csp-inline-scan skipped".into(),
            summary: "marker mismatch".into(),
            affected_workspace_ids: vec!["WS-FE-BAD".into()],
            occurrences: 4,
            recommended_action: Some("OPEN_GOVERNANCE_PROFILES".into()),
            evidence: serde_json::json!({
                "rule_id": "fe-csp-inline-scan",
                "workspace_skip_stats": {
                    "WS-FE-BAD": {
                        "basis": "marker_mismatch",
                        "marker_mismatch_count": 4
                    }
                }
            }),
            status: taskflow_proto::SelfInspectionFindingStatus::Open,
            snoozed_until: None,
            note: None,
            reopened_from_draft_id: None,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            linked_draft_id: None,
            linked_todo_id: None,
            occurrence_count: 4,
        };

        emit_proposals_from_self_inspection_findings_inner(
            &repo,
            None,
            None,
            Some(&tr),
            &["WS-FE-BAD".into()],
            &[finding],
        )
        .await;

        let list = repo
            .list_governance_knowledge_proposals(None, None, None, None, 20, 0)
            .await
            .unwrap();
        let prop = list
            .proposals
            .iter()
            .find(|p| p.fingerprint == "si_ws_unbind_mismatch:WS-FE-BAD:gov-frontend-web")
            .expect("expected UNBIND_MISMATCHED_PROFILE proposal");
        assert_eq!(prop.status, ProposalStatus::Pending);
        assert_eq!(
            prop.autonomy_level,
            taskflow_proto::AutonomyLevel::L2HumanApprovalRequired
        );
        assert!(prop.summary.contains("gov-node-web-project"));
        assert!(dry_run_proposal(&repo, None, prop, None).await.unwrap().ok);

        let applied = apply_proposal(&repo, None, &tr, &prop.proposal_id, None)
            .await
            .unwrap();
        assert_eq!(applied.status, ProposalStatus::ApprovedApplied);
        let gov_after = repo.get_workspace_governance("WS-FE-BAD").await.unwrap();
        let ids_after: Vec<_> = gov_after
            .bindings
            .iter()
            .map(|b| b.profile_id.as_str())
            .collect();
        assert_eq!(ids_after, vec!["gov-core-engineering"]);

        let rb = rollback_proposal(&repo, None, &tr, &prop.proposal_id)
            .await
            .unwrap();
        assert_eq!(rb.status, ProposalStatus::RolledBack);
        let gov_rb = repo.get_workspace_governance("WS-FE-BAD").await.unwrap();
        assert!(
            gov_rb
                .bindings
                .iter()
                .any(|b| b.profile_id == "gov-frontend-web")
        );
    }

    #[tokio::test]
    async fn drf_b69cd4_replace_validation_and_stale_unbind_expiration() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let tr = AgentTransport::disconnected(String::new());
        repo.create_workspace(
            CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: Some("WS-FE-REP".into()),
                name: "WS-FE-REP".into(),
                owner_group: "default".into(),
                common_goal: "g".into(),
                retention_policy: Default::default(),
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "master".into(),
                },
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                priority: taskflow_proto::TaskPriority::P1,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: Some("WS-FE-REP".into()),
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
        let bind = |pids: &[&str]| {
            pids.iter()
                .enumerate()
                .map(|(i, pid)| WorkspaceGovernanceBindingInput {
                    profile_id: (*pid).to_string(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: i as i32,
                })
                .collect::<Vec<_>>()
        };
        repo.put_workspace_governance_bindings(
            "WS-FE-REP",
            &bind(&["gov-core-engineering", "gov-frontend-web"]),
        )
        .await
        .unwrap();

        // 1. Atomic unbind gov-frontend-web + replace with gov-node-web-project, then rollback.
        let (rep_prop, _) = repo
            .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
                fingerprint: "si_ws_unbind_mismatch:WS-FE-REP:gov-frontend-web".into(),
                kind: GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene,
                autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                target_kind: ProposalTargetKind::WorkspaceBinding,
                target_id: "WS-FE-REP".into(),
                title: "replace fe with node".into(),
                summary: "replace".into(),
                diff_json: serde_json::json!({
                    "action": "UNBIND_MISMATCHED_PROFILE",
                    "profile_id": "gov-frontend-web",
                    "replace_with_profile_id": "gov-node-web-project",
                }),
                affected_workspace_ids: vec!["WS-FE-REP".into()],
                budget_impact_json: serde_json::json!({}),
                reason_evidence_json: serde_json::json!({ "source": "SELF_INSPECTION" }),
                base_revision: 0,
            })
            .await
            .unwrap()
            .unwrap();
        let dry_ok = dry_run_proposal(&repo, None, &rep_prop, None)
            .await
            .unwrap();
        assert!(dry_ok.ok, "{dry_ok:?}");
        assert!(dry_ok.warnings.is_empty(), "{dry_ok:?}");

        let applied = apply_proposal(&repo, None, &tr, &rep_prop.proposal_id, None)
            .await
            .unwrap();
        assert_eq!(applied.status, ProposalStatus::ApprovedApplied);
        let ids_after: Vec<_> = repo
            .get_workspace_governance("WS-FE-REP")
            .await
            .unwrap()
            .bindings
            .into_iter()
            .map(|b| b.profile_id)
            .collect();
        assert!(ids_after.contains(&"gov-core-engineering".to_string()));
        assert!(ids_after.contains(&"gov-node-web-project".to_string()));
        assert!(!ids_after.contains(&"gov-frontend-web".to_string()));

        let rb = rollback_proposal(&repo, None, &tr, &rep_prop.proposal_id)
            .await
            .unwrap();
        assert_eq!(rb.status, ProposalStatus::RolledBack);
        let ids_rb: Vec<_> = repo
            .get_workspace_governance("WS-FE-REP")
            .await
            .unwrap()
            .bindings
            .into_iter()
            .map(|b| b.profile_id)
            .collect();
        assert!(ids_rb.contains(&"gov-frontend-web".to_string()));
        assert!(!ids_rb.contains(&"gov-node-web-project".to_string()));

        // 2. Disabled replacement profile fails both dry-run and apply (fail-closed).
        let node_prof = repo
            .get_governance_profile_detail("gov-node-web-project")
            .await
            .unwrap()
            .unwrap()
            .profile;
        repo.update_governance_profile(
            "gov-node-web-project",
            UpdateGovernanceProfileRequest {
                name: node_prof.name,
                category: node_prof.category,
                owner_group: node_prof.owner_group,
                tags: node_prof.tags,
                description: node_prof.description,
                enabled: false,
                spec: node_prof.spec,
                change_note: "disable for test".into(),
                auto_sync: false,
                auto_attach_rules: node_prof.auto_attach_rules,
                clear_auto_attach_rules: false,
            },
        )
        .await
        .unwrap();
        let (dis_prop, _) = repo
            .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
                fingerprint: "si_ws_unbind_mismatch:WS-FE-REP:gov-frontend-web:dis".into(),
                kind: GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene,
                autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                target_kind: ProposalTargetKind::WorkspaceBinding,
                target_id: "WS-FE-REP".into(),
                title: "replace fe with disabled node".into(),
                summary: "replace disabled".into(),
                diff_json: serde_json::json!({
                    "action": "UNBIND_MISMATCHED_PROFILE",
                    "profile_id": "gov-frontend-web",
                    "replace_with_profile_id": "gov-node-web-project",
                }),
                affected_workspace_ids: vec!["WS-FE-REP".into()],
                budget_impact_json: serde_json::json!({}),
                reason_evidence_json: serde_json::json!({ "source": "SELF_INSPECTION" }),
                base_revision: 0,
            })
            .await
            .unwrap()
            .unwrap();
        let dry_dis = dry_run_proposal(&repo, None, &dis_prop, None)
            .await
            .unwrap();
        assert!(!dry_dis.ok);
        assert!(
            dry_dis.errors.iter().any(|e| e.contains("is disabled")),
            "{dry_dis:?}"
        );
        let apply_err = apply_proposal(&repo, None, &tr, &dis_prop.proposal_id, None)
            .await
            .expect_err("disabled replacement must fail apply");
        assert!(
            matches!(apply_err, TaskFlowError::InvalidRequest(ref m) if m.contains("is disabled")),
            "{apply_err:?}"
        );

        // 3. Partial state (old already unbound, replacement still missing) must NOT warn no-op.
        repo.put_workspace_governance_bindings("WS-FE-REP", &bind(&["gov-core-engineering"]))
            .await
            .unwrap();
        let p_node = repo
            .get_governance_profile_detail("gov-node-web-project")
            .await
            .unwrap()
            .unwrap()
            .profile;
        repo.update_governance_profile(
            "gov-node-web-project",
            UpdateGovernanceProfileRequest {
                name: p_node.name,
                category: p_node.category,
                owner_group: p_node.owner_group,
                tags: p_node.tags,
                description: p_node.description,
                enabled: true,
                spec: p_node.spec,
                change_note: "re-enable for test".into(),
                auto_sync: false,
                auto_attach_rules: p_node.auto_attach_rules,
                clear_auto_attach_rules: false,
            },
        )
        .await
        .unwrap();
        let dry_partial = dry_run_proposal(&repo, None, &dis_prop, None)
            .await
            .unwrap();
        assert!(dry_partial.ok, "{dry_partial:?}");
        assert!(
            dry_partial.warnings.is_empty(),
            "missing replacement must not emit no-op warning: {dry_partial:?}"
        );

        // 4. Stale PENDING unbind proposal auto-expires once workspace manually unbinds gov-frontend-web.
        let (stale_prop, _) = repo
            .upsert_pending_governance_knowledge_proposal(&UpsertPendingProposalInput {
                fingerprint: "si_ws_unbind_mismatch:WS-FE-REP:gov-frontend-web".into(),
                kind: GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene,
                autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
                target_kind: ProposalTargetKind::WorkspaceBinding,
                target_id: "WS-FE-REP".into(),
                title: "stale unbind".into(),
                summary: "stale".into(),
                diff_json: serde_json::json!({
                    "action": "UNBIND_MISMATCHED_PROFILE",
                    "profile_id": "gov-frontend-web",
                    "replace_with_profile_id": serde_json::Value::Null,
                }),
                affected_workspace_ids: vec!["WS-FE-REP".into()],
                budget_impact_json: serde_json::json!({}),
                reason_evidence_json: serde_json::json!({ "source": "SELF_INSPECTION" }),
                base_revision: 0,
            })
            .await
            .unwrap()
            .unwrap();
        let finding = SelfInspectionFinding {
            finding_fingerprint: "fp-fe-stale".into(),
            dimension: taskflow_proto::SelfInspectionDimension::Governance,
            code: "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED".into(),
            severity: taskflow_proto::SelfInspectionSeverity::P1,
            title: "fe-csp-inline-scan skipped".into(),
            summary: "marker mismatch".into(),
            affected_workspace_ids: vec!["WS-FE-REP".into()],
            occurrences: 4,
            recommended_action: Some("OPEN_GOVERNANCE_PROFILES".into()),
            evidence: serde_json::json!({
                "rule_id": "fe-csp-inline-scan",
                "workspace_skip_stats": {
                    "WS-FE-REP": {
                        "basis": "marker_mismatch",
                        "marker_mismatch_count": 4
                    }
                }
            }),
            status: taskflow_proto::SelfInspectionFindingStatus::Open,
            snoozed_until: None,
            note: None,
            reopened_from_draft_id: None,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            linked_draft_id: None,
            linked_todo_id: None,
            occurrence_count: 4,
        };
        emit_proposals_from_self_inspection_findings_inner(
            &repo,
            None,
            None,
            Some(&tr),
            &["WS-FE-REP".into()],
            &[finding],
        )
        .await;
        let stale_after = repo
            .get_governance_knowledge_proposal(&stale_prop.proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stale_after.status, ProposalStatus::Rejected);
        assert_eq!(
            stale_after.reason_evidence_json["auto_expired_stale"],
            serde_json::json!(true)
        );
    }

    #[tokio::test]
    async fn rcy_6c3d_f01_to_f04_sweep_disabled_rep_unavailable_and_rpc_race() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let tr = AgentTransport::disconnected(String::new());
        let mk_ws = |id: &str, pds: Option<taskflow_proto::ProcessDataStoreConfig>| {
            CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: Some(id.into()),
                name: id.into(),
                owner_group: "default".into(),
                common_goal: "g".into(),
                retention_policy: Default::default(),
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "master".into(),
                },
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                priority: taskflow_proto::TaskPriority::P1,
                required_slots: 1,
                disk_quota_mb: 256,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: Some(id.into()),
                seed_files: vec![],
                process_data_store: pds,
                resource_bindings: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                governance_bindings: vec![],
                auto_review_override: None,
            }
        };
        let bind_item = |pid: &str, enabled: bool, order: i32| WorkspaceGovernanceBindingInput {
            profile_id: pid.to_string(),
            version_mode: GovernanceVersionMode::FollowLatest,
            pinned_revision: None,
            enabled,
            disabled_guard_rule_ids: vec![],
            extra_charter_rules: vec![],
            guard_overrides: vec![],
            extra_guard_rules: vec![],
            sort_order: order,
        };
        let mk_unbind_pending = |ws_id: &str, rep: Option<&str>| UpsertPendingProposalInput {
            fingerprint: format!("si_ws_unbind_mismatch:{ws_id}:gov-frontend-web"),
            kind: GovernanceKnowledgeProposalKind::GovWorkspaceGuardHygiene,
            autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::WorkspaceBinding,
            target_id: ws_id.to_string(),
            title: "建议改绑".into(),
            summary: "检测到 package.json，建议改绑".into(),
            diff_json: serde_json::json!({
                "action": "UNBIND_MISMATCHED_PROFILE",
                "profile_id": "gov-frontend-web",
                "replace_with_profile_id": rep,
            }),
            affected_workspace_ids: vec![ws_id.to_string()],
            budget_impact_json: serde_json::json!({}),
            reason_evidence_json: serde_json::json!({ "source": "SELF_INSPECTION" }),
            base_revision: 0,
        };

        // [F-01] Active stale sweep expires unbound & deleted workspace proposals even with empty findings.
        repo.create_workspace(mk_ws("WS-SWEEP-UNBOUND", None), None)
            .await
            .unwrap();
        repo.create_workspace(mk_ws("WS-SWEEP-STILL", None), None)
            .await
            .unwrap();
        repo.put_workspace_governance_bindings(
            "WS-SWEEP-UNBOUND",
            &[bind_item("gov-core-engineering", true, 0)],
        )
        .await
        .unwrap();
        repo.put_workspace_governance_bindings(
            "WS-SWEEP-STILL",
            &[
                bind_item("gov-core-engineering", true, 0),
                bind_item("gov-frontend-web", true, 1),
            ],
        )
        .await
        .unwrap();
        let (p_unbound, _) = repo
            .upsert_pending_governance_knowledge_proposal(&mk_unbind_pending(
                "WS-SWEEP-UNBOUND",
                None,
            ))
            .await
            .unwrap()
            .unwrap();
        let (p_deleted, _) = repo
            .upsert_pending_governance_knowledge_proposal(&mk_unbind_pending(
                "WS-SWEEP-DELETED",
                None,
            ))
            .await
            .unwrap()
            .unwrap();
        let (p_still, _) = repo
            .upsert_pending_governance_knowledge_proposal(&mk_unbind_pending(
                "WS-SWEEP-STILL",
                None,
            ))
            .await
            .unwrap()
            .unwrap();
        emit_proposals_from_self_inspection_findings_inner(&repo, None, None, Some(&tr), &[], &[])
            .await;
        for expired_id in [&p_unbound.proposal_id, &p_deleted.proposal_id] {
            let p = repo
                .get_governance_knowledge_proposal(expired_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(p.status, ProposalStatus::Rejected, "{p:?}");
            assert_eq!(
                p.reason_evidence_json["auto_expired_stale"],
                serde_json::json!(true)
            );
        }
        assert_eq!(
            repo.get_governance_knowledge_proposal(&p_still.proposal_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            ProposalStatus::Pending
        );

        // [F-02] Disabled replacement binding is enabled on apply, not warned no-op in dry-run, and restored on rollback.
        repo.create_workspace(mk_ws("WS-F02-DIS", None), None)
            .await
            .unwrap();
        repo.put_workspace_governance_bindings(
            "WS-F02-DIS",
            &[
                bind_item("gov-core-engineering", true, 0),
                bind_item("gov-frontend-web", true, 1),
                bind_item("gov-node-web-project", false, 2),
            ],
        )
        .await
        .unwrap();
        let (p_f02, _) = repo
            .upsert_pending_governance_knowledge_proposal(&mk_unbind_pending(
                "WS-F02-DIS",
                Some("gov-node-web-project"),
            ))
            .await
            .unwrap()
            .unwrap();
        let dry_f02 = dry_run_proposal(&repo, None, &p_f02, None).await.unwrap();
        assert!(dry_f02.ok, "{dry_f02:?}");
        assert!(dry_f02.warnings.is_empty(), "{dry_f02:?}");
        let applied_f02 = apply_proposal(&repo, None, &tr, &p_f02.proposal_id, None)
            .await
            .unwrap();
        assert_eq!(applied_f02.status, ProposalStatus::ApprovedApplied);
        let b_after = repo
            .get_workspace_governance("WS-F02-DIS")
            .await
            .unwrap()
            .bindings;
        assert!(!b_after.iter().any(|b| b.profile_id == "gov-frontend-web"));
        assert!(
            b_after
                .iter()
                .any(|b| b.profile_id == "gov-node-web-project" && b.enabled),
            "existing disabled replacement binding must be enabled: {b_after:?}"
        );
        let rb_f02 = rollback_proposal(&repo, None, &tr, &p_f02.proposal_id)
            .await
            .unwrap();
        assert_eq!(rb_f02.status, ProposalStatus::RolledBack);
        let b_rb = repo
            .get_workspace_governance("WS-F02-DIS")
            .await
            .unwrap()
            .bindings;
        assert!(
            b_rb.iter()
                .any(|b| b.profile_id == "gov-frontend-web" && b.enabled)
        );
        assert!(
            b_rb.iter()
                .any(|b| b.profile_id == "gov-node-web-project" && !b.enabled)
        );

        // Old already removed while replacement is still disabled must NOT emit no-op warning.
        repo.put_workspace_governance_bindings(
            "WS-F02-DIS",
            &[
                bind_item("gov-core-engineering", true, 0),
                bind_item("gov-node-web-project", false, 1),
            ],
        )
        .await
        .unwrap();
        let (p_f02_part, _) = repo
            .upsert_pending_governance_knowledge_proposal(&mk_unbind_pending(
                "WS-F02-DIS",
                Some("gov-node-web-project"),
            ))
            .await
            .unwrap()
            .unwrap();
        let dry_f02_part = dry_run_proposal(&repo, None, &p_f02_part, None)
            .await
            .unwrap();
        assert!(dry_f02_part.ok);
        assert!(
            dry_f02_part.warnings.is_empty(),
            "disabled replacement binding must not warn no-op: {dry_f02_part:?}"
        );

        // Globally disabled replacement profile fails closed on apply even when disabled binding row exists.
        let p_node = repo
            .get_governance_profile_detail("gov-node-web-project")
            .await
            .unwrap()
            .unwrap()
            .profile;
        repo.update_governance_profile(
            "gov-node-web-project",
            UpdateGovernanceProfileRequest {
                name: p_node.name.clone(),
                category: p_node.category,
                owner_group: p_node.owner_group.clone(),
                tags: p_node.tags.clone(),
                description: p_node.description.clone(),
                enabled: false,
                spec: p_node.spec.clone(),
                change_note: "disable".into(),
                auto_sync: false,
                auto_attach_rules: p_node.auto_attach_rules.clone(),
                clear_auto_attach_rules: false,
            },
        )
        .await
        .unwrap();
        let err_global_dis = apply_proposal(&repo, None, &tr, &p_f02_part.proposal_id, None)
            .await
            .expect_err("globally disabled replacement profile must fail closed");
        assert!(
            matches!(err_global_dis, TaskFlowError::InvalidRequest(ref m) if m.contains("is disabled")),
            "{err_global_dis:?}"
        );
        repo.update_governance_profile(
            "gov-node-web-project",
            UpdateGovernanceProfileRequest {
                name: p_node.name,
                category: p_node.category,
                owner_group: p_node.owner_group,
                tags: p_node.tags,
                description: p_node.description,
                enabled: true,
                spec: p_node.spec,
                change_note: "re-enable".into(),
                auto_sync: false,
                auto_attach_rules: p_node.auto_attach_rules,
                clear_auto_attach_rules: false,
            },
        )
        .await
        .unwrap();

        // [F-03] Paused/offline/epoch==0 returns Unavailable and preserves PENDING replacement; ConfirmedAbsent clears it.
        repo.create_workspace(
            mk_ws(
                "WS-F03",
                Some(taskflow_proto::ProcessDataStoreConfig {
                    enabled: true,
                    git_repo_url: "https://example.com/repo.git".into(),
                    base_ref: "main".into(),
                    work_branch: Some("main".into()),
                    sync_policy: taskflow_proto::DataRepoSyncPolicy::ManualPushOnly,
                    ..Default::default()
                }),
            ),
            None,
        )
        .await
        .unwrap();
        repo.set_workspace_status("WS-F03", taskflow_proto::WorkspaceStatus::Paused, None)
            .await
            .unwrap();
        repo.put_workspace_governance_bindings(
            "WS-F03",
            &[
                bind_item("gov-core-engineering", true, 0),
                bind_item("gov-frontend-web", true, 1),
            ],
        )
        .await
        .unwrap();
        let enabled_profiles = repo
            .list_governance_profiles(None, Some(true), None)
            .await
            .unwrap();
        let ws_f03_gov = repo.get_workspace_governance("WS-F03").await.unwrap();
        assert_eq!(
            probe_workspace_replacement_profile_for_mismatch(
                &repo,
                Some(&tr),
                "WS-F03",
                "gov-frontend-web",
                &enabled_profiles,
                &ws_f03_gov,
            )
            .await,
            ReplacementProbeOutcome::Unavailable
        );
        let (p_f03, _) = repo
            .upsert_pending_governance_knowledge_proposal(&mk_unbind_pending(
                "WS-F03",
                Some("gov-node-web-project"),
            ))
            .await
            .unwrap()
            .unwrap();
        let finding_f03 = SelfInspectionFinding {
            finding_fingerprint: "fp-f03".into(),
            dimension: taskflow_proto::SelfInspectionDimension::Governance,
            code: "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED".into(),
            severity: taskflow_proto::SelfInspectionSeverity::P1,
            title: "fe-csp-inline-scan skipped".into(),
            summary: "marker mismatch".into(),
            affected_workspace_ids: vec!["WS-F03".into()],
            occurrences: 4,
            recommended_action: Some("OPEN_GOVERNANCE_PROFILES".into()),
            evidence: serde_json::json!({
                "rule_id": "fe-csp-inline-scan",
                "workspace_skip_stats": {
                    "WS-F03": { "basis": "marker_mismatch", "marker_mismatch_count": 4 }
                }
            }),
            status: taskflow_proto::SelfInspectionFindingStatus::Open,
            snoozed_until: None,
            note: None,
            reopened_from_draft_id: None,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            linked_draft_id: None,
            linked_todo_id: None,
            occurrence_count: 4,
        };
        emit_proposals_from_self_inspection_findings_inner(
            &repo,
            None,
            None,
            Some(&tr),
            &["WS-F03".into()],
            &[finding_f03],
        )
        .await;
        let p_f03_after = repo
            .get_governance_knowledge_proposal(&p_f03.proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            p_f03_after.diff_json["replace_with_profile_id"],
            serde_json::json!("gov-node-web-project"),
            "Unavailable probe must preserve existing PENDING replace_with_profile_id"
        );
        assert!(p_f03_after.title.contains("改绑为"));

        let fe_prof = enabled_profiles
            .iter()
            .find(|p| p.profile_id == "gov-frontend-web")
            .unwrap();
        let downgraded = upsert_unbind_mismatch_proposal_locked(
            &repo,
            "WS-F03",
            fe_prof,
            "fe-csp-inline-scan",
            &["fe-csp-inline-scan".into()],
            "si_ws_unbind_mismatch:WS-F03:gov-frontend-web",
            "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED",
            "fp-f03",
            ReplacementProbeOutcome::ConfirmedAbsent,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            downgraded.diff_json["replace_with_profile_id"].is_null(),
            "ConfirmedAbsent must downgrade replace_with_profile_id to null"
        );

        // [F-04] Concurrent unbind while waiting on proposal_op_mutex skips upsert and expires stale PENDING.
        repo.create_workspace(mk_ws("WS-F04-RACE", None), None)
            .await
            .unwrap();
        repo.put_workspace_governance_bindings(
            "WS-F04-RACE",
            &[
                bind_item("gov-core-engineering", true, 0),
                bind_item("gov-frontend-web", true, 1),
            ],
        )
        .await
        .unwrap();
        let (p_f04, _) = repo
            .upsert_pending_governance_knowledge_proposal(&mk_unbind_pending(
                "WS-F04-RACE",
                Some("gov-node-web-project"),
            ))
            .await
            .unwrap()
            .unwrap();
        let repo_task = repo.clone();
        let fe_prof_task = fe_prof.clone();
        let guard = proposal_op_mutex().lock().await;
        let race_handle = tokio::spawn(async move {
            upsert_unbind_mismatch_proposal_locked(
                &repo_task,
                "WS-F04-RACE",
                &fe_prof_task,
                "fe-csp-inline-scan",
                &["fe-csp-inline-scan".into()],
                "si_ws_unbind_mismatch:WS-F04-RACE:gov-frontend-web",
                "GLOBAL_RULE_CROSS_WS_ALWAYS_SKIPPED",
                "fp-f04",
                ReplacementProbeOutcome::Found {
                    profile_id: "gov-node-web-project".into(),
                    profile_name: "Node / Web 工程规程（package.json）".into(),
                },
            )
            .await
        });
        tokio::task::yield_now().await;
        // Simulate concurrent manual unbind completing before the post-RPC worker acquires the lock.
        repo.put_workspace_governance_bindings(
            "WS-F04-RACE",
            &[bind_item("gov-core-engineering", true, 0)],
        )
        .await
        .unwrap();
        drop(guard);
        let race_res = race_handle.await.unwrap().unwrap();
        assert!(
            race_res.is_none(),
            "post-RPC locked recheck must skip upsert after concurrent unbind: {race_res:?}"
        );
        let p_f04_after = repo
            .get_governance_knowledge_proposal(&p_f04.proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(p_f04_after.status, ProposalStatus::Rejected);
        assert_eq!(
            p_f04_after.reason_evidence_json["auto_expired_stale"],
            serde_json::json!(true)
        );
    }

    #[tokio::test]
    async fn batch2_promote_export_applies_priority_sorting_and_soft_budget() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let tr = AgentTransport::disconnected(String::new());
        let git_svc = BuiltinGitService::new(crate::BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            keep_recent_epochs: 1,
            default_token_ttl_secs: 600,
            ..Default::default()
        })
        .unwrap();

        let ws = CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some("WS-PROMO-BUDGET".into()),
            name: "Promo Budget".into(),
            owner_group: "core".into(),
            common_goal: "test".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                base_ref: "main".into(),
            },
            default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 256,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: Some("WS-PROMO-BUDGET".into()),
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            governance_bindings: vec![],
            auto_review_override: None,
        };
        repo.create_workspace(ws, None).await.unwrap();
        repo.upsert_workspace_context_export(
            "WS-PROMO-BUDGET",
            taskflow_proto::UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: taskflow_proto::WorkspaceExportVisibility::OwnerGroup,
                export_globs: vec!["README.md".into(), "docs/**".into(), "artifacts/**".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let big_review = format!("# Review\n{}", "r".repeat(110 * 1024));
        let spec_doc = format!("# Contract Spec\n{}", "s".repeat(110 * 1024));
        let arch_doc = format!("# Architecture Baseline\n{}", "a".repeat(110 * 1024));
        let readme_doc = "# Root README\nAuthoritative overview.\n".to_string();
        git_svc.ensure_repo("WS-PROMO-BUDGET").await.unwrap();
        let sha = git_svc
            .commit_workspace_files(
                "WS-PROMO-BUDGET",
                "main",
                None,
                0,
                1,
                "goal",
                &taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                &[
                    taskflow_proto::WorkspaceSeedFile {
                        path: "artifacts/review-2026-12.md".into(),
                        content: big_review,
                    },
                    taskflow_proto::WorkspaceSeedFile {
                        path: "docs/api_contract_spec.md".into(),
                        content: spec_doc,
                    },
                    taskflow_proto::WorkspaceSeedFile {
                        path: "docs/architecture_baseline.md".into(),
                        content: arch_doc,
                    },
                    taskflow_proto::WorkspaceSeedFile {
                        path: "README.md".into(),
                        content: readme_doc,
                    },
                ],
                &[],
                "seed docs for soft budget",
            )
            .await
            .unwrap()
            .commit_sha;
        repo.record_control_context_commit(
            "WS-PROMO-BUDGET",
            0,
            1,
            "main",
            &sha,
            &"b".repeat(64),
            taskflow_proto::CommitReason::Init,
        )
        .await
        .unwrap();

        let promo_finding = SelfInspectionFinding {
            finding_fingerprint: "fp-promo-soft-budget".into(),
            dimension: taskflow_proto::SelfInspectionDimension::Knowledge,
            code: "HIGH_CONSUMPTION_EXPORT_PACK_CANDIDATE".into(),
            severity: taskflow_proto::SelfInspectionSeverity::P2,
            title: "Promote WS-PROMO-BUDGET".into(),
            summary: "high consumption export".into(),
            affected_workspace_ids: vec!["WS-PROMO-BUDGET".into()],
            occurrences: 2,
            recommended_action: Some("OPEN_KNOWLEDGE_PACK".into()),
            evidence: serde_json::json!({}),
            status: taskflow_proto::SelfInspectionFindingStatus::Open,
            snoozed_until: None,
            note: None,
            reopened_from_draft_id: None,
            classification: None,
            confidence: None,
            evidence_refs: vec![],
            linked_draft_id: None,
            linked_todo_id: None,
            occurrence_count: 2,
        };

        emit_proposals_from_self_inspection_findings_inner(
            &repo,
            Some(&git_svc),
            None,
            Some(&tr),
            &["WS-PROMO-BUDGET".into()],
            &[promo_finding],
        )
        .await;

        let all = repo
            .list_governance_knowledge_proposals(None, None, None, None, 20, 0)
            .await
            .unwrap();
        let promo = all
            .proposals
            .iter()
            .find(|p| p.fingerprint == "si_promote_export:WS-PROMO-BUDGET")
            .expect("expected SharedPackPromoteFromExport proposal");
        let paths: Vec<&str> = promo
            .diff_json
            .pointer("/create_request/entries")
            .and_then(serde_json::Value::as_array)
            .unwrap()
            .iter()
            .filter_map(|e| e.get("path").and_then(serde_json::Value::as_str))
            .collect();
        assert_eq!(
            paths,
            vec![
                "README.md",
                "docs/api_contract_spec.md",
                "docs/architecture_baseline.md"
            ]
        );
        assert_eq!(promo.budget_impact_json["entry_count"], 3);
        assert_eq!(promo.budget_impact_json["candidate_count"], 4);
        assert_eq!(promo.budget_impact_json["omitted_paths_count"], 1);
        assert_eq!(
            promo.budget_impact_json["soft_budget_bytes"],
            SHARED_PACK_AUTO_PROMOTE_SOFT_BUDGET_BYTES
        );
        assert_eq!(
            promo.budget_impact_json["max_total_bytes"],
            taskflow_proto::MAX_KNOWLEDGE_PACK_TOTAL_BYTES
        );
        let total_b = promo.budget_impact_json["total_bytes"].as_u64().unwrap() as usize;
        assert!(total_b <= SHARED_PACK_AUTO_PROMOTE_SOFT_BUDGET_BYTES);
        assert_eq!(promo.reason_evidence_json["soft_budget_applied"], true);
        assert_eq!(
            promo.reason_evidence_json["omitted_paths_sample"],
            serde_json::json!(["artifacts/review-2026-12.md"])
        );
        let expected_digest = crate::self_inspection::compute_origin_paths_digest_from_builtin_git(
            &git_svc,
            "WS-PROMO-BUDGET",
            &sha,
            &[
                "README.md".into(),
                "docs/api_contract_spec.md".into(),
                "docs/architecture_baseline.md".into(),
            ],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            promo
                .diff_json
                .pointer("/create_request/origin_metadata/origin_content_digest")
                .and_then(serde_json::Value::as_str),
            Some(expected_digest.as_str())
        );
    }
}
