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
            if repo.get_workspace(&proposal.target_id).await.is_err() {
                out.ok = false;
                out.errors.push(format!(
                    "target workspace '{}' not found",
                    proposal.target_id
                ));
                return Ok(out);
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
        let req: CreateSharedKnowledgePackRequest = serde_json::from_value(req_val)
            .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid create_request: {e}")))?;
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
                inputs.push(WorkspaceGovernanceBindingInput {
                    profile_id: pid.to_string(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: next_order,
                });
                repo.put_workspace_governance_bindings(ws_id, &inputs)
                    .await?;
                gov_ws_ids.push(ws_id.to_string());
            }
            let _ = GuardEnforcementMode::Advisory;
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
                        auto_attach_rules,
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

/// Applies a PENDING proposal under the serialization mutex (DB mutations only),
/// then broadcasts remote Agent updates AFTER releasing the mutex.
pub async fn apply_proposal(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    proposal_id: &str,
    req: Option<&ApplyProposalRequest>,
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
            apply_workspace_binding_proposal_db(repo, &proposal).await?
        }
    };
    let updated = match repo
        .claim_and_mark_proposal_applied(
            proposal_id,
            ProposalStatus::ApprovedApplied,
            applied_rev,
            Some(&snapshot),
        )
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

/// Best-effort conversion of Stage 1 self-inspection findings into deduped proposals.
pub async fn emit_proposals_from_self_inspection_findings(
    repo: &TaskFlowRepo,
    findings: &[SelfInspectionFinding],
) {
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
                    .unwrap_or("");
                let owner_ws = f
                    .evidence
                    .get("owner_ws_id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("");
                if consumer_ws.is_empty() || owner_ws.is_empty() {
                    None
                } else {
                    let alias = owner_ws
                        .to_ascii_lowercase()
                        .chars()
                        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                        .collect::<String>();
                    let binding_input = WorkspaceSharedContextBindingInput {
                        alias,
                        source: taskflow_proto::SharedContextBindingSource::WorkspaceExport {
                            source_workspace_id: owner_ws.to_string(),
                            version_mode: SharedVersionMode::FollowLatest,
                            pinned_commit_sha: None,
                            selected_paths: Vec::new(),
                            include_delivery_summary: true,
                        },
                        match_keywords: Vec::new(),
                        sort_order: 0,
                        read_only_notice: None,
                    };
                    let binding_json = serde_json::to_value(&binding_input).unwrap_or_default();
                    Some(UpsertPendingProposalInput {
                        fingerprint: format!("si_repo_silo:{consumer_ws}:{owner_ws}"),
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
            _ => None,
        };
        if let Some(inp) = inp_opt
            && let Err(err) = repo
                .upsert_pending_governance_knowledge_proposal(&inp)
                .await
        {
            tracing::warn!(
                finding_code = %f.code,
                error = %err,
                "failed emitting proposal from self-inspection finding"
            );
        }
    }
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
}
