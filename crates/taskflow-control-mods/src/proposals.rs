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

/// Simulates baseline revision check, secret redaction, capacity/merge rules, and budget impact.
pub async fn dry_run_proposal(
    repo: &TaskFlowRepo,
    proposal: &GovernanceKnowledgeProposal,
    req: Option<&ApplyProposalRequest>,
) -> TaskFlowResult<ProposalDryRunResult> {
    let mut out = ProposalDryRunResult {
        ok: true,
        budget_ok: true,
        affected_workspace_ids: proposal.affected_workspace_ids.clone(),
        ..Default::default()
    };

    let mut secret_ws: BTreeSet<String> = proposal.affected_workspace_ids.iter().cloned().collect();
    if proposal.target_kind == ProposalTargetKind::WorkspaceBinding
        && !proposal.target_id.trim().is_empty()
    {
        secret_ws.insert(proposal.target_id.clone());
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
                let Some(pack) = repo.get_shared_knowledge_pack(&proposal.target_id).await? else {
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
                let after_bytes = proposal
                    .diff_json
                    .get("entries")
                    .and_then(serde_json::Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| {
                                v.get("content_markdown")
                                    .and_then(serde_json::Value::as_str)
                                    .map(|s| s.len() as u64)
                            })
                            .sum()
                    })
                    .unwrap_or(before_bytes);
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

async fn apply_profile_proposal(
    repo: &TaskFlowRepo,
    transport: &AgentTransport,
    proposal: &GovernanceKnowledgeProposal,
    replace_idx: Option<usize>,
) -> TaskFlowResult<(Option<i64>, serde_json::Value)> {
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
    if !follow_ws_ids.is_empty() {
        let _ = crate::resource_sync::broadcast_governance_policy_updates(
            repo,
            transport,
            &follow_ws_ids,
        )
        .await;
    }
    Ok((Some(updated.revision), snapshot))
}

async fn apply_pack_proposal(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    proposal: &GovernanceKnowledgeProposal,
) -> TaskFlowResult<(Option<i64>, serde_json::Value)> {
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
        return Ok((Some(pack.revision), snapshot));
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
    let next_entries: Option<Vec<SharedKnowledgeEntryInput>> = proposal
        .diff_json
        .get("entries")
        .cloned()
        .and_then(|v| serde_json::from_value(v).ok());
    let mut next_origin = pack.origin_metadata.clone();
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
    if !affected_ws_ids.is_empty() {
        let _ = Box::pin(recompute_and_propagate_shared_context_updates(
            repo,
            git_handle,
            transport,
            &affected_ws_ids,
        ))
        .await;
    }
    Ok((Some(updated.revision), snapshot))
}

async fn apply_workspace_binding_proposal(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    proposal: &GovernanceKnowledgeProposal,
) -> TaskFlowResult<(Option<i64>, serde_json::Value)> {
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
                let _ = crate::resource_sync::broadcast_governance_policy_updates(
                    repo,
                    transport,
                    &[ws_id.to_string()],
                )
                .await;
            }
            let _ = GuardEnforcementMode::Advisory;
            Ok((None, snapshot))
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
            let _ = Box::pin(recompute_and_propagate_shared_context_updates(
                repo,
                git_handle,
                transport,
                &[ws_id.to_string()],
            ))
            .await;
            Ok((None, snapshot))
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
            let _ = Box::pin(recompute_and_propagate_shared_context_updates(
                repo,
                git_handle,
                transport,
                &[ws_id.to_string()],
            ))
            .await;
            Ok((None, snapshot))
        }
        GovernanceKnowledgeProposalKind::SharedBindingAutoAttach => {
            let cur = repo.list_workspace_shared_context_bindings(ws_id).await?;
            let snapshot = serde_json::json!({
                "kind": "WORKSPACE_SHARED_BINDINGS",
                "workspace_id": ws_id,
                "bindings": to_binding_inputs(cur.clone()),
            });
            let mut next = to_binding_inputs(cur);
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
                    let _ = Box::pin(recompute_and_propagate_shared_context_updates(
                        repo,
                        git_handle,
                        transport,
                        &[ws_id.to_string()],
                    ))
                    .await;
                }
            }
            Ok((None, snapshot))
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
            ))
        }
    }
}

/// Applies a PENDING proposal under the global serialization mutex.
pub async fn apply_proposal(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    proposal_id: &str,
    req: Option<&ApplyProposalRequest>,
) -> TaskFlowResult<GovernanceKnowledgeProposal> {
    let _guard = proposal_op_mutex().lock().await;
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
    let dry = dry_run_proposal(repo, &proposal, req).await?;
    if dry.conflict {
        return Err(TaskFlowError::Conflict(dry.errors.join("; ")));
    }
    if !dry.ok {
        return Err(TaskFlowError::InvalidRequest(dry.errors.join("; ")));
    }
    let replace_idx = extract_replace_target_index(&proposal, req);
    let (applied_rev, snapshot) = match proposal.target_kind {
        ProposalTargetKind::GovernanceProfile => {
            apply_profile_proposal(repo, transport, &proposal, replace_idx).await?
        }
        ProposalTargetKind::KnowledgePack => {
            apply_pack_proposal(repo, git_handle, transport, &proposal).await?
        }
        ProposalTargetKind::WorkspaceBinding => {
            apply_workspace_binding_proposal(repo, git_handle, transport, &proposal).await?
        }
    };
    repo.claim_and_mark_proposal_applied(
        proposal_id,
        ProposalStatus::ApprovedApplied,
        applied_rev,
        Some(&snapshot),
    )
    .await?
    .ok_or_else(|| {
        TaskFlowError::Conflict(format!(
            "proposal '{proposal_id}' state changed concurrently"
        ))
    })
}

/// Rolls back an AUTO_APPLIED or APPROVED_APPLIED proposal using its captured snapshot.
pub async fn rollback_proposal(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    proposal_id: &str,
) -> TaskFlowResult<GovernanceKnowledgeProposal> {
    let _guard = proposal_op_mutex().lock().await;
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
            let spec: GovernanceProfileSpec =
                serde_json::from_value(snapshot.get("spec").cloned().unwrap_or_default())
                    .map_err(|e| TaskFlowError::Internal(format!("corrupt rollback spec: {e}")))?;
            let category =
                serde_json::from_value(snapshot.get("category").cloned().unwrap_or_default())
                    .map_err(|e| {
                        TaskFlowError::Internal(format!("corrupt rollback category: {e}"))
                    })?;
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
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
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
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok());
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
            if !follow_ws_ids.is_empty() {
                let _ = crate::resource_sync::broadcast_governance_policy_updates(
                    repo,
                    transport,
                    &follow_ws_ids,
                )
                .await;
            }
        }
        "KNOWLEDGE_PACK" => {
            let pack_id = snapshot
                .get("pack_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(&proposal.target_id);
            let entries: Option<Vec<SharedKnowledgeEntryInput>> = snapshot
                .get("entries")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok());
            let origin_metadata = snapshot
                .get("origin_metadata")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok());
            let auto_attach_rules = snapshot
                .get("auto_attach_rules")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok());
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
            if !affected_ws_ids.is_empty() {
                let _ = Box::pin(recompute_and_propagate_shared_context_updates(
                    repo,
                    git_handle,
                    transport,
                    &affected_ws_ids,
                ))
                .await;
            }
        }
        "CREATED_KNOWLEDGE_PACK" => {
            if let Some(pack_id) = snapshot.get("pack_id").and_then(serde_json::Value::as_str) {
                let _ = repo.delete_shared_knowledge_pack(pack_id).await;
            }
        }
        "WORKSPACE_SHARED_BINDINGS" => {
            let ws_id = snapshot
                .get("workspace_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(&proposal.target_id);
            let bindings: Vec<WorkspaceSharedContextBindingInput> = snapshot
                .get("bindings")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            repo.replace_workspace_shared_context_bindings(ws_id, &bindings)
                .await?;
            let _ = Box::pin(recompute_and_propagate_shared_context_updates(
                repo,
                git_handle,
                transport,
                &[ws_id.to_string()],
            ))
            .await;
        }
        "WORKSPACE_GOV_BINDINGS" => {
            let ws_id = snapshot
                .get("workspace_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(&proposal.target_id);
            let bindings: Vec<WorkspaceGovernanceBindingInput> = snapshot
                .get("bindings")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            repo.put_workspace_governance_bindings(ws_id, &bindings)
                .await?;
            let _ = crate::resource_sync::broadcast_governance_policy_updates(
                repo,
                transport,
                &[ws_id.to_string()],
            )
            .await;
        }
        other => {
            return Err(TaskFlowError::Internal(format!(
                "unsupported rollback snapshot kind '{other}'"
            )));
        }
    }
    repo.mark_proposal_rolled_back(proposal_id)
        .await?
        .ok_or_else(|| {
            TaskFlowError::Conflict(format!(
                "proposal '{proposal_id}' could not be marked ROLLED_BACK"
            ))
        })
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
    let res = dry_run_proposal(&lease, &p, body.as_ref().map(|b| &b.0)).await?;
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
