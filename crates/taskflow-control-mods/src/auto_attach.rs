use crate::{
    agent_transport::AgentTransport,
    builtin_git::BuiltinGitService,
    control_http::{AppHttpError, HttpState, check_admin_auth},
};
use axum::{
    Json,
    extract::{Path, State},
    http::HeaderMap,
};
use modorch::ServiceHandle;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use taskflow_proto::{
    AutoAttachRecommendationItem, AutoAttachRules, DataRepoSyncPolicy, DataStoreLayoutMode,
    GuardEnforcementMode, SharedContextBindingSource, SharedVersionMode, TaskFlowError,
    TaskFlowResult, Workspace, WorkspaceAutoAttachEvaluationResponse,
    WorkspaceGovernanceBindingInput, WorkspaceListQuery, WorkspaceSharedContextBindingInput,
    is_pack_visible_to_workspace, normalize_git_repo_url_for_topology,
};
use taskflow_storage::TaskFlowRepo;

#[derive(Debug, Clone, Deserialize, Default)]
pub(crate) struct EvaluateAutoAttachRequest {
    #[serde(default)]
    pub stack_markers: Vec<String>,
    #[serde(default)]
    pub apply: bool,
}

fn collect_repo_urls_by_mode(ws: &Workspace) -> (Vec<(String, String)>, Vec<String>) {
    let mut writable = Vec::new();
    let mut readonly_norm = Vec::new();
    let Some(ref pds) = ws.process_data_store else {
        return (writable, readonly_norm);
    };
    if !pds.enabled {
        return (writable, readonly_norm);
    }
    if pds.layout_mode == DataStoreLayoutMode::SingleRoot && pds.repos.is_empty() {
        if let Some(norm) = normalize_git_repo_url_for_topology(&pds.git_repo_url) {
            if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                readonly_norm.push(norm);
            } else {
                writable.push(("default".to_string(), norm));
            }
        }
        return (writable, readonly_norm);
    }
    for r in &pds.repos {
        if !r.enabled {
            continue;
        }
        if let Some(norm) = normalize_git_repo_url_for_topology(&r.git_repo_url) {
            if r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                readonly_norm.push(norm);
            } else {
                writable.push((r.repo_id.clone(), norm));
            }
        }
    }
    (writable, readonly_norm)
}

fn owner_group_allowed(
    rules: &AutoAttachRules,
    target_owner_group: &str,
    item_owner: &str,
) -> bool {
    if !rules.owner_groups.is_empty() {
        return rules
            .owner_groups
            .iter()
            .any(|g| g.trim().eq_ignore_ascii_case(target_owner_group.trim()));
    }
    item_owner
        .trim()
        .eq_ignore_ascii_case(target_owner_group.trim())
}

fn matches_markers_or_urls(
    rules: &AutoAttachRules,
    detected_markers_low: &BTreeSet<String>,
    writable_urls: &[(String, String)],
) -> Option<(String, Option<String>)> {
    if !rules.stack_markers.is_empty() {
        let hit_marker = rules
            .stack_markers
            .iter()
            .find(|m| detected_markers_low.contains(&m.trim().to_ascii_lowercase()));
        if let Some(m) = hit_marker {
            let repo_sel = (writable_urls.len() == 1).then(|| writable_urls[0].0.clone());
            return Some((format!("stack_marker:{m}"), repo_sel));
        }
    }
    if !rules.repo_url_globs.is_empty() && !writable_urls.is_empty() {
        let mut matched_repos = Vec::new();
        for (repo_id, norm_url) in writable_urls {
            let matched =
                taskflow_proto::matches_sensitive_path_globs(&rules.repo_url_globs, norm_url);
            if matched {
                matched_repos.push(repo_id.clone());
            }
        }
        if !matched_repos.is_empty() {
            let repo_sel = (matched_repos.len() == 1).then(|| matched_repos[0].clone());
            return Some((format!("repo_url_glob:{:?}", matched_repos), repo_sel));
        }
    }
    None
}

fn sanitize_alias(raw: &str) -> String {
    let mut out = String::new();
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch.to_ascii_lowercase());
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "shared".to_string()
    } else {
        trimmed.chars().take(48).collect()
    }
}

/// Evaluates non-destructive governance profile, knowledge pack, and same-`owner_group`
/// read-only topology export auto-attach recommendations for `ws`.
pub async fn evaluate_workspace_auto_attach(
    repo: &TaskFlowRepo,
    ws: &Workspace,
    detected_stack_markers: &[String],
) -> TaskFlowResult<WorkspaceAutoAttachEvaluationResponse> {
    let autonomy_level = repo.get_automation_policy_auto_bind_level().await?;
    let markers_low: BTreeSet<String> = detected_stack_markers
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let (writable_urls, readonly_urls) = collect_repo_urls_by_mode(ws);

    let existing_gov = repo.get_workspace_governance(&ws.workspace_id).await?;
    let bound_profile_ids: BTreeSet<String> = existing_gov
        .bindings
        .iter()
        .map(|b| b.profile_id.clone())
        .collect();
    let mut gov_recs = Vec::new();
    for prof in repo
        .list_governance_profiles(None, Some(true), None)
        .await?
    {
        if bound_profile_ids.contains(&prof.profile_id) {
            continue;
        }
        let Some(ref rules) = prof.auto_attach_rules else {
            continue;
        };
        if !rules.enabled || !owner_group_allowed(rules, &ws.owner_group, &prof.owner_group) {
            continue;
        }
        if let Some((reason, repo_sel)) =
            matches_markers_or_urls(rules, &markers_low, &writable_urls)
        {
            gov_recs.push(AutoAttachRecommendationItem {
                target_kind: "GOVERNANCE_PROFILE".to_string(),
                target_id: prof.profile_id,
                label: prof.name,
                reason,
                repo_selector: repo_sel,
                default_enforcement: rules.default_enforcement,
            });
        }
    }

    let existing_shared = repo
        .list_workspace_shared_context_bindings(&ws.workspace_id)
        .await?;
    let mut bound_pack_ids = BTreeSet::new();
    let mut bound_export_ws_ids = BTreeSet::new();
    for b in &existing_shared {
        match &b.source {
            SharedContextBindingSource::KnowledgePack { pack_id, .. } => {
                bound_pack_ids.insert(pack_id.clone());
            }
            SharedContextBindingSource::WorkspaceExport {
                source_workspace_id,
                ..
            } => {
                bound_export_ws_ids.insert(source_workspace_id.clone());
            }
        }
    }

    let mut shared_recs = Vec::new();
    for pack in repo.list_shared_knowledge_packs(None, None).await? {
        if bound_pack_ids.contains(&pack.pack_id) {
            continue;
        }
        if !is_pack_visible_to_workspace(
            pack.visibility,
            &pack.owner_group,
            &pack.allowed_workspace_ids,
            &ws.workspace_id,
            &ws.owner_group,
        ) {
            continue;
        }
        let Some(ref rules) = pack.auto_attach_rules else {
            continue;
        };
        if !rules.enabled || !owner_group_allowed(rules, &ws.owner_group, &pack.owner_group) {
            continue;
        }
        if let Some((reason, _)) = matches_markers_or_urls(rules, &markers_low, &writable_urls) {
            shared_recs.push(AutoAttachRecommendationItem {
                target_kind: "KNOWLEDGE_PACK".to_string(),
                target_id: pack.pack_id,
                label: pack.name,
                reason,
                repo_selector: None,
                default_enforcement: None,
            });
        }
    }

    // Same-owner_group read-only repo topology export auto-recommendations (ZERO_COPY_POINTER eligible).
    if !readonly_urls.is_empty() {
        let ro_set: BTreeSet<&str> = readonly_urls.iter().map(String::as_str).collect();
        let all_ws = repo.list_workspaces(&WorkspaceListQuery::default()).await?;
        let mut owner_matches: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for other in all_ws {
            if other.workspace_id == ws.workspace_id
                || !other
                    .owner_group
                    .trim()
                    .eq_ignore_ascii_case(ws.owner_group.trim())
                || bound_export_ws_ids.contains(&other.workspace_id)
            {
                continue;
            }
            let (other_writable, _) = collect_repo_urls_by_mode(&other);
            let hits: Vec<String> = other_writable
                .into_iter()
                .map(|(_, url)| url)
                .filter(|url| ro_set.contains(url.as_str()))
                .collect();
            if !hits.is_empty()
                && let Some(policy) = repo
                    .get_workspace_context_export_if_enabled(&other.workspace_id)
                    .await?
                && taskflow_proto::is_export_visible_to_workspace(
                    policy.enabled,
                    policy.visibility,
                    &other.workspace_id,
                    &other.owner_group,
                    &policy.allowed_consumer_workspace_ids,
                    &ws.workspace_id,
                    &ws.owner_group,
                )
            {
                owner_matches.insert(other.workspace_id, hits);
            }
        }
        for (owner_ws_id, matched_urls) in owner_matches {
            shared_recs.push(AutoAttachRecommendationItem {
                target_kind: "WORKSPACE_EXPORT".to_string(),
                target_id: owner_ws_id.clone(),
                label: format!("Upstream export: {owner_ws_id}"),
                reason: format!("readonly_topology:{:?}", matched_urls),
                repo_selector: None,
                default_enforcement: None,
            });
        }
    }

    Ok(WorkspaceAutoAttachEvaluationResponse {
        workspace_id: ws.workspace_id.clone(),
        autonomy_level,
        applied: false,
        governance_recommendations: gov_recs,
        shared_recommendations: shared_recs,
        applied_governance_profile_ids: Vec::new(),
        applied_shared_aliases: Vec::new(),
    })
}

/// Idempotently appends L1-safe recommended governance & same-`owner_group` shared bindings
/// without removing or modifying any existing user binding.
pub async fn apply_workspace_auto_attach_l1(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    ws_id: &str,
    detected_stack_markers: &[String],
) -> TaskFlowResult<WorkspaceAutoAttachEvaluationResponse> {
    let ws = repo.get_workspace(ws_id).await?;
    let mut eval = evaluate_workspace_auto_attach(repo, &ws, detected_stack_markers).await?;

    if !eval.governance_recommendations.is_empty() {
        let cur_gov = repo.get_workspace_governance(ws_id).await?;
        let mut inputs: Vec<WorkspaceGovernanceBindingInput> = cur_gov
            .bindings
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
            .collect();
        let mut next_order = inputs.iter().map(|i| i.sort_order).max().unwrap_or(-1) + 1;
        for rec in &eval.governance_recommendations {
            if inputs.iter().any(|i| i.profile_id == rec.target_id) {
                continue;
            }
            let mut guard_overrides = Vec::new();
            // L1 auto-attach strictly clamps enforcement to ADVISORY; REQUIRED guards require L2 approval.
            let enf = GuardEnforcementMode::Advisory;
            let detail = repo
                .get_governance_profile_detail(&rec.target_id)
                .await?
                .ok_or_else(|| {
                    TaskFlowError::NotFound(format!(
                        "governance profile '{}' not found",
                        rec.target_id
                    ))
                })?;
            for gr in &detail.profile.spec.guard_rules {
                let repo_selector = if gr.cwd_scope == taskflow_proto::GuardCwdScope::DataRepo {
                    rec.repo_selector.clone()
                } else {
                    None
                };
                guard_overrides.push(taskflow_proto::WorkspaceGuardRuleOverride {
                    rule_id: gr.rule_id.clone(),
                    repo_selector,
                    enforcement: Some(enf),
                    ..Default::default()
                });
            }
            inputs.push(WorkspaceGovernanceBindingInput {
                profile_id: rec.target_id.clone(),
                version_mode: taskflow_proto::GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: Vec::new(),
                extra_charter_rules: Vec::new(),
                guard_overrides,
                extra_guard_rules: Vec::new(),
                sort_order: next_order,
            });
            next_order += 1;
            eval.applied_governance_profile_ids
                .push(rec.target_id.clone());
        }
        if !eval.applied_governance_profile_ids.is_empty() {
            repo.put_workspace_governance_bindings(ws_id, &inputs)
                .await?;
            let _ = crate::resource_sync::broadcast_governance_policy_updates(
                repo,
                transport,
                &[ws_id.to_string()],
            )
            .await;
        }
    }

    if !eval.shared_recommendations.is_empty() {
        let cur_shared = repo.list_workspace_shared_context_bindings(ws_id).await?;
        let mut used_aliases: BTreeSet<String> =
            cur_shared.iter().map(|b| b.alias.clone()).collect();
        let mut inputs: Vec<WorkspaceSharedContextBindingInput> = cur_shared
            .into_iter()
            .map(|b| WorkspaceSharedContextBindingInput {
                alias: b.alias,
                source: b.source,
                match_keywords: b.match_keywords,
                sort_order: b.sort_order,
                read_only_notice: b.read_only_notice,
            })
            .collect();
        let mut next_order = inputs.iter().map(|i| i.sort_order).max().unwrap_or(-1) + 1;
        for rec in &eval.shared_recommendations {
            if inputs.len() >= taskflow_proto::MAX_WORKSPACE_SHARED_BINDINGS {
                break;
            }
            let base_alias = sanitize_alias(&rec.target_id);
            let mut alias = base_alias.clone();
            let mut seq = 2usize;
            while !used_aliases.insert(alias.clone()) {
                alias = format!("{}-{}", base_alias, seq);
                seq += 1;
            }
            let source = match rec.target_kind.as_str() {
                "KNOWLEDGE_PACK" => SharedContextBindingSource::KnowledgePack {
                    pack_id: rec.target_id.clone(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_revision: None,
                },
                "WORKSPACE_EXPORT" => SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: rec.target_id.clone(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: Vec::new(),
                    include_delivery_summary: true,
                },
                _ => continue,
            };
            inputs.push(WorkspaceSharedContextBindingInput {
                alias: alias.clone(),
                source,
                match_keywords: Vec::new(),
                sort_order: next_order,
                read_only_notice: Some("Auto-attached by TaskFlow v2.21 L1".to_string()),
            });
            next_order += 1;
            eval.applied_shared_aliases.push(alias);
        }
        if !eval.applied_shared_aliases.is_empty() {
            repo.replace_workspace_shared_context_bindings(ws_id, &inputs)
                .await?;
            let _ = crate::shared_context_sync::recompute_and_propagate_shared_context_updates(
                repo,
                git_handle,
                transport,
                &[ws_id.to_string()],
            )
            .await;
        }
    }

    eval.applied =
        !eval.applied_governance_profile_ids.is_empty() || !eval.applied_shared_aliases.is_empty();
    Ok(eval)
}

const KNOWN_STACK_MARKERS: &[&str] = &[
    "Cargo.toml",
    "go.mod",
    "package.json",
    "pyproject.toml",
    "Makefile",
    "frontend/index.html",
];

async fn infer_workspace_stack_markers(
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    ws: &Workspace,
    explicit: &[String],
) -> Vec<String> {
    if !explicit.is_empty() {
        return explicit.to_vec();
    }
    let mut found = BTreeSet::new();
    let collect_from_path = |path: &str, out: &mut BTreeSet<String>| {
        let norm = path.replace('\\', "/");
        for &marker in KNOWN_STACK_MARKERS {
            if norm.eq_ignore_ascii_case(marker)
                || norm
                    .rsplit('/')
                    .next()
                    .is_some_and(|name| name.eq_ignore_ascii_case(marker))
            {
                out.insert(marker.to_string());
            }
        }
    };
    if let Some(ref cm) = ws.context_manifest {
        for p in &cm.tier0_charter_files {
            collect_from_path(p, &mut found);
        }
        for p in &cm.tier2_index_files {
            collect_from_path(p, &mut found);
        }
        for f in &cm.feature_context_map {
            for doc in &f.spec_files {
                collect_from_path(doc, &mut found);
            }
            for pref in &f.path_prefixes {
                collect_from_path(pref, &mut found);
            }
        }
    }
    if found.is_empty()
        && let Some(gh) = git_handle
        && let Some(ref head_sha) = ws.head_commit_sha
        && let Ok(git_svc) = gh.acquire()
        && let Ok(blobs) = git_svc
            .list_tree_blobs_at_commit(&ws.workspace_id, head_sha)
            .await
    {
        for b in blobs {
            collect_from_path(&b.path, &mut found);
        }
    }
    found.into_iter().collect()
}

/// Evaluates workspace auto-attach recommendations and routes every match through the unified
/// Proposal engine (`upsert_and_maybe_auto_apply_proposal`), creating `PENDING` L2 proposals by
/// default or auto-applying as `AUTO_APPLIED` (rollbackable) when cluster policy opts into L1.
pub async fn trigger_workspace_auto_attach_by_policy(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    ws_id: &str,
    detected_stack_markers: &[String],
) -> TaskFlowResult<WorkspaceAutoAttachEvaluationResponse> {
    let ws = repo.get_workspace(ws_id).await?;
    let effective_markers =
        infer_workspace_stack_markers(git_handle, &ws, detected_stack_markers).await;
    let mut eval = evaluate_workspace_auto_attach(repo, &ws, &effective_markers).await?;

    for rec in &eval.governance_recommendations {
        let inp = taskflow_proto::UpsertPendingProposalInput {
            fingerprint: format!("auto_attach:gov:{ws_id}:{}", rec.target_id),
            kind: taskflow_proto::GovernanceKnowledgeProposalKind::GovAutoBindWorkspace,
            autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
            target_kind: taskflow_proto::ProposalTargetKind::WorkspaceBinding,
            target_id: ws_id.to_string(),
            title: format!("建议绑定工程规程 '{}' ({ws_id})", rec.label),
            summary: format!(
                "根据 {} 自动推荐绑定工程规程 {}。",
                rec.reason, rec.target_id
            ),
            diff_json: serde_json::json!({
                "profile_id": rec.target_id,
                "repo_selector": rec.repo_selector,
                "enforcement": "ADVISORY",
                "reason": rec.reason,
            }),
            affected_workspace_ids: vec![ws_id.to_string()],
            budget_impact_json: serde_json::json!({}),
            reason_evidence_json: serde_json::json!({
                "source": "AUTO_ATTACH",
                "reason": rec.reason,
            }),
            base_revision: 0,
        };
        if let Some(prop) = crate::proposals::upsert_and_maybe_auto_apply_proposal(
            repo,
            git_handle,
            Some(transport),
            inp,
        )
        .await?
            && prop.status == taskflow_proto::ProposalStatus::AutoApplied
        {
            eval.applied_governance_profile_ids
                .push(rec.target_id.clone());
        }
    }

    let cur_shared = repo.list_workspace_shared_context_bindings(ws_id).await?;
    let mut used_aliases: BTreeSet<String> = cur_shared.iter().map(|b| b.alias.clone()).collect();
    for rec in &eval.shared_recommendations {
        let base_alias = sanitize_alias(&rec.target_id);
        let mut alias = base_alias.clone();
        let mut seq = 2usize;
        while !used_aliases.insert(alias.clone()) {
            alias = format!("{base_alias}-{seq}");
            seq += 1;
        }
        let source = match rec.target_kind.as_str() {
            "KNOWLEDGE_PACK" => SharedContextBindingSource::KnowledgePack {
                pack_id: rec.target_id.clone(),
                version_mode: SharedVersionMode::FollowLatest,
                pinned_revision: None,
            },
            "WORKSPACE_EXPORT" => SharedContextBindingSource::WorkspaceExport {
                source_workspace_id: rec.target_id.clone(),
                version_mode: SharedVersionMode::FollowLatest,
                pinned_commit_sha: None,
                selected_paths: Vec::new(),
                include_delivery_summary: true,
            },
            _ => continue,
        };
        let binding_input = WorkspaceSharedContextBindingInput {
            alias: alias.clone(),
            source,
            match_keywords: Vec::new(),
            sort_order: 0,
            read_only_notice: Some("Auto-attached by TaskFlow v2.21".to_string()),
        };
        let binding_json = serde_json::to_value(&binding_input).unwrap_or_default();
        let inp = taskflow_proto::UpsertPendingProposalInput {
            fingerprint: format!(
                "auto_attach:shared:{ws_id}:{}:{}",
                rec.target_kind, rec.target_id
            ),
            kind: taskflow_proto::GovernanceKnowledgeProposalKind::SharedBindingAutoAttach,
            autonomy_level: taskflow_proto::AutonomyLevel::L2HumanApprovalRequired,
            target_kind: taskflow_proto::ProposalTargetKind::WorkspaceBinding,
            target_id: ws_id.to_string(),
            title: format!("建议挂载共享上下文 '{}' ({ws_id})", rec.label),
            summary: format!("根据 {} 自动推荐挂载 {}。", rec.reason, rec.target_id),
            diff_json: serde_json::json!({
                "action": "ATTACH_AUTO_RECOMMENDATION",
                "binding": binding_json,
                "reason": rec.reason,
            }),
            affected_workspace_ids: vec![ws_id.to_string()],
            budget_impact_json: serde_json::json!({}),
            reason_evidence_json: serde_json::json!({
                "source": "AUTO_ATTACH",
                "reason": rec.reason,
            }),
            base_revision: 0,
        };
        if let Some(prop) = crate::proposals::upsert_and_maybe_auto_apply_proposal(
            repo,
            git_handle,
            Some(transport),
            inp,
        )
        .await?
            && prop.status == taskflow_proto::ProposalStatus::AutoApplied
        {
            eval.applied_shared_aliases.push(alias);
        }
    }

    eval.applied =
        !eval.applied_governance_profile_ids.is_empty() || !eval.applied_shared_aliases.is_empty();
    Ok(eval)
}

pub(crate) async fn post_evaluate_workspace_auto_attach(
    State(s): State<HttpState>,
    headers: HeaderMap,
    Path(ws_id): Path<String>,
    body: Option<Json<EvaluateAutoAttachRequest>>,
) -> Result<Json<WorkspaceAutoAttachEvaluationResponse>, AppHttpError> {
    check_admin_auth(&s, &headers)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let lease = s
        .repo_handle
        .acquire()
        .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
    let resp = if req.apply {
        apply_workspace_auto_attach_l1(
            &lease,
            Some(&s.git_handle),
            &s.transport,
            &ws_id,
            &req.stack_markers,
        )
        .await?
    } else {
        let ws = lease.get_workspace(&ws_id).await?;
        evaluate_workspace_auto_attach(&lease, &ws, &req.stack_markers).await?
    };
    Ok(Json(resp))
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{
        CreateGovernanceProfileRequest, CreateWorkspaceRequest, DataRepoConfig, GitRepoSource,
        GovernanceGuardRule, GovernanceProfileCategory, GovernanceProfileSpec, GuardCwdScope,
        ProcessDataStoreConfig, UpdateWorkspaceContextExportRequest, WorkspaceExportVisibility,
    };

    fn mk_ws(id: &str, grp: &str, pds: Option<ProcessDataStoreConfig>) -> CreateWorkspaceRequest {
        CreateWorkspaceRequest {
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            workspace_id: Some(id.into()),
            name: id.into(),
            work_dir: None,
            owner_group: grp.into(),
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
            process_data_store: pds,
            seed_files: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            auto_review_override: None,
            context_manifest: None,
            governance_bindings: vec![],
            resource_bindings: vec![],
        }
    }

    #[tokio::test]
    async fn auto_attach_matches_markers_topology_enforces_group_isolation_and_is_idempotent() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected(String::new());

        repo.create_governance_profile(CreateGovernanceProfileRequest {
            slug: "aa-rust".into(),
            name: "AA Rust".into(),
            category: GovernanceProfileCategory::Stack,
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            enabled: true,
            spec: GovernanceProfileSpec {
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "aa-check".into(),
                    name: "AA Check".into(),
                    file_globs: vec!["**/*.rs".into()],
                    cwd_scope: GuardCwdScope::DataRepo,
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
            auto_attach_rules: Some(AutoAttachRules {
                enabled: true,
                owner_groups: vec!["core".into()],
                stack_markers: vec!["Cargo.toml".into()],
                repo_url_globs: vec![],
                default_enforcement: Some(GuardEnforcementMode::Advisory),
            }),
        })
        .await
        .unwrap();

        let up_pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![DataRepoConfig {
                repo_id: "svc-api".into(),
                mount_path: "svc-api".into(),
                git_repo_url: "https://github.com/muidea/svc-api.git".into(),
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                enabled: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        let dn_pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "dn-app".into(),
                    mount_path: "dn-app".into(),
                    git_repo_url: "https://github.com/muidea/dn-app.git".into(),
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    enabled: true,
                    ..Default::default()
                },
                DataRepoConfig {
                    repo_id: "ro-api".into(),
                    mount_path: "deps/svc-api".into(),
                    git_repo_url: "git@github.com:MuIdea/svc-api.git".into(),
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    enabled: true,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        repo.create_workspace(mk_ws("WS-UP-SAME", "core", Some(up_pds.clone())), None)
            .await
            .unwrap();
        repo.create_workspace(mk_ws("WS-UP-OTHER", "other", Some(up_pds)), None)
            .await
            .unwrap();
        let (ws_dn, _) = repo
            .create_workspace(mk_ws("WS-DN", "core", Some(dn_pds)), None)
            .await
            .unwrap();

        for up in ["WS-UP-SAME", "WS-UP-OTHER"] {
            repo.upsert_workspace_context_export(
                up,
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::OwnerGroup,
                    include_delivery_summary: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }

        let preview = evaluate_workspace_auto_attach(&repo, &ws_dn, &["Cargo.toml".into()])
            .await
            .unwrap();
        assert_eq!(preview.governance_recommendations.len(), 1);
        assert_eq!(
            preview.governance_recommendations[0]
                .repo_selector
                .as_deref(),
            Some("dn-app")
        );
        assert_eq!(preview.shared_recommendations.len(), 1);
        assert_eq!(preview.shared_recommendations[0].target_id, "WS-UP-SAME");

        let applied = apply_workspace_auto_attach_l1(
            &repo,
            None,
            &transport,
            "WS-DN",
            &["Cargo.toml".into()],
        )
        .await
        .unwrap();
        assert!(applied.applied);
        assert_eq!(applied.applied_governance_profile_ids, vec!["gov-aa-rust"]);
        assert_eq!(applied.applied_shared_aliases.len(), 1);

        // Idempotent second run applies nothing new.
        let second = apply_workspace_auto_attach_l1(
            &repo,
            None,
            &transport,
            "WS-DN",
            &["Cargo.toml".into()],
        )
        .await
        .unwrap();
        assert!(!second.applied);
    }

    #[tokio::test]
    async fn rcy_055e_f02_explicit_export_visibility_and_l1_advisory_clamp() {
        let repo = taskflow_storage::TaskFlowRepo::connect("sqlite::memory:")
            .await
            .unwrap();
        let transport = AgentTransport::disconnected(String::new());
        let up_pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![DataRepoConfig {
                repo_id: "svc-api".into(),
                mount_path: "svc-api".into(),
                git_repo_url: "https://github.com/muidea/svc-api.git".into(),
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                enabled: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        let dn_pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![DataRepoConfig {
                repo_id: "ro-api".into(),
                mount_path: "deps/svc-api".into(),
                git_repo_url: "https://github.com/muidea/svc-api.git".into(),
                sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                enabled: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        repo.create_workspace(mk_ws("WS-EXP-PRIV", "core", Some(up_pds.clone())), None)
            .await
            .unwrap();
        repo.create_workspace(mk_ws("WS-EXP-ALLOW", "core", Some(up_pds)), None)
            .await
            .unwrap();
        let (ws_dn, _) = repo
            .create_workspace(mk_ws("WS-DN-F02", "core", Some(dn_pds)), None)
            .await
            .unwrap();
        repo.upsert_workspace_context_export(
            "WS-EXP-PRIV",
            UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: WorkspaceExportVisibility::ExplicitWorkspaces,
                allowed_consumer_workspace_ids: vec!["WS-OTHER".into()],
                include_delivery_summary: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        repo.upsert_workspace_context_export(
            "WS-EXP-ALLOW",
            UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: WorkspaceExportVisibility::ExplicitWorkspaces,
                allowed_consumer_workspace_ids: vec!["WS-DN-F02".into()],
                include_delivery_summary: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        repo.create_governance_profile(CreateGovernanceProfileRequest {
            slug: "f02-req-prof".into(),
            name: "F02 Required Profile".into(),
            category: GovernanceProfileCategory::Stack,
            owner_group: "core".into(),
            tags: vec![],
            description: String::new(),
            enabled: true,
            spec: GovernanceProfileSpec {
                guard_rules: vec![GovernanceGuardRule {
                    rule_id: "g-req".into(),
                    name: "Required Guard".into(),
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
                    covers_rule_tags: vec![],
                }],
                ..Default::default()
            },
            auto_attach_rules: Some(AutoAttachRules {
                enabled: true,
                owner_groups: vec!["core".into()],
                stack_markers: vec!["Cargo.toml".into()],
                repo_url_globs: vec![],
                default_enforcement: Some(GuardEnforcementMode::Required),
            }),
        })
        .await
        .unwrap();

        let eval = evaluate_workspace_auto_attach(&repo, &ws_dn, &["Cargo.toml".into()])
            .await
            .unwrap();
        assert_eq!(eval.shared_recommendations.len(), 1);
        assert_eq!(eval.shared_recommendations[0].target_id, "WS-EXP-ALLOW");

        let _ = apply_workspace_auto_attach_l1(
            &repo,
            None,
            &transport,
            "WS-DN-F02",
            &["Cargo.toml".into()],
        )
        .await
        .unwrap();
        let gov = repo.get_workspace_governance("WS-DN-F02").await.unwrap();
        let ov = &gov.bindings[0].guard_overrides[0];
        assert_eq!(ov.enforcement, Some(GuardEnforcementMode::Advisory));
        let shared = repo
            .list_workspace_shared_context_bindings("WS-DN-F02")
            .await
            .unwrap();
        assert_eq!(shared.len(), 1);
    }
}
