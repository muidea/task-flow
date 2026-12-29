use crate::{agent_transport::AgentTransport, builtin_git::BuiltinGitService};
use modorch::ServiceHandle;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use taskflow_proto::{
    ApiErrorBody, CONTRACT_POINTER_MAX_JSON_BYTES, ContractPointerEntry, ContractPointerFileRef,
    DataRepoExportSnapshot, DataRepoSyncPolicy, DataStoreLayoutMode,
    MAX_KNOWLEDGE_PACK_TOTAL_BYTES, MAX_SHARED_DOC_BYTES, MAX_WORKSPACE_SHARED_TOTAL_BYTES,
    NodeAdminStatus, NodeHealthStatus, OriginSyncMode, ResolvedSharedContextFile,
    ResolvedSharedContextFileSummary, ResolvedSharedContextPayload, SHARED_SUMMARY_FILENAME,
    SharedBindingSyncHealth, SharedContextAnchorEntry, SharedContextBindingSource,
    SharedContextBindingStatus, SharedKnowledgeEntryInput, SharedMaterializationMode,
    SharedVersionMode, SyncWorkspaceSharedContextRequest, SyncWorkspaceSharedContextResponse,
    TaskFlowError, TaskFlowResult, TaskItemStatus, UpdateSharedKnowledgePackRequest, Workspace,
    WorkspaceContextExportPolicy, WorkspaceSharedContextBindingInput, WorkspaceStatus,
    compute_sha256_hex, compute_shared_context_bundle_digest, is_export_visible_to_workspace,
    is_exportable_workspace_path, is_pack_visible_to_workspace, matches_export_policy_path,
    normalize_git_repo_url_for_topology, validate_shared_text_bytes,
};
use taskflow_storage::TaskFlowRepo;
use tokio::{sync::Semaphore, task::JoinSet};

const SHARED_INDEX_HEADROOM_BYTES: u64 = 16 * 1024;
const FRESHNESS_BARRIER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Debug, Clone, Default)]
pub struct PreTurnFreshnessOutcome {
    pub gov_synced: bool,
    pub shared_synced: bool,
    pub warnings: Vec<String>,
    pub blocked_reason: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ResolvedSharedContextEvaluation {
    pub payload: ResolvedSharedContextPayload,
    pub binding_statuses: Vec<SharedContextBindingStatus>,
    pub total_bytes: u64,
    pub raw_unisolated_bytes: u64,
    pub quota_isolated_aliases: Vec<String>,
    pub total_redaction_hits: usize,
    pub warnings: Vec<String>,
    pub conflicts: Vec<String>,
    pub upstream_newer_available: bool,
}

pub(crate) async fn collect_workspace_redaction_secrets(
    repo: &TaskFlowRepo,
    workspace_id: &str,
) -> Vec<String> {
    let mut secrets = Vec::new();
    if let Ok(payload) = repo.build_workspace_resources_payload(workspace_id).await {
        for entry in payload.redaction_secrets {
            let trimmed = entry.value.trim();
            if trimmed.chars().count() >= 4 {
                secrets.push(entry.value);
            }
        }
    }
    let orch = repo.derive_orchestrator_token(workspace_id);
    if orch.trim().chars().count() >= 4 {
        secrets.push(orch);
    }
    secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    secrets.dedup();
    secrets
}

pub(crate) fn scrub_shared_text(raw: &str, extra_secrets: &[String]) -> (String, usize) {
    let before = raw.matches("[REDACTED").count();
    let scrubbed = crate::context_refresh::sanitize_document_inline_secrets_preserve_layout(
        raw,
        extra_secrets,
    );
    let after = scrubbed.matches("[REDACTED").count();
    (scrubbed, after.saturating_sub(before))
}

async fn build_source_delivery_summary_markdown(
    repo: &TaskFlowRepo,
    source_ws: &Workspace,
    max_entries: u32,
    source_secrets: &[String],
) -> (String, usize) {
    let items = repo
        .list_workspace_items(&source_ws.workspace_id)
        .await
        .unwrap_or_default();
    let mut eligible: Vec<_> = items
        .into_iter()
        .filter(|it| {
            matches!(
                it.status,
                TaskItemStatus::Completed | TaskItemStatus::SessionIdle
            ) || it.turn_harvest.is_some()
        })
        .collect();
    eligible.sort_by(|a, b| {
        let ta = a.completed_at.as_deref().unwrap_or(&a.updated_at);
        let tb = b.completed_at.as_deref().unwrap_or(&b.updated_at);
        tb.cmp(ta).then_with(|| b.item_id.cmp(&a.item_id))
    });
    eligible.truncate(max_entries.clamp(1, 20) as usize);

    let mut raw = format!(
        "# Upstream Delivery Summary: {} ({})\n\n",
        source_ws.name, source_ws.workspace_id
    );
    if eligible.is_empty() {
        raw.push_str("_No completed delivery items recorded yet._\n");
    } else {
        for it in eligible {
            let ts = it.completed_at.as_deref().unwrap_or(&it.updated_at);
            raw.push_str(&format!("- **{} / {}** ({ts})\n", it.task_id, it.name));
            if let Some(ref h) = it.turn_harvest {
                if !h.summary.trim().is_empty() {
                    raw.push_str(&format!("  - Summary: {}\n", h.summary.trim()));
                }
                if !h.deliverables.workspace_docs.is_empty() {
                    raw.push_str(&format!(
                        "  - Docs: {}\n",
                        h.deliverables.workspace_docs.join(", ")
                    ));
                }
                if let Some(ref tag) = h.deliverables.release_tag
                    && !tag.trim().is_empty()
                {
                    raw.push_str(&format!("  - Release: {}\n", tag.trim()));
                }
            } else if let Some(preview) =
                crate::subsession_lifecycle::extract_outcome_preview(it.structured_outcome.as_ref())
            {
                let single_line = preview.replace(['\r', '\n'], " ");
                raw.push_str(&format!("  - Outcome: {}\n", single_line.trim()));
            }
        }
    }
    scrub_shared_text(&raw, source_secrets)
}

fn short_sha(sha: &str) -> &str {
    let end = sha.len().min(7);
    &sha[..end]
}

fn render_shared_index_markdown(
    statuses: &[SharedContextBindingStatus],
    notices: &BTreeMap<String, String>,
    contract_pointers: &[ContractPointerEntry],
) -> String {
    if statuses.is_empty() {
        return String::new();
    }
    let mut out = String::from(
        "# Shared Context Index (Read-Only)\n\n> Managed by TaskFlow Control. Strictly read-only — never modify, commit, or re-export.\n\n",
    );
    for st in statuses {
        if !st.authorized {
            out.push_str(&format!(
                "## `{}` (`{}`) — UNAUTHORIZED\n\n",
                st.alias, st.source_ref_id
            ));
            continue;
        }
        if st.sync_health == SharedBindingSyncHealth::QuotaIsolated {
            out.push_str(&format!(
                "## `{}` (`{}`) — QUOTA_ISOLATED\n",
                st.alias, st.source_label
            ));
            if let Some(ref detail) = st.quota_detail {
                out.push_str(&format!("- Warning: {detail}\n"));
            }
            out.push('\n');
            continue;
        }
        let mut suffix_parts = Vec::new();
        if st.materialization_mode == SharedMaterializationMode::ZeroCopyPointer {
            suffix_parts.push("ZERO_COPY_POINTER");
        }
        if st.sync_health == SharedBindingSyncHealth::Cold {
            suffix_parts.push("COLD (auto-demoted from hot anchor)");
        }
        let header_suffix = if suffix_parts.is_empty() {
            String::new()
        } else {
            format!(" — {}", suffix_parts.join(" · "))
        };
        out.push_str(&format!(
            "## `{}` (`{}`){header_suffix}\n",
            st.alias, st.source_label
        ));
        if let Some(note) = notices.get(&st.alias)
            && !note.trim().is_empty()
        {
            out.push_str(&format!("- Notice: {}\n", note.trim()));
        }
        let ptrs: Vec<&ContractPointerEntry> = contract_pointers
            .iter()
            .filter(|cp| cp.alias == st.alias)
            .collect();
        for cp in &ptrs {
            let sha_part = cp
                .commit_sha
                .as_deref()
                .map(|s| format!("@{}", short_sha(s)))
                .unwrap_or_default();
            out.push_str(&format!(
                "- ZERO_COPY_POINTER -> `$TASKFLOW_DATA_DIR/{}` ({}{sha_part})\n",
                cp.consumer_mount_path, cp.source_repo_id
            ));
            for f in &cp.files {
                let sha_short = &f.sha256[..f.sha256.len().min(12)];
                out.push_str(&format!(
                    "  - `{}` ({} bytes, {} lines, sha256:{sha_short})\n",
                    f.rel_path, f.size_bytes, f.line_count
                ));
            }
            for ov in &cp.oversized_paths {
                out.push_str(&format!(
                    "  - Warning: EXPORT_FILE_EXCEEDS_LIMIT: `{ov}` (read directly from `$TASKFLOW_DATA_DIR/{}`)\n",
                    cp.consumer_mount_path
                ));
            }
        }
        if st.files.is_empty() && ptrs.is_empty() {
            out.push_str("- _(no files materialized)_\n");
        } else {
            for f in &st.files {
                let sha_short = &f.sha256[..f.sha256.len().min(12)];
                out.push_str(&format!(
                    "- `{}` ({} bytes, sha256:{sha_short})\n",
                    f.rel_path, f.size_bytes
                ));
            }
        }
        for w in &st.warnings {
            if w.contains("EXPORT_FILE_EXCEEDS_LIMIT") {
                out.push_str(&format!("- Warning: {w}\n"));
            }
        }
        out.push('\n');
    }
    out
}

/// Resolves all Track 1 & Track 2 bindings for `consumer_ws` using Control SQLite and BuiltinGit.
/// Guarantees `_shared_index.md` and `bundle_digest` depend ONLY on resolved (pinned) versions,
/// keeping pinned consumers byte-for-byte immutable when upstream publishes newer versions.
/// By default (`isolate_quota_overflow = true`), any single binding exceeding `PER_BINDING_MAX_BYTES`
/// or pushing the workspace past `MAX_WORKSPACE_SHARED_TOTAL_BYTES` is isolated (`QUOTA_ISOLATED`)
/// without stalling healthy sibling bindings.
pub async fn resolve_workspace_shared_context(
    repo: &TaskFlowRepo,
    git_opt: Option<&BuiltinGitService>,
    consumer_ws: &Workspace,
    candidate_bindings: Option<&[WorkspaceSharedContextBindingInput]>,
) -> TaskFlowResult<ResolvedSharedContextEvaluation> {
    resolve_workspace_shared_context_with_options(
        repo,
        git_opt,
        consumer_ws,
        candidate_bindings,
        true,
    )
    .await
}

pub async fn resolve_workspace_shared_context_with_options(
    repo: &TaskFlowRepo,
    git_opt: Option<&BuiltinGitService>,
    consumer_ws: &Workspace,
    candidate_bindings: Option<&[WorkspaceSharedContextBindingInput]>,
    isolate_quota_overflow: bool,
) -> TaskFlowResult<ResolvedSharedContextEvaluation> {
    let inputs: Vec<(String, WorkspaceSharedContextBindingInput)> = match candidate_bindings {
        Some(slice) => slice
            .iter()
            .enumerate()
            .map(|(i, b)| (format!("preview-{i}"), b.clone()))
            .collect(),
        None => repo
            .list_workspace_shared_context_bindings(&consumer_ws.workspace_id)
            .await?
            .into_iter()
            .map(|b| {
                (
                    b.binding_id,
                    WorkspaceSharedContextBindingInput {
                        alias: b.alias,
                        source: b.source,
                        match_keywords: b.match_keywords,
                        sort_order: b.sort_order,
                        read_only_notice: b.read_only_notice,
                    },
                )
            })
            .collect(),
    };

    if inputs.is_empty() {
        return Ok(ResolvedSharedContextEvaluation::default());
    }

    let mut files: Vec<ResolvedSharedContextFile> = Vec::new();
    let mut contract_pointers: Vec<ContractPointerEntry> = Vec::new();
    let mut binding_statuses: Vec<SharedContextBindingStatus> = Vec::new();
    let automation_settings = repo
        .get_automation_policy_settings()
        .await
        .unwrap_or_default();
    let effective_per_binding_max_bytes = automation_settings
        .per_binding_max_bytes
        .max(taskflow_proto::MIN_PER_BINDING_MAX_BYTES);
    let sync_states_map: BTreeMap<String, taskflow_proto::SharedBindingSyncStateRecord> = repo
        .list_shared_binding_sync_states(&consumer_ws.workspace_id)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|s| (s.alias.to_ascii_lowercase(), s))
        .collect();
    let consumer_ro_repos: BTreeMap<String, (String, String)> = {
        let mut m = BTreeMap::new();
        if let Some(ref pds) = consumer_ws.process_data_store
            && pds.enabled
        {
            if pds.layout_mode == DataStoreLayoutMode::SingleRoot && pds.repos.is_empty() {
                if pds.sync_policy == DataRepoSyncPolicy::ReadOnlyPull
                    && let Some(norm) = normalize_git_repo_url_for_topology(&pds.git_repo_url)
                {
                    m.insert(norm, ("default".to_string(), ".".to_string()));
                }
            } else {
                for r in &pds.repos {
                    if r.enabled
                        && r.sync_policy == DataRepoSyncPolicy::ReadOnlyPull
                        && let Some(norm) = normalize_git_repo_url_for_topology(&r.git_repo_url)
                    {
                        m.insert(norm, (r.repo_id.clone(), r.effective_mount_path()));
                    }
                }
            }
        }
        m
    };
    let mut anchor_hints: Vec<String> = Vec::new();
    let mut anchor_entries: Vec<SharedContextAnchorEntry> = Vec::new();
    let mut upstream_updates: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let mut sync_warnings: Vec<String> = Vec::new();
    let mut conflicts: Vec<String> = Vec::new();
    let mut quota_isolated_aliases: Vec<String> = Vec::new();
    let mut notices: BTreeMap<String, String> = BTreeMap::new();
    let mut total_redaction_hits = 0usize;
    let mut accepted_files_bytes = 0u64;
    let mut raw_unisolated_bytes = 0u64;
    let mut seen_rel_paths = BTreeSet::new();
    let mut any_upstream_newer = false;
    let empty_secrets: Vec<String> = Vec::new();

    for (binding_id, inp) in inputs {
        if let Some(ref note) = inp.read_only_notice
            && !note.trim().is_empty()
        {
            notices.insert(inp.alias.clone(), note.trim().to_string());
        }
        match inp.source {
            SharedContextBindingSource::KnowledgePack {
                pack_id,
                version_mode,
                pinned_revision,
            } => {
                let mut b_warns = Vec::new();
                let mut b_files: Vec<ResolvedSharedContextFileSummary> = Vec::new();
                let mut b_bytes = 0u64;
                let mut b_redactions = 0usize;
                let Some(pack) = repo.get_shared_knowledge_pack(&pack_id).await? else {
                    let msg = format!(
                        "binding '{}': knowledge pack '{pack_id}' not found",
                        inp.alias
                    );
                    b_warns.push(msg.clone());
                    warnings.push(msg);
                    binding_statuses.push(SharedContextBindingStatus {
                        binding_id,
                        alias: inp.alias,
                        source_kind: "KNOWLEDGE_PACK".into(),
                        source_ref_id: pack_id,
                        source_label: "pack:missing".into(),
                        version_mode,
                        resolved_version: None,
                        latest_version: None,
                        upstream_newer_available: false,
                        authorized: false,
                        file_count: 0,
                        total_bytes: 0,
                        redaction_hits: 0,
                        warnings: b_warns,
                        files: vec![],
                        recent_hit_count: 0,
                        last_hit_at: None,
                        sync_health: SharedBindingSyncHealth::Missing,
                        quota_detail: None,
                        materialization_mode: SharedMaterializationMode::default(),
                        pointer_mount_path: None,
                        zero_hit_streak: 0,
                        is_cold: false,
                        auto_sync_enabled: false,
                        section_hints: Vec::new(),
                    });
                    continue;
                };
                let authorized = is_pack_visible_to_workspace(
                    pack.visibility,
                    &pack.owner_group,
                    &pack.allowed_workspace_ids,
                    &consumer_ws.workspace_id,
                    &consumer_ws.owner_group,
                );
                if !authorized {
                    let msg = format!(
                        "binding '{}': access revoked or unauthorized for knowledge pack '{pack_id}'",
                        inp.alias
                    );
                    b_warns.push(msg.clone());
                    warnings.push(msg);
                    binding_statuses.push(SharedContextBindingStatus {
                        binding_id,
                        alias: inp.alias,
                        source_kind: "KNOWLEDGE_PACK".into(),
                        source_ref_id: pack_id,
                        source_label: format!("pack:{}@unauthorized", pack.slug),
                        version_mode,
                        resolved_version: None,
                        latest_version: Some(format!("r{}", pack.revision)),
                        upstream_newer_available: false,
                        authorized: false,
                        file_count: 0,
                        total_bytes: 0,
                        redaction_hits: 0,
                        warnings: b_warns,
                        files: vec![],
                        recent_hit_count: 0,
                        last_hit_at: None,
                        sync_health: SharedBindingSyncHealth::Unauthorized,
                        quota_detail: None,
                        materialization_mode: SharedMaterializationMode::default(),
                        pointer_mount_path: None,
                        zero_hit_streak: 0,
                        is_cold: false,
                        auto_sync_enabled: false,
                        section_hints: Vec::new(),
                    });
                    continue;
                }
                let (resolved_rev, raw_entries) = match version_mode {
                    SharedVersionMode::PinnedRevision => {
                        let req_rev = pinned_revision.unwrap_or(pack.revision);
                        match repo
                            .get_shared_knowledge_pack_revision(&pack_id, req_rev)
                            .await?
                        {
                            Some(snap) => (snap.revision, snap.entries),
                            None => {
                                let msg = format!(
                                    "binding '{}': pack '{pack_id}' revision r{req_rev} missing",
                                    inp.alias
                                );
                                b_warns.push(msg.clone());
                                warnings.push(msg);
                                (req_rev, Vec::new())
                            }
                        }
                    }
                    _ => (pack.revision, pack.entries.clone()),
                };
                let newer = pack.revision > resolved_rev;
                if newer {
                    any_upstream_newer = true;
                    upstream_updates.push(format!(
                        "{}: pack '{}' pinned at r{resolved_rev}, latest is r{}",
                        inp.alias, pack.slug, pack.revision
                    ));
                }
                let source_label = format!("pack:{}@r{resolved_rev}", pack.slug);
                let mut key_rel_paths = Vec::new();
                let mut b_resolved_files = Vec::new();
                let mut b_section_hints = Vec::new();
                for entry in raw_entries {
                    let (scrubbed, hits) =
                        scrub_shared_text(&entry.content_markdown, &empty_secrets);
                    b_redactions += hits;
                    total_redaction_hits += hits;
                    let rel_path = format!("packs/{}/{}", inp.alias, entry.path);
                    if !seen_rel_paths.insert(rel_path.to_ascii_lowercase()) {
                        conflicts.push(format!("duplicate materialized path '{rel_path}'"));
                        continue;
                    }
                    if b_section_hints.len() < 4 {
                        for h in
                            taskflow_proto::extract_structured_doc_headings(&rel_path, &scrubbed)
                        {
                            if b_section_hints.len() >= 4 {
                                break;
                            }
                            b_section_hints
                                .push(format!("{} (L{}-L{})", h.title, h.start_line, h.end_line));
                        }
                    }
                    let size_bytes = scrubbed.len() as u64;
                    let sha256 = compute_sha256_hex(scrubbed.as_bytes());
                    b_bytes = b_bytes.saturating_add(size_bytes);
                    key_rel_paths.push(rel_path.clone());
                    b_files.push(ResolvedSharedContextFileSummary {
                        rel_path: rel_path.clone(),
                        source_label: source_label.clone(),
                        sha256: sha256.clone(),
                        size_bytes,
                    });
                    b_resolved_files.push(ResolvedSharedContextFile {
                        rel_path,
                        source_label: source_label.clone(),
                        sha256,
                        size_bytes,
                        content: scrubbed,
                    });
                }
                raw_unisolated_bytes = raw_unisolated_bytes.saturating_add(b_bytes);
                let exceeds_per_binding = b_bytes > effective_per_binding_max_bytes;
                let exceeds_total = accepted_files_bytes
                    .saturating_add(b_bytes)
                    .saturating_add(SHARED_INDEX_HEADROOM_BYTES)
                    > MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64;
                let (mut sync_health, quota_detail, sync_warning) = if isolate_quota_overflow
                    && (exceeds_per_binding || exceeds_total)
                {
                    let detail = if exceeds_per_binding {
                        format!(
                            "QUOTA_ISOLATED: {b_bytes} > {effective_per_binding_max_bytes} bytes (per-binding cap; stale/omitted)"
                        )
                    } else {
                        format!(
                            "QUOTA_ISOLATED: {} > {MAX_WORKSPACE_SHARED_TOTAL_BYTES} bytes (workspace cap; stale/omitted)",
                            accepted_files_bytes
                                .saturating_add(b_bytes)
                                .saturating_add(SHARED_INDEX_HEADROOM_BYTES)
                        )
                    };
                    let wmsg = format!("binding '{}': {detail}", inp.alias);
                    b_warns.push(detail.clone());
                    warnings.push(wmsg.clone());
                    sync_warnings.push(wmsg);
                    quota_isolated_aliases.push(inp.alias.clone());
                    b_files.clear();
                    key_rel_paths.clear();
                    (
                        SharedBindingSyncHealth::QuotaIsolated,
                        Some(detail.clone()),
                        Some(detail),
                    )
                } else {
                    accepted_files_bytes = accepted_files_bytes.saturating_add(b_bytes);
                    files.extend(b_resolved_files);
                    (SharedBindingSyncHealth::Ok, None, None)
                };
                let st_rec = sync_states_map.get(&inp.alias.to_ascii_lowercase());
                let b_zero_hit_streak = st_rec.map(|s| s.zero_hit_streak).unwrap_or(0);
                let b_is_cold = st_rec.is_some_and(|s| s.is_cold);
                if b_is_cold && sync_health == SharedBindingSyncHealth::Ok {
                    sync_health = SharedBindingSyncHealth::Cold;
                }
                if !key_rel_paths.is_empty() {
                    anchor_hints.push(format!(
                        "{}({source_label}): {}",
                        inp.alias,
                        key_rel_paths
                            .iter()
                            .take(2)
                            .cloned()
                            .collect::<Vec<_>>()
                            .join(",")
                    ));
                }
                anchor_entries.push(SharedContextAnchorEntry {
                    alias: inp.alias.clone(),
                    source_label: source_label.clone(),
                    match_keywords: inp.match_keywords,
                    key_rel_paths: key_rel_paths.into_iter().take(2).collect(),
                    resolved_version: Some(format!("r{resolved_rev}")),
                    latest_version: Some(format!("r{}", pack.revision)),
                    upstream_newer_available: newer,
                    sync_health,
                    sync_warning,
                    materialization_mode: if sync_health == SharedBindingSyncHealth::QuotaIsolated {
                        SharedMaterializationMode::QuotaIsolated
                    } else {
                        SharedMaterializationMode::Projected
                    },
                    pointer_mount_path: None,
                });
                binding_statuses.push(SharedContextBindingStatus {
                    binding_id,
                    alias: inp.alias,
                    source_kind: "KNOWLEDGE_PACK".into(),
                    source_ref_id: pack_id,
                    source_label,
                    version_mode,
                    resolved_version: Some(format!("r{resolved_rev}")),
                    latest_version: Some(format!("r{}", pack.revision)),
                    upstream_newer_available: newer,
                    authorized: true,
                    file_count: b_files.len(),
                    total_bytes: b_bytes,
                    redaction_hits: b_redactions,
                    warnings: b_warns,
                    files: b_files,
                    recent_hit_count: 0,
                    last_hit_at: None,
                    sync_health,
                    quota_detail,
                    materialization_mode: if sync_health == SharedBindingSyncHealth::QuotaIsolated {
                        SharedMaterializationMode::QuotaIsolated
                    } else {
                        SharedMaterializationMode::Projected
                    },
                    pointer_mount_path: None,
                    zero_hit_streak: b_zero_hit_streak,
                    is_cold: b_is_cold,
                    auto_sync_enabled: pack.origin_metadata.as_ref().is_some_and(|m| {
                        m.sync_mode != OriginSyncMode::Manual && !m.auto_sync_paused
                    }),
                    section_hints: if sync_health == SharedBindingSyncHealth::QuotaIsolated {
                        Vec::new()
                    } else {
                        b_section_hints
                    },
                });
            }
            SharedContextBindingSource::WorkspaceExport {
                source_workspace_id,
                version_mode,
                pinned_commit_sha,
                selected_paths,
                include_delivery_summary,
            } => {
                let mut b_warns = Vec::new();
                let mut b_files: Vec<ResolvedSharedContextFileSummary> = Vec::new();
                let mut b_bytes = 0u64;
                let mut b_redactions = 0usize;
                let Ok(source_ws) = repo.get_workspace(&source_workspace_id).await else {
                    let msg = format!(
                        "binding '{}': upstream workspace '{source_workspace_id}' not found",
                        inp.alias
                    );
                    b_warns.push(msg.clone());
                    warnings.push(msg);
                    binding_statuses.push(SharedContextBindingStatus {
                        binding_id,
                        alias: inp.alias,
                        source_kind: "WORKSPACE_EXPORT".into(),
                        source_ref_id: source_workspace_id,
                        source_label: "ws:missing".into(),
                        version_mode,
                        resolved_version: None,
                        latest_version: None,
                        upstream_newer_available: false,
                        authorized: false,
                        file_count: 0,
                        total_bytes: 0,
                        redaction_hits: 0,
                        warnings: b_warns,
                        files: vec![],
                        recent_hit_count: 0,
                        last_hit_at: None,
                        sync_health: SharedBindingSyncHealth::Missing,
                        quota_detail: None,
                        materialization_mode: SharedMaterializationMode::default(),
                        pointer_mount_path: None,
                        zero_hit_streak: 0,
                        is_cold: false,
                        auto_sync_enabled: false,
                        section_hints: Vec::new(),
                    });
                    continue;
                };
                let policy = repo
                    .get_workspace_context_export(&source_workspace_id)
                    .await
                    .unwrap_or_default();
                let authorized = is_export_visible_to_workspace(
                    policy.enabled,
                    policy.visibility,
                    &source_ws.workspace_id,
                    &source_ws.owner_group,
                    &policy.allowed_consumer_workspace_ids,
                    &consumer_ws.workspace_id,
                    &consumer_ws.owner_group,
                );
                if !authorized {
                    let msg = format!(
                        "binding '{}': upstream workspace '{source_workspace_id}' export disabled or unauthorized",
                        inp.alias
                    );
                    b_warns.push(msg.clone());
                    warnings.push(msg);
                    binding_statuses.push(SharedContextBindingStatus {
                        binding_id,
                        alias: inp.alias,
                        source_kind: "WORKSPACE_EXPORT".into(),
                        source_ref_id: source_workspace_id,
                        source_label: format!("ws:{}@unauthorized", source_ws.workspace_id),
                        version_mode,
                        resolved_version: None,
                        latest_version: source_ws.head_commit_sha.clone(),
                        upstream_newer_available: false,
                        authorized: false,
                        file_count: 0,
                        total_bytes: 0,
                        redaction_hits: 0,
                        warnings: b_warns,
                        files: vec![],
                        recent_hit_count: 0,
                        last_hit_at: None,
                        sync_health: SharedBindingSyncHealth::Unauthorized,
                        quota_detail: None,
                        materialization_mode: SharedMaterializationMode::default(),
                        pointer_mount_path: None,
                        zero_hit_streak: 0,
                        is_cold: false,
                        auto_sync_enabled: false,
                        section_hints: Vec::new(),
                    });
                    continue;
                }

                let resolved_commit = match version_mode {
                    SharedVersionMode::PinnedCommit => pinned_commit_sha.clone(),
                    _ => source_ws.head_commit_sha.clone(),
                };
                let latest_commit = source_ws.head_commit_sha.clone();
                let newer = version_mode == SharedVersionMode::PinnedCommit
                    && resolved_commit
                        .as_deref()
                        .zip(latest_commit.as_deref())
                        .is_some_and(|(pinned, latest)| !pinned.eq_ignore_ascii_case(latest));
                if newer
                    && let (Some(p), Some(l)) =
                        (resolved_commit.as_deref(), latest_commit.as_deref())
                {
                    any_upstream_newer = true;
                    upstream_updates.push(format!(
                        "{}: workspace '{}' pinned at {}, latest commit is {}",
                        inp.alias,
                        source_ws.workspace_id,
                        short_sha(p),
                        short_sha(l)
                    ));
                }

                let summary_effective = policy.include_delivery_summary && include_delivery_summary;
                let include_data_exports = version_mode == SharedVersionMode::FollowLatest;
                let data_rev_suffix = if include_data_exports
                    && !policy.data_export_snapshots.is_empty()
                    && policy.data_export_revision > 0
                {
                    format!("+d{}", policy.data_export_revision)
                } else {
                    String::new()
                };
                let source_label = match version_mode {
                    SharedVersionMode::PinnedCommit => match resolved_commit.as_deref() {
                        Some(sha) => format!("ws:{}@{}", source_ws.workspace_id, short_sha(sha)),
                        None => format!("ws:{}@none", source_ws.workspace_id),
                    },
                    _ if summary_effective => {
                        format!(
                            "ws:{}@e{}{data_rev_suffix}",
                            source_ws.workspace_id, policy.export_revision
                        )
                    }
                    _ => {
                        let frev = if policy.files_export_revision > 0 {
                            policy.files_export_revision
                        } else {
                            policy.export_revision
                        };
                        format!("ws:{}@f{frev}{data_rev_suffix}", source_ws.workspace_id)
                    }
                };
                let source_secrets =
                    collect_workspace_redaction_secrets(repo, &source_ws.workspace_id).await;
                let mut key_rel_paths = Vec::new();
                let mut b_resolved_files = Vec::new();
                let selected_set: BTreeSet<String> = selected_paths
                    .iter()
                    .map(|p| p.trim().replace('\\', "/"))
                    .filter(|p| !p.is_empty())
                    .collect();

                if let Some(ref commit_sha) = resolved_commit
                    && !policy.export_globs.is_empty()
                {
                    if let Some(git) = git_opt {
                        match git
                            .list_tree_blobs_at_commit(&source_ws.workspace_id, commit_sha)
                            .await
                        {
                            Ok(blobs) => {
                                for blob in blobs {
                                    if !is_exportable_workspace_path(&blob.path) {
                                        continue;
                                    }
                                    if !matches_export_policy_path(
                                        &blob.path,
                                        &policy.export_globs,
                                        &policy.exclude_globs,
                                    ) {
                                        continue;
                                    }
                                    if !selected_set.is_empty()
                                        && !selected_set.contains(&blob.path)
                                    {
                                        continue;
                                    }
                                    if blob.is_symlink() {
                                        let msg = format!(
                                            "binding '{}': skipped symlink '{}' (fail-closed)",
                                            inp.alias, blob.path
                                        );
                                        b_warns.push(msg.clone());
                                        warnings.push(msg);
                                        continue;
                                    }
                                    if !blob.is_regular_file() {
                                        continue;
                                    }
                                    if blob.size_bytes > MAX_SHARED_DOC_BYTES as u64 {
                                        let msg = format!(
                                            "EXPORT_FILE_EXCEEDS_LIMIT: binding '{}': skipped '{}' ({} bytes > {MAX_SHARED_DOC_BYTES})",
                                            inp.alias, blob.path, blob.size_bytes
                                        );
                                        b_warns.push(msg.clone());
                                        warnings.push(msg.clone());
                                        sync_warnings.push(msg);
                                        continue;
                                    }
                                    match git
                                        .read_regular_file_at_commit(
                                            &source_ws.workspace_id,
                                            commit_sha,
                                            &blob.path,
                                        )
                                        .await
                                    {
                                        Ok(Some(bytes)) => {
                                            if let Err(err) = validate_shared_text_bytes(
                                                &bytes,
                                                &format!(
                                                    "{}:{}",
                                                    source_ws.workspace_id, blob.path
                                                ),
                                            ) {
                                                let msg = format!(
                                                    "binding '{}': skipped non-text file '{}': {err}",
                                                    inp.alias, blob.path
                                                );
                                                b_warns.push(msg.clone());
                                                warnings.push(msg);
                                                continue;
                                            }
                                            let raw_text = String::from_utf8_lossy(&bytes);
                                            let (scrubbed, hits) =
                                                scrub_shared_text(&raw_text, &source_secrets);
                                            b_redactions += hits;
                                            total_redaction_hits += hits;
                                            let rel_path =
                                                format!("workspaces/{}/{}", inp.alias, blob.path);
                                            if !seen_rel_paths.insert(rel_path.to_ascii_lowercase())
                                            {
                                                conflicts.push(format!(
                                                    "duplicate materialized path '{rel_path}'"
                                                ));
                                                continue;
                                            }
                                            let size_bytes = scrubbed.len() as u64;
                                            let sha256 = compute_sha256_hex(scrubbed.as_bytes());
                                            b_bytes = b_bytes.saturating_add(size_bytes);
                                            key_rel_paths.push(rel_path.clone());
                                            b_files.push(ResolvedSharedContextFileSummary {
                                                rel_path: rel_path.clone(),
                                                source_label: source_label.clone(),
                                                sha256: sha256.clone(),
                                                size_bytes,
                                            });
                                            b_resolved_files.push(ResolvedSharedContextFile {
                                                rel_path,
                                                source_label: source_label.clone(),
                                                sha256,
                                                size_bytes,
                                                content: scrubbed,
                                            });
                                        }
                                        Ok(None) => {}
                                        Err(err) => {
                                            let msg = format!(
                                                "binding '{}': skipped '{}': {err}",
                                                inp.alias, blob.path
                                            );
                                            b_warns.push(msg.clone());
                                            warnings.push(msg);
                                        }
                                    }
                                }
                            }
                            Err(err) => {
                                let msg = format!(
                                    "binding '{}': failed reading upstream commit '{}': {err}",
                                    inp.alias,
                                    short_sha(commit_sha)
                                );
                                b_warns.push(msg.clone());
                                warnings.push(msg);
                            }
                        }
                    } else {
                        let msg = format!(
                            "binding '{}': builtin-git service unavailable for upstream export",
                            inp.alias
                        );
                        b_warns.push(msg.clone());
                        warnings.push(msg);
                    }
                } else if !policy.export_globs.is_empty() && resolved_commit.is_none() {
                    let msg = format!(
                        "binding '{}': upstream workspace '{source_workspace_id}' has no commits yet",
                        inp.alias
                    );
                    b_warns.push(msg.clone());
                    warnings.push(msg);
                }

                if policy.include_delivery_summary && include_delivery_summary {
                    let (summary_md, hits) = build_source_delivery_summary_markdown(
                        repo,
                        &source_ws,
                        policy.summary_max_entries,
                        &source_secrets,
                    )
                    .await;
                    b_redactions += hits;
                    total_redaction_hits += hits;
                    let rel_path = format!("workspaces/{}/{SHARED_SUMMARY_FILENAME}", inp.alias);
                    if seen_rel_paths.insert(rel_path.to_ascii_lowercase()) {
                        let size_bytes = summary_md.len() as u64;
                        let sha256 = compute_sha256_hex(summary_md.as_bytes());
                        b_bytes = b_bytes.saturating_add(size_bytes);
                        key_rel_paths.push(rel_path.clone());
                        b_files.push(ResolvedSharedContextFileSummary {
                            rel_path: rel_path.clone(),
                            source_label: source_label.clone(),
                            sha256: sha256.clone(),
                            size_bytes,
                        });
                        b_resolved_files.push(ResolvedSharedContextFile {
                            rel_path,
                            source_label: source_label.clone(),
                            sha256,
                            size_bytes,
                            content: summary_md,
                        });
                    }
                }

                // Resolve Track 2 declarative `$DATA` repository contract exports (FollowLatest only,
                // keeping PinnedCommit consumers byte-for-byte immutable).
                let mut binding_mat_mode = SharedMaterializationMode::Projected;
                let mut binding_pointer_mount: Option<String> = None;
                let mut b_contract_pointers: Vec<ContractPointerEntry> = Vec::new();
                if include_data_exports {
                    for snap in &policy.data_export_snapshots {
                        let matched_ro = normalize_git_repo_url_for_topology(&snap.git_repo_url)
                            .and_then(|norm| consumer_ro_repos.get(&norm));
                        if let Some((consumer_repo_id, consumer_mount_path)) = matched_ro {
                            binding_mat_mode = SharedMaterializationMode::ZeroCopyPointer;
                            binding_pointer_mount = Some(consumer_mount_path.clone());
                            let mut cp_files: Vec<ContractPointerFileRef> = Vec::new();
                            for f in &snap.files {
                                if f.exceeds_limit {
                                    continue;
                                }
                                if !taskflow_proto::is_exportable_data_repo_path(&f.rel_path) {
                                    let msg = format!(
                                        "binding '{}': skipped invalid $DATA export path '{}/{}'",
                                        inp.alias, snap.repo_id, f.rel_path
                                    );
                                    b_warns.push(msg.clone());
                                    warnings.push(msg);
                                    continue;
                                }
                                let mut scrubbed_headings = f.headings.clone();
                                let mut heading_secret_hits = 0usize;
                                for h in &mut scrubbed_headings {
                                    let (sc, hits) = scrub_shared_text(&h.title, &source_secrets);
                                    h.title = sc;
                                    heading_secret_hits += hits;
                                }
                                if heading_secret_hits > 0 {
                                    scrubbed_headings.clear();
                                    b_redactions += heading_secret_hits;
                                    total_redaction_hits += heading_secret_hits;
                                    let msg = format!(
                                        "binding '{}': cleared headings for '{}/{}' due to secret redaction hit ({heading_secret_hits})",
                                        inp.alias, snap.repo_id, f.rel_path
                                    );
                                    b_warns.push(msg.clone());
                                    warnings.push(msg.clone());
                                    sync_warnings.push(msg);
                                }
                                cp_files.push(ContractPointerFileRef {
                                    rel_path: f.rel_path.clone(),
                                    sha256: f.sha256.clone(),
                                    size_bytes: f.size_bytes,
                                    line_count: f.line_count,
                                    headings: scrubbed_headings,
                                });
                            }
                            let safe_oversized: Vec<String> = snap
                                .oversized_paths
                                .iter()
                                .filter(|p| taskflow_proto::is_exportable_data_repo_path(p))
                                .cloned()
                                .collect();
                            let mut cp = ContractPointerEntry {
                                alias: inp.alias.clone(),
                                source_workspace_id: source_ws.workspace_id.clone(),
                                source_repo_id: snap.repo_id.clone(),
                                consumer_repo_id: consumer_repo_id.clone(),
                                consumer_mount_path: consumer_mount_path.clone(),
                                commit_sha: snap.commit_sha.clone(),
                                files: cp_files.clone(),
                                oversized_paths: safe_oversized.clone(),
                            };
                            if serde_json::to_vec(&cp).map(|b| b.len()).unwrap_or(0)
                                > CONTRACT_POINTER_MAX_JSON_BYTES
                            {
                                for cf in &mut cp_files {
                                    cf.headings.clear();
                                }
                                cp.files = cp_files;
                            }
                            for cf in cp.files.iter().take(2) {
                                if !key_rel_paths.iter().any(|p| p == &cf.rel_path) {
                                    key_rel_paths.push(cf.rel_path.clone());
                                }
                            }
                            b_contract_pointers.push(cp);
                            for ov in &safe_oversized {
                                let msg = format!(
                                    "EXPORT_FILE_EXCEEDS_LIMIT: {}/{} exceeds {MAX_SHARED_DOC_BYTES} bytes (read via ZERO_COPY_POINTER at $TASKFLOW_DATA_DIR/{})",
                                    snap.repo_id, ov, consumer_mount_path
                                );
                                b_warns.push(msg.clone());
                                warnings.push(msg.clone());
                                sync_warnings.push(msg);
                            }
                        } else {
                            let mut warned_ov = BTreeSet::new();
                            for f in &snap.files {
                                if !taskflow_proto::is_exportable_data_repo_path(&f.rel_path) {
                                    continue;
                                }
                                if f.exceeds_limit {
                                    warned_ov.insert(f.rel_path.clone());
                                    let msg = format!(
                                        "EXPORT_FILE_EXCEEDS_LIMIT: {}/{} ({} > {MAX_SHARED_DOC_BYTES} bytes); split document or mount repo read-only for ZERO_COPY_POINTER",
                                        snap.repo_id, f.rel_path, f.size_bytes
                                    );
                                    b_warns.push(msg.clone());
                                    warnings.push(msg.clone());
                                    sync_warnings.push(msg);
                                    continue;
                                }
                                let Some(ref raw_text) = f.content else {
                                    continue;
                                };
                                let (scrubbed, hits) = scrub_shared_text(raw_text, &source_secrets);
                                b_redactions += hits;
                                total_redaction_hits += hits;
                                let rel_path = format!(
                                    "workspaces/{}/data/{}/{}",
                                    inp.alias, snap.repo_id, f.rel_path
                                );
                                if !seen_rel_paths.insert(rel_path.to_ascii_lowercase()) {
                                    conflicts
                                        .push(format!("duplicate materialized path '{rel_path}'"));
                                    continue;
                                }
                                let size_bytes = scrubbed.len() as u64;
                                let sha256 = compute_sha256_hex(scrubbed.as_bytes());
                                b_bytes = b_bytes.saturating_add(size_bytes);
                                key_rel_paths.push(rel_path.clone());
                                b_files.push(ResolvedSharedContextFileSummary {
                                    rel_path: rel_path.clone(),
                                    source_label: source_label.clone(),
                                    sha256: sha256.clone(),
                                    size_bytes,
                                });
                                b_resolved_files.push(ResolvedSharedContextFile {
                                    rel_path,
                                    source_label: source_label.clone(),
                                    sha256,
                                    size_bytes,
                                    content: scrubbed,
                                });
                            }
                            for ov in &snap.oversized_paths {
                                if !taskflow_proto::is_exportable_data_repo_path(ov) {
                                    continue;
                                }
                                if warned_ov.insert(ov.clone()) {
                                    let msg = format!(
                                        "EXPORT_FILE_EXCEEDS_LIMIT: {}/{} (> {MAX_SHARED_DOC_BYTES} bytes); split document or mount repo read-only for ZERO_COPY_POINTER",
                                        snap.repo_id, ov
                                    );
                                    b_warns.push(msg.clone());
                                    warnings.push(msg.clone());
                                    sync_warnings.push(msg);
                                }
                            }
                        }
                    }
                }

                raw_unisolated_bytes = raw_unisolated_bytes.saturating_add(b_bytes);
                let mut b_section_hints: Vec<String> = Vec::new();
                for f in &b_resolved_files {
                    if b_section_hints.len() >= 4 {
                        break;
                    }
                    for h in
                        taskflow_proto::extract_structured_doc_headings(&f.rel_path, &f.content)
                    {
                        if b_section_hints.len() >= 4 {
                            break;
                        }
                        b_section_hints
                            .push(format!("{} (L{}-L{})", h.title, h.start_line, h.end_line));
                    }
                }
                if b_section_hints.len() < 4 {
                    for cp in &b_contract_pointers {
                        if b_section_hints.len() >= 4 {
                            break;
                        }
                        for cf in &cp.files {
                            if b_section_hints.len() >= 4 {
                                break;
                            }
                            for h in &cf.headings {
                                if b_section_hints.len() >= 4 {
                                    break;
                                }
                                b_section_hints.push(format!(
                                    "{} (L{}-L{})",
                                    h.title, h.start_line, h.end_line
                                ));
                            }
                        }
                    }
                }
                let exceeds_per_binding = b_bytes > effective_per_binding_max_bytes;
                let exceeds_total = accepted_files_bytes
                    .saturating_add(b_bytes)
                    .saturating_add(SHARED_INDEX_HEADROOM_BYTES)
                    > MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64;
                let (mut sync_health, quota_detail, sync_warning) = if isolate_quota_overflow
                    && (exceeds_per_binding || exceeds_total)
                {
                    let detail = if exceeds_per_binding {
                        format!(
                            "QUOTA_ISOLATED: {b_bytes} > {effective_per_binding_max_bytes} bytes (per-binding cap; stale/omitted)"
                        )
                    } else {
                        format!(
                            "QUOTA_ISOLATED: {} > {MAX_WORKSPACE_SHARED_TOTAL_BYTES} bytes (workspace cap; stale/omitted)",
                            accepted_files_bytes
                                .saturating_add(b_bytes)
                                .saturating_add(SHARED_INDEX_HEADROOM_BYTES)
                        )
                    };
                    let wmsg = format!("binding '{}': {detail}", inp.alias);
                    b_warns.push(detail.clone());
                    warnings.push(wmsg.clone());
                    sync_warnings.push(wmsg);
                    quota_isolated_aliases.push(inp.alias.clone());
                    b_files.clear();
                    key_rel_paths.clear();
                    binding_pointer_mount = None;
                    (
                        SharedBindingSyncHealth::QuotaIsolated,
                        Some(detail.clone()),
                        Some(detail),
                    )
                } else {
                    accepted_files_bytes = accepted_files_bytes.saturating_add(b_bytes);
                    files.extend(b_resolved_files);
                    contract_pointers.extend(b_contract_pointers);
                    (SharedBindingSyncHealth::Ok, None, None)
                };
                let st_rec = sync_states_map.get(&inp.alias.to_ascii_lowercase());
                let b_zero_hit_streak = st_rec.map(|s| s.zero_hit_streak).unwrap_or(0);
                let b_is_cold = st_rec.is_some_and(|s| s.is_cold);
                if b_is_cold && sync_health == SharedBindingSyncHealth::Ok {
                    sync_health = SharedBindingSyncHealth::Cold;
                }

                if !key_rel_paths.is_empty() {
                    anchor_hints.push(format!(
                        "{}({source_label}): {}",
                        inp.alias,
                        key_rel_paths
                            .iter()
                            .take(2)
                            .cloned()
                            .collect::<Vec<_>>()
                            .join(",")
                    ));
                }
                anchor_entries.push(SharedContextAnchorEntry {
                    alias: inp.alias.clone(),
                    source_label: source_label.clone(),
                    match_keywords: inp.match_keywords,
                    key_rel_paths: key_rel_paths.into_iter().take(2).collect(),
                    resolved_version: if version_mode == SharedVersionMode::FollowLatest {
                        Some(source_label.clone())
                    } else {
                        resolved_commit
                            .as_deref()
                            .map(|s| short_sha(s).to_string())
                            .or_else(|| Some(source_label.clone()))
                    },
                    latest_version: latest_commit.as_deref().map(|s| short_sha(s).to_string()),
                    upstream_newer_available: newer,
                    sync_health,
                    sync_warning,
                    materialization_mode: if sync_health == SharedBindingSyncHealth::QuotaIsolated {
                        SharedMaterializationMode::QuotaIsolated
                    } else {
                        binding_mat_mode
                    },
                    pointer_mount_path: binding_pointer_mount.clone(),
                });
                binding_statuses.push(SharedContextBindingStatus {
                    binding_id,
                    alias: inp.alias,
                    source_kind: "WORKSPACE_EXPORT".into(),
                    source_ref_id: source_workspace_id,
                    source_label,
                    version_mode,
                    resolved_version: resolved_commit.clone(),
                    latest_version: latest_commit.clone(),
                    upstream_newer_available: newer,
                    authorized: true,
                    file_count: b_files.len(),
                    total_bytes: b_bytes,
                    redaction_hits: b_redactions,
                    warnings: b_warns,
                    files: b_files,
                    recent_hit_count: 0,
                    last_hit_at: None,
                    sync_health,
                    quota_detail,
                    materialization_mode: if sync_health == SharedBindingSyncHealth::QuotaIsolated {
                        SharedMaterializationMode::QuotaIsolated
                    } else {
                        binding_mat_mode
                    },
                    pointer_mount_path: binding_pointer_mount,
                    zero_hit_streak: b_zero_hit_streak,
                    is_cold: b_is_cold,
                    auto_sync_enabled: false,
                    section_hints: if sync_health == SharedBindingSyncHealth::QuotaIsolated {
                        Vec::new()
                    } else {
                        b_section_hints
                    },
                });
            }
        }
    }

    files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    let index_markdown =
        render_shared_index_markdown(&binding_statuses, &notices, &contract_pointers);
    let total_bytes: u64 = files.iter().fold(index_markdown.len() as u64, |acc, f| {
        acc.saturating_add(f.size_bytes)
    });
    if total_bytes > MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64 {
        conflicts.push(format!(
            "total materialized shared context size ({total_bytes} bytes) exceeds limit ({MAX_WORKSPACE_SHARED_TOTAL_BYTES} bytes)"
        ));
    }
    let bundle_digest = compute_shared_context_bundle_digest(&files, &index_markdown);
    let payload = ResolvedSharedContextPayload {
        bundle_digest,
        index_markdown,
        files,
        anchor_hints,
        anchor_entries,
        upstream_updates,
        sync_warnings,
        contract_pointers,
    };
    Ok(ResolvedSharedContextEvaluation {
        payload,
        binding_statuses,
        total_bytes,
        raw_unisolated_bytes,
        quota_isolated_aliases,
        total_redaction_hits,
        warnings,
        conflicts,
        upstream_newer_available: any_upstream_newer,
    })
}

pub async fn resolve_workspace_shared_context_for_sync(
    repo: &TaskFlowRepo,
    git_opt: Option<&BuiltinGitService>,
    consumer_ws: &Workspace,
) -> TaskFlowResult<ResolvedSharedContextPayload> {
    let eval = Box::pin(resolve_workspace_shared_context(
        repo,
        git_opt,
        consumer_ws,
        None,
    ))
    .await?;
    if eval.total_bytes > MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "shared context payload ({} bytes) exceeds max limit ({MAX_WORKSPACE_SHARED_TOTAL_BYTES} bytes)",
            eval.total_bytes
        )));
    }
    Ok(eval.payload)
}

pub async fn sync_workspace_shared_context_to_node(
    repo: &TaskFlowRepo,
    git_opt: Option<&BuiltinGitService>,
    transport: &AgentTransport,
    ws: &Workspace,
    node_id: &str,
    node_endpoint: &str,
) -> TaskFlowResult<SyncWorkspaceSharedContextResponse> {
    let ep = node_endpoint.trim_end_matches('/');
    if ep.is_empty() || taskflow_proto::is_sim_endpoint(ep) {
        return Err(TaskFlowError::InvalidRequest(
            "cannot sync shared context to simulated or empty endpoint".into(),
        ));
    }
    let eval = Box::pin(resolve_workspace_shared_context(repo, git_opt, ws, None)).await?;
    let sync_state_records: Vec<taskflow_proto::SharedBindingSyncStateRecord> = eval
        .binding_statuses
        .iter()
        .map(|st| taskflow_proto::SharedBindingSyncStateRecord {
            workspace_id: ws.workspace_id.clone(),
            alias: st.alias.clone(),
            binding_health_status: st.sync_health,
            materialization_mode: st.materialization_mode,
            last_sync_error: st
                .quota_detail
                .clone()
                .or_else(|| st.warnings.first().cloned()),
            zero_hit_streak: st.zero_hit_streak,
            is_cold: st.is_cold,
            updated_at: String::new(),
        })
        .collect();
    if let Err(err) = repo
        .upsert_shared_binding_sync_states(&ws.workspace_id, &sync_state_records)
        .await
    {
        tracing::warn!(
            workspace_id = %ws.workspace_id,
            error = %err,
            "failed persisting shared_binding_sync_states"
        );
    }
    let payload = eval.payload;
    let req = SyncWorkspaceSharedContextRequest {
        workspace_id: ws.workspace_id.clone(),
        work_dir: Some(ws.work_dir.clone()),
        epoch: ws.current_epoch,
        instance_token: ws.instance_token.clone().unwrap_or_default(),
        payload,
    };
    let path = format!(
        "/agent/v1/workspaces/{}/shared-context/sync",
        ws.workspace_id
    );
    let resp = transport
        .post_json(node_id, &path, &req, None)
        .await
        .map_err(|e| e.into_taskflow_error("agent shared-context/sync request failed"))?;
    let status = resp.status();
    let bytes = resp.bytes().await.map_err(|e| {
        TaskFlowError::Internal(format!("read agent shared-context/sync response: {e}"))
    })?;
    if !status.is_success() {
        let parsed = serde_json::from_slice::<ApiErrorBody>(&bytes).ok();
        let code = parsed.as_ref().map(|e| e.code.clone());
        let msg = parsed
            .map(|e| e.message)
            .unwrap_or_else(|| String::from_utf8_lossy(&bytes).to_string());
        return Err(TaskFlowError::from_http_status_and_body(
            status.as_u16(),
            code.as_deref(),
            msg,
        ));
    }
    let parsed: SyncWorkspaceSharedContextResponse =
        serde_json::from_slice(&bytes).map_err(|e| {
            TaskFlowError::Internal(format!("decode agent shared-context/sync response: {e}"))
        })?;
    if let Err(err) = repo
        .mark_workspace_shared_context_synced(
            &ws.workspace_id,
            ws.current_epoch,
            parsed.synced_shared_context_digest.as_deref(),
        )
        .await
    {
        tracing::warn!(
            workspace_id = %ws.workspace_id,
            epoch = ws.current_epoch,
            error = %err,
            "failed persisting synced shared context digest after agent shared-context/sync"
        );
        return Err(err);
    }
    Ok(parsed)
}

/// Recomputes desired `shared_context_digest` for affected consumers and fans out with bounded concurrency (<= 4).
/// Pinned consumers whose digest did not change incur zero node pushes.
pub async fn recompute_and_propagate_shared_context_updates(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    workspace_ids: &[String],
) -> (usize, usize, Vec<String>) {
    let unique: Vec<String> = workspace_ids
        .iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .cloned()
        .collect();
    if unique.is_empty() {
        return (0, 0, Vec::new());
    }
    let git_lease = match git_handle {
        Some(gh) => match gh.acquire() {
            Ok(lease) => Some(lease),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed acquiring builtin-git lease during shared-context recompute; skipping update"
                );
                return (0, 0, Vec::new());
            }
        },
        None => None,
    };
    let mut to_push = Vec::new();
    let mut skipped_quota_workspace_ids = Vec::new();
    for ws_id in unique {
        let ws = match repo.get_workspace(&ws_id).await {
            Ok(ws) => ws,
            Err(TaskFlowError::NotFound(_)) => continue,
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws_id,
                    error = %err,
                    "failed loading workspace during shared-context recompute; skipping"
                );
                continue;
            }
        };
        let eval = match Box::pin(resolve_workspace_shared_context(
            repo,
            git_lease.as_deref(),
            &ws,
            None,
        ))
        .await
        {
            Ok(eval) => eval,
            Err(err) => {
                tracing::warn!(
                    workspace_id = %ws.workspace_id,
                    error = %err,
                    "failed resolving shared context during recompute; skipping digest update"
                );
                continue;
            }
        };
        if !eval.quota_isolated_aliases.is_empty() {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                isolated_aliases = ?eval.quota_isolated_aliases,
                raw_bytes = eval.raw_unisolated_bytes,
                materialized_bytes = eval.total_bytes,
                "isolated oversized shared context binding(s) while continuing healthy siblings"
            );
            skipped_quota_workspace_ids.push(ws.workspace_id.clone());
        }
        if eval.total_bytes > MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64 {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                total_bytes = eval.total_bytes,
                limit = MAX_WORKSPACE_SHARED_TOTAL_BYTES,
                "recomputed shared context exceeds size limit even after isolation; skipping digest update and push"
            );
            if !skipped_quota_workspace_ids.contains(&ws.workspace_id) {
                skipped_quota_workspace_ids.push(ws.workspace_id.clone());
            }
            continue;
        }
        let new_digest = eval.payload.bundle_digest;
        if ws.shared_context_digest != new_digest
            && let Err(err) = repo
                .set_workspace_shared_context_digest(&ws.workspace_id, new_digest.as_deref())
                .await
        {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                error = %err,
                "failed persisting recomputed shared_context_digest; skipping push"
            );
            continue;
        }
        if new_digest != ws.node_synced_shared_context_digest {
            to_push.push(ws.workspace_id);
        }
    }
    drop(git_lease);
    let (dispatched_count, pending_sync_count) = Box::pin(
        propagate_workspace_shared_context_updates(repo, git_handle, transport, &to_push),
    )
    .await;
    (
        dispatched_count,
        pending_sync_count,
        skipped_quota_workspace_ids,
    )
}

fn should_defer_auto_shared_context_push(ws: &Workspace, is_activating: bool) -> bool {
    is_activating
        || matches!(
            ws.status,
            WorkspaceStatus::Active | WorkspaceStatus::AwaitingInput | WorkspaceStatus::Migrating
        )
}

pub(crate) fn can_run_post_activate_shared_context_catchup(
    fresh_ws: &Workspace,
    expected_node_id: &str,
    expected_epoch: i64,
    expected_instance_token: &str,
    active_item_id: Option<&str>,
    act_resp_status: WorkspaceStatus,
    allow_active_db_when_agent_idle: bool,
) -> bool {
    let status_allows = matches!(
        fresh_ws.status,
        WorkspaceStatus::Idle | WorkspaceStatus::Blocked
    ) || (allow_active_db_when_agent_idle
        && fresh_ws.status == WorkspaceStatus::Active
        && act_resp_status == WorkspaceStatus::Idle);
    fresh_ws.shared_context_digest != fresh_ws.node_synced_shared_context_digest
        && fresh_ws.assigned_node_id.as_deref() == Some(expected_node_id)
        && fresh_ws.current_epoch == expected_epoch
        && !expected_instance_token.is_empty()
        && fresh_ws.instance_token.as_deref() == Some(expected_instance_token)
        && active_item_id.is_none()
        && act_resp_status != WorkspaceStatus::Active
        && status_allows
}

/// Fans out already-drifted shared-context updates across workspaces (`Semaphore::new(4)`).
/// Returns `(dispatched_count, pending_sync_count)`.
pub async fn propagate_workspace_shared_context_updates(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    workspace_ids: &[String],
) -> (usize, usize) {
    let unique: Vec<String> = workspace_ids
        .iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .cloned()
        .collect();
    if unique.is_empty() {
        return (0, 0);
    }
    let sem = Arc::new(Semaphore::new(4));
    let git_handle_owned = git_handle.cloned();
    let mut set = JoinSet::new();
    for ws_id in unique {
        let repo = repo.clone();
        let transport = transport.clone();
        let git_handle_local = git_handle_owned.clone();
        let sem = sem.clone();
        set.spawn(async move {
            let _permit = sem.acquire_owned().await;
            let Ok(ws) = repo.get_workspace(&ws_id).await else {
                return (0usize, 0usize);
            };
            if ws.assigned_node_id.is_none()
                || matches!(
                    ws.status,
                    WorkspaceStatus::Unbound | WorkspaceStatus::Completed | WorkspaceStatus::Paused
                )
            {
                return (0, 0);
            }
            if ws.shared_context_digest == ws.node_synced_shared_context_digest {
                return (0, 0);
            }
            let is_activating = ws.activating
                || repo.is_workspace_activating_on_node(
                    &ws.workspace_id,
                    ws.assigned_node_id.as_deref(),
                );
            if should_defer_auto_shared_context_push(&ws, is_activating) {
                return (0, 1);
            }
            let Some(ref node_id) = ws.assigned_node_id else {
                return (0, 0);
            };
            let Ok(node_view) = repo.get_node(node_id).await else {
                return (0, 1);
            };
            let ep = node_view.node.endpoint.trim();
            let reachable = !ep.is_empty()
                && !taskflow_proto::is_sim_endpoint(ep)
                && node_view.node.admin_status != NodeAdminStatus::Offline
                && node_view.node.health_status != NodeHealthStatus::Unreachable
                && transport.is_tunnel_connected(node_id).await;
            if !reachable {
                return (0, 1);
            }
            let git_lease = match git_handle_local.as_ref() {
                Some(gh) => match gh.acquire() {
                    Ok(lease) => Some(lease),
                    Err(err) => {
                        tracing::warn!(
                            workspace_id = %ws.workspace_id,
                            node_id = %node_id,
                            error = %err,
                            "failed acquiring builtin-git lease before auto shared-context/sync; keeping pending_sync"
                        );
                        return (0, 1);
                    }
                },
                None => None,
            };
            match Box::pin(sync_workspace_shared_context_to_node(
                &repo,
                git_lease.as_deref(),
                &transport,
                &ws,
                node_id,
                ep,
            ))
            .await
            {
                Ok(_) => (1, 0),
                Err(err) => {
                    tracing::warn!(
                        workspace_id = %ws.workspace_id,
                        node_id = %node_id,
                        error = %err,
                        "auto shared-context/sync to idle workspace failed; keeping pending_sync"
                    );
                    (0, 1)
                }
            }
        });
    }
    let mut dispatched = 0usize;
    let mut pending = 0usize;
    while let Some(res) = set.join_next().await {
        if let Ok((d, p)) = res {
            dispatched += d;
            pending += p;
        }
    }
    (dispatched, pending)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceExportContentDigests {
    pub full_digest: String,
    pub files_digest: String,
}

/// Computes both the static exported files digest (`files_digest`) and the full digest
/// including optional scrubbed `_delivery_summary.md` (`full_digest`).
/// Fails closed if `export_globs` is non-empty and `head_commit_sha` is present but BuiltinGit cannot be acquired or read.
pub async fn compute_workspace_export_content_digests(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    source_ws: &Workspace,
    policy: &WorkspaceContextExportPolicy,
) -> TaskFlowResult<WorkspaceExportContentDigests> {
    if !policy.export_globs.is_empty() && source_ws.head_commit_sha.is_some() {
        let gh = git_handle.ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "builtin-git service unavailable while computing export digest for '{}'",
                source_ws.workspace_id
            ))
        })?;
        let git = gh.acquire().map_err(|err| {
            TaskFlowError::Internal(format!(
                "failed acquiring builtin-git lease while computing export digest for '{}': {err}",
                source_ws.workspace_id
            ))
        })?;
        return compute_workspace_export_content_digests_with_git(
            repo,
            Some(&*git),
            source_ws,
            policy,
        )
        .await;
    }
    compute_workspace_export_content_digests_with_git(repo, None, source_ws, policy).await
}

async fn compute_workspace_export_content_digests_with_git(
    repo: &TaskFlowRepo,
    git_opt: Option<&BuiltinGitService>,
    source_ws: &Workspace,
    policy: &WorkspaceContextExportPolicy,
) -> TaskFlowResult<WorkspaceExportContentDigests> {
    let mut files_parts: Vec<String> = Vec::new();
    if !policy.export_globs.is_empty()
        && let Some(ref head_sha) = source_ws.head_commit_sha
    {
        let git = git_opt.ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "builtin-git service unavailable while computing export digest for '{}'",
                source_ws.workspace_id
            ))
        })?;
        let blobs = git
            .list_tree_blobs_at_commit(&source_ws.workspace_id, head_sha)
            .await?;
        let mut matched: Vec<(String, String)> = blobs
            .into_iter()
            .filter(|b| {
                b.is_regular_file()
                    && is_exportable_workspace_path(&b.path)
                    && matches_export_policy_path(
                        &b.path,
                        &policy.export_globs,
                        &policy.exclude_globs,
                    )
            })
            .map(|b| (b.path, b.oid))
            .collect();
        matched.sort();
        for (p, oid) in matched {
            files_parts.push(format!("{p}:{oid}"));
        }
    }
    let files_digest = compute_sha256_hex(files_parts.join("\n").as_bytes());
    let mut full_parts = files_parts;
    if policy.include_delivery_summary {
        let secrets = collect_workspace_redaction_secrets(repo, &source_ws.workspace_id).await;
        let (summary_md, _) = build_source_delivery_summary_markdown(
            repo,
            source_ws,
            policy.summary_max_entries,
            &secrets,
        )
        .await;
        full_parts.push(format!(
            "{SHARED_SUMMARY_FILENAME}:{}",
            compute_sha256_hex(summary_md.as_bytes())
        ));
    }
    let full_digest = compute_sha256_hex(full_parts.join("\n").as_bytes());
    Ok(WorkspaceExportContentDigests {
        full_digest,
        files_digest,
    })
}

/// Computes the content digest over export-whitelisted regular files (and optional scrubbed delivery summary).
pub async fn compute_workspace_export_content_digest(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    source_ws: &Workspace,
    policy: &WorkspaceContextExportPolicy,
) -> TaskFlowResult<String> {
    Ok(
        compute_workspace_export_content_digests(repo, git_handle, source_ws, policy)
            .await?
            .full_digest,
    )
}

/// Formats non-empty pre-turn freshness barrier warnings as a single compact `[Shared Sync Warning]` line.
pub fn format_pre_turn_freshness_warning_line(warnings: &[String]) -> Option<String> {
    let cleaned: Vec<&str> = warnings
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    if cleaned.is_empty() {
        return None;
    }
    let joined = cleaned.join("; ");
    let max_chars = 320usize;
    let body = if joined.chars().count() > max_chars {
        let mut out = String::new();
        for ch in joined.chars().take(max_chars.saturating_sub(1)) {
            out.push(ch);
        }
        out.push('…');
        out
    } else {
        joined
    };
    Some(format!("[Shared Sync Warning] {body}"))
}

/// Appends formatted pre-turn freshness barrier warnings to an optional ACP `system_context`.
pub fn append_freshness_warnings_to_system_context(
    base: Option<String>,
    warnings: &[String],
) -> Option<String> {
    let Some(warn_line) = format_pre_turn_freshness_warning_line(warnings) else {
        return base;
    };
    match base {
        Some(prev) if !prev.trim().is_empty() => Some(format!("{prev}\n{warn_line}")),
        _ => Some(warn_line),
    }
}

/// Pre-Turn Freshness Barrier: idempotently aligns drifted governance revision and shared context
/// digest before dispatching a turn or draining a queued turn (`FRESHNESS_BARRIER_TIMEOUT = 5s`).
/// Default failure policy is `WARN_AND_PROCEED` (never silently swallows errors).
pub async fn ensure_workspace_freshness_before_turn(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    workspace_id: &str,
) -> PreTurnFreshnessOutcome {
    let mut outcome = PreTurnFreshnessOutcome::default();
    let Ok(ws) = repo.get_workspace(workspace_id).await else {
        return outcome;
    };
    if ws.assigned_node_id.is_none()
        || ws.current_epoch <= 0
        || matches!(
            ws.status,
            WorkspaceStatus::Unbound
                | WorkspaceStatus::Paused
                | WorkspaceStatus::Migrating
                | WorkspaceStatus::Completed
        )
    {
        return outcome;
    }
    let (gov_rev, synced_gov_rev) = repo
        .get_workspace_governance_sync_revisions(workspace_id)
        .await
        .unwrap_or((0, 0));
    let gov_drifted = synced_gov_rev != gov_rev;
    let shared_drifted = ws.shared_context_digest != ws.node_synced_shared_context_digest;
    if !gov_drifted && !shared_drifted {
        return outcome;
    }
    let policy = repo
        .get_automation_policy_settings()
        .await
        .map(|s| s.freshness_barrier_failure_policy)
        .unwrap_or_default();
    let has_required_gov = if gov_drifted
        && policy == taskflow_proto::FreshnessBarrierFailurePolicy::BlockOnRequiredGov
    {
        repo.get_workspace_governance(workspace_id)
            .await
            .ok()
            .and_then(|g| g.effective_policy)
            .is_some_and(|ep| {
                ep.guard_rules
                    .iter()
                    .any(|r| r.enforcement == taskflow_proto::GuardEnforcementMode::Required)
            })
    } else {
        false
    };
    let Some(ref node_id) = ws.assigned_node_id else {
        return outcome;
    };
    let Ok(node_view) = repo.get_node(node_id).await else {
        let msg = format!("freshness barrier: node '{node_id}' unavailable for {workspace_id}");
        tracing::warn!(workspace_id = %workspace_id, node_id = %node_id, "{msg}");
        outcome.warnings.push(msg.clone());
        if has_required_gov {
            outcome.blocked_reason = Some(msg);
        }
        return outcome;
    };
    let ep = node_view.node.endpoint.trim();
    if ep.is_empty() || taskflow_proto::is_sim_endpoint(ep) {
        return outcome;
    }
    if !transport.is_node_live_reachable(&node_view.node).await
        || !transport.is_tunnel_connected(node_id).await
    {
        let msg = format!(
            "freshness barrier deferred: node '{node_id}' unreachable (gov_drifted={gov_drifted}, shared_drifted={shared_drifted})"
        );
        tracing::warn!(workspace_id = %workspace_id, node_id = %node_id, "{msg}");
        outcome.warnings.push(msg.clone());
        if has_required_gov {
            outcome.blocked_reason = Some(msg);
        }
        return outcome;
    }
    let _ = tokio::time::timeout(FRESHNESS_BARRIER_TIMEOUT, async {
        if gov_drifted {
            match Box::pin(crate::control_http::resolve_governance_sync_update(
                repo, &ws,
            ))
            .await
            {
                Ok(gov_update) => {
                    let (resp, synced_rev) = Box::pin(
                        crate::control_http::send_workspace_metadata_sync_to_endpoint_with_gov(
                            transport,
                            node_id,
                            &ws,
                            false,
                            false,
                            Vec::new(),
                            gov_update,
                        ),
                    )
                    .await;
                    if resp.is_some() {
                        if let Some(rev) = synced_rev {
                            let _ = repo.mark_workspace_governance_synced(workspace_id, rev).await;
                        }
                        outcome.gov_synced = true;
                    } else {
                        let msg = format!(
                            "freshness barrier: governance sync failed for {workspace_id} (rev={gov_rev})"
                        );
                        tracing::warn!(workspace_id = %workspace_id, "{msg}");
                        outcome.warnings.push(msg);
                    }
                }
                Err(err) => {
                    let msg = format!("freshness barrier: governance compile failed: {err}");
                    tracing::warn!(workspace_id = %workspace_id, "{msg}");
                    outcome.warnings.push(msg);
                }
            }
        }
        if shared_drifted {
            let git_lease = match git_handle {
                Some(gh) => gh.acquire().ok(),
                None => None,
            };
            match Box::pin(sync_workspace_shared_context_to_node(
                repo,
                git_lease.as_deref(),
                transport,
                &ws,
                node_id,
                ep,
            ))
            .await
            {
                Ok(_) => {
                    outcome.shared_synced = true;
                }
                Err(err) => {
                    let msg = format!("freshness barrier: shared context sync failed: {err}");
                    tracing::warn!(workspace_id = %workspace_id, "{msg}");
                    outcome.warnings.push(msg);
                }
            }
        }
    })
    .await
    .map_err(|_| {
        let msg = format!(
            "freshness barrier timed out after {}s for {workspace_id}",
            FRESHNESS_BARRIER_TIMEOUT.as_secs()
        );
        tracing::warn!(workspace_id = %workspace_id, "{msg}");
        outcome.warnings.push(msg);
    });
    if has_required_gov && gov_drifted && !outcome.gov_synced {
        let msg =
            outcome.warnings.first().cloned().unwrap_or_else(|| {
                format!("required governance drift not aligned for {workspace_id}")
            });
        outcome.blocked_reason = Some(msg);
    }
    outcome
}

fn derive_entry_title(rel_path: &str, content: &str, prev_title: Option<&str>) -> String {
    if let Some(t) = prev_title.map(str::trim).filter(|s| !s.is_empty()) {
        return t.to_string();
    }
    for line in content.lines().take(16) {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("# ") {
            let h = rest.trim();
            if !h.is_empty() {
                return h.chars().take(80).collect();
            }
        }
    }
    rel_path.rsplit('/').next().unwrap_or(rel_path).to_string()
}

pub(crate) struct OriginPackRefreshCandidate {
    pub entries: Vec<SharedKnowledgeEntryInput>,
    pub new_digest: String,
    pub total_bytes: u64,
    pub synced_at: String,
}

/// Reads and strictly validates upstream `origin_rel_paths` for an origin-backed knowledge pack
/// using the same Fail-Closed checks across background auto-sync, proposal dry-run, and apply.
pub(crate) async fn load_and_validate_origin_pack_refresh(
    repo: &TaskFlowRepo,
    git_svc: &BuiltinGitService,
    pack: &taskflow_proto::SharedKnowledgePack,
) -> Result<OriginPackRefreshCandidate, String> {
    let meta = pack
        .origin_metadata
        .as_ref()
        .ok_or_else(|| "knowledge pack has no origin_metadata".to_string())?;
    let origin_ws_id = meta.origin_workspace_id.trim();
    if origin_ws_id.is_empty() {
        return Err("origin_metadata.origin_workspace_id is empty".to_string());
    }
    let source_ws = repo
        .get_workspace(origin_ws_id)
        .await
        .map_err(|e| format!("failed loading origin workspace '{origin_ws_id}': {e}"))?;
    let head_sha = source_ws
        .head_commit_sha
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| format!("origin workspace '{origin_ws_id}' has no commit yet"))?;
    let source_secrets = collect_workspace_redaction_secrets(repo, origin_ws_id).await;

    let mut blob_entries: Vec<(String, Option<Vec<u8>>)> = Vec::new();
    let mut seen_origin_paths = BTreeSet::new();
    for raw_rel in &meta.origin_rel_paths {
        let norm = raw_rel
            .trim()
            .replace('\\', "/")
            .trim_start_matches('/')
            .to_string();
        if norm.is_empty() || !seen_origin_paths.insert(norm.to_ascii_lowercase()) {
            continue;
        }
        let bytes_opt = git_svc
            .read_regular_file_at_commit(origin_ws_id, head_sha, &norm)
            .await
            .map_err(|err| format!("failed reading '{norm}' at {head_sha}: {err}"))?;
        blob_entries.push((norm, bytes_opt));
    }

    let new_digest = crate::self_inspection::compute_origin_paths_digest_from_blobs(&blob_entries);
    let prev_titles: BTreeMap<String, String> = pack
        .entries
        .iter()
        .map(|e| (e.path.clone(), e.title.clone()))
        .collect();
    let mut next_entries: Vec<SharedKnowledgeEntryInput> = Vec::new();
    let mut total_bytes = 0u64;

    for (norm_path, bytes_opt) in blob_entries {
        let Some(bytes) = bytes_opt else {
            continue;
        };
        if bytes.len() > MAX_SHARED_DOC_BYTES {
            return Err(format!(
                "file '{norm_path}' exceeds {MAX_SHARED_DOC_BYTES} bytes ({})",
                bytes.len()
            ));
        }
        if let Err(err) = validate_shared_text_bytes(&bytes, &norm_path) {
            return Err(format!("file '{norm_path}' failed text validation: {err}"));
        }
        let text = String::from_utf8_lossy(&bytes);
        let (_scrubbed, hits) = scrub_shared_text(&text, &source_secrets);
        if hits > 0 {
            return Err(format!(
                "secret redaction hit ({hits}) detected in '{norm_path}'; auto-sync paused for human review"
            ));
        }
        let entry_path = taskflow_proto::normalize_and_validate_shared_entry_path(&norm_path)
            .unwrap_or_else(|_| {
                norm_path
                    .rsplit('/')
                    .next()
                    .unwrap_or(&norm_path)
                    .to_string()
            });
        let title = derive_entry_title(
            &entry_path,
            &text,
            prev_titles.get(&entry_path).map(String::as_str),
        );
        total_bytes = total_bytes.saturating_add(text.len() as u64);
        next_entries.push(SharedKnowledgeEntryInput {
            path: entry_path,
            title,
            content_markdown: text.into_owned(),
        });
    }
    if next_entries.is_empty() {
        return Err(
            "all origin_rel_paths were deleted or missing; auto-sync paused to avoid publishing an empty pack"
                .to_string(),
        );
    }
    if total_bytes > MAX_KNOWLEDGE_PACK_TOTAL_BYTES as u64 {
        return Err(format!(
            "refreshed pack exceeds {MAX_KNOWLEDGE_PACK_TOTAL_BYTES} bytes ({total_bytes})"
        ));
    }
    let synced_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    Ok(OriginPackRefreshCandidate {
        entries: next_entries,
        new_digest,
        total_bytes,
        synced_at,
    })
}

/// Automatically refreshes origin-backed `SharedKnowledgePack`s configured with `AUTO_ON_COMMIT`
/// (or `AUTO_ON_IDLE` when the origin workspace is idle). Strictly Fail-Closed on redaction hits,
/// non-UTF-8 content, oversize files/packs, or empty resulting packs (pauses auto-sync without
/// overwriting the published revision).
pub async fn auto_sync_origin_knowledge_packs_on_commit(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    upstream_ws_id: &str,
) {
    let Some(gh) = git_handle else {
        return;
    };
    let git_lease = match gh.acquire() {
        Ok(l) => l,
        Err(err) => {
            tracing::warn!(
                workspace_id = %upstream_ws_id,
                error = %err,
                "failed acquiring builtin-git lease for auto-sync knowledge packs"
            );
            return;
        }
    };
    auto_sync_origin_knowledge_packs_on_commit_with_git(
        repo,
        Some(gh),
        &git_lease,
        transport,
        upstream_ws_id,
    )
    .await;
}

async fn auto_sync_origin_knowledge_packs_on_commit_with_git(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    git_svc: &BuiltinGitService,
    transport: &AgentTransport,
    upstream_ws_id: &str,
) {
    let packs = match repo
        .list_auto_sync_packs_for_origin_workspace(upstream_ws_id)
        .await
    {
        Ok(p) if !p.is_empty() => p,
        Ok(_) => return,
        Err(err) => {
            tracing::warn!(
                workspace_id = %upstream_ws_id,
                error = %err,
                "failed listing auto-sync knowledge packs for origin workspace"
            );
            return;
        }
    };
    let source_ws = match repo.get_workspace(upstream_ws_id).await {
        Ok(ws) => ws,
        Err(TaskFlowError::NotFound(_)) => return,
        Err(err) => {
            tracing::warn!(
                workspace_id = %upstream_ws_id,
                error = %err,
                "failed loading origin workspace for auto-sync knowledge packs"
            );
            return;
        }
    };
    if source_ws.head_commit_sha.is_none() {
        return;
    }

    for pack in packs {
        let Some(mut meta) = pack.origin_metadata.clone() else {
            continue;
        };
        match meta.sync_mode {
            OriginSyncMode::Manual => continue,
            OriginSyncMode::AutoOnIdle if source_ws.status != WorkspaceStatus::Idle => continue,
            OriginSyncMode::AutoOnCommit | OriginSyncMode::AutoOnIdle => {}
        }
        if meta.auto_sync_paused {
            continue;
        }

        let cand = match load_and_validate_origin_pack_refresh(repo, git_svc, &pack).await {
            Ok(c) => c,
            Err(reason) => {
                tracing::warn!(
                    pack_id = %pack.pack_id,
                    origin_ws = %upstream_ws_id,
                    reason = %reason,
                    "auto-sync origin pack Fail-Closed; paused for human review"
                );
                let _ = repo
                    .record_shared_knowledge_pack_auto_sync_failure(&pack.pack_id, &reason)
                    .await;
                let affected_ws = repo
                    .list_shared_knowledge_pack_references(&pack.pack_id)
                    .await
                    .map(|refs| refs.into_iter().map(|r| r.workspace_id).collect())
                    .unwrap_or_default();
                crate::proposals::emit_pack_auto_refresh_blocked_proposal(
                    repo,
                    &pack,
                    &reason,
                    affected_ws,
                )
                .await;
                continue;
            }
        };
        if cand.new_digest == meta.origin_content_digest {
            continue;
        }

        meta.origin_content_digest = cand.new_digest;
        meta.synced_at = cand.synced_at;
        meta.last_auto_sync_error = None;
        meta.auto_sync_paused = false;

        match repo
            .update_shared_knowledge_pack(
                &pack.pack_id,
                UpdateSharedKnowledgePackRequest {
                    entries: Some(cand.entries),
                    origin_metadata: Some(meta),
                    ..Default::default()
                },
            )
            .await
        {
            Ok((updated, affected_ws_ids)) => {
                tracing::info!(
                    pack_id = %updated.pack_id,
                    revision = updated.revision,
                    affected_count = affected_ws_ids.len(),
                    "auto-synced origin knowledge pack revision"
                );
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
            Err(err) => {
                tracing::warn!(
                    pack_id = %pack.pack_id,
                    error = %err,
                    "failed updating auto-synced origin knowledge pack"
                );
                let _ = repo
                    .record_shared_knowledge_pack_auto_sync_failure(&pack.pack_id, &err.to_string())
                    .await;
            }
        }
    }
}

/// Ingests declarative `$DATA` repository export snapshots reported by Agent on checkpoint.
/// Validates `repo_id`, `rel_path`, and `oversized_paths` strictly; scans BOTH `content` and
/// `headings[].title` (even when `content` is `None`). Any secret redaction hit clears both
/// `content` and `headings` (Fail-Closed) and emits a mandatory-L2 blocking proposal.
pub async fn ingest_workspace_data_repo_export_snapshots(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    upstream_ws_id: &str,
    mut snapshots: Vec<DataRepoExportSnapshot>,
) {
    if snapshots.is_empty() {
        return;
    }
    let secrets = collect_workspace_redaction_secrets(repo, upstream_ws_id).await;
    snapshots.sort_by(|a, b| a.repo_id.cmp(&b.repo_id));
    let mut sanitized_snapshots: Vec<DataRepoExportSnapshot> = Vec::with_capacity(snapshots.len());
    let mut blocked_files: Vec<(String, String, usize)> = Vec::new();
    let mut agg_buf = String::new();
    for mut snap in snapshots {
        let rid = snap.repo_id.trim();
        if rid.is_empty()
            || rid.contains('/')
            || rid.contains('\\')
            || rid.contains("..")
            || rid.contains('\0')
            || rid.chars().any(char::is_control)
        {
            tracing::warn!(
                workspace_id = %upstream_ws_id,
                repo_id = %snap.repo_id,
                "rejected $DATA export snapshot with invalid repo_id"
            );
            continue;
        }
        snap.repo_id = rid.to_string();
        snap.oversized_paths.retain(|p| {
            let ok = taskflow_proto::is_exportable_data_repo_path(p);
            if !ok {
                tracing::warn!(
                    workspace_id = %upstream_ws_id,
                    repo_id = %snap.repo_id,
                    path = %p,
                    "dropped invalid $DATA export oversized_path"
                );
            }
            ok
        });
        snap.files.retain(|f| {
            let ok = taskflow_proto::is_exportable_data_repo_path(&f.rel_path);
            if !ok {
                tracing::warn!(
                    workspace_id = %upstream_ws_id,
                    repo_id = %snap.repo_id,
                    rel_path = %f.rel_path,
                    "dropped invalid $DATA export file rel_path"
                );
            }
            ok
        });
        agg_buf.push_str(&format!("{}:{}\n", snap.repo_id, snap.content_digest));
        for f in &mut snap.files {
            let mut content_hits = 0usize;
            let scrubbed_content = if let Some(raw) = f.content.take() {
                let (scrubbed, hits) = scrub_shared_text(&raw, &secrets);
                content_hits = hits;
                Some(scrubbed)
            } else {
                None
            };
            let mut heading_hits = 0usize;
            for h in &mut f.headings {
                let (scrubbed_title, hits) = scrub_shared_text(&h.title, &secrets);
                h.title = scrubbed_title;
                heading_hits += hits;
            }
            let total_hits = content_hits.saturating_add(heading_hits);
            if total_hits > 0 {
                f.content = None;
                f.headings.clear();
                blocked_files.push((snap.repo_id.clone(), f.rel_path.clone(), total_hits));
                tracing::warn!(
                    workspace_id = %upstream_ws_id,
                    repo_id = %snap.repo_id,
                    rel_path = %f.rel_path,
                    content_hits,
                    heading_hits,
                    "Fail-Closed: cleared $DATA export file content and headings due to secret redaction hit"
                );
            } else {
                f.content = scrubbed_content;
            }
            let headings_sig: String = f
                .headings
                .iter()
                .map(|h| format!("{}:{}:{}", h.level, h.start_line, h.title))
                .collect::<Vec<_>>()
                .join(";");
            agg_buf.push_str(&format!(
                "{}|{}|{}|{}|{}|{}|{}\n",
                f.rel_path,
                f.sha256,
                f.size_bytes,
                f.exceeds_limit,
                f.content.is_some(),
                f.headings.len(),
                headings_sig
            ));
        }
        sanitized_snapshots.push(snap);
    }
    if !blocked_files.is_empty() {
        crate::proposals::emit_data_export_redaction_blocked_proposal(
            repo,
            upstream_ws_id,
            &blocked_files,
        )
        .await;
    }
    if sanitized_snapshots.is_empty() {
        return;
    }
    let aggregate_digest = compute_sha256_hex(agg_buf.as_bytes());
    match repo
        .record_workspace_data_export_snapshots(
            upstream_ws_id,
            &sanitized_snapshots,
            &aggregate_digest,
        )
        .await
    {
        Ok(Some((data_rev, consumers))) if !consumers.is_empty() => {
            tracing::info!(
                workspace_id = %upstream_ws_id,
                data_export_revision = data_rev,
                consumers = consumers.len(),
                "ingested $DATA export snapshots; fanning out to consumers"
            );
            let _ = Box::pin(recompute_and_propagate_shared_context_updates(
                repo, git_handle, transport, &consumers,
            ))
            .await;
        }
        Ok(_) => {}
        Err(err) => {
            tracing::warn!(
                workspace_id = %upstream_ws_id,
                error = %err,
                "failed recording $DATA export snapshots"
            );
        }
    }
}

/// Called after an upstream workspace commits files/state. First runs `AUTO_ON_COMMIT` origin
/// knowledge pack refreshes unconditionally, then computes decoupled Track 2 export digests:
/// skips revision bump entirely when unexported files changed; when only the delivery summary
/// changed, notifies only consumers that opted into `include_delivery_summary=true`.
pub async fn on_upstream_workspace_committed(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    upstream_ws_id: &str,
) {
    Box::pin(auto_sync_origin_knowledge_packs_on_commit(
        repo,
        git_handle,
        transport,
        upstream_ws_id,
    ))
    .await;

    let policy = match repo
        .get_workspace_context_export_if_enabled(upstream_ws_id)
        .await
    {
        Ok(Some(policy)) => policy,
        Ok(None) => return,
        Err(err) => {
            tracing::warn!(
                workspace_id = %upstream_ws_id,
                error = %err,
                "failed loading upstream context export policy"
            );
            return;
        }
    };
    let source_ws = match repo.get_workspace(upstream_ws_id).await {
        Ok(ws) => ws,
        Err(TaskFlowError::NotFound(_)) => return,
        Err(err) => {
            tracing::warn!(
                workspace_id = %upstream_ws_id,
                error = %err,
                "failed loading upstream workspace for export digest check"
            );
            return;
        }
    };
    let digests = match compute_workspace_export_content_digests(
        repo, git_handle, &source_ws, &policy,
    )
    .await
    {
        Ok(digests) => digests,
        Err(err) => {
            tracing::warn!(
                workspace_id = %upstream_ws_id,
                error = %err,
                "failed computing upstream export content digest; skipping digest update and fan-out"
            );
            return;
        }
    };
    match repo
        .record_workspace_export_content_digests(
            upstream_ws_id,
            &digests.full_digest,
            &digests.files_digest,
        )
        .await
    {
        Ok(Some((_new_rev, _new_files_rev, affected_consumers))) => {
            if !affected_consumers.is_empty() {
                let _ = Box::pin(recompute_and_propagate_shared_context_updates(
                    repo,
                    git_handle,
                    transport,
                    &affected_consumers,
                ))
                .await;
            }
        }
        Ok(None) => {}
        Err(err) => {
            tracing::warn!(
                workspace_id = %upstream_ws_id,
                error = %err,
                "failed recording upstream export content digest"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{
        CommitReason, CreateWorkspaceRequest, GitRepoSource, UpdateWorkspaceContextExportRequest,
        WorkspaceExportVisibility,
    };

    #[tokio::test]
    async fn export_digest_fails_closed_when_builtin_git_unavailable() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo.create_workspace(
            CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: Some("WS-UP".into()),
                name: "Upstream".into(),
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
        repo.record_control_context_commit(
            "WS-UP",
            0,
            1,
            "master",
            &"a".repeat(40),
            &"b".repeat(64),
            CommitReason::Init,
        )
        .await
        .unwrap();
        let (policy, _, _) = repo
            .upsert_workspace_context_export(
                "WS-UP",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::OwnerGroup,
                    allowed_consumer_workspace_ids: vec![],
                    export_globs: vec!["artifacts/**".into()],
                    exclude_globs: vec![],
                    include_delivery_summary: false,
                    summary_max_entries: 5,
                    data_repo_exports: Vec::new(),
                },
            )
            .await
            .unwrap();
        assert!(
            repo.set_workspace_export_baseline_digest(
                "WS-UP",
                policy.export_revision,
                "baseline123"
            )
            .await
            .unwrap()
        );
        let source_ws = repo.get_workspace("WS-UP").await.unwrap();
        assert!(
            compute_workspace_export_content_digest(&repo, None, &source_ws, &policy)
                .await
                .is_err()
        );
        let transport = AgentTransport::disconnected(String::new());
        on_upstream_workspace_committed(&repo, None, &transport, "WS-UP").await;
        let after = repo.get_workspace_context_export("WS-UP").await.unwrap();
        assert_eq!(after.export_revision, policy.export_revision);
        assert_eq!(after.last_content_digest.as_deref(), Some("baseline123"));
    }

    #[tokio::test]
    async fn consumer_without_delivery_summary_uses_files_revision_and_ignores_summary_churn() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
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
        repo.create_workspace(mk_ws("WS-SRC"), None).await.unwrap();
        let (ws_no_sum, _) = repo
            .create_workspace(mk_ws("WS-NOSUM"), None)
            .await
            .unwrap();
        let (pol, _, _) = repo
            .upsert_workspace_context_export(
                "WS-SRC",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::OwnerGroup,
                    allowed_consumer_workspace_ids: vec![],
                    export_globs: vec!["artifacts/*.md".into()],
                    exclude_globs: vec![],
                    include_delivery_summary: true,
                    summary_max_entries: 5,
                    data_repo_exports: Vec::new(),
                },
            )
            .await
            .unwrap();
        repo.set_workspace_export_baseline_digests(
            "WS-SRC",
            pol.export_revision,
            "full-v1",
            "files-v1",
        )
        .await
        .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-NOSUM",
            &[taskflow_proto::WorkspaceSharedContextBindingInput {
                alias: "src".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-SRC".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec![],
                    include_delivery_summary: false,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();

        let eval1 = resolve_workspace_shared_context(&repo, None, &ws_no_sum, None)
            .await
            .unwrap();
        assert_eq!(
            eval1.binding_statuses[0].source_label,
            format!("ws:WS-SRC@f{}", pol.files_export_revision)
        );
        // Simulate summary-only churn: export_revision bumps while files_export_revision stays fixed.
        let (new_rev, new_files_rev, affected) = repo
            .record_workspace_export_content_digests("WS-SRC", "full-v2-summary", "files-v1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(new_rev, pol.export_revision + 1);
        assert_eq!(new_files_rev, pol.files_export_revision);
        assert!(affected.is_empty());

        let eval2 = resolve_workspace_shared_context(&repo, None, &ws_no_sum, None)
            .await
            .unwrap();
        assert_eq!(
            eval1.binding_statuses[0].source_label,
            eval2.binding_statuses[0].source_label
        );
        assert_eq!(eval1.payload.bundle_digest, eval2.payload.bundle_digest);
    }

    #[tokio::test]
    async fn auto_shared_context_push_defers_while_control_activating_guard_held() {
        use taskflow_proto::{CreateNodeRequest, HostInfo, MigrateWorkspaceRequest, MigrationMode};

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo.upsert_node(CreateNodeRequest {
            node_id: Some("node-1".into()),
            name: "Node 1".into(),
            endpoint: "tunnel://node-1".into(),
            zone: "AZ-1".into(),
            capability_tags: vec!["Process".into()],
            max_slots: 4,
            disk_total_mb: 50_000,
            disk_used_mb: 1_000,
            host_info: Some(HostInfo::default()),
        })
        .await
        .unwrap();
        repo.create_workspace(
            CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: Some("WS-ACT-DEFER".into()),
                name: "Activating Defer".into(),
                work_dir: None,
                owner_group: "core".into(),
                common_goal: "test activating deferral".into(),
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
        let ord = repo
            .create_migration_order(
                "WS-ACT-DEFER",
                &MigrateWorkspaceRequest {
                    target_node_id: Some("node-1".into()),
                    mode: MigrationMode::LiveCheckpoint,
                    operator: "test".into(),
                    reason: "dispatch".into(),
                    force_takeover: false,
                },
            )
            .await
            .unwrap();
        repo.atomic_handover_epoch(
            "WS-ACT-DEFER",
            &ord.order_id,
            Some("node-1"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
        repo.set_workspace_shared_context_digest("WS-ACT-DEFER", Some("digest-v1"))
            .await
            .unwrap();

        let ws_idle = repo.get_workspace("WS-ACT-DEFER").await.unwrap();
        assert!(!ws_idle.activating);
        assert!(!should_defer_auto_shared_context_push(&ws_idle, false));

        let guard = repo.enter_workspace_activating("WS-ACT-DEFER");
        let ws_act = repo.get_workspace("WS-ACT-DEFER").await.unwrap();
        assert!(ws_act.activating);
        assert!(should_defer_auto_shared_context_push(
            &ws_act,
            ws_act.activating
        ));
        let transport = AgentTransport::disconnected(String::new());
        let counts = propagate_workspace_shared_context_updates(
            &repo,
            None,
            &transport,
            &["WS-ACT-DEFER".to_string()],
        )
        .await;
        assert_eq!(counts, (0, 1));

        drop(guard);
        let ws_after = repo.get_workspace("WS-ACT-DEFER").await.unwrap();
        assert!(!ws_after.activating);
        assert!(!should_defer_auto_shared_context_push(
            &ws_after,
            ws_after.activating
        ));

        repo.set_workspace_status(
            "WS-ACT-DEFER",
            WorkspaceStatus::Blocked,
            Some("blocked test"),
        )
        .await
        .unwrap();
        let blocked_guard = repo.enter_workspace_activating("WS-ACT-DEFER");
        let ws_blocked = repo.get_workspace("WS-ACT-DEFER").await.unwrap();
        assert_eq!(ws_blocked.status, WorkspaceStatus::Blocked);
        assert!(!ws_blocked.activating);
        let blocked_activating = ws_blocked.activating
            || repo.is_workspace_activating_on_node(
                &ws_blocked.workspace_id,
                ws_blocked.assigned_node_id.as_deref(),
            );
        assert!(blocked_activating);
        assert!(should_defer_auto_shared_context_push(
            &ws_blocked,
            blocked_activating
        ));
        let blocked_counts = propagate_workspace_shared_context_updates(
            &repo,
            None,
            &transport,
            &["WS-ACT-DEFER".to_string()],
        )
        .await;
        assert_eq!(blocked_counts, (0, 1));

        drop(blocked_guard);
        let ws_blocked_after = repo.get_workspace("WS-ACT-DEFER").await.unwrap();
        let is_activating_after = ws_blocked_after.activating
            || repo.is_workspace_activating_on_node(
                &ws_blocked_after.workspace_id,
                ws_blocked_after.assigned_node_id.as_deref(),
            );
        assert!(!is_activating_after);
        assert!(!should_defer_auto_shared_context_push(
            &ws_blocked_after,
            is_activating_after
        ));
    }

    #[tokio::test]
    async fn post_activate_shared_context_catchup_enforces_fence_and_i6_running_guard() {
        use taskflow_proto::{CreateNodeRequest, HostInfo, MigrateWorkspaceRequest, MigrationMode};

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo.upsert_node(CreateNodeRequest {
            node_id: Some("node-a".into()),
            name: "Node A".into(),
            endpoint: "tunnel://node-a".into(),
            zone: "AZ-1".into(),
            capability_tags: vec!["Process".into()],
            max_slots: 4,
            disk_total_mb: 50_000,
            disk_used_mb: 1_000,
            host_info: Some(HostInfo::default()),
        })
        .await
        .unwrap();
        repo.create_workspace(
            CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: Some("WS-CATCHUP".into()),
                name: "Catchup Guard".into(),
                work_dir: None,
                owner_group: "core".into(),
                common_goal: "test catchup guard".into(),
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
        let ord = repo
            .create_migration_order(
                "WS-CATCHUP",
                &MigrateWorkspaceRequest {
                    target_node_id: Some("node-a".into()),
                    mode: MigrationMode::LiveCheckpoint,
                    operator: "test".into(),
                    reason: "dispatch".into(),
                    force_takeover: false,
                },
            )
            .await
            .unwrap();
        repo.atomic_handover_epoch(
            "WS-CATCHUP",
            &ord.order_id,
            Some("node-a"),
            WorkspaceStatus::Idle,
        )
        .await
        .unwrap();
        repo.set_workspace_shared_context_digest("WS-CATCHUP", Some("digest-v2"))
            .await
            .unwrap();

        let base_ws = repo.get_workspace("WS-CATCHUP").await.unwrap();
        let token = base_ws.instance_token.clone().unwrap();
        let epoch = base_ws.current_epoch;

        // activate_on_target mode (allow_active_db_when_agent_idle = false)
        assert!(can_run_post_activate_shared_context_catchup(
            &base_ws,
            "node-a",
            epoch,
            &token,
            None,
            WorkspaceStatus::Idle,
            false,
        ));
        let mut cleared_ws = base_ws.clone();
        cleared_ws.shared_context_digest = None;
        cleared_ws.node_synced_shared_context_digest = Some("digest-v1".into());
        assert!(can_run_post_activate_shared_context_catchup(
            &cleared_ws,
            "node-a",
            epoch,
            &token,
            None,
            WorkspaceStatus::Idle,
            false,
        ));
        let mut blocked_ws = base_ws.clone();
        blocked_ws.status = WorkspaceStatus::Blocked;
        assert!(can_run_post_activate_shared_context_catchup(
            &blocked_ws,
            "node-a",
            epoch,
            &token,
            None,
            WorkspaceStatus::Idle,
            false,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &base_ws,
            "node-a",
            epoch,
            &token,
            Some("ITM-1"),
            WorkspaceStatus::Idle,
            false,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &base_ws,
            "node-a",
            epoch,
            &token,
            None,
            WorkspaceStatus::Active,
            false,
        ));
        let mut active_ws = base_ws.clone();
        active_ws.status = WorkspaceStatus::Active;
        assert!(!can_run_post_activate_shared_context_catchup(
            &active_ws,
            "node-a",
            epoch,
            &token,
            None,
            WorkspaceStatus::Idle,
            false,
        ));
        for status in [
            WorkspaceStatus::AwaitingInput,
            WorkspaceStatus::Migrating,
            WorkspaceStatus::Paused,
            WorkspaceStatus::Unbound,
            WorkspaceStatus::Completed,
        ] {
            let mut other_ws = base_ws.clone();
            other_ws.status = status;
            assert!(!can_run_post_activate_shared_context_catchup(
                &other_ws,
                "node-a",
                epoch,
                &token,
                None,
                WorkspaceStatus::Idle,
                false,
            ));
            assert!(!can_run_post_activate_shared_context_catchup(
                &other_ws,
                "node-a",
                epoch,
                &token,
                None,
                WorkspaceStatus::Idle,
                true,
            ));
        }
        assert!(!can_run_post_activate_shared_context_catchup(
            &base_ws,
            "node-b",
            epoch,
            &token,
            None,
            WorkspaceStatus::Idle,
            false,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &base_ws,
            "node-a",
            epoch + 1,
            &token,
            None,
            WorkspaceStatus::Idle,
            false,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &base_ws,
            "node-a",
            epoch,
            "tok_other",
            None,
            WorkspaceStatus::Idle,
            false,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &base_ws,
            "node-a",
            epoch,
            "",
            None,
            WorkspaceStatus::Idle,
            false,
        ));
        let mut equal_ws = base_ws.clone();
        equal_ws.node_synced_shared_context_digest = equal_ws.shared_context_digest.clone();
        assert!(!can_run_post_activate_shared_context_catchup(
            &equal_ws,
            "node-a",
            epoch,
            &token,
            None,
            WorkspaceStatus::Idle,
            false,
        ));

        // persist_activate_workspace_response mode (allow_active_db_when_agent_idle = true)
        assert!(can_run_post_activate_shared_context_catchup(
            &active_ws,
            "node-a",
            epoch,
            &token,
            None,
            WorkspaceStatus::Idle,
            true,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &active_ws,
            "node-a",
            epoch,
            &token,
            Some("ITM-1"),
            WorkspaceStatus::Idle,
            true,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &active_ws,
            "node-a",
            epoch,
            &token,
            None,
            WorkspaceStatus::Active,
            true,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &active_ws,
            "node-b",
            epoch,
            &token,
            None,
            WorkspaceStatus::Idle,
            true,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &active_ws,
            "node-a",
            epoch + 1,
            &token,
            None,
            WorkspaceStatus::Idle,
            true,
        ));
        assert!(!can_run_post_activate_shared_context_catchup(
            &active_ws,
            "node-a",
            epoch,
            "tok_other",
            None,
            WorkspaceStatus::Idle,
            true,
        ));
    }

    #[tokio::test]
    async fn export_exclude_globs_filter_resolved_files_and_digest() {
        let tmp = tempfile::tempdir().unwrap();
        let git_svc = std::sync::Arc::new(
            BuiltinGitService::new(crate::BuiltinGitConfig {
                repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
                keep_recent_epochs: 1,
                default_token_ttl_secs: 600,
                ..Default::default()
            })
            .unwrap(),
        );
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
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
        repo.create_workspace(mk_ws("WS-EX-UP"), None)
            .await
            .unwrap();
        let (ws_dn, _) = repo
            .create_workspace(mk_ws("WS-EX-DN"), None)
            .await
            .unwrap();

        git_svc.ensure_repo("WS-EX-UP").await.unwrap();
        let c1 = git_svc
            .commit_workspace_files(
                "WS-EX-UP",
                "master",
                None,
                0,
                1,
                "goal",
                &taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                &[
                    taskflow_proto::WorkspaceSeedFile {
                        path: "docs/public.md".into(),
                        content: "public v1".into(),
                    },
                    taskflow_proto::WorkspaceSeedFile {
                        path: "docs/internal/secret.md".into(),
                        content: "internal v1".into(),
                    },
                ],
                &[],
                "seed v1",
            )
            .await
            .unwrap();
        repo.record_control_context_commit(
            "WS-EX-UP",
            0,
            1,
            "master",
            &c1.commit_sha,
            &"b".repeat(64),
            CommitReason::Init,
        )
        .await
        .unwrap();

        let (policy, _, _) = repo
            .upsert_workspace_context_export(
                "WS-EX-UP",
                UpdateWorkspaceContextExportRequest {
                    enabled: true,
                    visibility: WorkspaceExportVisibility::OwnerGroup,
                    export_globs: vec!["docs/**".into()],
                    exclude_globs: vec!["docs/internal/**".into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-EX-DN",
            &[taskflow_proto::WorkspaceSharedContextBindingInput {
                alias: "up".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-EX-UP".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec![],
                    include_delivery_summary: false,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();

        let eval = resolve_workspace_shared_context(&repo, Some(&*git_svc), &ws_dn, None)
            .await
            .unwrap();
        let resolved_paths: Vec<&str> = eval
            .payload
            .files
            .iter()
            .map(|f| f.rel_path.as_str())
            .collect();
        assert!(resolved_paths.iter().any(|p| p.ends_with("docs/public.md")));
        assert!(
            !resolved_paths
                .iter()
                .any(|p| p.contains("docs/internal/secret.md"))
        );

        let src_v1 = repo.get_workspace("WS-EX-UP").await.unwrap();
        let d1 = compute_workspace_export_content_digests_with_git(
            &repo,
            Some(&*git_svc),
            &src_v1,
            &policy,
        )
        .await
        .unwrap();

        // Mutating only the excluded file must leave files_digest completely unchanged.
        let c2 = git_svc
            .commit_workspace_files(
                "WS-EX-UP",
                "master",
                Some(&c1.commit_sha),
                1,
                2,
                "goal",
                &taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                &[taskflow_proto::WorkspaceSeedFile {
                    path: "docs/internal/secret.md".into(),
                    content: "internal v2 changed".into(),
                }],
                &[],
                "touch excluded only",
            )
            .await
            .unwrap();
        repo.record_control_context_commit(
            "WS-EX-UP",
            0,
            2,
            "master",
            &c2.commit_sha,
            &"c".repeat(64),
            CommitReason::ManualEdit,
        )
        .await
        .unwrap();
        let src_v2 = repo.get_workspace("WS-EX-UP").await.unwrap();
        let d2 = compute_workspace_export_content_digests_with_git(
            &repo,
            Some(&*git_svc),
            &src_v2,
            &policy,
        )
        .await
        .unwrap();
        assert_eq!(d1.files_digest, d2.files_digest);
    }

    #[tokio::test]
    async fn freshness_barrier_short_circuits_without_rpc_when_synced() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected(String::new());
        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    workspace_id: Some("WS-FRESH".into()),
                    name: "Fresh".into(),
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
        use taskflow_proto::{CreateNodeRequest, HostInfo, MigrateWorkspaceRequest, MigrationMode};

        // Register a tunnel node and assign the workspace at epoch 1 (IDLE) with matching digests/revs.
        repo.upsert_node(CreateNodeRequest {
            node_id: Some("node-f".into()),
            name: "Node Fresh".into(),
            endpoint: "tunnel://node-f".into(),
            zone: "AZ-1".into(),
            capability_tags: vec!["Process".into()],
            max_slots: 4,
            disk_total_mb: 50_000,
            disk_used_mb: 1_000,
            host_info: Some(HostInfo::default()),
        })
        .await
        .unwrap();
        let ord = repo
            .create_migration_order(
                &ws.workspace_id,
                &MigrateWorkspaceRequest {
                    target_node_id: Some("node-f".into()),
                    mode: MigrationMode::LiveCheckpoint,
                    operator: "test".into(),
                    reason: "dispatch".into(),
                    force_takeover: false,
                },
            )
            .await
            .unwrap();
        let handed = repo
            .atomic_handover_epoch(
                &ws.workspace_id,
                &ord.order_id,
                Some("node-f"),
                WorkspaceStatus::Idle,
            )
            .await
            .unwrap();
        repo.set_workspace_shared_context_digest(&ws.workspace_id, Some("dig-1"))
            .await
            .unwrap();
        repo.mark_workspace_shared_context_synced(
            &ws.workspace_id,
            handed.0.current_epoch,
            Some("dig-1"),
        )
        .await
        .unwrap();
        let (gov_rev, _) = repo
            .get_workspace_governance_sync_revisions(&ws.workspace_id)
            .await
            .unwrap();
        repo.mark_workspace_governance_synced(&ws.workspace_id, gov_rev)
            .await
            .unwrap();

        let outcome =
            ensure_workspace_freshness_before_turn(&repo, None, &transport, &ws.workspace_id).await;
        assert!(!outcome.gov_synced);
        assert!(!outcome.shared_synced);
        assert!(outcome.warnings.is_empty());

        // When node_synced_governance_revision != governance_policy_revision (even if synced > rev),
        // barrier detects drift and emits a Fail-Loud warning on unreachable node.
        repo.mark_workspace_governance_synced(&ws.workspace_id, gov_rev + 1)
            .await
            .unwrap();
        let drifted =
            ensure_workspace_freshness_before_turn(&repo, None, &transport, &ws.workspace_id).await;
        assert!(
            drifted
                .warnings
                .iter()
                .any(|w| w.contains("gov_drifted=true"))
        );
    }

    #[tokio::test]
    async fn auto_sync_origin_packs_updates_removes_deleted_and_pauses_fail_closed_on_secret() {
        let tmp = tempfile::tempdir().unwrap();
        let git_svc = BuiltinGitService::new(crate::BuiltinGitConfig {
            repos_dir: tmp.path().join("repos").to_string_lossy().to_string(),
            keep_recent_epochs: 1,
            default_token_ttl_secs: 600,
            ..Default::default()
        })
        .unwrap();
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected(String::new());
        repo.create_workspace(
            CreateWorkspaceRequest {
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                workspace_id: Some("WS-AUTO-UP".into()),
                name: "Auto Up".into(),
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
        git_svc.ensure_repo("WS-AUTO-UP").await.unwrap();
        let c1 = git_svc
            .commit_workspace_files(
                "WS-AUTO-UP",
                "master",
                None,
                0,
                1,
                "goal",
                &taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                &[
                    taskflow_proto::WorkspaceSeedFile {
                        path: "docs/keep.md".into(),
                        content: "# Keep\nv1".into(),
                    },
                    taskflow_proto::WorkspaceSeedFile {
                        path: "docs/drop.md".into(),
                        content: "# Drop\nv1".into(),
                    },
                ],
                &[],
                "seed v1",
            )
            .await
            .unwrap();
        repo.record_control_context_commit(
            "WS-AUTO-UP",
            0,
            1,
            "master",
            &c1.commit_sha,
            &"a".repeat(64),
            CommitReason::Init,
        )
        .await
        .unwrap();

        let pack = repo
            .create_shared_knowledge_pack(taskflow_proto::CreateSharedKnowledgePackRequest {
                slug: "auto-sync-e2e".into(),
                name: "Auto Sync E2E".into(),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: taskflow_proto::KnowledgeVisibility::AllWorkspaces,
                allowed_workspace_ids: vec![],
                entries: vec![
                    SharedKnowledgeEntryInput {
                        path: "docs/keep.md".into(),
                        title: "Keep".into(),
                        content_markdown: "# Keep\nv1".into(),
                    },
                    SharedKnowledgeEntryInput {
                        path: "docs/drop.md".into(),
                        title: "Drop".into(),
                        content_markdown: "# Drop\nv1".into(),
                    },
                ],
                origin_metadata: Some(taskflow_proto::SharedPackOriginMetadata {
                    origin_workspace_id: "WS-AUTO-UP".into(),
                    // Include duplicate casing to confirm order-preserving dedup.
                    origin_rel_paths: vec![
                        "docs/keep.md".into(),
                        "docs/KEEP.md".into(),
                        "docs/drop.md".into(),
                    ],
                    origin_content_digest: "stale-digest".into(),
                    synced_at: "2026-12-29T00:00:00Z".into(),
                    sync_mode: OriginSyncMode::AutoOnCommit,
                    last_auto_sync_error: None,
                    auto_sync_paused: false,
                }),
                auto_attach_rules: None,
            })
            .await
            .unwrap();

        // 1) Update keep.md and delete drop.md -> revision bumps to 2 and drop.md is removed.
        let c2 = git_svc
            .commit_workspace_files(
                "WS-AUTO-UP",
                "master",
                Some(&c1.commit_sha),
                1,
                2,
                "goal",
                &taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                &[taskflow_proto::WorkspaceSeedFile {
                    path: "docs/keep.md".into(),
                    content: "# Keep\nv2".into(),
                }],
                &["docs/drop.md".into()],
                "update keep and delete drop",
            )
            .await
            .unwrap();
        repo.record_control_context_commit(
            "WS-AUTO-UP",
            0,
            2,
            "master",
            &c2.commit_sha,
            &"b".repeat(64),
            CommitReason::ManualEdit,
        )
        .await
        .unwrap();

        auto_sync_origin_knowledge_packs_on_commit_with_git(
            &repo,
            None,
            &git_svc,
            &transport,
            "WS-AUTO-UP",
        )
        .await;

        let after_v2 = repo
            .get_shared_knowledge_pack(&pack.pack_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_v2.revision, 2);
        assert_eq!(after_v2.entries.len(), 1);
        assert_eq!(after_v2.entries[0].path, "docs/keep.md");
        assert!(after_v2.entries[0].content_markdown.contains("v2"));
        assert!(!after_v2.origin_metadata.as_ref().unwrap().auto_sync_paused);

        // 2) Inject workspace secret into keep.md -> Fail-Closed pause; revision & entries preserved.
        let secret = repo.derive_orchestrator_token("WS-AUTO-UP");
        let c3 = git_svc
            .commit_workspace_files(
                "WS-AUTO-UP",
                "master",
                Some(&c2.commit_sha),
                2,
                3,
                "goal",
                &taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                &[taskflow_proto::WorkspaceSeedFile {
                    path: "docs/keep.md".into(),
                    content: format!("# Keep\nv3 leak={secret}"),
                }],
                &[],
                "introduce secret",
            )
            .await
            .unwrap();
        repo.record_control_context_commit(
            "WS-AUTO-UP",
            0,
            3,
            "master",
            &c3.commit_sha,
            &"c".repeat(64),
            CommitReason::ManualEdit,
        )
        .await
        .unwrap();

        auto_sync_origin_knowledge_packs_on_commit_with_git(
            &repo,
            None,
            &git_svc,
            &transport,
            "WS-AUTO-UP",
        )
        .await;

        let after_v3 = repo
            .get_shared_knowledge_pack(&pack.pack_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_v3.revision, 2);
        assert_eq!(after_v3.entries[0].content_markdown, "# Keep\nv2");
        let meta = after_v3.origin_metadata.unwrap();
        assert!(meta.auto_sync_paused);
        assert!(
            meta.last_auto_sync_error
                .as_deref()
                .is_some_and(|e| e.contains("secret redaction hit"))
        );
    }

    #[tokio::test]
    async fn data_repo_export_zero_copy_pointer_projected_fallback_and_secret_fail_closed() {
        use taskflow_proto::{
            DataRepoConfig, DataStoreLayoutMode, ProcessDataStoreConfig,
            UpdateWorkspaceContextExportRequest, WorkspaceExportVisibility,
        };
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected(String::new());
        let mk_req = |id: &str, pds: Option<ProcessDataStoreConfig>| CreateWorkspaceRequest {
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
            process_data_store: pds,
            seed_files: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            auto_review_override: None,
            context_manifest: None,
            governance_bindings: vec![],
            resource_bindings: vec![],
        };
        let ro_pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![DataRepoConfig {
                repo_id: "ro-api".into(),
                mount_path: "deps/api".into(),
                git_repo_url: "git@github.com:MuIdea/api.git".into(),
                sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                enabled: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        repo.create_workspace(mk_req("WS-DATA-UP", None), None)
            .await
            .unwrap();
        let (ws_ro, _) = repo
            .create_workspace(mk_req("WS-DATA-RO", Some(ro_pds)), None)
            .await
            .unwrap();
        let (ws_unmounted, _) = repo
            .create_workspace(mk_req("WS-DATA-PROJ", None), None)
            .await
            .unwrap();

        repo.upsert_workspace_context_export(
            "WS-DATA-UP",
            UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: WorkspaceExportVisibility::OwnerGroup,
                data_repo_exports: vec![taskflow_proto::DataRepoExportRule {
                    repo_id: "api-repo".into(),
                    globs: vec!["docs/**".into()],
                    exclude_globs: vec![],
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        for cid in ["WS-DATA-RO", "WS-DATA-PROJ"] {
            repo.replace_workspace_shared_context_bindings(
                cid,
                &[WorkspaceSharedContextBindingInput {
                    alias: "api".into(),
                    source: SharedContextBindingSource::WorkspaceExport {
                        source_workspace_id: "WS-DATA-UP".into(),
                        version_mode: SharedVersionMode::FollowLatest,
                        pinned_commit_sha: None,
                        selected_paths: vec![],
                        include_delivery_summary: false,
                    },
                    match_keywords: vec![],
                    sort_order: 0,
                    read_only_notice: None,
                }],
            )
            .await
            .unwrap();
        }

        let leak = repo.derive_orchestrator_token("WS-DATA-UP");
        let snaps = vec![DataRepoExportSnapshot {
            repo_id: "api-repo".into(),
            git_repo_url: "https://github.com/muidea/api.git".into(),
            commit_sha: Some("1".repeat(40)),
            content_digest: "dig-api-1".into(),
            files: vec![
                taskflow_proto::DataRepoExportedFileMeta {
                    repo_id: "api-repo".into(),
                    rel_path: "docs/spec.md".into(),
                    sha256: compute_sha256_hex(b"# Spec\nv1"),
                    size_bytes: 9,
                    line_count: 2,
                    exceeds_limit: false,
                    headings: vec![],
                    content: Some("# Spec\nv1".into()),
                },
                taskflow_proto::DataRepoExportedFileMeta {
                    repo_id: "api-repo".into(),
                    rel_path: "docs/secret.md".into(),
                    sha256: compute_sha256_hex(b"secret"),
                    size_bytes: 20,
                    line_count: 1,
                    exceeds_limit: false,
                    headings: vec![],
                    content: Some(format!("token={leak}")),
                },
                taskflow_proto::DataRepoExportedFileMeta {
                    repo_id: "api-repo".into(),
                    rel_path: "docs/huge.md".into(),
                    sha256: String::new(),
                    size_bytes: (MAX_SHARED_DOC_BYTES + 10) as u64,
                    line_count: 0,
                    exceeds_limit: true,
                    headings: vec![],
                    content: None,
                },
            ],
            oversized_paths: vec!["docs/huge.md".into()],
        }];
        ingest_workspace_data_repo_export_snapshots(&repo, None, &transport, "WS-DATA-UP", snaps)
            .await;

        let stored_pol = repo
            .get_workspace_context_export("WS-DATA-UP")
            .await
            .unwrap();
        let stored_secret = stored_pol.data_export_snapshots[0]
            .files
            .iter()
            .find(|f| f.rel_path == "docs/secret.md")
            .unwrap();
        assert!(stored_secret.content.is_none());

        let eval_ro = resolve_workspace_shared_context(&repo, None, &ws_ro, None)
            .await
            .unwrap();
        assert!(eval_ro.payload.files.is_empty());
        assert_eq!(eval_ro.payload.contract_pointers.len(), 1);
        assert_eq!(
            eval_ro.binding_statuses[0].materialization_mode,
            SharedMaterializationMode::ZeroCopyPointer
        );
        assert_eq!(
            eval_ro.binding_statuses[0].pointer_mount_path.as_deref(),
            Some("deps/api")
        );
        assert!(
            eval_ro
                .payload
                .index_markdown
                .contains("ZERO_COPY_POINTER -> `$TASKFLOW_DATA_DIR/deps/api`")
        );
        assert!(
            serde_json::to_vec(&eval_ro.payload.contract_pointers[0])
                .unwrap()
                .len()
                <= CONTRACT_POINTER_MAX_JSON_BYTES
        );

        let eval_proj = resolve_workspace_shared_context(&repo, None, &ws_unmounted, None)
            .await
            .unwrap();
        assert_eq!(eval_proj.payload.contract_pointers.len(), 0);
        assert_eq!(eval_proj.payload.files.len(), 1);
        assert!(
            eval_proj.payload.files[0]
                .rel_path
                .ends_with("workspaces/api/data/api-repo/docs/spec.md")
        );
        assert!(
            eval_proj
                .payload
                .sync_warnings
                .iter()
                .any(|w| w.contains("EXPORT_FILE_EXCEEDS_LIMIT") && w.contains("docs/huge.md"))
        );
    }

    #[tokio::test]
    async fn rcy_055e_f01_f06_f07_headings_redaction_cold_digest_pinned_immutability_and_quota_isolation()
     {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let transport = AgentTransport::disconnected(String::new());
        let mk_ws = |id: &str, grp: &str, pds: Option<taskflow_proto::ProcessDataStoreConfig>| {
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
        };
        let up_pds = taskflow_proto::ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![taskflow_proto::DataRepoConfig {
                repo_id: "api-repo".into(),
                mount_path: "api-repo".into(),
                git_repo_url: "https://github.com/muidea/api.git".into(),
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                enabled: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        let ro_pds = taskflow_proto::ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![taskflow_proto::DataRepoConfig {
                repo_id: "ro-api".into(),
                mount_path: "deps/api".into(),
                git_repo_url: "https://github.com/muidea/api.git".into(),
                sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                enabled: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        repo.create_workspace(mk_ws("WS-F01-UP", "core", Some(up_pds)), None)
            .await
            .unwrap();
        let (ws_live, _) = repo
            .create_workspace(mk_ws("WS-F01-LIVE", "core", Some(ro_pds.clone())), None)
            .await
            .unwrap();
        let (ws_pin, _) = repo
            .create_workspace(mk_ws("WS-F01-PIN", "core", Some(ro_pds)), None)
            .await
            .unwrap();
        repo.upsert_workspace_context_export(
            "WS-F01-UP",
            taskflow_proto::UpdateWorkspaceContextExportRequest {
                enabled: true,
                visibility: taskflow_proto::WorkspaceExportVisibility::OwnerGroup,
                export_globs: vec![],
                data_repo_exports: vec![taskflow_proto::DataRepoExportRule {
                    repo_id: "api-repo".into(),
                    globs: vec!["docs/*.md".into()],
                    exclude_globs: vec![],
                }],
                include_delivery_summary: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-F01-LIVE",
            &[WorkspaceSharedContextBindingInput {
                alias: "api".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-F01-UP".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec![],
                    include_delivery_summary: true,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-F01-PIN",
            &[WorkspaceSharedContextBindingInput {
                alias: "api".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-F01-UP".into(),
                    version_mode: SharedVersionMode::PinnedCommit,
                    pinned_commit_sha: Some("1".repeat(40)),
                    selected_paths: vec![],
                    include_delivery_summary: false,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();

        let pin_before = resolve_workspace_shared_context(&repo, None, &ws_pin, None)
            .await
            .unwrap();
        let leak = repo.derive_orchestrator_token("WS-F01-UP");

        // F-01: secret in headings with content=Some AND content=None, plus traversal/.git paths.
        let snaps = vec![
            DataRepoExportSnapshot {
                repo_id: "../bad".into(),
                git_repo_url: "https://github.com/muidea/bad.git".into(),
                commit_sha: None,
                content_digest: "bad".into(),
                files: vec![],
                oversized_paths: vec![],
            },
            DataRepoExportSnapshot {
                repo_id: "api-repo".into(),
                git_repo_url: "https://github.com/muidea/api.git".into(),
                commit_sha: Some("2".repeat(40)),
                content_digest: "d-v1".into(),
                files: vec![
                    taskflow_proto::DataRepoExportedFileMeta {
                        repo_id: "api-repo".into(),
                        rel_path: "docs/a.md".into(),
                        sha256: compute_sha256_hex(b"ok"),
                        size_bytes: 20,
                        line_count: 2,
                        exceeds_limit: false,
                        headings: vec![taskflow_proto::SharedDocHeading {
                            level: 1,
                            title: format!("Secret {leak}"),
                            start_line: 1,
                            end_line: 2,
                            content_hash: "h".into(),
                        }],
                        content: Some("# Clean body".into()),
                    },
                    taskflow_proto::DataRepoExportedFileMeta {
                        repo_id: "api-repo".into(),
                        rel_path: "docs/b.md".into(),
                        sha256: compute_sha256_hex(b"none"),
                        size_bytes: 20,
                        line_count: 2,
                        exceeds_limit: false,
                        headings: vec![taskflow_proto::SharedDocHeading {
                            level: 2,
                            title: format!("CapSecret {leak}"),
                            start_line: 1,
                            end_line: 2,
                            content_hash: "h2".into(),
                        }],
                        content: None,
                    },
                    taskflow_proto::DataRepoExportedFileMeta {
                        repo_id: "api-repo".into(),
                        rel_path: ".git/config".into(),
                        sha256: String::new(),
                        size_bytes: 5,
                        line_count: 1,
                        exceeds_limit: false,
                        headings: vec![],
                        content: Some("ignored".into()),
                    },
                ],
                oversized_paths: vec!["../escape.md".into(), "docs/huge.md".into()],
            },
        ];
        ingest_workspace_data_repo_export_snapshots(&repo, None, &transport, "WS-F01-UP", snaps)
            .await;

        let pol = repo
            .get_workspace_context_export("WS-F01-UP")
            .await
            .unwrap();
        assert_eq!(pol.data_export_snapshots.len(), 1);
        assert_eq!(
            pol.data_export_snapshots[0].oversized_paths,
            vec!["docs/huge.md".to_string()]
        );
        assert_eq!(pol.data_export_snapshots[0].files.len(), 2);
        for f in &pol.data_export_snapshots[0].files {
            assert!(f.content.is_none());
            assert!(f.headings.is_empty());
        }
        let props = repo
            .list_governance_knowledge_proposals(
                Some(taskflow_proto::ProposalStatus::Pending),
                None,
                Some("WS-F01-UP"),
                None,
                10,
                0,
            )
            .await
            .unwrap();
        assert_eq!(props.total, 1);

        // F-07: PinnedCommit stays byte-for-byte immutable; FollowLatest includes +d{rev}.
        let pin_after = resolve_workspace_shared_context(&repo, None, &ws_pin, None)
            .await
            .unwrap();
        assert_eq!(
            pin_before.payload.bundle_digest,
            pin_after.payload.bundle_digest
        );
        assert_eq!(
            pin_before.binding_statuses[0].source_label,
            pin_after.binding_statuses[0].source_label
        );
        assert!(pin_after.payload.contract_pointers.is_empty());

        let live_d1 = resolve_workspace_shared_context(&repo, None, &ws_live, None)
            .await
            .unwrap();
        assert!(
            live_d1.payload.anchor_entries[0]
                .resolved_version
                .as_deref()
                .is_some_and(|v| v.contains("+d2"))
        );

        // F-06: Cold state renders marker in _shared_index.md and changes bundle_digest.
        repo.update_automation_policy_settings(
            &taskflow_proto::UpdateAutomationPolicySettingsRequest {
                cold_binding_zero_hit_turns: Some(5),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        // Also test F-07 quota isolation drops contract_pointers cleanly.
        repo.update_automation_policy_settings(
            &taskflow_proto::UpdateAutomationPolicySettingsRequest {
                per_binding_max_bytes: Some(65_536),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let big_snap = vec![DataRepoExportSnapshot {
            repo_id: "api-repo".into(),
            git_repo_url: "https://github.com/muidea/api.git".into(),
            commit_sha: Some("3".repeat(40)),
            content_digest: "d-v2".into(),
            files: vec![],
            oversized_paths: vec![],
        }];
        ingest_workspace_data_repo_export_snapshots(&repo, None, &transport, "WS-F01-UP", big_snap)
            .await;
        let live_d2 = resolve_workspace_shared_context(&repo, None, &ws_live, None)
            .await
            .unwrap();
        assert_ne!(
            live_d1.payload.anchor_entries[0].resolved_version,
            live_d2.payload.anchor_entries[0].resolved_version
        );
        // Simulate cold binding via 5 zero-hit turns using direct repo helper in storage test;
        // verify index_markdown cold marker path directly via render_shared_index_markdown.
        let mut cold_status = live_d2.binding_statuses[0].clone();
        cold_status.sync_health = SharedBindingSyncHealth::Cold;
        cold_status.is_cold = true;
        let cold_idx = render_shared_index_markdown(
            &[cold_status],
            &BTreeMap::new(),
            &live_d2.payload.contract_pointers,
        );
        assert!(cold_idx.contains("COLD (auto-demoted from hot anchor)"));
        assert_ne!(
            compute_shared_context_bundle_digest(
                &live_d2.payload.files,
                &live_d2.payload.index_markdown
            ),
            compute_shared_context_bundle_digest(&live_d2.payload.files, &cold_idx)
        );

        // Quota-isolated binding with unmounted large file + mounted zero-copy repo must not leak pointers.
        let (ws_qi, _) = repo
            .create_workspace(
                mk_ws(
                    "WS-F07-QI",
                    "core",
                    Some(taskflow_proto::ProcessDataStoreConfig {
                        enabled: true,
                        layout_mode: DataStoreLayoutMode::MultiSubdir,
                        repos: vec![taskflow_proto::DataRepoConfig {
                            repo_id: "ro-a".into(),
                            mount_path: "deps/a".into(),
                            git_repo_url: "https://github.com/muidea/repo-a.git".into(),
                            sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                            enabled: true,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                ),
                None,
            )
            .await
            .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-F07-QI",
            &[WorkspaceSharedContextBindingInput {
                alias: "api".into(),
                source: SharedContextBindingSource::WorkspaceExport {
                    source_workspace_id: "WS-F01-UP".into(),
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_commit_sha: None,
                    selected_paths: vec![],
                    include_delivery_summary: false,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();
        let qi_snaps = vec![
            DataRepoExportSnapshot {
                repo_id: "repo-a".into(),
                git_repo_url: "https://github.com/muidea/repo-a.git".into(),
                commit_sha: Some("4".repeat(40)),
                content_digest: "da".into(),
                files: vec![],
                oversized_paths: vec![],
            },
            DataRepoExportSnapshot {
                repo_id: "repo-big".into(),
                git_repo_url: "https://github.com/muidea/repo-big.git".into(),
                commit_sha: Some("5".repeat(40)),
                content_digest: "db".into(),
                files: vec![taskflow_proto::DataRepoExportedFileMeta {
                    repo_id: "repo-big".into(),
                    rel_path: "docs/big.md".into(),
                    sha256: "0".repeat(64),
                    size_bytes: 70_000,
                    line_count: 100,
                    exceeds_limit: false,
                    headings: vec![],
                    content: Some("a".repeat(70_000)),
                }],
                oversized_paths: vec![],
            },
        ];
        ingest_workspace_data_repo_export_snapshots(&repo, None, &transport, "WS-F01-UP", qi_snaps)
            .await;
        let qi_eval = resolve_workspace_shared_context(&repo, None, &ws_qi, None)
            .await
            .unwrap();
        assert_eq!(
            qi_eval.binding_statuses[0].sync_health,
            SharedBindingSyncHealth::QuotaIsolated
        );
        assert!(qi_eval.payload.contract_pointers.is_empty());
        assert!(qi_eval.binding_statuses[0].pointer_mount_path.is_none());
    }
}
