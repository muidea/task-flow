use crate::{agent_transport::AgentTransport, builtin_git::BuiltinGitService};
use modorch::ServiceHandle;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use taskflow_proto::{
    ApiErrorBody, MAX_SHARED_DOC_BYTES, MAX_WORKSPACE_SHARED_TOTAL_BYTES, NodeAdminStatus,
    NodeHealthStatus, ResolvedSharedContextFile, ResolvedSharedContextFileSummary,
    ResolvedSharedContextPayload, SHARED_SUMMARY_FILENAME, SharedContextAnchorEntry,
    SharedContextBindingSource, SharedContextBindingStatus, SharedVersionMode,
    SyncWorkspaceSharedContextRequest, SyncWorkspaceSharedContextResponse, TaskFlowError,
    TaskFlowResult, TaskItemStatus, Workspace, WorkspaceContextExportPolicy,
    WorkspaceSharedContextBindingInput, WorkspaceStatus, compute_sha256_hex,
    compute_shared_context_bundle_digest, is_export_visible_to_workspace,
    is_exportable_workspace_path, is_pack_visible_to_workspace, matches_export_policy_path,
    validate_shared_text_bytes,
};
use taskflow_storage::TaskFlowRepo;
use tokio::{sync::Semaphore, task::JoinSet};

#[derive(Debug, Clone, Default)]
pub struct ResolvedSharedContextEvaluation {
    pub payload: ResolvedSharedContextPayload,
    pub binding_statuses: Vec<SharedContextBindingStatus>,
    pub total_bytes: u64,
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
        out.push_str(&format!("## `{}` (`{}`)\n", st.alias, st.source_label));
        if let Some(note) = notices.get(&st.alias)
            && !note.trim().is_empty()
        {
            out.push_str(&format!("- Notice: {}\n", note.trim()));
        }
        if st.files.is_empty() {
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
        out.push('\n');
    }
    out
}

/// Resolves all Track 1 & Track 2 bindings for `consumer_ws` using Control SQLite and BuiltinGit.
/// Guarantees `_shared_index.md` and `bundle_digest` depend ONLY on resolved (pinned) versions,
/// keeping pinned consumers byte-for-byte immutable when upstream publishes newer versions.
pub async fn resolve_workspace_shared_context(
    repo: &TaskFlowRepo,
    git_opt: Option<&BuiltinGitService>,
    consumer_ws: &Workspace,
    candidate_bindings: Option<&[WorkspaceSharedContextBindingInput]>,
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
    let mut binding_statuses: Vec<SharedContextBindingStatus> = Vec::new();
    let mut anchor_hints: Vec<String> = Vec::new();
    let mut anchor_entries: Vec<SharedContextAnchorEntry> = Vec::new();
    let mut upstream_updates: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let mut conflicts: Vec<String> = Vec::new();
    let mut notices: BTreeMap<String, String> = BTreeMap::new();
    let mut total_redaction_hits = 0usize;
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
                    files.push(ResolvedSharedContextFile {
                        rel_path,
                        source_label: source_label.clone(),
                        sha256,
                        size_bytes,
                        content: scrubbed,
                    });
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
                let source_label = match version_mode {
                    SharedVersionMode::PinnedCommit => match resolved_commit.as_deref() {
                        Some(sha) => format!("ws:{}@{}", source_ws.workspace_id, short_sha(sha)),
                        None => format!("ws:{}@none", source_ws.workspace_id),
                    },
                    _ if summary_effective => {
                        format!("ws:{}@e{}", source_ws.workspace_id, policy.export_revision)
                    }
                    _ => {
                        let frev = if policy.files_export_revision > 0 {
                            policy.files_export_revision
                        } else {
                            policy.export_revision
                        };
                        format!("ws:{}@f{frev}", source_ws.workspace_id)
                    }
                };
                let source_secrets =
                    collect_workspace_redaction_secrets(repo, &source_ws.workspace_id).await;
                let mut key_rel_paths = Vec::new();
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
                                            "binding '{}': skipped '{}' ({} bytes > {MAX_SHARED_DOC_BYTES})",
                                            inp.alias, blob.path, blob.size_bytes
                                        );
                                        b_warns.push(msg.clone());
                                        warnings.push(msg);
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
                                            files.push(ResolvedSharedContextFile {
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
                        files.push(ResolvedSharedContextFile {
                            rel_path,
                            source_label: source_label.clone(),
                            sha256,
                            size_bytes,
                            content: summary_md,
                        });
                    }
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
                });
            }
        }
    }

    files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    let index_markdown = render_shared_index_markdown(&binding_statuses, &notices);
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
    };
    Ok(ResolvedSharedContextEvaluation {
        payload,
        binding_statuses,
        total_bytes,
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
    let payload = Box::pin(resolve_workspace_shared_context_for_sync(repo, git_opt, ws)).await?;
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
        if eval.total_bytes > MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64 {
            tracing::warn!(
                workspace_id = %ws.workspace_id,
                total_bytes = eval.total_bytes,
                limit = MAX_WORKSPACE_SHARED_TOTAL_BYTES,
                "recomputed shared context exceeds size limit; skipping digest update and push"
            );
            skipped_quota_workspace_ids.push(ws.workspace_id.clone());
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

/// Called after an upstream workspace commits files/state. Computes decoupled blob-hash digests:
/// skips revision bump entirely when unexported files changed; when only the delivery summary
/// changed, notifies only consumers that opted into `include_delivery_summary=true`.
pub async fn on_upstream_workspace_committed(
    repo: &TaskFlowRepo,
    git_handle: Option<&ServiceHandle<BuiltinGitService>>,
    transport: &AgentTransport,
    upstream_ws_id: &str,
) {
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
}
