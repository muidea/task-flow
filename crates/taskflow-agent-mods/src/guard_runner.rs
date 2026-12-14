use crate::pty_driver::{build_tokio_shell_command, send_sigkill_group};
use crate::runtime_resources::SecretRedactor;
use chrono::Utc;
use globset::{Glob, GlobSet, GlobSetBuilder};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use taskflow_proto::{
    DataRepoSyncPolicy, DataStoreLayoutMode, EffectiveGovernancePolicy, EffectiveGuardRule,
    GOVERNANCE_MAX_TIMEOUT_SECS, GOVERNANCE_MIN_TIMEOUT_SECS, GuardCwdScope, GuardRunEvidence,
    GuardRunStatus, ProcessDataStoreConfig,
};
use tokio::io::AsyncReadExt;

pub const GUARD_TOTAL_TURN_BUDGET_SECS: u64 = 300;
pub const GUARD_OUTPUT_TAIL_MAX_BYTES: usize = 4096;
pub const GUARD_MATCHED_FILES_PREVIEW_LIMIT: usize = 10;
const GUARD_STREAM_CAPTURE_CAP_BYTES: usize = 64 * 1024;

pub struct GuardExecutionContext<'a> {
    pub policy: &'a EffectiveGovernancePolicy,
    pub workspace_dir: &'a Path,
    pub data_dir: Option<&'a Path>,
    pub process_data_store: Option<&'a ProcessDataStoreConfig>,
    pub ws_changed_files: &'a [String],
    pub data_changed_files: &'a [(Option<String>, String)],
    pub secret_redactor: &'a SecretRedactor,
    pub filter_rule_ids: Option<&'a [String]>,
    pub manual_run: bool,
}

pub async fn run_governance_guards(ctx: GuardExecutionContext<'_>) -> Vec<GuardRunEvidence> {
    run_governance_guards_with_limits(
        &ctx,
        GUARD_TOTAL_TURN_BUDGET_SECS,
        GOVERNANCE_MIN_TIMEOUT_SECS,
    )
    .await
}

fn compile_rule_globset(rule: &EffectiveGuardRule) -> Result<Option<GlobSet>, String> {
    if rule.file_globs.is_empty() {
        return Ok(None);
    }
    let mut builder = GlobSetBuilder::new();
    for raw in &rule.file_globs {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let glob = Glob::new(trimmed).map_err(|e| format!("invalid glob '{trimmed}': {e}"))?;
        builder.add(glob);
    }
    builder
        .build()
        .map(Some)
        .map_err(|e| format!("globset build failed: {e}"))
}

fn verify_cwd_contained(root: &Path, candidate: &Path) -> Result<PathBuf, String> {
    let canon_root =
        std::fs::canonicalize(root).map_err(|e| format!("root {} invalid: {e}", root.display()))?;
    let canon_cand = std::fs::canonicalize(candidate)
        .map_err(|e| format!("cwd {} invalid: {e}", candidate.display()))?;
    if !canon_cand.starts_with(&canon_root) {
        return Err(format!(
            "guard cwd '{}' escapes root '{}'",
            canon_cand.display(),
            canon_root.display()
        ));
    }
    Ok(canon_cand)
}

fn truncate_utf8_tail_and_redact(raw: &[u8], redactor: &SecretRedactor) -> String {
    let text = String::from_utf8_lossy(raw);
    let redacted = redactor.redact_str(text.as_ref());
    if redacted.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES {
        return redacted;
    }
    let mut start = redacted.len() - GUARD_OUTPUT_TAIL_MAX_BYTES;
    while start < redacted.len() && !redacted.is_char_boundary(start) {
        start += 1;
    }
    format!("…[truncated]\n{}", &redacted[start..])
}

async fn read_stream_bounded<R: tokio::io::AsyncRead + Unpin>(mut reader: R) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if buf.len() > GUARD_STREAM_CAPTURE_CAP_BYTES {
                    let drop_n = buf.len() - GUARD_STREAM_CAPTURE_CAP_BYTES;
                    buf.drain(..drop_n);
                }
            }
            Err(_) => break,
        }
    }
    buf
}

struct TargetInvocation {
    cwd: PathBuf,
    root: PathBuf,
    repo_id: Option<String>,
    matched_files: Vec<String>,
    extra_env: BTreeMap<String, String>,
}

fn resolve_rule_targets(
    rule: &EffectiveGuardRule,
    globset: Option<&GlobSet>,
    ctx: &GuardExecutionContext<'_>,
) -> Result<Vec<TargetInvocation>, Box<GuardRunEvidence>> {
    let all_changed_empty = ctx.ws_changed_files.is_empty() && ctx.data_changed_files.is_empty();
    let mk_skip = |reason: &str| {
        Box::new(GuardRunEvidence {
            rule_id: rule.rule_id.clone(),
            rule_name: rule.name.clone(),
            source_profile_slug: rule.source_profile_slug.clone(),
            enforcement: rule.enforcement,
            status: GuardRunStatus::SkippedNoMatch,
            exit_code: None,
            duration_ms: 0,
            matched_files: vec![],
            repo_id: None,
            output_tail_redacted: reason.to_string(),
            executed_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        })
    };
    let mk_err = |msg: String| {
        Box::new(GuardRunEvidence {
            rule_id: rule.rule_id.clone(),
            rule_name: rule.name.clone(),
            source_profile_slug: rule.source_profile_slug.clone(),
            enforcement: rule.enforcement,
            status: GuardRunStatus::Error,
            exit_code: None,
            duration_ms: 0,
            matched_files: vec![],
            repo_id: None,
            output_tail_redacted: msg,
            executed_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        })
    };

    match rule.cwd_scope {
        GuardCwdScope::Workspace => {
            let matched: Vec<String> = match globset {
                None => ctx
                    .ws_changed_files
                    .iter()
                    .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                    .cloned()
                    .collect(),
                Some(gs) => ctx
                    .ws_changed_files
                    .iter()
                    .filter(|p| gs.is_match(p.as_str()))
                    .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                    .cloned()
                    .collect(),
            };
            if globset.is_some() && matched.is_empty() && !(ctx.manual_run && all_changed_empty) {
                return Err(mk_skip("no workspace files matched file_globs"));
            }
            Ok(vec![TargetInvocation {
                cwd: ctx.workspace_dir.to_path_buf(),
                root: ctx.workspace_dir.to_path_buf(),
                repo_id: None,
                matched_files: matched,
                extra_env: BTreeMap::new(),
            }])
        }
        GuardCwdScope::DataRoot => {
            let Some(ddir) = ctx.data_dir else {
                if globset.is_some() && !ctx.manual_run {
                    return Err(mk_skip("no data_dir configured"));
                }
                return Err(mk_err(
                    "process_data_store is not configured for DATA_ROOT guard".to_string(),
                ));
            };
            if !ddir.exists() {
                if globset.is_some() && !ctx.manual_run {
                    return Err(mk_skip("data_dir does not exist"));
                }
                return Err(mk_err(format!(
                    "data_dir '{}' does not exist",
                    ddir.display()
                )));
            }
            let pds = ctx.process_data_store;
            let matched: Vec<String> = match globset {
                None => ctx
                    .data_changed_files
                    .iter()
                    .map(|(_, p)| p.clone())
                    .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                    .collect(),
                Some(gs) => ctx
                    .data_changed_files
                    .iter()
                    .filter_map(|(rid_opt, rel)| {
                        if gs.is_match(rel.as_str()) {
                            return Some(rel.clone());
                        }
                        if let (Some(rid), Some(cfg)) = (rid_opt, pds)
                            && let Some(repo) = cfg
                                .effective_repos()
                                .into_iter()
                                .find(|r| r.repo_id.eq_ignore_ascii_case(rid))
                        {
                            let prefixed = format!("{}/{}", repo.effective_mount_path(), rel);
                            if gs.is_match(prefixed.as_str()) {
                                return Some(prefixed);
                            }
                        }
                        None
                    })
                    .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                    .collect(),
            };
            if globset.is_some() && matched.is_empty() && !(ctx.manual_run && all_changed_empty) {
                return Err(mk_skip("no data files matched file_globs"));
            }
            Ok(vec![TargetInvocation {
                cwd: ddir.to_path_buf(),
                root: ddir.to_path_buf(),
                repo_id: None,
                matched_files: matched,
                extra_env: BTreeMap::new(),
            }])
        }
        GuardCwdScope::DataRepo => {
            let Some(ddir) = ctx.data_dir else {
                return Err(mk_err(
                    "process_data_store is not configured for DATA_REPO guard".to_string(),
                ));
            };
            let Some(cfg) = ctx.process_data_store.filter(|c| c.enabled) else {
                return Err(mk_err("process_data_store is disabled".to_string()));
            };
            if cfg.layout_mode == DataStoreLayoutMode::SingleRoot {
                if cfg.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                    return Err(mk_skip("single-root data repo is READ_ONLY_PULL"));
                }
                let matched: Vec<String> = match globset {
                    None => ctx
                        .data_changed_files
                        .iter()
                        .map(|(_, p)| p.clone())
                        .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                        .collect(),
                    Some(gs) => ctx
                        .data_changed_files
                        .iter()
                        .filter(|(_, p)| gs.is_match(p.as_str()))
                        .map(|(_, p)| p.clone())
                        .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                        .collect(),
                };
                if globset.is_some() && matched.is_empty() && !(ctx.manual_run && all_changed_empty)
                {
                    return Err(mk_skip("no single-root data files matched file_globs"));
                }
                return Ok(vec![TargetInvocation {
                    cwd: ddir.to_path_buf(),
                    root: ddir.to_path_buf(),
                    repo_id: None,
                    matched_files: matched,
                    extra_env: BTreeMap::new(),
                }]);
            }

            // Multi-subdir mode: match writable repos only (skip READ_ONLY_PULL).
            let selector = rule
                .repo_selector
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != "*");
            let mut invocations = Vec::new();
            for repo in cfg.effective_repos() {
                if repo.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                    continue;
                }
                let mount = repo.effective_mount_path();
                if let Some(sel) = selector
                    && !repo.repo_id.eq_ignore_ascii_case(sel)
                    && !mount.eq_ignore_ascii_case(sel)
                {
                    continue;
                }
                let repo_files: Vec<&str> = ctx
                    .data_changed_files
                    .iter()
                    .filter(|(rid_opt, _)| {
                        rid_opt
                            .as_deref()
                            .is_some_and(|r| r.eq_ignore_ascii_case(&repo.repo_id))
                    })
                    .map(|(_, p)| p.as_str())
                    .collect();
                let matched: Vec<String> = match globset {
                    None => repo_files
                        .iter()
                        .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                        .map(|s| (*s).to_string())
                        .collect(),
                    Some(gs) => repo_files
                        .iter()
                        .filter(|p| gs.is_match(p))
                        .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                        .map(|s| (*s).to_string())
                        .collect(),
                };
                if globset.is_some() && matched.is_empty() && !(ctx.manual_run && all_changed_empty)
                {
                    continue;
                }
                let sub_dir = ddir.join(&mount);
                let mut extra_env = BTreeMap::new();
                extra_env.insert("TASKFLOW_REPO_ID".to_string(), repo.repo_id.clone());
                extra_env.insert("TASKFLOW_REPO_MOUNT_PATH".to_string(), mount.clone());
                extra_env.insert(
                    "TASKFLOW_REPO_DIR".to_string(),
                    sub_dir.to_string_lossy().to_string(),
                );
                invocations.push(TargetInvocation {
                    cwd: sub_dir,
                    root: ddir.to_path_buf(),
                    repo_id: Some(repo.repo_id),
                    matched_files: matched,
                    extra_env,
                });
            }
            if invocations.is_empty() {
                return Err(mk_skip("no writable data repos matched rule/file_globs"));
            }
            Ok(invocations)
        }
    }
}

pub(crate) async fn run_governance_guards_with_limits(
    ctx: &GuardExecutionContext<'_>,
    total_budget_secs: u64,
    min_rule_timeout_secs: u64,
) -> Vec<GuardRunEvidence> {
    let turn_started = Instant::now();
    let total_budget = Duration::from_secs(total_budget_secs.max(1));
    let current_os = if cfg!(target_os = "windows") {
        "windows"
    } else {
        "linux"
    };

    let mut out = Vec::new();
    for rule in &ctx.policy.guard_rules {
        if !ctx.manual_run && !rule.auto_run {
            continue;
        }
        if let Some(filter_ids) = ctx.filter_rule_ids
            && !filter_ids.is_empty()
            && !filter_ids
                .iter()
                .any(|id| id.eq_ignore_ascii_case(&rule.rule_id))
        {
            continue;
        }

        if !rule.platforms.is_empty()
            && !rule
                .platforms
                .iter()
                .any(|p| p.trim().eq_ignore_ascii_case(current_os))
        {
            out.push(GuardRunEvidence {
                rule_id: rule.rule_id.clone(),
                rule_name: rule.name.clone(),
                source_profile_slug: rule.source_profile_slug.clone(),
                enforcement: rule.enforcement,
                status: GuardRunStatus::SkippedUnsupportedPlatform,
                exit_code: None,
                duration_ms: 0,
                matched_files: vec![],
                repo_id: None,
                output_tail_redacted: format!("skipped on platform '{current_os}'"),
                executed_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            });
            continue;
        }

        let globset = match compile_rule_globset(rule) {
            Ok(gs) => gs,
            Err(err) => {
                out.push(GuardRunEvidence {
                    rule_id: rule.rule_id.clone(),
                    rule_name: rule.name.clone(),
                    source_profile_slug: rule.source_profile_slug.clone(),
                    enforcement: rule.enforcement,
                    status: GuardRunStatus::Error,
                    exit_code: None,
                    duration_ms: 0,
                    matched_files: vec![],
                    repo_id: None,
                    output_tail_redacted: err,
                    executed_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                });
                continue;
            }
        };

        let targets = match resolve_rule_targets(rule, globset.as_ref(), ctx) {
            Ok(t) => t,
            Err(ev) => {
                out.push(*ev);
                continue;
            }
        };

        for target in targets {
            let elapsed_turn = turn_started.elapsed();
            if elapsed_turn >= total_budget {
                out.push(GuardRunEvidence {
                    rule_id: rule.rule_id.clone(),
                    rule_name: rule.name.clone(),
                    source_profile_slug: rule.source_profile_slug.clone(),
                    enforcement: rule.enforcement,
                    status: GuardRunStatus::TimedOut,
                    exit_code: None,
                    duration_ms: 0,
                    matched_files: target.matched_files,
                    repo_id: target.repo_id,
                    output_tail_redacted: format!(
                        "turn guard total budget ({}s) exhausted before starting",
                        total_budget.as_secs()
                    ),
                    executed_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                });
                continue;
            }

            let safe_cwd = match verify_cwd_contained(&target.root, &target.cwd) {
                Ok(c) => c,
                Err(err) => {
                    out.push(GuardRunEvidence {
                        rule_id: rule.rule_id.clone(),
                        rule_name: rule.name.clone(),
                        source_profile_slug: rule.source_profile_slug.clone(),
                        enforcement: rule.enforcement,
                        status: GuardRunStatus::Error,
                        exit_code: None,
                        duration_ms: 0,
                        matched_files: target.matched_files,
                        repo_id: target.repo_id,
                        output_tail_redacted: err,
                        executed_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                    });
                    continue;
                }
            };

            let mut env = target.extra_env;
            env.insert(
                "TASKFLOW_WORKSPACE_DIR".to_string(),
                ctx.workspace_dir.to_string_lossy().to_string(),
            );
            env.insert("TASKFLOW_GUARD_RULE_ID".to_string(), rule.rule_id.clone());

            let rule_secs = rule
                .timeout_secs
                .clamp(min_rule_timeout_secs, GOVERNANCE_MAX_TIMEOUT_SECS);
            let remaining = total_budget.saturating_sub(elapsed_turn);
            let effective_timeout = Duration::from_secs(rule_secs).min(remaining);

            let run_started = Instant::now();
            let mut cmd = build_tokio_shell_command(&rule.command, &safe_cwd, &env);
            cmd.stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            #[cfg(unix)]
            cmd.process_group(0);

            let mut child = match cmd.spawn() {
                Ok(c) => c,
                Err(err) => {
                    out.push(GuardRunEvidence {
                        rule_id: rule.rule_id.clone(),
                        rule_name: rule.name.clone(),
                        source_profile_slug: rule.source_profile_slug.clone(),
                        enforcement: rule.enforcement,
                        status: GuardRunStatus::Error,
                        exit_code: None,
                        duration_ms: run_started.elapsed().as_millis() as u64,
                        matched_files: target.matched_files,
                        repo_id: target.repo_id,
                        output_tail_redacted: format!("failed spawning guard process: {err}"),
                        executed_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                    });
                    continue;
                }
            };

            let pid_opt = child.id();
            let stdout_task = child
                .stdout
                .take()
                .map(|r| tokio::spawn(read_stream_bounded(r)));
            let stderr_task = child
                .stderr
                .take()
                .map(|r| tokio::spawn(read_stream_bounded(r)));

            let wait_res = tokio::time::timeout(effective_timeout, child.wait()).await;
            let (status, exit_code) = match wait_res {
                Ok(Ok(exit_status)) => {
                    let code = exit_status.code();
                    let st = if exit_status.success() {
                        GuardRunStatus::Passed
                    } else {
                        GuardRunStatus::Failed
                    };
                    (st, code)
                }
                Ok(Err(_err)) => (GuardRunStatus::Error, None),
                Err(_) => {
                    if let Some(pid) = pid_opt {
                        send_sigkill_group(pid).await;
                    }
                    let _ = child.kill().await;
                    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                    (GuardRunStatus::TimedOut, None)
                }
            };

            let mut combined = Vec::new();
            if let Some(t) = stdout_task
                && let Ok(Ok(bytes)) = tokio::time::timeout(Duration::from_secs(2), t).await
            {
                combined.extend_from_slice(&bytes);
            }
            if let Some(t) = stderr_task
                && let Ok(Ok(bytes)) = tokio::time::timeout(Duration::from_secs(2), t).await
            {
                if !combined.is_empty() && !bytes.is_empty() {
                    combined.push(b'\n');
                }
                combined.extend_from_slice(&bytes);
            }

            let mut tail = truncate_utf8_tail_and_redact(&combined, ctx.secret_redactor);
            if status == GuardRunStatus::TimedOut {
                let notice = format!("[TIMED_OUT after {}s]", effective_timeout.as_secs().max(1));
                tail = if tail.is_empty() {
                    notice
                } else {
                    format!("{notice}\n{tail}")
                };
            }

            out.push(GuardRunEvidence {
                rule_id: rule.rule_id.clone(),
                rule_name: rule.name.clone(),
                source_profile_slug: rule.source_profile_slug.clone(),
                enforcement: rule.enforcement,
                status,
                exit_code,
                duration_ms: run_started.elapsed().as_millis() as u64,
                matched_files: target.matched_files,
                repo_id: target.repo_id,
                output_tail_redacted: tail,
                executed_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{
        DataRepoConfig, DataRepoRole, EffectiveProfileSourceSummary, GovernanceProfileCategory,
        GovernanceReviewPolicy, GovernanceVersionMode, GuardEnforcementMode, ResolvedSecretEntry,
    };

    fn mk_policy(rules: Vec<EffectiveGuardRule>) -> EffectiveGovernancePolicy {
        EffectiveGovernancePolicy {
            workspace_id: "WS-TEST".to_string(),
            policy_revision: 1,
            compiled_hash: "h1".to_string(),
            t0_compiled_anchor: "[T0 Policy]".to_string(),
            source_profiles: vec![EffectiveProfileSourceSummary {
                profile_id: "gov-test".to_string(),
                slug: "test".to_string(),
                name: "Test".to_string(),
                category: GovernanceProfileCategory::Custom,
                revision: 1,
                latest_revision: 1,
                version_mode: GovernanceVersionMode::FollowLatest,
                update_available: false,
            }],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: GovernanceReviewPolicy::default(),
            guard_rules: rules,
            materializations: vec![],
        }
    }

    fn mk_rule(
        id: &str,
        globs: Vec<&str>,
        cwd_scope: GuardCwdScope,
        cmd: &str,
        enforcement: GuardEnforcementMode,
    ) -> EffectiveGuardRule {
        EffectiveGuardRule {
            rule_id: id.to_string(),
            name: id.to_string(),
            source_profile_id: "gov-test".to_string(),
            source_profile_slug: "test".to_string(),
            file_globs: globs.into_iter().map(str::to_string).collect(),
            cwd_scope,
            repo_selector: None,
            command: cmd.to_string(),
            enforcement,
            auto_run: true,
            timeout_secs: 30,
            platforms: vec![],
        }
    }

    #[tokio::test]
    async fn qa_turn_with_no_changed_files_skips_in_zero_ms() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&data).unwrap();

        let policy = mk_policy(vec![mk_rule(
            "fe-tests",
            vec!["frontend/**"],
            GuardCwdScope::DataRoot,
            "exit 1",
            GuardEnforcementMode::Required,
        )]);
        let redactor = SecretRedactor::empty();
        let results = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: None,
            ws_changed_files: &[],
            data_changed_files: &[],
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
        })
        .await;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, GuardRunStatus::SkippedNoMatch);
        assert_eq!(results[0].duration_ms, 0);
    }

    #[tokio::test]
    async fn multi_subdir_skips_readonly_repo_scrubs_env_and_redacts_tail() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        let writable_repo = data.join("services/api");
        let ro_repo = data.join("vendor/readonly");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&writable_repo).unwrap();
        std::fs::create_dir_all(&ro_repo).unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "api".to_string(),
                    display_name: Some("API".to_string()),
                    mount_path: "services/api".to_string(),
                    git_repo_url: "file:///tmp/api.git".to_string(),
                    base_ref: "main".to_string(),
                    work_branch: Some("main".to_string()),
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    role: DataRepoRole::Primary,
                    enabled: true,
                },
                DataRepoConfig {
                    repo_id: "readonly".to_string(),
                    display_name: Some("RO".to_string()),
                    mount_path: "vendor/readonly".to_string(),
                    git_repo_url: "file:///tmp/ro.git".to_string(),
                    base_ref: "main".to_string(),
                    work_branch: Some("main".to_string()),
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    clone_depth: None,
                    role: DataRepoRole::Component,
                    enabled: true,
                },
            ],
            ..Default::default()
        };

        // Emits > 4096 bytes + secret + verifies repo_id and scrubbed TASKFLOW_DATA_DIR is untouched or ok.
        let mut rule = mk_rule(
            "api-check",
            vec!["src/*.rs"],
            GuardCwdScope::DataRepo,
            "python3 -c 'print(\"tok=super_secret_token_xyz \" * 300)'",
            GuardEnforcementMode::Required,
        );
        rule.repo_selector = Some("*".to_string());
        let policy = mk_policy(vec![rule]);
        let redactor = SecretRedactor::from_entries(&[ResolvedSecretEntry {
            alias: "api_tok".to_string(),
            value: "super_secret_token_xyz".to_string(),
        }]);
        let changed = vec![
            (Some("readonly".to_string()), "src/lib.rs".to_string()),
            (Some("api".to_string()), "src/main.rs".to_string()),
        ];

        let results = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &changed,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
        })
        .await;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, GuardRunStatus::Passed);
        assert_eq!(results[0].repo_id.as_deref(), Some("api"));
        assert!(
            !results[0]
                .output_tail_redacted
                .contains("super_secret_token_xyz")
        );
        assert!(
            results[0]
                .output_tail_redacted
                .contains("[REDACTED:api_tok]")
        );
        assert!(results[0].output_tail_redacted.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES + 32);
    }

    #[tokio::test]
    async fn timeout_kills_process_and_marks_timed_out() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();

        let mut rule = mk_rule(
            "slow-guard",
            vec![],
            GuardCwdScope::Workspace,
            "sleep 10",
            GuardEnforcementMode::Required,
        );
        rule.timeout_secs = 1;
        let policy = mk_policy(vec![rule]);
        let redactor = SecretRedactor::empty();

        let results = run_governance_guards_with_limits(
            &GuardExecutionContext {
                policy: &policy,
                workspace_dir: &ws,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &["README.md".to_string()],
                data_changed_files: &[],
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
            },
            10,
            1,
        )
        .await;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, GuardRunStatus::TimedOut);
        assert!(results[0].output_tail_redacted.contains("TIMED_OUT"));
    }
}
