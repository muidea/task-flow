use crate::pty_driver::{build_tokio_shell_command, send_sigkill_group};
use crate::runtime_resources::SecretRedactor;
use chrono::Utc;
use globset::{Glob, GlobSet, GlobSetBuilder};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use taskflow_proto::{
    DataRepoSyncPolicy, DataStoreLayoutMode, EffectiveGovernancePolicy, EffectiveGuardRule,
    GOVERNANCE_MAX_TIMEOUT_SECS, GOVERNANCE_MIN_TIMEOUT_SECS, GuardCwdScope, GuardEnforcementMode,
    GuardRuleProgressItem, GuardRunEvidence, GuardRunStatus, GuardSkipReason,
    ProcessDataStoreConfig,
};
use tokio::io::AsyncReadExt;

pub use taskflow_proto::{
    GUARD_EXTRA_BUDGET_PER_REPO_SECS, GUARD_MANUAL_RUN_RPC_TIMEOUT_SECS,
    GUARD_TOTAL_TURN_BUDGET_MAX_SECS, GUARD_TOTAL_TURN_BUDGET_SECS,
};
pub const GUARD_OUTPUT_TAIL_MAX_BYTES: usize = 4096;
pub const GUARD_MATCHED_FILES_PREVIEW_LIMIT: usize = 10;
const GUARD_STREAM_CAPTURE_CAP_BYTES: usize = 64 * 1024;
const GUARD_SENSITIVE_ENV_KEYS: [&str; 6] = [
    "TASKFLOW_CLUSTER_TOKEN",
    "TASKFLOW_MASTER_KEY",
    "TASKFLOW_GITHUB_TOKEN",
    "TASKFLOW_GIT_TOKEN",
    "TASKFLOW_ORCHESTRATOR_TOKEN",
    "TASKFLOW_ADMIN_TOKEN",
];

fn guard_executed_at_now() -> String {
    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

struct ScopedGuardTempDir(PathBuf);

impl ScopedGuardTempDir {
    fn create() -> Option<Self> {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let base = std::env::temp_dir();
        let pid = std::process::id();
        for _ in 0..16 {
            let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let path = base.join(format!("tf-guard-{pid}-{seq}-{ts}"));
            match std::fs::create_dir(&path) {
                Ok(()) => return Some(Self(path)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(_) => return None,
            }
        }
        None
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScopedGuardTempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn build_guard_shell_command(
    command: &str,
    cwd: &Path,
    env: &BTreeMap<String, String>,
) -> tokio::process::Command {
    let mut cmd = build_tokio_shell_command(command, cwd, env);
    for sensitive_key in GUARD_SENSITIVE_ENV_KEYS {
        cmd.env_remove(sensitive_key);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    cmd
}

pub struct GuardExecutionContext<'a> {
    pub policy: &'a EffectiveGovernancePolicy,
    pub workspace_dir: &'a Path,
    pub data_dir: Option<&'a Path>,
    pub process_data_store: Option<&'a ProcessDataStoreConfig>,
    pub ws_changed_files: &'a [String],
    pub data_changed_files: &'a [(Option<String>, String)],
    pub changed_files_error: Option<&'a str>,
    pub secret_redactor: &'a SecretRedactor,
    pub filter_rule_ids: Option<&'a [String]>,
    pub manual_run: bool,
    pub cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
    pub host_env: Option<&'a crate::host_env::HostEnvCache>,
    pub progress_tx: Option<tokio::sync::mpsc::UnboundedSender<Vec<GuardRuleProgressItem>>>,
    pub repo_pre_heads: Option<&'a BTreeMap<PathBuf, String>>,
}

pub async fn run_governance_guards(ctx: GuardExecutionContext<'_>) -> Vec<GuardRunEvidence> {
    run_governance_guards_inner(
        &ctx,
        GUARD_TOTAL_TURN_BUDGET_SECS,
        GOVERNANCE_MIN_TIMEOUT_SECS,
        true,
        effective_guard_max_heavy_concurrency(),
    )
    .await
}

/// Runs governance guards and returns `(runs, batch_elapsed_ms)`, where `batch_elapsed_ms`
/// is the monotonic end-to-end elapsed duration (`Instant::now().elapsed()`) of the whole
/// guard batch—distinct from the cumulative sum of individual parallel rule `duration_ms`
/// and not a UTC/system wall-clock timestamp.
pub async fn run_governance_guards_with_wall_ms(
    ctx: GuardExecutionContext<'_>,
    tmp_dir: Option<&Path>,
    runtime_fs_lock: Option<&tokio::sync::Mutex<()>>,
) -> (Vec<GuardRunEvidence>, u64) {
    if let Some(td) = tmp_dir {
        let _fs_guard = match runtime_fs_lock {
            Some(l) => Some(l.lock().await),
            None => None,
        };
        hydrate_guard_result_cache_from_tmp(td, ctx.workspace_dir);
    }
    let started = Instant::now();
    let runs = run_governance_guards_inner(
        &ctx,
        GUARD_TOTAL_TURN_BUDGET_SECS,
        GOVERNANCE_MIN_TIMEOUT_SECS,
        true,
        effective_guard_max_heavy_concurrency(),
    )
    .await;
    let wall_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
    if let Some(td) = tmp_dir {
        let _fs_guard = match runtime_fs_lock {
            Some(l) => Some(l.lock().await),
            None => None,
        };
        persist_guard_result_cache_to_tmp(td, ctx.workspace_dir);
    }
    (runs, wall_ms)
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
    let canon_root = crate::runtime_resources::strip_win_verbatim(
        &std::fs::canonicalize(root)
            .map_err(|e| format!("root {} invalid: {e}", root.display()))?,
    );
    let canon_cand = crate::runtime_resources::strip_win_verbatim(
        &std::fs::canonicalize(candidate)
            .map_err(|e| format!("cwd {} invalid: {e}", candidate.display()))?,
    );
    if !canon_cand.starts_with(&canon_root) {
        return Err(format!(
            "guard cwd '{}' escapes root '{}'",
            canon_cand.display(),
            canon_root.display()
        ));
    }
    Ok(canon_cand)
}

fn strip_ansi_escape_sequences(input: &str) -> std::borrow::Cow<'_, str> {
    let bytes = input.as_bytes();
    if !bytes.contains(&0x1b) {
        return std::borrow::Cow::Borrowed(input);
    }
    let mut out = String::with_capacity(input.len());
    let mut copy_start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != 0x1b {
            i += 1;
            continue;
        }
        out.push_str(&input[copy_start..i]);
        if i + 1 >= bytes.len() {
            i += 1;
            copy_start = i;
            break;
        }
        match bytes[i + 1] {
            b'[' => {
                // CSI: parameter bytes (0x30..=0x3f), intermediate bytes (0x20..=0x2f), final byte (0x40..=0x7e).
                let mut j = i + 2;
                while j < bytes.len() && (0x30..=0x3f).contains(&bytes[j]) {
                    j += 1;
                }
                while j < bytes.len() && (0x20..=0x2f).contains(&bytes[j]) {
                    j += 1;
                }
                if j < bytes.len() && (0x40..=0x7e).contains(&bytes[j]) {
                    j += 1;
                }
                i = j;
            }
            b']' => {
                // OSC: terminated by BEL (0x07) or ST (ESC \). Stop before '\n' if unterminated.
                let mut j = i + 2;
                while j < bytes.len() {
                    if bytes[j] == 0x07 {
                        j += 1;
                        break;
                    }
                    if bytes[j] == 0x1b && j + 1 < bytes.len() && bytes[j + 1] == b'\\' {
                        j += 2;
                        break;
                    }
                    if bytes[j] == b'\n' {
                        break;
                    }
                    j += 1;
                }
                i = j;
            }
            b'(' | b')' | b'*' | b'+' => {
                if i + 2 < bytes.len() && (0x20..=0x7e).contains(&bytes[i + 2]) {
                    i += 3;
                } else {
                    i += 2;
                }
            }
            0x40..=0x7e => {
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
        copy_start = i;
    }
    if copy_start < bytes.len() {
        out.push_str(&input[copy_start..]);
    }
    std::borrow::Cow::Owned(out)
}

fn truncate_utf8_tail_and_redact_with_prefix(
    raw: &[u8],
    redactor: &SecretRedactor,
    notice_prefix: Option<&str>,
) -> String {
    let text = String::from_utf8_lossy(raw);
    let clean_text = strip_ansi_escape_sequences(text.as_ref());
    let redacted = redactor.redact_str(clean_text.as_ref());
    let redacted_notice = notice_prefix
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            let clean = strip_ansi_escape_sequences(s);
            redactor.redact_str(clean.as_ref())
        });
    let prefix_with_nl = match redacted_notice {
        Some(n) if !redacted.is_empty() => format!("{n}\n"),
        Some(n) => n,
        None => String::new(),
    };
    if prefix_with_nl.len() + redacted.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES {
        return format!("{prefix_with_nl}{redacted}");
    }
    let marker = "…[truncated]\n";
    let full_prefix = format!("{prefix_with_nl}{marker}");
    if full_prefix.len() >= GUARD_OUTPUT_TAIL_MAX_BYTES {
        let mut end = GUARD_OUTPUT_TAIL_MAX_BYTES;
        while end > 0 && !full_prefix.is_char_boundary(end) {
            end -= 1;
        }
        return full_prefix[..end].to_string();
    }
    let remain = GUARD_OUTPUT_TAIL_MAX_BYTES - full_prefix.len();
    let mut start = redacted.len().saturating_sub(remain);
    while start < redacted.len() && !redacted.is_char_boundary(start) {
        start += 1;
    }
    format!("{full_prefix}{}", &redacted[start..])
}

/// Truncates `text` to a UTF-8 char-boundary-aligned tail within `max_bytes`.
fn truncate_str_tail_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let marker = "…[truncated]\n";
    if max_bytes <= marker.len() {
        let mut end = max_bytes;
        while end > 0 && !marker.is_char_boundary(end) {
            end -= 1;
        }
        return marker[..end].to_string();
    }
    let remain = max_bytes - marker.len();
    let mut start = text.len().saturating_sub(remain);
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    format!("{marker}{}", &text[start..])
}

/// Returns true when a redacted guard output line likely names a real test/build failure.
///
/// Guards against benign summary lines such as `0 failed` or `failed=0`.
fn is_guard_failure_signal_line(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if trimmed.starts_with("--- FAIL:")
        || trimmed.starts_with("FAIL\t")
        || trimmed.starts_with("FAIL ")
        || trimmed == "FAIL"
        || trimmed.starts_with("panic:")
        || lower.starts_with("fatal error:")
        || trimmed.starts_with("error[E")
        || trimmed.starts_with("AssertionError")
        || trimmed.starts_with("SyntaxError:")
        || trimmed.starts_with("TypeError:")
        || trimmed.starts_with("Traceback (most recent")
        || trimmed.starts_with("make: ***")
        || trimmed.starts_with("✖")
        || trimmed.starts_with("× ")
        || trimmed.contains("cannot use ")
        || trimmed.contains("undefined:")
    {
        return true;
    }
    if trimmed.contains("FAILED") {
        if lower.contains("0 failed") || lower.contains("failed=0") {
            return false;
        }
        return true;
    }
    false
}

fn tail_window_start_offset(text: &str, max_bytes: usize) -> usize {
    if text.len() <= max_bytes {
        return 0;
    }
    let marker_len = "…[truncated]\n".len();
    if max_bytes <= marker_len {
        return text.len();
    }
    let remain = max_bytes - marker_len;
    let mut start = text.len().saturating_sub(remain);
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    start
}

/// Truncates `text` to `max_bytes`, preserving high-signal failure lines that occurred before the
/// pure tail window when `prioritize_failures` is enabled (so noisy trailing `ok` lines from
/// `go test ./...` or test runners never bury the failing test name).
fn truncate_str_with_failure_priority(
    text: &str,
    max_bytes: usize,
    prioritize_failures: bool,
) -> String {
    if !prioritize_failures || text.len() <= max_bytes {
        return truncate_str_tail_utf8(text, max_bytes);
    }
    let full_tail_start = tail_window_start_offset(text, max_bytes);
    let lines: Vec<(usize, &str)> = {
        let mut out = Vec::new();
        let mut offset = 0usize;
        for part in text.split('\n') {
            out.push((offset, part));
            offset = offset.saturating_add(part.len() + 1);
        }
        out
    };
    let has_early_failure = lines
        .iter()
        .take_while(|(off, _)| *off < full_tail_start)
        .any(|(_, line)| is_guard_failure_signal_line(line));
    if !has_early_failure {
        return truncate_str_tail_utf8(text, max_bytes);
    }

    let hl_hdr = "[failure-highlights]\n";
    let tail_hdr = "\n[tail]\n";
    let overhead = hl_hdr.len() + tail_hdr.len();
    if max_bytes <= overhead + 64 {
        return truncate_str_tail_utf8(text, max_bytes);
    }
    let avail = max_bytes - overhead;
    let hl_budget = (avail * 3) / 5;
    let min_tail_budget = avail - hl_budget;
    let min_tail_start = tail_window_start_offset(text, min_tail_budget);

    let mut keep_indices = Vec::new();
    let mut seen_idx = std::collections::HashSet::new();
    for (idx, (off, line)) in lines.iter().enumerate() {
        if *off >= min_tail_start {
            break;
        }
        if is_guard_failure_signal_line(line) {
            for (ctx_idx, (ctx_off, _)) in lines.iter().enumerate().skip(idx).take(3) {
                if *ctx_off >= min_tail_start {
                    break;
                }
                if seen_idx.insert(ctx_idx) {
                    keep_indices.push(ctx_idx);
                }
            }
        }
    }
    if keep_indices.is_empty() {
        return truncate_str_tail_utf8(text, max_bytes);
    }

    let pack_highlights = |cutoff_off: usize| -> String {
        let mut highlights = String::new();
        let mut omitted = false;
        for &idx in &keep_indices {
            if lines[idx].0 >= cutoff_off {
                continue;
            }
            let raw_line = lines[idx].1;
            let sep = if highlights.is_empty() { "" } else { "\n" };
            let needed = sep.len() + raw_line.len();
            if highlights.len() + needed <= hl_budget {
                highlights.push_str(sep);
                highlights.push_str(raw_line);
            } else if highlights.is_empty() {
                let mut end = hl_budget;
                while end > 0 && !raw_line.is_char_boundary(end) {
                    end -= 1;
                }
                highlights.push_str(&raw_line[..end]);
                omitted = true;
                break;
            } else {
                omitted = true;
                break;
            }
        }
        if omitted {
            let ellipsis = "\n…";
            if highlights.len() + ellipsis.len() <= hl_budget {
                highlights.push_str(ellipsis);
            }
        }
        highlights
    };

    let mut highlights = pack_highlights(min_tail_start);
    let mut tail_budget_eff =
        min_tail_budget.saturating_add(hl_budget.saturating_sub(highlights.len()));
    let mut actual_tail_start = tail_window_start_offset(text, tail_budget_eff);
    for _ in 0..4 {
        let filtered = pack_highlights(actual_tail_start);
        if filtered == highlights {
            break;
        }
        highlights = filtered;
        tail_budget_eff =
            min_tail_budget.saturating_add(hl_budget.saturating_sub(highlights.len()));
        actual_tail_start = tail_window_start_offset(text, tail_budget_eff);
    }
    if highlights.is_empty() {
        return truncate_str_tail_utf8(text, max_bytes);
    }

    let tail = truncate_str_tail_utf8(text, tail_budget_eff);
    let combined = format!("{hl_hdr}{highlights}{tail_hdr}{tail}");
    if combined.len() <= max_bytes {
        combined
    } else {
        truncate_str_tail_utf8(text, max_bytes)
    }
}

/// Formats and redacts guard `stdout` and `stderr` tails within `GUARD_OUTPUT_TAIL_MAX_BYTES`.
///
/// Keeps bounded tails of both streams when combined output exceeds the cap so noisy `stderr`
/// (e.g. compiler warnings or `git init` hints) cannot wipe out test failure summaries on `stdout`.
fn format_guard_streams_tail_redacted(
    stdout_raw: &[u8],
    stderr_raw: &[u8],
    redactor: &SecretRedactor,
    notice_prefix: Option<&str>,
    prioritize_failures: bool,
) -> String {
    let stdout_lossy = String::from_utf8_lossy(stdout_raw);
    let stderr_lossy = String::from_utf8_lossy(stderr_raw);
    let stdout_clean = strip_ansi_escape_sequences(stdout_lossy.as_ref());
    let stderr_clean = strip_ansi_escape_sequences(stderr_lossy.as_ref());
    let stdout_str = redactor.redact_str(stdout_clean.as_ref());
    let stderr_str = redactor.redact_str(stderr_clean.as_ref());

    if stderr_str.is_empty() {
        if !prioritize_failures {
            return truncate_utf8_tail_and_redact_with_prefix(stdout_raw, redactor, notice_prefix);
        }
        let redacted_notice = notice_prefix
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                let clean = strip_ansi_escape_sequences(s);
                redactor.redact_str(clean.as_ref())
            });
        let prefix_with_nl = match redacted_notice {
            Some(n) if !stdout_str.is_empty() => format!("{n}\n"),
            Some(n) => n,
            None => String::new(),
        };
        if prefix_with_nl.len() >= GUARD_OUTPUT_TAIL_MAX_BYTES {
            let mut end = GUARD_OUTPUT_TAIL_MAX_BYTES;
            while end > 0 && !prefix_with_nl.is_char_boundary(end) {
                end -= 1;
            }
            return prefix_with_nl[..end].to_string();
        }
        let body = truncate_str_with_failure_priority(
            &stdout_str,
            GUARD_OUTPUT_TAIL_MAX_BYTES - prefix_with_nl.len(),
            true,
        );
        return format!("{prefix_with_nl}{body}");
    }
    if stdout_str.is_empty() {
        if !prioritize_failures {
            return truncate_utf8_tail_and_redact_with_prefix(stderr_raw, redactor, notice_prefix);
        }
        let redacted_notice = notice_prefix
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                let clean = strip_ansi_escape_sequences(s);
                redactor.redact_str(clean.as_ref())
            });
        let prefix_with_nl = match redacted_notice {
            Some(n) if !stderr_str.is_empty() => format!("{n}\n"),
            Some(n) => n,
            None => String::new(),
        };
        if prefix_with_nl.len() >= GUARD_OUTPUT_TAIL_MAX_BYTES {
            let mut end = GUARD_OUTPUT_TAIL_MAX_BYTES;
            while end > 0 && !prefix_with_nl.is_char_boundary(end) {
                end -= 1;
            }
            return prefix_with_nl[..end].to_string();
        }
        let body = truncate_str_with_failure_priority(
            &stderr_str,
            GUARD_OUTPUT_TAIL_MAX_BYTES - prefix_with_nl.len(),
            true,
        );
        return format!("{prefix_with_nl}{body}");
    }

    let redacted_notice = notice_prefix
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            let clean = strip_ansi_escape_sequences(s);
            redactor.redact_str(clean.as_ref())
        });
    let prefix_with_nl = match redacted_notice {
        Some(n) => format!("{n}\n"),
        None => String::new(),
    };
    if prefix_with_nl.len() + stdout_str.len() + 1 + stderr_str.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES
    {
        return format!("{prefix_with_nl}{stdout_str}\n{stderr_str}");
    }
    if prefix_with_nl.len() >= GUARD_OUTPUT_TAIL_MAX_BYTES {
        let mut end = GUARD_OUTPUT_TAIL_MAX_BYTES;
        while end > 0 && !prefix_with_nl.is_char_boundary(end) {
            end -= 1;
        }
        return prefix_with_nl[..end].to_string();
    }

    let remaining = GUARD_OUTPUT_TAIL_MAX_BYTES - prefix_with_nl.len();
    let stdout_hdr = "[stdout]\n";
    let stderr_hdr = "\n[stderr]\n";
    let headers_len = stdout_hdr.len() + stderr_hdr.len();
    if remaining <= headers_len + 32 {
        let mut combined = Vec::with_capacity(stdout_raw.len() + 1 + stderr_raw.len());
        combined.extend_from_slice(stdout_raw);
        combined.push(b'\n');
        combined.extend_from_slice(stderr_raw);
        return truncate_utf8_tail_and_redact_with_prefix(&combined, redactor, notice_prefix);
    }

    let avail = remaining - headers_len;
    // Prioritize `stdout` (2/3 of available bytes) where test runners emit failure names & panics.
    let mut stdout_budget = (avail * 2) / 3;
    let mut stderr_budget = avail - stdout_budget;
    if stdout_str.len() < stdout_budget {
        let extra = stdout_budget - stdout_str.len();
        stdout_budget = stdout_str.len();
        stderr_budget = stderr_budget.saturating_add(extra);
    } else if stderr_str.len() < stderr_budget {
        let extra = stderr_budget - stderr_str.len();
        stderr_budget = stderr_str.len();
        stdout_budget = stdout_budget.saturating_add(extra);
    }

    let stdout_tail =
        truncate_str_with_failure_priority(&stdout_str, stdout_budget, prioritize_failures);
    let stderr_tail =
        truncate_str_with_failure_priority(&stderr_str, stderr_budget, prioritize_failures);
    format!("{prefix_with_nl}{stdout_hdr}{stdout_tail}{stderr_hdr}{stderr_tail}")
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
    all_repo_changed_files: Vec<String>,
    extra_env: BTreeMap<String, String>,
}

#[derive(Debug)]
enum CargoLibScopeDecision {
    FullWorkspace,
    Scoped { command: String, scope_note: String },
    Skip(String),
}

struct DevDepSpec {
    package_name: String,
    alias_ident: Option<String>,
}

struct WorkspaceMemberInfo {
    rel_dir: String,
    name: String,
    lib_name: String,
    has_lib: bool,
    lib_path_outside_src: bool,
    normal_deps: Vec<String>,
    dev_deps: Vec<DevDepSpec>,
}

fn strip_toml_comment(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_double => escaped = true,
            '"' if !in_single => in_double = !in_double,
            '\'' if !in_double => in_single = !in_single,
            '#' if !in_single && !in_double => return &line[..idx],
            _ => {}
        }
    }
    line
}

fn parse_toml_quoted_strings(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '"' || ch == '\'' {
            let quote = ch;
            let mut val = String::new();
            let mut escaped = false;
            for c in chars.by_ref() {
                if escaped {
                    val.push(c);
                    escaped = false;
                    continue;
                }
                if quote == '"' && c == '\\' {
                    escaped = true;
                    continue;
                }
                if c == quote {
                    break;
                }
                val.push(c);
            }
            if !val.is_empty() {
                out.push(val);
            }
        }
    }
    out
}

fn parse_toml_first_string_value(val: &str) -> Option<String> {
    let trimmed = val.trim();
    if trimmed.starts_with('"') || trimmed.starts_with('\'') {
        return parse_toml_quoted_strings(trimmed).into_iter().next();
    }
    None
}

fn has_unbalanced_braces_outside_quotes(line: &str) -> bool {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut depth: i32 = 0;
    for ch in line.chars() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_double => escaped = true,
            '"' if !in_single => in_double = !in_double,
            '\'' if !in_double => in_single = !in_single,
            '{' if !in_single && !in_double => depth += 1,
            '}' if !in_single && !in_double => {
                depth -= 1;
                if depth < 0 {
                    return true;
                }
            }
            _ => {}
        }
    }
    depth != 0
}

fn inline_table_has_package_rename(val: &str) -> bool {
    let bytes = val.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut i = 0usize;
    let is_ident_char = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'-';
    while i < bytes.len() {
        let b = bytes[i];
        if escaped {
            escaped = false;
            i += 1;
            continue;
        }
        if in_double && b == b'\\' {
            escaped = true;
            i += 1;
            continue;
        }
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double && val[i..].starts_with("package") {
            let prev_ok = i == 0 || !is_ident_char(bytes[i - 1]);
            let after_idx = i + "package".len();
            let next_ok = after_idx == bytes.len() || !is_ident_char(bytes[after_idx]);
            if prev_ok && next_ok {
                let mut j = after_idx;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j < bytes.len() && bytes[j] == b'=' {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

fn parse_workspace_members_from_cargo_toml(content: &str) -> Option<Vec<String>> {
    let mut in_workspace = false;
    let mut in_ws_deps = false;
    let mut ws_deps_subtable = false;
    let mut collecting_members = false;
    let mut members_buf = String::new();
    let mut parsed_members: Option<Vec<String>> = None;

    for raw_line in content.lines() {
        let line = strip_toml_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if collecting_members {
            members_buf.push(' ');
            members_buf.push_str(line);
            if line.contains(']') {
                let members = parse_toml_quoted_strings(&members_buf);
                if members.is_empty()
                    || members
                        .iter()
                        .any(|m| m.contains('*') || m.contains('?') || m.contains('['))
                {
                    return None;
                }
                parsed_members = Some(members);
                collecting_members = false;
                members_buf.clear();
            }
            continue;
        }
        if let Some(sec) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            let sec_name = sec.trim();
            // Non-virtual root package: fail closed to full workspace tests.
            if sec_name == "package" {
                return None;
            }
            in_workspace = sec_name == "workspace";
            in_ws_deps = sec_name == "workspace.dependencies"
                || sec_name.starts_with("workspace.dependencies.");
            ws_deps_subtable = sec_name.starts_with("workspace.dependencies.");
            continue;
        }
        if in_ws_deps {
            if has_unbalanced_braces_outside_quotes(line) {
                return None;
            }
            if let Some((key, val)) = line.split_once('=') {
                let k = key.trim();
                if ws_deps_subtable && k == "package" {
                    return None;
                }
                if !ws_deps_subtable
                    && (k.ends_with(".package") || inline_table_has_package_rename(val))
                {
                    return None;
                }
            }
            continue;
        }
        if !in_workspace {
            continue;
        }
        if let Some((key, val)) = line.split_once('=')
            && key.trim() == "members"
        {
            if parsed_members.is_some() {
                return None;
            }
            let v = val.trim();
            if v.contains('[') && v.contains(']') {
                let members = parse_toml_quoted_strings(v);
                if members.is_empty()
                    || members
                        .iter()
                        .any(|m| m.contains('*') || m.contains('?') || m.contains('['))
                {
                    return None;
                }
                parsed_members = Some(members);
            } else if v.contains('[') {
                collecting_members = true;
                members_buf.push_str(v);
            } else {
                return None;
            }
        }
    }
    if collecting_members {
        return None;
    }
    parsed_members
}

fn is_dependency_section(sec: &str) -> Option<Option<String>> {
    let base = sec.trim();
    let is_dep_kind = |k: &str| {
        matches!(
            k,
            "dependencies" | "dev-dependencies" | "build-dependencies"
        )
    };
    if is_dep_kind(base) {
        return Some(None);
    }
    for prefix in ["dependencies.", "dev-dependencies.", "build-dependencies."] {
        if let Some(rest) = base.strip_prefix(prefix) {
            let clean = rest.trim().trim_matches('"').trim_matches('\'');
            return Some(Some(clean.to_string()));
        }
    }
    if base.starts_with("target.") {
        for marker in [".dependencies", ".dev-dependencies", ".build-dependencies"] {
            if base.ends_with(marker) {
                return Some(None);
            }
            let with_dot = format!("{marker}.");
            if let Some(pos) = base.rfind(&with_dot) {
                let rest = &base[pos + with_dot.len()..];
                let clean = rest.trim().trim_matches('"').trim_matches('\'');
                return Some(Some(clean.to_string()));
            }
        }
    }
    None
}

fn is_dev_dependency_section(sec: &str) -> bool {
    let base = sec.trim();
    base == "dev-dependencies"
        || base.starts_with("dev-dependencies.")
        || base.ends_with(".dev-dependencies")
        || base.contains(".dev-dependencies.")
}

fn contains_ident_token(haystack: &str, ident: &str) -> bool {
    if ident.is_empty() {
        return false;
    }
    let mut pos = 0usize;
    while pos < haystack.len() {
        let Some(rel) = haystack[pos..].find(ident) else {
            return false;
        };
        let idx = pos + rel;
        let end = idx + ident.len();
        let left_ok = haystack[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
        let right_ok = haystack[end..]
            .chars()
            .next()
            .is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
        if left_ok && right_ok {
            return true;
        }
        let step = haystack[idx..].chars().next().map_or(1, char::len_utf8);
        pos = idx + step;
    }
    false
}

fn has_external_rs_source_directive(content: &str) -> bool {
    let bytes = content.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'#' {
            let mut j = i + 1;
            if j < bytes.len() && bytes[j] == b'!' {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'[' {
                j += 1;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if content[j..].starts_with("path") {
                    let mut k = j + "path".len();
                    while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                    if k < bytes.len() && bytes[k] == b'=' {
                        return true;
                    }
                }
            }
        }
        if content[i..].starts_with("include") {
            let left_ok = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            if left_ok {
                let mut k = i + "include".len();
                while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                    k += 1;
                }
                if k < bytes.len() && bytes[k] == b'!' {
                    return true;
                }
            }
        }
        let step = content[i..].chars().next().map_or(1, char::len_utf8);
        i += step;
    }
    false
}

fn dev_dep_referenced_in_lib_src(
    member_dir: &Path,
    lib_path_outside_src: bool,
    dep_idents: &[&str],
) -> bool {
    const MAX_DEV_DEP_SCAN_FILES: usize = 256;
    const MAX_DEV_DEP_SCAN_BYTES: u64 = 8 * 1024 * 1024;
    if lib_path_outside_src
        || dep_idents.is_empty()
        || dep_idents.iter().any(|id| id.is_empty() || !id.is_ascii())
    {
        return true;
    }
    let src_dir = member_dir.join("src");
    let Ok(src_meta) = std::fs::symlink_metadata(&src_dir) else {
        return true;
    };
    if src_meta.file_type().is_symlink() || !src_meta.file_type().is_dir() {
        return true;
    }
    let mut stack = vec![src_dir];
    let mut scanned_files = 0usize;
    let mut scanned_bytes = 0u64;
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return true;
        };
        for ent in entries {
            let Ok(ent) = ent else {
                return true;
            };
            let path = ent.path();
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                return true;
            };
            if meta.file_type().is_symlink() {
                return true;
            }
            if meta.file_type().is_dir() {
                stack.push(path);
                continue;
            }
            if !meta.file_type().is_file() {
                continue;
            }
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            scanned_files += 1;
            scanned_bytes = scanned_bytes.saturating_add(meta.len());
            if scanned_files > MAX_DEV_DEP_SCAN_FILES || scanned_bytes > MAX_DEV_DEP_SCAN_BYTES {
                return true;
            }
            let Ok(content) = std::fs::read_to_string(&path) else {
                return true;
            };
            if has_external_rs_source_directive(&content)
                || dep_idents
                    .iter()
                    .any(|id| contains_ident_token(&content, id))
            {
                return true;
            }
        }
    }
    false
}

fn parse_member_cargo_toml(rel_dir: &str, member_dir: &Path) -> Option<WorkspaceMemberInfo> {
    let content = std::fs::read_to_string(member_dir.join("Cargo.toml")).ok()?;
    let mut name: Option<String> = None;
    let mut lib_name: Option<String> = None;
    let mut has_lib_section = false;
    let mut lib_path_outside_src = false;
    let mut section = String::new();
    let mut section_is_dev = false;
    let mut subtable_dep: Option<String> = None;
    let mut subtable_dev_idx: Option<usize> = None;
    let mut normal_deps: Vec<String> = Vec::new();
    let mut dev_deps: Vec<DevDepSpec> = Vec::new();

    for raw_line in content.lines() {
        let line = strip_toml_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if let Some(sec) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            section = sec.trim().to_string();
            section_is_dev = is_dev_dependency_section(&section);
            if section == "lib" {
                has_lib_section = true;
            }
            if let Some(sub) = is_dependency_section(&section) {
                subtable_dep = sub.clone();
                if let Some(dep_name) = sub {
                    if section_is_dev {
                        dev_deps.push(DevDepSpec {
                            package_name: dep_name,
                            alias_ident: None,
                        });
                        subtable_dev_idx = Some(dev_deps.len() - 1);
                    } else {
                        normal_deps.push(dep_name);
                        subtable_dev_idx = None;
                    }
                } else {
                    subtable_dev_idx = None;
                }
            } else {
                subtable_dep = None;
                subtable_dev_idx = None;
            }
            continue;
        }
        let Some((lhs, rhs)) = line.split_once('=') else {
            continue;
        };
        let key = lhs.trim();
        let val = rhs.trim();
        if section == "package" && key == "name" {
            name = parse_toml_first_string_value(val);
            continue;
        }
        if section == "lib" && key == "name" {
            match parse_toml_first_string_value(val) {
                Some(ln) if !ln.trim().is_empty() => {
                    lib_name = Some(ln.trim().replace('-', "_"));
                }
                _ => return None,
            }
            continue;
        }
        if section == "lib" && key == "path" {
            match parse_toml_first_string_value(val) {
                None => {
                    lib_path_outside_src = true;
                }
                Some(p) => {
                    let norm_p = p.trim().replace('\\', "/");
                    let norm_p = norm_p.trim_start_matches("./");
                    let is_drive_abs = norm_p.len() >= 2
                        && norm_p.as_bytes()[0].is_ascii_alphabetic()
                        && norm_p.as_bytes()[1] == b':';
                    if norm_p.is_empty()
                        || !norm_p.starts_with("src/")
                        || norm_p.contains("..")
                        || norm_p.starts_with('/')
                        || is_drive_abs
                    {
                        lib_path_outside_src = true;
                    }
                }
            }
            continue;
        }
        if is_dependency_section(&section).is_some() {
            if has_unbalanced_braces_outside_quotes(line) {
                return None;
            }
            if let Some(ref sub) = subtable_dep {
                if key == "package"
                    && let Some(pkg) = parse_toml_first_string_value(val)
                {
                    if section_is_dev {
                        let spec = DevDepSpec {
                            package_name: pkg,
                            alias_ident: Some(sub.replace('-', "_")),
                        };
                        if let Some(idx) = subtable_dev_idx {
                            dev_deps[idx] = spec;
                        } else {
                            dev_deps.push(spec);
                        }
                    } else {
                        normal_deps.push(pkg);
                    }
                }
            } else {
                let key_parts: Vec<&str> = key
                    .split('.')
                    .map(|p| p.trim().trim_matches('"').trim_matches('\''))
                    .collect();
                let dep_key = key_parts.first().copied().unwrap_or("");
                let dep_ident = dep_key.replace('-', "_");
                if key_parts.len() == 2 && key_parts[1] == "package" {
                    if let Some(pkg) = parse_toml_first_string_value(val) {
                        if section_is_dev {
                            dev_deps.push(DevDepSpec {
                                package_name: pkg,
                                alias_ident: Some(dep_ident),
                            });
                        } else {
                            normal_deps.push(pkg);
                        }
                    }
                } else {
                    let inline_pkg = val.find("package").and_then(|pkg_pos| {
                        let after = val[pkg_pos + "package".len()..].trim_start();
                        let after_eq = after.strip_prefix('=')?;
                        parse_toml_first_string_value(after_eq)
                    });
                    if let Some(pkg) = inline_pkg {
                        if section_is_dev {
                            dev_deps.push(DevDepSpec {
                                package_name: pkg,
                                alias_ident: Some(dep_ident),
                            });
                        } else {
                            normal_deps.push(pkg);
                        }
                    } else if !dep_key.is_empty() {
                        if section_is_dev {
                            dev_deps.push(DevDepSpec {
                                package_name: dep_key.to_string(),
                                alias_ident: None,
                            });
                        } else {
                            normal_deps.push(dep_key.to_string());
                        }
                    }
                }
            }
        }
    }

    let pkg_name = name?;
    let eff_lib_name = lib_name.unwrap_or_else(|| pkg_name.replace('-', "_"));
    let has_lib = has_lib_section || member_dir.join("src/lib.rs").is_file();
    Some(WorkspaceMemberInfo {
        rel_dir: rel_dir
            .trim()
            .replace('\\', "/")
            .trim_start_matches("./")
            .trim_end_matches('/')
            .to_string(),
        name: pkg_name,
        lib_name: eff_lib_name,
        has_lib,
        lib_path_outside_src,
        normal_deps,
        dev_deps,
    })
}

const MAX_EMBED_SCAN_RS_FILES: usize = 2000;

#[derive(Default)]
struct WorkspaceEmbedIndex {
    by_path: BTreeMap<String, BTreeSet<String>>,
    opaque_embed_members: BTreeSet<String>,
    scan_overflow: bool,
}

fn is_immediate_fail_closed_external_file(norm_file: &str) -> bool {
    let lower = norm_file.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "cargo.toml" | "cargo.lock" | "rust-toolchain" | "rust-toolchain.toml"
    ) || lower.starts_with(".cargo/")
        || lower.ends_with(".rs")
        || lower.ends_with(".toml")
        || lower.ends_with(".lock")
}

fn is_safe_non_rust_external_file(norm_file: &str) -> bool {
    let lower = norm_file.to_ascii_lowercase();
    lower.ends_with(".md")
        || lower.starts_with(".github/")
        || matches!(
            lower.as_str(),
            ".gitignore" | ".gitattributes" | ".editorconfig"
        )
        || (!lower.contains('/') && lower.starts_with("license"))
        || lower.starts_with("frontend/tests/")
        || lower.ends_with(".test.mjs")
        || lower.ends_with(".test.js")
        || lower.ends_with(".test.cjs")
        || lower.ends_with(".test.ts")
        || lower.ends_with(".test.tsx")
        || lower.ends_with(".spec.mjs")
        || lower.ends_with(".spec.js")
        || lower.ends_with(".spec.cjs")
        || lower.ends_with(".spec.ts")
        || lower.ends_with(".spec.tsx")
}

fn normalize_lexical_workspace_path(base_dir: &str, rel_literal: &str) -> Option<String> {
    let lit = rel_literal.trim().replace('\\', "/");
    if lit.is_empty() || lit.starts_with('/') {
        return None;
    }
    let b = lit.as_bytes();
    if b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':' {
        return None;
    }
    let mut stack: Vec<&str> = Vec::new();
    for seg in base_dir.split('/') {
        if !seg.is_empty() && seg != "." {
            stack.push(seg);
        }
    }
    for seg in lit.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            stack.pop()?;
        } else {
            stack.push(seg);
        }
    }
    if stack.is_empty() {
        return None;
    }
    Some(stack.join("/"))
}

fn collect_rs_files_bounded(dir: &Path, out: &mut Vec<PathBuf>, limit: usize) -> bool {
    if !dir.exists() {
        return true;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry_res in entries {
        let Ok(entry) = entry_res else {
            return false;
        };
        let path = entry.path();
        let Ok(ft) = entry.file_type() else {
            return false;
        };
        if ft.is_symlink() {
            return false;
        }
        if ft.is_dir() {
            if !collect_rs_files_bounded(&path, out, limit) {
                return false;
            }
        } else if ft.is_file()
            && path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("rs"))
        {
            if out.len() >= limit {
                return false;
            }
            out.push(path);
        }
    }
    true
}

fn skip_block_comment(bytes: &[u8], mut i: usize) -> usize {
    // Assumes bytes[i..i+2] == b"/*"
    i += 2;
    let mut depth = 1usize;
    while i < bytes.len() && depth > 0 {
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            depth += 1;
            i += 2;
        } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    i
}

fn skip_ws_and_comments(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
        } else if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i);
        } else {
            break;
        }
    }
    i
}

fn parse_raw_string_literal(bytes: &[u8], r_pos: usize) -> Option<(String, usize)> {
    let mut i = r_pos + 1;
    let mut hashes = 0usize;
    while i < bytes.len() && bytes[i] == b'#' {
        hashes += 1;
        i += 1;
    }
    if i >= bytes.len() || bytes[i] != b'"' {
        return None;
    }
    i += 1;
    let start = i;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            let mut ok = true;
            for h in 0..hashes {
                if bytes.get(i + 1 + h) != Some(&b'#') {
                    ok = false;
                    break;
                }
            }
            if ok {
                let s = std::str::from_utf8(&bytes[start..i]).ok()?.to_string();
                return Some((s, i + 1 + hashes));
            }
        }
        i += 1;
    }
    None
}

fn parse_quoted_string_literal(bytes: &[u8], q_pos: usize) -> Option<(String, usize)> {
    if bytes.get(q_pos) != Some(&b'"') {
        return None;
    }
    let mut i = q_pos + 1;
    let mut out = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\\' {
            if i + 1 >= bytes.len() {
                return None;
            }
            let esc = bytes[i + 1];
            match esc {
                b'\\' => out.push(b'\\'),
                b'"' => out.push(b'"'),
                b'n' => out.push(b'\n'),
                b'r' => out.push(b'\r'),
                b't' => out.push(b'\t'),
                b'\n' => {
                    i += 2;
                    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    continue;
                }
                _ => return None,
            }
            i += 2;
        } else if b == b'"' {
            let s = String::from_utf8(out).ok()?;
            return Some((s, i + 1));
        } else {
            out.push(b);
            i += 1;
        }
    }
    None
}

fn parse_rust_string_literal(bytes: &[u8], i: usize) -> Option<(String, usize)> {
    match bytes.get(i) {
        Some(b'"') => parse_quoted_string_literal(bytes, i),
        Some(b'r') => parse_raw_string_literal(bytes, i),
        Some(b'b') if bytes.get(i + 1) == Some(&b'"') => parse_quoted_string_literal(bytes, i + 1),
        Some(b'b') if bytes.get(i + 1) == Some(&b'r') => parse_raw_string_literal(bytes, i + 1),
        _ => None,
    }
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn try_skip_rust_char_literal(src: &str, i: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    if bytes.get(i) != Some(&b'\'') || i + 1 >= bytes.len() {
        return None;
    }
    if bytes[i + 1] == b'\\' {
        let esc = *bytes.get(i + 2)?;
        if matches!(esc, b'n' | b'r' | b't' | b'\\' | b'0' | b'\'' | b'"')
            && bytes.get(i + 3) == Some(&b'\'')
        {
            return Some(i + 4);
        }
        if esc == b'x'
            && bytes.get(i + 3).is_some_and(u8::is_ascii_hexdigit)
            && bytes.get(i + 4).is_some_and(u8::is_ascii_hexdigit)
            && bytes.get(i + 5) == Some(&b'\'')
        {
            return Some(i + 6);
        }
        if esc == b'u' && bytes.get(i + 3) == Some(&b'{') {
            let mut j = i + 4;
            let mut digits = 0usize;
            while j < bytes.len() && j - (i + 4) < 24 {
                let c = bytes[j];
                if c.is_ascii_hexdigit() {
                    digits += 1;
                    j += 1;
                } else if c == b'_' {
                    j += 1;
                } else {
                    break;
                }
            }
            if digits > 0 && bytes.get(j) == Some(&b'}') && bytes.get(j + 1) == Some(&b'\'') {
                return Some(j + 2);
            }
        }
        return None;
    }
    if matches!(bytes[i + 1], b'\'' | b'\n' | b'\r') {
        return None;
    }
    let ch = src[i + 1..].chars().next()?;
    let close = i + 1 + ch.len_utf8();
    if bytes.get(close) == Some(&b'\'') {
        Some(close + 1)
    } else {
        None
    }
}

fn scan_rs_embedded_paths(
    src: &str,
    file_rel_dir: &str,
    member_name: &str,
    index: &mut WorkspaceEmbedIndex,
) {
    let bytes = src.as_bytes();
    let mut i = 0usize;
    'scan: while i < bytes.len() {
        let b = bytes[i];
        // Skip comments
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i);
            continue;
        }
        // Skip char literals (without swallowing lifetimes like 'a)
        if b == b'\'' {
            if let Some(next_i) = try_skip_rust_char_literal(src, i) {
                i = next_i;
                continue;
            }
            i += 1;
            continue;
        }
        // Skip raw and regular string literals (including b"..." / c"..." / br#"..."# / cr#"..."#)
        let prev_is_ident = i > 0 && is_ident_byte(bytes[i - 1]);
        if !prev_is_ident {
            if b == b'"' || (matches!(b, b'b' | b'c') && bytes.get(i + 1) == Some(&b'"')) {
                i = if b == b'"' { i + 1 } else { i + 2 };
                while i < bytes.len() {
                    if bytes[i] == b'\\' {
                        i = (i + 2).min(bytes.len());
                    } else if bytes[i] == b'"' {
                        i += 1;
                        break;
                    } else {
                        i += 1;
                    }
                }
                continue;
            }
            if (b == b'r' && matches!(bytes.get(i + 1), Some(b'"' | b'#')))
                || (matches!(b, b'b' | b'c')
                    && bytes.get(i + 1) == Some(&b'r')
                    && matches!(bytes.get(i + 2), Some(b'"' | b'#')))
            {
                let r_pos = if b == b'r' { i } else { i + 1 };
                if let Some((_, next)) = parse_raw_string_literal(bytes, r_pos) {
                    i = next;
                    continue;
                }
            }
            // Check include_str! / include_bytes! / include!
            for macro_name in [
                b"include_str".as_slice(),
                b"include_bytes".as_slice(),
                b"include".as_slice(),
            ] {
                if bytes[i..].starts_with(macro_name) {
                    let after_name = i + macro_name.len();
                    if bytes.get(after_name).copied().is_some_and(is_ident_byte) {
                        continue;
                    }
                    let bang_pos = skip_ws_and_comments(bytes, after_name);
                    if bytes.get(bang_pos) != Some(&b'!') {
                        continue;
                    }
                    if macro_name == b"include" {
                        index.opaque_embed_members.insert(member_name.to_string());
                        i = bang_pos + 1;
                        continue 'scan;
                    }
                    let open_pos = skip_ws_and_comments(bytes, bang_pos + 1);
                    if bytes.get(open_pos) != Some(&b'(') {
                        index.opaque_embed_members.insert(member_name.to_string());
                        i = bang_pos + 1;
                        continue 'scan;
                    }
                    let arg_pos = skip_ws_and_comments(bytes, open_pos + 1);
                    let Some((lit, after_lit)) = parse_rust_string_literal(bytes, arg_pos) else {
                        index.opaque_embed_members.insert(member_name.to_string());
                        i = open_pos + 1;
                        continue 'scan;
                    };
                    let mut close_pos = skip_ws_and_comments(bytes, after_lit);
                    if bytes.get(close_pos) == Some(&b',') {
                        close_pos = skip_ws_and_comments(bytes, close_pos + 1);
                    }
                    if bytes.get(close_pos) != Some(&b')') {
                        index.opaque_embed_members.insert(member_name.to_string());
                        i = after_lit;
                        continue 'scan;
                    }
                    match normalize_lexical_workspace_path(file_rel_dir, &lit) {
                        Some(norm_target) => {
                            index
                                .by_path
                                .entry(norm_target)
                                .or_default()
                                .insert(member_name.to_string());
                        }
                        None => {
                            index.opaque_embed_members.insert(member_name.to_string());
                        }
                    }
                    i = close_pos + 1;
                    continue 'scan;
                }
            }
        }
        i += 1;
    }
}

fn member_cargo_toml_has_custom_build(member_dir: &Path) -> bool {
    let Ok(raw) = std::fs::read_to_string(member_dir.join("Cargo.toml")) else {
        return true;
    };
    let mut in_package = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.starts_with('[') {
            in_package = trimmed == "[package]"
                || trimmed.starts_with("[package] ")
                || trimmed.starts_with("[package]#");
            continue;
        }
        if in_package
            && let Some((k, v)) = trimmed.split_once('=')
            && k.trim() == "build"
        {
            let val = v.split('#').next().unwrap_or("").trim();
            if val != "false" {
                return true;
            }
        }
    }
    false
}

fn build_workspace_embed_index(
    safe_cwd: &Path,
    members: &[WorkspaceMemberInfo],
) -> WorkspaceEmbedIndex {
    let mut index = WorkspaceEmbedIndex::default();
    let mut scanned_rs_count = 0usize;
    for member in members {
        if !member.has_lib {
            continue;
        }
        let mdir = safe_cwd.join(&member.rel_dir);
        if mdir.join("build.rs").exists()
            || member.lib_path_outside_src
            || member_cargo_toml_has_custom_build(&mdir)
        {
            index.opaque_embed_members.insert(member.name.clone());
        }
        let src_dir = mdir.join("src");
        let mut rs_files = Vec::new();
        let remaining = MAX_EMBED_SCAN_RS_FILES.saturating_sub(scanned_rs_count);
        if remaining == 0 || !collect_rs_files_bounded(&src_dir, &mut rs_files, remaining) {
            index.scan_overflow = true;
            return index;
        }
        scanned_rs_count += rs_files.len();
        for rs_path in rs_files {
            let Ok(content) = std::fs::read_to_string(&rs_path) else {
                index.opaque_embed_members.insert(member.name.clone());
                continue;
            };
            let rel_parent = rs_path
                .parent()
                .and_then(|p| p.strip_prefix(safe_cwd).ok())
                .map(|p| p.to_string_lossy().replace('\\', "/"))
                .unwrap_or_else(|| format!("{}/src", member.rel_dir));
            scan_rs_embedded_paths(&content, &rel_parent, &member.name, &mut index);
        }
    }
    index
}

fn is_cargo_manifest_file(norm_file: &str) -> bool {
    let lower = norm_file.to_ascii_lowercase();
    lower == "cargo.toml"
        || lower == "cargo.lock"
        || lower.ends_with("/cargo.toml")
        || lower.ends_with("/cargo.lock")
}

fn is_cargo_lock_path(norm_file: &str) -> bool {
    let lower = norm_file.to_ascii_lowercase();
    lower == "cargo.lock" || lower.ends_with("/cargo.lock")
}

fn run_git_readonly_sync(cwd: &Path, args: &[&str]) -> Option<String> {
    let mut cmd = std::process::Command::new("git");
    cmd.arg("--no-optional-locks")
        .args(args)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = cmd.spawn().ok()?;
    let mut stdout = child.stdout.take()?;
    // Drain stdout concurrently so outputs larger than the 64 KiB OS pipe buffer (e.g. Cargo.lock)
    // never deadlock while waiting for git to exit.
    let reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = std::io::Read::read_to_end(&mut stdout, &mut buf);
        buf
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match child.try_wait().ok()? {
            Some(status) => {
                let bytes = reader.join().ok()?;
                if !status.success() {
                    return None;
                }
                return String::from_utf8(bytes).ok();
            }
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = reader.join();
                    return None;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

fn verify_repo_cargo_version_bump_only_sync(safe_cwd: &Path, pre_head: Option<&str>) -> bool {
    let Some(raw_base) = pre_head.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let is_valid_hex =
        (7..=40).contains(&raw_base.len()) && raw_base.bytes().all(|b| b.is_ascii_hexdigit());
    if !is_valid_hex {
        return false;
    }
    let Some(toplevel_raw) = run_git_readonly_sync(safe_cwd, &["rev-parse", "--show-toplevel"])
    else {
        return false;
    };
    let Ok(repo_root) = std::fs::canonicalize(toplevel_raw.trim())
        .map(|p| crate::runtime_resources::strip_win_verbatim(&p))
    else {
        return false;
    };
    let Some(head_raw) = run_git_readonly_sync(&repo_root, &["rev-parse", "--verify", "HEAD"])
    else {
        return false;
    };
    let head_sha = head_raw.trim().to_string();
    if head_sha.is_empty() {
        return false;
    }

    let Some(raw_porcelain) =
        run_git_readonly_sync(&repo_root, &["status", "--porcelain=v1", "-uall", "-z"])
    else {
        return false;
    };
    let mut dirty_cargo = BTreeSet::new();
    let mut staged_cargo = BTreeSet::new();
    let mut iter = raw_porcelain.split('\0');
    while let Some(rec) = iter.next() {
        if rec.len() < 4 || !rec.is_char_boundary(3) || rec.as_bytes()[2] != b' ' {
            continue;
        }
        let status_xy = &rec[..2];
        let path = rec[3..].trim_end_matches('/').replace('\\', "/");
        let orig = if status_xy.starts_with('R') || status_xy.starts_with('C') {
            iter.next()
                .map(|p| p.trim_end_matches('/').replace('\\', "/"))
        } else {
            None
        };
        if orig.as_deref().is_some_and(is_cargo_manifest_file) {
            return false;
        }
        if is_cargo_manifest_file(&path) {
            let b = status_xy.as_bytes();
            if b[0] == b'?'
                || b[0] == b'D'
                || b[1] == b'D'
                || b[0] == b'R'
                || b[0] == b'C'
                || b[0] == b'U'
                || b[1] == b'U'
                || (b[0] == b'A' && b[1] == b'A')
            {
                return false;
            }
            if b[0] != b' ' {
                staged_cargo.insert(path.clone());
            }
            dirty_cargo.insert(path);
        }
    }

    let mut committed_cargo = BTreeSet::new();
    let verify_arg = format!("{raw_base}^{{commit}}");
    let Some(base_out) = run_git_readonly_sync(&repo_root, &["rev-parse", "--verify", &verify_arg])
    else {
        return false;
    };
    let resolved_base = base_out.trim().to_string();
    if resolved_base.is_empty() {
        return false;
    }
    if !resolved_base.eq_ignore_ascii_case(&head_sha) {
        let range = format!("{resolved_base}..{head_sha}");
        let Some(raw_ns) =
            run_git_readonly_sync(&repo_root, &["diff", "--name-status", "-z", &range])
        else {
            return false;
        };
        let mut ns_iter = raw_ns.split('\0');
        while let Some(status) = ns_iter.next() {
            if status.is_empty() {
                continue;
            }
            if status.starts_with('R') || status.starts_with('C') {
                let p1 = ns_iter.next().unwrap_or("");
                let p2 = ns_iter.next().unwrap_or("");
                if is_cargo_manifest_file(p1) || is_cargo_manifest_file(p2) {
                    return false;
                }
            } else if let Some(p) = ns_iter.next()
                && is_cargo_manifest_file(p)
            {
                if status != "M" {
                    return false;
                }
                committed_cargo.insert(p.trim_end_matches('/').replace('\\', "/"));
            }
        }
    }

    let mut all_cargo = dirty_cargo.clone();
    all_cargo.extend(committed_cargo);
    if all_cargo.is_empty() {
        return false;
    }

    for path in &all_cargo {
        let base_spec = format!("{resolved_base}:{path}");
        let Some(old_content) = run_git_readonly_sync(&repo_root, &["show", &base_spec]) else {
            return false;
        };
        let new_content = if dirty_cargo.contains(path) {
            let Ok(txt) = std::fs::read_to_string(repo_root.join(path)) else {
                return false;
            };
            txt
        } else {
            let head_spec = format!("{head_sha}:{path}");
            let Some(txt) = run_git_readonly_sync(&repo_root, &["show", &head_spec]) else {
                return false;
            };
            txt
        };

        if is_cargo_lock_path(path) {
            if !crate::git_workspace::verify_cargo_lock_contents_internal_version_only(
                &old_content,
                &new_content,
            ) {
                return false;
            }
            if staged_cargo.contains(path) {
                let idx_spec = format!(":{path}");
                let Some(idx_content) = run_git_readonly_sync(&repo_root, &["show", &idx_spec])
                else {
                    return false;
                };
                if idx_content != old_content
                    && !crate::git_workspace::verify_cargo_lock_contents_internal_version_only(
                        &old_content,
                        &idx_content,
                    )
                {
                    return false;
                }
            }
        } else {
            let diff_text = if dirty_cargo.contains(path) {
                run_git_readonly_sync(
                    &repo_root,
                    &["diff", "--no-ext-diff", "-U0", &resolved_base, "--", path],
                )
            } else {
                let range = format!("{resolved_base}..{head_sha}");
                run_git_readonly_sync(
                    &repo_root,
                    &["diff", "--no-ext-diff", "-U0", &range, "--", path],
                )
            };
            let Some(diff_text) = diff_text else {
                return false;
            };
            if diff_text.trim().is_empty()
                || !crate::git_workspace::verify_cargo_toml_diff_internal_version_only_with_old(
                    Some(&old_content),
                    &new_content,
                    &diff_text,
                )
            {
                return false;
            }
            if staged_cargo.contains(path) {
                let idx_spec = format!(":{path}");
                let Some(idx_content) = run_git_readonly_sync(&repo_root, &["show", &idx_spec])
                else {
                    return false;
                };
                let Some(idx_diff) = run_git_readonly_sync(
                    &repo_root,
                    &[
                        "diff",
                        "--no-ext-diff",
                        "-U0",
                        &resolved_base,
                        "--cached",
                        "--",
                        path,
                    ],
                ) else {
                    return false;
                };
                if idx_content != old_content
                    && (idx_diff.trim().is_empty()
                        || !crate::git_workspace::verify_cargo_toml_diff_internal_version_only_with_old(
                            Some(&old_content),
                            &idx_content,
                            &idx_diff,
                        ))
                {
                    return false;
                }
            }
        }
    }
    true
}

const GUARD_RESULT_CACHE_TTL: Duration = Duration::from_secs(1800);
const GUARD_RESULT_CACHE_MAX_ENTRIES: usize = 128;
const GUARD_DEFAULT_MAX_CONCURRENT_CWDS: usize = 4;
const GUARD_DEFAULT_MAX_HEAVY_CONCURRENT: usize = 2;
const GUARD_FINGERPRINT_MAX_FILES: usize = 256;
const GUARD_FINGERPRINT_MAX_TOTAL_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
struct GuardResultCacheKey {
    workspace_dir: PathBuf,
    safe_cwd: PathBuf,
    rule_id: String,
    effective_command: String,
    platform: String,
    required_tools: Vec<String>,
    tree_fingerprint: String,
}

#[derive(Debug, Clone)]
struct GuardResultCacheEntry {
    inserted_at: Instant,
    inserted_at_unix_secs: u64,
    exit_code: Option<i32>,
    output_tail_redacted: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct PersistedGuardCacheItem {
    key: GuardResultCacheKey,
    inserted_at_unix_secs: u64,
    exit_code: Option<i32>,
    output_tail_redacted: String,
}

fn guard_cache_unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn canonical_guard_workspace_dir(workspace_dir: &Path) -> PathBuf {
    crate::runtime_resources::strip_win_verbatim(
        &std::fs::canonicalize(workspace_dir).unwrap_or_else(|_| workspace_dir.to_path_buf()),
    )
}

fn guard_cache_file_path(tmp_dir: &Path) -> PathBuf {
    tmp_dir.join("runtime").join("guard_cache.json")
}

fn replace_file_atomic_sync(tmp_path: &Path, dst_path: &Path) -> std::io::Result<()> {
    const BACKOFFS_MS: [u64; 4] = [15, 30, 60, 120];
    let mut attempt = 0usize;
    loop {
        match std::fs::rename(tmp_path, dst_path) {
            Ok(()) => return Ok(()),
            Err(err) => {
                #[cfg(windows)]
                if err.kind() == std::io::ErrorKind::AlreadyExists && dst_path.exists() {
                    let _ = std::fs::remove_file(dst_path);
                    if std::fs::rename(tmp_path, dst_path).is_ok() {
                        return Ok(());
                    }
                }
                if crate::git_workspace::is_transient_fs_sharing_error(&err)
                    && attempt < BACKOFFS_MS.len()
                {
                    std::thread::sleep(Duration::from_millis(BACKOFFS_MS[attempt]));
                    attempt += 1;
                    continue;
                }
                let _ = std::fs::remove_file(tmp_path);
                return Err(err);
            }
        }
    }
}

fn hydrate_guard_result_cache_from_tmp(tmp_dir: &Path, workspace_dir: &Path) {
    let path = guard_cache_file_path(tmp_dir);
    if !crate::runtime_resources::is_safe_regular_guard_cache_file(&path) {
        return;
    }
    let Ok(bytes) = std::fs::read(&path) else {
        return;
    };
    let Ok(items) = serde_json::from_slice::<Vec<PersistedGuardCacheItem>>(&bytes) else {
        return;
    };
    let canon_ws = canonical_guard_workspace_dir(workspace_dir);
    let now_unix = guard_cache_unix_now();
    let ttl_secs = GUARD_RESULT_CACHE_TTL.as_secs();
    let Ok(mut map) = guard_result_cache().lock() else {
        return;
    };
    map.retain(|_, v| v.inserted_at.elapsed() < GUARD_RESULT_CACHE_TTL);
    for mut it in items {
        let item_canon_ws = canonical_guard_workspace_dir(&it.key.workspace_dir);
        if item_canon_ws != canon_ws {
            continue;
        }
        it.key.workspace_dir = item_canon_ws;
        let age = now_unix.saturating_sub(it.inserted_at_unix_secs);
        if age >= ttl_secs || map.contains_key(&it.key) {
            continue;
        }
        if map.len() >= GUARD_RESULT_CACHE_MAX_ENTRIES {
            break;
        }
        let Some(inserted_at) = Instant::now().checked_sub(Duration::from_secs(age)) else {
            continue;
        };
        map.insert(
            it.key,
            GuardResultCacheEntry {
                inserted_at,
                inserted_at_unix_secs: it.inserted_at_unix_secs,
                exit_code: it.exit_code,
                output_tail_redacted: it.output_tail_redacted,
            },
        );
    }
}

fn persist_guard_result_cache_to_tmp(tmp_dir: &Path, workspace_dir: &Path) {
    static CACHE_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let path = guard_cache_file_path(tmp_dir);
    let Some(parent) = path.parent() else {
        return;
    };
    if let Ok(meta) = std::fs::symlink_metadata(parent) {
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return;
        }
    } else if std::fs::create_dir_all(parent).is_err() {
        return;
    }
    if let Ok(meta) = std::fs::symlink_metadata(&path)
        && (meta.file_type().is_symlink() || !meta.file_type().is_file())
    {
        return;
    }
    let canon_ws = canonical_guard_workspace_dir(workspace_dir);
    let snapshot: Vec<PersistedGuardCacheItem> = {
        let Ok(mut map) = guard_result_cache().lock() else {
            return;
        };
        map.retain(|_, v| v.inserted_at.elapsed() < GUARD_RESULT_CACHE_TTL);
        let mut items: Vec<_> = map
            .iter()
            .filter(|(k, _)| canonical_guard_workspace_dir(&k.workspace_dir) == canon_ws)
            .map(|(k, v)| PersistedGuardCacheItem {
                key: k.clone(),
                inserted_at_unix_secs: v.inserted_at_unix_secs,
                exit_code: v.exit_code,
                output_tail_redacted: v.output_tail_redacted.clone(),
            })
            .collect();
        items.sort_by_key(|it| std::cmp::Reverse(it.inserted_at_unix_secs));
        items.truncate(GUARD_RESULT_CACHE_MAX_ENTRIES);
        items
    };
    let Ok(bytes) = serde_json::to_vec(&snapshot) else {
        return;
    };
    if bytes.len() > crate::runtime_resources::MAX_GUARD_CACHE_FILE_BYTES as usize {
        return;
    }
    let seq = CACHE_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp_path = parent.join(format!("guard_cache.json.tmp.{}.{seq}", std::process::id()));
    if std::fs::write(&tmp_path, bytes).is_err() {
        let _ = std::fs::remove_file(&tmp_path);
        return;
    }
    let _ = replace_file_atomic_sync(&tmp_path, &path);
}

fn effective_guard_max_concurrency() -> usize {
    std::env::var("TASKFLOW_GUARD_MAX_CONCURRENCY")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .map(|n| n.clamp(1, 8))
        .unwrap_or(GUARD_DEFAULT_MAX_CONCURRENT_CWDS)
}

fn effective_guard_max_heavy_concurrency() -> usize {
    let max_cwd = effective_guard_max_concurrency();
    std::env::var("TASKFLOW_GUARD_MAX_HEAVY_CONCURRENCY")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .map(|n| n.clamp(1, 8))
        .unwrap_or_else(|| GUARD_DEFAULT_MAX_HEAVY_CONCURRENT.min(max_cwd))
}

fn compute_effective_turn_budget_secs(
    base_budget_secs: u64,
    active_cwd_count: usize,
    allow_elastic: bool,
    manual_run: bool,
    env_override: Option<&str>,
) -> u64 {
    if !allow_elastic {
        return base_budget_secs.max(1);
    }
    let env_cap = if manual_run {
        GUARD_TOTAL_TURN_BUDGET_MAX_SECS
    } else {
        1800
    };
    if let Some(v) = env_override.and_then(|s| s.trim().parse::<u64>().ok()) {
        return v.clamp(60, env_cap);
    }
    let extra = active_cwd_count
        .saturating_sub(1)
        .saturating_mul(GUARD_EXTRA_BUDGET_PER_REPO_SECS as usize) as u64;
    base_budget_secs
        .saturating_add(extra)
        .clamp(1, GUARD_TOTAL_TURN_BUDGET_MAX_SECS)
}

async fn wait_for_guard_cancel(cancel_rx: &mut Option<tokio::sync::watch::Receiver<bool>>) {
    match cancel_rx.as_mut() {
        Some(rx) => {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        }
        None => std::future::pending::<()>().await,
    }
}

fn parse_safe_go_test_leading_env(tok: &str) -> Option<(&str, &str)> {
    if !is_shell_env_assignment(tok) {
        return None;
    }
    let (key, val) = tok.split_once('=')?;
    match key {
        "CGO_ENABLED" | "GOOS" | "GOARCH" | "GOWORK" | "TMPDIR" | "TEMP" | "TMP" | "GOCACHE"
        | "GOTMPDIR" => Some((key, val)),
        _ => None,
    }
}

fn extract_go_test_leading_envs(command: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for tok in command.split_whitespace() {
        if let Some((k, v)) = parse_safe_go_test_leading_env(tok) {
            out.push((k.to_string(), v.to_string()));
        } else {
            break;
        }
    }
    out
}

fn is_safe_go_test_scope_command_for_platform(trimmed: &str, is_windows: bool) -> bool {
    if !trimmed.ends_with("./...") {
        return false;
    }
    if trimmed.contains("&&")
        || trimmed.contains("||")
        || trimmed.contains('|')
        || trimmed.contains(';')
        || trimmed.contains('`')
        || trimmed.contains("$(")
        || trimmed.contains('>')
        || trimmed.contains('<')
        || trimmed.contains('\'')
        || trimmed.contains('"')
    {
        return false;
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let mut go_idx = 0usize;
    while go_idx < tokens.len() && is_shell_env_assignment(tokens[go_idx]) {
        if is_windows || parse_safe_go_test_leading_env(tokens[go_idx]).is_none() {
            return false;
        }
        go_idx += 1;
    }
    if tokens.len() < go_idx + 3
        || tokens[go_idx] != "go"
        || tokens[go_idx + 1] != "test"
        || tokens.last() != Some(&"./...")
    {
        return false;
    }
    let bool_flags = ["-v", "-race", "-short", "-failfast", "-json"];
    let val_flags = [
        "-count",
        "-timeout",
        "-p",
        "-parallel",
        "-run",
        "-skip",
        "-shuffle",
        "-mod",
    ];
    let mut i = go_idx + 2;
    let end = tokens.len() - 1;
    while i < end {
        let tok = tokens[i];
        if !tok.starts_with('-') {
            return false;
        }
        let norm = if tok.starts_with("--") {
            &tok[1..]
        } else {
            tok
        };
        if bool_flags.contains(&norm) {
            i += 1;
            continue;
        }
        if let Some((flag, val)) = norm.split_once('=') {
            if val_flags.contains(&flag) && !val.is_empty() {
                i += 1;
                continue;
            }
            return false;
        }
        if val_flags.contains(&norm) && i + 1 < end && !tokens[i + 1].starts_with('-') {
            i += 2;
            continue;
        }
        return false;
    }
    true
}

fn is_safe_go_test_scope_command(trimmed: &str) -> bool {
    is_safe_go_test_scope_command_for_platform(trimmed, cfg!(windows))
}

fn is_benign_go_makefile_export(no_comment: &str) -> bool {
    let Some(rest) = no_comment
        .strip_prefix("export")
        .filter(|r| r.starts_with(char::is_whitespace))
    else {
        return false;
    };
    let assign = rest.trim();
    let Some((raw_var, raw_val)) = assign.split_once(":=").or_else(|| assign.split_once('='))
    else {
        return false;
    };
    let var = raw_var.trim();
    let val = raw_val.trim();
    match var {
        "GO111MODULE" => val == "on",
        "PATH" => {
            let compact: String = val.chars().filter(|c| !c.is_whitespace()).collect();
            compact == "$(GOPATH)/bin:$(PATH)"
                || compact == "$(PATH):$(GOPATH)/bin"
                || compact == "${GOPATH}/bin:${PATH}"
                || compact == "${PATH}:${GOPATH}/bin"
        }
        _ => false,
    }
}

fn extract_safe_make_target_and_read_makefile(
    trimmed: &str,
    safe_cwd: &Path,
) -> Option<(String, String)> {
    const MAX_MAKEFILE_BYTES: u64 = 256 * 1024;
    if trimmed.contains("&&")
        || trimmed.contains("||")
        || trimmed.contains('|')
        || trimmed.contains(';')
        || trimmed.contains('`')
        || trimmed.contains("$(")
        || trimmed.contains('>')
        || trimmed.contains('<')
        || trimmed.contains('\'')
        || trimmed.contains('"')
    {
        return None;
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let target = match tokens.as_slice() {
        ["make", t] => *t,
        ["make", "--no-print-directory", t] => *t,
        _ => return None,
    };
    if target.is_empty()
        || !target
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return None;
    }
    let dir_entries = std::fs::read_dir(safe_cwd).ok()?;
    for ent in dir_entries {
        let ent = ent.ok()?;
        let fname = ent.file_name();
        if fname == "GNUmakefile" || fname == "makefile" {
            return None;
        }
    }
    let makefile_path = safe_cwd.join("Makefile");
    let meta = std::fs::symlink_metadata(&makefile_path).ok()?;
    if meta.file_type().is_symlink()
        || !meta.file_type().is_file()
        || meta.len() > MAX_MAKEFILE_BYTES
    {
        return None;
    }
    let content = std::fs::read_to_string(&makefile_path).ok()?;
    Some((target.to_string(), content))
}

fn unwrap_safe_make_go_test_command(trimmed: &str, safe_cwd: &Path) -> Option<String> {
    const UNSAFE_MAKE_DIRECTIVES: &[&str] = &[
        "export",
        "unexport",
        ".EXPORT_ALL_VARIABLES",
        "include",
        "-include",
        "sinclude",
        "ifeq",
        "ifneq",
        "ifdef",
        "ifndef",
        "else",
        "endif",
        "define",
        "endef",
        "undefine",
        "override",
        "vpath",
        ".ONESHELL",
        ".SHELLFLAGS",
        ".RECIPEPREFIX",
        "SHELL",
    ];
    let (target, content) = extract_safe_make_target_and_read_makefile(trimmed, safe_cwd)?;
    let lines: Vec<&str> = content.lines().collect();
    let mut found_idx: Option<usize> = None;
    let mut prev_line_continued = false;
    for (idx, raw_line) in lines.iter().enumerate() {
        if raw_line.starts_with('\t') {
            prev_line_continued = raw_line.trim_end().ends_with('\\');
            continue;
        }
        let no_comment = raw_line.split('#').next().unwrap_or("").trim();
        if no_comment.is_empty() {
            prev_line_continued = raw_line.trim_end().ends_with('\\');
            continue;
        }
        let leading = no_comment
            .split(|c: char| c.is_whitespace() || matches!(c, ':' | '=' | '?' | '+'))
            .next()
            .unwrap_or("");
        if UNSAFE_MAKE_DIRECTIVES.contains(&leading) {
            if leading == "export"
                && !prev_line_continued
                && !raw_line.trim_end().ends_with('\\')
                && is_benign_go_makefile_export(no_comment)
            {
                prev_line_continued = false;
                continue;
            }
            return None;
        }
        if let Some((lhs, rhs)) = no_comment.split_once(':')
            && !rhs.starts_with('=')
            && !rhs.starts_with(":=")
        {
            let lhs_targets: Vec<&str> = lhs.split_whitespace().collect();
            if lhs_targets.contains(&target.as_str()) {
                if prev_line_continued
                    || lhs_targets.len() != 1
                    || !rhs.trim().is_empty()
                    || found_idx.is_some()
                {
                    return None;
                }
                found_idx = Some(idx);
            }
        }
        prev_line_continued = raw_line.trim_end().ends_with('\\');
    }
    let start_idx = found_idx?;
    let mut exec_cmds = Vec::new();
    for line in &lines[start_idx + 1..] {
        if let Some(recipe) = line.strip_prefix('\t') {
            let r_trim = recipe.trim();
            if r_trim.is_empty() || r_trim.starts_with('#') {
                continue;
            }
            if r_trim.ends_with('\\')
                || r_trim.contains('$')
                || r_trim.contains("&&")
                || r_trim.contains("||")
                || r_trim.contains(';')
                || r_trim.contains('|')
                || r_trim.contains('`')
                || r_trim.contains('>')
                || r_trim.contains('<')
            {
                return None;
            }
            let stripped = r_trim.strip_prefix('@').unwrap_or(r_trim).trim();
            if stripped.starts_with('-') {
                return None;
            }
            if stripped == "echo" || stripped.starts_with("echo ") {
                continue;
            }
            exec_cmds.push(stripped.to_string());
        } else {
            let t = line.trim();
            if t.is_empty() || t.starts_with('#') {
                continue;
            }
            break;
        }
    }
    if exec_cmds.len() != 1 {
        return None;
    }
    let candidate = exec_cmds.remove(0);
    is_safe_go_test_scope_command(&candidate).then_some(candidate)
}

fn detect_node_pkg_manager(safe_cwd: &Path) -> &'static str {
    if safe_cwd.join("pnpm-lock.yaml").is_file() {
        "pnpm"
    } else if safe_cwd.join("yarn.lock").is_file() {
        "yarn"
    } else {
        "npm"
    }
}

fn package_json_has_real_script(safe_cwd: &Path, script_name: &str) -> bool {
    const MAX_PACKAGE_JSON_BYTES: u64 = 512 * 1024;
    let pkg_path = safe_cwd.join("package.json");
    let Ok(meta) = std::fs::symlink_metadata(&pkg_path) else {
        return false;
    };
    if meta.file_type().is_symlink()
        || !meta.file_type().is_file()
        || meta.len() > MAX_PACKAGE_JSON_BYTES
    {
        return false;
    }
    let Ok(content) = std::fs::read_to_string(&pkg_path) else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<serde_json::Value>(&content) else {
        return false;
    };
    let Some(script) = val
        .get("scripts")
        .and_then(|s| s.get(script_name))
        .and_then(|v| v.as_str())
    else {
        return false;
    };
    let trimmed = script.trim();
    if trimmed.is_empty() {
        return false;
    }
    if script_name == "test" && trimmed.to_ascii_lowercase().contains("no test specified") {
        return false;
    }
    true
}

fn is_safe_node_script_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':'))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ResolvedNodePkgRunner {
    Yarn,
    Pnpm,
    Npm,
    NpmRun,
}

#[derive(Clone, Copy)]
enum SafeMakePkgRunner {
    Fixed(ResolvedNodePkgRunner),
    ConditionalYarnOrNpmRun,
    ConditionalYarnOrNpm,
    ConditionalPnpmOrNpmRun,
    ConditionalPnpmOrNpm,
}

impl SafeMakePkgRunner {
    fn resolve<F: Fn(&str) -> bool>(
        self,
        safe_cwd: &Path,
        has_tool: &F,
    ) -> Option<ResolvedNodePkgRunner> {
        match self {
            Self::Fixed(r) => Some(r),
            Self::ConditionalYarnOrNpmRun | Self::ConditionalYarnOrNpm => {
                (safe_cwd.join("yarn.lock").is_file()
                    && !safe_cwd.join("pnpm-lock.yaml").is_file()
                    && has_tool("yarn"))
                .then_some(ResolvedNodePkgRunner::Yarn)
            }
            Self::ConditionalPnpmOrNpmRun | Self::ConditionalPnpmOrNpm => {
                (safe_cwd.join("pnpm-lock.yaml").is_file() && has_tool("pnpm"))
                    .then_some(ResolvedNodePkgRunner::Pnpm)
            }
        }
    }
}

fn parse_safe_make_pkg_runner_rhs(raw_rhs: &str) -> Option<SafeMakePkgRunner> {
    let compact = raw_rhs.split_whitespace().collect::<Vec<_>>().join(" ");
    match compact.as_str() {
        "yarn" => Some(SafeMakePkgRunner::Fixed(ResolvedNodePkgRunner::Yarn)),
        "pnpm" => Some(SafeMakePkgRunner::Fixed(ResolvedNodePkgRunner::Pnpm)),
        "npm" => Some(SafeMakePkgRunner::Fixed(ResolvedNodePkgRunner::Npm)),
        "npm run" => Some(SafeMakePkgRunner::Fixed(ResolvedNodePkgRunner::NpmRun)),
        "$(shell command -v yarn >/dev/null 2>&1 && echo yarn || echo npm run)" => {
            Some(SafeMakePkgRunner::ConditionalYarnOrNpmRun)
        }
        "$(shell command -v yarn >/dev/null 2>&1 && echo yarn || echo npm)" => {
            Some(SafeMakePkgRunner::ConditionalYarnOrNpm)
        }
        "$(shell command -v pnpm >/dev/null 2>&1 && echo pnpm || echo npm run)" => {
            Some(SafeMakePkgRunner::ConditionalPnpmOrNpmRun)
        }
        "$(shell command -v pnpm >/dev/null 2>&1 && echo pnpm || echo npm)" => {
            Some(SafeMakePkgRunner::ConditionalPnpmOrNpm)
        }
        _ => None,
    }
}

enum MakeVarAssignKind<'a> {
    Simple { name: &'a str, rhs: &'a str },
    Invalidate { name: &'a str },
}

fn parse_make_var_assignment_kind(no_comment: &str) -> Option<MakeVarAssignKind<'_>> {
    let bytes = no_comment.as_bytes();
    let mut best: Option<(usize, &str)> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let op = if no_comment[i..].starts_with(":::=") {
            Some(":::=")
        } else if no_comment[i..].starts_with("::=") {
            Some("::=")
        } else if no_comment[i..].starts_with(":=") {
            Some(":=")
        } else if no_comment[i..].starts_with("+=") {
            Some("+=")
        } else if no_comment[i..].starts_with("?=") {
            Some("?=")
        } else if no_comment[i..].starts_with("!=") {
            Some("!=")
        } else if bytes[i] == b'=' {
            Some("=")
        } else {
            None
        };
        if let Some(op_str) = op {
            best = Some((i, op_str));
            break;
        }
        i += 1;
    }
    let (pos, op) = best?;
    let lhs = &no_comment[..pos];
    if op == "=" && lhs.contains(':') {
        return None;
    }
    let name = lhs.trim();
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return None;
    }
    let rhs = no_comment[pos + op.len()..].trim();
    match op {
        "+=" | "::=" | ":::=" | "!=" | "?=" => Some(MakeVarAssignKind::Invalidate { name }),
        ":=" | "=" => Some(MakeVarAssignKind::Simple { name, rhs }),
        _ => None,
    }
}

fn is_npm_lifecycle_shorthand(script: &str) -> bool {
    matches!(script, "test" | "start" | "stop" | "restart")
}

fn parse_node_pkg_script_tokens<'a, F: Fn(&str) -> bool>(
    tokens: &[&'a str],
    pkg_runner_vars: &BTreeMap<String, SafeMakePkgRunner>,
    safe_cwd: &Path,
    has_tool: &F,
) -> Option<(&'static str, &'a str)> {
    let first = *tokens.first()?;
    let runner = match first {
        "yarn" => ResolvedNodePkgRunner::Yarn,
        "pnpm" => ResolvedNodePkgRunner::Pnpm,
        "npm" => ResolvedNodePkgRunner::Npm,
        tok if (tok.starts_with("$(") && tok.ends_with(')'))
            || (tok.starts_with("${") && tok.ends_with('}')) =>
        {
            let var_name = &tok[2..tok.len() - 1];
            pkg_runner_vars.get(var_name)?.resolve(safe_cwd, has_tool)?
        }
        _ => return None,
    };
    let (mgr, script) = match (runner, &tokens[1..]) {
        (ResolvedNodePkgRunner::Yarn, [s] | ["run", s]) => ("yarn", *s),
        (ResolvedNodePkgRunner::Pnpm, [s] | ["run", s]) => ("pnpm", *s),
        (ResolvedNodePkgRunner::Npm, ["run", s]) => ("npm", *s),
        (ResolvedNodePkgRunner::Npm, [s]) if is_npm_lifecycle_shorthand(s) => ("npm", *s),
        (ResolvedNodePkgRunner::NpmRun, [s]) => ("npm", *s),
        _ => return None,
    };
    if !is_safe_node_script_name(script) || !package_json_has_real_script(safe_cwd, script) {
        return None;
    }
    Some((mgr, script))
}

fn unwrap_safe_make_node_script_command<F: Fn(&str) -> bool>(
    trimmed: &str,
    safe_cwd: &Path,
    has_tool: &F,
) -> Option<String> {
    const UNSAFE_MAKE_DIRECTIVES: &[&str] = &[
        "export",
        "unexport",
        ".EXPORT_ALL_VARIABLES",
        "include",
        "-include",
        "sinclude",
        "ifeq",
        "ifneq",
        "ifdef",
        "ifndef",
        "else",
        "endif",
        "define",
        "endef",
        "undefine",
        "override",
        "vpath",
        ".ONESHELL",
        ".SHELLFLAGS",
        ".RECIPEPREFIX",
        "SHELL",
    ];
    if !safe_cwd.join("package.json").is_file() {
        return None;
    }
    let (target, content) = extract_safe_make_target_and_read_makefile(trimmed, safe_cwd)?;
    let lines: Vec<&str> = content.lines().collect();
    let mut pkg_runner_vars: BTreeMap<String, SafeMakePkgRunner> = BTreeMap::new();
    let mut found_idx: Option<usize> = None;
    let mut prev_line_continued = false;
    for (idx, raw_line) in lines.iter().enumerate() {
        if raw_line.starts_with('\t') {
            prev_line_continued = raw_line.trim_end().ends_with('\\');
            continue;
        }
        let no_comment = raw_line.split('#').next().unwrap_or("").trim();
        if no_comment.is_empty() {
            prev_line_continued = raw_line.trim_end().ends_with('\\');
            continue;
        }
        let leading = no_comment
            .split(|c: char| c.is_whitespace() || matches!(c, ':' | '=' | '?' | '+' | '!'))
            .next()
            .unwrap_or("");
        if UNSAFE_MAKE_DIRECTIVES.contains(&leading) {
            return None;
        }
        // Fail closed on pattern-specific variable overrides (e.g. `%: PKG_RUN := npm`).
        if let Some((lhs, rhs)) = no_comment.split_once(':')
            && lhs.contains('%')
            && rhs.contains('=')
        {
            return None;
        }
        let line_continued = raw_line.trim_end().ends_with('\\');
        if !prev_line_continued && let Some(assign) = parse_make_var_assignment_kind(no_comment) {
            if line_continued {
                let name = match assign {
                    MakeVarAssignKind::Simple { name, .. }
                    | MakeVarAssignKind::Invalidate { name } => name,
                };
                pkg_runner_vars.remove(name);
            } else {
                match assign {
                    MakeVarAssignKind::Simple { name, rhs } => {
                        if let Some(runner) = parse_safe_make_pkg_runner_rhs(rhs) {
                            pkg_runner_vars.insert(name.to_string(), runner);
                        } else {
                            pkg_runner_vars.remove(name);
                        }
                    }
                    MakeVarAssignKind::Invalidate { name } => {
                        pkg_runner_vars.remove(name);
                    }
                }
            }
            prev_line_continued = line_continued;
            continue;
        }
        if let Some((lhs, rhs)) = no_comment.split_once(':')
            && !rhs.starts_with('=')
            && !rhs.starts_with(":=")
        {
            let lhs_targets: Vec<&str> = lhs.split_whitespace().collect();
            if lhs_targets.contains(&target.as_str()) {
                if prev_line_continued
                    || lhs_targets.len() != 1
                    || !rhs.trim().is_empty()
                    || found_idx.is_some()
                {
                    return None;
                }
                found_idx = Some(idx);
            }
        }
        prev_line_continued = line_continued;
    }
    let start_idx = found_idx?;
    let mut exec_cmds = Vec::new();
    for line in &lines[start_idx + 1..] {
        if let Some(recipe) = line.strip_prefix('\t') {
            let r_trim = recipe.trim();
            if r_trim.is_empty() || r_trim.starts_with('#') {
                continue;
            }
            if r_trim.ends_with('\\')
                || r_trim.contains("&&")
                || r_trim.contains("||")
                || r_trim.contains(';')
                || r_trim.contains('|')
                || r_trim.contains('`')
                || r_trim.contains('>')
                || r_trim.contains('<')
            {
                return None;
            }
            let stripped = r_trim.strip_prefix('@').unwrap_or(r_trim).trim();
            if stripped.starts_with('-') {
                return None;
            }
            if stripped == "echo" || stripped.starts_with("echo ") {
                continue;
            }
            exec_cmds.push(stripped.to_string());
        } else {
            let t = line.trim();
            if t.is_empty() || t.starts_with('#') {
                continue;
            }
            break;
        }
    }
    if exec_cmds.len() != 1 {
        return None;
    }
    let candidate = exec_cmds.remove(0);
    let tokens: Vec<&str> = candidate.split_whitespace().collect();
    if tokens.iter().skip(1).any(|t| t.contains('$')) {
        return None;
    }
    let (mgr, script) =
        parse_node_pkg_script_tokens(&tokens, &pkg_runner_vars, safe_cwd, has_tool)?;
    Some(format!("__tf_node_pkg__:{mgr}:{script}"))
}

fn canonicalize_builtin_node_pkg_script<F: Fn(&str) -> bool>(
    trimmed: &str,
    safe_cwd: &Path,
    has_tool: &F,
) -> Option<String> {
    if trimmed.starts_with("node -e ")
        && trimmed.contains("require('fs').existsSync")
        && trimmed.contains("spawnSync")
        && trimmed.contains("pnpm-lock.yaml")
        && trimmed.contains("yarn.lock")
    {
        if trimmed.contains("q(p,['test']") && package_json_has_real_script(safe_cwd, "test") {
            return Some(format!(
                "__tf_node_pkg__:{}:test",
                detect_node_pkg_manager(safe_cwd)
            ));
        }
        if trimmed.contains("['run','build']:['build']")
            && package_json_has_real_script(safe_cwd, "build")
        {
            return Some(format!(
                "__tf_node_pkg__:{}:build",
                detect_node_pkg_manager(safe_cwd)
            ));
        }
        return None;
    }
    if has_shell_metachar_or_quote(trimmed) {
        return None;
    }
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let empty_vars = BTreeMap::new();
    let (mgr, script) = parse_node_pkg_script_tokens(&tokens, &empty_vars, safe_cwd, has_tool)?;
    Some(format!("__tf_node_pkg__:{mgr}:{script}"))
}

fn has_shell_metachar_or_quote(s: &str) -> bool {
    s.contains("&&")
        || s.contains("||")
        || s.contains('|')
        || s.contains(';')
        || s.contains('`')
        || s.contains("$(")
        || s.contains('>')
        || s.contains('<')
        || s.contains('\'')
        || s.contains('"')
}

fn is_make_wrapper_command(command: &str) -> bool {
    for tok in command.split_whitespace() {
        if tok == "env" || is_shell_env_assignment(tok) {
            continue;
        }
        return tok == "make";
    }
    false
}

fn canonicalize_guard_command_for_dedup_with_tool_probe<F: Fn(&str) -> bool>(
    command: &str,
    safe_cwd: &Path,
    has_tool: &F,
) -> String {
    let trimmed = command.trim();
    if let Some(node_cmd) = canonicalize_builtin_node_pkg_script(trimmed, safe_cwd, has_tool) {
        return node_cmd;
    }
    if let Some(go_cmd) = unwrap_safe_make_go_test_command(trimmed, safe_cwd) {
        return go_cmd.split_whitespace().collect::<Vec<_>>().join(" ");
    }
    if let Some(node_cmd) = unwrap_safe_make_node_script_command(trimmed, safe_cwd, has_tool) {
        return node_cmd;
    }
    if !has_shell_metachar_or_quote(trimmed) {
        let tokens: Vec<&str> = trimmed.split_whitespace().collect();
        if let ["make", "--no-print-directory", target] = tokens.as_slice()
            && !target.is_empty()
            && target
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return format!("make {target}");
        }
        return tokens.join(" ");
    }
    trimmed.to_string()
}

fn is_heavy_guard_segment(segment: &str) -> bool {
    let tokens: Vec<&str> = segment.split_whitespace().collect();
    let mut i = 0usize;
    while i < tokens.len() {
        let tok = tokens[i];
        if tok == "env" || is_shell_env_assignment(tok) {
            i += 1;
            continue;
        }
        break;
    }
    let Some(exe) = tokens.get(i).copied() else {
        return false;
    };
    let rest = &tokens[i + 1..];
    match exe {
        "go" => matches!(rest.first().copied(), Some("test" | "build")),
        "cargo" => {
            let sub = rest.iter().copied().find(|t| !t.starts_with('+'));
            matches!(sub, Some("test" | "clippy" | "build" | "check" | "bench"))
        }
        "make" => {
            let mut idx = 0usize;
            let mut target = None;
            while idx < rest.len() {
                let tok = rest[idx];
                if matches!(
                    tok,
                    "-C" | "--directory"
                        | "-f"
                        | "--file"
                        | "--makefile"
                        | "-I"
                        | "--include-dir"
                        | "-j"
                        | "--jobs"
                        | "-l"
                        | "--load-average"
                        | "-o"
                        | "--old-file"
                        | "-W"
                        | "--what-if"
                ) {
                    idx += 2;
                    continue;
                }
                if tok.starts_with('-') {
                    idx += 1;
                    continue;
                }
                target = Some(tok);
                break;
            }
            matches!(
                target,
                Some("test" | "build" | "check" | "unit-test" | "e2e" | "ci")
            )
        }
        "vitest" | "jest" | "playwright" | "cypress" | "pytest" | "mocha" => true,
        "npx" | "bunx" => {
            let tool = rest.iter().copied().find(|t| !t.starts_with('-'));
            matches!(
                tool,
                Some("vitest" | "jest" | "playwright" | "cypress" | "mocha")
            )
        }
        "npm" | "yarn" | "pnpm" | "bun" => match rest {
            ["test" | "build", ..] => true,
            ["run", sub, ..] => matches!(*sub, "test" | "build" | "e2e"),
            ["exec" | "dlx", tail @ ..] => {
                let tool = tail.iter().copied().find(|t| !t.starts_with('-'));
                matches!(
                    tool,
                    Some("vitest" | "jest" | "playwright" | "cypress" | "mocha")
                )
            }
            _ => false,
        },
        "mvn" | "gradle" => rest
            .iter()
            .any(|t| matches!(*t, "test" | "check" | "verify")),
        _ => false,
    }
}

fn split_shell_segments_quote_aware(cmd: &str) -> Vec<&str> {
    let mut segments = Vec::new();
    let bytes = cmd.as_bytes();
    let mut cur_start = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if escaped {
            escaped = false;
            i += 1;
            continue;
        }
        if in_double && b == b'\\' {
            escaped = true;
            i += 1;
            continue;
        }
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double {
            if b == b';' {
                let seg = cmd[cur_start..i].trim();
                if !seg.is_empty() {
                    segments.push(seg);
                }
                cur_start = i + 1;
                i += 1;
                continue;
            }
            if b == b'|' {
                let seg = cmd[cur_start..i].trim();
                if !seg.is_empty() {
                    segments.push(seg);
                }
                i += if i + 1 < bytes.len() && bytes[i + 1] == b'|' {
                    2
                } else {
                    1
                };
                cur_start = i;
                continue;
            }
            if b == b'&' && i + 1 < bytes.len() && bytes[i + 1] == b'&' {
                let seg = cmd[cur_start..i].trim();
                if !seg.is_empty() {
                    segments.push(seg);
                }
                i += 2;
                cur_start = i;
                continue;
            }
        }
        i += 1;
    }
    let tail = cmd[cur_start..].trim();
    if !tail.is_empty() {
        segments.push(tail);
    }
    segments
}

fn is_heavy_guard_command(command: &str, canonical_command: &str) -> bool {
    if let Some(rest) = canonical_command.strip_prefix("__tf_node_pkg__:") {
        if let Some((_, script)) = rest.split_once(':') {
            let low = script.to_ascii_lowercase();
            return low == "test"
                || low == "build"
                || low == "e2e"
                || low.starts_with("test:")
                || low.starts_with("build:");
        }
    }
    let check_cmd =
        if canonical_command != command.trim() && !canonical_command.starts_with("__tf_") {
            canonical_command
        } else {
            command
        };
    for seg in split_shell_segments_quote_aware(check_cmd) {
        if is_heavy_guard_segment(seg) {
            return true;
        }
    }
    false
}

fn extract_go_mod_flag(command: &str) -> Option<String> {
    let tokens: Vec<&str> = command.split_whitespace().collect();
    let mut i = 0usize;
    while i < tokens.len() && is_shell_env_assignment(tokens[i]) {
        i += 1;
    }
    if tokens.get(i) == Some(&"go") && tokens.get(i + 1) == Some(&"test") {
        i += 2;
    }
    let end = tokens.len().saturating_sub(1);
    while i < end {
        let tok = tokens[i];
        let norm = if tok.starts_with("--") {
            &tok[1..]
        } else {
            tok
        };
        if let Some(val) = norm.strip_prefix("-mod=") {
            if !val.is_empty() {
                return Some(val.to_string());
            }
        } else if norm == "-mod"
            && i + 1 < end
            && let Some(next) = tokens.get(i + 1)
            && !next.starts_with('-')
        {
            return Some((*next).to_string());
        }
        i += 1;
    }
    None
}

fn is_safe_non_go_doc_file_for_go_scoping(rel: &str, safe_cwd: &Path) -> bool {
    let normalized = rel.trim().replace('\\', "/");
    let normalized = normalized.strip_prefix("./").unwrap_or(&normalized);
    if normalized.is_empty()
        || normalized.starts_with('/')
        || normalized
            .split('/')
            .any(|s| s.is_empty() || s == "." || s == "..")
    {
        return false;
    }
    let low = normalized.to_ascii_lowercase();
    let is_pure_doc = if let Some(rest) = low
        .strip_prefix("docs/")
        .or_else(|| low.strip_prefix("doc/"))
    {
        !rest.is_empty()
            && (rest.ends_with(".md") || rest.ends_with(".markdown") || rest.ends_with(".txt"))
    } else if !low.contains('/') {
        matches!(
            low.as_str(),
            "readme.md"
                | "changelog.md"
                | "agents.md"
                | "claude.md"
                | "license"
                | "license.md"
                | "notice"
                | "notice.md"
        )
    } else {
        false
    };
    if !is_pure_doc {
        return false;
    }
    // Sound //go:embed check: Go embed patterns cannot use `..`, so only .go files
    // in the doc's parent directory or its ancestors up to safe_cwd can embed it.
    let parent_rel = normalized.rsplit_once('/').map(|(p, _)| p).unwrap_or("");
    let mut cur_rel = Some(parent_rel);
    while let Some(r) = cur_rel {
        let dir = if r.is_empty() {
            safe_cwd.to_path_buf()
        } else {
            safe_cwd.join(r)
        };
        match std::fs::symlink_metadata(&dir) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return false,
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                    return false;
                }
                let Ok(entries) = std::fs::read_dir(&dir) else {
                    return false;
                };
                for ent in entries {
                    let Ok(ent) = ent else {
                        return false;
                    };
                    let name = ent.file_name();
                    if !name.to_string_lossy().to_ascii_lowercase().ends_with(".go") {
                        continue;
                    }
                    let Ok(ft) = ent.file_type() else {
                        return false;
                    };
                    if ft.is_symlink() {
                        return false;
                    }
                    if !ft.is_file() {
                        continue;
                    }
                    let Ok(content) = std::fs::read_to_string(ent.path()) else {
                        return false;
                    };
                    if content.contains("//go:embed") {
                        return false;
                    }
                }
            }
        }
        cur_rel = if r.is_empty() {
            None
        } else {
            Some(r.rsplit_once('/').map(|(p, _)| p).unwrap_or(""))
        };
    }
    true
}

async fn try_scope_go_module_test_with_pre_head(
    rule: &EffectiveGuardRule,
    safe_cwd: &Path,
    changed_files: &[String],
    manual_run: bool,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> CargoLibScopeDecision {
    if manual_run || changed_files.is_empty() {
        return CargoLibScopeDecision::FullWorkspace;
    }
    if cancel_rx.is_some_and(|rx| *rx.borrow()) {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let trimmed = rule.command.trim();
    let effective_go_cmd = if is_safe_go_test_scope_command(trimmed) {
        trimmed.to_string()
    } else if let Some(unwrapped) = unwrap_safe_make_go_test_command(trimmed, safe_cwd) {
        unwrapped
    } else {
        return CargoLibScopeDecision::FullWorkspace;
    };
    if !safe_cwd.join("go.mod").is_file() {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let mut changed_dirs: BTreeSet<String> = BTreeSet::new();
    for raw in changed_files {
        let rel = raw.trim().replace('\\', "/");
        if rel.is_empty() {
            continue;
        }
        let low = rel.to_ascii_lowercase();
        if !low.ends_with(".go") || low.ends_with("go.mod") || low.ends_with("go.sum") {
            if !low.ends_with("go.mod")
                && !low.ends_with("go.sum")
                && is_safe_non_go_doc_file_for_go_scoping(&rel, safe_cwd)
            {
                continue;
            }
            return CargoLibScopeDecision::FullWorkspace;
        }
        let dir = match rel.rsplit_once('/') {
            Some((parent, _)) => format!("./{parent}"),
            None => ".".to_string(),
        };
        changed_dirs.insert(dir);
    }
    if changed_dirs.is_empty() {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let mut cmd = tokio::process::Command::new("go");
    cmd.current_dir(safe_cwd);
    for (k, v) in extract_go_test_leading_envs(&effective_go_cmd) {
        cmd.env(k, v);
    }
    cmd.arg("list");
    if let Some(mod_mode) = extract_go_mod_flag(&effective_go_cmd) {
        cmd.arg(format!("-mod={mod_mode}"));
    }
    cmd.args([
        "-f",
        "{{.Dir}}|{{.ImportPath}}|{{join .Imports \",\"}}|{{join .TestImports \",\"}}|{{join .XTestImports \",\"}}",
        "./...",
    ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let out_res = match cancel_rx.cloned() {
        rx_opt @ Some(_) => {
            let mut cancel_opt = rx_opt;
            tokio::select! {
                _ = wait_for_guard_cancel(&mut cancel_opt) => return CargoLibScopeDecision::FullWorkspace,
                res = tokio::time::timeout(Duration::from_secs(10), cmd.output()) => res,
            }
        }
        None => tokio::time::timeout(Duration::from_secs(10), cmd.output()).await,
    };
    let Ok(Ok(out)) = out_res else {
        return CargoLibScopeDecision::FullWorkspace;
    };
    if !out.status.success() {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut total_pkgs = 0usize;
    let mut pkg_by_import: BTreeMap<String, String> = BTreeMap::new();
    let mut rev_deps: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut seed_imports: BTreeSet<String> = BTreeSet::new();
    let mut matched_changed_dirs: BTreeSet<String> = BTreeSet::new();
    let canon_cwd = std::fs::canonicalize(safe_cwd).unwrap_or_else(|_| safe_cwd.to_path_buf());
    for line in stdout.lines() {
        let parts: Vec<&str> = line.splitn(5, '|').collect();
        if parts.len() != 5 {
            continue;
        }
        total_pkgs += 1;
        let dir_path = Path::new(parts[0]);
        let rel_dir = dir_path
            .strip_prefix(&canon_cwd)
            .or_else(|_| dir_path.strip_prefix(safe_cwd))
            .map(|p| {
                let s = p.to_string_lossy().replace('\\', "/");
                if s.is_empty() {
                    ".".to_string()
                } else {
                    format!("./{s}")
                }
            })
            .unwrap_or_default();
        if rel_dir.is_empty() {
            continue;
        }
        let imp_path = parts[1].trim().to_string();
        pkg_by_import.insert(imp_path.clone(), rel_dir.clone());
        if changed_dirs.contains(&rel_dir) {
            matched_changed_dirs.insert(rel_dir.clone());
            seed_imports.insert(imp_path.clone());
        }
        for dep_list in [parts[2], parts[3], parts[4]] {
            for dep in dep_list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                rev_deps
                    .entry(dep.to_string())
                    .or_default()
                    .insert(imp_path.clone());
            }
        }
    }
    if total_pkgs == 0 || seed_imports.is_empty() || matched_changed_dirs != changed_dirs {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let mut impacted: BTreeSet<String> = seed_imports.clone();
    let mut queue: VecDeque<String> = seed_imports.into_iter().collect();
    while let Some(cur) = queue.pop_front() {
        if let Some(parents) = rev_deps.get(&cur) {
            for p in parents {
                if pkg_by_import.contains_key(p) && impacted.insert(p.clone()) {
                    queue.push_back(p.clone());
                }
            }
        }
    }
    if impacted.len() > 32 || impacted.len().saturating_mul(100) >= total_pkgs.saturating_mul(60) {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let mut target_dirs: BTreeSet<String> = BTreeSet::new();
    for imp in &impacted {
        if let Some(d) = pkg_by_import.get(imp) {
            target_dirs.insert(d.clone());
        }
    }
    if target_dirs.is_empty() {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let prefix = effective_go_cmd
        .strip_suffix("./...")
        .unwrap_or("go test ")
        .trim_end();
    let pkg_args: Vec<String> = target_dirs.into_iter().collect();
    CargoLibScopeDecision::Scoped {
        command: format!("{prefix} {}", pkg_args.join(" ")),
        scope_note: format!("scoped {}/{} Go pkgs", pkg_args.len(), total_pkgs),
    }
}

fn guard_result_cache() -> &'static Mutex<BTreeMap<GuardResultCacheKey, GuardResultCacheEntry>> {
    static CACHE: OnceLock<Mutex<BTreeMap<GuardResultCacheKey, GuardResultCacheEntry>>> =
        OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

#[cfg(test)]
pub(crate) fn clear_guard_result_cache() {
    if let Ok(mut g) = guard_result_cache().lock() {
        g.clear();
    }
}

fn hex_encode_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn compute_guard_tree_fingerprint_sync(safe_cwd: &Path) -> Option<String> {
    let canon_cwd =
        crate::runtime_resources::strip_win_verbatim(&std::fs::canonicalize(safe_cwd).ok()?);
    let toplevel_raw = run_git_readonly_sync(&canon_cwd, &["rev-parse", "--show-toplevel"])?;
    let canon_top = crate::runtime_resources::strip_win_verbatim(
        &std::fs::canonicalize(toplevel_raw.trim()).ok()?,
    );
    let rel_sub = canon_cwd.strip_prefix(&canon_top).ok()?;
    let head_raw = run_git_readonly_sync(&canon_top, &["rev-parse", "--verify", "HEAD"])?;
    let staged_raw = run_git_readonly_sync(&canon_top, &["diff", "--cached", "--raw", "-z"])?;
    let status_raw =
        run_git_readonly_sync(&canon_top, &["status", "--porcelain=v1", "-uall", "-z"])?;

    let mut hasher = Sha256::new();
    hasher.update(b"tf-guard-fp-v1\0");
    hasher.update(canon_top.to_string_lossy().as_bytes());
    hasher.update(b"\0");
    hasher.update(rel_sub.to_string_lossy().as_bytes());
    hasher.update(b"\0");
    hasher.update(head_raw.trim().as_bytes());
    hasher.update(b"\0STAGED\0");
    hasher.update(staged_raw.as_bytes());
    hasher.update(b"\0STATUS\0");
    hasher.update(status_raw.as_bytes());
    hasher.update(b"\0FILES\0");

    let mut dirty_paths = BTreeSet::new();
    let mut iter = status_raw.split('\0');
    while let Some(rec) = iter.next() {
        if rec.len() < 4 || !rec.is_char_boundary(3) || rec.as_bytes()[2] != b' ' {
            continue;
        }
        let status_xy = &rec[..2];
        let path = rec[3..].to_string();
        if (status_xy.starts_with('R') || status_xy.starts_with('C'))
            && let Some(orig) = iter.next()
        {
            dirty_paths.insert(orig.to_string());
        }
        dirty_paths.insert(path);
        if dirty_paths.len() > GUARD_FINGERPRINT_MAX_FILES {
            return None;
        }
    }

    let mut total_bytes = 0u64;
    for rel in dirty_paths {
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        let full = canon_top.join(&rel);
        match std::fs::symlink_metadata(&full) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                hasher.update(b"DELETED\0");
            }
            Err(_) => return None,
            Ok(meta) => {
                let ft = meta.file_type();
                if ft.is_symlink() {
                    let target = std::fs::read_link(&full).ok()?;
                    hasher.update(b"SYMLINK\0");
                    hasher.update(target.to_string_lossy().as_bytes());
                    hasher.update(b"\0");
                } else if ft.is_file() {
                    let len = meta.len();
                    total_bytes = total_bytes.checked_add(len)?;
                    if total_bytes > GUARD_FINGERPRINT_MAX_TOTAL_BYTES {
                        return None;
                    }
                    let mut file = std::fs::File::open(&full).ok()?;
                    let mut file_hasher = Sha256::new();
                    std::io::copy(&mut file, &mut file_hasher).ok()?;
                    hasher.update(b"FILE\0");
                    hasher.update(file_hasher.finalize());
                    hasher.update(b"\0");
                } else {
                    return None;
                }
            }
        }
    }

    Some(hex_encode_lower(&hasher.finalize()))
}

async fn compute_guard_tree_fingerprint(safe_cwd: &Path) -> Option<String> {
    let dir = safe_cwd.to_path_buf();
    tokio::task::spawn_blocking(move || compute_guard_tree_fingerprint_sync(&dir))
        .await
        .ok()
        .flatten()
}

#[cfg(test)]
fn try_scope_cargo_workspace_lib_test(
    rule: &EffectiveGuardRule,
    safe_cwd: &Path,
    all_matched_files: &[String],
    manual_run: bool,
) -> CargoLibScopeDecision {
    try_scope_cargo_workspace_lib_test_with_pre_head(
        rule,
        safe_cwd,
        all_matched_files,
        manual_run,
        None,
    )
}

fn try_scope_cargo_workspace_lib_test_with_pre_head(
    rule: &EffectiveGuardRule,
    safe_cwd: &Path,
    all_matched_files: &[String],
    manual_run: bool,
    pre_head: Option<&str>,
) -> CargoLibScopeDecision {
    if manual_run || rule.enforcement != GuardEnforcementMode::Advisory {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let cmd = rule.command.trim();
    if ["&&", "||", ";", "|", "$", "`", "\n", "\r"]
        .iter()
        .any(|tok| cmd.contains(tok))
    {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let tokens: Vec<&str> = cmd.split_whitespace().collect();
    if tokens.len() < 4 || tokens[0] != "cargo" || tokens[1] != "test" {
        return CargoLibScopeDecision::FullWorkspace;
    }
    let arg_end = tokens
        .iter()
        .position(|t| *t == "--")
        .unwrap_or(tokens.len());
    let arg_slice = &tokens[..arg_end];
    let Some(ws_flag_pos) = arg_slice.iter().position(|t| *t == "--workspace") else {
        return CargoLibScopeDecision::FullWorkspace;
    };
    if !arg_slice.contains(&"--lib")
        || arg_slice.iter().any(|t| {
            *t == "-p" || *t == "--package" || t.starts_with("-p=") || t.starts_with("--package=")
        })
    {
        return CargoLibScopeDecision::FullWorkspace;
    }
    if all_matched_files.is_empty() {
        return CargoLibScopeDecision::FullWorkspace;
    }

    let root_toml_path = safe_cwd.join("Cargo.toml");
    let Ok(root_toml) = std::fs::read_to_string(&root_toml_path) else {
        return CargoLibScopeDecision::FullWorkspace;
    };
    let Some(member_paths) = parse_workspace_members_from_cargo_toml(&root_toml) else {
        return CargoLibScopeDecision::FullWorkspace;
    };

    let mut members = Vec::with_capacity(member_paths.len());
    for mp in member_paths {
        let norm_mp = mp
            .trim()
            .replace('\\', "/")
            .trim_start_matches("./")
            .trim_end_matches('/')
            .to_string();
        if norm_mp.is_empty() || norm_mp.contains("..") {
            return CargoLibScopeDecision::FullWorkspace;
        }
        let mdir = safe_cwd.join(&norm_mp);
        let Some(info) = parse_member_cargo_toml(&norm_mp, &mdir) else {
            return CargoLibScopeDecision::FullWorkspace;
        };
        members.push(info);
    }

    let member_by_name: BTreeMap<String, bool> = members
        .iter()
        .map(|m| (m.name.clone(), m.has_lib))
        .collect();
    let member_lib_name_by_pkg: BTreeMap<String, String> = members
        .iter()
        .map(|m| (m.name.clone(), m.lib_name.clone()))
        .collect();
    let total_lib_crates = member_by_name.values().filter(|v| **v).count();
    if total_lib_crates == 0 {
        return CargoLibScopeDecision::FullWorkspace;
    }

    let mut reverse_deps: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for m in &members {
        for dep in &m.normal_deps {
            if member_by_name.contains_key(dep) && dep != &m.name {
                reverse_deps
                    .entry(dep.clone())
                    .or_default()
                    .push(m.name.clone());
            }
        }
        if m.has_lib {
            let mdir = safe_cwd.join(&m.rel_dir);
            for dev_dep in &m.dev_deps {
                let Some(target_lib_name) = member_lib_name_by_pkg.get(&dev_dep.package_name)
                else {
                    continue;
                };
                if dev_dep.package_name == m.name {
                    continue;
                }
                let default_pkg_ident = dev_dep.package_name.replace('-', "_");
                let idents: Vec<&str> = match dev_dep.alias_ident.as_deref() {
                    Some(alias) if alias == default_pkg_ident && target_lib_name != alias => {
                        vec![alias, target_lib_name.as_str()]
                    }
                    Some(alias) => vec![alias],
                    None => vec![target_lib_name.as_str()],
                };
                if dev_dep_referenced_in_lib_src(&mdir, m.lib_path_outside_src, &idents) {
                    reverse_deps
                        .entry(dev_dep.package_name.clone())
                        .or_default()
                        .push(m.name.clone());
                }
            }
        }
    }

    let mut directly_touched = BTreeSet::new();
    let mut embed_index: Option<WorkspaceEmbedIndex> = None;
    let mut saw_safe_external = false;
    let mut cargo_bump_ok: Option<bool> = None;
    for raw_file in all_matched_files {
        let norm_file = raw_file
            .trim()
            .replace('\\', "/")
            .trim_start_matches("./")
            .to_string();
        if is_cargo_manifest_file(&norm_file) {
            let is_bump_only = *cargo_bump_ok.get_or_insert_with(|| {
                verify_repo_cargo_version_bump_only_sync(safe_cwd, pre_head)
            });
            if is_bump_only {
                saw_safe_external = true;
                continue;
            }
        }
        let best_member = members
            .iter()
            .filter(|m| {
                norm_file == m.rel_dir
                    || norm_file
                        .strip_prefix(&m.rel_dir)
                        .is_some_and(|rest| rest.starts_with('/'))
            })
            .max_by_key(|m| m.rel_dir.len());
        let Some(member) = best_member else {
            if is_immediate_fail_closed_external_file(&norm_file) {
                return CargoLibScopeDecision::FullWorkspace;
            }
            let idx =
                embed_index.get_or_insert_with(|| build_workspace_embed_index(safe_cwd, &members));
            if idx.scan_overflow {
                return CargoLibScopeDecision::FullWorkspace;
            }
            if let Some(owners) = idx.by_path.get(&norm_file) {
                if !idx.opaque_embed_members.is_empty() {
                    return CargoLibScopeDecision::FullWorkspace;
                }
                for owner in owners {
                    directly_touched.insert(owner.clone());
                }
                continue;
            }
            if idx.opaque_embed_members.is_empty() && is_safe_non_rust_external_file(&norm_file) {
                saw_safe_external = true;
                continue;
            }
            return CargoLibScopeDecision::FullWorkspace;
        };
        let sub = norm_file
            .strip_prefix(&member.rel_dir)
            .and_then(|s| s.strip_prefix('/'))
            .unwrap_or("");
        if sub.starts_with("tests/") || sub.starts_with("benches/") || sub.starts_with("examples/")
        {
            continue;
        }
        directly_touched.insert(member.name.clone());
    }

    if directly_touched.is_empty() {
        let reason = if saw_safe_external {
            "only non-lib/external safe files or integration tests changed; no lib target affected"
        } else {
            "only integration tests/examples/benches changed; no lib target affected"
        };
        return CargoLibScopeDecision::Skip(reason.to_string());
    }

    let mut affected = BTreeSet::new();
    let mut queue = VecDeque::new();
    for name in directly_touched {
        if affected.insert(name.clone()) {
            queue.push_back(name);
        }
    }
    while let Some(cur) = queue.pop_front() {
        if let Some(deps) = reverse_deps.get(&cur) {
            for dependent in deps {
                if affected.insert(dependent.clone()) {
                    queue.push_back(dependent.clone());
                }
            }
        }
    }

    let affected_libs: Vec<String> = affected
        .into_iter()
        .filter(|name| member_by_name.get(name).copied().unwrap_or(false))
        .collect();
    if affected_libs.is_empty() {
        return CargoLibScopeDecision::Skip(
            "only binary crate(s) touched; no lib target affected".to_string(),
        );
    }
    if affected_libs.len() >= total_lib_crates {
        return CargoLibScopeDecision::FullWorkspace;
    }

    let mut new_tokens: Vec<String> = Vec::with_capacity(tokens.len() + affected_libs.len() * 2);
    for (idx, tok) in tokens.iter().enumerate() {
        if idx == ws_flag_pos {
            for pkg in &affected_libs {
                new_tokens.push("-p".to_string());
                new_tokens.push(pkg.clone());
            }
        } else {
            new_tokens.push((*tok).to_string());
        }
    }
    CargoLibScopeDecision::Scoped {
        command: new_tokens.join(" "),
        scope_note: format!("scoped: {}", affected_libs.join(", ")),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GuardLaneKind {
    CargoFmtCheck,
    Cargo,
    GoFmtCheck,
    Go,
    Node,
    NodeReadOnlyScan,
    Serial,
}

impl GuardLaneKind {
    fn as_prefix(self) -> &'static str {
        match self {
            Self::CargoFmtCheck => "cargo-fmt-check",
            Self::Cargo => "cargo",
            Self::GoFmtCheck => "go-fmt-check",
            Self::Go => "go",
            Self::Node => "node",
            Self::NodeReadOnlyScan => "node-ro-scan",
            Self::Serial => "serial",
        }
    }
}

enum SegmentExec {
    PureEnvAssignment,
    Command {
        exe: String,
        rest_tokens: Vec<String>,
    },
    Unknown,
}

fn is_shell_env_assignment(tok: &str) -> bool {
    let Some((name, _val)) = tok.split_once('=') else {
        return false;
    };
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn split_shell_words_simple(segment: &str) -> Option<Vec<String>> {
    let mut words = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut has_token = false;

    for ch in segment.chars() {
        if escaped {
            cur.push(ch);
            escaped = false;
            has_token = true;
            continue;
        }
        if in_double && ch == '\\' {
            escaped = true;
            has_token = true;
            continue;
        }
        if ch == '\'' && !in_double {
            in_single = !in_single;
            has_token = true;
            continue;
        }
        if ch == '"' && !in_single {
            in_double = !in_double;
            has_token = true;
            continue;
        }
        if !in_single && !in_double && ch.is_ascii_whitespace() {
            if has_token {
                words.push(std::mem::take(&mut cur));
                has_token = false;
            }
            continue;
        }
        cur.push(ch);
        has_token = true;
    }
    if in_single || in_double {
        return None;
    }
    if has_token {
        words.push(cur);
    }
    Some(words)
}

fn classify_segment_executable(segment: &str) -> SegmentExec {
    let Some(words) = split_shell_words_simple(segment) else {
        return SegmentExec::Unknown;
    };
    if words.is_empty() {
        return SegmentExec::Unknown;
    }
    let mut idx = 0usize;
    let mut saw_env = false;
    while idx < words.len() {
        let tok = &words[idx];
        if tok == "export" {
            idx += 1;
            continue;
        }
        if is_shell_env_assignment(tok) {
            saw_env = true;
            idx += 1;
            continue;
        }
        break;
    }
    if idx >= words.len() {
        return if saw_env {
            SegmentExec::PureEnvAssignment
        } else {
            SegmentExec::Unknown
        };
    }
    let exe = words[idx].clone();
    let rest_tokens = words[idx + 1..].to_vec();
    SegmentExec::Command { exe, rest_tokens }
}

fn classify_guard_lane_kind(command: &str) -> GuardLaneKind {
    let cmd = command.trim();
    // Quote-aware scan: split top-level `&&` / `;` and fall back to serial lane
    // for unquoted complex shell operators (`||`, `|`, `` ` ``, `$(`, `>`, `<`, `(`, `)`, single `&`, newlines).
    let mut segments = Vec::new();
    let mut cur_start = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let bytes = cmd.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if escaped {
            escaped = false;
            i += 1;
            continue;
        }
        if in_double && b == b'\\' {
            escaped = true;
            i += 1;
            continue;
        }
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double {
            if matches!(b, b'|' | b'`' | b'>' | b'<' | b'(' | b')' | b'\n' | b'\r') {
                return GuardLaneKind::Serial;
            }
            if b == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'(' {
                return GuardLaneKind::Serial;
            }
            if b == b';' {
                let seg = cmd[cur_start..i].trim();
                if !seg.is_empty() {
                    segments.push(seg);
                }
                cur_start = i + 1;
                i += 1;
                continue;
            }
            if b == b'&' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'&' {
                    let seg = cmd[cur_start..i].trim();
                    if !seg.is_empty() {
                        segments.push(seg);
                    }
                    cur_start = i + 2;
                    i += 2;
                    continue;
                }
                return GuardLaneKind::Serial;
            }
        }
        i += 1;
    }
    if in_single || in_double {
        return GuardLaneKind::Serial;
    }
    let tail = cmd[cur_start..].trim();
    if !tail.is_empty() {
        segments.push(tail);
    }
    let mut cmd_segs: Vec<(String, Vec<String>)> = Vec::new();
    for seg in segments {
        match classify_segment_executable(seg) {
            SegmentExec::PureEnvAssignment => continue,
            SegmentExec::Command { exe, rest_tokens } => cmd_segs.push((exe, rest_tokens)),
            SegmentExec::Unknown => return GuardLaneKind::Serial,
        }
    }
    if cmd_segs.is_empty() {
        return GuardLaneKind::Serial;
    }
    if cmd_segs.len() == 1
        && cmd_segs[0].0 == "cargo"
        && cmd_segs[0].1.first().is_some_and(|s| s == "fmt")
        && cmd_segs[0].1.iter().any(|s| s == "--check")
    {
        return GuardLaneKind::CargoFmtCheck;
    }
    let is_js_tool = |e: &str| matches!(e, "node" | "npm" | "npx" | "pnpm" | "yarn" | "bun");
    if cmd_segs.iter().all(|(e, _)| is_js_tool(e)) {
        return GuardLaneKind::Node;
    }
    if cmd_segs.iter().all(|(e, _)| e == "cargo") {
        return GuardLaneKind::Cargo;
    }
    let is_readonly_gofmt = |args: &[String]| {
        let mut saw_check_flag = false;
        for a in args {
            if a == "--" {
                break;
            }
            if a.starts_with('-') && a.len() > 1 && !a.starts_with("--") {
                let flags = &a[1..];
                if flags.contains('w') {
                    return false;
                }
                if flags.contains('l') || flags.contains('d') {
                    saw_check_flag = true;
                }
            }
        }
        saw_check_flag
    };
    if cmd_segs.iter().all(|(e, args)| {
        (e == "gofmt" && is_readonly_gofmt(args))
            || (e == "go" && args.first().is_some_and(|s| s == "vet"))
    }) {
        return GuardLaneKind::GoFmtCheck;
    }
    if cmd_segs.iter().all(|(e, args)| {
        e == "go"
            && args
                .first()
                .is_some_and(|s| matches!(s.as_str(), "test" | "build" | "vet"))
    }) {
        return GuardLaneKind::Go;
    }
    GuardLaneKind::Serial
}

fn is_pure_node_syntax_check_command(command: &str) -> bool {
    let mut saw_check_cmd = false;
    for seg in split_shell_segments_quote_aware(command.trim()) {
        match classify_segment_executable(seg) {
            SegmentExec::PureEnvAssignment => continue,
            SegmentExec::Command { exe, rest_tokens } => {
                if exe != "node"
                    || rest_tokens.len() < 2
                    || rest_tokens.first().map(String::as_str) != Some("--check")
                    || rest_tokens
                        .iter()
                        .skip(1)
                        .any(|t| matches!(t.as_str(), "-e" | "--eval" | "-p" | "--print"))
                {
                    return false;
                }
                saw_check_cmd = true;
            }
            SegmentExec::Unknown => return false,
        }
    }
    saw_check_cmd
}

fn classify_guard_lane_kind_for_job(
    rule_id: &str,
    command: &str,
    canonical_command: &str,
) -> GuardLaneKind {
    let base = classify_guard_lane_kind(command);
    if base == GuardLaneKind::Node
        && !is_heavy_guard_command(command, canonical_command)
        && (rule_id == "fe-csp-inline-scan" || is_pure_node_syntax_check_command(command))
    {
        return GuardLaneKind::NodeReadOnlyScan;
    }
    base
}

#[cfg(test)]
fn classify_guard_lane(command: &str, safe_cwd: &Path) -> String {
    format!(
        "{}:{}",
        classify_guard_lane_kind(command).as_prefix(),
        safe_cwd.to_string_lossy()
    )
}

fn repo_matches_any_marker(repo_dir: &Path, markers: &[String]) -> bool {
    let norm = taskflow_proto::normalize_repo_marker_files(markers);
    norm.iter().any(|rel| {
        if rel.starts_with('/')
            || rel.contains('\\')
            || rel
                .split('/')
                .any(|seg| seg.is_empty() || seg == "." || seg == "..")
        {
            return false;
        }
        repo_dir.join(rel).exists()
    })
}

fn subrepo_has_file_matching_globset(sub_dir: &Path, globset: &GlobSet) -> bool {
    use std::collections::VecDeque;
    const MAX_ENTRIES: usize = 16384;
    const MAX_DEPTH: usize = 16;

    if !sub_dir.is_dir() {
        return false;
    }
    let mut queue = VecDeque::new();
    queue.push_back((sub_dir.to_path_buf(), 0usize));
    let mut visited_entries = 0usize;

    while let Some((dir, depth)) = queue.pop_front() {
        let Ok(read_dir) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in read_dir.flatten() {
            visited_entries += 1;
            if visited_entries > MAX_ENTRIES {
                return false;
            }
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_symlink() {
                continue;
            }
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            let path = entry.path();
            if ft.is_dir() {
                if name_str == ".git" || name_str == "target" || name_str == "node_modules" {
                    continue;
                }
                if depth < MAX_DEPTH {
                    queue.push_back((path, depth + 1));
                }
                continue;
            }
            let Ok(rel) = path.strip_prefix(sub_dir) else {
                continue;
            };
            let rel_slash = rel.to_string_lossy().replace('\\', "/");
            if globset.is_match(rel_slash.as_str()) {
                return true;
            }
        }
    }
    false
}

fn validate_data_store_for_guard<'a>(
    ctx: &'a GuardExecutionContext<'_>,
    globset: Option<&GlobSet>,
    scope_label: &str,
    mk_skip: &dyn Fn(GuardSkipReason, &str) -> Box<GuardRunEvidence>,
    mk_err: &dyn Fn(String) -> Box<GuardRunEvidence>,
) -> Result<(&'a Path, &'a ProcessDataStoreConfig), Box<GuardRunEvidence>> {
    let Some(ddir) = ctx.data_dir else {
        if globset.is_some() && !ctx.manual_run {
            return Err(mk_skip(
                GuardSkipReason::DataStoreUnavailable,
                "no data_dir configured",
            ));
        }
        return Err(mk_err(format!(
            "process_data_store is not configured for {scope_label} guard"
        )));
    };
    if !ddir.exists() {
        if globset.is_some() && !ctx.manual_run {
            return Err(mk_skip(
                GuardSkipReason::DataStoreUnavailable,
                "data_dir does not exist",
            ));
        }
        return Err(mk_err(format!(
            "data_dir '{}' does not exist",
            ddir.display()
        )));
    }
    let Some(cfg) = ctx.process_data_store.filter(|c| c.enabled) else {
        if globset.is_some() && !ctx.manual_run {
            return Err(mk_skip(
                GuardSkipReason::DataStoreUnavailable,
                "process_data_store is disabled",
            ));
        }
        return Err(mk_err("process_data_store is disabled".to_string()));
    };
    Ok((ddir, cfg))
}

fn resolve_rule_targets(
    rule: &EffectiveGuardRule,
    globset: Option<&GlobSet>,
    ctx: &GuardExecutionContext<'_>,
) -> Result<Vec<TargetInvocation>, Box<GuardRunEvidence>> {
    let mk_skip = |skip_reason: GuardSkipReason, reason: &str| {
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
            executed_at: guard_executed_at_now(),
            rule_fingerprint: Some(rule.spec_fingerprint()),
            skip_reason: Some(skip_reason),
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
            executed_at: guard_executed_at_now(),
            rule_fingerprint: Some(rule.spec_fingerprint()),
            skip_reason: None,
        })
    };

    if globset.is_some()
        && !ctx.manual_run
        && let Some(err_msg) = ctx.changed_files_error
    {
        return Err(mk_err(format!(
            "failed collecting changed files for glob guard: {err_msg}"
        )));
    }

    match rule.cwd_scope {
        GuardCwdScope::Workspace => {
            let all_matched: Vec<String> = match globset {
                None => ctx.ws_changed_files.to_vec(),
                Some(gs) => ctx
                    .ws_changed_files
                    .iter()
                    .filter(|p| gs.is_match(p.as_str()))
                    .cloned()
                    .collect(),
            };
            if globset.is_some() && all_matched.is_empty() && !ctx.manual_run {
                return Err(mk_skip(
                    GuardSkipReason::NoChangedFiles,
                    "no workspace files matched file_globs",
                ));
            }
            let matched = all_matched
                .iter()
                .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                .cloned()
                .collect();
            Ok(vec![TargetInvocation {
                cwd: ctx.workspace_dir.to_path_buf(),
                root: ctx.workspace_dir.to_path_buf(),
                repo_id: None,
                matched_files: matched,
                all_repo_changed_files: ctx.ws_changed_files.to_vec(),
                extra_env: BTreeMap::new(),
            }])
        }
        GuardCwdScope::DataRoot => {
            let (ddir, cfg) =
                validate_data_store_for_guard(ctx, globset, "DATA_ROOT", &mk_skip, &mk_err)?;
            let (all_matched, all_repo_changed_files): (Vec<String>, Vec<String>) =
                match cfg.layout_mode {
                    DataStoreLayoutMode::SingleRoot => {
                        if cfg.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                            return Err(mk_skip(
                                GuardSkipReason::ReadOnlyRepo,
                                "single-root data store is READ_ONLY_PULL",
                            ));
                        }
                        if !rule.repo_marker_files.is_empty()
                            && !repo_matches_any_marker(ddir, &rule.repo_marker_files)
                        {
                            return Err(mk_skip(
                                GuardSkipReason::MarkerMismatch,
                                "data repo does not match repo_marker_files",
                            ));
                        }
                        let all_repo: Vec<String> = ctx
                            .data_changed_files
                            .iter()
                            .map(|(_, p)| p.clone())
                            .collect();
                        let matched = match globset {
                            None => all_repo.clone(),
                            Some(gs) => all_repo
                                .iter()
                                .filter(|p| gs.is_match(p.as_str()))
                                .cloned()
                                .collect(),
                        };
                        (matched, all_repo)
                    }
                    DataStoreLayoutMode::MultiSubdir => {
                        let repos = cfg.effective_repos();
                        if !repos
                            .iter()
                            .any(|r| r.sync_policy != DataRepoSyncPolicy::ReadOnlyPull)
                        {
                            return Err(mk_skip(
                                GuardSkipReason::ReadOnlyRepo,
                                "all multi-subdir data repos are READ_ONLY_PULL",
                            ));
                        }
                        if !rule.repo_marker_files.is_empty()
                            && !repo_matches_any_marker(ddir, &rule.repo_marker_files)
                        {
                            return Err(mk_skip(
                                GuardSkipReason::MarkerMismatch,
                                "data root does not match repo_marker_files",
                            ));
                        }
                        // In MULTI_SUBDIR layout, DATA_ROOT runs in the top-level container directory (which has no
                        // sub-repo root files like Makefile/Cargo.toml), so globs must match container-relative paths
                        // (`<mount_path>/<rel>`) on writable repos only; repo-relative guards must use DATA_REPO.
                        let all_repo: Vec<String> = ctx
                            .data_changed_files
                            .iter()
                            .filter_map(|(rid_opt, rel)| {
                                let rid = rid_opt.as_deref()?;
                                let repo = repos.iter().find(|r| {
                                    r.sync_policy != DataRepoSyncPolicy::ReadOnlyPull
                                        && r.repo_id.eq_ignore_ascii_case(rid)
                                })?;
                                Some(format!("{}/{}", repo.effective_mount_path(), rel))
                            })
                            .collect();
                        let matched = match globset {
                            None => all_repo.clone(),
                            Some(gs) => all_repo
                                .iter()
                                .filter(|p| gs.is_match(p.as_str()))
                                .cloned()
                                .collect(),
                        };
                        (matched, all_repo)
                    }
                };
            if globset.is_some() && all_matched.is_empty() && !ctx.manual_run {
                return Err(mk_skip(
                    GuardSkipReason::NoChangedFiles,
                    "no data files matched file_globs",
                ));
            }
            let matched = all_matched
                .iter()
                .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                .cloned()
                .collect();
            Ok(vec![TargetInvocation {
                cwd: ddir.to_path_buf(),
                root: ddir.to_path_buf(),
                repo_id: None,
                matched_files: matched,
                all_repo_changed_files,
                extra_env: BTreeMap::new(),
            }])
        }
        GuardCwdScope::DataRepo => {
            let (ddir, cfg) =
                validate_data_store_for_guard(ctx, globset, "DATA_REPO", &mk_skip, &mk_err)?;
            if cfg.layout_mode == DataStoreLayoutMode::SingleRoot {
                if cfg.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                    return Err(mk_skip(
                        GuardSkipReason::ReadOnlyRepo,
                        "single-root data repo is READ_ONLY_PULL",
                    ));
                }
                if !rule.repo_marker_files.is_empty()
                    && !repo_matches_any_marker(ddir, &rule.repo_marker_files)
                {
                    return Err(mk_skip(
                        GuardSkipReason::MarkerMismatch,
                        "data repo does not match repo_marker_files",
                    ));
                }
                let all_repo_changed_files: Vec<String> = ctx
                    .data_changed_files
                    .iter()
                    .map(|(_, p)| p.clone())
                    .collect();
                let all_matched: Vec<String> = match globset {
                    None => all_repo_changed_files.clone(),
                    Some(gs) => all_repo_changed_files
                        .iter()
                        .filter(|p| gs.is_match(p.as_str()))
                        .cloned()
                        .collect(),
                };
                if globset.is_some() && all_matched.is_empty() && !ctx.manual_run {
                    return Err(mk_skip(
                        GuardSkipReason::NoChangedFiles,
                        "no single-root data files matched file_globs",
                    ));
                }
                let matched = all_matched
                    .iter()
                    .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                    .cloned()
                    .collect();
                let mut extra_env = BTreeMap::new();
                extra_env.insert(
                    "TASKFLOW_REPO_DIR".to_string(),
                    ddir.to_string_lossy().to_string(),
                );
                return Ok(vec![TargetInvocation {
                    cwd: ddir.to_path_buf(),
                    root: ddir.to_path_buf(),
                    repo_id: None,
                    matched_files: matched,
                    all_repo_changed_files,
                    extra_env,
                }]);
            }

            // Multi-subdir mode: match writable repos only (skip READ_ONLY_PULL).
            if !ctx.manual_run
                && let Some(err_msg) = ctx.changed_files_error
            {
                return Err(mk_err(format!(
                    "failed collecting changed files for multi-repo guard: {err_msg}"
                )));
            }
            let selector = rule
                .repo_selector
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != "*");
            let mut invocations = Vec::new();
            let mut writable_repo_count = 0usize;
            let mut marker_matched_repo_count = 0usize;
            for repo in cfg.effective_repos() {
                if repo.sync_policy == DataRepoSyncPolicy::ReadOnlyPull {
                    continue;
                }
                writable_repo_count += 1;
                let raw_mount = repo.effective_mount_path();
                let (mount, sub_dir) =
                    crate::git_workspace::GitWorkspaceService::resolve_safe_subrepo_dir(
                        ddir,
                        &raw_mount,
                        "process_data_store.repos[].mount_path",
                    )
                    .map_err(|err| {
                        mk_err(format!("invalid sub-repo mount path '{raw_mount}': {err}"))
                    })?;
                if let Some(sel) = selector
                    && !taskflow_proto::repo_selector_matches(sel, &repo.repo_id, &mount)
                {
                    continue;
                }
                if !rule.repo_marker_files.is_empty() {
                    if !repo_matches_any_marker(&sub_dir, &rule.repo_marker_files) {
                        continue;
                    }
                } else {
                    let implicit =
                        taskflow_proto::infer_implicit_stack_markers_for_command(&rule.command);
                    if !implicit.is_empty() && !implicit.iter().any(|m| sub_dir.join(m).is_file()) {
                        continue;
                    }
                }
                marker_matched_repo_count += 1;
                let repo_files: Vec<String> = ctx
                    .data_changed_files
                    .iter()
                    .filter(|(rid_opt, _)| {
                        rid_opt
                            .as_deref()
                            .is_some_and(|r| r.eq_ignore_ascii_case(&repo.repo_id))
                    })
                    .map(|(_, p)| p.clone())
                    .collect();
                let all_matched: Vec<String> = match globset {
                    None => repo_files.clone(),
                    Some(gs) => repo_files
                        .iter()
                        .filter(|p| gs.is_match(p.as_str()))
                        .cloned()
                        .collect(),
                };
                if !ctx.manual_run && all_matched.is_empty() {
                    continue;
                }
                if ctx.manual_run
                    && selector.is_none()
                    && let Some(gs) = globset
                    && all_matched.is_empty()
                    && !subrepo_has_file_matching_globset(&sub_dir, gs)
                {
                    continue;
                }
                let matched = all_matched
                    .iter()
                    .take(GUARD_MATCHED_FILES_PREVIEW_LIMIT)
                    .cloned()
                    .collect();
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
                    all_repo_changed_files: repo_files,
                    extra_env,
                });
            }
            if invocations.is_empty() {
                return Err(if writable_repo_count == 0 {
                    mk_skip(
                        GuardSkipReason::ReadOnlyRepo,
                        "all multi-subdir data repos are READ_ONLY_PULL",
                    )
                } else if marker_matched_repo_count == 0 {
                    mk_skip(
                        GuardSkipReason::MarkerMismatch,
                        "no writable data repos matched repo_selector/repo_marker_files",
                    )
                } else {
                    mk_skip(
                        GuardSkipReason::NoChangedFiles,
                        "no writable data repo files matched file_globs",
                    )
                });
            }
            Ok(invocations)
        }
    }
}

struct DedupFollowerJob<'a> {
    order_idx: usize,
    progress_idx: usize,
    rule: &'a EffectiveGuardRule,
    target: TargetInvocation,
}

struct PreparedGuardJob<'a> {
    order_idx: usize,
    progress_idx: usize,
    rule: &'a EffectiveGuardRule,
    target: TargetInvocation,
    safe_cwd: PathBuf,
    command: String,
    canonical_command: String,
    effective_timeout_secs: u64,
    tools_ready: bool,
    scope_note: Option<String>,
    dedup_followers: Vec<DedupFollowerJob<'a>>,
}

fn format_dedup_reused_tail(primary_rule_id: &str, primary_tail: &str) -> String {
    let prefix = format!("[DEDUP_REUSED from={primary_rule_id}]\n");
    if prefix.len() >= GUARD_OUTPUT_TAIL_MAX_BYTES {
        return truncate_str_tail_utf8(&prefix, GUARD_OUTPUT_TAIL_MAX_BYTES);
    }
    if prefix.len() + primary_tail.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES {
        return format!("{prefix}{primary_tail}");
    }
    let body_budget = GUARD_OUTPUT_TAIL_MAX_BYTES - prefix.len();
    format!(
        "{prefix}{}",
        truncate_str_tail_utf8(primary_tail, body_budget)
    )
}

fn push_dedup_followers(
    followers: Vec<DedupFollowerJob<'_>>,
    primary_rule_id: &str,
    primary_ev: &GuardRunEvidence,
    progress_state: &Arc<Mutex<Vec<GuardRuleProgressItem>>>,
    lane_out: &mut Vec<(usize, GuardRunEvidence)>,
) {
    if followers.is_empty() {
        return;
    }
    let dedup_note = format!("dedup:{primary_rule_id}");
    let tail = format_dedup_reused_tail(primary_rule_id, &primary_ev.output_tail_redacted);
    let mut g = progress_state.lock().ok();
    for f in followers {
        let ev = GuardRunEvidence {
            rule_id: f.rule.rule_id.clone(),
            rule_name: f.rule.name.clone(),
            source_profile_slug: f.rule.source_profile_slug.clone(),
            enforcement: f.rule.enforcement,
            status: primary_ev.status,
            exit_code: primary_ev.exit_code,
            duration_ms: 0,
            matched_files: f.target.matched_files,
            repo_id: f.target.repo_id,
            output_tail_redacted: tail.clone(),
            executed_at: primary_ev.executed_at.clone(),
            rule_fingerprint: Some(f.rule.spec_fingerprint()),
            skip_reason: None,
        };
        if let Some(ref mut items) = g
            && let Some(item) = items.get_mut(f.progress_idx)
        {
            item.status = ev.status.as_str().to_string();
            item.duration_ms = 0;
            item.scope_note = Some(dedup_note.clone());
        }
        lane_out.push((f.order_idx, ev));
    }
}

fn emit_guard_progress(
    state: &Arc<Mutex<Vec<GuardRuleProgressItem>>>,
    tx: Option<&tokio::sync::mpsc::UnboundedSender<Vec<GuardRuleProgressItem>>>,
) {
    if let Some(sender) = tx
        && let Ok(guard) = state.lock()
    {
        let _ = sender.send(guard.clone());
    }
}

#[derive(Default)]
struct CwdGuardSchedule<'a> {
    required_parallel_lanes: BTreeMap<&'static str, Vec<PreparedGuardJob<'a>>>,
    required_serial_jobs: Vec<PreparedGuardJob<'a>>,
    advisory_parallel_lanes: BTreeMap<&'static str, Vec<PreparedGuardJob<'a>>>,
    advisory_serial_jobs: Vec<PreparedGuardJob<'a>>,
}

impl<'a> CwdGuardSchedule<'a> {
    fn has_required_jobs(&self) -> bool {
        !self.required_parallel_lanes.is_empty() || !self.required_serial_jobs.is_empty()
    }

    fn min_order_idx(&self) -> usize {
        self.required_parallel_lanes
            .values()
            .chain(self.advisory_parallel_lanes.values())
            .flat_map(|v| v.iter())
            .chain(self.required_serial_jobs.iter())
            .chain(self.advisory_serial_jobs.iter())
            .map(|j| j.order_idx)
            .min()
            .unwrap_or(usize::MAX)
    }

    fn sort_lanes(&mut self) {
        for v in self.required_parallel_lanes.values_mut() {
            v.sort_by_key(|j| j.order_idx);
        }
        self.required_serial_jobs.sort_by_key(|j| j.order_idx);
        for v in self.advisory_parallel_lanes.values_mut() {
            v.sort_by_key(|j| j.order_idx);
        }
        self.advisory_serial_jobs.sort_by_key(|j| j.order_idx);
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_guard_lane(
    jobs: Vec<PreparedGuardJob<'_>>,
    ctx: &GuardExecutionContext<'_>,
    turn_started: Instant,
    total_budget: Duration,
    min_rule_timeout_secs: u64,
    mut cancel_rx_opt: Option<tokio::sync::watch::Receiver<bool>>,
    progress_state: Arc<Mutex<Vec<GuardRuleProgressItem>>>,
    progress_tx: Option<tokio::sync::mpsc::UnboundedSender<Vec<GuardRuleProgressItem>>>,
    heavy_semaphore: Arc<tokio::sync::Semaphore>,
    mut current_fp: Option<String>,
    current_os: &str,
) -> (Vec<(usize, GuardRunEvidence)>, bool) {
    let mut lane_out: Vec<(usize, GuardRunEvidence)> = Vec::with_capacity(jobs.len());
    let mut lane_cancelled = false;
    let total_jobs = jobs.len();
    for (job_idx, job) in jobs.into_iter().enumerate() {
        let has_more_jobs = job_idx + 1 < total_jobs;
        let dedup_followers = job.dedup_followers;
        if cancel_rx_opt.as_ref().is_some_and(|rx| *rx.borrow()) {
            let ev = GuardRunEvidence {
                rule_id: job.rule.rule_id.clone(),
                rule_name: job.rule.name.clone(),
                source_profile_slug: job.rule.source_profile_slug.clone(),
                enforcement: job.rule.enforcement,
                status: GuardRunStatus::Error,
                exit_code: None,
                duration_ms: 0,
                matched_files: job.target.matched_files,
                repo_id: job.target.repo_id,
                output_tail_redacted: "[CANCELLED]\nguard execution cancelled".to_string(),
                executed_at: guard_executed_at_now(),
                rule_fingerprint: Some(job.rule.spec_fingerprint()),
                skip_reason: None,
            };
            if let Ok(mut g) = progress_state.lock()
                && let Some(item) = g.get_mut(job.progress_idx)
            {
                item.status = ev.status.as_str().to_string();
                item.duration_ms = 0;
            }
            push_dedup_followers(
                dedup_followers,
                &job.rule.rule_id,
                &ev,
                &progress_state,
                &mut lane_out,
            );
            emit_guard_progress(&progress_state, progress_tx.as_ref());
            lane_out.push((job.order_idx, ev));
            lane_cancelled = true;
            break;
        }

        let elapsed_turn = turn_started.elapsed();
        if elapsed_turn >= total_budget {
            let ev = GuardRunEvidence {
                rule_id: job.rule.rule_id.clone(),
                rule_name: job.rule.name.clone(),
                source_profile_slug: job.rule.source_profile_slug.clone(),
                enforcement: job.rule.enforcement,
                status: GuardRunStatus::TimedOut,
                exit_code: None,
                duration_ms: 0,
                matched_files: job.target.matched_files,
                repo_id: job.target.repo_id,
                output_tail_redacted: format!(
                    "turn guard total budget ({}s) exhausted before starting",
                    total_budget.as_secs()
                ),
                executed_at: guard_executed_at_now(),
                rule_fingerprint: Some(job.rule.spec_fingerprint()),
                skip_reason: None,
            };
            if let Ok(mut g) = progress_state.lock()
                && let Some(item) = g.get_mut(job.progress_idx)
            {
                item.status = ev.status.as_str().to_string();
                item.duration_ms = 0;
            }
            push_dedup_followers(
                dedup_followers,
                &job.rule.rule_id,
                &ev,
                &progress_state,
                &mut lane_out,
            );
            emit_guard_progress(&progress_state, progress_tx.as_ref());
            lane_out.push((job.order_idx, ev));
            continue;
        }

        let mut env = job.target.extra_env;
        if env.contains_key("TASKFLOW_REPO_DIR") {
            env.insert(
                "TASKFLOW_REPO_DIR".to_string(),
                job.safe_cwd.to_string_lossy().to_string(),
            );
        }
        env.insert(
            "TASKFLOW_WORKSPACE_DIR".to_string(),
            ctx.workspace_dir.to_string_lossy().to_string(),
        );
        env.insert(
            "TASKFLOW_GUARD_RULE_ID".to_string(),
            job.rule.rule_id.clone(),
        );

        let rule_secs = job
            .effective_timeout_secs
            .clamp(min_rule_timeout_secs, GOVERNANCE_MAX_TIMEOUT_SECS);

        let host_env_cache = match ctx.host_env {
            Some(h) => h,
            None => crate::host_env::global_host_env(),
        };
        let base_env = env.clone();
        let mut host_snapshot = host_env_cache.snapshot().await;
        let caller_supplied_path = base_env.keys().any(|k| k.eq_ignore_ascii_case("PATH"));
        host_snapshot.inject_into_env(&mut env);

        let required_cmds = crate::host_env::merge_required_executables(
            crate::host_env::extract_required_executables(&job.command),
            &job.rule.required_tools,
            true,
        );
        if !required_cmds.is_empty() {
            let mut did_refresh_host_env = false;
            let mut missing_cmds: Vec<String> = required_cmds
                .iter()
                .filter(|c| {
                    crate::host_env::resolve_executable_from_env_map(c, &env, Some(&job.safe_cwd))
                        .is_none()
                })
                .cloned()
                .collect();
            if !missing_cmds.is_empty() && !caller_supplied_path {
                let (refreshed_snap, did_refresh) = host_env_cache
                    .refresh_if_allowed(false, Some(host_snapshot.captured_at))
                    .await;
                if did_refresh {
                    host_snapshot = refreshed_snap;
                    did_refresh_host_env = true;
                    env = base_env;
                    host_snapshot.inject_into_env(&mut env);
                    missing_cmds = required_cmds
                        .iter()
                        .filter(|c| {
                            crate::host_env::resolve_executable_from_env_map(
                                c,
                                &env,
                                Some(&job.safe_cwd),
                            )
                            .is_none()
                        })
                        .cloned()
                        .collect();
                }
            }
            if !missing_cmds.is_empty() {
                let banner = crate::host_env::format_preflight_missing_banner(
                    &format!("规则：{} ({})", job.rule.name, job.rule.rule_id),
                    &missing_cmds,
                    &host_snapshot,
                    did_refresh_host_env,
                );
                let tail = truncate_utf8_tail_and_redact_with_prefix(
                    &[],
                    ctx.secret_redactor,
                    Some(&banner),
                );
                let ev = GuardRunEvidence {
                    rule_id: job.rule.rule_id.clone(),
                    rule_name: job.rule.name.clone(),
                    source_profile_slug: job.rule.source_profile_slug.clone(),
                    enforcement: job.rule.enforcement,
                    status: GuardRunStatus::Error,
                    exit_code: None,
                    duration_ms: 0,
                    matched_files: job.target.matched_files,
                    repo_id: job.target.repo_id,
                    output_tail_redacted: tail,
                    executed_at: guard_executed_at_now(),
                    rule_fingerprint: Some(job.rule.spec_fingerprint()),
                    skip_reason: None,
                };
                if let Ok(mut g) = progress_state.lock()
                    && let Some(item) = g.get_mut(job.progress_idx)
                {
                    item.status = ev.status.as_str().to_string();
                    item.duration_ms = 0;
                }
                push_dedup_followers(
                    dedup_followers,
                    &job.rule.rule_id,
                    &ev,
                    &progress_state,
                    &mut lane_out,
                );
                emit_guard_progress(&progress_state, progress_tx.as_ref());
                lane_out.push((job.order_idx, ev));
                continue;
            }
        }

        let cache_key = if !ctx.manual_run
            && let Some(ref fp) = current_fp
        {
            Some(GuardResultCacheKey {
                workspace_dir: canonical_guard_workspace_dir(ctx.workspace_dir),
                safe_cwd: job.safe_cwd.clone(),
                rule_id: job.rule.rule_id.clone(),
                effective_command: job.canonical_command.clone(),
                platform: current_os.to_string(),
                required_tools: required_cmds.clone(),
                tree_fingerprint: fp.clone(),
            })
        } else {
            None
        };
        if let Some(ref key) = cache_key {
            let hit = guard_result_cache().lock().ok().and_then(|mut map| {
                map.retain(|_, v| v.inserted_at.elapsed() < GUARD_RESULT_CACHE_TTL);
                map.get(key).cloned()
            });
            if let Some(entry) = hit {
                let short_fp = key
                    .tree_fingerprint
                    .get(..12)
                    .unwrap_or(&key.tree_fingerprint);
                let ev = GuardRunEvidence {
                    rule_id: job.rule.rule_id.clone(),
                    rule_name: job.rule.name.clone(),
                    source_profile_slug: job.rule.source_profile_slug.clone(),
                    enforcement: job.rule.enforcement,
                    status: GuardRunStatus::Passed,
                    exit_code: entry.exit_code,
                    duration_ms: 0,
                    matched_files: job.target.matched_files,
                    repo_id: job.target.repo_id,
                    output_tail_redacted: format!(
                        "[CACHED_PASS tree={short_fp} ttl={}s]\n{}",
                        GUARD_RESULT_CACHE_TTL.as_secs(),
                        entry.output_tail_redacted
                    ),
                    executed_at: guard_executed_at_now(),
                    rule_fingerprint: Some(job.rule.spec_fingerprint()),
                    skip_reason: None,
                };
                let cached_note = match job.scope_note.as_deref() {
                    Some(prev) => format!("{prev}, cached"),
                    None => "cached".to_string(),
                };
                if let Ok(mut g) = progress_state.lock()
                    && let Some(item) = g.get_mut(job.progress_idx)
                {
                    item.status = ev.status.as_str().to_string();
                    item.duration_ms = 0;
                    item.scope_note = Some(cached_note);
                }
                push_dedup_followers(
                    dedup_followers,
                    &job.rule.rule_id,
                    &ev,
                    &progress_state,
                    &mut lane_out,
                );
                emit_guard_progress(&progress_state, progress_tx.as_ref());
                lane_out.push((job.order_idx, ev));
                continue;
            }
        }

        // Acquire bounded heavy-test permit after preflight & cache checks (strict lock order: cwd -> heavy).
        let heavy_permit = if is_heavy_guard_command(&job.command, &job.canonical_command) {
            let rem_wait = total_budget.saturating_sub(turn_started.elapsed());
            if rem_wait.is_zero() {
                let ev = GuardRunEvidence {
                    rule_id: job.rule.rule_id.clone(),
                    rule_name: job.rule.name.clone(),
                    source_profile_slug: job.rule.source_profile_slug.clone(),
                    enforcement: job.rule.enforcement,
                    status: GuardRunStatus::TimedOut,
                    exit_code: None,
                    duration_ms: 0,
                    matched_files: job.target.matched_files,
                    repo_id: job.target.repo_id,
                    output_tail_redacted: format!(
                        "turn guard total budget ({}s) exhausted before starting",
                        total_budget.as_secs()
                    ),
                    executed_at: guard_executed_at_now(),
                    rule_fingerprint: Some(job.rule.spec_fingerprint()),
                    skip_reason: None,
                };
                if let Ok(mut g) = progress_state.lock()
                    && let Some(item) = g.get_mut(job.progress_idx)
                {
                    item.status = ev.status.as_str().to_string();
                    item.duration_ms = 0;
                }
                push_dedup_followers(
                    dedup_followers,
                    &job.rule.rule_id,
                    &ev,
                    &progress_state,
                    &mut lane_out,
                );
                emit_guard_progress(&progress_state, progress_tx.as_ref());
                lane_out.push((job.order_idx, ev));
                continue;
            }
            let sem = Arc::clone(&heavy_semaphore);
            let wait_res = tokio::select! {
                biased;
                _ = wait_for_guard_cancel(&mut cancel_rx_opt) => Err(true),
                _ = tokio::time::sleep(rem_wait) => Err(false),
                permit = sem.acquire_owned() => Ok(permit.ok()),
            };
            match wait_res {
                Ok(p) => p,
                Err(true) => {
                    let ev = GuardRunEvidence {
                        rule_id: job.rule.rule_id.clone(),
                        rule_name: job.rule.name.clone(),
                        source_profile_slug: job.rule.source_profile_slug.clone(),
                        enforcement: job.rule.enforcement,
                        status: GuardRunStatus::Error,
                        exit_code: None,
                        duration_ms: 0,
                        matched_files: job.target.matched_files,
                        repo_id: job.target.repo_id,
                        output_tail_redacted: "[CANCELLED]\nguard execution cancelled".to_string(),
                        executed_at: guard_executed_at_now(),
                        rule_fingerprint: Some(job.rule.spec_fingerprint()),
                        skip_reason: None,
                    };
                    if let Ok(mut g) = progress_state.lock()
                        && let Some(item) = g.get_mut(job.progress_idx)
                    {
                        item.status = ev.status.as_str().to_string();
                        item.duration_ms = 0;
                    }
                    push_dedup_followers(
                        dedup_followers,
                        &job.rule.rule_id,
                        &ev,
                        &progress_state,
                        &mut lane_out,
                    );
                    emit_guard_progress(&progress_state, progress_tx.as_ref());
                    lane_out.push((job.order_idx, ev));
                    lane_cancelled = true;
                    break;
                }
                Err(false) => {
                    let ev = GuardRunEvidence {
                        rule_id: job.rule.rule_id.clone(),
                        rule_name: job.rule.name.clone(),
                        source_profile_slug: job.rule.source_profile_slug.clone(),
                        enforcement: job.rule.enforcement,
                        status: GuardRunStatus::TimedOut,
                        exit_code: None,
                        duration_ms: 0,
                        matched_files: job.target.matched_files,
                        repo_id: job.target.repo_id,
                        output_tail_redacted: format!(
                            "turn guard total budget ({}s) exhausted before starting",
                            total_budget.as_secs()
                        ),
                        executed_at: guard_executed_at_now(),
                        rule_fingerprint: Some(job.rule.spec_fingerprint()),
                        skip_reason: None,
                    };
                    if let Ok(mut g) = progress_state.lock()
                        && let Some(item) = g.get_mut(job.progress_idx)
                    {
                        item.status = ev.status.as_str().to_string();
                        item.duration_ms = 0;
                    }
                    push_dedup_followers(
                        dedup_followers,
                        &job.rule.rule_id,
                        &ev,
                        &progress_state,
                        &mut lane_out,
                    );
                    emit_guard_progress(&progress_state, progress_tx.as_ref());
                    lane_out.push((job.order_idx, ev));
                    continue;
                }
            }
        } else {
            None
        };

        let elapsed_before_spawn = turn_started.elapsed();
        if elapsed_before_spawn >= total_budget {
            drop(heavy_permit);
            let ev = GuardRunEvidence {
                rule_id: job.rule.rule_id.clone(),
                rule_name: job.rule.name.clone(),
                source_profile_slug: job.rule.source_profile_slug.clone(),
                enforcement: job.rule.enforcement,
                status: GuardRunStatus::TimedOut,
                exit_code: None,
                duration_ms: 0,
                matched_files: job.target.matched_files,
                repo_id: job.target.repo_id,
                output_tail_redacted: format!(
                    "turn guard total budget ({}s) exhausted before starting",
                    total_budget.as_secs()
                ),
                executed_at: guard_executed_at_now(),
                rule_fingerprint: Some(job.rule.spec_fingerprint()),
                skip_reason: None,
            };
            if let Ok(mut g) = progress_state.lock()
                && let Some(item) = g.get_mut(job.progress_idx)
            {
                item.status = ev.status.as_str().to_string();
                item.duration_ms = 0;
            }
            push_dedup_followers(
                dedup_followers,
                &job.rule.rule_id,
                &ev,
                &progress_state,
                &mut lane_out,
            );
            emit_guard_progress(&progress_state, progress_tx.as_ref());
            lane_out.push((job.order_idx, ev));
            continue;
        }
        let rule_timeout = Duration::from_secs(rule_secs);
        let remaining = total_budget.saturating_sub(elapsed_before_spawn);
        let truncated_by_turn_budget = remaining < rule_timeout;
        let effective_timeout = rule_timeout.min(remaining);

        if let Ok(mut g) = progress_state.lock() {
            if let Some(item) = g.get_mut(job.progress_idx) {
                item.status = "RUNNING".to_string();
                item.scope_note = job.scope_note.clone();
            }
            let dedup_note = format!("dedup:{}", job.rule.rule_id);
            for f in &dedup_followers {
                if let Some(item) = g.get_mut(f.progress_idx) {
                    item.status = "RUNNING".to_string();
                    item.scope_note = Some(dedup_note.clone());
                }
            }
        }
        emit_guard_progress(&progress_state, progress_tx.as_ref());

        let run_started = Instant::now();
        let _guard_tmpdir = ScopedGuardTempDir::create();
        let mut child_env = env.clone();
        if let Some(ref td) = _guard_tmpdir {
            let td_str = td.path().to_string_lossy().to_string();
            child_env.insert("TMPDIR".to_string(), td_str.clone());
            child_env.insert("TEMP".to_string(), td_str.clone());
            child_env.insert("TMP".to_string(), td_str);
        }
        if !child_env.keys().any(|k| k.eq_ignore_ascii_case("NO_COLOR")) {
            child_env.insert("NO_COLOR".to_string(), "1".to_string());
        }
        if !child_env
            .keys()
            .any(|k| k.eq_ignore_ascii_case("FORCE_COLOR"))
        {
            child_env.insert("FORCE_COLOR".to_string(), "0".to_string());
        }
        let mut cmd = build_guard_shell_command(&job.command, &job.safe_cwd, &child_env);

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                drop(heavy_permit);
                let dur = run_started.elapsed().as_millis() as u64;
                let ev = GuardRunEvidence {
                    rule_id: job.rule.rule_id.clone(),
                    rule_name: job.rule.name.clone(),
                    source_profile_slug: job.rule.source_profile_slug.clone(),
                    enforcement: job.rule.enforcement,
                    status: GuardRunStatus::Error,
                    exit_code: None,
                    duration_ms: dur,
                    matched_files: job.target.matched_files,
                    repo_id: job.target.repo_id,
                    output_tail_redacted: format!("failed spawning guard process: {err}"),
                    executed_at: guard_executed_at_now(),
                    rule_fingerprint: Some(job.rule.spec_fingerprint()),
                    skip_reason: None,
                };
                if let Ok(mut g) = progress_state.lock()
                    && let Some(item) = g.get_mut(job.progress_idx)
                {
                    item.status = ev.status.as_str().to_string();
                    item.duration_ms = dur;
                }
                push_dedup_followers(
                    dedup_followers,
                    &job.rule.rule_id,
                    &ev,
                    &progress_state,
                    &mut lane_out,
                );
                emit_guard_progress(&progress_state, progress_tx.as_ref());
                lane_out.push((job.order_idx, ev));
                continue;
            }
        };

        let pid_opt = child.id();
        #[cfg(windows)]
        let mut job_guard = pid_opt.and_then(crate::pty_driver::JobObjectGuard::attach_pid);
        let stdout_task = child
            .stdout
            .take()
            .map(|r| tokio::spawn(read_stream_bounded(r)));
        let stderr_task = child
            .stderr
            .take()
            .map(|r| tokio::spawn(read_stream_bounded(r)));

        enum GuardWaitOutcome {
            Completed(std::io::Result<std::process::ExitStatus>),
            TimedOut,
            Cancelled,
        }

        let wait_outcome = tokio::select! {
            biased;
            _ = wait_for_guard_cancel(&mut cancel_rx_opt) => GuardWaitOutcome::Cancelled,
            wait_res = tokio::time::timeout(effective_timeout, child.wait()) => match wait_res {
                Ok(res) => GuardWaitOutcome::Completed(res),
                Err(_) => GuardWaitOutcome::TimedOut,
            }
        };

        let mut cancelled = false;
        let (status, exit_code) = match wait_outcome {
            GuardWaitOutcome::Completed(Ok(exit_status)) => {
                let code = exit_status.code();
                let st = if exit_status.success() {
                    GuardRunStatus::Passed
                } else {
                    GuardRunStatus::Failed
                };
                (st, code)
            }
            GuardWaitOutcome::Completed(Err(_err)) => (GuardRunStatus::Error, None),
            GuardWaitOutcome::TimedOut => {
                if let Some(pid) = pid_opt {
                    send_sigkill_group(pid).await;
                }
                let _ = child.kill().await;
                #[cfg(windows)]
                drop(job_guard.take());
                let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                (GuardRunStatus::TimedOut, None)
            }
            GuardWaitOutcome::Cancelled => {
                cancelled = true;
                if let Some(pid) = pid_opt {
                    send_sigkill_group(pid).await;
                }
                let _ = child.kill().await;
                #[cfg(windows)]
                drop(job_guard.take());
                let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                (GuardRunStatus::Error, None)
            }
        };

        let mut stdout_bytes = Vec::new();
        if let Some(mut t) = stdout_task {
            match tokio::time::timeout(Duration::from_secs(2), &mut t).await {
                Ok(Ok(bytes)) => stdout_bytes = bytes,
                Ok(Err(_)) => {}
                Err(_) => t.abort(),
            }
        }
        let mut stderr_bytes = Vec::new();
        if let Some(mut t) = stderr_task {
            match tokio::time::timeout(Duration::from_secs(2), &mut t).await {
                Ok(Ok(bytes)) => stderr_bytes = bytes,
                Ok(Err(_)) => {}
                Err(_) => t.abort(),
            }
        }
        drop(heavy_permit);

        let notice_str = match status {
            GuardRunStatus::TimedOut if truncated_by_turn_budget => Some(format!(
                "[TIMED_OUT after {}s (truncated by turn guard budget={}s; rule timeout={}s)]",
                effective_timeout.as_secs().max(1),
                total_budget.as_secs(),
                rule_secs
            )),
            GuardRunStatus::TimedOut => Some(format!(
                "[TIMED_OUT after {}s (rule timeout={}s)]",
                effective_timeout.as_secs().max(1),
                rule_secs
            )),
            _ if cancelled => Some("[CANCELLED] guard execution cancelled".to_string()),
            GuardRunStatus::Failed => {
                crate::host_env::format_runtime_not_found_diagnostic(exit_code, &host_snapshot)
            }
            _ => None,
        };
        let prioritize_failures = matches!(
            status,
            GuardRunStatus::Failed | GuardRunStatus::Error | GuardRunStatus::TimedOut
        );
        let tail = format_guard_streams_tail_redacted(
            &stdout_bytes,
            &stderr_bytes,
            ctx.secret_redactor,
            notice_str.as_deref(),
            prioritize_failures,
        );
        let dur = run_started.elapsed().as_millis() as u64;
        let should_try_cache = cache_key.is_some()
            && status == GuardRunStatus::Passed
            && exit_code == Some(0)
            && !cancelled;
        let need_post_fp = should_try_cache || (!ctx.manual_run && !cancelled && has_more_jobs);
        let post_fp = if need_post_fp {
            compute_guard_tree_fingerprint(&job.safe_cwd).await
        } else {
            None
        };
        if let Some(key) = cache_key
            && should_try_cache
            && post_fp.as_deref() == Some(key.tree_fingerprint.as_str())
            && let Ok(mut map) = guard_result_cache().lock()
        {
            map.retain(|_, v| v.inserted_at.elapsed() < GUARD_RESULT_CACHE_TTL);
            if map.len() >= GUARD_RESULT_CACHE_MAX_ENTRIES
                && let Some(oldest_k) = map
                    .iter()
                    .min_by_key(|(_, v)| v.inserted_at)
                    .map(|(k, _)| k.clone())
            {
                map.remove(&oldest_k);
            }
            map.insert(
                key,
                GuardResultCacheEntry {
                    inserted_at: Instant::now(),
                    inserted_at_unix_secs: guard_cache_unix_now(),
                    exit_code,
                    output_tail_redacted: tail.clone(),
                },
            );
        }
        if !ctx.manual_run && has_more_jobs {
            current_fp = if cancelled { None } else { post_fp };
        }
        let ev = GuardRunEvidence {
            rule_id: job.rule.rule_id.clone(),
            rule_name: job.rule.name.clone(),
            source_profile_slug: job.rule.source_profile_slug.clone(),
            enforcement: job.rule.enforcement,
            status,
            exit_code,
            duration_ms: dur,
            matched_files: job.target.matched_files,
            repo_id: job.target.repo_id,
            output_tail_redacted: tail,
            executed_at: guard_executed_at_now(),
            rule_fingerprint: Some(job.rule.spec_fingerprint()),
            skip_reason: None,
        };
        if let Ok(mut g) = progress_state.lock()
            && let Some(item) = g.get_mut(job.progress_idx)
        {
            item.status = ev.status.as_str().to_string();
            item.duration_ms = dur;
        }
        push_dedup_followers(
            dedup_followers,
            &job.rule.rule_id,
            &ev,
            &progress_state,
            &mut lane_out,
        );
        emit_guard_progress(&progress_state, progress_tx.as_ref());
        lane_out.push((job.order_idx, ev));
        if cancelled {
            lane_cancelled = true;
            break;
        }
    }
    (lane_out, lane_cancelled)
}

#[cfg(test)]
pub(crate) async fn run_governance_guards_with_limits(
    ctx: &GuardExecutionContext<'_>,
    total_budget_secs: u64,
    min_rule_timeout_secs: u64,
) -> Vec<GuardRunEvidence> {
    run_governance_guards_inner(
        ctx,
        total_budget_secs,
        min_rule_timeout_secs,
        false,
        effective_guard_max_heavy_concurrency(),
    )
    .await
}

async fn run_governance_guards_inner(
    ctx: &GuardExecutionContext<'_>,
    base_budget_secs: u64,
    min_rule_timeout_secs: u64,
    allow_elastic_budget: bool,
    max_heavy_concurrency: usize,
) -> Vec<GuardRunEvidence> {
    let turn_started = Instant::now();
    let current_os = crate::host_env::current_os_tag();
    let host_env_cache = match ctx.host_env {
        Some(h) => h,
        None => crate::host_env::global_host_env(),
    };
    let host_snapshot = host_env_cache.snapshot().await;

    let mut ordered_results: Vec<(usize, GuardRunEvidence)> = Vec::new();
    let mut progress_items: Vec<GuardRuleProgressItem> = Vec::new();
    let mut prepared_jobs: Vec<PreparedGuardJob<'_>> = Vec::new();
    let mut next_order_idx = 0usize;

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
        if ctx.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            let order_idx = next_order_idx;
            let ev = GuardRunEvidence {
                rule_id: rule.rule_id.clone(),
                rule_name: rule.name.clone(),
                source_profile_slug: rule.source_profile_slug.clone(),
                enforcement: rule.enforcement,
                status: GuardRunStatus::Error,
                exit_code: None,
                duration_ms: 0,
                matched_files: vec![],
                repo_id: None,
                output_tail_redacted: "[CANCELLED]\nguard execution cancelled".to_string(),
                executed_at: guard_executed_at_now(),
                rule_fingerprint: Some(rule.spec_fingerprint()),
                skip_reason: None,
            };
            progress_items.push(GuardRuleProgressItem {
                rule_id: ev.rule_id.clone(),
                rule_name: ev.rule_name.clone(),
                enforcement: ev.enforcement,
                status: ev.status.as_str().to_string(),
                duration_ms: 0,
                repo_id: None,
                scope_note: None,
            });
            ordered_results.push((order_idx, ev));
            break;
        }

        if !rule.platforms.is_empty()
            && !rule
                .platforms
                .iter()
                .any(|p| p.trim().eq_ignore_ascii_case(current_os))
        {
            let order_idx = next_order_idx;
            next_order_idx += 1;
            let ev = GuardRunEvidence {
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
                executed_at: guard_executed_at_now(),
                rule_fingerprint: Some(rule.spec_fingerprint()),
                skip_reason: None,
            };
            progress_items.push(GuardRuleProgressItem {
                rule_id: ev.rule_id.clone(),
                rule_name: ev.rule_name.clone(),
                enforcement: ev.enforcement,
                status: ev.status.as_str().to_string(),
                duration_ms: 0,
                repo_id: None,
                scope_note: None,
            });
            ordered_results.push((order_idx, ev));
            continue;
        }

        let globset = match compile_rule_globset(rule) {
            Ok(gs) => gs,
            Err(err) => {
                let order_idx = next_order_idx;
                next_order_idx += 1;
                let ev = GuardRunEvidence {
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
                    executed_at: guard_executed_at_now(),
                    rule_fingerprint: Some(rule.spec_fingerprint()),
                    skip_reason: None,
                };
                progress_items.push(GuardRuleProgressItem {
                    rule_id: ev.rule_id.clone(),
                    rule_name: ev.rule_name.clone(),
                    enforcement: ev.enforcement,
                    status: ev.status.as_str().to_string(),
                    duration_ms: 0,
                    repo_id: None,
                    scope_note: None,
                });
                ordered_results.push((order_idx, ev));
                continue;
            }
        };

        let targets = match resolve_rule_targets(rule, globset.as_ref(), ctx) {
            Ok(t) => t,
            Err(ev) => {
                let order_idx = next_order_idx;
                next_order_idx += 1;
                progress_items.push(GuardRuleProgressItem {
                    rule_id: ev.rule_id.clone(),
                    rule_name: ev.rule_name.clone(),
                    enforcement: ev.enforcement,
                    status: ev.status.as_str().to_string(),
                    duration_ms: 0,
                    repo_id: ev.repo_id.clone(),
                    scope_note: None,
                });
                ordered_results.push((order_idx, *ev));
                continue;
            }
        };

        for target in targets {
            let order_idx = next_order_idx;
            next_order_idx += 1;
            let safe_cwd = match verify_cwd_contained(&target.root, &target.cwd) {
                Ok(c) => c,
                Err(err) => {
                    let ev = GuardRunEvidence {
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
                        executed_at: guard_executed_at_now(),
                        rule_fingerprint: Some(rule.spec_fingerprint()),
                        skip_reason: None,
                    };
                    progress_items.push(GuardRuleProgressItem {
                        rule_id: ev.rule_id.clone(),
                        rule_name: ev.rule_name.clone(),
                        enforcement: ev.enforcement,
                        status: ev.status.as_str().to_string(),
                        duration_ms: 0,
                        repo_id: ev.repo_id.clone(),
                        scope_note: None,
                    });
                    ordered_results.push((order_idx, ev));
                    continue;
                }
            };

            let pre_head_opt = ctx.repo_pre_heads.and_then(|map| {
                map.get(&safe_cwd)
                    .or_else(|| {
                        let canon_root = crate::runtime_resources::strip_win_verbatim(
                            &std::fs::canonicalize(&target.root)
                                .unwrap_or_else(|_| target.root.clone()),
                        );
                        map.get(&canon_root)
                    })
                    .map(String::as_str)
            });
            let (command, scope_note) = match try_scope_cargo_workspace_lib_test_with_pre_head(
                rule,
                &safe_cwd,
                &target.all_repo_changed_files,
                ctx.manual_run,
                pre_head_opt,
            ) {
                CargoLibScopeDecision::FullWorkspace => {
                    match try_scope_go_module_test_with_pre_head(
                        rule,
                        &safe_cwd,
                        &target.all_repo_changed_files,
                        ctx.manual_run,
                        ctx.cancel_rx.as_ref(),
                    )
                    .await
                    {
                        CargoLibScopeDecision::FullWorkspace => (rule.command.clone(), None),
                        CargoLibScopeDecision::Scoped {
                            command,
                            scope_note,
                        } => (command, Some(scope_note)),
                        CargoLibScopeDecision::Skip(_) => (rule.command.clone(), None),
                    }
                }
                CargoLibScopeDecision::Scoped {
                    command,
                    scope_note,
                } => (command, Some(scope_note)),
                CargoLibScopeDecision::Skip(reason) => {
                    let ev = GuardRunEvidence {
                        rule_id: rule.rule_id.clone(),
                        rule_name: rule.name.clone(),
                        source_profile_slug: rule.source_profile_slug.clone(),
                        enforcement: rule.enforcement,
                        status: GuardRunStatus::SkippedNoMatch,
                        exit_code: None,
                        duration_ms: 0,
                        matched_files: target.matched_files,
                        repo_id: target.repo_id,
                        output_tail_redacted: reason,
                        executed_at: guard_executed_at_now(),
                        rule_fingerprint: Some(rule.spec_fingerprint()),
                        skip_reason: Some(GuardSkipReason::NoAffectedTarget),
                    };
                    progress_items.push(GuardRuleProgressItem {
                        rule_id: ev.rule_id.clone(),
                        rule_name: ev.rule_name.clone(),
                        enforcement: ev.enforcement,
                        status: ev.status.as_str().to_string(),
                        duration_ms: 0,
                        repo_id: ev.repo_id.clone(),
                        scope_note: None,
                    });
                    ordered_results.push((order_idx, ev));
                    continue;
                }
            };

            let progress_idx = progress_items.len();
            progress_items.push(GuardRuleProgressItem {
                rule_id: rule.rule_id.clone(),
                rule_name: rule.name.clone(),
                enforcement: rule.enforcement,
                status: "PENDING".to_string(),
                duration_ms: 0,
                repo_id: target.repo_id.clone(),
                scope_note: scope_note.clone(),
            });
            let mut probe_env = target.extra_env.clone();
            if probe_env.contains_key("TASKFLOW_REPO_DIR") {
                probe_env.insert(
                    "TASKFLOW_REPO_DIR".to_string(),
                    safe_cwd.to_string_lossy().to_string(),
                );
            }
            host_snapshot.inject_into_env(&mut probe_env);
            let canonical_command = canonicalize_guard_command_for_dedup_with_tool_probe(
                &command,
                &safe_cwd,
                &|tool| {
                    crate::host_env::resolve_executable_from_env_map(
                        tool,
                        &probe_env,
                        Some(&safe_cwd),
                    )
                    .is_some()
                },
            );
            let required_cmds = crate::host_env::merge_required_executables(
                crate::host_env::extract_required_executables(&command),
                &rule.required_tools,
                true,
            );
            let tools_ready = required_cmds.iter().all(|c| {
                crate::host_env::resolve_executable_from_env_map(c, &probe_env, Some(&safe_cwd))
                    .is_some()
            });
            prepared_jobs.push(PreparedGuardJob {
                order_idx,
                progress_idx,
                rule,
                target,
                safe_cwd,
                command,
                canonical_command,
                effective_timeout_secs: rule.timeout_secs,
                tools_ready,
                scope_note,
                dedup_followers: Vec::new(),
            });
        }
    }

    // Intra-turn runtime deduplication: collapse equivalent runnable commands in the same
    // (safe_cwd, repo_id) choosing REQUIRED > non-Serial > non-make wrapper > larger timeout > order_idx.
    // Jobs missing required tools stay isolated so wrapper preflight errors never contaminate direct runners.
    let mut dedup_groups: BTreeMap<(PathBuf, Option<String>, String), Vec<PreparedGuardJob<'_>>> =
        BTreeMap::new();
    for job in prepared_jobs {
        let key = (
            job.safe_cwd.clone(),
            job.target.repo_id.clone(),
            job.canonical_command.clone(),
        );
        dedup_groups.entry(key).or_default().push(job);
    }

    let mut schedules: BTreeMap<PathBuf, CwdGuardSchedule<'_>> = BTreeMap::new();
    fn push_job_to_schedule<'a>(
        schedules: &mut BTreeMap<PathBuf, CwdGuardSchedule<'a>>,
        job: PreparedGuardJob<'a>,
    ) {
        let lane_kind = classify_guard_lane_kind_for_job(
            &job.rule.rule_id,
            &job.command,
            &job.canonical_command,
        );
        let is_required = job.rule.enforcement == GuardEnforcementMode::Required;
        let schedule = schedules.entry(job.safe_cwd.clone()).or_default();
        match (is_required, lane_kind) {
            (true, GuardLaneKind::Serial) => schedule.required_serial_jobs.push(job),
            (true, _) => schedule
                .required_parallel_lanes
                .entry(lane_kind.as_prefix())
                .or_default()
                .push(job),
            (false, GuardLaneKind::Serial) => schedule.advisory_serial_jobs.push(job),
            (false, _) => schedule
                .advisory_parallel_lanes
                .entry(lane_kind.as_prefix())
                .or_default()
                .push(job),
        }
    }
    for (_, group) in dedup_groups {
        let mut ready_group = Vec::new();
        for job in group {
            if job.tools_ready {
                ready_group.push(job);
            } else {
                push_job_to_schedule(&mut schedules, job);
            }
        }
        if ready_group.is_empty() {
            continue;
        }
        let primary_pos = ready_group
            .iter()
            .enumerate()
            .min_by_key(|(_, j)| {
                (
                    j.rule.enforcement != GuardEnforcementMode::Required,
                    classify_guard_lane_kind(&j.command) == GuardLaneKind::Serial,
                    is_make_wrapper_command(&j.command),
                    std::cmp::Reverse(j.rule.timeout_secs),
                    j.order_idx,
                )
            })
            .map(|(idx, _)| idx)
            .unwrap_or(0);
        let mut primary = ready_group.swap_remove(primary_pos);
        let group_max_timeout = ready_group
            .iter()
            .filter(|j| j.rule.enforcement == primary.rule.enforcement)
            .map(|j| j.rule.timeout_secs)
            .chain(std::iter::once(primary.rule.timeout_secs))
            .max()
            .unwrap_or(primary.rule.timeout_secs);
        primary.effective_timeout_secs = group_max_timeout;
        if !ready_group.is_empty() {
            let dedup_note = format!("dedup:{}", primary.rule.rule_id);
            ready_group.sort_by_key(|j| j.order_idx);
            for follower in ready_group {
                if let Some(item) = progress_items.get_mut(follower.progress_idx) {
                    item.scope_note = Some(dedup_note.clone());
                }
                primary.dedup_followers.push(DedupFollowerJob {
                    order_idx: follower.order_idx,
                    progress_idx: follower.progress_idx,
                    rule: follower.rule,
                    target: follower.target,
                });
            }
        }
        push_job_to_schedule(&mut schedules, primary);
    }

    let mut ordered_schedules: Vec<(PathBuf, CwdGuardSchedule<'_>)> = schedules
        .into_iter()
        .map(|(cwd, mut sched)| {
            sched.sort_lanes();
            (cwd, sched)
        })
        .collect();
    ordered_schedules.sort_by_key(|(_, sched)| (!sched.has_required_jobs(), sched.min_order_idx()));

    let budget_env_override = std::env::var("TASKFLOW_GUARD_TOTAL_BUDGET_SECS").ok();
    let total_budget = Duration::from_secs(compute_effective_turn_budget_secs(
        base_budget_secs,
        ordered_schedules.len(),
        allow_elastic_budget,
        ctx.manual_run,
        budget_env_override.as_deref(),
    ));

    let progress_state = Arc::new(Mutex::new(progress_items));
    emit_guard_progress(&progress_state, ctx.progress_tx.as_ref());

    // Global two-wave cross-repo scheduling:
    // Wave 1 completes ALL REQUIRED phases across all repositories before Wave 2 starts ANY ADVISORY job,
    // preventing slow ADVISORY tasks in one repo from starving REQUIRED guards in another via shared semaphores.
    let cwd_semaphore = Arc::new(tokio::sync::Semaphore::new(
        effective_guard_max_concurrency(),
    ));
    let heavy_semaphore = Arc::new(tokio::sync::Semaphore::new(max_heavy_concurrency.max(1)));
    let mut wave1_cwds = Vec::new();
    let mut wave2_cwds = Vec::new();
    for (cwd_key, schedule) in ordered_schedules {
        if !schedule.required_parallel_lanes.is_empty() || !schedule.required_serial_jobs.is_empty()
        {
            wave1_cwds.push((
                cwd_key.clone(),
                schedule.required_parallel_lanes,
                schedule.required_serial_jobs,
            ));
        }
        if !schedule.advisory_parallel_lanes.is_empty() || !schedule.advisory_serial_jobs.is_empty()
        {
            wave2_cwds.push((
                cwd_key,
                schedule.advisory_parallel_lanes,
                schedule.advisory_serial_jobs,
            ));
        }
    }

    let mut wave1_any_cancelled = false;
    let wave1_futs = wave1_cwds
        .into_iter()
        .map(|(cwd_key, parallel_lanes, serial_jobs)| {
            let progress_state = Arc::clone(&progress_state);
            let progress_tx = ctx.progress_tx.clone();
            let cwd_semaphore = Arc::clone(&cwd_semaphore);
            let heavy_semaphore = Arc::clone(&heavy_semaphore);
            async move {
                let _cwd_permit = cwd_semaphore.acquire_owned().await.ok();
                let mut cwd_out = Vec::new();
                let mut any_cancelled = false;

                // Phase 1a: REQUIRED parallel lanes.
                if !parallel_lanes.is_empty() {
                    let fp = if !ctx.manual_run {
                        compute_guard_tree_fingerprint(&cwd_key).await
                    } else {
                        None
                    };
                    let futs = parallel_lanes.into_values().map(|jobs| {
                        execute_guard_lane(
                            jobs,
                            ctx,
                            turn_started,
                            total_budget,
                            min_rule_timeout_secs,
                            ctx.cancel_rx.clone(),
                            Arc::clone(&progress_state),
                            progress_tx.clone(),
                            Arc::clone(&heavy_semaphore),
                            fp.clone(),
                            current_os,
                        )
                    });
                    for (lane_res, lane_cancelled) in futures_util::future::join_all(futs).await {
                        cwd_out.extend(lane_res);
                        any_cancelled |= lane_cancelled;
                    }
                }

                // Phase 1b: REQUIRED serial jobs.
                if !any_cancelled
                    && !ctx.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
                    && !serial_jobs.is_empty()
                {
                    let fp = if !ctx.manual_run {
                        compute_guard_tree_fingerprint(&cwd_key).await
                    } else {
                        None
                    };
                    let (serial_res, serial_cancelled) = execute_guard_lane(
                        serial_jobs,
                        ctx,
                        turn_started,
                        total_budget,
                        min_rule_timeout_secs,
                        ctx.cancel_rx.clone(),
                        progress_state,
                        progress_tx,
                        heavy_semaphore,
                        fp,
                        current_os,
                    )
                    .await;
                    cwd_out.extend(serial_res);
                    any_cancelled |= serial_cancelled;
                }
                (cwd_out, any_cancelled)
            }
        });
    for (cwd_res, cwd_cancelled) in futures_util::future::join_all(wave1_futs).await {
        ordered_results.extend(cwd_res);
        wave1_any_cancelled |= cwd_cancelled;
    }

    if !wave1_any_cancelled
        && !ctx.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
        && !wave2_cwds.is_empty()
    {
        let wave2_futs = wave2_cwds
            .into_iter()
            .map(|(cwd_key, parallel_lanes, serial_jobs)| {
                let progress_state = Arc::clone(&progress_state);
                let progress_tx = ctx.progress_tx.clone();
                let cwd_semaphore = Arc::clone(&cwd_semaphore);
                let heavy_semaphore = Arc::clone(&heavy_semaphore);
                async move {
                    let _cwd_permit = cwd_semaphore.acquire_owned().await.ok();
                    let mut cwd_out = Vec::new();
                    let mut any_cancelled = false;

                    // Phase 2a: ADVISORY parallel lanes.
                    if !parallel_lanes.is_empty() {
                        let fp = if !ctx.manual_run {
                            compute_guard_tree_fingerprint(&cwd_key).await
                        } else {
                            None
                        };
                        let futs = parallel_lanes.into_values().map(|jobs| {
                            execute_guard_lane(
                                jobs,
                                ctx,
                                turn_started,
                                total_budget,
                                min_rule_timeout_secs,
                                ctx.cancel_rx.clone(),
                                Arc::clone(&progress_state),
                                progress_tx.clone(),
                                Arc::clone(&heavy_semaphore),
                                fp.clone(),
                                current_os,
                            )
                        });
                        for (lane_res, lane_cancelled) in futures_util::future::join_all(futs).await
                        {
                            cwd_out.extend(lane_res);
                            any_cancelled |= lane_cancelled;
                        }
                    }

                    // Phase 2b: ADVISORY serial jobs.
                    if !any_cancelled
                        && !ctx.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
                        && !serial_jobs.is_empty()
                    {
                        let fp = if !ctx.manual_run {
                            compute_guard_tree_fingerprint(&cwd_key).await
                        } else {
                            None
                        };
                        let (serial_res, _) = execute_guard_lane(
                            serial_jobs,
                            ctx,
                            turn_started,
                            total_budget,
                            min_rule_timeout_secs,
                            ctx.cancel_rx.clone(),
                            progress_state,
                            progress_tx,
                            heavy_semaphore,
                            fp,
                            current_os,
                        )
                        .await;
                        cwd_out.extend(serial_res);
                    }
                    cwd_out
                }
            });
        for cwd_res in futures_util::future::join_all(wave2_futs).await {
            ordered_results.extend(cwd_res);
        }
    }
    ordered_results.sort_by_key(|(idx, _)| *idx);
    ordered_results.into_iter().map(|(_, ev)| ev).collect()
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
            profile_rules: vec![],
            charter_rules: vec![],
            preflight_checklist: vec![],
            review_policy: GovernanceReviewPolicy::default(),
            guard_rules: rules,
            materializations: vec![],
            guard_subsumed: Vec::new(),
            p0_invariants: Vec::new(),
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
            repo_marker_files: vec![],
            command: cmd.to_string(),
            enforcement,
            auto_run: true,
            timeout_secs: 30,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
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
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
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
        #[cfg(windows)]
        let cmd_str = "python -c \"print('tok=super_secret_token_xyz ' * 300)\"";
        #[cfg(not(windows))]
        let cmd_str = "python3 -c \"print('tok=super_secret_token_xyz ' * 300)\"";
        let mut rule = mk_rule(
            "api-check",
            vec!["src/*.rs"],
            GuardCwdScope::DataRepo,
            cmd_str,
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
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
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
        assert!(results[0].output_tail_redacted.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES);
    }

    #[tokio::test]
    async fn timeout_kills_process_and_marks_timed_out() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();

        #[cfg(windows)]
        let cmd_str = "python -c \"import time; print('x'*5000, flush=True); time.sleep(10)\"";
        #[cfg(not(windows))]
        let cmd_str = "python3 -c \"import time; print('x'*5000, flush=True); time.sleep(10)\"";
        let mut rule = mk_rule(
            "slow-guard",
            vec![],
            GuardCwdScope::Workspace,
            cmd_str,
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
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            10,
            1,
        )
        .await;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, GuardRunStatus::TimedOut);
        assert!(results[0].output_tail_redacted.contains("TIMED_OUT"));
        assert!(results[0].output_tail_redacted.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES);
    }

    #[tokio::test]
    async fn manual_run_bypasses_globs_changed_err_fails_closed_env_stripped_ro_data_root_skipped_and_cancel_stops()
     {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&data).unwrap();

        // 1. manual_run runs even when unrelated dirty file is present and glob does not match.
        let pds_ro = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
            ..Default::default()
        };
        let pds_rw = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            ..Default::default()
        };
        let pol_manual = mk_policy(vec![mk_rule(
            "manual-glob",
            vec!["frontend/**"],
            GuardCwdScope::Workspace,
            "echo manual_ran_ok",
            GuardEnforcementMode::Required,
        )]);
        let redactor = SecretRedactor::empty();
        let res_manual = run_governance_guards(GuardExecutionContext {
            policy: &pol_manual,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds_rw),
            ws_changed_files: &["README.md".to_string()],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: true,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(res_manual.len(), 1);
        assert_eq!(res_manual[0].status, GuardRunStatus::Passed);

        // 2. changed_files_error fails closed on glob-filtered automatic run.
        let res_err = run_governance_guards(GuardExecutionContext {
            policy: &pol_manual,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds_rw),
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: Some("git status timed out"),
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(res_err.len(), 1);
        assert_eq!(res_err[0].status, GuardRunStatus::Error);
        assert!(
            res_err[0]
                .output_tail_redacted
                .contains("git status timed out")
        );

        // 3. DATA_ROOT skips READ_ONLY_PULL data store cleanly.
        let pol_ro = mk_policy(vec![mk_rule(
            "data-ro",
            vec![],
            GuardCwdScope::DataRoot,
            "exit 1",
            GuardEnforcementMode::Required,
        )]);
        let res_ro = run_governance_guards(GuardExecutionContext {
            policy: &pol_ro,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds_ro),
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: true,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(res_ro.len(), 1);
        assert_eq!(res_ro[0].status, GuardRunStatus::SkippedNoMatch);

        // 4. Sensitive daemon env vars are scrubbed from child environment without global env races.
        #[cfg(windows)]
        let env_check_cmd = "python -c \"import os,sys; sys.exit(1 if ('TASKFLOW_CLUSTER_TOKEN' in os.environ or 'TASKFLOW_GITHUB_TOKEN' in os.environ) else 0)\"";
        #[cfg(not(windows))]
        let env_check_cmd = "python3 -c \"import os,sys; sys.exit(1 if ('TASKFLOW_CLUSTER_TOKEN' in os.environ or 'TASKFLOW_GITHUB_TOKEN' in os.environ) else 0)\"";
        let mut env_with_secret = BTreeMap::new();
        env_with_secret.insert(
            "TASKFLOW_CLUSTER_TOKEN".to_string(),
            "sentinel_cluster_secret_123".to_string(),
        );
        env_with_secret.insert(
            "TASKFLOW_GITHUB_TOKEN".to_string(),
            "ghp_sentinel".to_string(),
        );
        let mut scrub_cmd = build_guard_shell_command(env_check_cmd, &ws, &env_with_secret);
        let cmd_envs: BTreeMap<String, Option<String>> = scrub_cmd
            .as_std()
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().to_string(),
                    v.map(|val| val.to_string_lossy().to_string()),
                )
            })
            .collect();
        for key in GUARD_SENSITIVE_ENV_KEYS {
            assert_eq!(
                cmd_envs.get(key),
                Some(&None),
                "sensitive key {key} must be explicitly removed on spawned command"
            );
        }
        let scrub_out = scrub_cmd.output().await.unwrap();
        assert!(
            scrub_out.status.success(),
            "spawned child must not receive scrubbed sensitive tokens"
        );
        let pol_env = mk_policy(vec![mk_rule(
            "env-check",
            vec![],
            GuardCwdScope::Workspace,
            env_check_cmd,
            GuardEnforcementMode::Required,
        )]);
        let res_env = run_governance_guards(GuardExecutionContext {
            policy: &pol_env,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds_rw),
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(res_env.len(), 1);
        assert_eq!(res_env[0].status, GuardRunStatus::Passed);

        // 5. Cancellation terminates child promptly and aborts remaining rules.
        let (tx, rx) = tokio::sync::watch::channel(false);
        #[cfg(windows)]
        let slow_cmd = "python -c \"import time; time.sleep(10)\"";
        #[cfg(not(windows))]
        let slow_cmd = "sleep 10";
        let pol_cancel = mk_policy(vec![
            mk_rule(
                "slow-1",
                vec![],
                GuardCwdScope::Workspace,
                slow_cmd,
                GuardEnforcementMode::Required,
            ),
            mk_rule(
                "never-runs",
                vec![],
                GuardCwdScope::Workspace,
                "echo should_not_run",
                GuardEnforcementMode::Required,
            ),
        ]);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            let _ = tx.send(true);
        });
        let started = Instant::now();
        let res_cancel = run_governance_guards(GuardExecutionContext {
            policy: &pol_cancel,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: true,
            cancel_rx: Some(rx),
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(res_cancel.len(), 1);
        assert_eq!(res_cancel[0].status, GuardRunStatus::Error);
        assert!(res_cancel[0].output_tail_redacted.contains("CANCELLED"));
    }

    #[tokio::test]
    async fn preflight_blocks_missing_tool_before_spawn_with_actionable_guidance() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();

        let host_env =
            crate::host_env::HostEnvCache::with_static_snapshot(crate::host_env::HostEnvSnapshot {
                path: "/usr/local/bin:/usr/bin".to_string(),
                inherited_vars: BTreeMap::new(),
                shell_proxy_vars: BTreeMap::new(),
                source: "test:static".to_string(),
                warning: None,
                captured_at: Instant::now(),
            });
        let policy = mk_policy(vec![mk_rule(
            "missing-tool",
            vec![],
            GuardCwdScope::Workspace,
            "__taskflow_nonexistent_tool_check__ --version",
            GuardEnforcementMode::Required,
        )]);
        let redactor = SecretRedactor::empty();
        let res = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: true,
            cancel_rx: None,
            host_env: Some(&host_env),
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;

        assert_eq!(res.len(), 1);
        assert_eq!(res[0].status, GuardRunStatus::Error);
        assert_eq!(res[0].exit_code, None);
        assert!(
            res[0]
                .output_tail_redacted
                .contains(crate::host_env::PREFLIGHT_MISSING_DEPENDENCY_TAG)
        );
        assert!(
            res[0]
                .output_tail_redacted
                .contains("__taskflow_nonexistent_tool_check__")
        );
        assert!(res[0].output_tail_redacted.contains("安装与排查指引"));
        assert!(res[0].output_tail_redacted.contains("无需重启 Agent"));
    }

    #[tokio::test]
    async fn preflight_refresh_on_miss_discovers_newly_installed_tool_and_passes() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let tool_bin = dir.path().join("tool-bin");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&tool_bin).unwrap();

        #[cfg(unix)]
        let script = {
            use std::os::unix::fs::PermissionsExt;
            let p = tool_bin.join("my_auto_discovered_guard_tool");
            std::fs::write(&p, "#!/bin/sh\necho auto_env_tool_ok\n").unwrap();
            let mut perms = std::fs::metadata(&p).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&p, perms).unwrap();
            p
        };
        #[cfg(windows)]
        let script = {
            let p = tool_bin.join("my_auto_discovered_guard_tool.cmd");
            std::fs::write(&p, "@echo off\r\necho auto_env_tool_ok\r\n").unwrap();
            p
        };
        let _ = &script;

        let include_tool_dir = Arc::new(AtomicBool::new(false));
        let flag_clone = Arc::clone(&include_tool_dir);
        let tool_bin_str = tool_bin.to_string_lossy().to_string();
        let base_path = std::env::var("PATH").unwrap_or_default();
        let cache = crate::host_env::HostEnvCache::with_prober(
            Duration::from_secs(60),
            Duration::from_millis(10),
            move || {
                let with_tool = flag_clone.load(Ordering::SeqCst);
                let tb = tool_bin_str.clone();
                let bp = base_path.clone();
                Box::pin(async move {
                    let path = if with_tool {
                        crate::host_env::merge_paths(Some(&tb), Some(&bp))
                    } else {
                        bp
                    };
                    crate::host_env::HostEnvSnapshot {
                        path,
                        inherited_vars: BTreeMap::new(),
                        shell_proxy_vars: BTreeMap::new(),
                        source: "test:dynamic-prober".to_string(),
                        warning: None,
                        captured_at: Instant::now(),
                    }
                })
            },
        );

        let policy = mk_policy(vec![mk_rule(
            "auto-env-tool",
            vec![],
            GuardCwdScope::Workspace,
            "my_auto_discovered_guard_tool",
            GuardEnforcementMode::Required,
        )]);
        let redactor = SecretRedactor::empty();

        let res_missing = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: true,
            cancel_rx: None,
            host_env: Some(&cache),
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(res_missing.len(), 1);
        assert_eq!(res_missing[0].status, GuardRunStatus::Error);
        assert_eq!(res_missing[0].exit_code, None);
        assert!(
            res_missing[0]
                .output_tail_redacted
                .contains("my_auto_discovered_guard_tool")
        );

        // Enable tool path in host prober and wait past cooldown -> agent refreshes automatically & passes.
        include_tool_dir.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(25)).await;

        let res_ok = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: true,
            cancel_rx: None,
            host_env: Some(&cache),
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(res_ok.len(), 1);
        assert_eq!(res_ok[0].status, GuardRunStatus::Passed);
        assert_eq!(res_ok[0].exit_code, Some(0));
        assert!(res_ok[0].output_tail_redacted.contains("auto_env_tool_ok"));
    }

    #[test]
    fn truncate_utf8_tail_and_redact_with_prefix_redacts_notice_secrets() {
        let secret = "tf_super_secret_token_987654";
        let redactor = SecretRedactor::from_entries(&[taskflow_proto::ResolvedSecretEntry {
            alias: "token".to_string(),
            value: secret.to_string(),
        }]);
        let prefix = format!("Notice containing secret={secret}");
        let out =
            truncate_utf8_tail_and_redact_with_prefix(b"tail output ok", &redactor, Some(&prefix));
        assert!(!out.contains(secret));
        assert!(out.contains("tail output ok"));
    }

    #[tokio::test]
    async fn preflight_blocks_missing_explicit_required_tools_before_spawn() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();

        let cache =
            crate::host_env::HostEnvCache::with_static_snapshot(crate::host_env::HostEnvSnapshot {
                path: dir.path().to_string_lossy().to_string(),
                inherited_vars: BTreeMap::new(),
                shell_proxy_vars: BTreeMap::new(),
                source: "test_static".to_string(),
                warning: None,
                captured_at: Instant::now(),
            });
        let mut rule = mk_rule(
            "make-wrapped-rule",
            vec![],
            GuardCwdScope::Workspace,
            "echo ok",
            GuardEnforcementMode::Required,
        );
        rule.required_tools = vec!["definitely_missing_tool_99999".to_string()];
        let policy = mk_policy(vec![rule]);
        let redactor = SecretRedactor::empty();

        let res = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: true,
            cancel_rx: None,
            host_env: Some(&cache),
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].status, GuardRunStatus::Error);
        assert_eq!(res[0].exit_code, None);
        assert!(
            res[0]
                .output_tail_redacted
                .contains(crate::host_env::PREFLIGHT_MISSING_DEPENDENCY_TAG)
        );
        assert!(
            res[0]
                .output_tail_redacted
                .contains("definitely_missing_tool_99999")
        );
    }

    #[test]
    fn format_guard_streams_preserves_stdout_failure_summary_when_stderr_exceeds_tail_cap() {
        let secret = "tf_dual_stream_secret_8899";
        let redactor = SecretRedactor::from_entries(&[taskflow_proto::ResolvedSecretEntry {
            alias: "dual_tok".to_string(),
            value: secret.to_string(),
        }]);
        let stdout_block = format!(
            "running 10 tests\nfailures:\n---- failing_中文_case stdout ----\nassertion failed: secret={secret}\ntest result: FAILED. 9 passed; 1 failed;"
        );
        let stderr_noise = format!(
            "{}\nsecret={secret}\nerror: test failed, to rerun pass `-p taskflow-agent-mods --lib`",
            "warning: skipping duplicate package noise line 1234567890\n".repeat(120)
        );
        assert!(stderr_noise.len() > GUARD_OUTPUT_TAIL_MAX_BYTES + 2000);

        let formatted = format_guard_streams_tail_redacted(
            stdout_block.as_bytes(),
            stderr_noise.as_bytes(),
            &redactor,
            Some("[NOTICE] diagnostic header"),
            true,
        );
        assert!(
            formatted.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES,
            "output len={} exceeded {}",
            formatted.len(),
            GUARD_OUTPUT_TAIL_MAX_BYTES
        );
        assert!(formatted.contains("[stdout]"));
        assert!(formatted.contains("[stderr]"));
        assert!(formatted.contains("failing_中文_case"));
        assert!(formatted.contains("test result: FAILED."));
        assert!(formatted.contains("error: test failed"));
        assert!(!formatted.contains(secret));
        assert!(formatted.contains("[REDACTED:dual_tok]"));
    }

    #[test]
    fn failure_priority_preserves_buried_go_test_fail_lines_and_redacts_secrets() {
        let secret = "sk-guard-secret-999888";
        let redactor = SecretRedactor::from_entries(&[ResolvedSecretEntry {
            alias: "g_tok".into(),
            value: secret.into(),
        }]);
        let mut stdout = String::new();
        stdout.push_str("ok  \texample.com/pkg/alpha\t0.012s\n");
        stdout.push_str("--- FAIL: TestStandaloneIngressReconciler (0.14s)\n");
        stdout.push_str(&format!(
            "    reconciler_test.go:42: token={secret} mismatch\n"
        ));
        stdout.push_str("FAIL\texample.com/pkg/compose\t0.150s\n");
        for i in 0..160 {
            stdout.push_str(&format!(
                "ok  \texample.com/pkg/noise/subpackage_{i:03}/deep_path\t0.025s\n"
            ));
        }
        stdout.push_str("FAIL\n");
        assert!(stdout.len() > GUARD_OUTPUT_TAIL_MAX_BYTES + 2000);

        let out = format_guard_streams_tail_redacted(
            stdout.as_bytes(),
            b"make: *** [Makefile:75: test] Error 1\n",
            &redactor,
            None,
            true,
        );
        assert!(
            out.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES,
            "out len={} exceeded {}",
            out.len(),
            GUARD_OUTPUT_TAIL_MAX_BYTES
        );
        assert!(out.contains("[failure-highlights]"), "got: {out}");
        assert!(
            out.contains("--- FAIL: TestStandaloneIngressReconciler"),
            "buried FAIL line must survive truncation: {out}"
        );
        assert!(out.contains("[REDACTED:g_tok]"), "secret must be redacted");
        assert!(!out.contains(secret), "raw secret must never leak");
        assert!(out.contains("FAIL\n"), "tail FAIL summary must survive");

        // Non-failure runs keep plain tail formatting without failure highlights header.
        let passed_out =
            format_guard_streams_tail_redacted(stdout.as_bytes(), b"", &redactor, None, false);
        assert!(!passed_out.contains("[failure-highlights]"));
    }

    #[tokio::test]
    async fn failing_guard_with_noisy_stderr_preserves_stdout_failure_details() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();

        #[cfg(windows)]
        let cmd_str = "python -c \"import sys; print('FAIL_MARKER_TEST_ASSERTION', flush=True); sys.stderr.write(('warning: noisy stderr line ' + 'x'*60 + '\\n') * 120 + 'error: test failed, to rerun pass -p taskflow-agent-mods --lib\\n'); sys.stderr.flush(); sys.exit(101)\"";
        #[cfg(not(windows))]
        let cmd_str = "python3 -c \"import sys; print('FAIL_MARKER_TEST_ASSERTION', flush=True); sys.stderr.write(('warning: noisy stderr line ' + 'x'*60 + '\\n') * 120 + 'error: test failed, to rerun pass -p taskflow-agent-mods --lib\\n'); sys.stderr.flush(); sys.exit(101)\"";

        let policy = mk_policy(vec![mk_rule(
            "noisy-fail-guard",
            vec![],
            GuardCwdScope::Workspace,
            cmd_str,
            GuardEnforcementMode::Required,
        )]);
        let redactor = SecretRedactor::empty();

        let results = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: true,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, GuardRunStatus::Failed);
        assert_eq!(results[0].exit_code, Some(101));
        assert!(results[0].output_tail_redacted.len() <= GUARD_OUTPUT_TAIL_MAX_BYTES);
        assert!(
            results[0]
                .output_tail_redacted
                .contains("FAIL_MARKER_TEST_ASSERTION"),
            "stdout failure marker must survive noisy stderr: {}",
            results[0].output_tail_redacted
        );
        assert!(
            results[0]
                .output_tail_redacted
                .contains("error: test failed"),
            "stderr summary must survive truncation: {}",
            results[0].output_tail_redacted
        );
    }

    #[tokio::test]
    async fn multi_subdir_data_repo_runs_in_each_matched_writable_subrepo_and_skips_readonly() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        let primary_repo = data.join("magiclicense");
        let dep_repo = data.join("magiccommon");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&primary_repo).unwrap();
        std::fs::create_dir_all(&dep_repo).unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "magiclicense".to_string(),
                    display_name: Some("magicLicense".to_string()),
                    mount_path: "magiclicense".to_string(),
                    git_repo_url: "file:///tmp/magiclicense.git".to_string(),
                    base_ref: "master".to_string(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    role: DataRepoRole::Primary,
                    enabled: true,
                },
                DataRepoConfig {
                    repo_id: "magiccommon".to_string(),
                    display_name: Some("magicCommon".to_string()),
                    mount_path: "magiccommon".to_string(),
                    git_repo_url: "file:///tmp/magiccommon.git".to_string(),
                    base_ref: "master".to_string(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    clone_depth: None,
                    role: DataRepoRole::Component,
                    enabled: true,
                },
            ],
            ..Default::default()
        };

        #[cfg(windows)]
        let cwd_cmd = "python -c \"import os,pathlib; print('CWD_LEAF=' + pathlib.Path(os.getcwd()).name + ' REPO_ID=' + os.environ.get('TASKFLOW_REPO_ID','') + ' MOUNT=' + os.environ.get('TASKFLOW_REPO_MOUNT_PATH',''))\"";
        #[cfg(not(windows))]
        let cwd_cmd = "python3 -c \"import os,pathlib; print('CWD_LEAF=' + pathlib.Path(os.getcwd()).name + ' REPO_ID=' + os.environ.get('TASKFLOW_REPO_ID','') + ' MOUNT=' + os.environ.get('TASKFLOW_REPO_MOUNT_PATH',''))\"";

        let policy = mk_policy(vec![mk_rule(
            "go-fmt-check",
            vec!["**/*.go"],
            GuardCwdScope::DataRepo,
            cwd_cmd,
            GuardEnforcementMode::Required,
        )]);
        let redactor = SecretRedactor::empty();
        let changed = vec![
            (Some("magiccommon".to_string()), "pkg/util.go".to_string()),
            (
                Some("magiclicense".to_string()),
                "cmd/license-signer/main.go".to_string(),
            ),
        ];

        let results = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &changed,
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, GuardRunStatus::Passed);
        assert_eq!(results[0].repo_id.as_deref(), Some("magiclicense"));
        assert_eq!(
            results[0].matched_files,
            vec!["cmd/license-signer/main.go".to_string()]
        );
        assert!(
            results[0]
                .output_tail_redacted
                .contains("CWD_LEAF=magiclicense REPO_ID=magiclicense MOUNT=magiclicense"),
            "unexpected output: {}",
            results[0].output_tail_redacted
        );

        // Disabled/missing PDS gracefully skips glob rules on auto-run instead of emitting Error.
        let skipped = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: None,
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(skipped.len(), 1);
        assert_eq!(skipped[0].status, GuardRunStatus::SkippedNoMatch);
    }

    #[tokio::test]
    async fn multi_subdir_data_root_matches_container_relative_paths_only_and_skips_readonly() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(data.join("magiclicense")).unwrap();
        std::fs::create_dir_all(data.join("magiccommon")).unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "magiclicense".to_string(),
                    display_name: None,
                    mount_path: "magiclicense".to_string(),
                    git_repo_url: "file:///tmp/magiclicense.git".to_string(),
                    base_ref: "master".to_string(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    role: DataRepoRole::Primary,
                    enabled: true,
                },
                DataRepoConfig {
                    repo_id: "magiccommon".to_string(),
                    display_name: None,
                    mount_path: "magiccommon".to_string(),
                    git_repo_url: "file:///tmp/magiccommon.git".to_string(),
                    base_ref: "master".to_string(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
                    clone_depth: None,
                    role: DataRepoRole::Component,
                    enabled: true,
                },
            ],
            ..Default::default()
        };

        let bare_globs_policy = mk_policy(vec![
            mk_rule(
                "bare-makefile",
                vec!["Makefile", "web/**"],
                GuardCwdScope::DataRoot,
                "exit 1",
                GuardEnforcementMode::Required,
            ),
            mk_rule(
                "ro-prefixed",
                vec!["magiccommon/**"],
                GuardCwdScope::DataRoot,
                "exit 1",
                GuardEnforcementMode::Required,
            ),
            mk_rule(
                "container-prefixed",
                vec!["magiclicense/web/**"],
                GuardCwdScope::DataRoot,
                "echo CONTAINER_OK",
                GuardEnforcementMode::Required,
            ),
        ]);
        let redactor = SecretRedactor::empty();
        let changed = vec![
            (Some("magiclicense".to_string()), "Makefile".to_string()),
            (
                Some("magiclicense".to_string()),
                "web/assets/app.js".to_string(),
            ),
            (Some("magiccommon".to_string()), "web/lib.js".to_string()),
        ];

        let results = run_governance_guards(GuardExecutionContext {
            policy: &bare_globs_policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &changed,
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;

        assert_eq!(results.len(), 3);
        assert_eq!(results[0].rule_id, "bare-makefile");
        assert_eq!(results[0].status, GuardRunStatus::SkippedNoMatch);
        assert_eq!(results[1].rule_id, "ro-prefixed");
        assert_eq!(results[1].status, GuardRunStatus::SkippedNoMatch);
        assert_eq!(results[2].rule_id, "container-prefixed");
        assert_eq!(results[2].status, GuardRunStatus::Passed);
        assert_eq!(
            results[2].matched_files,
            vec!["magiclicense/web/assets/app.js".to_string()]
        );
    }

    #[tokio::test]
    async fn multi_subdir_selector_normalizes_and_rejects_unsafe_mount_path() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        let api_dir = data.join("services/api");
        let web_dir = data.join("services/web");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&api_dir).unwrap();
        std::fs::create_dir_all(&web_dir).unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "api-svc".to_string(),
                    display_name: None,
                    mount_path: "services/api".to_string(),
                    git_repo_url: "file:///tmp/api.git".to_string(),
                    base_ref: "master".to_string(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    role: DataRepoRole::Primary,
                    enabled: true,
                },
                DataRepoConfig {
                    repo_id: "web-svc".to_string(),
                    display_name: None,
                    mount_path: "services/web".to_string(),
                    git_repo_url: "file:///tmp/web.git".to_string(),
                    base_ref: "master".to_string(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    role: DataRepoRole::Component,
                    enabled: true,
                },
            ],
            ..Default::default()
        };

        let mut rule = mk_rule(
            "api-only-go",
            vec!["**/*.go"],
            GuardCwdScope::DataRepo,
            "echo API_OK",
            GuardEnforcementMode::Required,
        );
        rule.repo_selector = Some("./services\\api/".to_string());
        let policy = mk_policy(vec![rule]);
        let redactor = SecretRedactor::empty();
        let changed = vec![
            (Some("api-svc".to_string()), "cmd/server.go".to_string()),
            (Some("web-svc".to_string()), "cmd/other.go".to_string()),
        ];

        let results = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &changed,
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, GuardRunStatus::Passed);
        assert_eq!(results[0].repo_id.as_deref(), Some("api-svc"));

        let mut bad_pds = pds.clone();
        bad_pds.repos[0].mount_path = "../escape".to_string();
        let bad_res = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&bad_pds),
            ws_changed_files: &[],
            data_changed_files: &changed,
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(bad_res.len(), 1);
        assert_eq!(bad_res[0].status, GuardRunStatus::Error);
    }

    #[test]
    fn resolve_rule_targets_multi_subdir_skips_untouched_and_missing_stack_markers() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(data.join("magiccommon")).unwrap();
        std::fs::create_dir_all(data.join("magicdatahub")).unwrap();
        std::fs::create_dir_all(data.join("zhiweave-deploy")).unwrap();
        std::fs::write(data.join("magiccommon/go.mod"), "module magiccommon\n").unwrap();
        std::fs::write(data.join("magiccommon/Makefile"), "test:\n\t@true\n").unwrap();
        std::fs::write(data.join("magicdatahub/Cargo.toml"), "[package]\n").unwrap();
        std::fs::write(data.join("magicdatahub/Makefile"), "test:\n\t@true\n").unwrap();

        let mk_repo = |id: &str, role: DataRepoRole| DataRepoConfig {
            repo_id: id.into(),
            display_name: None,
            mount_path: id.into(),
            git_repo_url: format!("file:///tmp/{id}.git"),
            base_ref: "master".into(),
            work_branch: None,
            credential_ref: None,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            clone_depth: None,
            role,
            enabled: true,
        };
        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                mk_repo("magiccommon", DataRepoRole::Primary),
                mk_repo("magicdatahub", DataRepoRole::Component),
                mk_repo("zhiweave-deploy", DataRepoRole::Component),
            ],
            ..Default::default()
        };
        let changed = vec![(Some("magiccommon".into()), "README.md".into())];
        let redactor = SecretRedactor::empty();

        let cargo_rule = mk_rule(
            "rust-cargo-check-test",
            vec![],
            GuardCwdScope::DataRepo,
            "cargo test --workspace --lib",
            GuardEnforcementMode::Advisory,
        );
        let policy_empty = mk_policy(vec![]);

        let ctx_auto = GuardExecutionContext {
            policy: &policy_empty,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &changed,
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        };
        let skip = match resolve_rule_targets(&cargo_rule, None, &ctx_auto) {
            Err(ev) => ev,
            Ok(_) => panic!("bare cargo rule must skip when Rust repo is untouched"),
        };
        assert_eq!(skip.status, GuardRunStatus::SkippedNoMatch);

        let make_rule = mk_rule(
            "platform-governance-check",
            vec![],
            GuardCwdScope::DataRepo,
            "make test",
            GuardEnforcementMode::Advisory,
        );
        let make_targets = resolve_rule_targets(&make_rule, None, &ctx_auto).unwrap();
        let make_ids: Vec<_> = make_targets
            .iter()
            .filter_map(|t| t.repo_id.as_deref())
            .collect();
        assert_eq!(make_ids, vec!["magiccommon"]);

        let ctx_manual = GuardExecutionContext {
            manual_run: true,
            ..ctx_auto
        };
        let manual_targets = resolve_rule_targets(&cargo_rule, None, &ctx_manual).unwrap();
        let manual_ids: Vec<_> = manual_targets
            .iter()
            .filter_map(|t| t.repo_id.as_deref())
            .collect();
        assert_eq!(manual_ids, vec!["magicdatahub"]);

        // [F-01] Empty-glob MultiSubdir DATA_REPO rule must fail closed on changed_files_error.
        let ctx_err = GuardExecutionContext {
            policy: &policy_empty,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: Some("git diff failed"),
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        };
        let err_ev = match resolve_rule_targets(&make_rule, None, &ctx_err) {
            Err(ev) => ev,
            Ok(_) => panic!("multi-subdir empty-glob rule must fail closed on changed_files_error"),
        };
        assert_eq!(err_ev.status, GuardRunStatus::Error);
        assert!(
            err_ev.output_tail_redacted.contains("git diff failed"),
            "unexpected error tail: {}",
            err_ev.output_tail_redacted
        );

        // [F-02] Subdirectory / custom-manifest commands must not require root-level implicit markers.
        let sub_repo = data.join("poly-sub");
        std::fs::create_dir_all(sub_repo.join("frontend")).unwrap();
        std::fs::create_dir_all(sub_repo.join("rust")).unwrap();
        std::fs::create_dir_all(sub_repo.join("api")).unwrap();
        std::fs::create_dir_all(sub_repo.join("sub")).unwrap();
        std::fs::write(sub_repo.join("frontend/package.json"), "{}\n").unwrap();
        std::fs::write(sub_repo.join("rust/Cargo.toml"), "[package]\n").unwrap();
        std::fs::write(sub_repo.join("api/go.mod"), "module api\n").unwrap();
        std::fs::write(sub_repo.join("sub/Makefile"), "test:\n\t@true\n").unwrap();
        let pds_sub = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![mk_repo("poly-sub", DataRepoRole::Primary)],
            ..Default::default()
        };
        let sub_changed = vec![(Some("poly-sub".into()), "frontend/app.js".into())];
        let ctx_sub = GuardExecutionContext {
            policy: &policy_empty,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds_sub),
            ws_changed_files: &[],
            data_changed_files: &sub_changed,
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        };
        for cmd in [
            "npm --prefix frontend test",
            "pnpm --dir frontend test",
            "yarn --cwd frontend test",
            "cargo test --manifest-path rust/Cargo.toml",
            "go -C api test ./...",
            "make -C sub test",
            "make -f build/ci.mk test",
        ] {
            let sub_rule = mk_rule(
                "subdir-check",
                vec![],
                GuardCwdScope::DataRepo,
                cmd,
                GuardEnforcementMode::Advisory,
            );
            let hits = resolve_rule_targets(&sub_rule, None, &ctx_sub)
                .unwrap_or_else(|e| panic!("subdir command {cmd:?} was wrongly skipped: {e:?}"));
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].repo_id.as_deref(), Some("poly-sub"));
        }
    }

    #[tokio::test]
    async fn multi_subdir_manual_run_skips_unrelated_subrepos_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        let go_dir = data.join("go-svc");
        let rust_dir = data.join("rust-svc");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&go_dir).unwrap();
        std::fs::create_dir_all(rust_dir.join("src")).unwrap();
        std::fs::write(go_dir.join("main.go"), "package main\n").unwrap();
        std::fs::write(rust_dir.join("src/lib.rs"), "pub fn ok() {}\n").unwrap();

        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "go-svc".to_string(),
                    display_name: None,
                    mount_path: "go-svc".to_string(),
                    git_repo_url: "file:///tmp/go.git".to_string(),
                    base_ref: "master".to_string(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    role: DataRepoRole::Primary,
                    enabled: true,
                },
                DataRepoConfig {
                    repo_id: "rust-svc".to_string(),
                    display_name: None,
                    mount_path: "rust-svc".to_string(),
                    git_repo_url: "file:///tmp/rust.git".to_string(),
                    base_ref: "master".to_string(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    role: DataRepoRole::Component,
                    enabled: true,
                },
            ],
            ..Default::default()
        };

        let policy = mk_policy(vec![
            mk_rule(
                "go-check",
                vec!["**/*.go"],
                GuardCwdScope::DataRepo,
                "echo GO_REPO",
                GuardEnforcementMode::Required,
            ),
            mk_rule(
                "rust-check",
                vec!["**/*.rs"],
                GuardCwdScope::DataRepo,
                "echo RUST_REPO",
                GuardEnforcementMode::Required,
            ),
            mk_rule(
                "fe-missing",
                vec!["frontend/**"],
                GuardCwdScope::DataRepo,
                "exit 1",
                GuardEnforcementMode::Required,
            ),
        ]);
        let redactor = SecretRedactor::empty();
        let results = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: true,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;

        assert_eq!(results.len(), 3);
        let go_runs: Vec<_> = results.iter().filter(|r| r.rule_id == "go-check").collect();
        let rust_runs: Vec<_> = results
            .iter()
            .filter(|r| r.rule_id == "rust-check")
            .collect();
        let fe_runs: Vec<_> = results
            .iter()
            .filter(|r| r.rule_id == "fe-missing")
            .collect();
        assert_eq!(go_runs.len(), 1);
        assert_eq!(go_runs[0].status, GuardRunStatus::Passed);
        assert_eq!(go_runs[0].repo_id.as_deref(), Some("go-svc"));
        assert_eq!(rust_runs.len(), 1);
        assert_eq!(rust_runs[0].status, GuardRunStatus::Passed);
        assert_eq!(rust_runs[0].repo_id.as_deref(), Some("rust-svc"));
        assert_eq!(fe_runs.len(), 1);
        assert_eq!(fe_runs[0].status, GuardRunStatus::SkippedNoMatch);
    }

    #[tokio::test]
    async fn multi_subdir_data_root_empty_globs_and_single_root_data_repo_env() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(data.join("repo-a")).unwrap();

        let multi_pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![DataRepoConfig {
                repo_id: "repo-a".to_string(),
                display_name: None,
                mount_path: "repo-a".to_string(),
                git_repo_url: "file:///tmp/repo-a.git".to_string(),
                base_ref: "master".to_string(),
                work_branch: None,
                credential_ref: None,
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                clone_depth: None,
                role: DataRepoRole::Primary,
                enabled: true,
            }],
            ..Default::default()
        };

        #[cfg(windows)]
        let root_cmd = "python -c \"import os,pathlib; print('CONTAINER_OK:' + pathlib.Path(os.getcwd()).name)\"";
        #[cfg(not(windows))]
        let root_cmd = "python3 -c \"import os,pathlib; print('CONTAINER_OK:' + pathlib.Path(os.getcwd()).name)\"";

        let multi_policy = mk_policy(vec![mk_rule(
            "root-empty-globs",
            vec![],
            GuardCwdScope::DataRoot,
            root_cmd,
            GuardEnforcementMode::Required,
        )]);
        let redactor = SecretRedactor::empty();
        let multi_res = run_governance_guards(GuardExecutionContext {
            policy: &multi_policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&multi_pds),
            ws_changed_files: &[],
            data_changed_files: &[(Some("repo-a".to_string()), "src/main.rs".to_string())],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(multi_res.len(), 1);
        assert_eq!(multi_res[0].status, GuardRunStatus::Passed);
        assert_eq!(multi_res[0].repo_id, None);
        assert!(
            multi_res[0]
                .output_tail_redacted
                .contains("CONTAINER_OK:data"),
            "unexpected output: {}",
            multi_res[0].output_tail_redacted
        );

        let single_pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            ..Default::default()
        };
        #[cfg(windows)]
        let env_cmd = "python -c \"import os,pathlib; print('REPO_DIR=' + os.environ.get('TASKFLOW_REPO_DIR','') + ';CWD=' + pathlib.Path(os.getcwd()).name)\"";
        #[cfg(not(windows))]
        let env_cmd = "python3 -c \"import os,pathlib; print('REPO_DIR=' + os.environ.get('TASKFLOW_REPO_DIR','') + ';CWD=' + pathlib.Path(os.getcwd()).name)\"";
        let single_policy = mk_policy(vec![mk_rule(
            "single-repo-env",
            vec!["**/*.rs"],
            GuardCwdScope::DataRepo,
            env_cmd,
            GuardEnforcementMode::Required,
        )]);
        let single_res = run_governance_guards(GuardExecutionContext {
            policy: &single_policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&single_pds),
            ws_changed_files: &[],
            data_changed_files: &[(None, "src/lib.rs".to_string())],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(single_res.len(), 1);
        assert_eq!(single_res[0].status, GuardRunStatus::Passed);
        assert_eq!(single_res[0].repo_id, None);
        let canonical_data =
            crate::runtime_resources::strip_win_verbatim(&std::fs::canonicalize(&data).unwrap());
        let expected_repo_env = format!("REPO_DIR={};CWD=data", canonical_data.to_string_lossy());
        assert!(
            single_res[0]
                .output_tail_redacted
                .contains(&expected_repo_env),
            "expected {}, got {}",
            expected_repo_env,
            single_res[0].output_tail_redacted
        );
    }

    #[test]
    fn guard_executed_at_now_formats_rfc3339_millis_utc() {
        let ts = super::guard_executed_at_now();
        assert!(ts.ends_with('Z'), "expected UTC Z suffix: {ts}");
        assert_eq!(ts.len(), 24, "expected YYYY-MM-DDTHH:MM:SS.mmmZ: {ts}");
        assert_eq!(ts.as_bytes()[19], b'.', "expected millis dot: {ts}");
        assert!(
            ts.as_bytes()[20..23].iter().all(u8::is_ascii_digit),
            "expected 3 millisecond digits: {ts}"
        );
        chrono::DateTime::parse_from_rfc3339(&ts)
            .unwrap_or_else(|e| panic!("invalid RFC3339 timestamp '{ts}': {e}"));
    }

    #[test]
    fn cargo_workspace_lib_scoping_narrows_to_affected_crates_and_reverse_deps() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(
            root.join("Cargo.toml"),
            r#"
[workspace]
members = [
    "crates/proto",
    "crates/storage",
    "crates/control-mods",
    "crates/agent-mods",
    "bins/control",
]
"#,
        )
        .unwrap();

        let mk_crate = |rel: &str, toml: &str, has_lib: bool| {
            let p = root.join(rel);
            std::fs::create_dir_all(p.join("src")).unwrap();
            std::fs::write(p.join("Cargo.toml"), toml).unwrap();
            if has_lib {
                std::fs::write(p.join("src/lib.rs"), "").unwrap();
            } else {
                std::fs::write(p.join("src/main.rs"), "fn main() {}").unwrap();
            }
        };
        mk_crate(
            "crates/proto",
            "[package]\nname = \"proto\"\nversion = \"0.1.0\"\n",
            true,
        );
        mk_crate(
            "crates/storage",
            "[package]\nname = \"storage\"\nversion = \"0.1.0\"\n[dependencies]\nproto.workspace = true\n",
            true,
        );
        mk_crate(
            "crates/control-mods",
            "[package]\nname = \"control-mods\"\nversion = \"0.1.0\"\n[dependencies]\nproto = { path = \"../proto\" }\nstorage.workspace = true\n",
            true,
        );
        mk_crate(
            "crates/agent-mods",
            "[package]\nname = \"agent-mods\"\nversion = \"0.1.0\"\n[dependencies]\nproto.workspace = true\n",
            true,
        );
        mk_crate(
            "bins/control",
            "[package]\nname = \"control\"\nversion = \"0.1.0\"\n[dependencies]\ncontrol-mods.workspace = true\n",
            false,
        );

        let rule = mk_rule(
            "rust-lib-unit",
            vec!["**/*.rs", "**/Cargo.toml"],
            GuardCwdScope::DataRepo,
            "cargo test --workspace --lib --locked -- --test-threads=4",
            GuardEnforcementMode::Advisory,
        );

        // 1. Touch control-mods only -> scoped to control-mods (binary bin crate excluded)
        match try_scope_cargo_workspace_lib_test(
            &rule,
            root,
            &["crates/control-mods/src/lib.rs".to_string()],
            false,
        ) {
            CargoLibScopeDecision::Scoped {
                command,
                scope_note,
            } => {
                assert_eq!(
                    command,
                    "cargo test -p control-mods --lib --locked -- --test-threads=4"
                );
                assert_eq!(scope_note, "scoped: control-mods");
            }
            _ => panic!("expected scoped control-mods"),
        }

        // 2. Touch storage -> storage + control-mods (not agent-mods)
        match try_scope_cargo_workspace_lib_test(
            &rule,
            root,
            &["crates/storage/src/lib.rs".to_string()],
            false,
        ) {
            CargoLibScopeDecision::Scoped {
                command,
                scope_note,
            } => {
                assert_eq!(
                    command,
                    "cargo test -p control-mods -p storage --lib --locked -- --test-threads=4"
                );
                assert_eq!(scope_note, "scoped: control-mods, storage");
            }
            _ => panic!("expected scoped control-mods + storage"),
        }

        // 3. Touch proto -> all 4 lib crates -> FullWorkspace
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                root,
                &["crates/proto/src/lib.rs".to_string()],
                false,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));

        // 4. Touch integration tests only -> Skip
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                root,
                &["crates/control-mods/tests/e2e.rs".to_string()],
                false,
            ),
            CargoLibScopeDecision::Skip(_)
        ));

        // 5. Touch binary crate only -> Skip
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                root,
                &["bins/control/src/main.rs".to_string()],
                false,
            ),
            CargoLibScopeDecision::Skip(_)
        ));

        // 6. Touch root Cargo.toml -> fail-closed FullWorkspace
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(&rule, root, &["Cargo.toml".to_string()], false),
            CargoLibScopeDecision::FullWorkspace
        ));

        // 7. manual_run=true never scopes
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                root,
                &["crates/control-mods/src/lib.rs".to_string()],
                true,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));
    }

    #[tokio::test]
    async fn parallel_lanes_run_cargo_and_node_concurrently_and_emit_progress_snapshots() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();

        assert_eq!(
            classify_guard_lane("cargo fmt --all -- --check", &ws),
            format!("cargo-fmt-check:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("cargo clippy --workspace --locked", &ws),
            format!("cargo:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("node --check a.js && node b.mjs", &ws),
            format!("node:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("python3 -c \"print('ok')\"", &ws),
            format!("serial:{}", ws.display())
        );

        let policy = mk_policy(vec![
            mk_rule(
                "r1-cargo-fmt",
                vec![],
                GuardCwdScope::Workspace,
                "cargo --version",
                GuardEnforcementMode::Required,
            ),
            mk_rule(
                "r2-node",
                vec![],
                GuardCwdScope::Workspace,
                "node -e \"console.log('ok')\"",
                GuardEnforcementMode::Required,
            ),
            mk_rule(
                "r3-skip",
                vec!["**/*.nope"],
                GuardCwdScope::Workspace,
                "echo never",
                GuardEnforcementMode::Advisory,
            ),
        ]);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let redactor = SecretRedactor::empty();
        let results = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &["README.md".to_string()],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: Some(tx),
            repo_pre_heads: None,
        })
        .await;

        assert_eq!(results.len(), 3);
        assert_eq!(results[0].rule_id, "r1-cargo-fmt");
        assert_eq!(results[1].rule_id, "r2-node");
        assert_eq!(results[2].rule_id, "r3-skip");
        assert_eq!(results[2].status, GuardRunStatus::SkippedNoMatch);

        let mut snapshots = Vec::new();
        while let Ok(snap) = rx.try_recv() {
            snapshots.push(snap);
        }
        assert!(
            snapshots.len() >= 3,
            "expected initial + running + terminal progress snapshots, got {}",
            snapshots.len()
        );
        assert!(snapshots.iter().any(|s| {
            s.iter()
                .any(|it| it.status == "PENDING" || it.status == "RUNNING")
        }));
        let last = snapshots.last().unwrap();
        assert_eq!(last[0].rule_id, "r1-cargo-fmt");
        assert_eq!(last[1].rule_id, "r2-node");
        assert_eq!(last[2].status, "SKIPPED_NO_MATCH");
        assert!(
            last.iter()
                .all(|it| it.status != "RUNNING" && it.status != "PENDING")
        );
    }

    #[test]
    fn classify_guard_lane_handles_export_prefix_and_single_amp_or_subshell() {
        let ws = PathBuf::from("/tmp/ws-lane-check");
        assert_eq!(
            classify_guard_lane("export RUST_MIN_STACK=1048576; cargo test --locked", &ws),
            format!("cargo:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("export A=1; export B=2; cargo fmt --all -- --check", &ws),
            format!("cargo-fmt-check:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("FOO=\"a b\"; node --check a.js", &ws),
            format!("node:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("cargo test &", &ws),
            format!("serial:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("(cargo test)", &ws),
            format!("serial:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("cargo test | tee out.log", &ws),
            format!("serial:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("cargo build && ./script.sh", &ws),
            format!("serial:{}", ws.display())
        );
        assert_eq!(
            classify_guard_lane("export", &ws),
            format!("serial:{}", ws.display())
        );
    }

    #[tokio::test]
    async fn same_cwd_serial_lane_never_overlaps_with_parallel_lanes() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let log_file = ws.join("spans.log");
        let log_path_str = log_file.to_string_lossy().replace('\\', "/");

        #[cfg(windows)]
        let py = "python";
        #[cfg(not(windows))]
        let py = "python3";
        let serial_cmd = format!(
            "{py} -c \"import time; f=open('{log_path_str}','a'); f.write('serial_start'+chr(10)); f.flush(); time.sleep(0.15); f.write('serial_end'+chr(10)); f.close()\""
        );
        let node_cmd = format!(
            "node -e \"const fs=require('fs');const nl=String.fromCharCode(10);fs.appendFileSync('{log_path_str}','node_start'+nl);setTimeout(()=>{{fs.appendFileSync('{log_path_str}','node_end'+nl);}},150);\""
        );
        assert_eq!(classify_guard_lane_kind(&node_cmd), GuardLaneKind::Node);
        assert_eq!(classify_guard_lane_kind(&serial_cmd), GuardLaneKind::Serial);
        let policy = mk_policy(vec![
            mk_rule(
                "r1-serial-first",
                vec![],
                GuardCwdScope::Workspace,
                &serial_cmd,
                GuardEnforcementMode::Required,
            ),
            mk_rule(
                "r2-node-parallel",
                vec![],
                GuardCwdScope::Workspace,
                &node_cmd,
                GuardEnforcementMode::Required,
            ),
        ]);
        let redactor = SecretRedactor::empty();
        let results = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &["a.js".to_string()],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].rule_id, "r1-serial-first");
        assert_eq!(results[1].rule_id, "r2-node-parallel");
        assert_eq!(results[0].status, GuardRunStatus::Passed);
        assert_eq!(results[1].status, GuardRunStatus::Passed);

        let content = std::fs::read_to_string(&log_file).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        // Phase 1 (node) MUST start and complete strictly before Phase 2 (serial) begins.
        assert_eq!(
            lines,
            vec!["node_start", "node_end", "serial_start", "serial_end"],
            "expected strictly non-overlapping node->serial execution order, got {content:?}"
        );
    }

    #[tokio::test]
    async fn cargo_workspace_lib_scoping_fails_closed_on_unfiltered_files_root_package_aliases_and_multiline_tables()
     {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&root).unwrap();

        let write_ws_toml = |extra: &str| {
            std::fs::write(
                root.join("Cargo.toml"),
                format!(
                    r#"
[workspace]
members = [
    "crates/proto",
    "crates/storage",
    "crates/control-mods",
    "crates/agent-mods",
    "bins/control",
]
{extra}
"#
                ),
            )
            .unwrap();
        };
        write_ws_toml("");

        let mk_crate = |rel: &str, toml: &str, has_lib: bool| {
            let p = root.join(rel);
            std::fs::create_dir_all(p.join("src")).unwrap();
            std::fs::write(p.join("Cargo.toml"), toml).unwrap();
            if has_lib {
                std::fs::write(p.join("src/lib.rs"), "").unwrap();
            } else {
                std::fs::write(p.join("src/main.rs"), "fn main() {}").unwrap();
            }
        };
        mk_crate(
            "crates/proto",
            "[package]\nname = \"proto\"\nversion = \"0.1.0\"\n",
            true,
        );
        mk_crate(
            "crates/storage",
            "[package]\nname = \"storage\"\nversion = \"0.1.0\"\n[dependencies]\nproto.workspace = true\n",
            true,
        );
        mk_crate(
            "crates/control-mods",
            "[package]\nname = \"control-mods\"\nversion = \"0.1.0\"\n[dependencies]\nproto = { path = \"../proto\" }\nstorage.workspace = true\n",
            true,
        );
        mk_crate(
            "crates/agent-mods",
            "[package]\nname = \"agent-mods\"\nversion = \"0.1.0\"\n[dependencies]\nproto.workspace = true\n",
            true,
        );
        mk_crate(
            "bins/control",
            "[package]\nname = \"control\"\nversion = \"0.1.0\"\n[dependencies]\ncontrol-mods.workspace = true\n",
            false,
        );

        let rule = mk_rule(
            "rust-lib-unit",
            vec!["**/*.rs"],
            GuardCwdScope::DataRepo,
            "cargo test --workspace --lib --locked -- --test-threads=4",
            GuardEnforcementMode::Advisory,
        );
        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            ..Default::default()
        };
        let redactor = SecretRedactor::empty();

        // 1. End-to-end: glob is ["**/*.rs"], repo also changed Cargo.lock -> all_repo_changed_files
        // includes Cargo.lock so scoping MUST fail closed to FullWorkspace (no "-p" scope_note).
        let (tx1, mut rx1) = tokio::sync::mpsc::unbounded_channel();
        let _ = run_governance_guards(GuardExecutionContext {
            policy: &mk_policy(vec![rule.clone()]),
            workspace_dir: &ws,
            data_dir: Some(&root),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &[
                (None, "Cargo.lock".to_string()),
                (None, "crates/control-mods/src/lib.rs".to_string()),
            ],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: Some(tx1),
            repo_pre_heads: None,
        })
        .await;
        let first_snap = rx1.try_recv().unwrap();
        assert_eq!(
            first_snap[0].scope_note, None,
            "Cargo.lock outside glob must force FullWorkspace, got {:?}",
            first_snap[0].scope_note
        );

        // 2. End-to-end: migration SQL inside storage + bin crate main.rs (glob only **/*.rs)
        // must NOT skip; must scope to control-mods + storage.
        let (tx2, mut rx2) = tokio::sync::mpsc::unbounded_channel();
        let _ = run_governance_guards(GuardExecutionContext {
            policy: &mk_policy(vec![rule.clone()]),
            workspace_dir: &ws,
            data_dir: Some(&root),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &[
                (None, "crates/storage/migrations/001.sql".to_string()),
                (None, "bins/control/src/main.rs".to_string()),
            ],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: Some(tx2),
            repo_pre_heads: None,
        })
        .await;
        let second_snap = rx2.try_recv().unwrap();
        assert_eq!(
            second_snap[0].scope_note.as_deref(),
            Some("scoped: control-mods, storage")
        );

        // 3. Root README.md + control-mods/src/lib.rs -> still scopes to control-mods.
        match try_scope_cargo_workspace_lib_test(
            &rule,
            &root,
            &[
                "README.md".to_string(),
                "crates/control-mods/src/lib.rs".to_string(),
            ],
            false,
        ) {
            CargoLibScopeDecision::Scoped { scope_note, .. } => {
                assert_eq!(scope_note, "scoped: control-mods");
            }
            _ => panic!("expected scoped control-mods with root README.md"),
        }

        // 4. Non-virtual root [package] -> FullWorkspace.
        write_ws_toml("[package]\nname = \"root-pkg\"\nversion = \"0.1.0\"\n");
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                &root,
                &["crates/control-mods/src/lib.rs".to_string()],
                false,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));

        // 5. [workspace.dependencies] package rename alias -> FullWorkspace.
        write_ws_toml(
            "[workspace.dependencies]\naliased = { package = \"proto\", path = \"crates/proto\" }\n",
        );
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                &root,
                &["crates/control-mods/src/lib.rs".to_string()],
                false,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));

        // 6. Member Cargo.toml multiline inline table -> FullWorkspace.
        write_ws_toml("");
        std::fs::write(
            root.join("crates/control-mods/Cargo.toml"),
            "[package]\nname = \"control-mods\"\nversion = \"0.1.0\"\n[dependencies]\nproto = {\n workspace = true\n}\n",
        )
        .unwrap();
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                &root,
                &["crates/control-mods/src/lib.rs".to_string()],
                false,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));

        // Reset clean control-mods Cargo.toml for external-file embed & allowlist tests.
        std::fs::write(
            root.join("crates/control-mods/Cargo.toml"),
            "[package]\nname = \"control-mods\"\nversion = \"0.1.0\"\n[dependencies]\nproto = { path = \"../proto\" }\nstorage = { path = \"../storage\" }\n",
        )
        .unwrap();
        std::fs::create_dir_all(root.join("frontend/src")).unwrap();
        std::fs::create_dir_all(root.join("frontend/tests")).unwrap();
        std::fs::create_dir_all(root.join("docs")).unwrap();
        std::fs::write(root.join("frontend/src/app.js"), "console.log('ok');\n").unwrap();
        std::fs::write(
            root.join("crates/control-mods/src/embedded_ui.rs"),
            "const APP: &[u8] = include_bytes!(\"../../../frontend/src/app.js\");\n// include_str!(\"../../../scripts/commented.sh\");\nconst _DESC: &str = \"include_str!(\\\"../../../scripts/quoted.sh\\\")\";\n",
        )
        .unwrap();

        // 7. Embedded frontend/src/app.js scopes to owning lib crate (control-mods).
        match try_scope_cargo_workspace_lib_test(
            &rule,
            &root,
            &["frontend/src/app.js".to_string()],
            false,
        ) {
            CargoLibScopeDecision::Scoped { scope_note, .. } => {
                assert_eq!(scope_note, "scoped: control-mods");
            }
            other => {
                panic!("expected scoped control-mods for embedded frontend file, got {other:?}")
            }
        }

        // 8. Safe non-Rust docs/ and frontend/tests/ files alongside control-mods/src/lib.rs still scope.
        match try_scope_cargo_workspace_lib_test(
            &rule,
            &root,
            &[
                "docs/design.md".to_string(),
                "frontend/tests/demo.test.mjs".to_string(),
                "crates/control-mods/src/lib.rs".to_string(),
            ],
            false,
        ) {
            CargoLibScopeDecision::Scoped { scope_note, .. } => {
                assert_eq!(scope_note, "scoped: control-mods");
            }
            other => panic!("expected scoped control-mods with safe external files, got {other:?}"),
        }

        // 9. Unreferenced unknown external file or Rust/lock/config external file fails closed.
        for fail_closed_file in [
            "scripts/unreferenced.sh",
            "Cargo.lock",
            ".cargo/config.toml",
            "tools/extra.rs",
        ] {
            assert!(
                matches!(
                    try_scope_cargo_workspace_lib_test(
                        &rule,
                        &root,
                        &[
                            fail_closed_file.to_string(),
                            "crates/control-mods/src/lib.rs".to_string(),
                        ],
                        false,
                    ),
                    CargoLibScopeDecision::FullWorkspace
                ),
                "expected FullWorkspace for {fail_closed_file}"
            );
        }

        // 10. Opaque include_str! macro arg or lib build.rs fails closed for safe external files.
        std::fs::write(
            root.join("crates/control-mods/src/embedded_ui.rs"),
            "const DYN: &str = include_str!(env!(\"DYNAMIC_ASSET\"));\n",
        )
        .unwrap();
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                &root,
                &[
                    "docs/design.md".to_string(),
                    "crates/control-mods/src/lib.rs".to_string(),
                ],
                false,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));
        std::fs::write(
            root.join("crates/control-mods/src/embedded_ui.rs"),
            "const APP: &[u8] = include_bytes!(\"../../../frontend/src/app.js\");\n",
        )
        .unwrap();
        std::fs::write(root.join("crates/control-mods/build.rs"), "fn main() {}\n").unwrap();
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                &root,
                &[
                    "docs/design.md".to_string(),
                    "crates/control-mods/src/lib.rs".to_string(),
                ],
                false,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));

        // 11. Literal by_path hit in control-mods MUST still fail closed when another lib crate
        // (storage) has an opaque embed marker (build.rs).
        std::fs::remove_file(root.join("crates/control-mods/build.rs")).unwrap();
        let storage_build_rs = root.join("crates/storage/build.rs");
        std::fs::write(&storage_build_rs, "fn main() {}\n").unwrap();
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                &root,
                &["frontend/src/app.js".to_string()],
                false,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));
        std::fs::remove_file(&storage_build_rs).unwrap();

        // 12. Custom [lib] path outside src/ marks member opaque and fails closed.
        let storage_toml_path = root.join("crates/storage/Cargo.toml");
        let orig_storage_toml = std::fs::read_to_string(&storage_toml_path).unwrap();
        std::fs::write(
            &storage_toml_path,
            format!("{orig_storage_toml}\n[lib]\npath = \"alt/lib.rs\"\n"),
        )
        .unwrap();
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                &root,
                &["frontend/src/app.js".to_string()],
                false,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));
        assert!(matches!(
            try_scope_cargo_workspace_lib_test(
                &rule,
                &root,
                &[
                    "docs/design.md".to_string(),
                    "crates/control-mods/src/lib.rs".to_string(),
                ],
                false,
            ),
            CargoLibScopeDecision::FullWorkspace
        ));
        std::fs::write(&storage_toml_path, &orig_storage_toml).unwrap();

        // 13. Symlink under src/ triggers fail-closed FullWorkspace (Unix only for Windows CI).
        #[cfg(unix)]
        {
            let linked_rs = root.join("crates/storage/src/linked.rs");
            std::os::unix::fs::symlink(root.join("crates/storage/src/lib.rs"), &linked_rs).unwrap();
            assert!(matches!(
                try_scope_cargo_workspace_lib_test(
                    &rule,
                    &root,
                    &["frontend/src/app.js".to_string()],
                    false,
                ),
                CargoLibScopeDecision::FullWorkspace
            ));
            std::fs::remove_file(&linked_rs).unwrap();
        }
    }

    #[test]
    fn scan_rs_embedded_paths_handles_escaped_single_quote_and_multibyte_utf8_chars() {
        let mut index = WorkspaceEmbedIndex::default();
        let src = concat!(
            "fn f<'a>(s: &'a str) -> &'a str { s }\n",
            "const P: [char; 2] = ['\\'', '\\\"'];\n",
            "const Q: [char; 2] = ['中', '\\\"'];\n",
            "const E: [char; 2] = ['🦀', '\\\"'];\n",
            "const U: char = '\\u{4E2D}';\n",
            "const X: char = '\\x27';\n",
            "const FAKE: &str = \"include_str!(\\\"fake.txt\\\")\";\n",
            "const REAL: &str = include_str!(\"after_chars.txt\");\n",
        );
        scan_rs_embedded_paths(src, "crates/demo/src", "demo", &mut index);
        assert!(
            index
                .by_path
                .contains_key("crates/demo/src/after_chars.txt"),
            "expected after_chars.txt in index: {:?}",
            index.by_path
        );
        assert!(
            !index.by_path.contains_key("crates/demo/src/fake.txt"),
            "must not match fake.txt inside string literal: {:?}",
            index.by_path
        );
        assert!(
            !index.opaque_embed_members.contains("demo"),
            "must not mark demo opaque: {:?}",
            index.opaque_embed_members
        );
    }

    #[test]
    fn resolve_rule_targets_enforces_repo_markers_and_multi_negated_selector() {
        let tmp = tempfile::tempdir().unwrap();
        let ws_dir = tmp.path().join("ws");
        let data_dir = tmp.path().join("data");
        std::fs::create_dir_all(&ws_dir).unwrap();
        std::fs::create_dir_all(data_dir.join("magicbase")).unwrap();
        std::fs::create_dir_all(data_dir.join("magicwebportal")).unwrap();
        std::fs::create_dir_all(data_dir.join("magicdatahub")).unwrap();
        std::fs::write(data_dir.join("magicbase/go.mod"), "module magicbase\n").unwrap();
        std::fs::write(data_dir.join("magicwebportal/package.json"), "{}\n").unwrap();
        std::fs::write(data_dir.join("magicdatahub/Cargo.toml"), "[package]\n").unwrap();
        std::fs::write(data_dir.join("magicbase/Makefile"), "test:\n\t@true\n").unwrap();
        std::fs::write(data_dir.join("magicwebportal/Makefile"), "test:\n\t@true\n").unwrap();
        std::fs::write(data_dir.join("magicdatahub/Makefile"), "test:\n\t@true\n").unwrap();

        let pds = taskflow_proto::ProcessDataStoreConfig {
            enabled: true,
            layout_mode: taskflow_proto::DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                taskflow_proto::DataRepoConfig {
                    repo_id: "magicbase".into(),
                    mount_path: "magicbase".into(),
                    git_repo_url: "https://example.com/magicbase.git".into(),
                    ..Default::default()
                },
                taskflow_proto::DataRepoConfig {
                    repo_id: "magicwebportal".into(),
                    mount_path: "magicwebportal".into(),
                    git_repo_url: "https://example.com/magicwebportal.git".into(),
                    ..Default::default()
                },
                taskflow_proto::DataRepoConfig {
                    repo_id: "magicdatahub".into(),
                    mount_path: "magicdatahub".into(),
                    git_repo_url: "https://example.com/magicdatahub.git".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let changed = vec![
            (Some("magicbase".into()), "Makefile".into()),
            (Some("magicwebportal".into()), "Makefile".into()),
            (Some("magicdatahub".into()), "Makefile".into()),
        ];
        let redactor = SecretRedactor::empty();
        let ctx = GuardExecutionContext {
            policy: &EffectiveGovernancePolicy::default(),
            workspace_dir: &ws_dir,
            data_dir: Some(&data_dir),
            process_data_store: Some(&pds),
            ws_changed_files: &[],
            data_changed_files: &changed,
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        };
        let mut gs_builder = GlobSetBuilder::new();
        gs_builder.add(Glob::new("Makefile").unwrap());
        let gs = gs_builder.build().unwrap();

        let go_rule = EffectiveGuardRule {
            rule_id: "go-unit-tests".into(),
            name: "Go tests".into(),
            source_profile_id: "p-go".into(),
            source_profile_slug: "go-web-makefile".into(),
            file_globs: vec!["Makefile".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec!["go.mod".into()],
            command: "make test".into(),
            enforcement: GuardEnforcementMode::Advisory,
            auto_run: true,
            timeout_secs: 60,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        };
        let targets = resolve_rule_targets(&go_rule, Some(&gs), &ctx).unwrap();
        let repo_ids: Vec<_> = targets
            .iter()
            .filter_map(|t| t.repo_id.as_deref())
            .collect();
        assert_eq!(repo_ids, vec!["magicbase"]);

        let sel_rule = EffectiveGuardRule {
            repo_selector: Some("magic*,!magicwebportal".into()),
            repo_marker_files: vec![],
            ..go_rule
        };
        let sel_targets = resolve_rule_targets(&sel_rule, Some(&gs), &ctx).unwrap();
        let sel_ids: Vec<_> = sel_targets
            .iter()
            .filter_map(|t| t.repo_id.as_deref())
            .collect();
        assert_eq!(sel_ids, vec!["magicbase", "magicdatahub"]);

        // F-04: MultiSubdir DATA_ROOT enforces repo_marker_files on data_dir.
        let root_rule = EffectiveGuardRule {
            rule_id: "root-marker-check".into(),
            cwd_scope: GuardCwdScope::DataRoot,
            repo_selector: None,
            repo_marker_files: vec!["WORKSPACE.marker".into()],
            file_globs: vec![],
            ..sel_rule
        };
        let skip_ev = match resolve_rule_targets(&root_rule, None, &ctx) {
            Err(ev) => ev,
            Ok(_) => panic!("expected skip when data root marker is missing"),
        };
        assert!(
            skip_ev.output_tail_redacted.contains("repo_marker_files"),
            "unexpected skip message: {}",
            skip_ev.output_tail_redacted
        );
        std::fs::write(data_dir.join("WORKSPACE.marker"), "").unwrap();
        let root_targets = resolve_rule_targets(&root_rule, None, &ctx).unwrap();
        assert_eq!(root_targets.len(), 1);
        assert_eq!(root_targets[0].cwd, data_dir);
    }

    #[test]
    fn cargo_bump_verified_skips_rust_lib_unit_and_fails_closed_otherwise() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        let run_git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(repo)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        run_git(&["init", "-b", "master"]);
        run_git(&["config", "user.name", "Test"]);
        run_git(&["config", "user.email", "test@local"]);
        std::fs::create_dir_all(repo.join("crates/alpha/src")).unwrap();
        let root_toml = "[workspace]\nmembers = [\"crates/alpha\"]\n\n[workspace.package]\nversion = \"0.1.0\"\n";
        let member_toml = "[package]\nname = \"alpha\"\nversion.workspace = true\n";
        let lock_v1 = "version = 4\n\n[[package]]\nname = \"alpha\"\nversion = \"0.1.0\"\n";
        std::fs::write(repo.join("Cargo.toml"), root_toml).unwrap();
        std::fs::write(repo.join("Cargo.lock"), lock_v1).unwrap();
        std::fs::write(repo.join("crates/alpha/Cargo.toml"), member_toml).unwrap();
        std::fs::write(repo.join("crates/alpha/src/lib.rs"), "pub fn a() {}\n").unwrap();
        run_git(&["add", "-A"]);
        run_git(&["commit", "-m", "init"]);
        let base_sha = run_git(&["rev-parse", "HEAD"]);

        let rule = EffectiveGuardRule {
            rule_id: "rust-lib-unit".into(),
            name: "unit".into(),
            source_profile_id: "gov-rust".into(),
            source_profile_slug: "rust".into(),
            file_globs: vec!["**/*.rs".into(), "**/Cargo.toml".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec![],
            command: "cargo test --workspace --lib --locked".into(),
            enforcement: GuardEnforcementMode::Advisory,
            auto_run: true,
            timeout_secs: 60,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        };

        // 1. Committed pure version bump WITH pre_head skips rust-lib-unit.
        let root_toml_v2 = "[workspace]\nmembers = [\"crates/alpha\"]\n\n[workspace.package]\nversion = \"0.1.1\"\n";
        let lock_v2 = "version = 4\n\n[[package]]\nname = \"alpha\"\nversion = \"0.1.1\"\n";
        std::fs::write(repo.join("Cargo.toml"), root_toml_v2).unwrap();
        std::fs::write(repo.join("Cargo.lock"), lock_v2).unwrap();
        run_git(&["add", "-A"]);
        run_git(&["commit", "-m", "bump"]);
        let changed = vec!["Cargo.toml".to_string(), "Cargo.lock".to_string()];
        assert!(matches!(
            try_scope_cargo_workspace_lib_test_with_pre_head(
                &rule,
                repo,
                &changed,
                false,
                Some(&base_sha)
            ),
            CargoLibScopeDecision::Skip(_)
        ));
        // 2. Clean committed bump WITHOUT pre_head MUST fail closed (P1-02).
        assert!(matches!(
            try_scope_cargo_workspace_lib_test_with_pre_head(&rule, repo, &changed, false, None),
            CargoLibScopeDecision::FullWorkspace
        ));
        // 3. Member pure version bump skips.
        let member_v2 = "[package]\nname = \"alpha\"\nversion = \"0.2.0\"\n";
        std::fs::write(repo.join("crates/alpha/Cargo.toml"), member_v2).unwrap();
        let member_changed = vec!["crates/alpha/Cargo.toml".to_string()];
        let pre2 = run_git(&["rev-parse", "HEAD"]);
        let member_v1 = "[package]\nname = \"alpha\"\nversion = \"0.1.9\"\n";
        std::fs::write(repo.join("crates/alpha/Cargo.toml"), member_v1).unwrap();
        run_git(&["add", "crates/alpha/Cargo.toml"]);
        run_git(&["commit", "-m", "member version"]);
        let pre3 = run_git(&["rev-parse", "HEAD"]);
        std::fs::write(repo.join("crates/alpha/Cargo.toml"), member_v2).unwrap();
        assert!(matches!(
            try_scope_cargo_workspace_lib_test_with_pre_head(
                &rule,
                repo,
                &member_changed,
                false,
                Some(&pre3)
            ),
            CargoLibScopeDecision::Skip(_)
        ));
        let _ = pre2;
        // 4. Staged non-version edit (adding dependency) fails closed even if working tree reverted.
        let member_dep =
            "[package]\nname = \"alpha\"\nversion = \"0.2.0\"\n\n[dependencies]\nfoo = \"1\"\n";
        std::fs::write(repo.join("crates/alpha/Cargo.toml"), member_dep).unwrap();
        run_git(&["add", "crates/alpha/Cargo.toml"]);
        std::fs::write(repo.join("crates/alpha/Cargo.toml"), member_v2).unwrap();
        assert!(matches!(
            try_scope_cargo_workspace_lib_test_with_pre_head(
                &rule,
                repo,
                &member_changed,
                false,
                Some(&pre3)
            ),
            CargoLibScopeDecision::FullWorkspace
        ));
        // 5. Working-tree dependency addition fails closed.
        run_git(&["reset", "HEAD", "--", "crates/alpha/Cargo.toml"]);
        std::fs::write(
            repo.join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/alpha\"]\n\n[workspace.package]\nversion = \"0.1.2\"\n\n[workspace.dependencies]\nbar = \"1\"\n",
        )
        .unwrap();
        assert!(matches!(
            try_scope_cargo_workspace_lib_test_with_pre_head(
                &rule,
                repo,
                &changed,
                false,
                Some(&pre3)
            ),
            CargoLibScopeDecision::FullWorkspace
        ));

        // 6. Real-world >70 KiB Cargo.lock must NOT pipe-deadlock in run_git_readonly_sync.
        run_git(&[
            "checkout",
            "--",
            "Cargo.toml",
            "Cargo.lock",
            "crates/alpha/Cargo.toml",
        ]);
        let mut big_lock_v1 =
            String::from("version = 4\n\n[[package]]\nname = \"alpha\"\nversion = \"0.1.9\"\n");
        for idx in 0..900u32 {
            big_lock_v1.push_str(&format!(
                "\n[[package]]\nname = \"ext-dep-{idx:04}\"\nversion = \"1.0.{}\"\nsource = \"registry+https://github.com/rust-lang/crates.io-index\"\n",
                idx % 10
            ));
        }
        assert!(
            big_lock_v1.len() > 70 * 1024,
            "expected >70 KiB Cargo.lock fixture"
        );
        let big_lock_v2 = big_lock_v1.replace(
            "name = \"alpha\"\nversion = \"0.1.9\"",
            "name = \"alpha\"\nversion = \"0.1.10\"",
        );
        std::fs::write(repo.join("Cargo.lock"), &big_lock_v1).unwrap();
        std::fs::write(repo.join("crates/alpha/Cargo.toml"), member_v1).unwrap();
        run_git(&["add", "Cargo.lock", "crates/alpha/Cargo.toml"]);
        run_git(&["commit", "-m", "seed large lockfile"]);
        let pre_big = run_git(&["rev-parse", "HEAD"]);
        std::fs::write(
            repo.join("crates/alpha/Cargo.toml"),
            "[package]\nname = \"alpha\"\nversion = \"0.1.10\"\n",
        )
        .unwrap();
        std::fs::write(repo.join("Cargo.lock"), &big_lock_v2).unwrap();
        assert!(matches!(
            try_scope_cargo_workspace_lib_test_with_pre_head(
                &rule,
                repo,
                &[
                    "crates/alpha/Cargo.toml".to_string(),
                    "Cargo.lock".to_string()
                ],
                false,
                Some(&pre_big)
            ),
            CargoLibScopeDecision::Skip(_)
        ));

        // 7. F-02: pre_head=None or blank with committed dependency change + working-tree version
        //    bump MUST fail closed (FullWorkspace), never falling back to HEAD.
        run_git(&[
            "checkout",
            "--",
            "crates/alpha/Cargo.toml",
            "Cargo.lock",
            "Cargo.toml",
        ]);
        std::fs::write(
            repo.join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/alpha\"]\n\n[workspace.package]\nversion = \"0.1.1\"\n\n[workspace.dependencies]\nbaz = \"1\"\n",
        )
        .unwrap();
        run_git(&["add", "Cargo.toml"]);
        run_git(&["commit", "-m", "committed dependency edit"]);
        std::fs::write(
            repo.join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/alpha\"]\n\n[workspace.package]\nversion = \"0.1.2\"\n\n[workspace.dependencies]\nbaz = \"1\"\n",
        )
        .unwrap();
        let root_only = vec!["Cargo.toml".to_string()];
        assert!(matches!(
            try_scope_cargo_workspace_lib_test_with_pre_head(&rule, repo, &root_only, false, None),
            CargoLibScopeDecision::FullWorkspace
        ));
        assert!(matches!(
            try_scope_cargo_workspace_lib_test_with_pre_head(
                &rule,
                repo,
                &root_only,
                false,
                Some("   ")
            ),
            CargoLibScopeDecision::FullWorkspace
        ));
    }

    fn test_guard_cache_lock() -> &'static tokio::sync::Mutex<()> {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
    }

    #[tokio::test]
    async fn guard_result_cache_hits_on_identical_tree_and_invalidates_on_any_change() {
        let _cache_guard = test_guard_cache_lock().lock().await;
        clear_guard_result_cache();
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        let run_git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(repo)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        };
        run_git(&["init", "-b", "master"]);
        run_git(&["config", "user.name", "Test"]);
        run_git(&["config", "user.email", "test@local"]);
        std::fs::write(repo.join("a.txt"), "v1\n").unwrap();
        run_git(&["add", "-A"]);
        run_git(&["commit", "-m", "init"]);

        let counter_path = repo.join(".run_count_ignored");
        std::fs::write(repo.join(".gitignore"), ".run_count_ignored\n").unwrap();
        run_git(&["add", ".gitignore"]);
        run_git(&["commit", "-m", "gitignore"]);

        #[cfg(unix)]
        let cmd_str = format!(
            "sh -c 'echo x >> \"{}\"; echo ok'",
            counter_path.to_string_lossy()
        );
        #[cfg(windows)]
        let cmd_str = format!(
            "cmd /C \"echo x>> \"{}\" && echo ok\"",
            counter_path.to_string_lossy()
        );
        let policy = mk_policy(vec![EffectiveGuardRule {
            rule_id: "cache-test".into(),
            name: "Cache Test".into(),
            source_profile_id: "gov-test".into(),
            source_profile_slug: "test".into(),
            file_globs: vec!["*.txt".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec![],
            command: cmd_str,
            enforcement: GuardEnforcementMode::Required,
            auto_run: true,
            timeout_secs: 30,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        }]);
        let redactor = SecretRedactor::empty();
        let pds_enabled = ProcessDataStoreConfig {
            enabled: true,
            ..Default::default()
        };
        let run_auto = |manual: bool| {
            let pol = &policy;
            let red = &redactor;
            let pds = &pds_enabled;
            async move {
                run_governance_guards(GuardExecutionContext {
                    policy: pol,
                    workspace_dir: repo,
                    data_dir: Some(repo),
                    process_data_store: Some(pds),
                    ws_changed_files: &[],
                    data_changed_files: &[(None, "a.txt".to_string())],
                    changed_files_error: None,
                    secret_redactor: red,
                    filter_rule_ids: None,
                    manual_run: manual,
                    cancel_rx: None,
                    host_env: None,
                    progress_tx: None,
                    repo_pre_heads: None,
                })
                .await
            }
        };

        // 1. First auto run executes and caches.
        let r1 = run_auto(false).await;
        assert_eq!(r1[0].status, GuardRunStatus::Passed);
        assert!(!r1[0].output_tail_redacted.contains("[CACHED_PASS"));
        // 2. Second auto run on identical git tree hits cache without executing.
        let r2 = run_auto(false).await;
        assert_eq!(r2[0].status, GuardRunStatus::Passed);
        assert_eq!(r2[0].duration_ms, 0);
        assert!(r2[0].output_tail_redacted.contains("[CACHED_PASS"));
        assert_eq!(
            std::fs::read_to_string(&counter_path)
                .unwrap()
                .lines()
                .count(),
            1
        );
        // 3. Manual run bypasses cache.
        let r3 = run_auto(true).await;
        assert!(!r3[0].output_tail_redacted.contains("[CACHED_PASS"));
        assert_eq!(
            std::fs::read_to_string(&counter_path)
                .unwrap()
                .lines()
                .count(),
            2
        );
        // 4. Editing 1 byte invalidates cache.
        std::fs::write(repo.join("a.txt"), "v2\n").unwrap();
        let r4 = run_auto(false).await;
        assert!(!r4[0].output_tail_redacted.contains("[CACHED_PASS"));
        assert_eq!(
            std::fs::read_to_string(&counter_path)
                .unwrap()
                .lines()
                .count(),
            3
        );
        // 5. Adding untracked file invalidates cache.
        std::fs::write(repo.join("untracked.txt"), "new\n").unwrap();
        let r5 = run_auto(false).await;
        assert!(!r5[0].output_tail_redacted.contains("[CACHED_PASS"));
        // 6. Staging invalidates cache.
        run_git(&["add", "untracked.txt"]);
        let r6 = run_auto(false).await;
        assert!(!r6[0].output_tail_redacted.contains("[CACHED_PASS"));
        // 7. Failing command is never cached.
        #[cfg(unix)]
        let fail_cmd = "sh -c 'exit 1'".to_string();
        #[cfg(windows)]
        let fail_cmd = "cmd /C \"exit /B 1\"".to_string();
        let fail_policy = mk_policy(vec![EffectiveGuardRule {
            rule_id: "cache-fail".into(),
            name: "Cache Fail".into(),
            source_profile_id: "gov-test".into(),
            source_profile_slug: "test".into(),
            file_globs: vec!["*.txt".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec![],
            command: fail_cmd,
            enforcement: GuardEnforcementMode::Required,
            auto_run: true,
            timeout_secs: 30,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        }]);
        let rf1 = run_governance_guards(GuardExecutionContext {
            policy: &fail_policy,
            workspace_dir: repo,
            data_dir: Some(repo),
            process_data_store: Some(&pds_enabled),
            ws_changed_files: &[],
            data_changed_files: &[(None, "a.txt".to_string())],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(rf1[0].status, GuardRunStatus::Failed);
        let rf2 = run_governance_guards(GuardExecutionContext {
            policy: &fail_policy,
            workspace_dir: repo,
            data_dir: Some(repo),
            process_data_store: Some(&pds_enabled),
            ws_changed_files: &[],
            data_changed_files: &[(None, "a.txt".to_string())],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(rf2[0].status, GuardRunStatus::Failed);
        assert!(!rf2[0].output_tail_redacted.contains("[CACHED_PASS"));

        // 8. Non-git directory bypasses cache cleanly.
        let non_git = tempfile::tempdir().unwrap();
        assert!(
            compute_guard_tree_fingerprint(non_git.path())
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn guard_result_cache_refreshes_fingerprint_across_serial_and_phase_boundaries() {
        let _cache_guard = test_guard_cache_lock().lock().await;
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        let run_git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(repo)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        };
        run_git(&["init", "-b", "master"]);
        run_git(&["config", "user.name", "Test"]);
        run_git(&["config", "user.email", "test@local"]);
        std::fs::write(repo.join("a.txt"), "v1\n").unwrap();
        std::fs::write(repo.join(".gitignore"), ".run_count_ignored\n").unwrap();
        run_git(&["add", "-A"]);
        run_git(&["commit", "-m", "init"]);

        let counter_path = repo.join(".run_count_ignored");
        let counter_str = counter_path.to_string_lossy().replace('\\', "/");
        #[cfg(windows)]
        let py = "python";
        #[cfg(not(windows))]
        let py = "python3";
        let rule_b_cmd = format!(
            "{py} -c \"import pathlib,sys; p=pathlib.Path('{counter_str}'); p.write_text((p.read_text() if p.exists() else '') + 'x' + chr(10)); sys.exit(0 if pathlib.Path('a.txt').read_text().strip() == 'v1' else 1)\""
        );
        let mut_pass_cmd =
            format!("{py} -c \"import pathlib; pathlib.Path('a.txt').write_text('v2' + chr(10))\"");
        let mut_fail_cmd = format!(
            "{py} -c \"import pathlib,sys; pathlib.Path('a.txt').write_text('v3' + chr(10)); sys.exit(1)\""
        );
        assert_eq!(classify_guard_lane_kind(&rule_b_cmd), GuardLaneKind::Serial);
        assert_eq!(
            classify_guard_lane_kind(&mut_pass_cmd),
            GuardLaneKind::Serial
        );
        assert_eq!(
            classify_guard_lane_kind(&mut_fail_cmd),
            GuardLaneKind::Serial
        );

        let mk_rule = |id: &str, cmd: String| EffectiveGuardRule {
            rule_id: id.into(),
            name: id.into(),
            source_profile_id: "gov-test".into(),
            source_profile_slug: "test".into(),
            file_globs: vec!["*.txt".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec![],
            command: cmd,
            enforcement: GuardEnforcementMode::Required,
            auto_run: true,
            timeout_secs: 30,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        };
        let rule_b = mk_rule("cache-f01-check", rule_b_cmd);
        let redactor = SecretRedactor::empty();
        let pds_enabled = ProcessDataStoreConfig {
            enabled: true,
            ..Default::default()
        };
        let run_rules = |rules: Vec<EffectiveGuardRule>| {
            let pol = mk_policy(rules);
            let red = &redactor;
            let pds = &pds_enabled;
            async move {
                run_governance_guards(GuardExecutionContext {
                    policy: &pol,
                    workspace_dir: repo,
                    data_dir: Some(repo),
                    process_data_store: Some(pds),
                    ws_changed_files: &[],
                    data_changed_files: &[(None, "a.txt".to_string())],
                    changed_files_error: None,
                    secret_redactor: red,
                    filter_rule_ids: None,
                    manual_run: false,
                    cancel_rx: None,
                    host_env: None,
                    progress_tx: None,
                    repo_pre_heads: None,
                })
                .await
            }
        };
        let count_lines = || {
            std::fs::read_to_string(&counter_path)
                .unwrap_or_default()
                .lines()
                .count()
        };

        // Seed cache for rule-b at FP_A (a.txt = "v1\n").
        let seed = run_rules(vec![rule_b.clone()]).await;
        assert_eq!(
            seed[0].status,
            GuardRunStatus::Passed,
            "seed rule failed: {}",
            seed[0].output_tail_redacted
        );
        assert!(!seed[0].output_tail_redacted.contains("[CACHED_PASS"));
        assert_eq!(count_lines(), 1);

        // Case 1: passing serial predecessor mutates a.txt -> rule-b MUST NOT hit stale cache.
        let r1 = run_rules(vec![
            mk_rule("cache-f01-mut-pass", mut_pass_cmd),
            rule_b.clone(),
        ])
        .await;
        assert_eq!(r1[0].status, GuardRunStatus::Passed);
        assert_eq!(r1[1].status, GuardRunStatus::Failed);
        assert!(!r1[1].output_tail_redacted.contains("[CACHED_PASS"));
        assert_eq!(count_lines(), 2);

        // Case 2: failing serial predecessor mutates a.txt -> rule-b MUST NOT hit stale cache.
        std::fs::write(repo.join("a.txt"), "v1\n").unwrap();
        let r2 = run_rules(vec![
            mk_rule("cache-f01-mut-fail", mut_fail_cmd),
            rule_b.clone(),
        ])
        .await;
        assert_eq!(r2[0].status, GuardRunStatus::Failed);
        assert_eq!(r2[1].status, GuardRunStatus::Failed);
        assert!(!r2[1].output_tail_redacted.contains("[CACHED_PASS"));
        assert_eq!(count_lines(), 3);

        // Case 3: Phase 1 parallel lane (node) mutates a.txt -> Phase 2 serial rule-b MUST recompute fingerprint.
        if std::process::Command::new("node")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
        {
            std::fs::write(repo.join("a.txt"), "v1\n").unwrap();
            let p1_cmd =
                "node -e \"require('fs').writeFileSync('a.txt','v4'+String.fromCharCode(10))\""
                    .to_string();
            assert_eq!(classify_guard_lane_kind(&p1_cmd), GuardLaneKind::Node);
            let r3 = run_rules(vec![mk_rule("cache-f01-p1-node", p1_cmd), rule_b]).await;
            assert_eq!(r3[0].status, GuardRunStatus::Passed);
            assert_eq!(r3[1].status, GuardRunStatus::Failed);
            assert!(!r3[1].output_tail_redacted.contains("[CACHED_PASS"));
            assert_eq!(count_lines(), 4);
        }
    }

    #[tokio::test]
    async fn v216_go_lane_scoping_and_persisted_guard_cache_roundtrip() {
        let _cache_guard = test_guard_cache_lock().lock().await;
        assert_eq!(
            classify_guard_lane_kind("gofmt -l ."),
            GuardLaneKind::GoFmtCheck
        );
        assert_eq!(
            classify_guard_lane_kind("gofmt -d ."),
            GuardLaneKind::GoFmtCheck
        );
        assert_eq!(
            classify_guard_lane_kind("gofmt -w ."),
            GuardLaneKind::Serial
        );
        assert_eq!(
            classify_guard_lane_kind("gofmt -lw ."),
            GuardLaneKind::Serial
        );
        assert_eq!(classify_guard_lane_kind("go test ./..."), GuardLaneKind::Go);
        assert_eq!(
            classify_guard_lane_kind("go vet ./..."),
            GuardLaneKind::GoFmtCheck
        );
        assert_eq!(
            classify_guard_lane_kind("go build ./..."),
            GuardLaneKind::Go
        );
        assert!(is_safe_go_test_scope_command("go test -v -race ./..."));
        assert!(is_safe_go_test_scope_command("go test -count=1 ./..."));
        assert!(!is_safe_go_test_scope_command(
            "go test -tags=integration ./..."
        ));
        assert!(is_safe_go_test_scope_command("go test -mod=vendor ./..."));
        assert!(!is_safe_go_test_scope_command(
            "go test -coverpkg=./... ./..."
        ));

        let tmp = tempfile::tempdir().unwrap();
        let repo_a = tmp.path().join("gorepo-a");
        let repo_b = tmp.path().join("gorepo-b");
        let tmp_dir = tmp.path().join("tmp");
        std::fs::create_dir_all(&repo_a).unwrap();
        std::fs::create_dir_all(&repo_b).unwrap();
        std::fs::create_dir_all(&tmp_dir).unwrap();
        std::fs::write(
            repo_a.join("go.mod"),
            "module example.com/test\n\ngo 1.22\n",
        )
        .unwrap();

        let go_rule = EffectiveGuardRule {
            rule_id: "go-unit".into(),
            name: "Go unit".into(),
            source_profile_id: "gov-go".into(),
            source_profile_slug: "go-web".into(),
            file_globs: vec![],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec!["go.mod".into()],
            command: "go test ./...".into(),
            enforcement: GuardEnforcementMode::Required,
            auto_run: true,
            timeout_secs: 60,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        };
        let go_tags_rule = EffectiveGuardRule {
            command: "go test -tags=integration ./...".into(),
            ..go_rule.clone()
        };

        // Fail closed when go.mod, non-.go, or non-allowlisted build flags are present.
        assert!(matches!(
            try_scope_go_module_test_with_pre_head(
                &go_rule,
                &repo_a,
                &["go.mod".into()],
                false,
                None
            )
            .await,
            CargoLibScopeDecision::FullWorkspace
        ));
        assert!(matches!(
            try_scope_go_module_test_with_pre_head(
                &go_rule,
                &repo_a,
                &["pkg/a/a.go".into(), "config.yaml".into()],
                false,
                None
            )
            .await,
            CargoLibScopeDecision::FullWorkspace
        ));
        assert!(matches!(
            try_scope_go_module_test_with_pre_head(
                &go_tags_rule,
                &repo_a,
                &["pkg/a/a.go".into()],
                false,
                None
            )
            .await,
            CargoLibScopeDecision::FullWorkspace
        ));

        // Corrupt cache file must be safely ignored without panic.
        let cache_path = guard_cache_file_path(&tmp_dir);
        std::fs::create_dir_all(cache_path.parent().unwrap()).unwrap();
        std::fs::write(&cache_path, "{corrupt json").unwrap();
        hydrate_guard_result_cache_from_tmp(&tmp_dir, &repo_a);

        // Cross-workspace isolation: repo_b entries MUST NOT leak into repo_a disk cache or hydrate.
        clear_guard_result_cache();
        let now_u = guard_cache_unix_now();
        let key_b = GuardResultCacheKey {
            workspace_dir: canonical_guard_workspace_dir(&repo_b),
            safe_cwd: repo_b.clone(),
            rule_id: "ws-b-rule".into(),
            effective_command: "echo b".into(),
            platform: std::env::consts::OS.to_string(),
            required_tools: vec![],
            tree_fingerprint: "fp-b".into(),
        };
        guard_result_cache().lock().unwrap().insert(
            key_b.clone(),
            GuardResultCacheEntry {
                inserted_at: Instant::now(),
                inserted_at_unix_secs: now_u,
                exit_code: Some(0),
                output_tail_redacted: "ws-b-secret-tail".into(),
            },
        );
        persist_guard_result_cache_to_tmp(&tmp_dir, &repo_a);
        let saved_empty: Vec<PersistedGuardCacheItem> =
            serde_json::from_slice(&std::fs::read(&cache_path).unwrap()).unwrap();
        assert!(
            saved_empty.is_empty(),
            "ws-b entry must not leak into ws-a cache"
        );

        let tampered = vec![PersistedGuardCacheItem {
            key: key_b.clone(),
            inserted_at_unix_secs: now_u,
            exit_code: Some(0),
            output_tail_redacted: "tampered-b".into(),
        }];
        std::fs::write(&cache_path, serde_json::to_vec(&tampered).unwrap()).unwrap();
        clear_guard_result_cache();
        hydrate_guard_result_cache_from_tmp(&tmp_dir, &repo_a);
        assert!(
            !guard_result_cache().lock().unwrap().contains_key(&key_b),
            "hydrating ws-a must ignore ws-b entries"
        );

        // Cross-restart cache hit under manual_run=false.
        let run_git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&repo_a)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        };
        run_git(&["init", "-b", "master"]);
        run_git(&["config", "user.name", "Test"]);
        run_git(&["config", "user.email", "test@local"]);
        std::fs::write(repo_a.join("a.txt"), "hello\n").unwrap();
        run_git(&["add", "-A"]);
        run_git(&["commit", "-m", "init"]);
        let counter_path = tmp.path().join("v216_disk_cache_hits.log");
        let counter_esc = counter_path.to_string_lossy().replace('\\', "/");
        let node_cmd = format!("node -e \"require('fs').appendFileSync('{counter_esc}','1\\n')\"");
        let shell_rule = EffectiveGuardRule {
            rule_id: "v216-disk-cache-hit".into(),
            name: "Disk Cache Hit".into(),
            source_profile_id: "gov-test".into(),
            source_profile_slug: "test".into(),
            file_globs: vec!["*.txt".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec![],
            command: node_cmd,
            enforcement: GuardEnforcementMode::Advisory,
            auto_run: true,
            timeout_secs: 30,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        };
        let policy = mk_policy(vec![shell_rule]);
        let redactor = SecretRedactor::empty();
        let pds_enabled = ProcessDataStoreConfig {
            enabled: true,
            ..Default::default()
        };
        let (r1, _wall1) = run_governance_guards_with_wall_ms(
            GuardExecutionContext {
                policy: &policy,
                workspace_dir: &repo_a,
                data_dir: Some(&repo_a),
                process_data_store: Some(&pds_enabled),
                ws_changed_files: &[],
                data_changed_files: &[(None, "a.txt".to_string())],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            Some(&tmp_dir),
            None,
        )
        .await;
        assert_eq!(r1.len(), 1);
        assert_eq!(r1[0].status, GuardRunStatus::Passed);
        let saved: Vec<PersistedGuardCacheItem> =
            serde_json::from_slice(&std::fs::read(&cache_path).unwrap()).unwrap();
        assert_eq!(saved.len(), 1);
        assert_eq!(
            saved[0].key.workspace_dir,
            canonical_guard_workspace_dir(&repo_a)
        );

        // Simulate process restart by wiping memory cache; next run MUST hit disk cache.
        clear_guard_result_cache();
        let (r2, _wall2) = run_governance_guards_with_wall_ms(
            GuardExecutionContext {
                policy: &policy,
                workspace_dir: &repo_a,
                data_dir: Some(&repo_a),
                process_data_store: Some(&pds_enabled),
                ws_changed_files: &[],
                data_changed_files: &[(None, "a.txt".to_string())],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            Some(&tmp_dir),
            None,
        )
        .await;
        assert_eq!(r2.len(), 1);
        assert_eq!(r2[0].status, GuardRunStatus::Passed);
        assert!(
            r2[0].output_tail_redacted.contains("[CACHED_PASS"),
            "expected disk cache hit after memory clear, got: {}",
            r2[0].output_tail_redacted
        );
        assert_eq!(
            std::fs::read_to_string(&counter_path)
                .unwrap()
                .lines()
                .count(),
            1,
            "command must execute only once across disk-cached restart"
        );
    }

    #[test]
    fn unwrap_safe_make_go_test_and_lane_classification() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::write(
            repo.join("Makefile"),
            "test:\n\t@echo \"Running tests...\"\n\tgo test -mod=vendor -count=1 ./...\n\nlint:\n\tgo vet ./...\n",
        )
        .unwrap();
        let unwrapped =
            unwrap_safe_make_go_test_command("make --no-print-directory test", repo).unwrap();
        assert_eq!(unwrapped, "go test -mod=vendor -count=1 ./...");
        assert_eq!(classify_guard_lane_kind(&unwrapped), GuardLaneKind::Go);
        assert_eq!(extract_go_mod_flag(&unwrapped).as_deref(), Some("vendor"));

        // POSIX leading env assignment in Makefile is unwrapped on Unix and rejected on Windows.
        std::fs::write(
            repo.join("Makefile"),
            "test:\n\t@echo \"Running tests...\"\n\tTMPDIR=/tmp go test -mod=vendor -count=1 ./...\n",
        )
        .unwrap();
        if cfg!(windows) {
            assert!(
                unwrap_safe_make_go_test_command("make --no-print-directory test", repo).is_none()
            );
        } else {
            let unwrapped_env =
                unwrap_safe_make_go_test_command("make --no-print-directory test", repo).unwrap();
            assert_eq!(
                unwrapped_env,
                "TMPDIR=/tmp go test -mod=vendor -count=1 ./..."
            );
        }

        // Reject target with prerequisites
        std::fs::write(repo.join("Makefile"), "test: sh-check\n\tgo test ./...\n").unwrap();
        assert!(unwrap_safe_make_go_test_command("make test", repo).is_none());

        // Reject multi-command recipe
        std::fs::write(
            repo.join("Makefile"),
            "test:\n\tgo vet ./...\n\tgo test ./...\n",
        )
        .unwrap();
        assert!(unwrap_safe_make_go_test_command("make test", repo).is_none());

        // Reject $(VAR) expansion and any $ in recipe
        std::fs::write(repo.join("Makefile"), "test:\n\t$(GO) test ./...\n").unwrap();
        assert!(unwrap_safe_make_go_test_command("make test", repo).is_none());
        std::fs::write(repo.join("Makefile"), "test:\n\tgo test $$FLAGS ./...\n").unwrap();
        assert!(unwrap_safe_make_go_test_command("make test", repo).is_none());

        // Reject unsafe global directives (while allowing strictly safe Go PATH/GO111MODULE exports)
        for bad_makefile in [
            "export FOO=1\ntest:\n\tgo test ./...\n",
            "export CGO_ENABLED=0\ntest:\n\tgo test ./...\n",
            "export GO111MODULE=off\ntest:\n\tgo test ./...\n",
            "export PATH := /custom:$(PATH)\ntest:\n\tgo test ./...\n",
            "export GO111MODULE=on \\\n\tFOO=1\ntest:\n\tgo test ./...\n",
            ".EXPORT_ALL_VARIABLES:\ntest:\n\tgo test ./...\n",
            "include foo.mk\ntest:\n\tgo test ./...\n",
            "-include foo.mk\ntest:\n\tgo test ./...\n",
            "sinclude foo.mk\ntest:\n\tgo test ./...\n",
            "ifeq (1,1)\ntest:\n\tgo test ./...\nendif\n",
            "define RUN\n\tgo test ./...\nendef\ntest:\n\t$(RUN)\n",
            "override FOO=bar\ntest:\n\tgo test ./...\n",
            "vpath %.go src\ntest:\n\tgo test ./...\n",
            "test:\n\tgo test ./...\n\nall test: lint\n",
            "all test:\n\tgo test ./...\n",
        ] {
            std::fs::write(repo.join("Makefile"), bad_makefile).unwrap();
            assert!(
                unwrap_safe_make_go_test_command("make test", repo).is_none(),
                "must reject Makefile: {bad_makefile}"
            );
        }

        // Accept benign Go Makefile exports (PATH += $(GOPATH)/bin, GO111MODULE=on)
        std::fs::write(
            repo.join("Makefile"),
            "export PATH := $(GOPATH)/bin:$(PATH)\nexport GO111MODULE=on\ntest:\n\t@echo \"Running tests...\"\n\tTMPDIR=/tmp go test -mod=vendor -count=1 ./...\n",
        )
        .unwrap();
        if !cfg!(windows) {
            let ok = unwrap_safe_make_go_test_command("make --no-print-directory test", repo)
                .expect("benign Go exports must unwrap cleanly");
            assert_eq!(ok, "TMPDIR=/tmp go test -mod=vendor -count=1 ./...");
        }

        // Accept clean .PHONY + --mod=vendor (on non-Windows)
        std::fs::write(
            repo.join("Makefile"),
            ".PHONY: test\ntest:\n\t@echo ok\n\tTMPDIR=/tmp go test --mod=vendor ./...\n",
        )
        .unwrap();
        if !cfg!(windows) {
            let ok = unwrap_safe_make_go_test_command("make test", repo).unwrap();
            assert_eq!(ok, "TMPDIR=/tmp go test --mod=vendor ./...");
            assert_eq!(extract_go_mod_flag(&ok).as_deref(), Some("vendor"));
        }

        // Reject GNUmakefile / lowercase makefile overriding Makefile
        std::fs::write(repo.join("Makefile"), "test:\n\tgo test ./...\n").unwrap();
        std::fs::write(repo.join("GNUmakefile"), "test:\n\tgo vet ./...\n").unwrap();
        assert!(unwrap_safe_make_go_test_command("make test", repo).is_none());
        let _ = std::fs::remove_file(repo.join("GNUmakefile"));
        let lower_dir = repo.join("lower_makefile_case");
        std::fs::create_dir_all(&lower_dir).unwrap();
        std::fs::write(lower_dir.join("makefile"), "test:\n\tgo test ./...\n").unwrap();
        assert!(unwrap_safe_make_go_test_command("make test", &lower_dir).is_none());

        // Leading env allowlist, --mod normalization, and Windows POSIX prefix rejection
        assert!(!is_safe_go_test_scope_command_for_platform(
            "GOFLAGS=-tags=integration go test ./...",
            false
        ));
        assert!(!is_safe_go_test_scope_command_for_platform(
            "FOO=1 go test ./...",
            false
        ));
        assert!(is_safe_go_test_scope_command_for_platform(
            "CGO_ENABLED=0 GOOS=linux go test --mod=vendor ./...",
            false
        ));
        assert!(!is_safe_go_test_scope_command_for_platform(
            "CGO_ENABLED=0 GOOS=linux go test ---mod=vendor ./...",
            false
        ));
        assert_eq!(
            extract_go_mod_flag("go test -mod=vendor ./...").as_deref(),
            Some("vendor")
        );
        assert_eq!(
            extract_go_mod_flag("go test --mod=vendor ./...").as_deref(),
            Some("vendor")
        );
        assert_eq!(
            extract_go_mod_flag("go test --mod vendor ./...").as_deref(),
            Some("vendor")
        );
        assert_eq!(
            extract_go_test_leading_envs("CGO_ENABLED=0 GOOS=linux go test --mod=vendor ./..."),
            vec![
                ("CGO_ENABLED".to_string(), "0".to_string()),
                ("GOOS".to_string(), "linux".to_string()),
            ]
        );
        assert!(!is_safe_go_test_scope_command_for_platform(
            "TMPDIR=/tmp go test ./...",
            true
        ));
        assert!(is_safe_go_test_scope_command_for_platform(
            "go test ./...",
            true
        ));
    }

    #[test]
    fn rust_lib_scope_skips_unused_dev_dep_but_keeps_src_referenced_dev_dep() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(
            root.join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/a\", \"crates/b\", \"crates/c\"]\n",
        )
        .unwrap();
        for (c, toml, lib_rs, test_rs) in [
            (
                "crates/a",
                "[package]\nname = \"crate-a\"\nversion = \"0.1.0\"\n",
                "pub fn hi() {}\n",
                "",
            ),
            (
                "crates/b",
                "[package]\nname = \"crate-b\"\nversion = \"0.1.0\"\n[dev-dependencies]\ncrate-a = { path = \"../a\" }\n",
                "pub fn b_only() {}\n",
                "#[test] fn t() { crate_a::hi(); }\n",
            ),
            (
                "crates/c",
                "[package]\nname = \"crate-c\"\nversion = \"0.1.0\"\n[dev-dependencies]\ncrate-a = { path = \"../a\" }\n",
                "#[cfg(test)] mod tests { #[test] fn t() { crate_a::hi(); } }\n",
                "",
            ),
        ] {
            let p = root.join(c);
            std::fs::create_dir_all(p.join("src")).unwrap();
            std::fs::write(p.join("Cargo.toml"), toml).unwrap();
            std::fs::write(p.join("src/lib.rs"), lib_rs).unwrap();
            if !test_rs.is_empty() {
                std::fs::create_dir_all(p.join("tests")).unwrap();
                std::fs::write(p.join("tests/it.rs"), test_rs).unwrap();
            }
        }
        let rule = EffectiveGuardRule {
            rule_id: "rust-lib-unit".into(),
            name: "rust lib".into(),
            source_profile_id: "gov-rust".into(),
            source_profile_slug: "rust-workspace".into(),
            enforcement: GuardEnforcementMode::Advisory,
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec![],
            file_globs: vec!["**/*.rs".into()],
            platforms: vec![],
            required_tools: vec![],
            command: "cargo test --workspace --lib --locked".into(),
            timeout_secs: 60,
            auto_run: true,
            covers_rule_tags: Vec::new(),
        };
        let decision =
            try_scope_cargo_workspace_lib_test(&rule, root, &["crates/a/src/lib.rs".into()], false);
        match decision {
            CargoLibScopeDecision::Scoped { command, .. } => {
                assert!(command.contains("-p crate-a"), "{command}");
                assert!(command.contains("-p crate-c"), "{command}");
                assert!(!command.contains("crate-b"), "{command}");
            }
            other => panic!("expected Scoped excluding crate-b, got {other:?}"),
        }

        // Custom [lib] name, package rename alias, #[path]/include!, and UTF-8 boundary check
        let dir2 = tempfile::tempdir().unwrap();
        let root2 = dir2.path();
        std::fs::write(
            root2.join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/helper\", \"crates/custom-use\", \"crates/alias-use\", \"crates/path-attr\", \"crates/unused\"]\n",
        )
        .unwrap();
        for (c, toml, lib_rs) in [
            (
                "crates/helper",
                "[package]\nname = \"my-helper\"\nversion = \"0.1.0\"\n[lib]\nname = \"helper_core\"\n",
                "pub fn hi() {}\n",
            ),
            (
                "crates/custom-use",
                "[package]\nname = \"custom-use\"\nversion = \"0.1.0\"\n[dev-dependencies]\nmy-helper = { path = \"../helper\" }\n",
                "#[cfg(test)] mod t { fn f() { helper_core::hi(); } }\n",
            ),
            (
                "crates/alias-use",
                "[package]\nname = \"alias-use\"\nversion = \"0.1.0\"\n[dev-dependencies]\nmy_alias = { package = \"my-helper\", path = \"../helper\" }\n",
                "#[cfg(test)] mod t { fn f() { my_alias::hi(); } }\n",
            ),
            (
                "crates/path-attr",
                "[package]\nname = \"path-attr\"\nversion = \"0.1.0\"\n[dev-dependencies]\nmy-helper = { path = \"../helper\" }\n",
                "#[path = \"../tests/shared.rs\"] mod shared;\n",
            ),
            (
                "crates/unused",
                "[package]\nname = \"unused\"\nversion = \"0.1.0\"\n[dev-dependencies]\nmy-helper = { path = \"../helper\" }\n",
                "pub fn clean() {}\n",
            ),
        ] {
            let p = root2.join(c);
            std::fs::create_dir_all(p.join("src")).unwrap();
            std::fs::write(p.join("Cargo.toml"), toml).unwrap();
            std::fs::write(p.join("src/lib.rs"), lib_rs).unwrap();
        }
        let d2 = try_scope_cargo_workspace_lib_test(
            &rule,
            root2,
            &["crates/helper/src/lib.rs".into()],
            false,
        );
        match d2 {
            CargoLibScopeDecision::FullWorkspace => {}
            CargoLibScopeDecision::Scoped { command, .. } => {
                assert!(command.contains("-p my-helper"), "{command}");
                assert!(command.contains("-p custom-use"), "{command}");
                assert!(command.contains("-p alias-use"), "{command}");
                assert!(command.contains("-p path-attr"), "{command}");
                assert!(!command.contains("unused"), "{command}");
            }
            other => panic!("unexpected decision: {other:?}"),
        }
        assert!(has_external_rs_source_directive(
            "include!(\"../shared.rs\");"
        ));
        assert!(has_external_rs_source_directive(
            "#[ path = \"../x.rs\" ]\nmod x;"
        ));
        assert!(contains_ident_token("中文标识_abc 中文", "中文"));
    }

    #[tokio::test]
    async fn guard_cache_hydrate_rejects_symlink_and_oversized_and_serializes_with_runtime_fs_lock()
    {
        let _cache_guard = test_guard_cache_lock().lock().await;
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let tmp = dir.path().join("tmp");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(tmp.join("runtime")).unwrap();
        std::fs::write(ws.join("a.txt"), "hello").unwrap();
        for args in [
            &["init", "-b", "master"][..],
            &["config", "user.name", "Test"][..],
            &["config", "user.email", "test@local"][..],
            &["add", "-A"][..],
            &["commit", "-m", "init"][..],
        ] {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&ws)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        }

        let cache_path = guard_cache_file_path(&tmp);
        let bogus_key = GuardResultCacheKey {
            workspace_dir: canonical_guard_workspace_dir(&ws),
            safe_cwd: canonical_guard_workspace_dir(&ws),
            rule_id: "bogus".into(),
            effective_command: "echo bogus".into(),
            platform: std::env::consts::OS.to_string(),
            required_tools: vec![],
            tree_fingerprint: "deadbeef".into(),
        };
        let bogus_items = vec![PersistedGuardCacheItem {
            key: bogus_key.clone(),
            inserted_at_unix_secs: guard_cache_unix_now(),
            exit_code: Some(0),
            output_tail_redacted: "from-unsafe".into(),
        }];
        let bogus_json = serde_json::to_vec(&bogus_items).unwrap();

        // Oversized cache must be rejected by hydrate.
        clear_guard_result_cache();
        let mut oversized = bogus_json.clone();
        oversized.resize(
            (crate::runtime_resources::MAX_GUARD_CACHE_FILE_BYTES as usize) + 1,
            b' ',
        );
        std::fs::write(&cache_path, &oversized).unwrap();
        hydrate_guard_result_cache_from_tmp(&tmp, &ws);
        assert!(
            !guard_result_cache()
                .lock()
                .unwrap()
                .contains_key(&bogus_key)
        );

        #[cfg(unix)]
        {
            clear_guard_result_cache();
            let outside = dir.path().join("outside_cache.json");
            std::fs::write(&outside, &bogus_json).unwrap();
            let _ = std::fs::remove_file(&cache_path);
            std::os::unix::fs::symlink(&outside, &cache_path).unwrap();
            hydrate_guard_result_cache_from_tmp(&tmp, &ws);
            assert!(
                !guard_result_cache()
                    .lock()
                    .unwrap()
                    .contains_key(&bogus_key)
            );
            let _ = std::fs::remove_file(&cache_path);
        }

        // Concurrent guard runs and materialize_runtime_resources under the same fs_lock preserve valid JSON and hit cache.
        clear_guard_result_cache();
        let _ = std::fs::remove_file(&cache_path);
        let counter_path = dir.path().join("concurrent.count");
        let cmd = if cfg!(windows) {
            format!("echo hit >> \"{}\"", counter_path.to_string_lossy())
        } else {
            format!("echo hit >> '{}'", counter_path.to_string_lossy())
        };
        let rule = EffectiveGuardRule {
            rule_id: "cache-race".into(),
            name: "cache race".into(),
            source_profile_id: "gov-core".into(),
            source_profile_slug: "core".into(),
            enforcement: GuardEnforcementMode::Advisory,
            cwd_scope: GuardCwdScope::Workspace,
            repo_selector: None,
            repo_marker_files: vec![],
            file_globs: vec![],
            platforms: vec![],
            required_tools: vec![],
            command: cmd,
            timeout_secs: 30,
            auto_run: true,
            covers_rule_tags: Vec::new(),
        };
        let policy = mk_policy(vec![rule]);
        let redactor = SecretRedactor::empty();
        let fs_lock = std::sync::Arc::new(tokio::sync::Mutex::new(()));
        let payload = taskflow_proto::ResolvedWorkspaceResourcesPayload {
            workspace_id: "WS-RACE".into(),
            bundle_digest: Some("sha256:race".into()),
            resources_manifest: serde_json::json!({ "schema_version": "2.2", "workspace_id": "WS-RACE" }),
            ssh_config: String::new(),
            ssh_keys: vec![],
            env_vars: BTreeMap::new(),
            managed_env_keys: vec![],
            redaction_secrets: vec![],
            acp_llm_env_vars: BTreeMap::new(),
            review_acp_llm_env_vars: BTreeMap::new(),
            acp_llm_provider_injection: None,
            review_acp_llm_provider_injection: None,
        };
        let ws_changed = vec!["a.txt".to_string()];
        let guard_fut = run_governance_guards_with_wall_ms(
            GuardExecutionContext {
                policy: &policy,
                workspace_dir: &ws,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &ws_changed,
                data_changed_files: &[],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            Some(&tmp),
            Some(fs_lock.as_ref()),
        );
        let mat_fut = async {
            for _ in 0..5 {
                let _g = fs_lock.lock().await;
                crate::runtime_resources::materialize_runtime_resources(&tmp, &payload).unwrap();
                drop(_g);
                tokio::task::yield_now().await;
            }
        };
        let ((r1, _), ()) = tokio::join!(guard_fut, mat_fut);
        assert_eq!(r1[0].status, GuardRunStatus::Passed);
        let parsed: Vec<PersistedGuardCacheItem> =
            serde_json::from_slice(&std::fs::read(&cache_path).unwrap()).unwrap();
        assert_eq!(parsed.len(), 1);

        clear_guard_result_cache();
        let (r2, _) = run_governance_guards_with_wall_ms(
            GuardExecutionContext {
                policy: &policy,
                workspace_dir: &ws,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &ws_changed,
                data_changed_files: &[],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            Some(&tmp),
            Some(fs_lock.as_ref()),
        )
        .await;
        assert!(r2[0].output_tail_redacted.contains("[CACHED_PASS"));
        assert_eq!(
            std::fs::read_to_string(&counter_path)
                .unwrap()
                .lines()
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn guard_runner_isolates_child_tmpdir_from_workspace_tmp_dir() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let ws_tmp = dir.path().join("ws_tmp");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&ws_tmp).unwrap();
        std::fs::write(ws.join("a.txt"), "hi").unwrap();
        let leaked_marker = dir.path().join("tmpdir_path.txt");
        let cmd = if cfg!(windows) {
            format!("echo %TMPDIR% > \"{}\"", leaked_marker.to_string_lossy())
        } else {
            format!(
                "printf '%s' \"$TMPDIR\" > \"{}\" && touch \"$TMPDIR/leaked.tmp\"",
                leaked_marker.to_string_lossy()
            )
        };
        let rule = EffectiveGuardRule {
            rule_id: "tmp-iso".into(),
            name: "tmp iso".into(),
            source_profile_id: "gov-core".into(),
            source_profile_slug: "core".into(),
            enforcement: GuardEnforcementMode::Required,
            cwd_scope: GuardCwdScope::Workspace,
            repo_selector: None,
            repo_marker_files: vec![],
            file_globs: vec![],
            platforms: vec![],
            required_tools: vec![],
            command: cmd,
            timeout_secs: 30,
            auto_run: true,
            covers_rule_tags: Vec::new(),
        };
        let policy = mk_policy(vec![rule]);
        let redactor = SecretRedactor::empty();
        let (runs, _) = run_governance_guards_with_wall_ms(
            GuardExecutionContext {
                policy: &policy,
                workspace_dir: &ws,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &["a.txt".into()],
                data_changed_files: &[],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: true,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            Some(&ws_tmp),
            None,
        )
        .await;
        assert_eq!(runs[0].status, GuardRunStatus::Passed);
        let used_tmpdir = std::fs::read_to_string(&leaked_marker).unwrap();
        let used_tmpdir = used_tmpdir.trim();
        assert!(!used_tmpdir.is_empty());
        assert_ne!(Path::new(used_tmpdir), ws_tmp.as_path());
        assert!(
            !Path::new(used_tmpdir).exists(),
            "scoped guard tmpdir must be purged after run"
        );
        assert!(
            std::fs::read_dir(&ws_tmp)
                .unwrap()
                .all(|e| e.unwrap().file_name() == "runtime"),
            "workspace tmp dir must not receive leaked guard tmp files"
        );
    }

    #[tokio::test]
    async fn skip_reason_classifies_single_multi_and_cargo_lib_skips() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        let rust_repo = data.join("rust_svc");
        let doc_repo = data.join("docs_svc");
        let ro_repo = data.join("ro_svc");
        std::fs::create_dir_all(ws.join("src")).unwrap();
        std::fs::create_dir_all(rust_repo.join("crates/lib_a/src")).unwrap();
        std::fs::create_dir_all(rust_repo.join("crates/bin_only/src")).unwrap();
        std::fs::create_dir_all(&doc_repo).unwrap();
        std::fs::create_dir_all(&ro_repo).unwrap();
        std::fs::write(
            rust_repo.join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/lib_a\", \"crates/bin_only\"]\n",
        )
        .unwrap();
        std::fs::write(
            rust_repo.join("crates/lib_a/Cargo.toml"),
            "[package]\nname = \"lib_a\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        std::fs::write(
            rust_repo.join("crates/lib_a/src/lib.rs"),
            "pub fn ok() {}\n",
        )
        .unwrap();
        std::fs::write(
            rust_repo.join("crates/bin_only/Cargo.toml"),
            "[package]\nname = \"bin_only\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        std::fs::write(
            rust_repo.join("crates/bin_only/src/main.rs"),
            "fn main() {}\n",
        )
        .unwrap();
        std::fs::write(doc_repo.join("README.md"), "# docs\n").unwrap();
        std::fs::write(ro_repo.join("Cargo.toml"), "[package]\nname = \"ro\"\n").unwrap();

        let redactor = SecretRedactor::empty();
        let rust_rule = EffectiveGuardRule {
            rule_id: "rust-lib-unit".into(),
            name: "Rust Lib Unit".into(),
            source_profile_id: "gov-rust-workspace".into(),
            source_profile_slug: "rust-workspace".into(),
            enforcement: GuardEnforcementMode::Advisory,
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec!["Cargo.toml".into()],
            file_globs: vec!["**/*.rs".into()],
            platforms: vec![],
            required_tools: vec![],
            command: "cargo test --workspace --lib".into(),
            timeout_secs: 60,
            auto_run: true,
            covers_rule_tags: Vec::new(),
        };
        let policy = mk_policy(vec![rust_rule.clone()]);

        let expect_skip = |ctx: GuardExecutionContext<'_>| -> Box<GuardRunEvidence> {
            match resolve_rule_targets(
                &rust_rule,
                compile_rule_globset(&rust_rule).unwrap().as_ref(),
                &ctx,
            ) {
                Err(ev) => ev,
                Ok(_) => panic!("expected SkippedNoMatch error"),
            }
        };

        // 1. Single-root: data_dir missing -> DataStoreUnavailable.
        let pds_single = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            sync_policy: DataRepoSyncPolicy::AutoCommitPush,
            ..Default::default()
        };
        let missing = dir.path().join("does-not-exist");
        let r_unavail = expect_skip(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&missing),
            process_data_store: Some(&pds_single),
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        });
        assert_eq!(
            r_unavail.skip_reason,
            Some(GuardSkipReason::DataStoreUnavailable)
        );

        // 2. Single-root READ_ONLY_PULL -> ReadOnlyRepo.
        let pds_ro = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::SingleRoot,
            sync_policy: DataRepoSyncPolicy::ReadOnlyPull,
            ..Default::default()
        };
        let r_ro = expect_skip(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&rust_repo),
            process_data_store: Some(&pds_ro),
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        });
        assert_eq!(r_ro.skip_reason, Some(GuardSkipReason::ReadOnlyRepo));

        // 3. Single-root marker mismatch -> MarkerMismatch; marker present + no .rs -> NoChangedFiles.
        let r_mm = expect_skip(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&doc_repo),
            process_data_store: Some(&pds_single),
            ws_changed_files: &[],
            data_changed_files: &[(None, "README.md".into())],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        });
        assert_eq!(r_mm.skip_reason, Some(GuardSkipReason::MarkerMismatch));

        let r_nc = expect_skip(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&rust_repo),
            process_data_store: Some(&pds_single),
            ws_changed_files: &[],
            data_changed_files: &[(None, "README.md".into())],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        });
        assert_eq!(r_nc.skip_reason, Some(GuardSkipReason::NoChangedFiles));

        // 4. Multi-subdir: all RO -> ReadOnlyRepo; no marker match -> MarkerMismatch; marker match + no matching glob -> NoChangedFiles.
        let mk_sub =
            |id: &str, mount: &str, pol: DataRepoSyncPolicy| taskflow_proto::DataRepoConfig {
                repo_id: id.into(),
                mount_path: mount.into(),
                sync_policy: pol,
                ..Default::default()
            };
        let pds_all_ro = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![mk_sub("ro_svc", "ro_svc", DataRepoSyncPolicy::ReadOnlyPull)],
            ..Default::default()
        };
        let m_ro = expect_skip(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds_all_ro),
            ws_changed_files: &[],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        });
        assert_eq!(m_ro.skip_reason, Some(GuardSkipReason::ReadOnlyRepo));

        let pds_no_marker = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![mk_sub(
                "docs_svc",
                "docs_svc",
                DataRepoSyncPolicy::AutoCommitPush,
            )],
            ..Default::default()
        };
        let m_mm = expect_skip(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds_no_marker),
            ws_changed_files: &[],
            data_changed_files: &[(Some("docs_svc".into()), "README.md".into())],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        });
        assert_eq!(m_mm.skip_reason, Some(GuardSkipReason::MarkerMismatch));

        let pds_multi = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                mk_sub("docs_svc", "docs_svc", DataRepoSyncPolicy::AutoCommitPush),
                mk_sub("rust_svc", "rust_svc", DataRepoSyncPolicy::AutoCommitPush),
            ],
            ..Default::default()
        };
        let m_nc = expect_skip(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&data),
            process_data_store: Some(&pds_multi),
            ws_changed_files: &[],
            data_changed_files: &[(Some("docs_svc".into()), "README.md".into())],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        });
        assert_eq!(m_nc.skip_reason, Some(GuardSkipReason::NoChangedFiles));

        // 5. rust-lib-unit CargoLibScopeDecision::Skip (binary-only crate) -> NoAffectedTarget.
        let lib_skip_runs = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: Some(&rust_repo),
            process_data_store: Some(&pds_single),
            ws_changed_files: &[],
            data_changed_files: &[(None, "crates/bin_only/src/main.rs".into())],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(lib_skip_runs.len(), 1);
        assert_eq!(lib_skip_runs[0].status, GuardRunStatus::SkippedNoMatch);
        assert_eq!(
            lib_skip_runs[0].skip_reason,
            Some(GuardSkipReason::NoAffectedTarget)
        );
    }

    #[tokio::test]
    async fn strip_ansi_escape_sequences_and_default_no_color_env() {
        let sample = "\x1b[33m344ms\x1b[2m\x1b[22m\x1b[39m 中文 \x1b]8;;https://example.com\x07link\x1b]8;;\x07 ok\x1b(B\nnext";
        assert_eq!(
            strip_ansi_escape_sequences(sample).as_ref(),
            "344ms 中文 link ok\nnext"
        );
        // Secret spanning across ANSI SGR codes must be redacted after stripping.
        let redactor = SecretRedactor::from_entries(&[ResolvedSecretEntry {
            alias: "TEST_TOKEN".into(),
            value: "sk-supersecretvalue123".into(),
        }]);
        let dirty_stdout = b"tok=\x1b[31msk-super\x1b[0msecretvalue123 \x1b[32mdone\x1b[39m";
        let cleaned = format_guard_streams_tail_redacted(dirty_stdout, b"", &redactor, None, false);
        assert!(
            !cleaned.contains('\x1b'),
            "ANSI ESC must be stripped: {cleaned:?}"
        );
        assert!(
            !cleaned.contains("sk-supersecretvalue123"),
            "secret must be redacted after ANSI strip: {cleaned:?}"
        );
        assert!(
            cleaned.contains("done"),
            "plain output preserved: {cleaned:?}"
        );
        // Unterminated OSC must not swallow the following newline or line.
        assert_eq!(
            strip_ansi_escape_sequences("\x1b]8;;unterminated\nkeep-me").as_ref(),
            "\nkeep-me"
        );

        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        #[cfg(windows)]
        let cmd_str = "python -c \"import os; print('NC=' + os.environ.get('NO_COLOR','') + ',FC=' + os.environ.get('FORCE_COLOR',''))\"";
        #[cfg(not(windows))]
        let cmd_str = "python3 -c \"import os; print('NC=' + os.environ.get('NO_COLOR','') + ',FC=' + os.environ.get('FORCE_COLOR',''))\"";
        let policy = mk_policy(vec![mk_rule(
            "check-no-color",
            vec![],
            GuardCwdScope::Workspace,
            cmd_str,
            GuardEnforcementMode::Required,
        )]);
        let res = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &["README.md".to_string()],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].status, GuardRunStatus::Passed);
        assert!(
            res[0].output_tail_redacted.contains("NC=1,FC=0"),
            "expected NO_COLOR=1 and FORCE_COLOR=0 in child env, got {:?}",
            res[0].output_tail_redacted
        );
    }

    #[tokio::test]
    async fn canonical_dedup_unwraps_make_go_and_node_and_reuses_primary_outcome() {
        let dir = tempfile::tempdir().unwrap();
        let go_repo = dir.path().join("go_repo");
        let node_repo = dir.path().join("node_repo");
        let node_pnpm_repo = dir.path().join("node_pnpm_repo");
        let node_placeholder = dir.path().join("node_placeholder");
        std::fs::create_dir_all(&go_repo).unwrap();
        std::fs::create_dir_all(&node_repo).unwrap();
        std::fs::create_dir_all(&node_pnpm_repo).unwrap();
        std::fs::create_dir_all(&node_placeholder).unwrap();

        std::fs::write(
            go_repo.join("Makefile"),
            "export PATH := $(GOPATH)/bin:$(PATH)\nexport GO111MODULE=on\ntest:\n\t@echo \"Running tests...\"\n\tTMPDIR=/tmp go test -mod=vendor -count=1 ./...\n",
        )
        .unwrap();
        let has_yarn = |t: &str| t == "yarn";
        let has_none = |_: &str| false;
        let go_c1 =
            canonicalize_guard_command_for_dedup_with_tool_probe("make test", &go_repo, &has_none);
        let go_c2 = canonicalize_guard_command_for_dedup_with_tool_probe(
            "make --no-print-directory test",
            &go_repo,
            &has_none,
        );
        assert_eq!(go_c1, go_c2);
        if !cfg!(windows) {
            assert_eq!(go_c1, "TMPDIR=/tmp go test -mod=vendor -count=1 ./...");
        }

        let builtin_node_test = "node -e \"const e=require('fs').existsSync,q=require('child_process').spawnSync,x=process.exit,f='./package.json',s=e(f)&&require(f).scripts||{},t=s.test&&!/no test specified/i.test(s.test),p=e('pnpm-lock.yaml')?'pnpm':e('yarn.lock')?'yarn':'npm',w=process.platform=='win32';if(t){if(p!='npm'&&q(p,['--version'],{shell:w}).status!==0){console.error('[MISSING_TOOL: '+p+']');x(1)}if(!e('node_modules'))throw'no node_modules';let r=q(p,['test'],{stdio:'inherit',shell:w});if(r.status!==0)x(r.status||1)}\"";
        std::fs::write(
            node_repo.join("package.json"),
            r#"{"scripts":{"test":"vitest run","build":"vite build"}}"#,
        )
        .unwrap();
        std::fs::write(node_repo.join("yarn.lock"), "").unwrap();
        std::fs::write(
            node_repo.join("Makefile"),
            "PKG_RUN := $(shell command -v yarn >/dev/null 2>&1 && echo yarn || echo npm run)\nbuild: format\n\t$(PKG_RUN) build\ntest:\n\t$(PKG_RUN) test\n",
        )
        .unwrap();
        assert_eq!(
            canonicalize_guard_command_for_dedup_with_tool_probe(
                "make test",
                &node_repo,
                &has_yarn
            ),
            "__tf_node_pkg__:yarn:test"
        );
        // Without yarn installed, conditional Makefile falls back to npm run and must NOT merge.
        assert_eq!(
            canonicalize_guard_command_for_dedup_with_tool_probe(
                "make test",
                &node_repo,
                &has_none
            ),
            "make test"
        );
        assert_eq!(
            canonicalize_guard_command_for_dedup_with_tool_probe(
                builtin_node_test,
                &node_repo,
                &has_yarn
            ),
            "__tf_node_pkg__:yarn:test"
        );
        // Target with prerequisites must NOT unwrap.
        assert_eq!(
            canonicalize_guard_command_for_dedup_with_tool_probe(
                "make build",
                &node_repo,
                &has_yarn
            ),
            "make build"
        );

        // pnpm lockfile + command -v yarn Makefile must NOT falsely merge.
        std::fs::write(
            node_pnpm_repo.join("package.json"),
            r#"{"scripts":{"test":"vitest run"}}"#,
        )
        .unwrap();
        std::fs::write(node_pnpm_repo.join("pnpm-lock.yaml"), "").unwrap();
        std::fs::write(
            node_pnpm_repo.join("Makefile"),
            "PKG_RUN := $(shell command -v yarn >/dev/null 2>&1 && echo yarn || echo npm run)\ntest:\n\t$(PKG_RUN) test\n",
        )
        .unwrap();
        assert_eq!(
            canonicalize_guard_command_for_dedup_with_tool_probe(
                builtin_node_test,
                &node_pnpm_repo,
                &has_yarn
            ),
            "__tf_node_pkg__:pnpm:test"
        );
        assert_eq!(
            canonicalize_guard_command_for_dedup_with_tool_probe(
                "make test",
                &node_pnpm_repo,
                &has_yarn
            ),
            "make test"
        );

        // Placeholder "no test specified" must NOT canonicalize.
        std::fs::write(
            node_placeholder.join("package.json"),
            r#"{"scripts":{"test":"echo \"Error: no test specified\" && exit 1"}}"#,
        )
        .unwrap();
        assert_ne!(
            canonicalize_guard_command_for_dedup_with_tool_probe(
                builtin_node_test,
                &node_placeholder,
                &has_none
            ),
            "__tf_node_pkg__:npm:test"
        );

        // Cross-platform runtime dedup: npm test (ADVISORY 120s) vs npm run test (REQUIRED 240s)
        // must execute once with REQUIRED as primary and ADVISORY reusing its outcome.
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let counter_path = ws.join("runs.txt");
        std::fs::write(
            ws.join("run_test.js"),
            "const fs = require('fs');\nfs.appendFileSync('runs.txt', 'x\\n');\nconsole.log('from-primary');\n",
        )
        .unwrap();
        std::fs::write(
            ws.join("package.json"),
            r#"{"name":"dedup-demo","scripts":{"test":"node run_test.js"}}"#,
        )
        .unwrap();
        let mut r_adv = mk_rule(
            "adv-npm-test",
            vec![],
            GuardCwdScope::Workspace,
            "npm test",
            GuardEnforcementMode::Advisory,
        );
        r_adv.timeout_secs = 120;
        let mut r_req = mk_rule(
            "req-npm-run-test",
            vec![],
            GuardCwdScope::Workspace,
            "npm run test",
            GuardEnforcementMode::Required,
        );
        r_req.timeout_secs = 240;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let redactor = SecretRedactor::empty();
        let res = run_governance_guards(GuardExecutionContext {
            policy: &mk_policy(vec![r_adv, r_req]),
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &["a.js".to_string()],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: Some(tx),
            repo_pre_heads: None,
        })
        .await;

        assert_eq!(res.len(), 2);
        let run_count = std::fs::read_to_string(&counter_path)
            .unwrap()
            .lines()
            .count();
        assert_eq!(
            run_count, 1,
            "equivalent npm commands must execute only once"
        );
        assert_eq!(res[0].rule_id, "adv-npm-test");
        assert_eq!(res[0].status, GuardRunStatus::Passed);
        assert_eq!(res[0].duration_ms, 0);
        assert!(
            res[0]
                .output_tail_redacted
                .starts_with("[DEDUP_REUSED from=req-npm-run-test]\n"),
            "unexpected follower tail: {:?}",
            res[0].output_tail_redacted
        );
        assert_eq!(res[1].rule_id, "req-npm-run-test");
        assert_eq!(res[1].status, GuardRunStatus::Passed);
        assert!(!res[1].output_tail_redacted.contains("[DEDUP_REUSED"));

        let mut last_snap = Vec::new();
        while let Ok(snap) = rx.try_recv() {
            last_snap = snap;
        }
        assert_eq!(last_snap.len(), 2);
        assert!(
            last_snap
                .iter()
                .all(|it| it.status != "PENDING" && it.status != "RUNNING")
        );
        assert_eq!(
            last_snap[0].scope_note.as_deref(),
            Some("dedup:req-npm-run-test")
        );

        #[cfg(not(windows))]
        if std::process::Command::new("make")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
        {
            let ws_mk = dir.path().join("ws_mk");
            std::fs::create_dir_all(&ws_mk).unwrap();
            let mk_counter = ws_mk.join("mk_runs.txt");
            std::fs::write(
                ws_mk.join("run_mk.js"),
                "require('fs').appendFileSync('mk_runs.txt', 'x\\n');\nconsole.log('from-make');\n",
            )
            .unwrap();
            std::fs::write(ws_mk.join("Makefile"), "test:\n\t@node run_mk.js\n").unwrap();
            let r1 = mk_rule(
                "adv-make-test",
                vec![],
                GuardCwdScope::Workspace,
                "make test",
                GuardEnforcementMode::Advisory,
            );
            let r2 = mk_rule(
                "req-make-test",
                vec![],
                GuardCwdScope::Workspace,
                "make --no-print-directory test",
                GuardEnforcementMode::Required,
            );
            let mk_res = run_governance_guards(GuardExecutionContext {
                policy: &mk_policy(vec![r1, r2]),
                workspace_dir: &ws_mk,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &["a.txt".to_string()],
                data_changed_files: &[],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            })
            .await;
            assert_eq!(mk_res.len(), 2);
            assert_eq!(
                std::fs::read_to_string(&mk_counter)
                    .unwrap()
                    .lines()
                    .count(),
                1
            );
            assert!(
                mk_res[0]
                    .output_tail_redacted
                    .starts_with("[DEDUP_REUSED from=req-make-test]\n")
            );
        }
    }

    #[tokio::test]
    async fn required_rules_schedule_before_advisory_and_timeout_distinguishes_rule_vs_budget() {
        assert_eq!(
            compute_effective_turn_budget_secs(300, 1, true, false, None),
            300
        );
        assert_eq!(
            compute_effective_turn_budget_secs(300, 2, true, false, None),
            390
        );
        assert_eq!(
            compute_effective_turn_budget_secs(300, 3, true, false, None),
            480
        );
        assert_eq!(
            compute_effective_turn_budget_secs(300, 5, true, false, None),
            600
        );
        assert_eq!(
            compute_effective_turn_budget_secs(300, 5, true, false, Some("420")),
            420
        );
        assert_eq!(
            compute_effective_turn_budget_secs(300, 5, true, false, Some("5")),
            60
        );
        assert_eq!(
            compute_effective_turn_budget_secs(300, 5, true, false, Some("9999")),
            1800
        );
        // Manual runs are capped at GUARD_TOTAL_TURN_BUDGET_MAX_SECS (600s) so RPC/HTTP (630s) stays aligned.
        assert_eq!(
            compute_effective_turn_budget_secs(300, 5, true, true, Some("1800")),
            GUARD_TOTAL_TURN_BUDGET_MAX_SECS
        );
        assert_eq!(
            GUARD_MANUAL_RUN_RPC_TIMEOUT_SECS,
            GUARD_TOTAL_TURN_BUDGET_MAX_SECS + 30
        );
        assert_eq!(
            compute_effective_turn_budget_secs(10, 5, false, false, None),
            10
        );

        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let log_file = ws.join("order.log");
        let log_str = log_file.to_string_lossy().replace('\\', "/");
        #[cfg(windows)]
        let py = "python";
        #[cfg(not(windows))]
        let py = "python3";
        let adv_cmd = format!(
            "{py} -c \"import time; f=open('{log_str}','a'); f.write('adv_start'+chr(10)); f.flush(); time.sleep(0.08); f.write('adv_end'+chr(10)); f.close()\""
        );
        let req_cmd = format!(
            "{py} -c \"import time; f=open('{log_str}','a'); f.write('req_start'+chr(10)); f.flush(); time.sleep(0.08); f.write('req_end'+chr(10)); f.close()\""
        );
        let policy = mk_policy(vec![
            mk_rule(
                "adv-first-in-list",
                vec![],
                GuardCwdScope::Workspace,
                &adv_cmd,
                GuardEnforcementMode::Advisory,
            ),
            mk_rule(
                "req-second-in-list",
                vec![],
                GuardCwdScope::Workspace,
                &req_cmd,
                GuardEnforcementMode::Required,
            ),
        ]);
        let redactor = SecretRedactor::empty();
        let res = run_governance_guards_with_limits(
            &GuardExecutionContext {
                policy: &policy,
                workspace_dir: &ws,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &["README.md".to_string()],
                data_changed_files: &[],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            30,
            1,
        )
        .await;
        assert_eq!(res.len(), 2);
        assert_eq!(res[0].status, GuardRunStatus::Passed);
        assert_eq!(res[1].status, GuardRunStatus::Passed);
        let lines: Vec<String> = std::fs::read_to_string(&log_file)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert_eq!(
            lines,
            vec!["req_start", "req_end", "adv_start", "adv_end"],
            "REQUIRED rule must complete before ADVISORY starts"
        );

        // Rule timeout < remaining turn budget.
        let mut r_rule_to = mk_rule(
            "rule-timeout",
            vec![],
            GuardCwdScope::Workspace,
            &format!("{py} -c \"import time; time.sleep(10)\""),
            GuardEnforcementMode::Required,
        );
        r_rule_to.timeout_secs = 1;
        let to_rule = run_governance_guards_with_limits(
            &GuardExecutionContext {
                policy: &mk_policy(vec![r_rule_to]),
                workspace_dir: &ws,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &["README.md".to_string()],
                data_changed_files: &[],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            10,
            1,
        )
        .await;
        assert_eq!(to_rule[0].status, GuardRunStatus::TimedOut);
        assert!(
            to_rule[0]
                .output_tail_redacted
                .contains("[TIMED_OUT after 1s (rule timeout=1s)]"),
            "unexpected rule timeout message: {:?}",
            to_rule[0].output_tail_redacted
        );

        // Turn budget < rule timeout -> truncated by turn guard budget.
        let mut r_budget_to = mk_rule(
            "budget-timeout",
            vec![],
            GuardCwdScope::Workspace,
            &format!("{py} -c \"import time; time.sleep(10)\""),
            GuardEnforcementMode::Required,
        );
        r_budget_to.timeout_secs = 10;
        let to_budget = run_governance_guards_with_limits(
            &GuardExecutionContext {
                policy: &mk_policy(vec![r_budget_to]),
                workspace_dir: &ws,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &["README.md".to_string()],
                data_changed_files: &[],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            2,
            1,
        )
        .await;
        assert_eq!(to_budget[0].status, GuardRunStatus::TimedOut);
        assert!(
            to_budget[0]
                .output_tail_redacted
                .contains("truncated by turn guard budget=2s; rule timeout=10s)"),
            "unexpected budget timeout message: {:?}",
            to_budget[0].output_tail_redacted
        );
    }

    #[tokio::test]
    async fn go_scoping_ignores_non_embedded_docs_but_fails_closed_on_embed_and_config() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::create_dir_all(repo.join("pkg/a")).unwrap();
        std::fs::create_dir_all(repo.join("pkg/b")).unwrap();
        std::fs::create_dir_all(repo.join("pkg/c")).unwrap();
        std::fs::create_dir_all(repo.join("docs")).unwrap();
        std::fs::write(repo.join("go.mod"), "module example.com/demo\n\ngo 1.22\n").unwrap();
        std::fs::write(
            repo.join("pkg/a/a.go"),
            "package a\nfunc A() int { return 1 }\n",
        )
        .unwrap();
        std::fs::write(
            repo.join("pkg/b/b.go"),
            "package b\nfunc B() int { return 2 }\n",
        )
        .unwrap();
        std::fs::write(
            repo.join("pkg/c/c.go"),
            "package c\nfunc C() int { return 3 }\n",
        )
        .unwrap();
        std::fs::write(repo.join("docs/design.md"), "# Design\n").unwrap();
        std::fs::write(repo.join("README.md"), "# Demo\n").unwrap();

        assert!(is_safe_non_go_doc_file_for_go_scoping(
            "docs/design.md",
            repo
        ));
        assert!(is_safe_non_go_doc_file_for_go_scoping("README.md", repo));
        assert!(!is_safe_non_go_doc_file_for_go_scoping("config.yaml", repo));

        let go_available = std::process::Command::new("go")
            .arg("version")
            .output()
            .is_ok_and(|o| o.status.success());
        let go_rule = EffectiveGuardRule {
            rule_id: "go-unit".into(),
            name: "Go unit".into(),
            source_profile_id: "gov-go".into(),
            source_profile_slug: "go-web".into(),
            file_globs: vec![],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec!["go.mod".into()],
            command: "go test ./...".into(),
            enforcement: GuardEnforcementMode::Required,
            auto_run: true,
            timeout_secs: 60,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        };
        if go_available {
            match try_scope_go_module_test_with_pre_head(
                &go_rule,
                repo,
                &[
                    "pkg/a/a.go".into(),
                    "docs/design.md".into(),
                    "README.md".into(),
                ],
                false,
                None,
            )
            .await
            {
                CargoLibScopeDecision::Scoped { command, .. } => {
                    assert_eq!(command, "go test ./pkg/a");
                }
                other => panic!("expected scoped ./pkg/a, got {other:?}"),
            }
            assert!(matches!(
                try_scope_go_module_test_with_pre_head(
                    &go_rule,
                    repo,
                    &["pkg/a/a.go".into(), "config.yaml".into()],
                    false,
                    None
                )
                .await,
                CargoLibScopeDecision::FullWorkspace
            ));
        }

        // Adding //go:embed in ancestor dir must fail closed for docs/design.md.
        std::fs::write(
            repo.join("embed.go"),
            "package demo\nimport _ \"embed\"\n//go:embed docs/*.md\nvar docs string\n",
        )
        .unwrap();
        assert!(!is_safe_non_go_doc_file_for_go_scoping(
            "docs/design.md",
            repo
        ));
        if go_available {
            assert!(matches!(
                try_scope_go_module_test_with_pre_head(
                    &go_rule,
                    repo,
                    &["pkg/a/a.go".into(), "docs/design.md".into()],
                    false,
                    None
                )
                .await,
                CargoLibScopeDecision::FullWorkspace
            ));
        }
    }

    #[tokio::test]
    async fn heavy_guard_classification_and_semaphore_bounds_concurrency() {
        assert!(is_heavy_guard_command("go test ./...", "go test ./..."));
        assert!(is_heavy_guard_command(
            "TMPDIR=/tmp go test -mod=vendor ./...",
            "TMPDIR=/tmp go test -mod=vendor ./..."
        ));
        assert!(is_heavy_guard_command(
            "cargo test --workspace --lib",
            "cargo test --workspace --lib"
        ));
        assert!(is_heavy_guard_command("make test", "make test"));
        assert!(is_heavy_guard_command(
            "make -C subdir test",
            "make -C subdir test"
        ));
        assert!(is_heavy_guard_command(
            "make -f custom.mk test",
            "make -f custom.mk test"
        ));
        assert!(is_heavy_guard_command(
            "cargo +nightly test --lib",
            "cargo +nightly test --lib"
        ));
        assert!(is_heavy_guard_command("npx vitest run", "npx vitest run"));
        assert!(is_heavy_guard_command(
            "pnpm exec vitest run",
            "pnpm exec vitest run"
        ));
        assert!(is_heavy_guard_command(
            "yarn dlx playwright test",
            "yarn dlx playwright test"
        ));
        assert!(!is_heavy_guard_command(
            "echo \"a; go test ./...\"",
            "echo \"a; go test ./...\""
        ));
        assert!(is_heavy_guard_command("vitest run", "vitest run"));
        assert!(is_heavy_guard_command(
            "node -e \"...\"",
            "__tf_node_pkg__:yarn:test"
        ));
        assert!(!is_heavy_guard_command(
            "node -e \"...\"",
            "__tf_node_pkg__:yarn:lint"
        ));
        assert!(!is_heavy_guard_command("gofmt -l .", "gofmt -l ."));
        assert!(!is_heavy_guard_command(
            "cargo fmt --all -- --check",
            "cargo fmt --all -- --check"
        ));
        assert!(!is_heavy_guard_command(
            "node --check a.js",
            "node --check a.js"
        ));
        assert!(!is_heavy_guard_command("bash -n a.sh", "bash -n a.sh"));

        // Verify semaphore bounds heavy commands to 1 when max_heavy_concurrency = 1 across 2 cwds.
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        let r1 = data.join("r1");
        let r2 = data.join("r2");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&r1).unwrap();
        std::fs::create_dir_all(&r2).unwrap();
        let log_file = dir.path().join("heavy.log");
        let log_json = serde_json::to_string(&log_file.to_string_lossy().to_string()).unwrap();
        for (repo_dir, tag) in [(&r1, "1"), (&r2, "2")] {
            std::fs::write(
                repo_dir.join("run_test.js"),
                format!(
                    "const fs = require('fs');\nconst p = {log_json};\nfs.appendFileSync(p, 's{tag}\\n');\nsetTimeout(() => fs.appendFileSync(p, 'e{tag}\\n'), 150);\n"
                ),
            )
            .unwrap();
            std::fs::write(
                repo_dir.join("package.json"),
                r#"{"name":"heavy-demo","scripts":{"test":"node run_test.js"}}"#,
            )
            .unwrap();
        }
        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![
                DataRepoConfig {
                    repo_id: "r1".into(),
                    display_name: None,
                    mount_path: "r1".into(),
                    git_repo_url: "https://example.com/r1.git".into(),
                    base_ref: "main".into(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    role: DataRepoRole::Component,
                    enabled: true,
                },
                DataRepoConfig {
                    repo_id: "r2".into(),
                    display_name: None,
                    mount_path: "r2".into(),
                    git_repo_url: "https://example.com/r2.git".into(),
                    base_ref: "main".into(),
                    work_branch: None,
                    credential_ref: None,
                    sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                    clone_depth: None,
                    role: DataRepoRole::Component,
                    enabled: true,
                },
            ],
            ..Default::default()
        };
        let policy = mk_policy(vec![mk_rule(
            "npm-test",
            vec![],
            GuardCwdScope::DataRepo,
            "npm test",
            GuardEnforcementMode::Required,
        )]);
        let redactor = SecretRedactor::empty();
        let res = run_governance_guards_inner(
            &GuardExecutionContext {
                policy: &policy,
                workspace_dir: &ws,
                data_dir: Some(&data),
                process_data_store: Some(&pds),
                ws_changed_files: &[],
                data_changed_files: &[
                    (Some("r1".into()), "a.js".into()),
                    (Some("r2".into()), "b.js".into()),
                ],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            30,
            1,
            false,
            1,
        )
        .await;
        assert_eq!(res.len(), 2);
        assert!(res.iter().all(|e| e.status == GuardRunStatus::Passed));
        let lines: Vec<String> = std::fs::read_to_string(&log_file)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        assert!(
            lines == vec!["s1", "e1", "s2", "e2"] || lines == vec!["s2", "e2", "s1", "e1"],
            "expected strictly non-overlapping heavy guard runs, got {lines:?}"
        );
    }

    #[tokio::test]
    async fn global_two_wave_schedules_cross_repo_required_before_slow_advisory() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        let data = dir.path().join("data");
        std::fs::create_dir_all(&ws).unwrap();
        let log_file = dir.path().join("waves.log");
        let log_json = serde_json::to_string(&log_file.to_string_lossy().to_string()).unwrap();

        let mk_repo_cfg = |id: &str| {
            let repo_dir = data.join(id);
            std::fs::create_dir_all(&repo_dir).unwrap();
            let sleep_ms = if id == "r1" { 150 } else { 40 };
            std::fs::write(
                repo_dir.join("run_test.js"),
                format!(
                    "const fs = require('fs');\nconst p = {log_json};\nfs.appendFileSync(p, '{id}_start\\n');\nsetTimeout(() => fs.appendFileSync(p, '{id}_end\\n'), {sleep_ms});\n"
                ),
            )
            .unwrap();
            std::fs::write(
                repo_dir.join("package.json"),
                r#"{"name":"wave-demo","scripts":{"test":"node run_test.js"}}"#,
            )
            .unwrap();
            DataRepoConfig {
                repo_id: id.into(),
                display_name: None,
                mount_path: id.into(),
                git_repo_url: format!("https://example.com/{id}.git"),
                base_ref: "main".into(),
                work_branch: None,
                credential_ref: None,
                sync_policy: DataRepoSyncPolicy::AutoCommitPush,
                clone_depth: None,
                role: DataRepoRole::Component,
                enabled: true,
            }
        };
        let pds = ProcessDataStoreConfig {
            enabled: true,
            layout_mode: DataStoreLayoutMode::MultiSubdir,
            repos: vec![mk_repo_cfg("r1"), mk_repo_cfg("r2"), mk_repo_cfg("r3")],
            ..Default::default()
        };
        let mut adv_r1 = mk_rule(
            "adv-r1",
            vec![],
            GuardCwdScope::DataRepo,
            "npm test",
            GuardEnforcementMode::Advisory,
        );
        adv_r1.repo_selector = Some("r1".into());
        let mut req_r2 = mk_rule(
            "req-r2",
            vec![],
            GuardCwdScope::DataRepo,
            "npm test",
            GuardEnforcementMode::Required,
        );
        req_r2.repo_selector = Some("r2".into());
        let mut req_r3 = mk_rule(
            "req-r3",
            vec![],
            GuardCwdScope::DataRepo,
            "npm test",
            GuardEnforcementMode::Required,
        );
        req_r3.repo_selector = Some("r3".into());
        let redactor = SecretRedactor::empty();
        let res = run_governance_guards_inner(
            &GuardExecutionContext {
                policy: &mk_policy(vec![adv_r1, req_r2, req_r3]),
                workspace_dir: &ws,
                data_dir: Some(&data),
                process_data_store: Some(&pds),
                ws_changed_files: &[],
                data_changed_files: &[
                    (Some("r1".into()), "a.js".into()),
                    (Some("r2".into()), "b.js".into()),
                    (Some("r3".into()), "c.js".into()),
                ],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            30,
            1,
            false,
            1,
        )
        .await;
        assert_eq!(res.len(), 3);
        assert!(res.iter().all(|e| e.status == GuardRunStatus::Passed));
        let lines: Vec<String> = std::fs::read_to_string(&log_file)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect();
        let r1_start = lines.iter().position(|l| l == "r1_start").unwrap();
        let r2_end = lines.iter().position(|l| l == "r2_end").unwrap();
        let r3_end = lines.iter().position(|l| l == "r3_end").unwrap();
        assert!(
            r2_end < r1_start && r3_end < r1_start,
            "all REQUIRED repos must finish before ADVISORY starts, got {lines:?}"
        );
    }

    #[test]
    fn make_node_unwrap_invalidates_reassigned_vars_and_distinguishes_npm_vs_npm_run() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::write(
            repo.join("package.json"),
            r#"{"scripts":{"test":"vitest run","lint":"eslint ."}}"#,
        )
        .unwrap();
        let has_all = |_: &str| true;

        // Reassignment via +=, ::=, :::=, !=, ?=, continuation, or pattern-specific override must invalidate prior safe value.
        for bad_mk in [
            "PKG_RUN := yarn\nPKG_RUN += --cwd apps/web\ntest:\n\t$(PKG_RUN) test\n",
            "PKG_RUN := yarn\nPKG_RUN ::= pnpm\ntest:\n\t$(PKG_RUN) test\n",
            "PKG_RUN := yarn\nPKG_RUN :::= pnpm\ntest:\n\t$(PKG_RUN) test\n",
            "PKG_RUN := yarn\nPKG_RUN != echo npm\ntest:\n\t$(PKG_RUN) test\n",
            "PKG_RUN := yarn\nPKG_RUN ?= npm\ntest:\n\t$(PKG_RUN) test\n",
            "PKG_RUN ?= yarn\ntest:\n\t$(PKG_RUN) test\n",
            "PKG_RUN := yarn\n%: PKG_RUN := npm\ntest:\n\t$(PKG_RUN) test\n",
            "PKG_RUN := yarn\nPKG_RUN := \\\n\tpnpm\ntest:\n\t$(PKG_RUN) test\n",
        ] {
            std::fs::write(repo.join("Makefile"), bad_mk).unwrap();
            assert_eq!(
                unwrap_safe_make_node_script_command("make test", repo, &has_all),
                None,
                "stale variable must be invalidated for:\n{bad_mk}"
            );
        }

        // FixedNpmRun allows `$(PKG_RUN) test` and rejects `$(PKG_RUN) run test`.
        std::fs::write(
            repo.join("Makefile"),
            "PKG_RUN := npm run\ntest:\n\t$(PKG_RUN) test\nbad:\n\t$(PKG_RUN) run test\n",
        )
        .unwrap();
        assert_eq!(
            unwrap_safe_make_node_script_command("make test", repo, &has_all).as_deref(),
            Some("__tf_node_pkg__:npm:test")
        );
        assert_eq!(
            unwrap_safe_make_node_script_command("make bad", repo, &has_all),
            None
        );

        // FixedNpm allows lifecycle shorthand `test` and `run lint`, rejects bare `lint`.
        std::fs::write(
            repo.join("Makefile"),
            "PKG_RUN := npm\ntest:\n\t$(PKG_RUN) test\nbadlint:\n\t$(PKG_RUN) lint\ngoodlint:\n\t$(PKG_RUN) run lint\n",
        )
        .unwrap();
        assert_eq!(
            unwrap_safe_make_node_script_command("make test", repo, &has_all).as_deref(),
            Some("__tf_node_pkg__:npm:test")
        );
        assert_eq!(
            unwrap_safe_make_node_script_command("make badlint", repo, &has_all),
            None
        );
        assert_eq!(
            unwrap_safe_make_node_script_command("make goodlint", repo, &has_all).as_deref(),
            Some("__tf_node_pkg__:npm:lint")
        );

        // Direct npm lint vs npm run lint.
        assert_eq!(
            canonicalize_guard_command_for_dedup_with_tool_probe("npm lint", repo, &has_all),
            "npm lint"
        );
        assert_eq!(
            canonicalize_guard_command_for_dedup_with_tool_probe("npm run lint", repo, &has_all),
            "__tf_node_pkg__:npm:lint"
        );
    }

    #[tokio::test]
    async fn dedup_prefers_non_serial_with_max_timeout_and_blocks_missing_tool_contagion() {
        let dir = tempfile::tempdir().unwrap();
        let yarn_repo = dir.path().join("yarn_repo");
        std::fs::create_dir_all(&yarn_repo).unwrap();
        std::fs::write(
            yarn_repo.join("package.json"),
            r#"{"scripts":{"test":"vitest run"}}"#,
        )
        .unwrap();
        std::fs::write(yarn_repo.join("yarn.lock"), "").unwrap();
        std::fs::write(
            yarn_repo.join("Makefile"),
            "PKG_RUN := $(shell command -v yarn >/dev/null 2>&1 && echo yarn || echo npm run)\ntest:\n\t$(PKG_RUN) test\n",
        )
        .unwrap();
        assert_eq!(
            unwrap_safe_make_node_script_command("make test", &yarn_repo, &|t| t == "yarn")
                .as_deref(),
            Some("__tf_node_pkg__:yarn:test")
        );
        assert_eq!(
            unwrap_safe_make_node_script_command("make test", &yarn_repo, &|_| false),
            None
        );

        // 1. Primary selection: REQUIRED non-Serial (timeout=180) beats REQUIRED Serial make wrapper (timeout=240),
        //    and inherits max timeout_secs=240.
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let direct_js =
            "node -e \"require('fs').appendFileSync('runs.txt', 'ok\\n'); console.log('direct');\"";
        std::fs::write(
            ws.join("package.json"),
            format!(
                "{{\"name\":\"sel-demo\",\"scripts\":{{\"test\":{}}}}}",
                serde_json::to_string(direct_js).unwrap()
            ),
        )
        .unwrap();
        std::fs::write(ws.join("Makefile"), "test:\n\t@npm test\n").unwrap();

        let redactor = SecretRedactor::empty();

        #[cfg(not(windows))]
        if std::process::Command::new("make")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
        {
            let runs_file = ws.join("runs.txt");
            let mut make_rule = mk_rule(
                "make-wrap-test",
                vec![],
                GuardCwdScope::Workspace,
                "make test",
                GuardEnforcementMode::Required,
            );
            make_rule.timeout_secs = 240;
            let mut direct_rule = mk_rule(
                "npm-direct-test",
                vec![],
                GuardCwdScope::Workspace,
                "npm test",
                GuardEnforcementMode::Required,
            );
            direct_rule.timeout_secs = 180;
            let res = run_governance_guards(GuardExecutionContext {
                policy: &mk_policy(vec![make_rule.clone(), direct_rule.clone()]),
                workspace_dir: &ws,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &["a.js".into()],
                data_changed_files: &[],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            })
            .await;
            assert_eq!(res.len(), 2);
            assert!(
                res[0]
                    .output_tail_redacted
                    .starts_with("[DEDUP_REUSED from=npm-direct-test]\n"),
                "expected non-Serial npm-direct-test as primary, got {:?}",
                res[0].output_tail_redacted
            );
            assert_eq!(res[1].rule_id, "npm-direct-test");
            assert_eq!(res[1].status, GuardRunStatus::Passed);
            assert_eq!(
                std::fs::read_to_string(&runs_file).unwrap().lines().count(),
                1
            );
        }

        // 2. Missing-tool isolation: missing tool on REQUIRED wrapper must NOT contaminate runnable ADVISORY direct rule.
        let mut missing_wrapper = mk_rule(
            "missing-tool-wrapper",
            vec![],
            GuardCwdScope::Workspace,
            "npm test",
            GuardEnforcementMode::Required,
        );
        missing_wrapper.required_tools = vec!["definitely_nonexistent_tool_xyz".into()];
        let adv_direct = mk_rule(
            "adv-npm-direct",
            vec![],
            GuardCwdScope::Workspace,
            "npm run test",
            GuardEnforcementMode::Advisory,
        );
        let iso_res = run_governance_guards(GuardExecutionContext {
            policy: &mk_policy(vec![missing_wrapper, adv_direct]),
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &["a.js".into()],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(iso_res.len(), 2);
        assert_eq!(iso_res[0].rule_id, "missing-tool-wrapper");
        assert_eq!(iso_res[0].status, GuardRunStatus::Error);
        assert_eq!(iso_res[1].rule_id, "adv-npm-direct");
        assert_eq!(iso_res[1].status, GuardRunStatus::Passed);
        assert!(!iso_res[1].output_tail_redacted.contains("[DEDUP_REUSED"));

        // 3. Cross-platform effective_timeout_secs inheritance:
        //    primary (npm test, timeout=1s) merged with follower (npm run test, timeout=4s)
        //    must inherit 4s so a 1.3s command passes instead of timing out at 1s.
        let ws_to = dir.path().join("ws_timeout_inherit");
        std::fs::create_dir_all(&ws_to).unwrap();
        std::fs::write(
            ws_to.join("slow_ok.js"),
            "setTimeout(() => console.log('timeout-inherited-ok'), 1300);\n",
        )
        .unwrap();
        std::fs::write(
            ws_to.join("package.json"),
            r#"{"name":"timeout-inherit-demo","scripts":{"test":"node slow_ok.js"}}"#,
        )
        .unwrap();
        let mut r_short = mk_rule(
            "req-npm-short",
            vec![],
            GuardCwdScope::Workspace,
            "npm test",
            GuardEnforcementMode::Required,
        );
        r_short.timeout_secs = 1;
        let mut r_long = mk_rule(
            "req-npm-long",
            vec![],
            GuardCwdScope::Workspace,
            "npm run test",
            GuardEnforcementMode::Required,
        );
        r_long.timeout_secs = 4;
        let inherit_res = run_governance_guards_inner(
            &GuardExecutionContext {
                policy: &mk_policy(vec![r_short, r_long]),
                workspace_dir: &ws_to,
                data_dir: None,
                process_data_store: None,
                ws_changed_files: &["a.js".into()],
                data_changed_files: &[],
                changed_files_error: None,
                secret_redactor: &redactor,
                filter_rule_ids: None,
                manual_run: false,
                cancel_rx: None,
                host_env: None,
                progress_tx: None,
                repo_pre_heads: None,
            },
            30,
            1,
            false,
            2,
        )
        .await;
        assert_eq!(inherit_res.len(), 2);
        assert_eq!(
            inherit_res[0].status,
            GuardRunStatus::Passed,
            "primary should inherit max timeout_secs=4s: {:?}",
            inherit_res[0].output_tail_redacted
        );
        assert_eq!(inherit_res[1].status, GuardRunStatus::Passed);
        assert!(
            inherit_res[0]
                .output_tail_redacted
                .starts_with("[DEDUP_REUSED from=req-npm-long]\n")
                || inherit_res[1]
                    .output_tail_redacted
                    .starts_with("[DEDUP_REUSED from=req-npm-short]\n")
        );
    }

    #[tokio::test]
    async fn cancel_watch_sender_drop_and_false_resend_do_not_cancel_guards() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let redactor = SecretRedactor::empty();

        // Case 1: resend false + drop sender while guard runs -> must complete Passed.
        let (tx1, rx1) = tokio::sync::watch::channel(false);
        let slow_pass = "node -e \"setTimeout(() => console.log('completed-ok'), 180)\"";
        let policy1 = mk_policy(vec![mk_rule(
            "drop-safe-guard",
            vec![],
            GuardCwdScope::Workspace,
            slow_pass,
            GuardEnforcementMode::Required,
        )]);
        let drop_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            let _ = tx1.send(false);
            tokio::time::sleep(Duration::from_millis(20)).await;
            drop(tx1);
        });
        let res1 = run_governance_guards(GuardExecutionContext {
            policy: &policy1,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &["a.js".into()],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: Some(rx1),
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        drop_task.await.unwrap();
        assert_eq!(res1.len(), 1);
        assert_eq!(
            res1[0].status,
            GuardRunStatus::Passed,
            "sender drop/false resend must not cancel guard: {:?}",
            res1[0].output_tail_redacted
        );

        // Case 2: sending true cancels the running guard cleanly.
        let (tx2, rx2) = tokio::sync::watch::channel(false);
        let very_slow = "node -e \"setTimeout(() => console.log('should-cancel'), 5000)\"";
        let policy2 = mk_policy(vec![mk_rule(
            "cancel-true-guard",
            vec![],
            GuardCwdScope::Workspace,
            very_slow,
            GuardEnforcementMode::Required,
        )]);
        let cancel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            let _ = tx2.send(true);
            tokio::time::sleep(Duration::from_millis(200)).await;
        });
        let res2 = run_governance_guards(GuardExecutionContext {
            policy: &policy2,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &["a.js".into()],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: Some(rx2),
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        cancel_task.abort();
        assert_eq!(res2.len(), 1);
        assert_eq!(res2[0].status, GuardRunStatus::Error);
        assert!(
            res2[0].output_tail_redacted.contains("[CANCELLED]"),
            "expected [CANCELLED] on true signal, got {:?}",
            res2[0].output_tail_redacted
        );
    }

    #[test]
    fn truncate_with_failure_priority_captures_mid_window_dead_zone_and_dedups_tail() {
        let max_bytes = GUARD_OUTPUT_TAIL_MAX_BYTES;
        let overhead = "[failure-highlights]\n".len() + "\n[tail]\n".len();
        let avail = max_bytes - overhead;
        let hl_budget = (avail * 3) / 5;
        let min_tail_budget = avail - hl_budget;

        // Case 1: Dead-zone double failure — early failure fills ~1.7 KiB of highlights, shrinking
        // [tail] so a second failure sitting inside [full_tail_start, actual_tail_start) used to
        // vanish from both [failure-highlights] and [tail].
        let mut log1 = String::from("--- FAIL: TestEarlyBuried (0.01s)\n");
        let target_hl_fill = (hl_budget * 7) / 10;
        let mut i = 0usize;
        while log1.len() < target_hl_fill {
            log1.push_str(&format!(
                "error[E0001]: early buried diagnostic line {i:03} padding-padding-padding\n"
            ));
            i += 1;
        }
        // Pad up to ~7000 bytes total so both failures sit well before min_tail_start.
        let mut j = 0usize;
        let mut tail_pad = String::new();
        while tail_pad.len() < min_tail_budget + 900 {
            tail_pad.push_str(&format!(
                "ok  example.com/pkg/sub{j:03}    0.012s trailing passing package output\n"
            ));
            j += 1;
        }
        let mid_marker = "--- FAIL: TestMidWindowDeadZone (0.02s)\n";
        let mut prefix_pad = String::new();
        let desired_total = max_bytes + min_tail_budget + 200;
        while log1.len() + prefix_pad.len() + mid_marker.len() + tail_pad.len() < desired_total {
            prefix_pad.push_str("ok  example.com/pkg/pre    0.005s filler line\n");
        }
        let combined_len = log1.len() + prefix_pad.len() + mid_marker.len() + tail_pad.len();
        let full_tail_start = combined_len - (max_bytes - "…[truncated]\n".len());
        let approx_actual_tail_start =
            combined_len - (max_bytes - overhead - log1.len() - "…[truncated]\n".len());
        let mid_off = log1.len() + prefix_pad.len();
        assert!(
            mid_off > full_tail_start && mid_off < approx_actual_tail_start,
            "test setup must place mid_marker inside dead zone: mid_off={mid_off}, full_tail_start={full_tail_start}, approx_actual_tail_start={approx_actual_tail_start}"
        );
        log1.push_str(&prefix_pad);
        log1.push_str(mid_marker);
        log1.push_str(&tail_pad);

        let out1 = truncate_str_with_failure_priority(&log1, max_bytes, true);
        assert!(
            out1.len() <= max_bytes,
            "truncated output exceeded cap: {} > {max_bytes}",
            out1.len()
        );
        assert!(
            out1.contains("--- FAIL: TestEarlyBuried (0.01s)"),
            "early failure missing: {out1}"
        );
        assert!(
            out1.contains("--- FAIL: TestMidWindowDeadZone (0.02s)"),
            "mid-window dead-zone failure missing: {out1}"
        );

        // Case 2: Short early failure leaves expanded [tail] covering a second failure line;
        // deduplication must keep the second failure only in [tail], not repeat it in highlights.
        let mut log2 = String::from("--- FAIL: TestEarlyOnly (0.01s)\n");
        let mut k = 0usize;
        while log2.len() < 3500 {
            log2.push_str(&format!(
                "ok  example.com/pkg/early{k:03}    0.008s quiet passing output\n"
            ));
            k += 1;
        }
        let tail_fail = "--- FAIL: TestAlreadyInExpandedTail (0.02s)\n";
        log2.push_str(tail_fail);
        let mut m = 0usize;
        while log2.len() < 3500 + tail_fail.len() + min_tail_budget + 300 {
            log2.push_str(&format!(
                "ok  example.com/pkg/tail{m:03}    0.009s trailing passing output\n"
            ));
            m += 1;
        }
        let out2 = truncate_str_with_failure_priority(&log2, max_bytes, true);
        assert!(out2.len() <= max_bytes);
        let (hl_part, tail_part) = out2
            .split_once("\n[tail]\n")
            .expect("expected split failure-highlights/tail output");
        assert!(
            hl_part.contains("TestEarlyOnly"),
            "highlights missing early failure: {hl_part}"
        );
        assert!(
            !hl_part.contains("TestAlreadyInExpandedTail"),
            "highlights must not duplicate failure already shown in expanded tail: {hl_part}"
        );
        assert!(
            tail_part.contains("TestAlreadyInExpandedTail"),
            "expanded tail missing second failure: {tail_part}"
        );
    }

    #[tokio::test]
    async fn node_readonly_scan_runs_in_parallel_with_node_lane() {
        assert_eq!(
            classify_guard_lane_kind_for_job(
                "fe-csp-inline-scan",
                "node -e \"console.log('csp')\"",
                "node -e \"console.log('csp')\"",
            ),
            GuardLaneKind::NodeReadOnlyScan
        );
        assert_eq!(
            classify_guard_lane_kind_for_job(
                "custom-check",
                "node --check a.js && node --check b.mjs",
                "node --check a.js && node --check b.mjs",
            ),
            GuardLaneKind::NodeReadOnlyScan
        );
        assert_eq!(
            classify_guard_lane_kind_for_job(
                "mixed-node",
                "node --check a.js && node b.mjs",
                "node --check a.js && node b.mjs",
            ),
            GuardLaneKind::Node
        );
        assert_eq!(
            classify_guard_lane_kind_for_job(
                "node-pkg-check",
                "node -e \"console.log('lint')\"",
                "__tf_node_pkg__:npm:lint",
            ),
            GuardLaneKind::Node
        );

        // Verify fe-csp-inline-scan actually runs concurrently with a Node lane rule in the same CWD
        // using a two-way rendezvous barrier so serialized execution deterministically times out.
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let marker_a = ws.join("started_a.flag");
        let marker_b = ws.join("started_b.flag");
        let marker_a_s = marker_a.to_string_lossy().replace('\\', "/");
        let marker_b_s = marker_b.to_string_lossy().replace('\\', "/");
        let cmd_a = format!(
            "node -e \"const fs=require('fs'),buf=new Int32Array(new SharedArrayBuffer(4));fs.writeFileSync('{marker_a_s}','1');const dl=Date.now()+5000;while(!fs.existsSync('{marker_b_s}')&&Date.now()<dl){{Atomics.wait(buf,0,0,20);}}if(!fs.existsSync('{marker_b_s}'))process.exit(1);\""
        );
        let cmd_b = format!(
            "node -e \"const fs=require('fs'),buf=new Int32Array(new SharedArrayBuffer(4));fs.writeFileSync('{marker_b_s}','1');const dl=Date.now()+5000;while(!fs.existsSync('{marker_a_s}')&&Date.now()<dl){{Atomics.wait(buf,0,0,20);}}if(!fs.existsSync('{marker_a_s}'))process.exit(1);\""
        );
        let policy = mk_policy(vec![
            mk_rule(
                "node-pkg-check",
                vec![],
                GuardCwdScope::Workspace,
                &cmd_a,
                GuardEnforcementMode::Required,
            ),
            mk_rule(
                "fe-csp-inline-scan",
                vec![],
                GuardCwdScope::Workspace,
                &cmd_b,
                GuardEnforcementMode::Required,
            ),
        ]);
        let redactor = SecretRedactor::empty();
        let results = run_governance_guards(GuardExecutionContext {
            policy: &policy,
            workspace_dir: &ws,
            data_dir: None,
            process_data_store: None,
            ws_changed_files: &["app.js".into()],
            data_changed_files: &[],
            changed_files_error: None,
            secret_redactor: &redactor,
            filter_rule_ids: None,
            manual_run: false,
            cancel_rx: None,
            host_env: None,
            progress_tx: None,
            repo_pre_heads: None,
        })
        .await;
        assert_eq!(results.len(), 2);
        assert_eq!(
            results[0].status,
            GuardRunStatus::Passed,
            "node-pkg-check failed: {:?}",
            results[0].output_tail_redacted
        );
        assert_eq!(
            results[1].status,
            GuardRunStatus::Passed,
            "fe-csp-inline-scan did not overlap with node lane: {:?}",
            results[1].output_tail_redacted
        );
    }
}
