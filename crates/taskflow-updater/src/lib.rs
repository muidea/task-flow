pub mod cache;
pub mod proxy;
pub mod win_service;

pub use cache::{
    ArtifactCacheKey, ArtifactCacheSnapshot, ArtifactTransferOutcome, SingleflightArtifactCache,
};
pub use proxy::{
    ResolvedOutboundProxy, build_direct_streaming_http_client,
    build_direct_streaming_http_client_with_headers, build_external_http_client,
    build_external_http_client_async, build_streaming_http_client_async, normalize_no_proxy_csv,
    redact_proxy_url, resolve_outbound_proxy, resolve_outbound_proxy_details,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    cmp::Ordering,
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use taskflow_proto::{
    HostingMode, UpdateRole, compare_semver_str, is_newer_semver, normalize_version_str,
};
use tokio::{io::AsyncWriteExt, sync::Notify};

pub fn current_platform() -> String {
    format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH)
}

pub fn detect_hosting_mode(
    cli_override: Option<&str>,
    running_as_win_service: bool,
) -> HostingMode {
    if let Some(raw) = cli_override.map(str::trim).filter(|s| !s.is_empty()) {
        if !raw.eq_ignore_ascii_case("auto") {
            if let Some(mode) = HostingMode::parse(raw) {
                return mode;
            }
        }
    }
    if let Ok(env_val) = std::env::var("TASKFLOW_HOSTING_MODE") {
        let trimmed = env_val.trim();
        if !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("auto") {
            if let Some(mode) = HostingMode::parse(trimmed) {
                return mode;
            }
        }
    }

    #[cfg(windows)]
    if running_as_win_service {
        return HostingMode::WinService;
    }

    #[cfg(not(windows))]
    let _ = running_as_win_service;

    #[cfg(target_os = "linux")]
    if std::env::var_os("INVOCATION_ID").is_some() || std::env::var_os("NOTIFY_SOCKET").is_some() {
        return HostingMode::Systemd;
    }

    HostingMode::Manual
}

#[cfg(test)]
fn parse_semver(raw: &str) -> Option<()> {
    let clean = normalize_version_str(raw);
    let without_build = clean.split('+').next().unwrap_or(clean);
    let (core, _) = without_build.split_once('-').unwrap_or((without_build, ""));
    let mut parts = core.split('.');
    parts.next()?.parse::<u64>().ok()?;
    parts.next()?.parse::<u64>().ok()?;
    parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some(())
}

pub fn compare_semver(a: &str, b: &str) -> Ordering {
    compare_semver_str(a, b)
}

pub fn is_newer_version(current: &str, candidate: &str) -> bool {
    is_newer_semver(current, candidate)
}

pub fn sha256_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex_encode(&hasher.finalize())
}

pub fn sha256_file(path: &Path) -> Result<String, String> {
    use std::io::Read;
    let mut f = std::fs::File::open(path)
        .map_err(|e| format!("failed opening {}: {e}", path.to_string_lossy()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f
            .read(&mut buf)
            .map_err(|e| format!("failed reading {}: {e}", path.to_string_lossy()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex_encode(&hasher.finalize()))
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

pub const MAX_UPDATE_BINARY_BYTES: u64 = 512 * 1024 * 1024;

/// Returns `true` when `raw` (trimmed) is a valid 64-character ASCII hexadecimal SHA-256 digest.
pub fn is_valid_sha256_hex(raw: &str) -> bool {
    let trimmed = raw.trim();
    trimmed.len() == 64 && trimmed.bytes().all(|b| b.is_ascii_hexdigit())
}

#[derive(Debug, Clone)]
pub struct DownloadOptions {
    pub max_attempts: u32,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
    pub allow_resume: bool,
    pub max_total_duration: Duration,
}

impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            base_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(16),
            allow_resume: true,
            max_total_duration: Duration::from_secs(1800),
        }
    }
}

fn sha256_sidecar_path(path: &Path) -> PathBuf {
    let fname = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("artifact");
    path.with_file_name(format!("{fname}.sha256"))
}

fn file_mtime_nanos(path: &Path) -> Option<(u64, u128)> {
    let meta = std::fs::metadata(path).ok()?;
    let len = meta.len();
    let nanos = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    Some((len, nanos))
}

/// Persists a `.sha256` metadata sidecar (`{size}:{mtime_nanos}:{sha256}`) atomically beside a verified file.
pub fn write_sha256_sidecar(path: &Path, size_bytes: u64, sha256: &str) {
    let nanos = file_mtime_nanos(path).map(|(_, n)| n).unwrap_or(0);
    let norm = sha256.trim().to_ascii_lowercase();
    if !is_valid_sha256_hex(&norm) {
        return;
    }
    let content = format!("{size_bytes}:{nanos}:{norm}\n");
    let sidecar = sha256_sidecar_path(path);
    let tmp = sidecar.with_file_name(format!(
        "{}.tmp.{}",
        sidecar
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("artifact.sha256"),
        std::process::id()
    ));
    if std::fs::write(&tmp, content).is_ok() {
        #[cfg(windows)]
        if sidecar.exists() {
            let _ = std::fs::remove_file(&sidecar);
        }
        if std::fs::rename(&tmp, &sidecar).is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
    }
}

/// Checks whether `path` matches `expected_sha256`, trusting a matching `(size, mtime_nanos)`
/// sidecar before falling back to streaming `sha256_file`.
pub fn verify_cached_file_fast(path: &Path, expected_sha256: &str) -> Result<bool, String> {
    if !path.is_file() {
        return Ok(false);
    }
    let expected_norm = expected_sha256.trim().to_ascii_lowercase();
    if !is_valid_sha256_hex(&expected_norm) {
        return Ok(false);
    }
    let sidecar = sha256_sidecar_path(path);
    if let (Some((actual_len, actual_nanos)), Ok(raw)) =
        (file_mtime_nanos(path), std::fs::read_to_string(&sidecar))
    {
        let mut parts = raw.trim().splitn(3, ':');
        if let (Some(sz_s), Some(ns_s), Some(sha_s)) = (parts.next(), parts.next(), parts.next())
            && sz_s.parse::<u64>().ok() == Some(actual_len)
            && ns_s.parse::<u128>().ok() == Some(actual_nanos)
            && actual_nanos > 0
            && sha_s.eq_ignore_ascii_case(&expected_norm)
        {
            return Ok(true);
        }
    }
    let actual_sha = sha256_file(path)?;
    if actual_sha == expected_norm {
        if let Some((len, _)) = file_mtime_nanos(path) {
            write_sha256_sidecar(path, len, &expected_norm);
        }
        Ok(true)
    } else {
        let _ = std::fs::remove_file(&sidecar);
        Ok(false)
    }
}

fn staged_binary_suffix() -> &'static str {
    if cfg!(windows) {
        ".exe.staged"
    } else {
        ".staged"
    }
}

pub fn staged_binary_path(
    state_dir: &Path,
    role_prefix: &str,
    target_version: &str,
) -> Result<PathBuf, String> {
    let prefix = role_prefix.trim();
    if prefix.is_empty()
        || !prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(format!("invalid staged role prefix: {role_prefix}"));
    }
    let clean = normalize_version_str(target_version);
    if clean.is_empty()
        || clean.len() > 64
        || clean == "."
        || clean == ".."
        || clean.contains("..")
        || !clean
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-'))
    {
        return Err(format!("invalid target_version segment: {target_version}"));
    }
    let staged_name = format!("{prefix}-{clean}{}", staged_binary_suffix());
    Ok(state_dir.join("staging").join(staged_name))
}

/// Reads a `.sha256` sidecar matching `path`'s current `(size, mtime_nanos)` without re-hashing.
pub fn parse_sha256_sidecar_fast(path: &Path) -> Option<(u64, String)> {
    if !path.is_file() {
        return None;
    }
    let (actual_len, actual_nanos) = file_mtime_nanos(path)?;
    if actual_nanos == 0 {
        return None;
    }
    let raw = std::fs::read_to_string(sha256_sidecar_path(path)).ok()?;
    let mut parts = raw.trim().splitn(3, ':');
    let (sz_s, ns_s, sha_s) = (parts.next()?, parts.next()?, parts.next()?);
    if sz_s.parse::<u64>().ok() != Some(actual_len)
        || ns_s.parse::<u128>().ok() != Some(actual_nanos)
        || !is_valid_sha256_hex(sha_s)
    {
        return None;
    }
    Some((actual_len, sha_s.trim().to_ascii_lowercase()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedBinaryInfo {
    pub version: String,
    pub sha256: String,
    pub size_bytes: u64,
    pub path: PathBuf,
}

pub fn scan_verified_staged_binaries(state_dir: &Path, role_prefix: &str) -> Vec<StagedBinaryInfo> {
    let staging_dir = state_dir.join("staging");
    let Ok(entries) = std::fs::read_dir(&staging_dir) else {
        return Vec::new();
    };
    let head = format!("{}-", role_prefix.trim());
    let suffix = staged_binary_suffix();
    let mut found = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.contains(".part.") || name.ends_with(".sha256") || name.contains(".tmp.") {
            continue;
        }
        let Some(rest) = name.strip_prefix(&head) else {
            continue;
        };
        let Some(ver) = rest.strip_suffix(suffix) else {
            continue;
        };
        if ver.is_empty() {
            continue;
        }
        let path = entry.path();
        if let Some((size_bytes, sha256)) = parse_sha256_sidecar_fast(&path) {
            found.push(StagedBinaryInfo {
                version: normalize_version_str(ver).to_string(),
                sha256,
                size_bytes,
                path,
            });
        }
    }
    found.sort_by(|a, b| compare_semver(&b.version, &a.version));
    found.truncate(8);
    found
}

pub fn verify_staged_binary_for_version(
    state_dir: &Path,
    role_prefix: &str,
    target_version: &str,
    expected_sha256: &str,
) -> Result<Option<(PathBuf, u64)>, String> {
    let path = staged_binary_path(state_dir, role_prefix, target_version)?;
    if !verify_cached_file_fast(&path, expected_sha256)? {
        return Ok(None);
    }
    let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
    Ok(Some((path, size)))
}

pub fn prune_obsolete_staged_binaries(state_dir: &Path, role_prefix: &str, running_version: &str) {
    let staging_dir = state_dir.join("staging");
    let Ok(entries) = std::fs::read_dir(&staging_dir) else {
        return;
    };
    let head = format!("{}-", role_prefix.trim());
    let suffix = staged_binary_suffix();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".sha256") || name.contains(".tmp.") {
            continue;
        }
        let Some(rest) = name.strip_prefix(&head) else {
            continue;
        };
        let Some(ver) = rest.strip_suffix(suffix) else {
            continue;
        };
        if ver.is_empty() {
            continue;
        }
        if compare_semver(ver, running_version) != Ordering::Greater {
            let path = entry.path();
            let _ = std::fs::remove_file(&path);
            let _ = std::fs::remove_file(sha256_sidecar_path(&path));
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn predownload_and_stage_binary<F>(
    client: &reqwest::Client,
    url: &str,
    state_dir: &Path,
    role_prefix: &str,
    target_version: &str,
    expected_sha256: &str,
    expected_size: Option<u64>,
    opts: DownloadOptions,
    mut on_progress: F,
) -> Result<(PathBuf, u64, bool), String>
where
    F: FnMut(u64, u64) + Send,
{
    let staged_path = staged_binary_path(state_dir, role_prefix, target_version)?;
    let expected_norm = expected_sha256.trim().to_ascii_lowercase();
    if !is_valid_sha256_hex(&expected_norm) {
        return Err(format!("invalid expected sha256 checksum for {url}"));
    }
    let exp_sz_opt = expected_size.filter(|&s| s > 0);
    if staged_path.is_file() {
        let chk_path = staged_path.clone();
        let chk_sha = expected_norm.clone();
        let existing_ok = tokio::task::spawn_blocking(move || {
            if let Some(exp_sz) = exp_sz_opt
                && std::fs::metadata(&chk_path).map(|m| m.len()).unwrap_or(0) != exp_sz
            {
                return Ok::<Option<u64>, String>(None);
            }
            if verify_cached_file_fast(&chk_path, &chk_sha)? {
                let len = std::fs::metadata(&chk_path).map(|m| m.len()).unwrap_or(0);
                Ok(Some(len))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(|e| format!("verify staged binary task failed: {e}"))??;
        if let Some(size) = existing_ok {
            on_progress(size, size);
            return Ok((staged_path, size, true));
        }
    }

    let size = download_and_verify_with_progress(
        client,
        url,
        &staged_path,
        &expected_norm,
        expected_size,
        opts,
        on_progress,
    )
    .await?;

    let staged_clone = staged_path.clone();
    let filter = format!("{}-", role_prefix.trim());
    let _ = tokio::task::spawn_blocking(move || {
        if let Some(parent) = staged_clone.parent() {
            prune_old_entries_keep_latest_protected(
                parent,
                2,
                Some(&filter),
                &[staged_clone.as_path()],
            );
        }
    })
    .await;
    Ok((staged_path, size, false))
}

/// Best-effort cleanup pruning old backups, staged binaries, or versioned cache subdirectories
/// while never deleting any path listed in `protected`.
pub fn prune_old_entries_keep_latest_protected(
    dir: &Path,
    keep: usize,
    prefix_filter: Option<&str>,
    protected: &[&Path],
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let protected_set: HashSet<PathBuf> = protected
        .iter()
        .flat_map(|p| {
            let raw = p.to_path_buf();
            match std::fs::canonicalize(p) {
                Ok(c) if c != raw => vec![raw, c],
                _ => vec![raw],
            }
        })
        .collect();
    let now = SystemTime::now();
    let mut candidates: Vec<(SystemTime, String, bool, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy().into_owned();
        if name_str.contains(".part.") && !name_str.ends_with(".sha256") {
            if let Ok(meta) = entry.metadata()
                && let Ok(modified) = meta.modified()
                && now
                    .duration_since(modified)
                    .is_ok_and(|age| age > Duration::from_secs(3600))
            {
                let _ = std::fs::remove_file(&path);
            }
            continue;
        }
        if name_str.ends_with(".sha256") || name_str.contains(".sha256.tmp.") {
            continue;
        }
        if let Some(prefix) = prefix_filter
            && !name_str.starts_with(prefix)
        {
            continue;
        }
        let canon = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
        if protected_set.contains(&path) || protected_set.contains(&canon) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let modified = if meta.is_dir() {
            std::fs::metadata(path.join(".last_used"))
                .and_then(|m| m.modified())
                .ok()
                .or_else(|| meta.modified().ok())
                .unwrap_or(UNIX_EPOCH)
        } else {
            meta.modified().unwrap_or(UNIX_EPOCH)
        };
        candidates.push((modified, name_str, meta.is_dir(), path));
    }
    candidates.sort_by_key(|a| std::cmp::Reverse((a.0, a.1.clone())));
    for (_, _, is_dir, path) in candidates.into_iter().skip(keep) {
        if is_dir {
            let _ = std::fs::remove_dir_all(&path);
        } else {
            let _ = std::fs::remove_file(&path);
            let _ = std::fs::remove_file(sha256_sidecar_path(&path));
        }
    }
}

/// Best-effort cleanup pruning old backups, staged binaries, or versioned cache subdirectories.
pub fn prune_old_entries_keep_latest(dir: &Path, keep: usize, prefix_filter: Option<&str>) {
    prune_old_entries_keep_latest_protected(dir, keep, prefix_filter, &[]);
}

fn parse_retry_after(resp: &reqwest::Response) -> Option<Duration> {
    resp.headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(|s| Duration::from_secs(s.min(15)))
}

fn parse_strict_ascii_u64(raw: &str) -> Option<u64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u64>().ok()
}

fn parse_content_range_header(val: &str) -> Option<(u64, u64, Option<u64>)> {
    let trimmed = val.trim();
    if trimmed.len() < 6 || !trimmed[..6].eq_ignore_ascii_case("bytes ") {
        return None;
    }
    let rest = trimmed[6..].trim();
    let (range_part, total_part) = rest.split_once('/')?;
    let (start_s, end_s) = range_part.split_once('-')?;
    let start = parse_strict_ascii_u64(start_s.trim())?;
    let end = parse_strict_ascii_u64(end_s.trim())?;
    if end < start {
        return None;
    }
    let total_t = total_part.trim();
    let total = if total_t == "*" {
        None
    } else {
        let t = parse_strict_ascii_u64(total_t)?;
        if end >= t {
            return None;
        }
        Some(t)
    };
    Some((start, end, total))
}

fn is_retryable_status(status: reqwest::StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504)
}

fn compute_retry_delay(
    opts: &DownloadOptions,
    attempt: u32,
    retry_after: Option<Duration>,
) -> Duration {
    if let Some(ra) = retry_after {
        return ra;
    }
    let exp = attempt.saturating_sub(1).min(6);
    let factor = 1u32 << exp;
    opts.base_backoff
        .saturating_mul(factor)
        .min(opts.max_backoff)
}

/// Downloads `url` into `dest` with per-SHA temporary isolation (`<name>.part.<sha12>`), HTTP
/// `Range` (`206`) + `If-Range` resume, exponential backoff retries, full SHA-256 verification on a
/// blocking pool thread, and throttled byte progress callbacks.
pub async fn download_and_verify_with_progress<F>(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    expected_sha256: &str,
    expected_size: Option<u64>,
    opts: DownloadOptions,
    mut on_progress: F,
) -> Result<u64, String>
where
    F: FnMut(u64, u64) + Send,
{
    let expected_norm = expected_sha256.trim().to_ascii_lowercase();
    if expected_norm.is_empty() {
        return Err(format!("missing expected sha256 checksum for {url}"));
    }
    if !is_valid_sha256_hex(&expected_norm) {
        return Err(format!("invalid expected sha256 checksum for {url}"));
    }
    let exp_sz_opt = expected_size.filter(|&s| s > 0);
    let max_allowed = exp_sz_opt.unwrap_or(MAX_UPDATE_BINARY_BYTES);
    let overall_deadline = Instant::now() + opts.max_total_duration;

    if let Some(parent) = dest.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| format!("create dir failed: {e}"))?;
    }

    if dest.is_file() {
        let dest_clone = dest.to_path_buf();
        let expected_clone = expected_norm.clone();
        let reuse_ok = tokio::task::spawn_blocking(move || {
            if let Some(exp_sz) = exp_sz_opt
                && std::fs::metadata(&dest_clone).map(|m| m.len()).unwrap_or(0) != exp_sz
            {
                return Ok::<Option<u64>, String>(None);
            }
            if verify_cached_file_fast(&dest_clone, &expected_clone)? {
                let len = std::fs::metadata(&dest_clone).map(|m| m.len()).unwrap_or(0);
                Ok(Some(len))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(|e| format!("verify cached artifact task failed: {e}"))??;

        if let Some(len) = reuse_ok {
            on_progress(len, len);
            return Ok(len);
        }
    }

    let file_name = dest
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("artifact");
    let sha_tag = &expected_norm[..12];
    let tmp_path = dest.with_file_name(format!("{file_name}.part.{sha_tag}"));
    if !opts.allow_resume && tmp_path.exists() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    }

    let max_attempts = opts.max_attempts.max(1);
    let mut attempt: u32 = 0;
    let mut slice_hops: u32 = 0;
    let mut force_fresh_next = !opts.allow_resume;
    let mut last_etag: Option<String> = None;

    loop {
        if Instant::now() >= overall_deadline {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(format!("download {url} exceeded overall transfer deadline"));
        }
        attempt += 1;
        let mut existing_len = if force_fresh_next {
            if tmp_path.exists() {
                let _ = tokio::fs::remove_file(&tmp_path).await;
            }
            0
        } else {
            tokio::fs::metadata(&tmp_path)
                .await
                .map(|m| m.len())
                .unwrap_or(0)
        };
        force_fresh_next = false;

        if let Some(exp_sz) = exp_sz_opt {
            if existing_len > exp_sz {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                existing_len = 0;
                last_etag = None;
            } else if existing_len == exp_sz && exp_sz > 0 {
                let tmp_for_hash = tmp_path.clone();
                let actual_sha = tokio::task::spawn_blocking(move || sha256_file(&tmp_for_hash))
                    .await
                    .map_err(|e| format!("sha256 task failed: {e}"))??;
                if actual_sha == expected_norm {
                    #[cfg(windows)]
                    if dest.exists() {
                        let _ = tokio::fs::remove_file(dest).await;
                    }
                    tokio::fs::rename(&tmp_path, dest)
                        .await
                        .map_err(|e| format!("rename staged binary failed: {e}"))?;
                    let dest_sc = dest.to_path_buf();
                    let sha_sc = expected_norm.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        write_sha256_sidecar(&dest_sc, exp_sz, &sha_sc);
                    })
                    .await;
                    on_progress(exp_sz, exp_sz);
                    return Ok(exp_sz);
                }
                let _ = tokio::fs::remove_file(&tmp_path).await;
                existing_len = 0;
                last_etag = None;
            }
        }

        let mut req = client.get(url);
        let sending_range = opts.allow_resume && existing_len > 0;
        if sending_range {
            req = req.header(reqwest::header::RANGE, format!("bytes={existing_len}-"));
            if let Some(ref etag) = last_etag {
                req = req.header(reqwest::header::IF_RANGE, etag.as_str());
            }
        }

        let resp = match req.send().await {
            Ok(r) => r,
            Err(err) => {
                if attempt < max_attempts && !err.is_builder() {
                    let delay = compute_retry_delay(&opts, attempt, None);
                    tracing::warn!(
                        url = %url,
                        attempt,
                        max_attempts,
                        delay_ms = delay.as_millis() as u64,
                        error = %err,
                        "download request error; retrying"
                    );
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(format!("download {url} failed: {err}"));
            }
        };

        let status = resp.status();
        if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            last_etag = None;
            force_fresh_next = true;
            if attempt < max_attempts {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            return Err(format!("download {url} returned HTTP {status}"));
        }

        if is_retryable_status(status) {
            if attempt < max_attempts {
                let ra = parse_retry_after(&resp);
                let delay = compute_retry_delay(&opts, attempt, ra);
                tracing::warn!(
                    url = %url,
                    status = %status,
                    attempt,
                    max_attempts,
                    delay_ms = delay.as_millis() as u64,
                    "retryable HTTP status during download; backing off"
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            return Err(format!("download {url} returned HTTP {status}"));
        }

        if !status.is_success() {
            return Err(format!("download {url} returned HTTP {status}"));
        }
        let is_expected_status = (sending_range && status == reqwest::StatusCode::PARTIAL_CONTENT)
            || status == reqwest::StatusCode::OK;
        if !is_expected_status {
            if attempt < max_attempts {
                let delay = compute_retry_delay(&opts, attempt, None);
                tokio::time::sleep(delay).await;
                continue;
            }
            return Err(format!(
                "download {url} returned unexpected HTTP status {status}"
            ));
        }

        if let Some(etag) = resp
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            last_etag = Some(etag.to_string());
        }

        let (mut file, mut written, total_hint, did_resume, expected_slice_end, known_total) =
            if status == reqwest::StatusCode::PARTIAL_CONTENT && sending_range {
                let cr = resp
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_content_range_header);
                match cr {
                    Some((start, end, total_from_hdr))
                        if start == existing_len
                            && total_from_hdr
                                .is_none_or(|t| exp_sz_opt.is_none_or(|exp| exp == t)) =>
                    {
                        let f = tokio::fs::OpenOptions::new()
                            .write(true)
                            .append(true)
                            .open(&tmp_path)
                            .await
                            .map_err(|e| format!("open resume temp file failed: {e}"))?;
                        let hint = exp_sz_opt.or(total_from_hdr).unwrap_or(0);
                        (
                            f,
                            existing_len,
                            hint,
                            true,
                            Some(end),
                            exp_sz_opt.or(total_from_hdr),
                        )
                    }
                    _ => {
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        last_etag = None;
                        force_fresh_next = true;
                        if attempt < max_attempts {
                            continue;
                        }
                        return Err(format!(
                            "download {url} returned invalid 206 Content-Range for offset {existing_len}"
                        ));
                    }
                }
            } else {
                let f = tokio::fs::File::create(&tmp_path)
                    .await
                    .map_err(|e| format!("create temp file failed: {e}"))?;
                let hint = exp_sz_opt.or_else(|| resp.content_length()).unwrap_or(0);
                (f, 0u64, hint, false, None, exp_sz_opt)
            };

        on_progress(written, total_hint);
        let mut last_reported_bytes = written;
        let mut last_reported_at = Instant::now();
        let mut resp = resp;
        let mut stream_err: Option<String> = None;

        loop {
            if Instant::now() >= overall_deadline {
                drop(file);
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(format!("download {url} exceeded overall transfer deadline"));
            }
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    let next_written = written.saturating_add(chunk.len() as u64);
                    if next_written > max_allowed {
                        drop(file);
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        return Err(format!(
                            "download {url} exceeded maximum allowed size ({max_allowed} bytes)"
                        ));
                    }
                    if let Err(e) = file.write_all(&chunk).await {
                        drop(file);
                        let _ = tokio::fs::remove_file(&tmp_path).await;
                        return Err(format!("write temp file failed: {e}"));
                    }
                    written = next_written;
                    if written.saturating_sub(last_reported_bytes) >= 256 * 1024
                        || last_reported_at.elapsed() >= Duration::from_millis(500)
                    {
                        last_reported_bytes = written;
                        last_reported_at = Instant::now();
                        on_progress(written, total_hint.max(written));
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    stream_err = Some(format!("stream chunk failed: {e}"));
                    break;
                }
            }
        }

        if let Err(e) = file.flush().await {
            drop(file);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(format!("flush temp file failed: {e}"));
        }
        if let Err(e) = file.sync_all().await {
            drop(file);
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(format!("sync temp file failed: {e}"));
        }
        drop(file);

        if let Some(err_msg) = stream_err {
            if attempt < max_attempts {
                let delay = compute_retry_delay(&opts, attempt, None);
                tracing::warn!(
                    url = %url,
                    attempt,
                    max_attempts,
                    written,
                    delay_ms = delay.as_millis() as u64,
                    error = %err_msg,
                    "download stream interrupted; resuming via Range"
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            return Err(err_msg);
        }

        if did_resume
            && let (Some(slice_end), Some(target_total)) = (expected_slice_end, known_total)
            && written == slice_end.saturating_add(1)
            && written < target_total
            && slice_hops < 64
        {
            slice_hops += 1;
            attempt = attempt.saturating_sub(1);
            continue;
        }

        if let Some(exp_sz) = exp_sz_opt
            && written != exp_sz
        {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            if did_resume && attempt < max_attempts {
                force_fresh_next = true;
                last_etag = None;
                continue;
            }
            return Err(format!(
                "size mismatch for {url}: expected {exp_sz} bytes, got {written}"
            ));
        }

        let tmp_for_hash = tmp_path.clone();
        let actual_sha = tokio::task::spawn_blocking(move || sha256_file(&tmp_for_hash))
            .await
            .map_err(|e| format!("sha256 verify task failed: {e}"))??;
        if actual_sha != expected_norm {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            if did_resume && attempt < max_attempts {
                force_fresh_next = true;
                last_etag = None;
                tracing::warn!(
                    url = %url,
                    attempt,
                    "resumed download sha256 mismatch; retrying cleanly from byte 0"
                );
                continue;
            }
            return Err(format!(
                "sha256 mismatch for {url}: expected {expected_norm}, got {actual_sha}"
            ));
        }

        #[cfg(windows)]
        if dest.exists() {
            let _ = tokio::fs::remove_file(dest).await;
        }
        tokio::fs::rename(&tmp_path, dest)
            .await
            .map_err(|e| format!("rename staged binary failed: {e}"))?;
        let dest_sc = dest.to_path_buf();
        let sha_sc = expected_norm.clone();
        let _ = tokio::task::spawn_blocking(move || {
            write_sha256_sidecar(&dest_sc, written, &sha_sc);
        })
        .await;
        on_progress(written, total_hint.max(written));
        return Ok(written);
    }
}

pub async fn download_and_verify(
    client: &reqwest::Client,
    url: &str,
    dest: &Path,
    expected_sha256: &str,
    expected_size: Option<u64>,
) -> Result<u64, String> {
    download_and_verify_with_progress(
        client,
        url,
        dest,
        expected_sha256,
        expected_size,
        DownloadOptions::default(),
        |_, _| {},
    )
    .await
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingVerifyState {
    pub job_id: String,
    pub role: UpdateRole,
    pub from_version: String,
    pub to_version: String,
    pub exe_path: String,
    pub backup_path: String,
    pub hosting_mode: HostingMode,
    pub attempts: u32,
}

fn pending_verify_file(state_dir: &Path) -> PathBuf {
    state_dir.join("pending-verify.json")
}

pub fn write_pending_verify(state_dir: &Path, state: &PendingVerifyState) -> Result<(), String> {
    std::fs::create_dir_all(state_dir)
        .map_err(|e| format!("create update state dir failed: {e}"))?;
    let json = serde_json::to_string_pretty(state)
        .map_err(|e| format!("serialize pending-verify failed: {e}"))?;
    std::fs::write(pending_verify_file(state_dir), json)
        .map_err(|e| format!("write pending-verify failed: {e}"))
}

pub fn read_pending_verify(state_dir: &Path) -> Option<PendingVerifyState> {
    let text = std::fs::read_to_string(pending_verify_file(state_dir)).ok()?;
    serde_json::from_str(&text).ok()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartupVerifyOutcome {
    None,
    Verified(PendingVerifyState),
    RolledBack(PendingVerifyState),
}

/// Reconciles `pending-verify.json` on startup after initialization succeeds.
/// Recognizes both forward upgrade verification (`running_version == to_version`)
/// and watchdog/external rollback recovery (`running_version == from_version`).
pub fn reconcile_startup_verify(
    state_dir: &Path,
    running_version: &str,
) -> Result<StartupVerifyOutcome, String> {
    let Some(state) = read_pending_verify(state_dir) else {
        cleanup_old_exe_beside_current();
        return Ok(StartupVerifyOutcome::None);
    };

    if normalize_version_str(&state.to_version) == normalize_version_str(running_version) {
        let _ = std::fs::remove_file(pending_verify_file(state_dir));
        cleanup_old_exe_beside_current();
        Ok(StartupVerifyOutcome::Verified(state))
    } else if normalize_version_str(&state.from_version) == normalize_version_str(running_version) {
        let _ = std::fs::remove_file(pending_verify_file(state_dir));
        cleanup_old_exe_beside_current();
        Ok(StartupVerifyOutcome::RolledBack(state))
    } else {
        Ok(StartupVerifyOutcome::None)
    }
}

/// Called after the newly started process completes startup initialization cleanly.
/// Returns `Some(PendingVerifyState)` if this startup closed a pending upgrade verification.
pub fn mark_startup_verified(
    state_dir: &Path,
    running_version: &str,
) -> Result<Option<PendingVerifyState>, String> {
    match reconcile_startup_verify(state_dir, running_version)? {
        StartupVerifyOutcome::Verified(state) => Ok(Some(state)),
        StartupVerifyOutcome::RolledBack(_) | StartupVerifyOutcome::None => Ok(None),
    }
}

/// Called if startup fails while a `pending-verify.json` file matches `running_version`.
/// Restores the backed-up binary so the supervisor or user can cleanly boot the previous version.
pub fn rollback_on_startup_failure(
    state_dir: &Path,
    running_version: &str,
) -> Result<Option<PendingVerifyState>, String> {
    let Some(state) = read_pending_verify(state_dir) else {
        return Ok(None);
    };
    if normalize_version_str(&state.to_version) != normalize_version_str(running_version) {
        return Ok(None);
    }

    let backup = PathBuf::from(&state.backup_path);
    let exe = PathBuf::from(&state.exe_path);
    if !backup.is_file() {
        return Err(format!(
            "cannot rollback {}: backup file {} missing",
            running_version, state.backup_path
        ));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let swap_tmp = exe.with_extension("rollback_swap");
        if swap_tmp.exists() {
            let _ = std::fs::remove_file(&swap_tmp);
        }
        std::fs::copy(&backup, &swap_tmp).map_err(|e| format!("rollback copy failed: {e}"))?;
        let mut perms = std::fs::metadata(&swap_tmp)
            .map_err(|e| e.to_string())?
            .permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&swap_tmp, perms)
            .map_err(|e| format!("rollback chmod 755 failed: {e}"))?;
        std::fs::rename(&swap_tmp, &exe).map_err(|e| format!("rollback rename failed: {e}"))?;
    }

    #[cfg(windows)]
    {
        let failed_path = exe.with_extension("failed");
        if failed_path.exists() {
            let _ = std::fs::remove_file(&failed_path);
        }
        let _ = std::fs::rename(&exe, &failed_path);
        std::fs::copy(&backup, &exe).map_err(|e| format!("rollback copy failed: {e}"))?;
    }

    let _ = std::fs::remove_file(pending_verify_file(state_dir));
    Ok(Some(state))
}

fn cleanup_old_exe_beside_current() {
    if let Ok(exe) = std::env::current_exe() {
        let old = exe.with_extension("old");
        if old.is_file() {
            let _ = std::fs::remove_file(&old);
        }
    }
    #[cfg(windows)]
    {
        let tmp = std::env::temp_dir();
        if let Ok(entries) = std::fs::read_dir(&tmp) {
            let now = SystemTime::now();
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name_str = name.to_string_lossy();
                if !name_str.starts_with("taskflow-updater-") || !name_str.ends_with(".exe") {
                    continue;
                }
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                let Ok(modified) = meta.modified() else {
                    continue;
                };
                if now
                    .duration_since(modified)
                    .is_ok_and(|age| age > Duration::from_secs(60))
                {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum PendingRestartPlan {
    SystemdExit,
    LinuxManualExec {
        exe: PathBuf,
        args: Vec<std::ffi::OsString>,
    },
    WindowsWatchdogSpawned,
}

#[derive(Default)]
pub struct RestartTrigger {
    notify: Notify,
    plan: Mutex<Option<PendingRestartPlan>>,
}

impl RestartTrigger {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn trigger(&self, plan: PendingRestartPlan) {
        *self.plan.lock().unwrap() = Some(plan);
        self.notify.notify_waiters();
    }

    pub async fn notified(&self) {
        self.notify.notified().await;
    }

    pub fn take_plan(&self) -> Option<PendingRestartPlan> {
        self.plan.lock().unwrap().take()
    }
}

pub fn execute_post_shutdown_restart(plan: PendingRestartPlan) -> Result<(), String> {
    match plan {
        PendingRestartPlan::SystemdExit => {
            tracing::info!("systemd hosting mode: exiting with code 0 for supervisor restart");
            Ok(())
        }
        PendingRestartPlan::WindowsWatchdogSpawned => {
            tracing::info!("windows watchdog spawned: exiting old process so updater can complete");
            Ok(())
        }
        PendingRestartPlan::LinuxManualExec { exe, args } => {
            #[cfg(unix)]
            {
                use std::os::unix::process::CommandExt;
                tracing::info!(exe = %exe.display(), "executing updated binary in-place via exec");
                let mut cmd = std::process::Command::new(&exe);
                if args.len() > 1 {
                    cmd.args(&args[1..]);
                }
                let err = cmd.exec();
                Err(format!("exec {} failed: {err}", exe.display()))
            }
            #[cfg(not(unix))]
            {
                let _ = (exe, args);
                Ok(())
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn stage_and_swap_binary(
    staged_path: &Path,
    backup_dir: &Path,
    state_dir: &Path,
    job_id: &str,
    role: UpdateRole,
    from_version: &str,
    to_version: &str,
    hosting_mode: HostingMode,
    health_url: &str,
    service_name: Option<&str>,
) -> Result<(PathBuf, PendingRestartPlan), String> {
    if !staged_path.is_file() {
        return Err(format!(
            "staged binary {} does not exist",
            staged_path.to_string_lossy()
        ));
    }
    let current_exe =
        std::env::current_exe().map_err(|e| format!("failed resolving current_exe: {e}"))?;

    std::fs::create_dir_all(backup_dir).map_err(|e| format!("failed creating backup dir: {e}"))?;
    std::fs::create_dir_all(state_dir).map_err(|e| format!("failed creating state dir: {e}"))?;

    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let bin_name = current_exe
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("taskflow");
    let backup_path = backup_dir.join(format!("{bin_name}.v{from_version}.{stamp}.bak"));
    std::fs::copy(&current_exe, &backup_path)
        .map_err(|e| format!("failed backing up current binary: {e}"))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = (health_url, service_name);
        let mut perms = std::fs::metadata(staged_path)
            .map_err(|e| e.to_string())?
            .permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(staged_path, perms)
            .map_err(|e| format!("chmod 755 failed: {e}"))?;

        let swap_tmp = current_exe.with_extension("staging_swap");
        if swap_tmp.exists() {
            let _ = std::fs::remove_file(&swap_tmp);
        }
        std::fs::copy(staged_path, &swap_tmp)
            .map_err(|e| format!("copy staged to exe dir failed: {e}"))?;
        let mut swap_perms = std::fs::metadata(&swap_tmp)
            .map_err(|e| e.to_string())?
            .permissions();
        swap_perms.set_mode(0o755);
        std::fs::set_permissions(&swap_tmp, swap_perms)
            .map_err(|e| format!("chmod swap_tmp failed: {e}"))?;
        if let Ok(f) = std::fs::File::open(&swap_tmp) {
            let _ = f.sync_all();
        }
        write_pending_verify(
            state_dir,
            &PendingVerifyState {
                job_id: job_id.to_string(),
                role,
                from_version: from_version.to_string(),
                to_version: to_version.to_string(),
                exe_path: current_exe.to_string_lossy().to_string(),
                backup_path: backup_path.to_string_lossy().to_string(),
                hosting_mode,
                attempts: 0,
            },
        )?;
        if let Err(err) = std::fs::rename(&swap_tmp, &current_exe) {
            let _ = std::fs::remove_file(pending_verify_file(state_dir));
            let _ = std::fs::remove_file(&swap_tmp);
            return Err(format!("atomic rename swap failed: {err}"));
        }

        let plan = match hosting_mode {
            HostingMode::Systemd => PendingRestartPlan::SystemdExit,
            HostingMode::Manual | HostingMode::WinService => PendingRestartPlan::LinuxManualExec {
                exe: current_exe,
                args: std::env::args_os().collect(),
            },
        };
        Ok((backup_path, plan))
    }

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;

        // Basic PE header verification ("MZ") without loading the entire binary into RAM.
        let mut mz = [0u8; 2];
        let head = std::fs::File::open(staged_path)
            .and_then(|mut f| {
                use std::io::Read;
                f.read_exact(&mut mz)
            })
            .is_ok_and(|_| &mz == b"MZ");
        if !head {
            return Err("staged Windows executable missing PE MZ header".to_string());
        }

        let old_exe = current_exe.with_extension("old");
        if old_exe.exists() {
            let _ = std::fs::remove_file(&old_exe);
        }
        std::fs::rename(&current_exe, &old_exe)
            .map_err(|e| format!("rename running exe to .old failed: {e}"))?;

        if let Err(err) = std::fs::copy(staged_path, &current_exe) {
            let _ = std::fs::rename(&old_exe, &current_exe);
            return Err(format!("copy staged binary to target exe failed: {err}"));
        }

        let pid = std::process::id();
        let helper_exe = std::env::temp_dir().join(format!("taskflow-updater-{pid}.exe"));
        if let Err(err) = std::fs::copy(&old_exe, &helper_exe) {
            let _ = std::fs::remove_file(&helper_exe);
            let _ = std::fs::remove_file(&current_exe);
            let _ = std::fs::rename(&old_exe, &current_exe);
            return Err(format!("copy helper watchdog exe failed: {err}"));
        }

        let raw_args: Vec<String> = std::env::args()
            .skip(1)
            .filter(|a| a != "--complete-update")
            .collect();
        let args_json = serde_json::to_string(&raw_args).unwrap_or_else(|_| "[]".into());
        let cwd = std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .to_string_lossy()
            .to_string();

        if let Err(err) = write_pending_verify(
            state_dir,
            &PendingVerifyState {
                job_id: job_id.to_string(),
                role,
                from_version: from_version.to_string(),
                to_version: to_version.to_string(),
                exe_path: current_exe.to_string_lossy().to_string(),
                backup_path: backup_path.to_string_lossy().to_string(),
                hosting_mode,
                attempts: 0,
            },
        ) {
            let _ = std::fs::remove_file(&helper_exe);
            let _ = std::fs::remove_file(&current_exe);
            let _ = std::fs::rename(&old_exe, &current_exe);
            return Err(err);
        }

        let mut cmd = std::process::Command::new(&helper_exe);
        cmd.arg("--complete-update")
            .arg("--old-pid")
            .arg(pid.to_string())
            .arg("--mode")
            .arg(hosting_mode.as_str())
            .arg("--exe-path")
            .arg(&current_exe)
            .arg("--old-path")
            .arg(&old_exe)
            .arg("--work-dir")
            .arg(&cwd)
            .arg("--args-json")
            .arg(&args_json)
            .creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);

        cmd.arg("--target-version").arg(to_version);
        if !health_url.trim().is_empty() {
            cmd.arg("--health-url").arg(health_url);
        } else {
            let raw_health_file = state_dir.join("active-health-url.txt");
            let abs_health_file = if raw_health_file.is_relative() {
                std::env::current_dir()
                    .map(|d| d.join(&raw_health_file))
                    .unwrap_or(raw_health_file)
            } else {
                raw_health_file
            };
            cmd.arg("--health-url-file").arg(abs_health_file);
        }

        if let Some(svc) = service_name {
            cmd.arg("--service-name").arg(svc);
        }

        if let Err(err) = cmd.spawn() {
            let _ = std::fs::remove_file(pending_verify_file(state_dir));
            let _ = std::fs::remove_file(&helper_exe);
            let _ = std::fs::remove_file(&current_exe);
            let _ = std::fs::rename(&old_exe, &current_exe);
            return Err(format!("failed spawning update watchdog: {err}"));
        }

        Ok((backup_path, PendingRestartPlan::WindowsWatchdogSpawned))
    }
}

pub fn is_valid_loopback_health_url(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '@' | '?' | '#' | '\\'))
    {
        return false;
    }
    if trimmed.len() <= "http://".len() || !trimmed[..7].eq_ignore_ascii_case("http://") {
        return false;
    }
    let rest = &trimmed[7..];
    let Some(host_port) = rest.strip_suffix("/healthz") else {
        return false;
    };
    let port_str = if let Some(p) = host_port.strip_prefix("127.0.0.1:") {
        p
    } else if let Some(p) = host_port.strip_prefix("[::1]:") {
        p
    } else {
        return false;
    };
    !port_str.is_empty()
        && port_str.bytes().all(|b| b.is_ascii_digit())
        && port_str.parse::<u16>().ok().is_some_and(|p| p > 0)
}

pub fn run_complete_update_watchdog(args: &[String]) -> Result<(), String> {
    let mut old_pid: Option<u32> = None;
    let mut mode = HostingMode::Manual;
    let mut exe_path: Option<PathBuf> = None;
    let mut old_path: Option<PathBuf> = None;
    let mut work_dir: Option<PathBuf> = None;
    let mut health_url: Option<String> = None;
    let mut health_url_file: Option<PathBuf> = None;
    let mut target_version: Option<String> = None;
    let mut service_name: Option<String> = None;
    let mut args_json = "[]".to_string();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--old-pid" => {
                i += 1;
                old_pid = args.get(i).and_then(|s| s.parse::<u32>().ok());
            }
            "--mode" => {
                i += 1;
                if let Some(m) = args.get(i).and_then(|s| HostingMode::parse(s)) {
                    mode = m;
                }
            }
            "--exe-path" => {
                i += 1;
                exe_path = args.get(i).map(PathBuf::from);
            }
            "--old-path" => {
                i += 1;
                old_path = args.get(i).map(PathBuf::from);
            }
            "--work-dir" => {
                i += 1;
                work_dir = args.get(i).map(PathBuf::from);
            }
            "--health-url" => {
                i += 1;
                health_url = args.get(i).cloned();
            }
            "--health-url-file" => {
                i += 1;
                health_url_file = args.get(i).map(PathBuf::from);
            }
            "--target-version" => {
                i += 1;
                target_version = args.get(i).cloned();
            }
            "--service-name" => {
                i += 1;
                service_name = args.get(i).cloned();
            }
            "--args-json" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    args_json = v.clone();
                }
            }
            _ => {}
        }
        i += 1;
    }

    let exe = exe_path.ok_or_else(|| "missing --exe-path".to_string())?;
    let old = old_path.ok_or_else(|| "missing --old-path".to_string())?;
    let dir = work_dir.unwrap_or_else(|| PathBuf::from("."));
    let resolved_health_url_file =
        health_url_file.map(|f| if f.is_relative() { dir.join(f) } else { f });
    let child_args: Vec<String> = serde_json::from_str(&args_json).unwrap_or_default();

    if let Some(pid) = old_pid {
        if !wait_for_pid_exit(pid, Duration::from_secs(35)) {
            eprintln!(
                "[taskflow-updater] warning: previous process pid={pid} did not exit cleanly within 35s"
            );
        }
    } else {
        std::thread::sleep(Duration::from_secs(2));
    }

    if let Some(ref f) = resolved_health_url_file
        && let Err(err) = std::fs::remove_file(f)
        && err.kind() != std::io::ErrorKind::NotFound
    {
        eprintln!(
            "[taskflow-updater] warning: failed removing stale health URL file {}: {err}",
            f.display()
        );
    }

    let expected_ver = target_version
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut spawned_child =
        match start_target(mode, &exe, &dir, &child_args, service_name.as_deref()) {
            Ok(c) => (true, c),
            Err(_) => (false, None),
        };
    let healthy = if spawned_child.0 {
        match (&health_url, &resolved_health_url_file) {
            (Some(url), _) if !url.trim().is_empty() => {
                poll_healthz(url, Duration::from_secs(25), expected_ver)
            }
            (_, Some(path)) => {
                poll_healthz_from_file_with_version(path, Duration::from_secs(25), expected_ver)
            }
            _ => true,
        }
    } else {
        false
    };

    if !healthy {
        if let Some(mut child) = spawned_child.1.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if mode == HostingMode::WinService {
            if let Some(svc) = service_name.as_deref() {
                let _ = std::process::Command::new("sc.exe")
                    .args(["stop", svc])
                    .status();
                std::thread::sleep(Duration::from_secs(2));
            }
        }
        let failed = exe.with_extension("failed");
        let _ = std::fs::remove_file(&failed);
        let _ = std::fs::rename(&exe, &failed);
        let _ = std::fs::rename(&old, &exe);
        let _ = start_target(mode, &exe, &dir, &child_args, service_name.as_deref());
        return Err("new version failed health check; rolled back to previous binary".to_string());
    }

    let _ = std::fs::remove_file(&old);
    Ok(())
}

fn start_target(
    mode: HostingMode,
    exe: &Path,
    work_dir: &Path,
    child_args: &[String],
    service_name: Option<&str>,
) -> Result<Option<std::process::Child>, String> {
    if mode == HostingMode::WinService {
        let svc =
            service_name.ok_or_else(|| "missing --service-name for win-service".to_string())?;
        for _ in 0..10 {
            let out = std::process::Command::new("sc.exe")
                .args(["start", svc])
                .output()
                .map_err(|e| e.to_string())?;
            if out.status.success() {
                return Ok(None);
            }
            std::thread::sleep(Duration::from_secs(1));
        }
        return Err(format!("sc.exe start {svc} failed"));
    }

    let mut cmd = std::process::Command::new(exe);
    cmd.args(child_args).current_dir(work_dir);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd.spawn()
        .map(Some)
        .map_err(|e| format!("failed launching {}: {e}", exe.display()))
}

fn normalize_healthz_version(raw: &str) -> &str {
    raw.trim().trim_start_matches(['v', 'V'])
}

fn poll_healthz_with<F>(
    timeout: Duration,
    expected_version: Option<&str>,
    mut resolve_url: F,
) -> bool
where
    F: FnMut() -> Option<String>,
{
    let expected_norm = expected_version
        .map(normalize_healthz_version)
        .filter(|s| !s.is_empty());
    let Ok(rt) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return false;
    };
    rt.block_on(async move {
        let Ok(client) = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
        else {
            return false;
        };
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if let Some(url) = resolve_url() {
                let trimmed = url.trim();
                if !trimmed.is_empty()
                    && let Ok(resp) = client.get(trimmed).send().await
                    && resp.status().is_success()
                {
                    if let Some(exp) = expected_norm {
                        if let Ok(json) = resp.json::<serde_json::Value>().await
                            && let Some(actual) = json.get("version").and_then(|v| v.as_str())
                            && normalize_healthz_version(actual) == exp
                        {
                            return true;
                        }
                    } else {
                        return true;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        false
    })
}

fn poll_healthz(url: &str, timeout: Duration, expected_version: Option<&str>) -> bool {
    let fixed = url.to_string();
    poll_healthz_with(timeout, expected_version, || Some(fixed.clone()))
}

fn poll_healthz_from_file_with_version(
    path: &Path,
    timeout: Duration,
    expected_version: Option<&str>,
) -> bool {
    poll_healthz_with(timeout, expected_version, || {
        std::fs::read_to_string(path)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| is_valid_loopback_health_url(s))
    })
}

#[cfg(test)]
fn poll_healthz_from_file(path: &Path, timeout: Duration) -> bool {
    poll_healthz_from_file_with_version(path, timeout, None)
}

#[cfg(windows)]
fn wait_for_pid_exit(pid: u32, timeout: Duration) -> bool {
    use std::ffi::c_void;
    const SYNCHRONIZE: u32 = 0x0010_0000;
    const WAIT_OBJECT_0: u32 = 0;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn OpenProcess(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            dw_process_id: u32,
        ) -> *mut c_void;
        fn WaitForSingleObject(h_handle: *mut c_void, dw_milliseconds: u32) -> u32;
        fn CloseHandle(h_object: *mut c_void) -> i32;
    }

    unsafe {
        let handle = OpenProcess(SYNCHRONIZE, 0, pid);
        if handle.is_null() {
            std::thread::sleep(Duration::from_secs(1));
            return true;
        }
        let ms = timeout.as_millis().min(u32::MAX as u128) as u32;
        let wait_res = WaitForSingleObject(handle, ms);
        let _ = CloseHandle(handle);
        wait_res == WAIT_OBJECT_0
    }
}

#[cfg(not(windows))]
fn wait_for_pid_exit(_pid: u32, timeout: Duration) -> bool {
    std::thread::sleep(timeout.min(Duration::from_secs(2)));
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver_comparison_handles_tags_and_prereleases() {
        assert!(is_newer_version("0.1.0", "0.2.0"));
        assert!(is_newer_version("v0.1.0", "v0.1.1"));
        assert!(is_newer_version("0.2.0-rc.1", "0.2.0"));
        assert!(is_newer_version("0.2.0-rc.9", "0.2.0-rc.10"));
        assert!(is_newer_version("v0.2.0-rc.9", "v0.2.0-rc.11"));
        assert!(!is_newer_version("0.2.0-rc.10", "0.2.0-rc.9"));
        assert!(is_newer_version("0.2.0-alpha.1", "0.2.0-alpha.beta"));
        assert!(is_newer_version("0.2.0-rc.10", "0.2.0-rc.10.1"));
        assert!(!is_newer_version(
            "0.2.0-rc.10+build.1",
            "0.2.0-rc.10+build.2"
        ));
        assert!(!is_newer_version("0.2.0", "0.2.0"));
        assert!(!is_newer_version("0.2.0", "0.1.9"));
    }

    #[test]
    fn semver_comparison_provides_strict_total_order_over_non_semver_tags() {
        assert_eq!(compare_semver("v0.2.0-rc.11", "nightly"), Ordering::Greater);
        assert_eq!(compare_semver("nightly", "v0.2.0-rc.11"), Ordering::Less);
        assert_eq!(compare_semver("1.2.3.4", "v0.2.0-rc.11"), Ordering::Less);
        assert_eq!(compare_semver("v0.2.0-rc.11", "1.2.3.4"), Ordering::Greater);
        assert!(parse_semver("1.2.3.4").is_none());

        let mut tags = vec![
            "z-nightly",
            "1.2.3.4",
            "v0.2.0-rc.9",
            "v0.2.0-rc.11",
            "v0.2.0-rc.10",
        ];
        tags.sort_by(|a, b| compare_semver(a, b));
        assert_eq!(
            tags,
            vec![
                "1.2.3.4",
                "z-nightly",
                "v0.2.0-rc.9",
                "v0.2.0-rc.10",
                "v0.2.0-rc.11"
            ]
        );
    }

    #[test]
    fn detect_hosting_mode_respects_override() {
        assert_eq!(
            detect_hosting_mode(Some("systemd"), false),
            HostingMode::Systemd
        );
        assert_eq!(
            detect_hosting_mode(Some("win-service"), false),
            HostingMode::WinService
        );
        assert_eq!(
            detect_hosting_mode(Some("manual"), true),
            HostingMode::Manual
        );
    }

    #[tokio::test]
    async fn download_and_verify_checks_sha256_and_rejects_tamper() {
        let dir = std::env::temp_dir().join(format!("tf-updater-dl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let payload = b"hello taskflow update binary payload";
        let expected_sha = sha256_bytes(payload);

        // Spin up local TCP HTTP listener returning payload.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let bytes_vec = payload.to_vec();
        let srv = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut req_buf = [0u8; 1024];
                let _ = sock.read(&mut req_buf).await;
                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    bytes_vec.len()
                );
                sock.write_all(hdr.as_bytes()).await.unwrap();
                sock.write_all(&bytes_vec).await.unwrap();
            }
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{addr}/bin");

        let ok_dest = dir.join("ok.bin");
        let n = download_and_verify(
            &client,
            &url,
            &ok_dest,
            &expected_sha,
            Some(payload.len() as u64),
        )
        .await
        .unwrap();
        assert_eq!(n, payload.len() as u64);
        assert_eq!(sha256_file(&ok_dest).unwrap(), expected_sha);

        let bad_dest = dir.join("bad.bin");
        let err = download_and_verify(
            &client,
            &url,
            &bad_dest,
            "0000000000000000000000000000000000000000000000000000000000000000",
            None,
        )
        .await
        .unwrap_err();
        assert!(err.contains("sha256 mismatch"));
        assert!(!bad_dest.exists());

        let empty_sha_err = download_and_verify(&client, &url, &bad_dest, "   ", None)
            .await
            .unwrap_err();
        assert!(empty_sha_err.contains("missing expected sha256"));
        assert!(!bad_dest.exists());

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pending_verify_rollback_restores_backup_binary() {
        let dir = std::env::temp_dir().join(format!("tf-updater-rb-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let exe = dir.join("app.bin");
        let backup = dir.join("app.v0.1.0.bak");
        std::fs::write(&exe, b"broken-v0.2.0").unwrap();
        std::fs::write(&backup, b"good-v0.1.0").unwrap();

        write_pending_verify(
            &dir,
            &PendingVerifyState {
                job_id: "UPD-1".into(),
                role: UpdateRole::Control,
                from_version: "0.1.0".into(),
                to_version: "0.2.0".into(),
                exe_path: exe.to_string_lossy().to_string(),
                backup_path: backup.to_string_lossy().to_string(),
                hosting_mode: HostingMode::Manual,
                attempts: 0,
            },
        )
        .unwrap();

        let rolled = rollback_on_startup_failure(&dir, "0.2.0").unwrap().unwrap();
        assert_eq!(rolled.from_version, "0.1.0");
        assert_eq!(std::fs::read(&exe).unwrap(), b"good-v0.1.0");
        assert!(read_pending_verify(&dir).is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reconcile_startup_verify_detects_verified_and_rolled_back() {
        let dir = std::env::temp_dir().join(format!("tf-updater-rc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let state = PendingVerifyState {
            job_id: "UPD-2".into(),
            role: UpdateRole::Control,
            from_version: "0.1.0".into(),
            to_version: "0.2.0".into(),
            exe_path: dir.join("ctrl").to_string_lossy().to_string(),
            backup_path: dir.join("ctrl.bak").to_string_lossy().to_string(),
            hosting_mode: HostingMode::Manual,
            attempts: 0,
        };

        write_pending_verify(&dir, &state).unwrap();
        assert_eq!(
            reconcile_startup_verify(&dir, "0.2.0").unwrap(),
            StartupVerifyOutcome::Verified(state.clone())
        );
        assert!(read_pending_verify(&dir).is_none());

        write_pending_verify(&dir, &state).unwrap();
        assert_eq!(
            reconcile_startup_verify(&dir, "0.1.0").unwrap(),
            StartupVerifyOutcome::RolledBack(state)
        );
        assert!(read_pending_verify(&dir).is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn poll_healthz_from_file_waits_for_url_file_and_polls_healthz() {
        let dir = std::env::temp_dir().join(format!("tf-updater-hf-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let url_file = dir.join("active-health-url.txt");

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_handle = std::thread::spawn(move || {
            use std::io::{Read, Write};
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 512];
                let _ = stream.read(&mut buf);
                let body = r#"{"status":"ok"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });

        let url_file_writer = url_file.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(250));
            let _ = std::fs::write(&url_file_writer, format!("http://{addr}/healthz\n"));
        });

        assert!(poll_healthz_from_file(&url_file, Duration::from_secs(5)));
        let _ = srv_handle.join();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn loopback_health_url_validator_and_version_check_enforce_ssrf_and_version() {
        assert!(is_valid_loopback_health_url(
            "http://127.0.0.1:8081/healthz"
        ));
        assert!(is_valid_loopback_health_url("HTTP://[::1]:19080/healthz"));
        assert!(!is_valid_loopback_health_url("http://evil.com/healthz"));
        assert!(!is_valid_loopback_health_url("http://127.0.0.1:0/healthz"));
        assert!(!is_valid_loopback_health_url("http://127.0.0.1:8081/other"));
        assert!(!is_valid_loopback_health_url(
            "http://user@127.0.0.1:8081/healthz"
        ));
        assert!(!is_valid_loopback_health_url(
            "https://127.0.0.1:8081/healthz"
        ));
        assert!(!is_valid_loopback_health_url(
            "http://127.0.0.1:8081/healthz?x=1"
        ));

        let dir = std::env::temp_dir().join(format!("tf-updater-ssrf-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let url_file = dir.join("active-health-url.txt");

        let ssrf_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ssrf_addr = ssrf_listener.local_addr().unwrap();
        std::fs::write(&url_file, format!("http://{ssrf_addr}/not-healthz\n")).unwrap();
        assert!(!poll_healthz_from_file_with_version(
            &url_file,
            Duration::from_millis(650),
            None
        ));
        drop(ssrf_listener);

        let ver_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ver_addr = ver_listener.local_addr().unwrap();
        std::fs::write(&url_file, format!("http://{ver_addr}/healthz\n")).unwrap();
        let srv = std::thread::spawn(move || {
            use std::io::{Read, Write};
            for body in [
                r#"{"status":"ok","version":"0.2.0-rc.64"}"#,
                r#"{"status":"ok","version":"0.2.0-rc.65"}"#,
            ] {
                if let Ok((mut stream, _)) = ver_listener.accept() {
                    let mut buf = [0u8; 512];
                    let _ = stream.read(&mut buf);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes());
                    let _ = stream.flush();
                }
            }
        });
        assert!(poll_healthz_from_file_with_version(
            &url_file,
            Duration::from_secs(5),
            Some("v0.2.0-rc.65")
        ));
        let _ = srv.join();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn download_and_verify_resumes_with_range_after_mid_stream_drop() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = std::env::temp_dir().join(format!("tf-updater-range-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let payload = vec![b'A'; 64 * 1024]
            .into_iter()
            .enumerate()
            .map(|(i, _)| b'a' + (i % 26) as u8)
            .collect::<Vec<u8>>();
        let expected_sha = sha256_bytes(&payload);
        let split_at = payload.len() / 2;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_count = Arc::new(AtomicUsize::new(0));
        let req_count_srv = Arc::clone(&req_count);
        let payload_srv = payload.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let n_req = req_count_srv.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 2048];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req_txt = String::from_utf8_lossy(&buf[..n]);
                let range_start = req_txt.lines().find_map(|line| {
                    let lower = line.to_ascii_lowercase();
                    lower
                        .strip_prefix("range:")
                        .and_then(|v| v.trim().strip_prefix("bytes="))
                        .and_then(|v| v.split('-').next())
                        .and_then(|s| s.parse::<usize>().ok())
                });

                if n_req == 0 {
                    // First attempt announces total length but cuts TCP connection halfway.
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"v1-bin\"\r\nConnection: close\r\n\r\n",
                        payload_srv.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&payload_srv[..split_at]).await;
                    let _ = sock.shutdown().await;
                } else if let Some(start) = range_start {
                    let end = payload_srv.len() - 1;
                    let slice = &payload_srv[start..];
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nETag: \"v1-bin\"\r\nConnection: close\r\n\r\n",
                        payload_srv.len(),
                        slice.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(slice).await;
                    let _ = sock.shutdown().await;
                } else {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        payload_srv.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&payload_srv).await;
                }
            }
        });

        let client = build_direct_streaming_http_client(
            "TaskFlow-Test",
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        let dest = dir.join("resumed.bin");
        let opts = DownloadOptions {
            max_attempts: 3,
            base_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
            allow_resume: true,
            ..Default::default()
        };
        let mut progress_updates = 0usize;
        let written = download_and_verify_with_progress(
            &client,
            &format!("http://{addr}/pkg"),
            &dest,
            &expected_sha,
            Some(payload.len() as u64),
            opts,
            |_done, _total| {
                progress_updates += 1;
            },
        )
        .await
        .expect("range resume must succeed");

        assert_eq!(written, payload.len() as u64);
        assert_eq!(req_count.load(Ordering::SeqCst), 2);
        assert_eq!(sha256_file(&dest).unwrap(), expected_sha);
        assert!(progress_updates >= 1);

        // Second call reuses dest without hitting network at all.
        let reused = download_and_verify_with_progress(
            &client,
            &format!("http://{addr}/pkg"),
            &dest,
            &expected_sha,
            Some(payload.len() as u64),
            DownloadOptions::default(),
            |_, _| {},
        )
        .await
        .unwrap();
        assert_eq!(reused, payload.len() as u64);
        assert_eq!(req_count.load(Ordering::SeqCst), 2);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn download_and_verify_retries_503_and_recovers_from_corrupt_partial() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = std::env::temp_dir().join(format!("tf-updater-recover-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let payload = b"0123456789abcdefghijklmnopqrstuvwxyz".repeat(512);
        let expected_sha = sha256_bytes(&payload);
        let sha_tag = &expected_sha[..12];
        let dest = dir.join("recovered.bin");
        let corrupt_part = dest.with_file_name(format!("recovered.bin.part.{sha_tag}"));
        std::fs::write(&corrupt_part, b"corrupt-partial-prefix-bytes").unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_count = Arc::new(AtomicUsize::new(0));
        let req_count_srv = Arc::clone(&req_count);
        let payload_srv = payload.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let idx = req_count_srv.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 2048];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req_txt = String::from_utf8_lossy(&buf[..n]);
                let range_start = req_txt.lines().find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("range:")
                        .and_then(|v| v.trim().strip_prefix("bytes="))
                        .and_then(|v| v.split('-').next())
                        .and_then(|s| s.parse::<usize>().ok())
                });

                if idx == 0 {
                    let _ = sock
                        .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                } else if idx == 1
                    && let Some(start) = range_start
                {
                    let end = payload_srv.len() - 1;
                    let slice = &payload_srv[start..];
                    let hdr = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        payload_srv.len(),
                        slice.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(slice).await;
                } else {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        payload_srv.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&payload_srv).await;
                }
            }
        });

        let client = build_direct_streaming_http_client(
            "TaskFlow-Test",
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        let opts = DownloadOptions {
            max_attempts: 4,
            base_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
            allow_resume: true,
            ..Default::default()
        };
        let written = download_and_verify_with_progress(
            &client,
            &format!("http://{addr}/pkg"),
            &dest,
            &expected_sha,
            Some(payload.len() as u64),
            opts,
            |_, _| {},
        )
        .await
        .expect("should recover cleanly from 503 + corrupt partial resume");

        assert_eq!(written, payload.len() as u64);
        assert_eq!(sha256_file(&dest).unwrap(), expected_sha);
        assert!(verify_cached_file_fast(&dest, &expected_sha).unwrap());
        assert_eq!(req_count.load(Ordering::SeqCst), 3);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn download_rejects_non_hex_sha_panics_and_aborts_oversized_stream() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = std::env::temp_dir().join(format!("tf-updater-hard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let client = build_direct_streaming_http_client(
            "TaskFlow-Test",
            Duration::from_secs(2),
            Duration::from_secs(2),
        )
        .unwrap();
        let dest = dir.join("out.bin");

        // Multi-byte UTF-8 and path-separator sha256 must fail cleanly without panicking or creating .part.
        for bad_sha in [
            "0123456789a中bcdef",
            "../../etc/passwd",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:x",
        ] {
            let err = download_and_verify_with_progress(
                &client,
                "http://127.0.0.1:1/pkg",
                &dest,
                bad_sha,
                Some(10),
                DownloadOptions::default(),
                |_, _| {},
            )
            .await
            .unwrap_err();
            assert!(err.contains("invalid expected sha256"));
            assert!(!verify_cached_file_fast(&dest, bad_sha).unwrap());
        }

        // Server streams more bytes than expected_size -> stream aborts mid-transfer and deletes .part file.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let payload = vec![b'X'; 4096];
        let payload_srv = payload.clone();
        let srv = tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload_srv.len()
            );
            let _ = sock.write_all(hdr.as_bytes()).await;
            let _ = sock.write_all(&payload_srv).await;
        });

        let expected_sha = sha256_bytes(&payload[..100]);
        let err = download_and_verify_with_progress(
            &client,
            &format!("http://{addr}/oversized"),
            &dest,
            &expected_sha,
            Some(100),
            DownloadOptions::default(),
            |_, _| {},
        )
        .await
        .unwrap_err();
        assert!(err.contains("exceeded maximum allowed size"));
        assert!(
            !dest
                .with_file_name(format!("out.bin.part.{}", &expected_sha[..12]))
                .exists()
        );

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_protected_honors_last_used_and_excludes_protected_paths() {
        let dir = std::env::temp_dir().join(format!("tf-updater-prune-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let protected_bak = dir.join("backup-protected.bak");
        let old1 = dir.join("backup-1.bak");
        let old2 = dir.join("backup-2.bak");
        std::fs::write(&protected_bak, b"keep-me").unwrap();
        std::fs::write(&old1, b"1").unwrap();
        std::fs::write(&old2, b"2").unwrap();

        prune_old_entries_keep_latest_protected(&dir, 1, None, &[protected_bak.as_path()]);
        assert!(protected_bak.exists());

        // Version dir pruning honors .last_used mtime even without explicit protection
        let v1 = dir.join("0.1.0");
        let v2 = dir.join("0.2.0");
        std::fs::create_dir_all(&v1).unwrap();
        std::thread::sleep(Duration::from_millis(25));
        std::fs::create_dir_all(&v2).unwrap();
        std::thread::sleep(Duration::from_millis(25));
        std::fs::write(v1.join(".last_used"), b"t1").unwrap();
        prune_old_entries_keep_latest_protected(&dir, 1, Some("0."), &[]);
        assert!(v1.exists());
        assert!(!v2.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn staged_binary_helpers_predownload_scan_verify_and_prune_obsolete() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering as AOrd},
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = std::env::temp_dir().join(format!("tf-updater-staged-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let payload = b"TASKFLOW-STAGED-BINARY-V020-".repeat(256);
        let expected_sha = sha256_bytes(&payload);
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = hits.clone();
        let payload_srv = payload.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                hits_srv.fetch_add(1, AOrd::SeqCst);
                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    payload_srv.len()
                );
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&payload_srv).await;
            }
        });

        let client = build_direct_streaming_http_client(
            "TaskFlow-Test",
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .unwrap();
        let url = format!("http://{addr}/agent.bin");
        let (p1, sz1, already1) = predownload_and_stage_binary(
            &client,
            &url,
            &dir,
            "taskflow-agent",
            "v0.2.0",
            &expected_sha,
            Some(payload.len() as u64),
            DownloadOptions::default(),
            |_, _| {},
        )
        .await
        .unwrap();
        assert!(!already1);
        assert_eq!(sz1, payload.len() as u64);
        assert_eq!(hits.load(AOrd::SeqCst), 1);

        let (p2, sz2, already2) = predownload_and_stage_binary(
            &client,
            &url,
            &dir,
            "taskflow-agent",
            "0.2.0",
            &expected_sha,
            Some(payload.len() as u64),
            DownloadOptions::default(),
            |_, _| {},
        )
        .await
        .unwrap();
        assert!(already2);
        assert_eq!(p1, p2);
        assert_eq!(sz2, payload.len() as u64);
        assert_eq!(hits.load(AOrd::SeqCst), 1);

        let scanned = scan_verified_staged_binaries(&dir, "taskflow-agent");
        assert_eq!(scanned.len(), 1);
        assert_eq!(scanned[0].version, "0.2.0");
        assert_eq!(scanned[0].sha256, expected_sha);
        assert_eq!(scanned[0].size_bytes, payload.len() as u64);

        // Tamper with staged bytes -> verify_staged_binary_for_version detects mismatch & clears sidecar.
        let mut tampered = payload.clone();
        tampered[0] ^= 0xFF;
        std::fs::write(&p1, &tampered).unwrap();
        assert!(
            verify_staged_binary_for_version(&dir, "taskflow-agent", "0.2.0", &expected_sha)
                .unwrap()
                .is_none()
        );
        assert!(scan_verified_staged_binaries(&dir, "taskflow-agent").is_empty());

        // Create obsolete v0.1.9, current v0.2.0, and newer v0.3.0 staged files -> prune keeps only v0.3.0.
        let p_old = staged_binary_path(&dir, "taskflow-agent", "0.1.9").unwrap();
        let p_cur = staged_binary_path(&dir, "taskflow-agent", "0.2.0").unwrap();
        let p_new = staged_binary_path(&dir, "taskflow-agent", "0.3.0").unwrap();
        for p in [&p_old, &p_cur, &p_new] {
            std::fs::write(p, &payload).unwrap();
            write_sha256_sidecar(p, payload.len() as u64, &expected_sha);
        }
        prune_obsolete_staged_binaries(&dir, "taskflow-agent", "0.2.0");
        assert!(!p_old.exists());
        assert!(!p_cur.exists());
        assert!(p_new.exists());

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn singleflight_cache_coalesces_concurrent_waiters_and_survives_leader_cancel() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering as AOrd},
        };
        use taskflow_proto::ArtifactDownloadSource;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = std::env::temp_dir().join(format!("tf-updater-sf1-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let payload = b"SINGLEFLIGHT-PAYLOAD-DATA-".repeat(1024);
        let payload_len = payload.len() as u64;
        let expected_sha = sha256_bytes(&payload);
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = hits.clone();
        let payload_srv = payload.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                hits_srv.fetch_add(1, AOrd::SeqCst);
                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    payload_srv.len()
                );
                let _ = sock.write_all(hdr.as_bytes()).await;
                let half = payload_srv.len() / 2;
                let _ = sock.write_all(&payload_srv[..half]).await;
                tokio::time::sleep(Duration::from_millis(220)).await;
                let _ = sock.write_all(&payload_srv[half..]).await;
            }
        });

        let cache = SingleflightArtifactCache::new();
        let key = ArtifactCacheKey::new("99.0.0", "linux-x86_64", UpdateRole::Agent);
        let dest = dir.join("99.0.0/linux-x86_64/taskflow-agent-linux-x86_64");
        let url = format!("http://{addr}/agent");

        // Leader task gets cancelled mid-flight while 3 followers stay attached.
        let c0 = cache.clone();
        let k0 = key.clone();
        let d0 = dest.clone();
        let root0 = dir.clone();
        let u0 = url.clone();
        let s0 = expected_sha.clone();
        let leader = tokio::spawn(async move {
            c0.get_or_download_with_progress(
                &k0,
                &u0,
                &d0,
                &s0,
                Some(payload_len),
                Some(&root0),
                DownloadOptions::default(),
                || async {
                    build_direct_streaming_http_client(
                        "TaskFlow-Test",
                        Duration::from_secs(5),
                        Duration::from_secs(5),
                    )
                },
                |_, _| {},
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;

        let mut followers = Vec::new();
        for _ in 0..3 {
            let cf = cache.clone();
            let kf = key.clone();
            let df = dest.clone();
            let uf = url.clone();
            let sf = expected_sha.clone();
            let exp_len = payload.len() as u64;
            let root = dir.clone();
            followers.push(tokio::spawn(async move {
                let prog_count = Arc::new(AtomicUsize::new(0));
                let pc = prog_count.clone();
                let res = cf
                    .get_or_download_with_progress(
                        &kf,
                        &uf,
                        &df,
                        &sf,
                        Some(exp_len),
                        Some(&root),
                        DownloadOptions::default(),
                        || async {
                            build_direct_streaming_http_client(
                                "TaskFlow-Test",
                                Duration::from_secs(5),
                                Duration::from_secs(5),
                            )
                        },
                        move |_, _| {
                            pc.fetch_add(1, AOrd::Relaxed);
                        },
                    )
                    .await
                    .unwrap();
                (res, prog_count.load(AOrd::Relaxed))
            }));
        }

        tokio::time::sleep(Duration::from_millis(40)).await;
        leader.abort();
        let _ = leader.await;

        for f in followers {
            let (out, prog_calls) = f.await.unwrap();
            assert_eq!(out.source, ArtifactDownloadSource::InFlightCoalesced);
            assert_eq!(out.sha256, expected_sha);
            assert_eq!(out.size_bytes, payload_len);
            assert!(prog_calls >= 1);
        }
        assert_eq!(hits.load(AOrd::SeqCst), 1);
        let snap = cache.snapshot();
        assert_eq!(snap.external_downloads, 1);
        assert_eq!(snap.coalesced_waits, 3);

        // Sequential caller hits disk cache cleanly without HTTP download.
        let hit_out = cache
            .get_or_download_with_progress(
                &key,
                &url,
                &dest,
                &expected_sha,
                Some(payload_len),
                Some(&dir),
                DownloadOptions::default(),
                || async {
                    build_direct_streaming_http_client(
                        "TaskFlow-Test",
                        Duration::from_secs(5),
                        Duration::from_secs(5),
                    )
                },
                |_, _| {},
            )
            .await
            .unwrap();
        assert_eq!(hit_out.source, ArtifactDownloadSource::ControlCacheHit);
        assert_eq!(hits.load(AOrd::SeqCst), 1);
        assert_eq!(cache.snapshot().cache_hits, 1);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn singleflight_cache_isolates_platforms_and_handles_sha_mismatch_and_disk_corruption() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering as AOrd},
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = std::env::temp_dir().join(format!("tf-updater-sf2-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let p_lin = b"LINUX-ARTIFACT-A-".repeat(256);
        let p_win = b"WIN-ARTIFACT-B---".repeat(256);
        let p_lin_v2 = b"LINUX-ARTIFACT-C-".repeat(256);
        let sha_lin = sha256_bytes(&p_lin);
        let sha_win = sha256_bytes(&p_win);
        let sha_lin_v2 = sha256_bytes(&p_lin_v2);

        let lin_hits = Arc::new(AtomicUsize::new(0));
        let win_hits = Arc::new(AtomicUsize::new(0));
        let lin2_hits = Arc::new(AtomicUsize::new(0));
        let lh = lin_hits.clone();
        let wh = win_hits.clone();
        let l2h = lin2_hits.clone();
        let pl = p_lin.clone();
        let pw = p_win.clone();
        let pl2 = p_lin_v2.clone();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let body = if req.contains("/lin-v2") {
                    l2h.fetch_add(1, AOrd::SeqCst);
                    pl2.clone()
                } else if req.contains("/win") {
                    wh.fetch_add(1, AOrd::SeqCst);
                    pw.clone()
                } else {
                    lh.fetch_add(1, AOrd::SeqCst);
                    pl.clone()
                };
                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = sock.write_all(hdr.as_bytes()).await;
                if req.contains("/lin ") {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                let _ = sock.write_all(&body).await;
            }
        });

        let cache = SingleflightArtifactCache::new();
        let k_lin = ArtifactCacheKey::new("99.0.0", "linux-x86_64", UpdateRole::Agent);
        let k_win = ArtifactCacheKey::new("99.0.0", "windows-x86_64", UpdateRole::Agent);
        let d_lin = dir.join("99.0.0/linux-x86_64/agent");
        let d_win = dir.join("99.0.0/windows-x86_64/agent");

        // Concurrent Linux (sha1) + Linux (sha2) + Windows (sha_win)
        let u_lin = format!("http://{addr}/lin");
        let u_lin2 = format!("http://{addr}/lin-v2");
        let u_win = format!("http://{addr}/win");
        let (r_lin1, r_lin2, r_win) = tokio::join!(
            cache.get_or_download_with_progress(
                &k_lin,
                &u_lin,
                &d_lin,
                &sha_lin,
                Some(p_lin.len() as u64),
                Some(&dir),
                DownloadOptions::default(),
                || async {
                    build_direct_streaming_http_client(
                        "TaskFlow-Test",
                        Duration::from_secs(5),
                        Duration::from_secs(5),
                    )
                },
                |_, _| {},
            ),
            cache.get_or_download_with_progress(
                &k_lin,
                &u_lin2,
                &d_lin,
                &sha_lin_v2,
                Some(p_lin_v2.len() as u64),
                Some(&dir),
                DownloadOptions::default(),
                || async {
                    build_direct_streaming_http_client(
                        "TaskFlow-Test",
                        Duration::from_secs(5),
                        Duration::from_secs(5),
                    )
                },
                |_, _| {},
            ),
            cache.get_or_download_with_progress(
                &k_win,
                &u_win,
                &d_win,
                &sha_win,
                Some(p_win.len() as u64),
                Some(&dir),
                DownloadOptions::default(),
                || async {
                    build_direct_streaming_http_client(
                        "TaskFlow-Test",
                        Duration::from_secs(5),
                        Duration::from_secs(5),
                    )
                },
                |_, _| {},
            ),
        );
        let o_l1 = r_lin1.unwrap();
        let o_l2 = r_lin2.unwrap();
        let o_w = r_win.unwrap();
        assert_eq!(o_l1.sha256, sha_lin);
        assert_eq!(o_l2.sha256, sha_lin_v2);
        assert_eq!(o_w.sha256, sha_win);
        assert_eq!(lin_hits.load(AOrd::SeqCst), 1);
        assert_eq!(lin2_hits.load(AOrd::SeqCst), 1);
        assert_eq!(win_hits.load(AOrd::SeqCst), 1);

        // Corrupt Windows file on disk -> re-downloads cleanly on next call.
        std::fs::write(&d_win, b"CORRUPTED").unwrap();
        let repaired = cache
            .get_or_download_with_progress(
                &k_win,
                &format!("http://{addr}/win"),
                &d_win,
                &sha_win,
                Some(p_win.len() as u64),
                Some(&dir),
                DownloadOptions::default(),
                || async {
                    build_direct_streaming_http_client(
                        "TaskFlow-Test",
                        Duration::from_secs(5),
                        Duration::from_secs(5),
                    )
                },
                |_, _| {},
            )
            .await
            .unwrap();
        assert_eq!(repaired.sha256, sha_win);
        assert_eq!(sha256_file(&d_win).unwrap(), sha_win);
        assert_eq!(win_hits.load(AOrd::SeqCst), 2);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
