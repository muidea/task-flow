use crate::error::{TaskFlowError, TaskFlowResult};
use globset::{GlobBuilder, GlobSetBuilder};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

pub const MAX_SHARED_DOC_BYTES: usize = 128 * 1024;
pub const MAX_KNOWLEDGE_PACK_ENTRIES: usize = 16;
pub const MAX_KNOWLEDGE_PACK_TOTAL_BYTES: usize = 512 * 1024;
pub const PER_BINDING_MAX_BYTES: usize = MAX_KNOWLEDGE_PACK_TOTAL_BYTES;
pub const MAX_WORKSPACE_SHARED_BINDINGS: usize = 12;
pub const MAX_WORKSPACE_SHARED_TOTAL_BYTES: usize = 1024 * 1024;
pub const MAX_SHARED_MATCH_KEYWORDS: usize = 16;
pub const DEFAULT_EXPORT_SUMMARY_ENTRIES: u32 = 5;
pub const MAX_EXPORT_SUMMARY_ENTRIES: u32 = 20;
pub const MAX_EXPORT_EXCLUDE_GLOBS: usize = 32;
pub const MAX_DATA_REPO_EXPORT_RULES: usize = 8;
pub const MAX_DATA_REPO_EXPORT_FILES_PER_REPO: usize = 32;
pub const CONTRACT_POINTER_MAX_JSON_BYTES: usize = 2048;
pub const SHARED_CONTEXT_ANCHOR_MAX_CHARS: usize = 220;
pub const SHARED_DELTA_ANCHOR_MAX_CHARS: usize = 260;
pub const SHARED_INDEX_FILENAME: &str = "_shared_index.md";
pub const SHARED_MANIFEST_FILENAME: &str = "_shared_manifest.json";
pub const SHARED_SUMMARY_FILENAME: &str = "_summary.md";

/// Health status of a single shared-context binding after quota/sync resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SharedBindingSyncHealth {
    #[default]
    Ok,
    QuotaIsolated,
    StaleWarning,
    Unauthorized,
    Missing,
    Cold,
}

impl SharedBindingSyncHealth {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::QuotaIsolated => "QUOTA_ISOLATED",
            Self::StaleWarning => "STALE_WARNING",
            Self::Unauthorized => "UNAUTHORIZED",
            Self::Missing => "MISSING",
            Self::Cold => "COLD",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_uppercase().as_str() {
            "QUOTA_ISOLATED" => Self::QuotaIsolated,
            "STALE_WARNING" => Self::StaleWarning,
            "UNAUTHORIZED" => Self::Unauthorized,
            "MISSING" => Self::Missing,
            "COLD" => Self::Cold,
            _ => Self::Ok,
        }
    }
}

/// Deterministic Markdown ATX heading range inside a projected shared document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SharedDocHeading {
    #[serde(default)]
    pub level: u8,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub start_line: u32,
    #[serde(default)]
    pub end_line: u32,
    #[serde(default)]
    pub content_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SharedManifestFileEntry {
    pub rel_path: String,
    #[serde(default)]
    pub sha256: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default)]
    pub line_count: u32,
    #[serde(default)]
    pub headings: Vec<SharedDocHeading>,
    #[serde(default)]
    pub changed_sections: Vec<String>,
}

/// Materialization mode for a shared-context binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SharedMaterializationMode {
    #[default]
    Projected,
    ZeroCopyPointer,
    QuotaIsolated,
    StaleWarning,
}

impl SharedMaterializationMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Projected => "PROJECTED",
            Self::ZeroCopyPointer => "ZERO_COPY_POINTER",
            Self::QuotaIsolated => "QUOTA_ISOLATED",
            Self::StaleWarning => "STALE_WARNING",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_uppercase().as_str() {
            "ZERO_COPY_POINTER" => Self::ZeroCopyPointer,
            "QUOTA_ISOLATED" => Self::QuotaIsolated,
            "STALE_WARNING" => Self::StaleWarning,
            _ => Self::Projected,
        }
    }
}

/// Normalizes HTTP(S), SSH URL, and SCP-style Git URLs into lowercase `host[:nondefault_port]/path`
/// without credentials, `.git` suffix, or trailing slashes for read/write topology matching.
pub fn normalize_git_repo_url_for_topology(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (host_port, path) = if let Some(idx) = trimmed.find("://") {
        let scheme = trimmed[..idx].to_ascii_lowercase();
        let rest = &trimmed[idx + 3..];
        let (auth_host, raw_path) = match rest.find('/') {
            Some(slash) => (&rest[..slash], &rest[slash + 1..]),
            None => (rest, ""),
        };
        let host_part = auth_host.rsplit('@').next().unwrap_or(auth_host).trim();
        let normalized_hp = if let Some((h, p)) = host_part.rsplit_once(':') {
            let is_default = matches!(
                (scheme.as_str(), p),
                ("https", "443") | ("http", "80") | ("ssh", "22")
            );
            if is_default { h } else { host_part }
        } else {
            host_part
        };
        (normalized_hp.to_ascii_lowercase(), raw_path)
    } else {
        let colon = trimmed.find(':')?;
        let left = &trimmed[..colon];
        let right = &trimmed[colon + 1..];
        if left.contains('/') || left.contains('\\') || right.is_empty() {
            return None;
        }
        let host = left.rsplit('@').next().unwrap_or(left).trim();
        (host.to_ascii_lowercase(), right)
    };
    if host_port.is_empty() {
        return None;
    }
    let mut clean_path = path
        .trim()
        .replace('\\', "/")
        .trim_matches('/')
        .to_ascii_lowercase();
    if let Some(stripped) = clean_path.strip_suffix(".git") {
        clean_path = stripped.trim_end_matches('/').to_string();
    }
    if clean_path.is_empty() {
        return None;
    }
    Some(format!("{host_port}/{clean_path}"))
}

/// Declarative Track 2 export rule targeting a writable `$DATA` repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct DataRepoExportRule {
    #[serde(default)]
    pub repo_id: String,
    #[serde(default)]
    pub globs: Vec<String>,
    #[serde(default)]
    pub exclude_globs: Vec<String>,
}

/// Metadata (and optional bounded scrubbed text) for a single exported `$DATA` contract file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct DataRepoExportedFileMeta {
    #[serde(default)]
    pub repo_id: String,
    #[serde(default)]
    pub rel_path: String,
    #[serde(default)]
    pub sha256: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default)]
    pub line_count: u32,
    #[serde(default)]
    pub exceeds_limit: bool,
    #[serde(default)]
    pub headings: Vec<SharedDocHeading>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
}

/// Per-repository snapshot reported by Agent on checkpoint for declarative `$DATA` exports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct DataRepoExportSnapshot {
    #[serde(default)]
    pub repo_id: String,
    #[serde(default)]
    pub git_repo_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
    #[serde(default)]
    pub content_digest: String,
    #[serde(default)]
    pub files: Vec<DataRepoExportedFileMeta>,
    #[serde(default)]
    pub oversized_paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ContractPointerFileRef {
    #[serde(default)]
    pub rel_path: String,
    #[serde(default)]
    pub sha256: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default)]
    pub line_count: u32,
    #[serde(default)]
    pub headings: Vec<SharedDocHeading>,
}

/// Lightweight zero-copy pointer (`< 2 KiB`) emitted when consumer mounts upstream repo read-only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ContractPointerEntry {
    #[serde(default)]
    pub alias: String,
    #[serde(default)]
    pub source_workspace_id: String,
    #[serde(default)]
    pub source_repo_id: String,
    #[serde(default)]
    pub consumer_repo_id: String,
    #[serde(default)]
    pub consumer_mount_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
    #[serde(default)]
    pub files: Vec<ContractPointerFileRef>,
    #[serde(default)]
    pub oversized_paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AutoAttachRecommendationItem {
    #[serde(default)]
    pub target_kind: String,
    #[serde(default)]
    pub target_id: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_selector: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_enforcement: Option<crate::governance::GuardEnforcementMode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceAutoAttachEvaluationResponse {
    #[serde(default)]
    pub workspace_id: String,
    #[serde(default)]
    pub autonomy_level: String,
    #[serde(default)]
    pub applied: bool,
    #[serde(default)]
    pub governance_recommendations: Vec<AutoAttachRecommendationItem>,
    #[serde(default)]
    pub shared_recommendations: Vec<AutoAttachRecommendationItem>,
    #[serde(default)]
    pub applied_governance_profile_ids: Vec<String>,
    #[serde(default)]
    pub applied_shared_aliases: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SharedManifestBindingEntry {
    pub alias: String,
    #[serde(default)]
    pub source_label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_version: Option<String>,
    #[serde(default)]
    pub upstream_newer_available: bool,
    #[serde(default)]
    pub sync_health: SharedBindingSyncHealth,
    #[serde(default)]
    pub materialization_mode: SharedMaterializationMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pointer_mount_path: Option<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub files: Vec<SharedManifestFileEntry>,
}

/// Machine-readable deterministic manifest materialized alongside `_shared_index.md`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SharedContextManifest {
    #[serde(default)]
    pub schema_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle_digest: Option<String>,
    #[serde(default)]
    pub generated_at: String,
    #[serde(default)]
    pub bindings: Vec<SharedManifestBindingEntry>,
}

fn clip_heading_title(raw: &str, max_chars: usize) -> String {
    let clean = raw.trim().trim_end_matches('#').trim();
    if clean.chars().count() <= max_chars {
        return clean.to_string();
    }
    clean.chars().take(max_chars).collect()
}

/// Extracts ATX headings (levels 1..=3) outside fenced code blocks with 1-based line ranges
/// and a deterministic 12-hex-char SHA-256 content hash per section.
pub fn extract_markdown_headings(content: &str) -> Vec<SharedDocHeading> {
    let lines: Vec<&str> = content.lines().collect();
    if lines.is_empty() {
        return Vec::new();
    }
    let mut raw: Vec<(u8, String, usize)> = Vec::new();
    let mut fence_char: Option<char> = None;
    let mut fence_len: usize = 0;

    for (idx, line) in lines.iter().enumerate() {
        let trimmed = line.trim_start();
        if let Some(fc) = fence_char {
            let count = trimmed.chars().take_while(|&c| c == fc).count();
            if count >= fence_len && trimmed[count..].trim().is_empty() {
                fence_char = None;
                fence_len = 0;
            }
            continue;
        }
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            let fc = trimmed.chars().next().unwrap_or('`');
            let count = trimmed.chars().take_while(|&c| c == fc).count();
            if count >= 3 {
                fence_char = Some(fc);
                fence_len = count;
                continue;
            }
        }
        let hash_count = trimmed.bytes().take_while(|&b| b == b'#').count();
        if (1..=3).contains(&hash_count)
            && trimmed
                .as_bytes()
                .get(hash_count)
                .is_some_and(|&b| b == b' ' || b == b'\t')
        {
            let title = clip_heading_title(&trimmed[hash_count..], 80);
            if !title.is_empty() {
                raw.push((hash_count as u8, title, idx));
                if raw.len() >= 64 {
                    break;
                }
            }
        }
    }

    let total_lines = lines.len();
    let mut out = Vec::with_capacity(raw.len());
    for (i, &(level, ref title, start_idx)) in raw.iter().enumerate() {
        let end_exclusive = raw
            .iter()
            .skip(i + 1)
            .find(|&&(next_lvl, _, _)| next_lvl <= level)
            .map(|&(_, _, next_idx)| next_idx)
            .unwrap_or(total_lines);
        let slice_end = end_exclusive.max(start_idx + 1).min(total_lines);
        let section_text = lines[start_idx..slice_end].join("\n");
        let full_hash = compute_sha256_hex(section_text.as_bytes());
        let short_hash = full_hash[..full_hash.len().min(12)].to_string();
        out.push(SharedDocHeading {
            level,
            title: title.clone(),
            start_line: (start_idx + 1) as u32,
            end_line: slice_end as u32,
            content_hash: short_hash,
        });
    }
    out
}

fn push_bounded_heading(
    out: &mut Vec<SharedDocHeading>,
    lines: &[&str],
    level: u8,
    title: String,
    start_idx: usize,
    end_idx_inclusive: usize,
) {
    if out.len() >= 64 || title.is_empty() || lines.is_empty() {
        return;
    }
    let s = start_idx.min(lines.len() - 1);
    let e = end_idx_inclusive.max(s).min(lines.len() - 1);
    let section_text = lines[s..=e].join("\n");
    let full_hash = compute_sha256_hex(section_text.as_bytes());
    let short_hash = full_hash[..full_hash.len().min(12)].to_string();
    out.push(SharedDocHeading {
        level,
        title,
        start_line: (s + 1) as u32,
        end_line: (e + 1) as u32,
        content_hash: short_hash,
    });
}

fn strip_yaml_key(raw_trimmed: &str) -> Option<&str> {
    let key_part = if let Some(rest) = raw_trimmed.strip_prefix('"') {
        let end = rest.find('"')?;
        let after = rest[end + 1..].trim_start();
        if !after.starts_with(':') {
            return None;
        }
        &rest[..end]
    } else if let Some(rest) = raw_trimmed.strip_prefix('\'') {
        let end = rest.find('\'')?;
        let after = rest[end + 1..].trim_start();
        if !after.starts_with(':') {
            return None;
        }
        &rest[..end]
    } else {
        let colon = raw_trimmed.find(':')?;
        let after = &raw_trimmed[colon + 1..];
        if !after.is_empty() && !after.starts_with(' ') && !after.starts_with('\t') {
            return None;
        }
        raw_trimmed[..colon].trim()
    };
    if key_part.is_empty() {
        None
    } else {
        Some(key_part)
    }
}

fn extract_openapi_json_headings(content: &str) -> Vec<SharedDocHeading> {
    let lines: Vec<&str> = content.lines().collect();
    if lines.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut depth: i32 = 0;
    let mut section: Option<(&'static str, i32)> = None;
    let mut in_components_depth: Option<i32> = None;
    let mut active_entry: Option<(String, usize, i32)> = None;
    let mut pending_section: Option<&'static str> = None;
    let mut pending_entry: Option<String> = None;

    for (idx, line) in lines.iter().enumerate() {
        let trimmed = line.trim();
        let mut in_str = false;
        let mut escape = false;
        let mut first_key: Option<String> = None;
        let line_start_depth = depth;

        if trimmed.starts_with('"') {
            let mut key_end = None;
            let bytes = trimmed.as_bytes();
            let mut i = 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' {
                    i += 2;
                    continue;
                }
                if bytes[i] == b'"' {
                    key_end = Some(i);
                    break;
                }
                i += 1;
            }
            if let Some(end) = key_end {
                let after = trimmed[end + 1..].trim_start();
                if after.starts_with(':') {
                    first_key = Some(trimmed[1..end].to_string());
                }
            }
        }

        if let Some(ref k) = first_key {
            if line_start_depth == 1 && k == "paths" {
                pending_section = Some("path");
            } else if line_start_depth == 1 && k == "components" {
                if trimmed.contains('{') {
                    in_components_depth = Some(line_start_depth + 1);
                } else {
                    pending_section = Some("components");
                }
            } else if in_components_depth == Some(line_start_depth) && k == "schemas" {
                pending_section = Some("schema");
            } else if let Some((kind, sec_depth)) = section
                && line_start_depth == sec_depth
                && active_entry.is_none()
            {
                let valid = if kind == "path" {
                    k.starts_with('/')
                } else {
                    true
                };
                if valid {
                    pending_entry = Some(format!("{kind} {k}"));
                }
            }
        }

        for ch in trimmed.chars() {
            if in_str {
                if escape {
                    escape = false;
                } else if ch == '\\' {
                    escape = true;
                } else if ch == '"' {
                    in_str = false;
                }
                continue;
            }
            match ch {
                '"' => in_str = true,
                '{' => {
                    depth += 1;
                    if let Some(ps) = pending_section.take() {
                        if ps == "components" {
                            in_components_depth = Some(depth);
                        } else {
                            section = Some((ps, depth));
                        }
                    } else if let Some(title) = pending_entry.take() {
                        active_entry = Some((clip_heading_title(&title, 80), idx, depth));
                    }
                }
                '}' => {
                    if let Some((ref title, start_idx, entry_depth)) = active_entry
                        && depth == entry_depth
                    {
                        push_bounded_heading(&mut out, &lines, 2, title.clone(), start_idx, idx);
                        active_entry = None;
                    }
                    if let Some((_, sec_depth)) = section
                        && depth == sec_depth
                    {
                        section = None;
                    }
                    if in_components_depth == Some(depth) {
                        in_components_depth = None;
                    }
                    depth = (depth - 1).max(0);
                }
                _ => {}
            }
        }
        if out.len() >= 64 {
            break;
        }
    }
    out
}

/// Extracts deterministic OpenAPI route (`paths`) and schema (`components.schemas`) entries
/// with 1-based line ranges and 12-hex SHA-256 content hashes from YAML or JSON documents.
pub fn extract_openapi_headings(content: &str) -> Vec<SharedDocHeading> {
    if content.trim_start().starts_with('{') {
        return extract_openapi_json_headings(content);
    }
    let lines: Vec<&str> = content.lines().collect();
    if lines.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum YamlSection {
        None,
        Paths,
        Components,
        Schemas,
    }
    let mut sec = YamlSection::None;
    let mut sec_child_indent: Option<usize> = None;
    let mut components_child_indent: Option<usize> = None;
    let mut schemas_indent: Option<usize> = None;
    let mut cur_entry: Option<(String, usize, usize)> = None;

    for (idx, line) in lines.iter().enumerate() {
        let trimmed_start = line.trim_start();
        if trimmed_start.is_empty() || trimmed_start.starts_with('#') {
            continue;
        }
        let indent = line.len() - trimmed_start.len();

        if let Some((ref title, start_idx, entry_indent)) = cur_entry
            && indent <= entry_indent
        {
            let end_idx = idx.saturating_sub(1).max(start_idx);
            push_bounded_heading(&mut out, &lines, 2, title.clone(), start_idx, end_idx);
            cur_entry = None;
        }

        if indent == 0 {
            sec_child_indent = None;
            components_child_indent = None;
            schemas_indent = None;
            sec = match strip_yaml_key(trimmed_start) {
                Some("paths") => YamlSection::Paths,
                Some("components") => YamlSection::Components,
                _ => YamlSection::None,
            };
            continue;
        }

        if sec == YamlSection::Schemas
            && let Some(s_indent) = schemas_indent
            && indent <= s_indent
        {
            sec = YamlSection::Components;
            sec_child_indent = None;
            schemas_indent = None;
        }

        let Some(key) = strip_yaml_key(trimmed_start) else {
            continue;
        };

        match sec {
            YamlSection::Components => {
                let target_indent = *components_child_indent.get_or_insert(indent);
                if indent == target_indent && key == "schemas" {
                    sec = YamlSection::Schemas;
                    schemas_indent = Some(indent);
                    sec_child_indent = None;
                }
            }
            YamlSection::Paths => {
                let target_indent = *sec_child_indent.get_or_insert(indent);
                if indent == target_indent && key.starts_with('/') {
                    let title = clip_heading_title(&format!("path {key}"), 80);
                    cur_entry = Some((title, idx, indent));
                }
            }
            YamlSection::Schemas => {
                let target_indent = *sec_child_indent.get_or_insert(indent);
                if indent == target_indent {
                    let title = clip_heading_title(&format!("schema {key}"), 80);
                    cur_entry = Some((title, idx, indent));
                }
            }
            YamlSection::None => {}
        }
        if out.len() >= 64 {
            break;
        }
    }

    if let Some((title, start_idx, _)) = cur_entry
        && out.len() < 64
    {
        push_bounded_heading(&mut out, &lines, 2, title, start_idx, lines.len() - 1);
    }
    out
}

fn try_parse_proto_decl(buf: &str, line_idx: usize) -> Option<(u8, String, usize)> {
    let mut parts = buf.split_whitespace();
    let kw = parts.next()?;
    let raw_name = parts.next()?;
    let level = match kw {
        "service" => 1u8,
        "message" | "enum" => 2u8,
        _ => return None,
    };
    let name: String = raw_name
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    if name.is_empty() {
        return None;
    }
    Some((
        level,
        clip_heading_title(&format!("{kw} {name}"), 80),
        line_idx,
    ))
}

/// Extracts top-level Protocol Buffers `service`, `message`, and `enum` declarations with
/// 1-based line ranges and 12-hex SHA-256 content hashes (single-pass char-level lexer that
/// ignores `//` and `/* ... */` comments outside quoted strings and preserves UTF-8).
pub fn extract_proto_headings(content: &str) -> Vec<SharedDocHeading> {
    let lines: Vec<&str> = content.lines().collect();
    if lines.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut depth: i32 = 0;
    let mut in_block_comment = false;
    let mut pending: Option<(u8, String, usize)> = None;
    let mut active: Option<(u8, String, usize, i32)> = None;

    for (idx, line) in lines.iter().enumerate() {
        let mut in_str: Option<char> = None;
        let mut escape = false;
        let mut token_buf = String::new();
        let mut chars = line.chars().peekable();

        while let Some(ch) = chars.next() {
            if in_block_comment {
                if ch == '*' && chars.peek() == Some(&'/') {
                    chars.next();
                    in_block_comment = false;
                    if depth == 0 && active.is_none() && pending.is_none() {
                        token_buf.push(' ');
                    }
                }
                continue;
            }
            if let Some(q) = in_str {
                if escape {
                    escape = false;
                } else if ch == '\\' {
                    escape = true;
                } else if ch == q {
                    in_str = None;
                }
                continue;
            }
            match ch {
                '/' if chars.peek() == Some(&'/') => break,
                '/' if chars.peek() == Some(&'*') => {
                    chars.next();
                    in_block_comment = true;
                    if depth == 0 && active.is_none() && pending.is_none() {
                        token_buf.push(' ');
                    }
                }
                '"' | '\'' => {
                    in_str = Some(ch);
                }
                '{' => {
                    if depth == 0 && active.is_none() && pending.is_none() {
                        pending = try_parse_proto_decl(&token_buf, idx);
                    }
                    token_buf.clear();
                    depth += 1;
                    if let Some((lvl, title, start_idx)) = pending.take() {
                        active = Some((lvl, title, start_idx, depth));
                    }
                }
                '}' => {
                    token_buf.clear();
                    if let Some((lvl, ref title, start_idx, active_depth)) = active
                        && depth == active_depth
                    {
                        push_bounded_heading(&mut out, &lines, lvl, title.clone(), start_idx, idx);
                        active = None;
                        if out.len() >= 64 {
                            return out;
                        }
                    }
                    depth = (depth - 1).max(0);
                }
                ';' => {
                    if depth == 0 {
                        token_buf.clear();
                        pending = None;
                    }
                }
                _ => {
                    if depth == 0 && active.is_none() && pending.is_none() {
                        token_buf.push(ch);
                    }
                }
            }
        }
        if depth == 0 && active.is_none() && pending.is_none() && !token_buf.trim().is_empty() {
            pending = try_parse_proto_decl(&token_buf, idx);
        }
    }
    out
}

/// Dispatches deterministic heading/section extraction for Markdown/text, OpenAPI (YAML/JSON),
/// and Protocol Buffers files.
pub fn extract_structured_doc_headings(rel_path: &str, content: &str) -> Vec<SharedDocHeading> {
    let lower = rel_path.to_ascii_lowercase();
    if lower.ends_with(".md")
        || lower.ends_with(".markdown")
        || lower.ends_with(".txt")
        || lower.ends_with(".rst")
    {
        return extract_markdown_headings(content);
    }
    if lower.ends_with(".proto") {
        return extract_proto_headings(content);
    }
    if lower.ends_with(".yaml") || lower.ends_with(".yml") || lower.ends_with(".json") {
        let head_len = content
            .char_indices()
            .nth(2048)
            .map(|(i, _)| i)
            .unwrap_or(content.len());
        let head_low = content[..head_len].to_ascii_lowercase();
        if lower.contains("openapi")
            || lower.contains("swagger")
            || head_low.contains("openapi:")
            || head_low.contains("\"openapi\"")
            || head_low.contains("swagger:")
            || head_low.contains("\"swagger\"")
        {
            return extract_openapi_headings(content);
        }
    }
    Vec::new()
}

/// Computes deterministic changed/new heading descriptions between two snapshots (capped at 4).
pub fn compute_changed_heading_sections(
    prev_headings: &[SharedDocHeading],
    next_headings: &[SharedDocHeading],
) -> Vec<String> {
    let mut prev_map = std::collections::BTreeMap::new();
    for h in prev_headings {
        prev_map.insert((h.level, h.title.as_str()), h.content_hash.as_str());
    }
    let mut changed = Vec::new();
    for h in next_headings {
        match prev_map.get(&(h.level, h.title.as_str())) {
            None => {
                changed.push(format!("+{} (L{}-L{})", h.title, h.start_line, h.end_line));
            }
            Some(&old_hash) if old_hash != h.content_hash => {
                changed.push(format!("{} (L{}-L{})", h.title, h.start_line, h.end_line));
            }
            Some(_) => {}
        }
        if changed.len() >= 4 {
            break;
        }
    }
    changed
}

const BLACKLISTED_EXPORT_ROOTS: &[&str] = &[
    ".git",
    ".taskflow",
    "drafts",
    "subsessions",
    "outcomes",
    "tmp",
    "runtime",
];

/// Visibility scope for a centralized `SharedKnowledgePack` (Track 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum KnowledgeVisibility {
    #[default]
    OwnerGroup,
    ExplicitWorkspaces,
    AllWorkspaces,
}

impl KnowledgeVisibility {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OwnerGroup => "OWNER_GROUP",
            Self::ExplicitWorkspaces => "EXPLICIT_WORKSPACES",
            Self::AllWorkspaces => "ALL_WORKSPACES",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "OWNER_GROUP" => Some(Self::OwnerGroup),
            "EXPLICIT_WORKSPACES" => Some(Self::ExplicitWorkspaces),
            "ALL_WORKSPACES" => Some(Self::AllWorkspaces),
            _ => None,
        }
    }
}

/// Single UTF-8 document entry inside a `SharedKnowledgePack` (`<= 128 KiB`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedKnowledgeEntry {
    pub path: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub content_markdown: String,
    #[serde(default)]
    pub content_sha256: String,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedKnowledgeEntryInput {
    pub path: String,
    #[serde(default)]
    pub title: String,
    pub content_markdown: String,
}

/// Track 1: Centralized cross-workspace shared knowledge pack (stored in Control SQLite).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedKnowledgePack {
    pub pack_id: String,
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub visibility: KnowledgeVisibility,
    #[serde(default)]
    pub allowed_workspace_ids: Vec<String>,
    #[serde(default)]
    pub revision: i64,
    #[serde(default)]
    pub entries: Vec<SharedKnowledgeEntry>,
    #[serde(default)]
    pub bound_workspace_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_metadata: Option<crate::SharedPackOriginMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_attach_rules: Option<crate::governance::AutoAttachRules>,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedKnowledgePackRevision {
    pub pack_id: String,
    pub revision: i64,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub visibility: KnowledgeVisibility,
    #[serde(default)]
    pub allowed_workspace_ids: Vec<String>,
    #[serde(default)]
    pub entries: Vec<SharedKnowledgeEntry>,
    #[serde(default)]
    pub content_digest: String,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedKnowledgePackReference {
    pub workspace_id: String,
    #[serde(default)]
    pub workspace_name: String,
    pub binding_id: String,
    pub alias: String,
    #[serde(default)]
    pub version_mode: SharedVersionMode,
    #[serde(default)]
    pub pinned_revision: Option<i64>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateSharedKnowledgePackRequest {
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub owner_group: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub visibility: KnowledgeVisibility,
    #[serde(default)]
    pub allowed_workspace_ids: Vec<String>,
    #[serde(default)]
    pub entries: Vec<SharedKnowledgeEntryInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_metadata: Option<crate::SharedPackOriginMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_attach_rules: Option<crate::governance::AutoAttachRules>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct UpdateSharedKnowledgePackRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub owner_group: Option<String>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub visibility: Option<KnowledgeVisibility>,
    #[serde(default)]
    pub allowed_workspace_ids: Option<Vec<String>>,
    #[serde(default)]
    pub entries: Option<Vec<SharedKnowledgeEntryInput>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_metadata: Option<crate::SharedPackOriginMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_attach_rules: Option<crate::governance::AutoAttachRules>,
    #[serde(default)]
    pub clear_auto_attach_rules: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedKnowledgePackMutationResponse {
    pub pack: SharedKnowledgePack,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    #[serde(default)]
    pub dispatched_count: usize,
    #[serde(default)]
    pub pending_sync_count: usize,
    #[serde(default)]
    pub skipped_quota_workspace_ids: Vec<String>,
}

/// Visibility scope for an upstream workspace's opt-in context export (Track 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceExportVisibility {
    #[default]
    Disabled,
    OwnerGroup,
    ExplicitWorkspaces,
}

impl WorkspaceExportVisibility {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Disabled => "DISABLED",
            Self::OwnerGroup => "OWNER_GROUP",
            Self::ExplicitWorkspaces => "EXPLICIT_WORKSPACES",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "DISABLED" => Some(Self::Disabled),
            "OWNER_GROUP" => Some(Self::OwnerGroup),
            "EXPLICIT_WORKSPACES" => Some(Self::ExplicitWorkspaces),
            _ => None,
        }
    }
}

fn default_summary_max_entries() -> u32 {
    DEFAULT_EXPORT_SUMMARY_ENTRIES
}

/// Track 2: Producer workspace opt-in export whitelist policy (default disabled).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceContextExportPolicy {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub visibility: WorkspaceExportVisibility,
    #[serde(default)]
    pub allowed_consumer_workspace_ids: Vec<String>,
    #[serde(default)]
    pub export_globs: Vec<String>,
    #[serde(default)]
    pub exclude_globs: Vec<String>,
    #[serde(default)]
    pub include_delivery_summary: bool,
    #[serde(default = "default_summary_max_entries")]
    pub summary_max_entries: u32,
    #[serde(default)]
    pub export_revision: i64,
    #[serde(default)]
    pub last_content_digest: Option<String>,
    #[serde(default)]
    pub files_export_revision: i64,
    #[serde(default)]
    pub last_files_content_digest: Option<String>,
    #[serde(default)]
    pub data_repo_exports: Vec<DataRepoExportRule>,
    #[serde(default)]
    pub data_export_revision: i64,
    #[serde(default)]
    pub last_data_content_digest: Option<String>,
    #[serde(default)]
    pub data_export_snapshots: Vec<DataRepoExportSnapshot>,
}

impl Default for WorkspaceContextExportPolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            visibility: WorkspaceExportVisibility::Disabled,
            allowed_consumer_workspace_ids: Vec::new(),
            export_globs: Vec::new(),
            exclude_globs: Vec::new(),
            include_delivery_summary: false,
            summary_max_entries: DEFAULT_EXPORT_SUMMARY_ENTRIES,
            export_revision: 0,
            last_content_digest: None,
            files_export_revision: 0,
            last_files_content_digest: None,
            data_repo_exports: Vec::new(),
            data_export_revision: 0,
            last_data_content_digest: None,
            data_export_snapshots: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct UpdateWorkspaceContextExportRequest {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub visibility: WorkspaceExportVisibility,
    #[serde(default)]
    pub allowed_consumer_workspace_ids: Vec<String>,
    #[serde(default)]
    pub export_globs: Vec<String>,
    #[serde(default)]
    pub exclude_globs: Vec<String>,
    #[serde(default)]
    pub include_delivery_summary: bool,
    #[serde(default = "default_summary_max_entries")]
    pub summary_max_entries: u32,
    #[serde(default)]
    pub data_repo_exports: Vec<DataRepoExportRule>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateWorkspaceContextExportResponse {
    pub workspace_id: String,
    pub policy: WorkspaceContextExportPolicy,
    #[serde(default)]
    pub affected_consumer_workspace_ids: Vec<String>,
    #[serde(default)]
    pub revoked_consumer_workspace_ids: Vec<String>,
    #[serde(default)]
    pub dispatched_count: usize,
    #[serde(default)]
    pub pending_sync_count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SharedVersionMode {
    #[default]
    FollowLatest,
    PinnedRevision,
    PinnedCommit,
}

impl SharedVersionMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::FollowLatest => "FOLLOW_LATEST",
            Self::PinnedRevision => "PINNED_REVISION",
            Self::PinnedCommit => "PINNED_COMMIT",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "FOLLOW_LATEST" => Some(Self::FollowLatest),
            "PINNED_REVISION" => Some(Self::PinnedRevision),
            "PINNED_COMMIT" => Some(Self::PinnedCommit),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SharedContextBindingSource {
    KnowledgePack {
        pack_id: String,
        #[serde(default)]
        version_mode: SharedVersionMode,
        #[serde(default)]
        pinned_revision: Option<i64>,
    },
    WorkspaceExport {
        source_workspace_id: String,
        #[serde(default)]
        version_mode: SharedVersionMode,
        #[serde(default)]
        pinned_commit_sha: Option<String>,
        #[serde(default)]
        selected_paths: Vec<String>,
        #[serde(default)]
        include_delivery_summary: bool,
    },
}

impl SharedContextBindingSource {
    pub fn source_kind_str(&self) -> &'static str {
        match self {
            Self::KnowledgePack { .. } => "KNOWLEDGE_PACK",
            Self::WorkspaceExport { .. } => "WORKSPACE_EXPORT",
        }
    }

    pub fn source_ref_id(&self) -> &str {
        match self {
            Self::KnowledgePack { pack_id, .. } => pack_id.as_str(),
            Self::WorkspaceExport {
                source_workspace_id,
                ..
            } => source_workspace_id.as_str(),
        }
    }

    pub fn version_mode(&self) -> SharedVersionMode {
        match self {
            Self::KnowledgePack { version_mode, .. }
            | Self::WorkspaceExport { version_mode, .. } => *version_mode,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceSharedContextBinding {
    pub binding_id: String,
    pub workspace_id: String,
    pub alias: String,
    pub source: SharedContextBindingSource,
    #[serde(default)]
    pub match_keywords: Vec<String>,
    #[serde(default)]
    pub sort_order: i32,
    #[serde(default)]
    pub read_only_notice: Option<String>,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceSharedContextBindingInput {
    pub alias: String,
    pub source: SharedContextBindingSource,
    #[serde(default)]
    pub match_keywords: Vec<String>,
    #[serde(default)]
    pub sort_order: i32,
    #[serde(default)]
    pub read_only_notice: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PutWorkspaceSharedContextBindingsRequest {
    #[serde(default)]
    pub bindings: Vec<WorkspaceSharedContextBindingInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutWorkspaceSharedContextBindingsResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub bindings: Vec<WorkspaceSharedContextBinding>,
    #[serde(default)]
    pub shared_context_digest: Option<String>,
    #[serde(default)]
    pub node_synced_shared_context_digest: Option<String>,
    #[serde(default)]
    pub pending_sync: bool,
    #[serde(default)]
    pub dispatched_count: usize,
    #[serde(default)]
    pub pending_sync_count: usize,
    #[serde(default)]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoverSharedKnowledgePackItem {
    pub pack_id: String,
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub visibility: KnowledgeVisibility,
    #[serde(default)]
    pub revision: i64,
    #[serde(default)]
    pub entry_paths: Vec<String>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoverWorkspaceExportItem {
    pub workspace_id: String,
    #[serde(default)]
    pub workspace_name: String,
    #[serde(default)]
    pub owner_group: String,
    #[serde(default)]
    pub visibility: WorkspaceExportVisibility,
    #[serde(default)]
    pub export_globs: Vec<String>,
    #[serde(default)]
    pub include_delivery_summary: bool,
    #[serde(default)]
    pub export_revision: i64,
    #[serde(default)]
    pub files_export_revision: i64,
    #[serde(default)]
    pub exclude_globs: Vec<String>,
    #[serde(default)]
    pub head_commit_sha: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct DiscoverSharedContextResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub packs: Vec<DiscoverSharedKnowledgePackItem>,
    #[serde(default)]
    pub workspace_exports: Vec<DiscoverWorkspaceExportItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedSharedContextFileSummary {
    pub rel_path: String,
    #[serde(default)]
    pub source_label: String,
    #[serde(default)]
    pub sha256: String,
    #[serde(default)]
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedContextBindingStatus {
    #[serde(default)]
    pub binding_id: String,
    pub alias: String,
    #[serde(default)]
    pub source_kind: String,
    #[serde(default)]
    pub source_ref_id: String,
    #[serde(default)]
    pub source_label: String,
    #[serde(default)]
    pub version_mode: SharedVersionMode,
    #[serde(default)]
    pub resolved_version: Option<String>,
    #[serde(default)]
    pub latest_version: Option<String>,
    #[serde(default)]
    pub upstream_newer_available: bool,
    #[serde(default)]
    pub authorized: bool,
    #[serde(default)]
    pub file_count: usize,
    #[serde(default)]
    pub total_bytes: u64,
    #[serde(default)]
    pub redaction_hits: usize,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub files: Vec<ResolvedSharedContextFileSummary>,
    #[serde(default)]
    pub recent_hit_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_hit_at: Option<String>,
    #[serde(default)]
    pub sync_health: SharedBindingSyncHealth,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_detail: Option<String>,
    #[serde(default)]
    pub materialization_mode: SharedMaterializationMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pointer_mount_path: Option<String>,
    #[serde(default)]
    pub zero_hit_streak: u32,
    #[serde(default)]
    pub is_cold: bool,
    #[serde(default)]
    pub auto_sync_enabled: bool,
    #[serde(default)]
    pub section_hints: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PreviewWorkspaceSharedContextRequest {
    #[serde(default)]
    pub bindings: Option<Vec<WorkspaceSharedContextBindingInput>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PreviewWorkspaceSharedContextResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub bundle_digest: Option<String>,
    #[serde(default)]
    pub file_count: usize,
    #[serde(default)]
    pub total_bytes: u64,
    #[serde(default)]
    pub total_redaction_hits: usize,
    #[serde(default)]
    pub upstream_newer_available: bool,
    #[serde(default)]
    pub upstream_updates: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub conflicts: Vec<String>,
    #[serde(default)]
    pub bindings: Vec<SharedContextBindingStatus>,
    #[serde(default)]
    pub files: Vec<ResolvedSharedContextFileSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceSharedContextView {
    pub workspace_id: String,
    #[serde(default)]
    pub shared_context_digest: Option<String>,
    #[serde(default)]
    pub node_synced_shared_context_digest: Option<String>,
    #[serde(default)]
    pub pending_sync: bool,
    #[serde(default)]
    pub upstream_newer_available: bool,
    #[serde(default)]
    pub upstream_updates: Vec<String>,
    #[serde(default)]
    pub index_markdown: String,
    #[serde(default)]
    pub bindings: Vec<SharedContextBindingStatus>,
    #[serde(default)]
    pub files: Vec<ResolvedSharedContextFileSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SyncWorkspaceSharedContextHttpRequest {
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncWorkspaceSharedContextHttpResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub synced_shared_context_digest: Option<String>,
    #[serde(default)]
    pub materialized_file_count: usize,
    #[serde(default)]
    pub total_bytes: u64,
    #[serde(default)]
    pub dispatched: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SharedContextAnchorEntry {
    pub alias: String,
    #[serde(default)]
    pub source_label: String,
    #[serde(default)]
    pub match_keywords: Vec<String>,
    #[serde(default)]
    pub key_rel_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_version: Option<String>,
    #[serde(default)]
    pub upstream_newer_available: bool,
    #[serde(default)]
    pub sync_health: SharedBindingSyncHealth,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_warning: Option<String>,
    #[serde(default)]
    pub materialization_mode: SharedMaterializationMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pointer_mount_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedSharedContextFile {
    pub rel_path: String,
    #[serde(default)]
    pub source_label: String,
    #[serde(default)]
    pub sha256: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default)]
    pub content: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ResolvedSharedContextPayload {
    #[serde(default)]
    pub bundle_digest: Option<String>,
    #[serde(default)]
    pub index_markdown: String,
    #[serde(default)]
    pub files: Vec<ResolvedSharedContextFile>,
    #[serde(default)]
    pub anchor_hints: Vec<String>,
    #[serde(default)]
    pub anchor_entries: Vec<SharedContextAnchorEntry>,
    #[serde(default)]
    pub upstream_updates: Vec<String>,
    #[serde(default)]
    pub sync_warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contract_pointers: Vec<ContractPointerEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncWorkspaceSharedContextRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub epoch: i64,
    pub instance_token: String,
    #[serde(default)]
    pub payload: ResolvedSharedContextPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncWorkspaceSharedContextResponse {
    pub workspace_id: String,
    #[serde(default)]
    pub synced_shared_context_digest: Option<String>,
    #[serde(default)]
    pub materialized_file_count: usize,
    #[serde(default)]
    pub total_bytes: u64,
}

fn validate_lower_identifier(raw: &str, label: &str) -> TaskFlowResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} must be 1..=64 characters"
        )));
    }
    let bytes = trimmed.as_bytes();
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' must start with [a-z0-9]"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' may only contain [a-z0-9_-]"
        )));
    }
    Ok(trimmed.to_string())
}

pub fn validate_shared_slug(slug: &str) -> TaskFlowResult<String> {
    validate_lower_identifier(slug, "knowledge pack slug")
}

pub fn validate_shared_alias(alias: &str) -> TaskFlowResult<String> {
    validate_lower_identifier(alias, "shared context alias")
}

pub fn validate_and_normalize_match_keywords(keywords: &[String]) -> TaskFlowResult<Vec<String>> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    for raw in keywords {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.chars().any(char::is_control) {
            return Err(TaskFlowError::InvalidRequest(
                "match_keywords must not contain control characters".into(),
            ));
        }
        let key = trimmed.to_ascii_lowercase();
        if seen.insert(key) {
            out.push(trimmed.to_string());
        }
    }
    if out.len() > MAX_SHARED_MATCH_KEYWORDS {
        return Err(TaskFlowError::InvalidRequest(format!(
            "match_keywords exceeds limit ({MAX_SHARED_MATCH_KEYWORDS})"
        )));
    }
    Ok(out)
}

pub fn validate_shared_text_bytes(bytes: &[u8], label: &str) -> TaskFlowResult<()> {
    if bytes.len() > MAX_SHARED_DOC_BYTES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} exceeds max document size ({} > {MAX_SHARED_DOC_BYTES} bytes)",
            bytes.len()
        )));
    }
    if bytes.contains(&0) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} contains NUL bytes (binary content rejected)"
        )));
    }
    std::str::from_utf8(bytes).map_err(|_| {
        TaskFlowError::InvalidRequest(format!(
            "{label} is not valid UTF-8 text (binary content rejected)"
        ))
    })?;
    Ok(())
}

pub fn normalize_and_validate_shared_entry_path(raw: &str) -> TaskFlowResult<String> {
    let replaced = raw.trim().replace('\\', "/");
    let trimmed = replaced.strip_prefix("./").unwrap_or(&replaced);
    if trimmed.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "shared entry path cannot be empty".into(),
        ));
    }
    if trimmed.len() > 240 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "shared entry path '{trimmed}' exceeds 240 chars"
        )));
    }
    if trimmed.starts_with('/')
        || trimmed.contains(':')
        || trimmed.contains('\0')
        || trimmed.chars().any(char::is_control)
        || raw.contains('\\')
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid shared entry path '{raw}'"
        )));
    }
    let mut parts = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." || seg.starts_with('.') {
            return Err(TaskFlowError::InvalidRequest(format!(
                "unsafe segment in shared entry path '{raw}'"
            )));
        }
        parts.push(seg);
    }
    let normalized = parts.join("/");
    let lower = normalized.to_ascii_lowercase();
    if lower == SHARED_INDEX_FILENAME || lower == SHARED_SUMMARY_FILENAME {
        return Err(TaskFlowError::InvalidRequest(format!(
            "shared entry path '{normalized}' is reserved"
        )));
    }
    Ok(normalized)
}

/// Strict validator for files materialized under `$TASKFLOW_TMP_DIR/runtime/shared/`.
pub fn validate_shared_materialization_rel_path(raw: &str) -> TaskFlowResult<String> {
    if raw.contains('\\')
        || raw.contains('\0')
        || raw.contains(':')
        || raw.chars().any(char::is_control)
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid materialized shared path '{raw}'"
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 320 || trimmed.starts_with('/') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid materialized shared path '{raw}'"
        )));
    }
    let mut parts = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." || seg.starts_with('.') {
            return Err(TaskFlowError::InvalidRequest(format!(
                "unsafe segment in materialized shared path '{raw}'"
            )));
        }
        parts.push(seg);
    }
    let normalized = parts.join("/");
    if normalized.eq_ignore_ascii_case(SHARED_INDEX_FILENAME) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "materialized shared path '{normalized}' collides with reserved index file"
        )));
    }
    Ok(normalized)
}

pub fn validate_pinned_commit_sha(raw: &str) -> TaskFlowResult<String> {
    let trimmed = raw.trim();
    if trimmed.len() != 40 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid pinned_commit_sha '{raw}' (expected 40-char hex SHA-1)"
        )));
    }
    Ok(trimmed.to_ascii_lowercase())
}

fn is_blacklisted_root(first_seg: &str) -> bool {
    let lower = first_seg.to_ascii_lowercase();
    BLACKLISTED_EXPORT_ROOTS.contains(&lower.as_str())
}

/// Validates Track 2 export whitelist glob patterns (only `README.md`, `artifacts/**`, `docs/**`).
pub fn validate_export_glob(raw: &str) -> TaskFlowResult<String> {
    if raw.contains('\0') || raw.contains(':') || raw.chars().any(char::is_control) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid export glob '{raw}'"
        )));
    }
    let replaced = raw.trim().replace('\\', "/");
    let norm = replaced.strip_prefix("./").unwrap_or(&replaced);
    if norm.is_empty() || norm.starts_with('/') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "export glob '{raw}' must be a non-empty relative path"
        )));
    }
    let segments: Vec<&str> = norm.split('/').collect();
    if segments
        .iter()
        .any(|s| s.is_empty() || *s == "." || *s == "..")
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "export glob '{raw}' contains unsafe path segments"
        )));
    }
    if is_blacklisted_root(segments[0]) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "export glob '{raw}' targets forbidden internal directory '{}'",
            segments[0]
        )));
    }
    let allowed = norm == "README.md"
        || (segments.len() >= 2 && (segments[0] == "artifacts" || segments[0] == "docs"));
    if !allowed {
        return Err(TaskFlowError::InvalidRequest(format!(
            "export glob '{raw}' must be 'README.md' or under 'artifacts/' or 'docs/'"
        )));
    }
    GlobBuilder::new(norm)
        .literal_separator(true)
        .build()
        .map_err(|e| TaskFlowError::InvalidRequest(format!("invalid export glob '{raw}': {e}")))?;
    Ok(norm.to_string())
}

/// Strict exportable path guard: rejects internal dirs, traversal, hidden roots, and non-whitelist paths.
pub fn is_exportable_workspace_path(rel_path: &str) -> bool {
    if rel_path.contains('\0')
        || rel_path.contains(':')
        || rel_path.contains('\\')
        || rel_path.chars().any(char::is_control)
    {
        return false;
    }
    let trimmed = rel_path.trim();
    if trimmed.is_empty() || trimmed.starts_with('/') {
        return false;
    }
    let segments: Vec<&str> = trimmed.split('/').collect();
    if segments
        .iter()
        .any(|s| s.is_empty() || *s == "." || *s == ".." || s.starts_with('.'))
    {
        return false;
    }
    if is_blacklisted_root(segments[0]) {
        return false;
    }
    if trimmed == "README.md" {
        return true;
    }
    segments.len() >= 2 && (segments[0] == "artifacts" || segments[0] == "docs")
}

/// Returns `true` iff `rel_path` passes the hard exportable whitelist AND matches any glob in `export_globs`.
pub fn matches_export_globs(rel_path: &str, export_globs: &[String]) -> bool {
    if export_globs.is_empty() || !is_exportable_workspace_path(rel_path) {
        return false;
    }
    let mut builder = GlobSetBuilder::new();
    let mut added = false;
    for raw_glob in export_globs {
        let Ok(clean_glob) = validate_export_glob(raw_glob) else {
            continue;
        };
        if let Ok(glob) = GlobBuilder::new(&clean_glob)
            .literal_separator(true)
            .build()
        {
            builder.add(glob);
            added = true;
        }
        // Ensure `dir/**` also matches direct child files like `dir/file.md` across globset versions.
        if let Some(prefix) = clean_glob.strip_suffix("/**")
            && let Ok(direct_glob) = GlobBuilder::new(&format!("{prefix}/*"))
                .literal_separator(true)
                .build()
        {
            builder.add(direct_glob);
            added = true;
        }
    }
    if !added {
        return false;
    }
    builder
        .build()
        .map(|gs| gs.is_match(rel_path.trim()))
        .unwrap_or(false)
}

/// Returns `true` iff `rel_path` matches any valid glob pattern in `exclude_globs`.
pub fn matches_any_export_exclude_glob(rel_path: &str, exclude_globs: &[String]) -> bool {
    if exclude_globs.is_empty() {
        return false;
    }
    let mut builder = GlobSetBuilder::new();
    let mut added = false;
    for raw_glob in exclude_globs {
        let Ok(clean_glob) = validate_export_glob(raw_glob) else {
            continue;
        };
        if let Ok(glob) = GlobBuilder::new(&clean_glob)
            .literal_separator(true)
            .build()
        {
            builder.add(glob);
            added = true;
        }
        if let Some(prefix) = clean_glob.strip_suffix("/**")
            && let Ok(direct_glob) = GlobBuilder::new(&format!("{prefix}/*"))
                .literal_separator(true)
                .build()
        {
            builder.add(direct_glob);
            added = true;
        }
    }
    if !added {
        return false;
    }
    builder
        .build()
        .map(|gs| gs.is_match(rel_path.trim()))
        .unwrap_or(false)
}

/// Returns `true` iff `rel_path` matches `export_globs` and is not excluded by `exclude_globs`.
pub fn matches_export_policy_path(
    rel_path: &str,
    export_globs: &[String],
    exclude_globs: &[String],
) -> bool {
    matches_export_globs(rel_path, export_globs)
        && !matches_any_export_exclude_glob(rel_path, exclude_globs)
}

const BLACKLISTED_DATA_REPO_EXPORT_DIRS: &[&str] =
    &[".git", ".taskflow", "node_modules", "target", "vendor"];

/// Validates Track 2 `$DATA` repository export globs (allows contract paths like `openapi.yaml`,
/// `proto/*.proto`, `docs/**/*.md`, `**/*.md` while blocking hidden/internal/vendor/traversal paths).
pub fn validate_data_repo_export_glob(raw: &str) -> TaskFlowResult<String> {
    if raw.contains('\0') || raw.contains(':') || raw.chars().any(char::is_control) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "invalid data repo export glob '{raw}'"
        )));
    }
    let replaced = raw.trim().replace('\\', "/");
    let norm = replaced.strip_prefix("./").unwrap_or(&replaced);
    if norm.is_empty() || norm.starts_with('/') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "data repo export glob '{raw}' must be a non-empty relative path"
        )));
    }
    let segments: Vec<&str> = norm.split('/').collect();
    if segments
        .iter()
        .any(|s| s.is_empty() || *s == "." || *s == ".." || s.starts_with('.'))
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "data repo export glob '{raw}' contains unsafe or hidden path segments"
        )));
    }
    if segments.iter().any(|s| {
        let lower = s.to_ascii_lowercase();
        BLACKLISTED_DATA_REPO_EXPORT_DIRS.contains(&lower.as_str())
    }) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "data repo export glob '{raw}' targets forbidden directory"
        )));
    }
    GlobBuilder::new(norm)
        .literal_separator(true)
        .build()
        .map_err(|e| {
            TaskFlowError::InvalidRequest(format!("invalid data repo export glob '{raw}': {e}"))
        })?;
    Ok(norm.to_string())
}

/// Strict exportable path guard for writable `$DATA` repositories.
pub fn is_exportable_data_repo_path(rel_path: &str) -> bool {
    if rel_path.contains('\0')
        || rel_path.contains(':')
        || rel_path.contains('\\')
        || rel_path.chars().any(char::is_control)
    {
        return false;
    }
    let trimmed = rel_path.trim();
    if trimmed.is_empty() || trimmed.starts_with('/') {
        return false;
    }
    let segments: Vec<&str> = trimmed.split('/').collect();
    if segments
        .iter()
        .any(|s| s.is_empty() || *s == "." || *s == ".." || s.starts_with('.'))
    {
        return false;
    }
    !segments.iter().any(|s| {
        let lower = s.to_ascii_lowercase();
        BLACKLISTED_DATA_REPO_EXPORT_DIRS.contains(&lower.as_str())
    })
}

fn compile_data_repo_glob_set(raw_globs: &[String]) -> Option<globset::GlobSet> {
    let mut builder = GlobSetBuilder::new();
    let mut added = false;
    for raw_glob in raw_globs {
        let Ok(clean_glob) = validate_data_repo_export_glob(raw_glob) else {
            continue;
        };
        if let Ok(glob) = GlobBuilder::new(&clean_glob)
            .literal_separator(true)
            .build()
        {
            builder.add(glob);
            added = true;
        }
        if let Some(prefix) = clean_glob.strip_suffix("/**")
            && let Ok(direct_glob) = GlobBuilder::new(&format!("{prefix}/*"))
                .literal_separator(true)
                .build()
        {
            builder.add(direct_glob);
            added = true;
        }
        if let Some(suffix) = clean_glob.strip_prefix("**/")
            && !suffix.is_empty()
            && let Ok(root_glob) = GlobBuilder::new(suffix).literal_separator(true).build()
        {
            builder.add(root_glob);
            added = true;
        }
    }
    if !added {
        return None;
    }
    builder.build().ok()
}

/// Returns `true` iff `rel_path` passes `$DATA` safety guards, matches `export_globs`, and is not
/// excluded by `exclude_globs`.
pub fn matches_data_repo_export_path(
    rel_path: &str,
    export_globs: &[String],
    exclude_globs: &[String],
) -> bool {
    if export_globs.is_empty() || !is_exportable_data_repo_path(rel_path) {
        return false;
    }
    let path = rel_path.trim();
    let Some(inc) = compile_data_repo_glob_set(export_globs) else {
        return false;
    };
    if !inc.is_match(path) {
        return false;
    }
    if let Some(exc) = compile_data_repo_glob_set(exclude_globs)
        && exc.is_match(path)
    {
        return false;
    }
    true
}

pub fn compute_sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Computes deterministic bundle digest strictly from resolved files and `_shared_index.md`.
/// Never include `upstream_updates` or `latest_version` so pinned consumers stay immutable.
pub fn compute_shared_context_bundle_digest(
    files: &[ResolvedSharedContextFile],
    index_markdown: &str,
) -> Option<String> {
    if files.is_empty() && index_markdown.trim().is_empty() {
        return None;
    }
    let mut sorted: Vec<(&str, &str, &str)> = files
        .iter()
        .map(|f| {
            (
                f.rel_path.as_str(),
                f.source_label.as_str(),
                f.sha256.as_str(),
            )
        })
        .collect();
    sorted.sort();
    let mut hasher = Sha256::new();
    hasher.update(b"taskflow-shared-context-v2.13\0");
    for (rel_path, source_label, sha256) in sorted {
        hasher.update(rel_path.as_bytes());
        hasher.update(b"\0");
        hasher.update(source_label.as_bytes());
        hasher.update(b"\0");
        hasher.update(sha256.as_bytes());
        hasher.update(b"\n");
    }
    hasher.update(b"\0INDEX\0");
    hasher.update(index_markdown.as_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    Some(out)
}

pub fn is_pack_visible_to_workspace(
    pack_visibility: KnowledgeVisibility,
    pack_owner_group: &str,
    pack_allowed_ws_ids: &[String],
    consumer_ws_id: &str,
    consumer_owner_group: &str,
) -> bool {
    match pack_visibility {
        KnowledgeVisibility::AllWorkspaces => true,
        KnowledgeVisibility::OwnerGroup => {
            !pack_owner_group.trim().is_empty()
                && pack_owner_group
                    .trim()
                    .eq_ignore_ascii_case(consumer_owner_group.trim())
        }
        KnowledgeVisibility::ExplicitWorkspaces => pack_allowed_ws_ids
            .iter()
            .any(|id| id.trim() == consumer_ws_id.trim()),
    }
}

pub fn is_export_visible_to_workspace(
    enabled: bool,
    visibility: WorkspaceExportVisibility,
    source_ws_id: &str,
    source_owner_group: &str,
    allowed_consumer_ws_ids: &[String],
    consumer_ws_id: &str,
    consumer_owner_group: &str,
) -> bool {
    if !enabled || source_ws_id.trim() == consumer_ws_id.trim() {
        return false;
    }
    match visibility {
        WorkspaceExportVisibility::Disabled => false,
        WorkspaceExportVisibility::OwnerGroup => {
            !source_owner_group.trim().is_empty()
                && source_owner_group
                    .trim()
                    .eq_ignore_ascii_case(consumer_owner_group.trim())
        }
        WorkspaceExportVisibility::ExplicitWorkspaces => allowed_consumer_ws_ids
            .iter()
            .any(|id| id.trim() == consumer_ws_id.trim()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_context_identifiers_and_paths_validate_strictly() {
        assert_eq!(validate_shared_slug("core-adr_1").unwrap(), "core-adr_1");
        assert!(validate_shared_slug("Core-ADR").is_err());
        assert!(validate_shared_slug("-bad").is_err());
        assert!(validate_shared_slug("").is_err());

        assert_eq!(validate_shared_alias("api_spec-v1").unwrap(), "api_spec-v1");
        assert!(validate_shared_alias("bad/alias").is_err());

        assert_eq!(
            normalize_and_validate_shared_entry_path("adr/001-error-codes.md").unwrap(),
            "adr/001-error-codes.md"
        );
        assert!(normalize_and_validate_shared_entry_path("../escape.md").is_err());
        assert!(normalize_and_validate_shared_entry_path("/abs.md").is_err());
        assert!(normalize_and_validate_shared_entry_path("dir\\win.md").is_err());
        assert!(normalize_and_validate_shared_entry_path(".hidden/a.md").is_err());
        assert!(normalize_and_validate_shared_entry_path("_shared_index.md").is_err());
        assert!(normalize_and_validate_shared_entry_path("_summary.md").is_err());

        assert!(validate_shared_text_bytes(b"# Hello\n", "doc").is_ok());
        assert!(validate_shared_text_bytes(b"abc\0def", "doc").is_err());
        assert!(validate_shared_text_bytes(&vec![b'a'; MAX_SHARED_DOC_BYTES + 1], "doc").is_err());

        let kws = validate_and_normalize_match_keywords(&[
            " API ".into(),
            "api".into(),
            "".into(),
            "error".into(),
        ])
        .unwrap();
        assert_eq!(kws, vec!["API", "error"]);
        let too_many: Vec<String> = (0..=MAX_SHARED_MATCH_KEYWORDS)
            .map(|i| format!("kw{i}"))
            .collect();
        assert!(validate_and_normalize_match_keywords(&too_many).is_err());
    }

    #[test]
    fn export_globs_and_paths_enforce_whitelist_and_blacklist() {
        assert_eq!(validate_export_glob("README.md").unwrap(), "README.md");
        assert_eq!(
            validate_export_glob("./artifacts/**/*.md").unwrap(),
            "artifacts/**/*.md"
        );
        assert_eq!(validate_export_glob("docs/**").unwrap(), "docs/**");
        assert!(validate_export_glob("drafts/**").is_err());
        assert!(validate_export_glob(".taskflow/**").is_err());
        assert!(validate_export_glob(".git/**").is_err());
        assert!(validate_export_glob("subsessions/**").is_err());
        assert!(validate_export_glob("outcomes/**").is_err());
        assert!(validate_export_glob("tmp/**").is_err());
        assert!(validate_export_glob("runtime/**").is_err());
        assert!(validate_export_glob("src/main.rs").is_err());
        assert!(validate_export_glob("artifacts/../drafts/a.md").is_err());

        assert!(is_exportable_workspace_path("README.md"));
        assert!(is_exportable_workspace_path("artifacts/api.md"));
        assert!(is_exportable_workspace_path("docs/sub/spec.md"));
        assert!(!is_exportable_workspace_path("drafts/a.md"));
        assert!(!is_exportable_workspace_path(".taskflow/context.json"));
        assert!(!is_exportable_workspace_path("artifacts/.secret.md"));
        assert!(!is_exportable_workspace_path("src/lib.rs"));

        let globs_double_star = vec!["artifacts/**".to_string()];
        assert!(matches_export_globs("artifacts/api.md", &globs_double_star));
        assert!(matches_export_globs(
            "artifacts/sub/api.md",
            &globs_double_star
        ));
        assert!(!matches_export_globs("docs/api.md", &globs_double_star));
        assert!(!matches_export_globs("drafts/api.md", &globs_double_star));

        let globs_single_star = vec!["artifacts/*.md".to_string()];
        assert!(matches_export_globs("artifacts/api.md", &globs_single_star));
        assert!(!matches_export_globs(
            "artifacts/sub/api.md",
            &globs_single_star
        ));
    }

    #[test]
    fn visibility_and_deterministic_digest_work() {
        assert!(is_pack_visible_to_workspace(
            KnowledgeVisibility::AllWorkspaces,
            "core",
            &[],
            "WS-B",
            "other"
        ));
        assert!(is_pack_visible_to_workspace(
            KnowledgeVisibility::OwnerGroup,
            "Core",
            &[],
            "WS-B",
            "core"
        ));
        assert!(!is_pack_visible_to_workspace(
            KnowledgeVisibility::OwnerGroup,
            "core",
            &[],
            "WS-B",
            "frontend"
        ));
        assert!(is_pack_visible_to_workspace(
            KnowledgeVisibility::ExplicitWorkspaces,
            "core",
            &["WS-B".into()],
            "WS-B",
            "frontend"
        ));

        assert!(!is_export_visible_to_workspace(
            false,
            WorkspaceExportVisibility::OwnerGroup,
            "WS-A",
            "core",
            &["WS-B".into()],
            "WS-B",
            "core"
        ));
        assert!(!is_export_visible_to_workspace(
            true,
            WorkspaceExportVisibility::OwnerGroup,
            "WS-A",
            "core",
            &[],
            "WS-A",
            "core"
        ));
        assert!(is_export_visible_to_workspace(
            true,
            WorkspaceExportVisibility::ExplicitWorkspaces,
            "WS-A",
            "core",
            &["WS-B".into()],
            "WS-B",
            "other"
        ));

        assert_eq!(compute_shared_context_bundle_digest(&[], "   "), None);
        let f1 = ResolvedSharedContextFile {
            rel_path: "packs/core/a.md".into(),
            source_label: "pack:core@r1".into(),
            sha256: compute_sha256_hex(b"hello"),
            size_bytes: 5,
            content: "hello".into(),
        };
        let f2 = ResolvedSharedContextFile {
            rel_path: "workspaces/api/api.md".into(),
            source_label: "ws:WS-A@abcdef1".into(),
            sha256: compute_sha256_hex(b"world"),
            size_bytes: 5,
            content: "world".into(),
        };
        let d1 = compute_shared_context_bundle_digest(&[f1.clone(), f2.clone()], "# Index");
        let d2 = compute_shared_context_bundle_digest(&[f2, f1], "# Index");
        assert_eq!(d1, d2);
        assert!(d1.is_some());
    }

    #[test]
    fn shared_context_serde_defaults_backward_compatible() {
        let minimal_payload: ResolvedSharedContextPayload = serde_json::from_str("{}").unwrap();
        assert!(minimal_payload.bundle_digest.is_none());
        assert!(minimal_payload.files.is_empty());
        assert!(minimal_payload.anchor_entries.is_empty());
        assert!(minimal_payload.upstream_updates.is_empty());

        let policy: WorkspaceContextExportPolicy = serde_json::from_str("{}").unwrap();
        assert!(!policy.enabled);
        assert_eq!(policy.visibility, WorkspaceExportVisibility::Disabled);
        assert_eq!(policy.summary_max_entries, DEFAULT_EXPORT_SUMMARY_ENTRIES);

        let src: SharedContextBindingSource =
            serde_json::from_str(r#"{"kind":"KNOWLEDGE_PACK","pack_id":"skp-core"}"#).unwrap();
        assert_eq!(src.version_mode(), SharedVersionMode::FollowLatest);

        let old_anchor: SharedContextAnchorEntry =
            serde_json::from_str(r#"{"alias":"core"}"#).unwrap();
        assert_eq!(old_anchor.sync_health, SharedBindingSyncHealth::Ok);
        assert!(!old_anchor.upstream_newer_available);
        assert!(old_anchor.sync_warning.is_none());
    }

    #[test]
    fn extract_markdown_headings_and_changed_sections_ignore_fences() {
        let doc_v1 = [
            "# Overview",
            "intro",
            "```md",
            "## Not A Heading",
            "```",
            "## Auth",
            "bearer v1",
            "### Scopes",
            "read",
            "## Errors",
            "400 bad request",
        ]
        .join("\n");
        let h1 = extract_markdown_headings(&doc_v1);
        assert_eq!(h1.len(), 4);
        assert_eq!(h1[0].title, "Overview");
        assert_eq!((h1[0].start_line, h1[0].end_line), (1, 11));
        assert_eq!(h1[1].title, "Auth");
        assert_eq!((h1[1].start_line, h1[1].end_line), (6, 9));
        assert_eq!(h1[2].title, "Scopes");
        assert_eq!((h1[2].start_line, h1[2].end_line), (8, 9));
        assert_eq!(h1[3].title, "Errors");
        assert_eq!((h1[3].start_line, h1[3].end_line), (10, 11));

        let doc_v2 = doc_v1.replace("bearer v1", "bearer v2") + "\n## Limits\n100/s";
        let h2 = extract_markdown_headings(&doc_v2);
        let changed = compute_changed_heading_sections(&h1, &h2);
        assert!(changed.iter().any(|s| s.starts_with("Overview (L1-L13)")));
        assert!(changed.iter().any(|s| s.starts_with("Auth (L6-L9)")));
        assert!(changed.iter().any(|s| s.starts_with("+Limits (L12-L13)")));
    }

    #[test]
    fn pinned_commit_sha_requires_exact_40_char_hex_sha1() {
        let valid_upper = "A1B2C3D4E5F60718293A4B5C6D7E8F9012345678";
        let valid_lower = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678";
        assert_eq!(
            validate_pinned_commit_sha(valid_upper).unwrap(),
            valid_lower
        );
        assert_eq!(
            validate_pinned_commit_sha(valid_lower).unwrap(),
            valid_lower
        );
        assert!(validate_pinned_commit_sha("a1b2c3d").is_err());
        assert!(validate_pinned_commit_sha(&"a".repeat(39)).is_err());
        assert!(validate_pinned_commit_sha(&"a".repeat(41)).is_err());
        assert!(validate_pinned_commit_sha(&"a".repeat(64)).is_err());
        assert!(validate_pinned_commit_sha(&format!("{}z", "a".repeat(39))).is_err());
    }

    #[test]
    fn normalize_git_repo_url_for_topology_matches_https_ssh_and_scp() {
        let expected = Some("github.com/muidea/task-flow".to_string());
        assert_eq!(
            normalize_git_repo_url_for_topology(
                "https://user:tok@github.com:443/MuIdea/Task-Flow.git/"
            ),
            expected
        );
        assert_eq!(
            normalize_git_repo_url_for_topology("ssh://git@github.com:22/muidea/task-flow.git"),
            expected
        );
        assert_eq!(
            normalize_git_repo_url_for_topology("git@github.com:MuIdea/task-flow.git"),
            expected
        );
        assert_eq!(
            normalize_git_repo_url_for_topology("http://192.168.1.10:8080/org/svc.git"),
            Some("192.168.1.10:8080/org/svc".to_string())
        );
        assert_eq!(normalize_git_repo_url_for_topology("   "), None);
    }

    #[test]
    fn extract_structured_doc_headings_parses_openapi_yaml_json_and_proto() {
        let yaml_v1 = r#"openapi: 3.1.0
info:
  title: Demo
paths:
  /v1/users:
    get:
      summary: list users
  /v1/orders:
    post:
      summary: create order
components:
  schemas:
    User:
      type: object
"#;
        let yaml_v2 = yaml_v1.replace("list users", "list active users");
        let h_y1 = extract_structured_doc_headings("api/openapi.yaml", yaml_v1);
        let h_y2 = extract_structured_doc_headings("api/openapi.yaml", &yaml_v2);
        assert!(
            h_y1.iter()
                .any(|h| h.title == "path /v1/users" && h.start_line == 5)
        );
        assert!(
            h_y1.iter()
                .any(|h| h.title == "path /v1/orders" && h.start_line == 8)
        );
        assert!(
            h_y1.iter()
                .any(|h| h.title == "schema User" && h.start_line == 13)
        );
        let y_chg = compute_changed_heading_sections(&h_y1, &h_y2);
        assert!(y_chg.iter().any(|s| s.starts_with("path /v1/users (")));

        let json_doc = r#"{
  "openapi": "3.0.3",
  "paths": {
    "/health": {
      "get": { "responses": { "200": {} } }
    }
  },
  "components": {
    "schemas": {
      "Status": {
        "type": "object"
      }
    }
  }
}"#;
        let h_j = extract_structured_doc_headings("spec.json", json_doc);
        assert!(
            h_j.iter()
                .any(|h| h.title == "path /health" && h.start_line == 4)
        );
        assert!(
            h_j.iter()
                .any(|h| h.title == "schema Status" && h.start_line == 10)
        );

        let proto_v1 = r#"syntax = "proto3";
// service FakeComment { rpc X(A) returns (B); }
/*
message Ignored { string a = 1; }
*/
service OrderService {
  rpc Create(OrderReq) returns (OrderResp);
}
message OrderReq {
  string id = 1;
}
enum OrderState {
  ORDER_STATE_UNSPECIFIED = 0;
}
"#;
        let proto_v2 = proto_v1.replace("string id = 1;", "string id = 1;\n  int64 qty = 2;");
        let h_p1 = extract_structured_doc_headings("proto/order.proto", proto_v1);
        let h_p2 = extract_structured_doc_headings("proto/order.proto", &proto_v2);
        assert!(
            !h_p1
                .iter()
                .any(|h| h.title.contains("FakeComment") || h.title.contains("Ignored"))
        );
        assert!(
            h_p1.iter()
                .any(|h| h.level == 1 && h.title == "service OrderService")
        );
        assert!(
            h_p1.iter()
                .any(|h| h.level == 2 && h.title == "message OrderReq")
        );
        assert!(
            h_p1.iter()
                .any(|h| h.level == 2 && h.title == "enum OrderState")
        );
        let p_chg = compute_changed_heading_sections(&h_p1, &h_p2);
        assert!(p_chg.iter().any(|s| s.starts_with("message OrderReq (")));
    }

    #[test]
    fn rcy_90bb_f04_proto_strings_utf8_and_openapi_yaml_sibling_sections() {
        let proto = r#"syntax = "proto3";
// 中文行注释：service NotAService {
/* 多行
   中文块注释 message NotAMessage { } */
service OrderGateway {
  rpc ListOrders(ListReq) returns (ListResp) {
    option (google.api.http) = { get: "https://api.example.com/v1/orders" };
  }
  rpc Note(ListReq) returns (ListResp) {
    option (custom.doc) = "/* not a block comment */ 中文";
    option (custom.alt) = 'https://single.example.com/{}';
  }
}
message ListReq {
  string query = 1;
}
enum ListState {
  LIST_STATE_UNSPECIFIED = 0;
}
"#;
        let hp = extract_structured_doc_headings("proto/gateway.proto", proto);
        assert_eq!(hp.len(), 3, "expected 3 headings, got {hp:?}");
        assert_eq!(hp[0].title, "service OrderGateway");
        assert_eq!(hp[0].start_line, 5);
        assert_eq!(hp[0].end_line, 13);
        assert_eq!(hp[1].title, "message ListReq");
        assert_eq!(hp[1].start_line, 14);
        assert_eq!(hp[1].end_line, 16);
        assert_eq!(hp[2].title, "enum ListState");
        assert_eq!(hp[2].start_line, 17);
        assert_eq!(hp[2].end_line, 19);

        let yaml = r#"openapi: 3.1.0
paths:
  /v1/orders:
    get:
      summary: list
components:
  schemas:
    Order:
      type: object
    Item:
      type: object
  securitySchemes:
    BearerAuth:
      type: http
  parameters:
    Filter:
      schemas:
        NestedIgnored:
          type: string
"#;
        let hy = extract_structured_doc_headings("api/openapi.yaml", yaml);
        let titles: Vec<&str> = hy.iter().map(|h| h.title.as_str()).collect();
        assert_eq!(
            titles,
            vec!["path /v1/orders", "schema Order", "schema Item"],
            "unexpected OpenAPI YAML headings: {hy:?}"
        );

        let proto_edge = r#"syntax = "proto3";
service /* inline comment */ EdgeSvc {
  rpc Esc(AllmanStyle) returns (AllmanStyle) {
    option (custom.esc) = "escaped \" // /* }";
  }
}
message AllmanStyle
{
  int32 id = 1;
}
"#;
        let he = extract_structured_doc_headings("proto/edge.proto", proto_edge);
        let he_titles: Vec<&str> = he.iter().map(|h| h.title.as_str()).collect();
        assert_eq!(
            he_titles,
            vec!["service EdgeSvc", "message AllmanStyle"],
            "unexpected edge proto headings: {he:?}"
        );

        let yaml_empty = r#"openapi: 3.1.0
components:
  schemas: {}
  parameters:
    Filter:
      type: string
"#;
        let hy_empty = extract_structured_doc_headings("api/empty.yaml", yaml_empty);
        assert!(
            hy_empty.is_empty(),
            "expected no false schema headings for inline empty schemas, got {hy_empty:?}"
        );
    }
}
