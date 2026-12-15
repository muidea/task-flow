//! Deterministic, explicit execution-`PATH` composition and missing-tool diagnostics.
//!
//! No implicit tool-manager directory guessing (such as `~/.nvm`, `~/.cargo`, or `~/.local/bin`)
//! is performed here: nodes either declare their full service `PATH` in the host service unit
//! (`Environment=PATH=...`) or configure explicit absolute directories in `agent.toml` under
//! `[modules.session-supervisor.config].tool_path_dirs`.

use std::collections::{BTreeMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

/// Composes `Effective PATH = valid absolute tool_path_dirs (in order) + current_path`,
/// preserving order while deduplicating repeated directories and skipping empty or
/// non-absolute `tool_path_dirs` entries.
pub fn build_effective_path(
    tool_path_dirs: &[String],
    current_path: Option<&OsStr>,
) -> Option<OsString> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut seen: HashSet<PathBuf> = HashSet::new();

    for raw in tool_path_dirs {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let path = Path::new(trimmed);
        if !path.is_absolute() {
            continue;
        }
        let buf = path.to_path_buf();
        if seen.insert(buf.clone()) {
            dirs.push(buf);
        }
    }

    if let Some(cur) = current_path {
        for p in std::env::split_paths(cur) {
            if !p.as_os_str().is_empty() && seen.insert(p.clone()) {
                dirs.push(p);
            }
        }
    }

    if dirs.is_empty() {
        return None;
    }
    std::env::join_paths(dirs).ok()
}

/// Resolves the effective `PATH` string combining explicit `tool_path_dirs` and current `PATH`.
pub fn effective_path_string(tool_path_dirs: &[String]) -> Option<String> {
    build_effective_path(tool_path_dirs, std::env::var_os("PATH").as_deref())
        .map(|v| v.to_string_lossy().into_owned())
}

/// Injects composed `PATH` into `env` only when `tool_path_dirs` is non-empty and the caller
/// has not already provided an explicit `PATH` override.
pub fn inject_effective_path_if_unset(
    env: &mut BTreeMap<String, String>,
    tool_path_dirs: &[String],
) {
    if tool_path_dirs.is_empty() || env.keys().any(|k| k.eq_ignore_ascii_case("PATH")) {
        return;
    }
    if let Some(effective) = effective_path_string(tool_path_dirs) {
        env.insert("PATH".to_string(), effective);
    }
}

/// Validates operator-configured `tool_path_dirs` and returns actionable warnings for invalid
/// or missing entries (relative paths, blanks, or non-existent directories).
pub fn validate_configured_tool_path_dirs(tool_path_dirs: &[String]) -> Vec<String> {
    let mut warnings = Vec::new();
    for (idx, raw) in tool_path_dirs.iter().enumerate() {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            warnings.push(format!(
                "tool_path_dirs[{idx}] 为空字符串，已被忽略；请移除空项或填写绝对目录路径"
            ));
            continue;
        }
        let path = Path::new(trimmed);
        if !path.is_absolute() {
            warnings.push(format!(
                "tool_path_dirs[{idx}] ('{trimmed}') 不是绝对路径，已被忽略；请在 agent.toml 中配置绝对路径"
            ));
            continue;
        }
        if !path.is_dir() {
            warnings.push(format!(
                "tool_path_dirs[{idx}] ('{trimmed}') 在当前宿主节点不存在或不是目录，请核对工具安装路径"
            ));
        }
    }
    warnings
}

/// Returns `true` when an exit code denotes a missing executable in shell (`127` POSIX, `9009` Windows `cmd.exe`).
pub fn is_command_not_found_exit(exit_code: Option<i32>) -> bool {
    matches!(exit_code, Some(127) | Some(9009))
}

/// Produces an explicit, actionable diagnostic message when a guard command exits with
/// command-not-found (`127` / `9009`), instructing how to declare `PATH` on the host node.
pub fn format_missing_tool_diagnostic(
    exit_code: Option<i32>,
    effective_path: Option<&str>,
) -> Option<String> {
    if !is_command_not_found_exit(exit_code) {
        return None;
    }
    let code = exit_code?;
    let path_display = effective_path
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("<unset>");
    Some(format!(
        "[ENV_PATH_REQUIREMENT] 命令未在当前节点生效 PATH 中找到 (exit={code})。\
         请在宿主节点显式声明工具目录：1) systemd 在 /etc/systemd/system/taskflow-agent.service 设置 Environment=PATH=<完整PATH> 并重启；\
         2) 或在 agent.toml [modules.session-supervisor.config] 设置 tool_path_dirs = [\"<工具绝对路径>\"] 并重启。\
         当前生效 PATH={path_display}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_effective_path_prepends_explicit_absolute_dirs_and_deduplicates() {
        let tmp = tempfile::tempdir().unwrap();
        let dir_a = tmp.path().join("bin-a");
        let dir_b = tmp.path().join("bin-b");
        let dir_sys = tmp.path().join("sys-bin");
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();
        std::fs::create_dir_all(&dir_sys).unwrap();

        let current = std::env::join_paths([&dir_sys, &dir_a]).unwrap();
        let configured = vec![
            "   ".to_string(),
            "relative/bin".to_string(),
            format!(" {} ", dir_a.display()),
            dir_b.to_string_lossy().to_string(),
            dir_a.to_string_lossy().to_string(),
        ];

        let effective = build_effective_path(&configured, Some(&current)).unwrap();
        let parts: Vec<PathBuf> = std::env::split_paths(&effective).collect();
        assert_eq!(parts, vec![dir_a, dir_b, dir_sys]);
    }

    #[test]
    fn empty_tool_path_dirs_preserves_inherited_path_without_hidden_guesses() {
        let tmp = tempfile::tempdir().unwrap();
        let dir_only = tmp.path().join("only-bin");
        std::fs::create_dir_all(&dir_only).unwrap();
        let current = std::env::join_paths([&dir_only]).unwrap();

        let effective = build_effective_path(&[], Some(&current)).unwrap();
        let parts: Vec<PathBuf> = std::env::split_paths(&effective).collect();
        assert_eq!(parts, vec![dir_only]);
        assert!(build_effective_path(&[], None).is_none());
    }

    #[test]
    fn inject_effective_path_if_unset_honors_caller_override_and_empty_config() {
        let tmp = tempfile::tempdir().unwrap();
        let custom_dir = tmp.path().join("custom-tools");
        std::fs::create_dir_all(&custom_dir).unwrap();
        let custom_str = custom_dir.to_string_lossy().to_string();

        // Empty config -> does not inject synthetic PATH entry
        let mut env_empty = BTreeMap::new();
        inject_effective_path_if_unset(&mut env_empty, &[]);
        assert!(!env_empty.contains_key("PATH"));

        // Caller-supplied PATH (even different case) is preserved verbatim
        let mut env_override = BTreeMap::new();
        env_override.insert("Path".to_string(), "/custom/override".to_string());
        inject_effective_path_if_unset(&mut env_override, std::slice::from_ref(&custom_str));
        assert_eq!(
            env_override.get("Path").map(String::as_str),
            Some("/custom/override")
        );
        assert!(!env_override.contains_key("PATH"));

        // Unset -> injects explicit dir ahead of inherited PATH
        let mut env_injected = BTreeMap::new();
        inject_effective_path_if_unset(&mut env_injected, std::slice::from_ref(&custom_str));
        let injected = env_injected.get("PATH").expect("PATH must be injected");
        let first = std::env::split_paths(injected).next().unwrap();
        assert_eq!(first, custom_dir);
    }

    #[test]
    fn validate_configured_tool_path_dirs_flags_invalid_entries() {
        let tmp = tempfile::tempdir().unwrap();
        let valid_dir = tmp.path().join("valid-bin");
        let missing_dir = tmp.path().join("missing-bin");
        std::fs::create_dir_all(&valid_dir).unwrap();

        let warnings = validate_configured_tool_path_dirs(&[
            "".to_string(),
            "relative/tools".to_string(),
            missing_dir.to_string_lossy().to_string(),
            valid_dir.to_string_lossy().to_string(),
        ]);
        assert_eq!(warnings.len(), 3, "unexpected warnings: {warnings:?}");
        assert!(warnings[0].contains("为空"));
        assert!(warnings[1].contains("不是绝对路径"));
        assert!(warnings[2].contains("不存在"));
    }

    #[test]
    fn format_missing_tool_diagnostic_covers_127_and_9009_only() {
        let msg_127 = format_missing_tool_diagnostic(Some(127), Some("/usr/bin:/bin")).unwrap();
        assert!(msg_127.contains("[ENV_PATH_REQUIREMENT]"));
        assert!(msg_127.contains("exit=127"));
        assert!(msg_127.contains("Environment=PATH="));
        assert!(msg_127.contains("tool_path_dirs"));
        assert!(msg_127.contains("/usr/bin:/bin"));

        let msg_9009 = format_missing_tool_diagnostic(Some(9009), None).unwrap();
        assert!(msg_9009.contains("exit=9009"));
        assert!(msg_9009.contains("<unset>"));

        assert!(format_missing_tool_diagnostic(Some(0), Some("/usr/bin")).is_none());
        assert!(format_missing_tool_diagnostic(Some(1), Some("/usr/bin")).is_none());
        assert!(format_missing_tool_diagnostic(None, Some("/usr/bin")).is_none());
    }
}
