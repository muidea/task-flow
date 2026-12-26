//! Compaction helpers for oversized ACP `TOOL_CALL` / `TOOL_CALL_UPDATE` payloads.
//!
//! Large file-edit tool events (e.g. multi-hundred-KB `oldText` / `newText` diffs and duplicate
//! `rawInput` blocks) are compacted before entering the SSE ring buffer or `.jsonl` session log so
//! workspace histories and Bare Git repositories remain bounded.

use serde_json::Value;

use crate::SessionUpdateKind;

const DIFF_COMPACT_THRESHOLD_CHARS: usize = 4096;
const DIFF_WINDOW_MAX_CHARS: usize = 2048;
const DIFF_CONTEXT_CHARS: usize = 160;
const FIELD_TRUNCATE_THRESHOLD_CHARS: usize = 8192;
const FIELD_HEAD_CHARS: usize = 6000;
const FIELD_TAIL_CHARS: usize = 1500;
const READ_TOOL_TRUNCATE_THRESHOLD_CHARS: usize = 2048;
const READ_TOOL_HEAD_CHARS: usize = 1200;
const READ_TOOL_TAIL_CHARS: usize = 400;
const EXEC_TOOL_TRUNCATE_THRESHOLD_CHARS: usize = 3072;
const EXEC_TOOL_HEAD_CHARS: usize = 1200;
const EXEC_TOOL_TAIL_CHARS: usize = 1500;
const MAX_COMPACT_PAYLOAD_BYTES: usize = 32_768;

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

/// Safely truncates `s` on UTF-8 character boundaries keeping `head_chars` and `tail_chars`.
pub fn truncate_chars_head_tail(s: &str, head_chars: usize, tail_chars: usize) -> String {
    let min_worthwhile = head_chars.saturating_add(tail_chars).saturating_add(48);
    if s.len() <= min_worthwhile {
        return s.to_string();
    }
    let total_chars = s.chars().count();
    if total_chars <= min_worthwhile {
        return s.to_string();
    }
    let head_end = s
        .char_indices()
        .nth(head_chars)
        .map(|(i, _)| i)
        .unwrap_or(s.len());
    let tail_start = if tail_chars == 0 {
        s.len()
    } else {
        s.char_indices()
            .rev()
            .nth(tail_chars.saturating_sub(1))
            .map(|(i, _)| i)
            .unwrap_or(0)
    };
    if head_end >= tail_start {
        return s.to_string();
    }
    let omitted = total_chars.saturating_sub(head_chars.saturating_add(tail_chars));
    format!(
        "{}\n... [truncated {} chars] ...\n{}",
        &s[..head_end],
        omitted,
        &s[tail_start..]
    )
}

fn slice_diff_context_window(s: &str, change_start_byte: usize, change_end_byte: usize) -> String {
    let start_byte = floor_char_boundary(s, change_start_byte);
    let end_byte = ceil_char_boundary(s, change_end_byte.max(start_byte));

    let prefix_str = &s[..start_byte];
    let ctx_start_byte = prefix_str
        .char_indices()
        .rev()
        .nth(DIFF_CONTEXT_CHARS.saturating_sub(1))
        .map(|(i, _)| i)
        .unwrap_or(0);

    let suffix_str = &s[end_byte..];
    let ctx_end_rel = suffix_str
        .char_indices()
        .nth(DIFF_CONTEXT_CHARS)
        .map(|(i, _)| i)
        .unwrap_or(suffix_str.len());
    let ctx_end_byte = end_byte + ctx_end_rel;

    let omitted_before = s[..ctx_start_byte].chars().count();
    let omitted_after = s[ctx_end_byte..].chars().count();
    let window = &s[ctx_start_byte..ctx_end_byte];
    let capped = truncate_chars_head_tail(window, 1200, 600);

    let mut out = String::with_capacity(capped.len() + 96);
    if omitted_before > 0 {
        out.push_str(&format!("... [{omitted_before} chars before] ...\n"));
    }
    out.push_str(&capped);
    if omitted_after > 0 {
        out.push_str(&format!("\n... [{omitted_after} chars after] ..."));
    }
    truncate_chars_head_tail(&out, 1300, 650)
}

fn compact_diff_pair(old_s: &str, new_s: &str) -> (String, String) {
    let old_b = old_s.as_bytes();
    let new_b = new_s.as_bytes();
    let min_len = old_b.len().min(new_b.len());

    let mut prefix = 0usize;
    while prefix < min_len && old_b[prefix] == new_b[prefix] {
        prefix += 1;
    }
    while prefix > 0 && (!old_s.is_char_boundary(prefix) || !new_s.is_char_boundary(prefix)) {
        prefix -= 1;
    }

    let max_suffix = min_len.saturating_sub(prefix);
    let mut suffix = 0usize;
    while suffix < max_suffix && old_b[old_b.len() - 1 - suffix] == new_b[new_b.len() - 1 - suffix]
    {
        suffix += 1;
    }
    while suffix > 0
        && (!old_s.is_char_boundary(old_b.len() - suffix)
            || !new_s.is_char_boundary(new_b.len() - suffix))
    {
        suffix -= 1;
    }

    let old_end = old_b.len().saturating_sub(suffix);
    let new_end = new_b.len().saturating_sub(suffix);

    let compact_old = if old_s.chars().count() <= DIFF_WINDOW_MAX_CHARS {
        old_s.to_string()
    } else {
        slice_diff_context_window(old_s, prefix, old_end)
    };
    let compact_new = if new_s.chars().count() <= DIFF_WINDOW_MAX_CHARS {
        new_s.to_string()
    } else {
        slice_diff_context_window(new_s, prefix, new_end)
    };
    (compact_old, compact_new)
}

fn truncate_strings_recursive(val: &mut Value, threshold: usize, head: usize, tail: usize) {
    match val {
        Value::String(s) => {
            if s.len() > threshold {
                *s = truncate_chars_head_tail(s, head, tail);
            }
        }
        Value::Array(items) => {
            for item in items {
                truncate_strings_recursive(item, threshold, head, tail);
            }
        }
        Value::Object(map) => {
            for (_, v) in map.iter_mut() {
                truncate_strings_recursive(v, threshold, head, tail);
            }
        }
        _ => {}
    }
}

fn compact_diff_entries(payload: &mut Value) {
    let Some(content_arr) = payload.get_mut("content").and_then(Value::as_array_mut) else {
        return;
    };
    for item in content_arr {
        let Some(obj) = item.as_object_mut() else {
            continue;
        };
        if obj.get("type").and_then(Value::as_str) != Some("diff") {
            continue;
        }
        let old_text = obj
            .get("oldText")
            .and_then(Value::as_str)
            .map(str::to_string);
        let new_text = obj
            .get("newText")
            .and_then(Value::as_str)
            .map(str::to_string);
        let old_chars = old_text.as_deref().map(|s| s.chars().count()).unwrap_or(0);
        let new_chars = new_text.as_deref().map(|s| s.chars().count()).unwrap_or(0);
        if old_chars <= DIFF_COMPACT_THRESHOLD_CHARS && new_chars <= DIFF_COMPACT_THRESHOLD_CHARS {
            continue;
        }
        let (compact_old, compact_new) = compact_diff_pair(
            old_text.as_deref().unwrap_or(""),
            new_text.as_deref().unwrap_or(""),
        );
        if old_text.is_some() {
            obj.insert("oldTextLen".to_string(), Value::from(old_chars as u64));
            obj.insert("oldText".to_string(), Value::String(compact_old));
        }
        if new_text.is_some() {
            obj.insert("newTextLen".to_string(), Value::from(new_chars as u64));
            obj.insert("newText".to_string(), Value::String(compact_new));
        }
        obj.insert("truncated".to_string(), Value::Bool(true));
    }
}

fn compact_raw_input_summary(raw_input: &Value) -> Value {
    match raw_input {
        Value::Object(obj) => {
            let mut summary = serde_json::Map::new();
            for key in ["path", "file_path", "command", "cmd", "target", "url"] {
                if let Some(val) = obj.get(key) {
                    let compact_val = match val {
                        Value::String(s) => Value::String(if s.len() > 256 {
                            truncate_chars_head_tail(s, 180, 60)
                        } else {
                            s.clone()
                        }),
                        Value::Number(_) | Value::Bool(_) => val.clone(),
                        _ => continue,
                    };
                    summary.insert(key.to_string(), compact_val);
                }
            }
            summary.insert("truncated".to_string(), Value::Bool(true));
            Value::Object(summary)
        }
        Value::String(s) => Value::String(if s.len() > 256 {
            truncate_chars_head_tail(s, 180, 60)
        } else {
            s.clone()
        }),
        _ => serde_json::json!({ "truncated": true }),
    }
}

fn truncate_arrays_and_keys_recursive(
    val: &mut Value,
    max_arr: usize,
    max_keys: usize,
    key_hint: &str,
    did_truncate: &mut bool,
) {
    match val {
        Value::Array(arr) => {
            let effective_cap = if key_hint == "locations" {
                max_arr.min(8)
            } else {
                max_arr
            };
            if arr.len() > effective_cap {
                let keep = effective_cap.max(1);
                let dropped = arr.len() - keep;
                arr.truncate(keep);
                if key_hint == "content" {
                    arr.push(serde_json::json!({
                        "type": "text",
                        "text": format!("... [{dropped} additional items truncated] ...")
                    }));
                } else if key_hint != "locations" {
                    arr.push(Value::String(format!(
                        "... [{dropped} additional items truncated] ..."
                    )));
                }
                *did_truncate = true;
            }
            for item in arr.iter_mut() {
                truncate_arrays_and_keys_recursive(item, max_arr, max_keys, "", did_truncate);
            }
        }
        Value::Object(map) => {
            if map.len() > max_keys {
                let mut kept = serde_json::Map::new();
                for pk in [
                    "toolCallId",
                    "id",
                    "name",
                    "title",
                    "status",
                    "kind",
                    "sessionUpdate",
                    "path",
                    "file_path",
                    "command",
                    "cmd",
                    "target",
                    "url",
                    "type",
                    "text",
                    "locations",
                    "content",
                    "rawInput",
                    "rawOutput",
                    "output",
                    "result",
                    "args",
                    "truncated",
                    "payload_truncated",
                    "oldText",
                    "newText",
                    "oldTextLen",
                    "newTextLen",
                ] {
                    if let Some(v) = map.remove(pk) {
                        kept.insert(pk.to_string(), v);
                    }
                }
                for (k, v) in std::mem::take(map) {
                    if kept.len() >= max_keys {
                        break;
                    }
                    kept.insert(k, v);
                }
                kept.insert("truncated".to_string(), Value::Bool(true));
                *map = kept;
                *did_truncate = true;
            }
            for (k, v) in map.iter_mut() {
                truncate_arrays_and_keys_recursive(v, max_arr, max_keys, k, did_truncate);
            }
        }
        _ => {}
    }
}

fn build_minimal_capped_payload(map: &serde_json::Map<String, Value>) -> Value {
    let mut out = serde_json::Map::new();
    for key in [
        "toolCallId",
        "id",
        "name",
        "title",
        "status",
        "kind",
        "sessionUpdate",
    ] {
        if let Some(v) = map.get(key) {
            let capped = match v {
                Value::String(s) => Value::String(truncate_chars_head_tail(s, 180, 60)),
                Value::Number(_) | Value::Bool(_) | Value::Null => v.clone(),
                _ => continue,
            };
            out.insert(key.to_string(), capped);
        }
    }
    if let Some(raw_in) = map.get("rawInput") {
        out.insert("rawInput".to_string(), compact_raw_input_summary(raw_in));
    }
    if let Some(Value::Array(locs)) = map.get("locations") {
        let mut short_locs = Vec::new();
        for item in locs.iter().take(4) {
            let mut copy = item.clone();
            truncate_strings_recursive(&mut copy, 256, 180, 60);
            short_locs.push(copy);
        }
        out.insert("locations".to_string(), Value::Array(short_locs));
    }
    out.insert("payload_truncated".to_string(), Value::Bool(true));
    let mut val = Value::Object(out);
    if serde_json::to_string(&val).map(|s| s.len()).unwrap_or(0) > MAX_COMPACT_PAYLOAD_BYTES
        && let Some(obj) = val.as_object_mut()
    {
        obj.remove("locations");
        if serde_json::to_string(obj).map(|s| s.len()).unwrap_or(0) > MAX_COMPACT_PAYLOAD_BYTES {
            obj.remove("rawInput");
        }
    }
    val
}

fn enforce_max_payload_bytes(payload: &mut Value) {
    let cur_len = serde_json::to_string(payload).map(|s| s.len()).unwrap_or(0);
    if cur_len <= MAX_COMPACT_PAYLOAD_BYTES {
        return;
    }
    if !payload.is_object() {
        truncate_strings_recursive(payload, 1024, 600, 300);
        let mut dummy = false;
        truncate_arrays_and_keys_recursive(payload, 8, 32, "", &mut dummy);
        if serde_json::to_string(payload).map(|s| s.len()).unwrap_or(0) > MAX_COMPACT_PAYLOAD_BYTES
        {
            *payload = Value::String("... [oversized payload truncated] ...".to_string());
        }
        return;
    }

    let mut did_truncate = false;
    if let Some(map) = payload.as_object_mut()
        && let Some(raw_in) = map.get("rawInput").cloned()
        && serde_json::to_string(&raw_in).map(|s| s.len()).unwrap_or(0) > 512
    {
        map.insert("rawInput".to_string(), compact_raw_input_summary(&raw_in));
        did_truncate = true;
    }
    truncate_arrays_and_keys_recursive(payload, 12, 48, "", &mut did_truncate);
    truncate_strings_recursive(payload, 1024, 600, 300);

    if serde_json::to_string(payload).map(|s| s.len()).unwrap_or(0) > MAX_COMPACT_PAYLOAD_BYTES {
        truncate_arrays_and_keys_recursive(payload, 4, 24, "", &mut did_truncate);
        if let Some(map) = payload.as_object_mut() {
            for (k, v) in map.iter_mut() {
                if !matches!(
                    k.as_str(),
                    "toolCallId" | "id" | "name" | "title" | "status" | "kind" | "sessionUpdate"
                ) {
                    truncate_strings_recursive(v, 256, 150, 75);
                }
            }
        }
        did_truncate = true;
    }

    if serde_json::to_string(payload).map(|s| s.len()).unwrap_or(0) > MAX_COMPACT_PAYLOAD_BYTES
        && let Some(map) = payload.as_object()
    {
        *payload = build_minimal_capped_payload(map);
        return;
    }

    if did_truncate && let Some(map) = payload.as_object_mut() {
        map.insert("payload_truncated".to_string(), Value::Bool(true));
    }
}

fn clip_guard_tail_chars(s: &str, head_chars: usize, tail_chars: usize) -> String {
    if tail_chars > 0 {
        let candidate = truncate_chars_head_tail(s, head_chars, tail_chars);
        if candidate.len() < s.len() {
            return candidate;
        }
    }
    let total_chars = s.chars().count();
    let max_chars = head_chars.saturating_add(tail_chars);
    if max_chars == 0 || total_chars <= max_chars {
        return s.to_string();
    }
    const SUFFIX: &str = "\n... [truncated]";
    let keep = max_chars.saturating_sub(SUFFIX.chars().count()).max(16);
    if total_chars <= keep {
        return s.to_string();
    }
    let cut = s
        .char_indices()
        .nth(keep)
        .map(|(i, _)| i)
        .unwrap_or(s.len());
    format!("{}{}", &s[..cut], SUFFIX)
}

fn compact_turn_completed_guard_runs(payload: &mut Value) {
    let Some(map) = payload.as_object_mut() else {
        return;
    };
    let Some(Value::Array(arr)) = map.get_mut("guard_runs") else {
        return;
    };
    let mut did_truncate = false;

    for entry in arr.iter_mut() {
        let Some(obj) = entry.as_object_mut() else {
            continue;
        };
        if let Some(Value::Array(files)) = obj.get_mut("matched_files")
            && files.len() > 10
        {
            files.truncate(10);
            did_truncate = true;
        }
        if let Some(Value::String(tail)) = obj.get_mut("output_tail_redacted")
            && tail.chars().count() > 1024
        {
            let next = truncate_chars_head_tail(tail, 512, 440);
            if next.len() < tail.len() {
                *tail = next;
                did_truncate = true;
            }
        }
    }

    let tighten_steps: &[(usize, usize)] = &[(256, 128), (128, 0), (64, 0), (32, 0)];
    for &(head_c, tail_c) in tighten_steps {
        let cur_len = serde_json::to_string(payload).map(|s| s.len()).unwrap_or(0);
        if cur_len <= MAX_COMPACT_PAYLOAD_BYTES {
            break;
        }
        if let Some(Value::Array(arr)) = payload
            .as_object_mut()
            .and_then(|m| m.get_mut("guard_runs"))
        {
            for entry in arr.iter_mut() {
                let Some(obj) = entry.as_object_mut() else {
                    continue;
                };
                if head_c <= 64
                    && let Some(Value::Array(files)) = obj.get_mut("matched_files")
                    && !files.is_empty()
                {
                    files.clear();
                    did_truncate = true;
                }
                if let Some(Value::String(tail)) = obj.get_mut("output_tail_redacted")
                    && tail.chars().count() > head_c.saturating_add(tail_c)
                {
                    let next = clip_guard_tail_chars(tail, head_c, tail_c);
                    if next.len() < tail.len() {
                        *tail = next;
                        did_truncate = true;
                    }
                }
            }
        }
    }

    if did_truncate && let Some(map) = payload.as_object_mut() {
        map.insert("payload_truncated".to_string(), Value::Bool(true));
    }
}

fn has_non_empty_text_content(content: Option<&Value>) -> bool {
    let Some(Value::Array(items)) = content else {
        return false;
    };
    items.iter().any(|item| {
        let Some(obj) = item.as_object() else {
            return false;
        };
        if obj
            .get("text")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
        {
            return true;
        }
        obj.get("content")
            .and_then(|c| c.get("text"))
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
    })
}

fn is_empty_json_value(val: &Value) -> bool {
    match val {
        Value::Null => true,
        Value::String(s) => s.trim().is_empty(),
        Value::Array(arr) => arr.is_empty(),
        Value::Object(obj) => obj.is_empty(),
        _ => false,
    }
}

fn has_non_empty_content(content: Option<&Value>) -> bool {
    match content {
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::String(s)) => !s.trim().is_empty(),
        Some(Value::Object(obj)) => !obj.is_empty(),
        _ => false,
    }
}

fn dedup_raw_output_against_content(map: &mut serde_json::Map<String, Value>) {
    let Some(raw_output) = map.get("rawOutput") else {
        return;
    };
    if has_non_empty_content(map.get("content")) && is_empty_json_value(raw_output) {
        map.remove("rawOutput");
        return;
    }
    if !has_non_empty_text_content(map.get("content")) {
        return;
    }
    match map.get("rawOutput") {
        Some(Value::String(_)) => {
            map.remove("rawOutput");
        }
        Some(Value::Object(ro)) if ro.get("output").is_some_and(Value::is_string) => {
            let exit_code = ro
                .get("exit_code")
                .or_else(|| ro.get("exitCode"))
                .filter(|v| v.is_i64() || v.is_u64())
                .cloned();
            let has_other_keys = ro
                .keys()
                .any(|k| !matches!(k.as_str(), "output" | "exit_code" | "exitCode"));
            if let Some(code) = exit_code {
                map.entry("exit_code".to_string()).or_insert(code);
            }
            if !has_other_keys {
                map.remove("rawOutput");
            } else if let Some(Value::Object(ro_mut)) = map.get_mut("rawOutput") {
                ro_mut.remove("output");
            }
        }
        _ => {}
    }
}

/// Formats an immutable session JSONL archive chunk filename.
pub fn format_session_archive_filename(safe_key: &str, seq: u32) -> String {
    format!("{safe_key}.archive-{seq:04}.jsonl")
}

/// Parses `<base>.archive-<digits>.jsonl` where `base` is non-empty without path separators
/// and `<digits>` has at least 4 ASCII digits representing a positive `u32` sequence number.
pub fn parse_session_archive_filename(fname: &str) -> Option<(&str, u32)> {
    if fname.contains('/') || fname.contains('\\') {
        return None;
    }
    let stem = fname.strip_suffix(".jsonl")?;
    let (base, seq_str) = stem.rsplit_once(".archive-")?;
    if base.is_empty() || seq_str.len() < 4 || !seq_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let seq = seq_str.parse::<u32>().ok()?;
    (seq >= 1).then_some((base, seq))
}

/// Extracts the session key from `<sk>.meta.json`, `<sk>.archive-<digits>.jsonl`, or `<sk>.jsonl`.
pub fn session_key_from_session_filename(fname: &str) -> Option<&str> {
    if fname.contains('/') || fname.contains('\\') {
        return None;
    }
    if let Some(sk) = fname.strip_suffix(".meta.json") {
        return (!sk.is_empty()).then_some(sk);
    }
    if let Some((sk, _)) = parse_session_archive_filename(fname) {
        return Some(sk);
    }
    if let Some(sk) = fname.strip_suffix(".jsonl") {
        if sk.is_empty() || sk.contains(".archive-") {
            return None;
        }
        return Some(sk);
    }
    None
}

fn is_read_only_file_tool(map: &serde_json::Map<String, Value>) -> bool {
    let has_diff = map
        .get("content")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .any(|item| item.get("type").and_then(Value::as_str) == Some("diff"))
        });
    if has_diff {
        return false;
    }
    let kind_is_read = map
        .get("kind")
        .and_then(Value::as_str)
        .is_some_and(|k| k.eq_ignore_ascii_case("read"));
    let name_is_read = map.get("name").and_then(Value::as_str).is_some_and(|n| {
        n.eq_ignore_ascii_case("read_file")
            || n.eq_ignore_ascii_case("view_file")
            || n.eq_ignore_ascii_case("read")
    });
    kind_is_read || name_is_read
}

fn is_execute_tool(map: &serde_json::Map<String, Value>) -> bool {
    let has_diff = map
        .get("content")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .any(|item| item.get("type").and_then(Value::as_str) == Some("diff"))
        });
    if has_diff {
        return false;
    }
    let kind_is_exec = map
        .get("kind")
        .and_then(Value::as_str)
        .is_some_and(|k| k.eq_ignore_ascii_case("execute"));
    let name_is_exec = map.get("name").and_then(Value::as_str).is_some_and(|n| {
        n.eq_ignore_ascii_case("run_command")
            || n.eq_ignore_ascii_case("bash")
            || n.eq_ignore_ascii_case("shell")
            || n.eq_ignore_ascii_case("exec_command")
            || n.eq_ignore_ascii_case("execute")
    });
    kind_is_exec || name_is_exec
}

/// Compacts oversized `ToolCall` / `ToolCallUpdate` payloads and large
/// `TurnCompleted.guard_runs` evidence while leaving all other session update kinds untouched.
pub fn compact_session_update_payload(kind: SessionUpdateKind, payload: &mut Value) {
    if kind == SessionUpdateKind::TurnCompleted {
        compact_turn_completed_guard_runs(payload);
        return;
    }
    if !matches!(
        kind,
        SessionUpdateKind::ToolCall | SessionUpdateKind::ToolCallUpdate
    ) {
        return;
    }

    if let Some(map) = payload.as_object_mut() {
        if let (Some(args), Some(raw_input)) = (map.get("args"), map.get("rawInput"))
            && raw_input == args
        {
            map.remove("args");
        }
        if let Some(raw_input) = map.get("rawInput")
            && serde_json::to_string(raw_input)
                .map(|s| s.len() > 1024)
                .unwrap_or(false)
        {
            let summarized = compact_raw_input_summary(raw_input);
            map.insert("rawInput".to_string(), summarized);
        }
        dedup_raw_output_against_content(map);
    }

    compact_diff_entries(payload);
    let is_read_tool = payload.as_object().is_some_and(is_read_only_file_tool);
    let is_exec_tool = !is_read_tool && payload.as_object().is_some_and(is_execute_tool);
    if is_read_tool {
        truncate_strings_recursive(
            payload,
            READ_TOOL_TRUNCATE_THRESHOLD_CHARS,
            READ_TOOL_HEAD_CHARS,
            READ_TOOL_TAIL_CHARS,
        );
    } else if is_exec_tool {
        truncate_strings_recursive(
            payload,
            EXEC_TOOL_TRUNCATE_THRESHOLD_CHARS,
            EXEC_TOOL_HEAD_CHARS,
            EXEC_TOOL_TAIL_CHARS,
        );
    } else {
        truncate_strings_recursive(
            payload,
            FIELD_TRUNCATE_THRESHOLD_CHARS,
            FIELD_HEAD_CHARS,
            FIELD_TAIL_CHARS,
        );
    }
    enforce_max_payload_bytes(payload);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn compacts_oversized_tool_call_update_diff_and_duplicate_raw_input() {
        let prefix = "const line = 1;\n".repeat(25_000); // ~400 KB
        let suffix = "// tail line 中文结束\n".repeat(15_000); // ~315 KB
        let old_text = format!("{prefix}const oldVal = 'before';\n{suffix}");
        let new_text = format!("{prefix}const oldVal = 'after_edit';\n{suffix}");
        let huge_args = json!({
            "path": "frontend/src/app.js",
            "Edits": [{
                "Target": "const oldVal = 'before';",
                "Replacement": "const oldVal = 'after_edit';",
                "extra": "x".repeat(20_000)
            }]
        });
        let mut payload = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-999",
            "name": "edit_file",
            "status": "completed",
            "kind": "edit",
            "locations": [{ "path": "frontend/src/app.js", "line": 42 }],
            "args": huge_args.clone(),
            "rawInput": huge_args,
            "content": [{
                "type": "diff",
                "path": "frontend/src/app.js",
                "oldText": old_text,
                "newText": new_text
            }]
        });

        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut payload);

        let serialized = serde_json::to_string(&payload).unwrap();
        assert!(
            serialized.len() < 20_000,
            "compacted payload should be < 20 KB, got {} bytes",
            serialized.len()
        );
        assert_eq!(
            payload.get("toolCallId").and_then(Value::as_str),
            Some("TC-999")
        );
        assert_eq!(
            payload.get("name").and_then(Value::as_str),
            Some("edit_file")
        );
        assert_eq!(
            payload.get("status").and_then(Value::as_str),
            Some("completed")
        );
        // Duplicate args dropped; rawInput compacted while retaining routing path
        assert!(payload.get("args").is_none());
        assert_eq!(
            payload.pointer("/rawInput/path").and_then(Value::as_str),
            Some("frontend/src/app.js")
        );
        assert_eq!(
            payload
                .pointer("/rawInput/truncated")
                .and_then(Value::as_bool),
            Some(true)
        );

        let diff = &payload["content"][0];
        assert_eq!(
            diff.get("path").and_then(Value::as_str),
            Some("frontend/src/app.js")
        );
        assert_eq!(diff.get("truncated").and_then(Value::as_bool), Some(true));
        assert!(diff.get("oldTextLen").and_then(Value::as_u64).unwrap_or(0) > 100_000);
        assert!(diff.get("newTextLen").and_then(Value::as_u64).unwrap_or(0) > 100_000);
        let compact_old = diff.get("oldText").and_then(Value::as_str).unwrap();
        let compact_new = diff.get("newText").and_then(Value::as_str).unwrap();
        assert!(compact_old.contains("const oldVal = 'before';"));
        assert!(compact_new.contains("const oldVal = 'after_edit';"));
    }

    #[test]
    fn preserves_small_raw_input_and_enforces_hard_byte_cap_on_large_locations_and_nested_maps() {
        let mut small = json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "TC-SMALL",
            "name": "read_file",
            "kind": "read",
            "args": { "path": "artifacts/report.html" },
            "rawInput": { "path": "artifacts/report.html" }
        });
        compact_session_update_payload(SessionUpdateKind::ToolCall, &mut small);
        assert!(small.get("args").is_none());
        assert_eq!(
            small.pointer("/rawInput/path").and_then(Value::as_str),
            Some("artifacts/report.html")
        );
        assert!(small.pointer("/rawInput/truncated").is_none());

        let huge_locations: Vec<Value> = (0..5000)
            .map(|i| json!({ "path": format!("dir/file_{i}.rs"), "line": i }))
            .collect();
        let mut huge_nested_map = serde_json::Map::new();
        for i in 0..3000 {
            huge_nested_map.insert(format!("k_{i}"), Value::String("v".repeat(40)));
        }
        let mut huge = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-HUGE",
            "name": "search",
            "status": "completed",
            "locations": huge_locations,
            "rawOutput": { "items": vec!["match"; 5000], "meta": huge_nested_map }
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut huge);
        let len = serde_json::to_string(&huge).unwrap().len();
        assert!(
            len <= MAX_COMPACT_PAYLOAD_BYTES,
            "payload must obey MAX_COMPACT_PAYLOAD_BYTES ({MAX_COMPACT_PAYLOAD_BYTES}), got {len}"
        );
        assert_eq!(
            huge.get("payload_truncated").and_then(Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn leaves_non_tool_session_updates_completely_untouched() {
        let huge_text = "A".repeat(40_000);
        let mut msg = json!({
            "content": { "type": "text", "text": huge_text.clone() }
        });
        compact_session_update_payload(SessionUpdateKind::AgentMessageChunk, &mut msg);
        assert_eq!(
            msg.pointer("/content/text").and_then(Value::as_str),
            Some(huge_text.as_str())
        );

        let mut prompt = json!({ "prompt": huge_text.clone() });
        compact_session_update_payload(SessionUpdateKind::UserPrompt, &mut prompt);
        assert_eq!(
            prompt.get("prompt").and_then(Value::as_str),
            Some(huge_text.as_str())
        );
    }

    #[test]
    fn truncate_chars_head_tail_is_utf8_safe() {
        let mixed = "你好世界🎉".repeat(3000);
        let truncated = truncate_chars_head_tail(&mixed, 100, 50);
        assert!(truncated.contains("[truncated "));
        assert!(truncated.is_char_boundary(truncated.len()));
    }

    #[test]
    fn compacts_oversized_turn_completed_guard_runs_keeping_rules_and_markers() {
        let mut runs = Vec::new();
        for i in 0..24 {
            let tail = if i == 0 {
                format!(
                    "[PREFLIGHT_MISSING_DEPENDENCY] tool missing\n{}",
                    "detail line ".repeat(350)
                )
            } else {
                format!("guard-{i} output: {}", "X".repeat(4000))
            };
            runs.push(json!({
                "rule_id": format!("rule-{i}"),
                "rule_name": format!("Rule {i}"),
                "source_profile_slug": "gov-test",
                "enforcement": "REQUIRED",
                "status": if i < 2 { "ERROR" } else { "PASSED" },
                "exit_code": if i == 1 { Value::from(1) } else { Value::Null },
                "duration_ms": 120 + i,
                "matched_files": (0..14).map(|f| format!("src/file_{f}.rs")).collect::<Vec<_>>(),
                "repo_id": if i % 2 == 0 { Value::from("repo-a") } else { Value::Null },
                "output_tail_redacted": tail,
                "executed_at": "2026-12-17T00:00:00Z"
            }));
        }
        let mut payload = json!({
            "stop_reason": "end_turn",
            "turn_count": 3,
            "guard_runs": runs,
        });
        let raw_len = serde_json::to_string(&payload).unwrap().len();
        assert!(
            raw_len > 90_000,
            "expected >90KB before compact, got {raw_len}"
        );

        compact_session_update_payload(SessionUpdateKind::TurnCompleted, &mut payload);

        let compact_len = serde_json::to_string(&payload).unwrap().len();
        assert!(
            compact_len <= MAX_COMPACT_PAYLOAD_BYTES,
            "compacted TurnCompleted must fit within {MAX_COMPACT_PAYLOAD_BYTES}, got {compact_len}"
        );
        assert_eq!(
            payload.get("payload_truncated").and_then(Value::as_bool),
            Some(true)
        );
        let arr = payload["guard_runs"].as_array().unwrap();
        assert_eq!(arr.len(), 24, "must preserve all rule entries");
        assert!(
            arr[0]["output_tail_redacted"]
                .as_str()
                .unwrap()
                .starts_with("[PREFLIGHT_MISSING_DEPENDENCY]")
        );
        assert_eq!(arr[1]["rule_id"].as_str(), Some("rule-1"));
        assert_eq!(arr[1]["enforcement"].as_str(), Some("REQUIRED"));
        assert_eq!(arr[1]["status"].as_str(), Some("ERROR"));
        assert_eq!(arr[1]["exit_code"].as_i64(), Some(1));
    }

    #[test]
    fn dedups_raw_output_string_and_command_output_object_when_content_present() {
        let big_file = "fn demo_line() { let x = 1; }\n".repeat(300);
        let mut read_payload = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-READ-1",
            "name": "read_file",
            "kind": "read",
            "status": "completed",
            "rawInput": { "path": "crates/demo/src/lib.rs" },
            "rawOutput": big_file.clone(),
            "content": [{ "type": "content", "content": { "type": "text", "text": big_file } }]
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut read_payload);
        assert!(
            read_payload.get("rawOutput").is_none(),
            "duplicate string rawOutput must be removed when content is present"
        );
        let read_len = serde_json::to_string(&read_payload).unwrap().len();
        assert!(
            read_len <= 2200,
            "compacted read_file event must be <= 2200 bytes, got {read_len}"
        );

        let cmd_out = "test ok\n".repeat(500);
        let mut cmd_payload = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-CMD-1",
            "name": "run_command",
            "kind": "execute",
            "status": "completed",
            "rawOutput": { "exit_code": 0, "output": cmd_out.clone() },
            "content": [{ "type": "content", "text": cmd_out.clone() }]
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut cmd_payload);
        assert!(
            cmd_payload.get("rawOutput").is_none(),
            "command rawOutput object with only output+exit_code must be dropped when content exists"
        );
        assert_eq!(
            cmd_payload.get("exit_code").and_then(Value::as_i64),
            Some(0)
        );
        assert!(
            cmd_payload
                .pointer("/content/0/text")
                .and_then(Value::as_str)
                .is_some_and(|s| s.contains("test ok"))
        );

        let mut cmd_extra = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-CMD-2",
            "name": "run_command",
            "kind": "execute",
            "status": "completed",
            "rawOutput": { "exit_code": 2, "output": "boom", "signal": "SIGTERM" },
            "content": [{ "type": "content", "text": "boom" }]
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut cmd_extra);
        assert_eq!(cmd_extra.get("exit_code").and_then(Value::as_i64), Some(2));
        assert!(cmd_extra.pointer("/rawOutput/output").is_none());
        assert_eq!(
            cmd_extra
                .pointer("/rawOutput/signal")
                .and_then(Value::as_str),
            Some("SIGTERM")
        );

        let mut guard_payload = json!({
            "toolCallId": "guard-runner-main-1-turn-1",
            "title": "客观门禁校验 (Guard Runner)",
            "kind": "execute",
            "status": "completed",
            "rawOutput": "客观门禁完成: passed=3, failed=0, skipped=2 (total=5)"
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut guard_payload);
        assert_eq!(
            guard_payload.get("rawOutput").and_then(Value::as_str),
            Some("客观门禁完成: passed=3, failed=0, skipped=2 (total=5)")
        );
    }

    #[test]
    fn preserves_raw_output_when_content_only_contains_diff_blocks() {
        let mut diff_only_str = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-DIFF-1",
            "name": "edit_file",
            "kind": "edit",
            "status": "completed",
            "rawOutput": "Applied 1 edit to crates/demo/src/lib.rs",
            "content": [{ "type": "diff", "path": "crates/demo/src/lib.rs", "oldText": "a", "newText": "b" }]
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut diff_only_str);
        assert_eq!(
            diff_only_str.get("rawOutput").and_then(Value::as_str),
            Some("Applied 1 edit to crates/demo/src/lib.rs")
        );

        let mut diff_only_obj = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-DIFF-2",
            "name": "edit_file",
            "kind": "edit",
            "status": "completed",
            "rawOutput": { "exit_code": 0, "output": "Patch applied cleanly" },
            "content": [{ "type": "diff", "path": "crates/demo/src/lib.rs", "oldText": "a", "newText": "b" }]
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut diff_only_obj);
        assert_eq!(
            diff_only_obj
                .pointer("/rawOutput/output")
                .and_then(Value::as_str),
            Some("Patch applied cleanly")
        );

        let mut diff_plus_text = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-DIFF-3",
            "name": "edit_file",
            "kind": "edit",
            "status": "completed",
            "rawOutput": "duplicate summary",
            "content": [
                { "type": "diff", "path": "crates/demo/src/lib.rs", "oldText": "a", "newText": "b" },
                { "type": "content", "content": { "type": "text", "text": "duplicate summary" } }
            ]
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut diff_plus_text);
        assert!(diff_plus_text.get("rawOutput").is_none());
    }

    #[test]
    fn strips_empty_raw_output_on_non_empty_diff_and_parses_archive_filenames() {
        for empty_ro in [json!({}), json!([]), json!(""), json!("   "), Value::Null] {
            let mut edit_ev = json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "TC-DIFF-EMPTY",
                "name": "edit_file",
                "kind": "edit",
                "status": "completed",
                "rawOutput": empty_ro,
                "content": [{ "type": "diff", "path": "crates/a.rs", "oldText": "1", "newText": "2" }]
            });
            compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut edit_ev);
            assert!(
                edit_ev.get("rawOutput").is_none(),
                "empty rawOutput must be stripped when content is non-empty"
            );
        }

        // Preserve empty rawOutput when content itself is absent/empty.
        let mut no_content = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-EMPTY-BOTH",
            "name": "noop",
            "status": "completed",
            "rawOutput": {},
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut no_content);
        assert!(no_content.get("rawOutput").is_some());

        assert_eq!(
            format_session_archive_filename("main", 1),
            "main.archive-0001.jsonl"
        );
        assert_eq!(
            format_session_archive_filename("main", 12345),
            "main.archive-12345.jsonl"
        );
        assert_eq!(
            parse_session_archive_filename("main.archive-0001.jsonl"),
            Some(("main", 1))
        );
        assert_eq!(
            parse_session_archive_filename("review-ABC-r1.archive-0012.jsonl"),
            Some(("review-ABC-r1", 12))
        );
        assert_eq!(
            parse_session_archive_filename("main.archive-10000.jsonl"),
            Some(("main", 10000))
        );
        for bad in [
            "main.archive-0000.jsonl",
            "main.archive-1.jsonl",
            "main.archive-001.jsonl",
            ".archive-0001.jsonl",
            "dir/main.archive-0001.jsonl",
            "dir\\main.archive-0001.jsonl",
            "main.archive-0001.jsonl.tmp",
            "main.archive-abcd.jsonl",
            "main.jsonl",
        ] {
            assert_eq!(
                parse_session_archive_filename(bad),
                None,
                "expected None for {bad}"
            );
        }

        assert_eq!(
            session_key_from_session_filename("main.jsonl"),
            Some("main")
        );
        assert_eq!(
            session_key_from_session_filename("main.meta.json"),
            Some("main")
        );
        assert_eq!(
            session_key_from_session_filename("main.archive-0001.jsonl"),
            Some("main")
        );
        assert_eq!(
            session_key_from_session_filename("review-ABC.archive-0002.jsonl"),
            Some("review-ABC")
        );
        assert_eq!(
            session_key_from_session_filename("main.archive-0000.jsonl"),
            None
        );
        assert_eq!(
            session_key_from_session_filename("main.archive-0001.jsonl.tmp"),
            None
        );
        assert_eq!(session_key_from_session_filename("a/b.jsonl"), None);
    }

    #[test]
    fn compacts_large_execute_tool_preserving_header_exit_code_and_tail_diagnostics() {
        let header = "CMD_HEADER: cargo test --workspace --locked\n";
        let noise_head = "test unit::case_ok ... ok\n".repeat(60);
        let noise_mid = "输出日志中间行 test_item_ok ...\n".repeat(320);
        let noise_tail = "test unit::tail_ok ... ok\n".repeat(65);
        let tail = "\nTAIL_FAILURE_SUMMARY: 1 failed; exit status 1\n";
        let big_out = format!("{header}{noise_head}{noise_mid}{noise_tail}{tail}");
        assert!(big_out.len() > 14_000);

        let mut payload = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-EXEC-1",
            "name": "run_command",
            "kind": "execute",
            "status": "completed",
            "rawOutput": { "exit_code": 1, "output": big_out.clone() },
            "content": [{ "type": "content", "text": big_out }]
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut payload);
        assert!(
            payload.get("rawOutput").is_none(),
            "duplicate rawOutput must be dropped when content is present"
        );
        assert_eq!(payload.get("exit_code").and_then(Value::as_i64), Some(1));
        let text = payload
            .pointer("/content/0/text")
            .and_then(Value::as_str)
            .unwrap();
        assert!(text.contains("CMD_HEADER: cargo test --workspace --locked"));
        assert!(text.contains("TAIL_FAILURE_SUMMARY: 1 failed; exit status 1"));
        assert!(text.contains("[truncated "));
        assert!(text.is_char_boundary(text.len()));
        let len = serde_json::to_string(&payload).unwrap().len();
        assert!(
            len <= 3800,
            "compacted large run_command must be <= 3800 bytes, got {len}"
        );

        let utf8_out = "你好世界🎉".repeat(1200);
        let mut utf8_payload = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-EXEC-UTF8",
            "name": "run_command",
            "kind": "execute",
            "status": "completed",
            "content": [{ "type": "content", "text": utf8_out }]
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut utf8_payload);
        let utf8_text = utf8_payload
            .pointer("/content/0/text")
            .and_then(Value::as_str)
            .unwrap();
        assert!(utf8_text.contains("[truncated "));
        assert!(utf8_text.chars().count() <= 2800);
        assert!(utf8_text.is_char_boundary(utf8_text.len()));

        let moderate_out = "ok\n".repeat(666); // ~1998 chars <= 3072
        let mut moderate = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "TC-EXEC-2",
            "name": "run_command",
            "kind": "execute",
            "status": "completed",
            "content": [{ "type": "content", "text": moderate_out.clone() }]
        });
        compact_session_update_payload(SessionUpdateKind::ToolCallUpdate, &mut moderate);
        assert_eq!(
            moderate.pointer("/content/0/text").and_then(Value::as_str),
            Some(moderate_out.as_str())
        );
    }
}
