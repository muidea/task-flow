//! Single source of truth (SSOT) for budgeted Goal & Contract Anchor rendering.
//!
//! Shared by both `taskflow-agent-mods` (real turn injection) and
//! `taskflow-control-mods` (context refresh preview) to prevent preview/runtime drift.

use std::collections::HashSet;

use crate::governance::{EffectiveGovernancePolicy, EffectiveGuardRule};
use crate::model::{ContextTierWeights, FeatureContextEntry, WorkspaceContextManifest};
use crate::{normalize_shell_cmd_whitespace, split_shell_subcommands};

pub const ANCHOR_HEADER: &str = "[TaskFlow Goal & Contract Anchor]";
pub const ANCHOR_MIN_T0_FLOOR: usize = 400;
pub const ANCHOR_MIN_T2_RESERVED: usize = 160;

/// Normalizes text to a single line by collapsing all whitespace runs.
pub fn normalize_anchor_single_line(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Collapses whitespace to a single line and truncates cleanly by Unicode scalar count.
pub fn clip_anchor_chars_budget(raw: &str, max_chars: usize) -> String {
    let collapsed = normalize_anchor_single_line(raw);
    if collapsed.chars().count() <= max_chars {
        return collapsed;
    }
    if max_chars <= 3 {
        return collapsed.chars().take(max_chars).collect();
    }
    let mut out: String = collapsed.chars().take(max_chars - 3).collect();
    out.push_str("...");
    out
}

/// Normalizes a relative path for case-insensitive matching inside anchor dedup.
pub fn normalize_anchor_rel_path(raw: &str) -> String {
    let mut s = raw.trim().replace('\\', "/");
    while let Some(rest) = s.strip_prefix("./") {
        s = rest.to_string();
    }
    s.trim_start_matches('/').to_ascii_lowercase()
}

/// Computes `(t0_budget, t1_budget, t2_budget)` for a given total anchor budget and weights.
pub fn compute_anchor_tier_budgets(
    total_budget: usize,
    fixed_overhead: usize,
    tier_weights: ContextTierWeights,
) -> (usize, usize, usize) {
    if tier_weights == ContextTierWeights::default() {
        return (500, 750, 350);
    }
    let content_budget = total_budget
        .saturating_sub(fixed_overhead)
        .max(ANCHOR_MIN_T0_FLOOR + 200 + ANCHOR_MIN_T2_RESERVED);
    let sum_w =
        (u32::from(tier_weights.t0) + u32::from(tier_weights.t1) + u32::from(tier_weights.t2))
            .max(1);
    let t0_b = ((content_budget as u32 * u32::from(tier_weights.t0)) / sum_w)
        .clamp(ANCHOR_MIN_T0_FLOOR as u32, 620) as usize;
    let remain = content_budget.saturating_sub(t0_b);
    let t12_sum = (u32::from(tier_weights.t1) + u32::from(tier_weights.t2)).max(1);
    let t2_b = ((remain as u32 * u32::from(tier_weights.t2)) / t12_sum)
        .max(ANCHOR_MIN_T2_RESERVED as u32)
        .min(remain.saturating_sub(200) as u32) as usize;
    let t1_b = remain.saturating_sub(t2_b);
    (t0_b, t1_b, t2_b)
}

/// Formats `[T0 Charter ...]` with single-line normalized `Goal:`, charter files, and notes budget.
pub fn format_t0_charter_anchor_line(
    t0_weight: u8,
    common_goal: &str,
    tier0_charter_files: &[String],
    charter_notes: &[String],
    isolated: bool,
    t0_budget: usize,
) -> String {
    let charter_files = tier0_charter_files
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(",");
    let clean_goal = clip_anchor_chars_budget(common_goal, 260);
    let notes: Vec<String> = charter_notes
        .iter()
        .map(|s| clip_anchor_chars_budget(s.trim(), 120))
        .filter(|s| !s.is_empty())
        .take(5)
        .collect();
    let baseline_rule = if isolated {
        "respect workspace charter, secret redaction, three-dir isolation & manual draft completion"
    } else {
        "no silent violation of workspace architecture, secret redaction, three-dir isolation, or manual draft completion"
    };
    let t0_base_raw = if charter_files.is_empty() {
        format!("[T0 Charter (Weight {t0_weight})] Goal: {clean_goal} | Rules: {baseline_rule}.")
    } else {
        format!(
            "[T0 Charter (Weight {t0_weight})] Goal: {clean_goal} | Must obey: {charter_files} ({baseline_rule})."
        )
    };
    if notes.is_empty() {
        clip_anchor_chars_budget(&t0_base_raw, t0_budget)
    } else {
        let notes_suffix = format!(" | Notes: {}", notes.join("; "));
        let notes_cap = (t0_budget / 3).clamp(110, 200);
        let fitted_notes = clip_anchor_chars_budget(&notes_suffix, notes_cap);
        let base_cap = t0_budget.saturating_sub(fitted_notes.chars().count());
        let fitted_base = clip_anchor_chars_budget(&t0_base_raw, base_cap);
        format!("{fitted_base}{fitted_notes}")
    }
}

/// Fits a list of file paths within `budget` characters, stopping on whole-path boundaries.
pub fn fit_t2_index_files(files: &[String], budget: usize) -> String {
    let mut entries: Vec<&str> = files
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .collect();
    if entries.is_empty() {
        entries.push("README.md");
    }
    let full = entries.join(",");
    if full.chars().count() <= budget {
        return full;
    }
    let mut kept: Vec<&str> = Vec::new();
    let mut used_chars = 0usize;
    for (i, &p) in entries.iter().enumerate() {
        let sep = if kept.is_empty() { 0 } else { 1 };
        let p_len = p.chars().count();
        let rem = entries.len().saturating_sub(i + 1);
        let suffix_len = if rem > 0 {
            format!(",+{rem}").chars().count()
        } else {
            0
        };
        if used_chars + sep + p_len + suffix_len <= budget {
            used_chars += sep + p_len;
            kept.push(p);
        } else {
            break;
        }
    }
    if kept.is_empty() {
        let rem = entries.len().saturating_sub(1);
        let suffix = if rem > 0 {
            format!(",+{rem}")
        } else {
            String::new()
        };
        let suffix_len = suffix.chars().count();
        return if rem > 0 && budget > suffix_len + 4 {
            format!(
                "{}{suffix}",
                clip_anchor_chars_budget(entries[0], budget - suffix_len)
            )
        } else {
            clip_anchor_chars_budget(entries[0], budget)
        };
    }
    let rem = entries.len().saturating_sub(kept.len());
    if rem > 0 {
        format!("{},+{rem}", kept.join(","))
    } else {
        kept.join(",")
    }
}

/// Formats `[T2 Memory (Weight ...)]` identically for runtime injection and refresh preview.
pub fn format_t2_memory_anchor_line(
    t2_weight: u8,
    tier2_index_files: &[String],
    pinned_t2_notes: &[String],
    recent_items: &[String],
    budget: usize,
) -> String {
    let prefix = format!("[T2 Memory (Weight {t2_weight})] Index: ");
    let pinned_t2: Vec<String> = pinned_t2_notes
        .iter()
        .map(|s| clip_anchor_chars_budget(s.trim(), 120))
        .filter(|s| !s.is_empty())
        .take(5)
        .collect();
    let prefix_len = prefix.chars().count();
    let recent_hdr_len = " | Recent: ".chars().count();
    let total_recent_len = if recent_items.is_empty() {
        4
    } else {
        recent_items
            .iter()
            .map(|s| s.chars().count())
            .sum::<usize>()
            + recent_items.len().saturating_sub(1) * 2
    };

    let (index_budget, pinned_budget) = if pinned_t2.is_empty() {
        let idx_b = if recent_items.is_empty() {
            budget
                .saturating_sub(prefix_len + recent_hdr_len + 4)
                .max(budget.min(32))
        } else {
            let min_recent_keep = total_recent_len.min(48);
            let avail_idx = budget.saturating_sub(prefix_len + recent_hdr_len + min_recent_keep);
            ((budget * 40) / 100)
                .clamp(budget.min(32), 160)
                .min(avail_idx.max(budget.min(24)))
        };
        (idx_b, 0usize)
    } else {
        let min_recent_keep = if recent_items.is_empty() {
            4
        } else {
            total_recent_len.min(48)
        };
        let avail_idx_and_pin =
            budget.saturating_sub(prefix_len + recent_hdr_len + min_recent_keep);
        let raw_idx = ((budget * 40) / 100).clamp(budget.min(32), 160);
        let raw_pin = ((budget * 28) / 100).clamp(budget.min(28), 120);
        if raw_idx + raw_pin <= avail_idx_and_pin {
            (raw_idx, raw_pin)
        } else {
            let idx_b = ((avail_idx_and_pin * 58) / 100).max(avail_idx_and_pin.min(24));
            let pin_b = avail_idx_and_pin.saturating_sub(idx_b);
            (idx_b, pin_b)
        }
    };

    let idx_desc = fit_t2_index_files(tier2_index_files, index_budget);
    let pinned_desc = if pinned_t2.is_empty() || pinned_budget <= 12 {
        String::new()
    } else {
        let pinned_raw = format!(" | Pinned: {}", pinned_t2.join("; "));
        clip_anchor_chars_budget(&pinned_raw, pinned_budget)
    };
    let base_head = format!("{prefix}{idx_desc}{pinned_desc}");
    if recent_items.is_empty() {
        return clip_anchor_chars_budget(&format!("{base_head} | Recent: none"), budget);
    }
    let head = format!("{base_head} | Recent: ");
    let rem = budget.saturating_sub(head.chars().count());
    if rem < 16 {
        return clip_anchor_chars_budget(&base_head, budget);
    }
    let mut packed: Vec<String> = Vec::new();
    let mut used = 0usize;
    for (idx, item) in recent_items.iter().enumerate() {
        let sep = if idx == 0 { 0 } else { 2 };
        let left = rem.saturating_sub(used);
        let item_len = item.chars().count();
        if left >= sep + item_len {
            packed.push(item.clone());
            used += sep + item_len;
        } else if idx == 0 && left >= 16 {
            packed.push(clip_anchor_chars_budget(item, left));
            break;
        } else if idx > 0 && left >= sep + 36 {
            packed.push(clip_anchor_chars_budget(item, left - sep));
            break;
        } else {
            break;
        }
    }
    if packed.is_empty() {
        clip_anchor_chars_budget(&base_head, budget)
    } else {
        clip_anchor_chars_budget(&format!("{head}{}", packed.join("; ")), budget)
    }
}

/// Formats T1 feature descriptors (with whole-path boundary safety) and Guard summary.
pub fn format_t1_features_and_guards_with_platform<F>(
    manifest: &WorkspaceContextManifest,
    matched: &[&FeatureContextEntry],
    gov_policy: Option<&EffectiveGovernancePolicy>,
    dedup_tier2: bool,
    platform_matches: F,
) -> (Option<String>, Option<String>)
where
    F: Fn(&[String]) -> bool,
{
    let mut higher_tier_specs: HashSet<String> = manifest
        .tier0_charter_files
        .iter()
        .chain(if dedup_tier2 {
            manifest.tier2_index_files.as_slice()
        } else {
            &[]
        })
        .map(|p| normalize_anchor_rel_path(p))
        .filter(|p| !p.is_empty())
        .collect();
    let feat_desc = if matched.is_empty() {
        None
    } else {
        Some(
            matched
                .iter()
                .map(|f| {
                    let fw = f.weight.clamp(1, 100);
                    let w_suffix = if fw != 80 {
                        format!("[w={fw}]")
                    } else {
                        String::new()
                    };
                    const MAX_INLINE_SPECS_PER_FEATURE: usize = 4;
                    let mut filtered_specs = Vec::new();
                    for sp in &f.spec_files {
                        let norm = normalize_anchor_rel_path(sp);
                        if !norm.is_empty() && higher_tier_specs.insert(norm) {
                            filtered_specs.push(sp.trim());
                        }
                    }
                    if filtered_specs.is_empty() {
                        format!("{}{}", f.feature_key, w_suffix)
                    } else {
                        let overflow = filtered_specs
                            .len()
                            .saturating_sub(MAX_INLINE_SPECS_PER_FEATURE);
                        let shown = &filtered_specs
                            [..filtered_specs.len().min(MAX_INLINE_SPECS_PER_FEATURE)];
                        let spec_list = if overflow > 0 {
                            format!("{},+{overflow}", shown.join(","))
                        } else {
                            shown.join(",")
                        };
                        format!("{}{}({})", f.feature_key, w_suffix, spec_list)
                    }
                })
                .collect::<Vec<_>>()
                .join("; "),
        )
    };

    let active_auto_rules: Vec<&EffectiveGuardRule> = gov_policy
        .map(|gov| {
            gov.guard_rules
                .iter()
                .filter(|r| r.auto_run && platform_matches(&r.platforms))
                .collect()
        })
        .unwrap_or_default();
    let active_auto_subcmds: HashSet<String> = active_auto_rules
        .iter()
        .flat_map(|r| split_shell_subcommands(&r.command))
        .collect();
    let active_auto_whole: HashSet<String> = active_auto_rules
        .iter()
        .map(|r| normalize_shell_cmd_whitespace(&r.command))
        .filter(|c| !c.is_empty())
        .collect();

    let mut guards: Vec<String> = Vec::new();
    let mut seen_guards: HashSet<String> = HashSet::new();
    for f in matched {
        let mut feat_added = 0usize;
        for cmd in &f.test_commands {
            if feat_added >= 2 {
                break;
            }
            let trimmed = cmd.trim();
            if trimmed.is_empty() {
                continue;
            }
            let norm = normalize_shell_cmd_whitespace(trimmed);
            let subcmds = split_shell_subcommands(trimmed);
            let covered_by_gov = active_auto_whole.contains(&norm)
                || (!subcmds.is_empty()
                    && subcmds.iter().all(|sc| active_auto_subcmds.contains(sc)));
            if !covered_by_gov && seen_guards.insert(norm) {
                guards.push(trimmed.to_string());
                feat_added += 1;
            }
        }
    }
    if !active_auto_rules.is_empty() {
        let auto_rule_ids: Vec<&str> = active_auto_rules
            .iter()
            .map(|r| r.rule_id.as_str())
            .collect();
        guards.push(format!(
            "AgentManagedGuards({}) [auto-run post-turn; prefer targeted tests in-turn]",
            auto_rule_ids.join(",")
        ));
    }
    let guard_desc = (!guards.is_empty()).then(|| guards.join("; "));
    (feat_desc, guard_desc)
}

/// Fits a list of feature segments on whole-feature / whole-path boundaries without cutting a path mid-name.
pub fn fit_t1_features_whole_boundary(
    prefix: &str,
    feature_segments: &[String],
    guard_desc: Option<&str>,
    budget: usize,
) -> String {
    let guard_suffix = guard_desc
        .filter(|g| !g.trim().is_empty())
        .map(|g| format!(" | Guard: {}", g.trim()))
        .unwrap_or_default();
    if feature_segments.is_empty() {
        return clip_anchor_chars_budget(&format!("{prefix}{guard_suffix}"), budget);
    }
    let full = format!(
        "{prefix} Features: {}{guard_suffix}",
        feature_segments.join("; ")
    );
    if full.chars().count() <= budget {
        return full;
    }
    let fixed_len = format!("{prefix} Features: ").chars().count() + guard_suffix.chars().count();
    let avail = budget.saturating_sub(fixed_len);
    let mut kept = Vec::new();
    let mut used = 0usize;
    for (idx, seg) in feature_segments.iter().enumerate() {
        let sep = if kept.is_empty() { 0 } else { 2 };
        let rem = feature_segments.len().saturating_sub(idx + 1);
        let overflow_len = if rem > 0 {
            format!(",+{rem}").chars().count()
        } else {
            0
        };
        let seg_len = seg.chars().count();
        if used + sep + seg_len + overflow_len <= avail {
            used += sep + seg_len;
            kept.push(seg.as_str());
        } else {
            break;
        }
    }
    if kept.is_empty() {
        let rem = feature_segments.len().saturating_sub(1);
        let overflow = if rem > 0 {
            format!(",+{rem}")
        } else {
            String::new()
        };
        // Strip inline paths before mid-path truncation so paths are never sliced mid-name.
        let key_only = feature_segments[0]
            .split_once('(')
            .map(|(k, _)| k)
            .unwrap_or(feature_segments[0].as_str());
        return clip_anchor_chars_budget(
            &format!("{prefix} Features: {key_only}{overflow}{guard_suffix}"),
            budget,
        );
    }
    let rem = feature_segments.len().saturating_sub(kept.len());
    let overflow = if rem > 0 {
        format!(",+{rem}")
    } else {
        String::new()
    };
    clip_anchor_chars_budget(
        &format!(
            "{prefix} Features: {}{overflow}{guard_suffix}",
            kept.join("; ")
        ),
        budget,
    )
}

/// Formats the canonical `[Harvest Contract]` footer line shared between runtime and preview.
pub fn format_harvest_contract_line(
    task_id: &str,
    is_multi_repo: bool,
    has_governance_policy: bool,
) -> String {
    let stop_hint = if has_governance_policy {
        ", review_verdict: LGTM|NEEDS_FIX|BLOCKED, severity_counts: {p0,p1,p2} (NEEDS_FIX/P0/P1=>PARTIAL|BLOCKED)"
    } else {
        ""
    };
    let deliverables = if is_multi_repo {
        "deliverables: {workspace_docs[], data_repo_commits{}, release_tag}"
    } else {
        "deliverables: {workspace_docs[], data_repo_commit, release_tag}"
    };
    format!(
        "[Harvest Contract] End with ```taskflow-harvest JSON (scope: include {task_id}, goal_alignment: PASS|INTENTIONAL_CHANGE|PARTIAL|BLOCKED, change_kind: FEATURE|BUGFIX|REFACTOR_OPS|RESEARCH_QA, summary, {deliverables}, verification[], open_items[], needs_human_action?: {{kind: PLAN_CONFIRM|INFO_SUPPLEMENT, title, summary, options[], priority?}}, handoff_drafts?: [{{title,summary,reason_outside_workspace,target_workspace_hint?}}]{stop_hint} — in-scope technical gaps only, not user approval; cross-ws leftovers -> handoff_drafts[])."
    )
}
