//! v2.21 Phase 3 unified governance & knowledge proposal engine DTOs,
//! autonomy-level policies, and shared-binding sync/cold state records.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::self_inspection::OriginSyncMode;
use crate::shared_context::{SharedBindingSyncHealth, SharedMaterializationMode};

pub const DEFAULT_COLD_BINDING_ZERO_HIT_TURNS: u32 = 30;
pub const MIN_COLD_BINDING_ZERO_HIT_TURNS: u32 = 5;
pub const MAX_COLD_BINDING_ZERO_HIT_TURNS: u32 = 200;
pub const MIN_PER_BINDING_MAX_BYTES: u64 = 65_536;
pub const DEFAULT_PROPOSAL_REJECT_COOLDOWN_HOURS: u32 = 24 * 7;

/// Kind of unified governance / shared-knowledge proposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GovernanceKnowledgeProposalKind {
    #[default]
    GovRuleMergeOrAdd,
    GovRuleRetireSubsumed,
    GovRuleMarkerFix,
    GovAutoBindWorkspace,
    GovWorkspaceGuardHygiene,
    SharedPackAutoRefreshBlocked,
    SharedPackPromoteFromExport,
    SharedBindingAutoAttach,
    SharedBindingColdCleanup,
    SharedBindingUnpinUpgrade,
}

impl GovernanceKnowledgeProposalKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::GovRuleMergeOrAdd => "GOV_RULE_MERGE_OR_ADD",
            Self::GovRuleRetireSubsumed => "GOV_RULE_RETIRE_SUBSUMED",
            Self::GovRuleMarkerFix => "GOV_RULE_MARKER_FIX",
            Self::GovAutoBindWorkspace => "GOV_AUTO_BIND_WORKSPACE",
            Self::GovWorkspaceGuardHygiene => "GOV_WORKSPACE_GUARD_HYGIENE",
            Self::SharedPackAutoRefreshBlocked => "SHARED_PACK_AUTO_REFRESH_BLOCKED",
            Self::SharedPackPromoteFromExport => "SHARED_PACK_PROMOTE_FROM_EXPORT",
            Self::SharedBindingAutoAttach => "SHARED_BINDING_AUTO_ATTACH",
            Self::SharedBindingColdCleanup => "SHARED_BINDING_COLD_CLEANUP",
            Self::SharedBindingUnpinUpgrade => "SHARED_BINDING_UNPIN_UPGRADE",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "GOV_RULE_MERGE_OR_ADD" => Some(Self::GovRuleMergeOrAdd),
            "GOV_RULE_RETIRE_SUBSUMED" => Some(Self::GovRuleRetireSubsumed),
            "GOV_RULE_MARKER_FIX" => Some(Self::GovRuleMarkerFix),
            "GOV_AUTO_BIND_WORKSPACE" => Some(Self::GovAutoBindWorkspace),
            "GOV_WORKSPACE_GUARD_HYGIENE" => Some(Self::GovWorkspaceGuardHygiene),
            "SHARED_PACK_AUTO_REFRESH_BLOCKED" => Some(Self::SharedPackAutoRefreshBlocked),
            "SHARED_PACK_PROMOTE_FROM_EXPORT" => Some(Self::SharedPackPromoteFromExport),
            "SHARED_BINDING_AUTO_ATTACH" => Some(Self::SharedBindingAutoAttach),
            "SHARED_BINDING_COLD_CLEANUP" => Some(Self::SharedBindingColdCleanup),
            "SHARED_BINDING_UNPIN_UPGRADE" => Some(Self::SharedBindingUnpinUpgrade),
            _ => None,
        }
    }

    /// Returns `true` when this proposal kind is strictly mandatory L2 (human approval required).
    pub fn is_mandatory_l2(self) -> bool {
        matches!(
            self,
            Self::GovWorkspaceGuardHygiene
                | Self::SharedPackAutoRefreshBlocked
                | Self::SharedPackPromoteFromExport
                | Self::SharedBindingColdCleanup
                | Self::SharedBindingUnpinUpgrade
        )
    }
}

/// Checks whether a policy override key represents a mandatory-L2 guardrail that cannot be
/// downgraded to `L0_AUTO_SILENT` or `L1_AUTO_VERIFIED_ROLLBACKABLE`.
pub fn is_mandatory_l2_override_key(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_uppercase().as_str(),
        "GOV_WORKSPACE_GUARD_HYGIENE"
            | "SHARED_PACK_AUTO_REFRESH_BLOCKED"
            | "SHARED_PACK_PROMOTE_FROM_EXPORT"
            | "SHARED_BINDING_COLD_CLEANUP"
            | "SHARED_BINDING_UNPIN_UPGRADE"
            | "GOV_RULE_MERGE_OR_ADD_REQUIRED"
            | "P0_INVARIANTS"
            | "CROSS_GROUP_VISIBILITY"
    )
}

/// Three-tier autonomy level per Design v2.21 §3.2.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AutonomyLevel {
    L0AutoSilent,
    L1AutoVerifiedRollbackable,
    #[default]
    L2HumanApprovalRequired,
}

impl AutonomyLevel {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::L0AutoSilent => "L0_AUTO_SILENT",
            Self::L1AutoVerifiedRollbackable => "L1_AUTO_VERIFIED_ROLLBACKABLE",
            Self::L2HumanApprovalRequired => "L2_HUMAN_APPROVAL_REQUIRED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "L0_AUTO_SILENT" => Some(Self::L0AutoSilent),
            "L1_AUTO_VERIFIED_ROLLBACKABLE" => Some(Self::L1AutoVerifiedRollbackable),
            "L2_HUMAN_APPROVAL_REQUIRED" => Some(Self::L2HumanApprovalRequired),
            _ => None,
        }
    }
}

/// Lifecycle status of a governance/knowledge proposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ProposalStatus {
    #[default]
    Pending,
    AutoApplied,
    ApprovedApplied,
    Rejected,
    RolledBack,
    Superseded,
}

impl ProposalStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::AutoApplied => "AUTO_APPLIED",
            Self::ApprovedApplied => "APPROVED_APPLIED",
            Self::Rejected => "REJECTED",
            Self::RolledBack => "ROLLED_BACK",
            Self::Superseded => "SUPERSEDED",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "PENDING" => Some(Self::Pending),
            "AUTO_APPLIED" => Some(Self::AutoApplied),
            "APPROVED_APPLIED" => Some(Self::ApprovedApplied),
            "REJECTED" => Some(Self::Rejected),
            "ROLLED_BACK" => Some(Self::RolledBack),
            "SUPERSEDED" => Some(Self::Superseded),
            _ => None,
        }
    }
}

/// Target entity kind referenced by a proposal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ProposalTargetKind {
    #[default]
    GovernanceProfile,
    KnowledgePack,
    WorkspaceBinding,
}

impl ProposalTargetKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::GovernanceProfile => "GOVERNANCE_PROFILE",
            Self::KnowledgePack => "KNOWLEDGE_PACK",
            Self::WorkspaceBinding => "WORKSPACE_BINDING",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "GOVERNANCE_PROFILE" => Some(Self::GovernanceProfile),
            "KNOWLEDGE_PACK" => Some(Self::KnowledgePack),
            "WORKSPACE_BINDING" => Some(Self::WorkspaceBinding),
            _ => None,
        }
    }
}

/// Failure policy when Pre-Turn Freshness Barrier times out or target node is unreachable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FreshnessBarrierFailurePolicy {
    #[default]
    WarnAndProceed,
    BlockOnRequiredGov,
}

impl FreshnessBarrierFailurePolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::WarnAndProceed => "WARN_AND_PROCEED",
            Self::BlockOnRequiredGov => "BLOCK_ON_REQUIRED_GOV",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "WARN_AND_PROCEED" => Some(Self::WarnAndProceed),
            "BLOCK_ON_REQUIRED_GOV" => Some(Self::BlockOnRequiredGov),
            _ => None,
        }
    }
}

/// Unified proposal record stored in `governance_knowledge_proposals`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct GovernanceKnowledgeProposal {
    #[serde(default)]
    pub proposal_id: String,
    #[serde(default)]
    pub fingerprint: String,
    #[serde(default)]
    pub kind: GovernanceKnowledgeProposalKind,
    #[serde(default)]
    pub autonomy_level: AutonomyLevel,
    #[serde(default)]
    pub target_kind: ProposalTargetKind,
    #[serde(default)]
    pub target_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub diff_json: serde_json::Value,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    #[serde(default)]
    pub budget_impact_json: serde_json::Value,
    #[serde(default)]
    pub reason_evidence_json: serde_json::Value,
    #[serde(default)]
    pub base_revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollback_snapshot_json: Option<serde_json::Value>,
    #[serde(default)]
    pub status: ProposalStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown_until: Option<String>,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
}

/// Input payload for upserting a pending proposal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct UpsertPendingProposalInput {
    #[serde(default)]
    pub fingerprint: String,
    #[serde(default)]
    pub kind: GovernanceKnowledgeProposalKind,
    #[serde(default)]
    pub autonomy_level: AutonomyLevel,
    #[serde(default)]
    pub target_kind: ProposalTargetKind,
    #[serde(default)]
    pub target_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub diff_json: serde_json::Value,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    #[serde(default)]
    pub budget_impact_json: serde_json::Value,
    #[serde(default)]
    pub reason_evidence_json: serde_json::Value,
    #[serde(default)]
    pub base_revision: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ProposalSummaryCounts {
    #[serde(default)]
    pub pending_l2: u64,
    #[serde(default)]
    pub auto_applied_l1: u64,
    #[serde(default)]
    pub approved_applied: u64,
    #[serde(default)]
    pub rejected: u64,
    #[serde(default)]
    pub rolled_back: u64,
    #[serde(default)]
    pub quota_isolated_or_stale_bindings: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct ListProposalsResponse {
    #[serde(default)]
    pub proposals: Vec<GovernanceKnowledgeProposal>,
    #[serde(default)]
    pub total: u64,
    #[serde(default)]
    pub summary: ProposalSummaryCounts,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ProposalDryRunResult {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub conflict: bool,
    #[serde(default)]
    pub redaction_hits: usize,
    #[serde(default)]
    pub budget_ok: bool,
    #[serde(default)]
    pub requires_replace_target: bool,
    #[serde(default)]
    pub t0_chars_before: usize,
    #[serde(default)]
    pub t0_chars_after: usize,
    #[serde(default)]
    pub binding_bytes_before: u64,
    #[serde(default)]
    pub binding_bytes_after: u64,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ApplyProposalRequest {
    #[serde(default)]
    pub replace_target_index: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RejectProposalRequest {
    #[serde(default)]
    pub cooldown_hours: Option<u32>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Singleton settings row stored in `automation_policy_settings`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutomationPolicySettings {
    #[serde(default)]
    pub origin_default_sync_mode: OriginSyncMode,
    #[serde(default)]
    pub auto_bind_autonomy_level: AutonomyLevel,
    #[serde(default)]
    pub freshness_barrier_failure_policy: FreshnessBarrierFailurePolicy,
    #[serde(default = "default_per_binding_max_bytes")]
    pub per_binding_max_bytes: u64,
    #[serde(default = "default_cold_binding_zero_hit_turns")]
    pub cold_binding_zero_hit_turns: u32,
    #[serde(default)]
    pub kind_autonomy_overrides: std::collections::BTreeMap<String, AutonomyLevel>,
    #[serde(default)]
    pub updated_at: String,
}

fn default_per_binding_max_bytes() -> u64 {
    crate::shared_context::PER_BINDING_MAX_BYTES as u64
}

fn default_cold_binding_zero_hit_turns() -> u32 {
    DEFAULT_COLD_BINDING_ZERO_HIT_TURNS
}

impl Default for AutomationPolicySettings {
    fn default() -> Self {
        Self {
            origin_default_sync_mode: OriginSyncMode::Manual,
            auto_bind_autonomy_level: AutonomyLevel::L2HumanApprovalRequired,
            freshness_barrier_failure_policy: FreshnessBarrierFailurePolicy::WarnAndProceed,
            per_binding_max_bytes: default_per_binding_max_bytes(),
            cold_binding_zero_hit_turns: DEFAULT_COLD_BINDING_ZERO_HIT_TURNS,
            kind_autonomy_overrides: std::collections::BTreeMap::new(),
            updated_at: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct UpdateAutomationPolicySettingsRequest {
    #[serde(default)]
    pub origin_default_sync_mode: Option<OriginSyncMode>,
    #[serde(default)]
    pub auto_bind_autonomy_level: Option<AutonomyLevel>,
    #[serde(default)]
    pub freshness_barrier_failure_policy: Option<FreshnessBarrierFailurePolicy>,
    #[serde(default)]
    pub per_binding_max_bytes: Option<u64>,
    #[serde(default)]
    pub cold_binding_zero_hit_turns: Option<u32>,
    #[serde(default)]
    pub kind_autonomy_overrides: BTreeMap<String, AutonomyLevel>,
}

/// Per-binding sync health & cold-binding telemetry row stored in `shared_binding_sync_states`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SharedBindingSyncStateRecord {
    #[serde(default)]
    pub workspace_id: String,
    #[serde(default)]
    pub alias: String,
    #[serde(default)]
    pub binding_health_status: SharedBindingSyncHealth,
    #[serde(default)]
    pub materialization_mode: SharedMaterializationMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sync_error: Option<String>,
    #[serde(default)]
    pub zero_hit_streak: u32,
    #[serde(default)]
    pub is_cold: bool,
    #[serde(default)]
    pub updated_at: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proposal_serde_defaults_and_mandatory_l2_checks() {
        let p: GovernanceKnowledgeProposal = serde_json::from_str("{}").unwrap();
        assert_eq!(p.status, ProposalStatus::Pending);
        assert_eq!(p.autonomy_level, AutonomyLevel::L2HumanApprovalRequired);
        assert_eq!(p.kind, GovernanceKnowledgeProposalKind::GovRuleMergeOrAdd);
        assert_eq!(p.target_kind, ProposalTargetKind::GovernanceProfile);

        assert!(GovernanceKnowledgeProposalKind::SharedPackAutoRefreshBlocked.is_mandatory_l2());
        assert!(GovernanceKnowledgeProposalKind::SharedPackPromoteFromExport.is_mandatory_l2());
        assert!(GovernanceKnowledgeProposalKind::SharedBindingColdCleanup.is_mandatory_l2());
        assert!(GovernanceKnowledgeProposalKind::SharedBindingUnpinUpgrade.is_mandatory_l2());
        assert!(!GovernanceKnowledgeProposalKind::GovRuleMarkerFix.is_mandatory_l2());
        assert!(!GovernanceKnowledgeProposalKind::SharedBindingAutoAttach.is_mandatory_l2());

        assert!(is_mandatory_l2_override_key("p0_invariants"));
        assert!(is_mandatory_l2_override_key("CROSS_GROUP_VISIBILITY"));
        assert!(is_mandatory_l2_override_key(
            "GOV_RULE_MERGE_OR_ADD_REQUIRED"
        ));
        assert!(!is_mandatory_l2_override_key("GOV_RULE_MARKER_FIX"));

        let s: AutomationPolicySettings = serde_json::from_str("{}").unwrap();
        assert_eq!(s.origin_default_sync_mode, OriginSyncMode::Manual);
        assert_eq!(
            s.auto_bind_autonomy_level,
            AutonomyLevel::L2HumanApprovalRequired
        );
        assert_eq!(
            s.freshness_barrier_failure_policy,
            FreshnessBarrierFailurePolicy::WarnAndProceed
        );
        assert_eq!(s.cold_binding_zero_hit_turns, 30);
    }
}
