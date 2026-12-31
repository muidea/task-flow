//! v2.21 Phase 3 persistence layer for `governance_knowledge_proposals`,
//! `shared_binding_sync_states`, and `automation_policy_settings`.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Utc};
use sqlx::{FromRow, SqliteConnection};
use taskflow_proto::{
    AutomationPolicySettings, AutonomyLevel, DEFAULT_COLD_BINDING_ZERO_HIT_TURNS,
    DEFAULT_PROPOSAL_REJECT_COOLDOWN_HOURS, FreshnessBarrierFailurePolicy,
    GovernanceKnowledgeProposal, GovernanceKnowledgeProposalKind, ListProposalsResponse,
    MAX_COLD_BINDING_ZERO_HIT_TURNS, MAX_WORKSPACE_SHARED_TOTAL_BYTES,
    MIN_COLD_BINDING_ZERO_HIT_TURNS, MIN_PER_BINDING_MAX_BYTES, OriginSyncMode, ProposalStatus,
    ProposalSummaryCounts, ProposalTargetKind, SharedBindingSyncHealth,
    SharedBindingSyncStateRecord, SharedMaterializationMode, TaskFlowError, TaskFlowResult,
    UpdateAutomationPolicySettingsRequest, UpsertPendingProposalInput,
    is_mandatory_l2_override_key,
};
use uuid::Uuid;

use crate::repo::{TaskFlowRepo, db_err, now_utc_str};

fn json_err(e: serde_json::Error) -> TaskFlowError {
    TaskFlowError::Internal(format!("json serialize failed: {e}"))
}

fn gen_proposal_id() -> String {
    let raw = Uuid::new_v4().simple().to_string();
    format!("GKP-{}", raw[..12].to_ascii_uppercase())
}

fn parse_rfc3339_utc(raw: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw.trim())
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

#[derive(FromRow)]
struct ProposalRow {
    proposal_id: String,
    fingerprint: String,
    kind: String,
    autonomy_level: String,
    target_kind: String,
    target_id: String,
    title: String,
    summary: String,
    diff_json: String,
    affected_workspace_ids_json: String,
    budget_impact_json: String,
    reason_evidence_json: String,
    base_revision: i64,
    applied_revision: Option<i64>,
    rollback_snapshot_json: Option<String>,
    status: String,
    cooldown_until: Option<String>,
    created_at: String,
    updated_at: String,
}

impl ProposalRow {
    fn into_model(self) -> GovernanceKnowledgeProposal {
        GovernanceKnowledgeProposal {
            proposal_id: self.proposal_id,
            fingerprint: self.fingerprint,
            kind: GovernanceKnowledgeProposalKind::parse(&self.kind).unwrap_or_default(),
            autonomy_level: AutonomyLevel::parse(&self.autonomy_level).unwrap_or_default(),
            target_kind: ProposalTargetKind::parse(&self.target_kind).unwrap_or_default(),
            target_id: self.target_id,
            title: self.title,
            summary: self.summary,
            diff_json: serde_json::from_str(&self.diff_json)
                .unwrap_or_else(|_| serde_json::json!({})),
            affected_workspace_ids: serde_json::from_str(&self.affected_workspace_ids_json)
                .unwrap_or_default(),
            budget_impact_json: serde_json::from_str(&self.budget_impact_json)
                .unwrap_or_else(|_| serde_json::json!({})),
            reason_evidence_json: serde_json::from_str(&self.reason_evidence_json)
                .unwrap_or_else(|_| serde_json::json!({})),
            base_revision: self.base_revision,
            applied_revision: self.applied_revision,
            rollback_snapshot_json: self
                .rollback_snapshot_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok()),
            status: ProposalStatus::parse(&self.status).unwrap_or_default(),
            cooldown_until: self.cooldown_until,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

#[derive(FromRow)]
struct AutomationPolicyRow {
    origin_default_sync_mode: String,
    auto_bind_autonomy_level: String,
    freshness_barrier_failure_policy: String,
    per_binding_max_bytes: i64,
    cold_binding_zero_hit_turns: i64,
    kind_autonomy_overrides_json: String,
    updated_at: String,
}

impl AutomationPolicyRow {
    fn into_model(self) -> AutomationPolicySettings {
        let kind_autonomy_overrides: BTreeMap<String, AutonomyLevel> =
            serde_json::from_str(&self.kind_autonomy_overrides_json).unwrap_or_default();
        AutomationPolicySettings {
            origin_default_sync_mode: OriginSyncMode::parse(&self.origin_default_sync_mode)
                .unwrap_or(OriginSyncMode::Manual),
            auto_bind_autonomy_level: AutonomyLevel::parse(&self.auto_bind_autonomy_level)
                .unwrap_or(AutonomyLevel::L2HumanApprovalRequired),
            freshness_barrier_failure_policy: FreshnessBarrierFailurePolicy::parse(
                &self.freshness_barrier_failure_policy,
            )
            .unwrap_or(FreshnessBarrierFailurePolicy::WarnAndProceed),
            per_binding_max_bytes: (self
                .per_binding_max_bytes
                .max(MIN_PER_BINDING_MAX_BYTES as i64) as u64)
                .min(MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64),
            cold_binding_zero_hit_turns: if self.cold_binding_zero_hit_turns <= 0 {
                DEFAULT_COLD_BINDING_ZERO_HIT_TURNS
            } else {
                (self.cold_binding_zero_hit_turns as u32).clamp(
                    MIN_COLD_BINDING_ZERO_HIT_TURNS,
                    MAX_COLD_BINDING_ZERO_HIT_TURNS,
                )
            },
            kind_autonomy_overrides,
            updated_at: self.updated_at,
        }
    }
}

#[derive(FromRow)]
struct SharedBindingSyncStateRow {
    workspace_id: String,
    alias: String,
    binding_health_status: String,
    materialization_mode: String,
    last_sync_error: Option<String>,
    zero_hit_streak: i64,
    is_cold: i64,
    updated_at: String,
}

impl SharedBindingSyncStateRow {
    fn into_model(self) -> SharedBindingSyncStateRecord {
        SharedBindingSyncStateRecord {
            workspace_id: self.workspace_id,
            alias: self.alias,
            binding_health_status: SharedBindingSyncHealth::parse(&self.binding_health_status),
            materialization_mode: SharedMaterializationMode::parse(&self.materialization_mode),
            last_sync_error: self.last_sync_error,
            zero_hit_streak: self.zero_hit_streak.max(0) as u32,
            is_cold: self.is_cold != 0,
            updated_at: self.updated_at,
        }
    }
}

const PROPOSAL_SELECT_COLS: &str = r#"
    proposal_id, fingerprint, kind, autonomy_level, target_kind, target_id,
    title, summary, diff_json, affected_workspace_ids_json, budget_impact_json,
    reason_evidence_json, base_revision, applied_revision, rollback_snapshot_json,
    status, cooldown_until, created_at, updated_at
"#;

async fn ensure_automation_policy_row_tx(
    conn: &mut SqliteConnection,
) -> TaskFlowResult<AutomationPolicyRow> {
    sqlx::query("INSERT OR IGNORE INTO automation_policy_settings (singleton_id) VALUES (1)")
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    sqlx::query_as::<_, AutomationPolicyRow>(
        r#"
        SELECT origin_default_sync_mode, auto_bind_autonomy_level,
               freshness_barrier_failure_policy, per_binding_max_bytes,
               cold_binding_zero_hit_turns, kind_autonomy_overrides_json, updated_at
        FROM automation_policy_settings
        WHERE singleton_id = 1
        "#,
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)
}

async fn upsert_pending_proposal_tx(
    conn: &mut SqliteConnection,
    input: &UpsertPendingProposalInput,
) -> TaskFlowResult<Option<(GovernanceKnowledgeProposal, bool)>> {
    let fp = input.fingerprint.trim();
    if fp.is_empty() {
        return Err(TaskFlowError::InvalidRequest(
            "proposal fingerprint cannot be empty".into(),
        ));
    }
    let now = now_utc_str();
    let now_dt = Utc::now();
    let effective_autonomy = if input.kind.is_mandatory_l2() {
        AutonomyLevel::L2HumanApprovalRequired
    } else {
        input.autonomy_level
    };
    let diff_json = serde_json::to_string(&input.diff_json).map_err(json_err)?;
    let affected_json = serde_json::to_string(&input.affected_workspace_ids).map_err(json_err)?;
    let budget_json = serde_json::to_string(&input.budget_impact_json).map_err(json_err)?;
    let reason_json = serde_json::to_string(&input.reason_evidence_json).map_err(json_err)?;

    let existing_pending: Option<(String,)> = sqlx::query_as(
        "SELECT proposal_id FROM governance_knowledge_proposals WHERE fingerprint = ? AND status = 'PENDING' LIMIT 1",
    )
    .bind(fp)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;

    if let Some((pid,)) = existing_pending {
        sqlx::query(
            r#"
            UPDATE governance_knowledge_proposals
            SET kind = ?, autonomy_level = ?, target_kind = ?, target_id = ?,
                title = ?, summary = ?, diff_json = ?, affected_workspace_ids_json = ?,
                budget_impact_json = ?, reason_evidence_json = ?, base_revision = ?,
                updated_at = ?
            WHERE proposal_id = ?
            "#,
        )
        .bind(input.kind.as_str())
        .bind(effective_autonomy.as_str())
        .bind(input.target_kind.as_str())
        .bind(input.target_id.trim())
        .bind(input.title.trim())
        .bind(input.summary.trim())
        .bind(&diff_json)
        .bind(&affected_json)
        .bind(&budget_json)
        .bind(&reason_json)
        .bind(input.base_revision)
        .bind(&now)
        .bind(&pid)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        let row = sqlx::query_as::<_, ProposalRow>(&format!(
            "SELECT {PROPOSAL_SELECT_COLS} FROM governance_knowledge_proposals WHERE proposal_id = ?"
        ))
        .bind(&pid)
        .fetch_one(&mut *conn)
        .await
        .map_err(db_err)?;
        return Ok(Some((row.into_model(), false)));
    }

    // Respect reject cooldown window for this fingerprint.
    let latest_rejected: Option<(Option<String>,)> = sqlx::query_as(
        r#"
        SELECT cooldown_until
        FROM governance_knowledge_proposals
        WHERE fingerprint = ? AND status = 'REJECTED' AND cooldown_until IS NOT NULL
        ORDER BY updated_at DESC
        LIMIT 1
        "#,
    )
    .bind(fp)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    if let Some((Some(cd_str),)) = latest_rejected
        && let Some(cd_dt) = parse_rfc3339_utc(&cd_str)
        && cd_dt > now_dt
    {
        return Ok(None);
    }

    let pid = gen_proposal_id();
    sqlx::query(
        r#"
        INSERT INTO governance_knowledge_proposals (
            proposal_id, fingerprint, kind, autonomy_level, target_kind, target_id,
            title, summary, diff_json, affected_workspace_ids_json, budget_impact_json,
            reason_evidence_json, base_revision, applied_revision, rollback_snapshot_json,
            status, cooldown_until, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, 'PENDING', NULL, ?, ?)
        "#,
    )
    .bind(&pid)
    .bind(fp)
    .bind(input.kind.as_str())
    .bind(effective_autonomy.as_str())
    .bind(input.target_kind.as_str())
    .bind(input.target_id.trim())
    .bind(input.title.trim())
    .bind(input.summary.trim())
    .bind(&diff_json)
    .bind(&affected_json)
    .bind(&budget_json)
    .bind(&reason_json)
    .bind(input.base_revision)
    .bind(&now)
    .bind(&now)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    let row = sqlx::query_as::<_, ProposalRow>(&format!(
        "SELECT {PROPOSAL_SELECT_COLS} FROM governance_knowledge_proposals WHERE proposal_id = ?"
    ))
    .bind(&pid)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(Some((row.into_model(), true)))
}

impl TaskFlowRepo {
    pub async fn upsert_pending_governance_knowledge_proposal(
        &self,
        input: &UpsertPendingProposalInput,
    ) -> TaskFlowResult<Option<(GovernanceKnowledgeProposal, bool)>> {
        let mut tx = self.begin_write().await?;
        let res = upsert_pending_proposal_tx(&mut tx, input).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(res)
    }

    pub async fn get_governance_knowledge_proposal(
        &self,
        proposal_id: &str,
    ) -> TaskFlowResult<Option<GovernanceKnowledgeProposal>> {
        let row = sqlx::query_as::<_, ProposalRow>(&format!(
            "SELECT {PROPOSAL_SELECT_COLS} FROM governance_knowledge_proposals WHERE proposal_id = ?"
        ))
        .bind(proposal_id.trim())
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(ProposalRow::into_model))
    }

    pub async fn get_pending_proposal_by_fingerprint(
        &self,
        fingerprint: &str,
    ) -> TaskFlowResult<Option<GovernanceKnowledgeProposal>> {
        let fp = fingerprint.trim();
        if fp.is_empty() {
            return Ok(None);
        }
        let row = sqlx::query_as::<_, ProposalRow>(&format!(
            "SELECT {PROPOSAL_SELECT_COLS} FROM governance_knowledge_proposals WHERE fingerprint = ? AND status = 'PENDING' ORDER BY updated_at DESC, proposal_id DESC LIMIT 1"
        ))
        .bind(fp)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.map(ProposalRow::into_model))
    }

    pub async fn list_governance_knowledge_proposals(
        &self,
        status: Option<ProposalStatus>,
        kind: Option<GovernanceKnowledgeProposalKind>,
        target_id: Option<&str>,
        workspace_id: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> TaskFlowResult<ListProposalsResponse> {
        let limit = limit.clamp(1, 200) as i64;
        let offset = offset as i64;
        let mut rows = sqlx::query_as::<_, ProposalRow>(&format!(
            "SELECT {PROPOSAL_SELECT_COLS} FROM governance_knowledge_proposals ORDER BY updated_at DESC, proposal_id DESC"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        let mut summary = ProposalSummaryCounts::default();
        for r in &rows {
            match ProposalStatus::parse(&r.status).unwrap_or_default() {
                ProposalStatus::Pending => summary.pending_l2 += 1,
                ProposalStatus::AutoApplied => summary.auto_applied_l1 += 1,
                ProposalStatus::ApprovedApplied => summary.approved_applied += 1,
                ProposalStatus::Rejected => summary.rejected += 1,
                ProposalStatus::RolledBack => summary.rolled_back += 1,
                ProposalStatus::Superseded => {}
            }
        }
        let abnormal_bindings: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM shared_binding_sync_states WHERE binding_health_status IN ('QUOTA_ISOLATED', 'STALE_WARNING')",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        summary.quota_isolated_or_stale_bindings = abnormal_bindings.0.max(0) as u64;

        let target_filter = target_id.map(str::trim).filter(|s| !s.is_empty());
        let ws_filter = workspace_id.map(str::trim).filter(|s| !s.is_empty());
        let mut filtered: Vec<GovernanceKnowledgeProposal> = rows
            .drain(..)
            .map(ProposalRow::into_model)
            .filter(|p| status.is_none_or(|s| p.status == s))
            .filter(|p| kind.is_none_or(|k| p.kind == k))
            .filter(|p| target_filter.is_none_or(|t| p.target_id == t))
            .filter(|p| {
                ws_filter.is_none_or(|w| {
                    p.affected_workspace_ids.iter().any(|aw| aw == w) || p.target_id == w
                })
            })
            .collect();
        let total = filtered.len() as u64;
        let start = (offset as usize).min(filtered.len());
        let end = start.saturating_add(limit as usize).min(filtered.len());
        let proposals = filtered.drain(start..end).collect();
        Ok(ListProposalsResponse {
            proposals,
            total,
            summary,
        })
    }

    pub async fn claim_and_mark_proposal_applied(
        &self,
        proposal_id: &str,
        next_status: ProposalStatus,
        applied_revision: Option<i64>,
        rollback_snapshot_json: Option<&serde_json::Value>,
    ) -> TaskFlowResult<Option<GovernanceKnowledgeProposal>> {
        let now = now_utc_str();
        let snap_str = rollback_snapshot_json
            .map(serde_json::to_string)
            .transpose()
            .map_err(json_err)?;
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            r#"
            UPDATE governance_knowledge_proposals
            SET status = ?, applied_revision = ?, rollback_snapshot_json = ?, updated_at = ?
            WHERE proposal_id = ? AND status = 'PENDING'
            "#,
        )
        .bind(next_status.as_str())
        .bind(applied_revision)
        .bind(&snap_str)
        .bind(&now)
        .bind(proposal_id.trim())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            tx.rollback().await.map_err(db_err)?;
            return Ok(None);
        }
        let row = sqlx::query_as::<_, ProposalRow>(&format!(
            "SELECT {PROPOSAL_SELECT_COLS} FROM governance_knowledge_proposals WHERE proposal_id = ?"
        ))
        .bind(proposal_id.trim())
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(Some(row.into_model()))
    }

    pub async fn mark_proposal_rejected(
        &self,
        proposal_id: &str,
        cooldown_hours: Option<u32>,
        reason: Option<&str>,
    ) -> TaskFlowResult<Option<GovernanceKnowledgeProposal>> {
        let now_dt = Utc::now();
        let now = now_dt.to_rfc3339();
        let hrs = cooldown_hours
            .unwrap_or(DEFAULT_PROPOSAL_REJECT_COOLDOWN_HOURS)
            .clamp(1, 24 * 90);
        let cooldown_until = (now_dt + Duration::hours(hrs as i64)).to_rfc3339();
        let mut tx = self.begin_write().await?;
        let existing: Option<(String,)> = sqlx::query_as(
            "SELECT reason_evidence_json FROM governance_knowledge_proposals WHERE proposal_id = ? AND status = 'PENDING'",
        )
        .bind(proposal_id.trim())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some((ev_str,)) = existing else {
            tx.rollback().await.map_err(db_err)?;
            return Ok(None);
        };
        let mut ev_val: serde_json::Value =
            serde_json::from_str(&ev_str).unwrap_or_else(|_| serde_json::json!({}));
        if let Some(r) = reason.map(str::trim).filter(|s| !s.is_empty())
            && let Some(obj) = ev_val.as_object_mut()
        {
            obj.insert("reject_reason".to_string(), serde_json::json!(r));
        }
        let next_ev = serde_json::to_string(&ev_val).map_err(json_err)?;
        let res = sqlx::query(
            r#"
            UPDATE governance_knowledge_proposals
            SET status = 'REJECTED', cooldown_until = ?, reason_evidence_json = ?, updated_at = ?
            WHERE proposal_id = ? AND status = 'PENDING'
            "#,
        )
        .bind(&cooldown_until)
        .bind(&next_ev)
        .bind(&now)
        .bind(proposal_id.trim())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            tx.rollback().await.map_err(db_err)?;
            return Ok(None);
        }
        let row = sqlx::query_as::<_, ProposalRow>(&format!(
            "SELECT {PROPOSAL_SELECT_COLS} FROM governance_knowledge_proposals WHERE proposal_id = ?"
        ))
        .bind(proposal_id.trim())
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(Some(row.into_model()))
    }

    /// Expires a stale `PENDING` proposal by exact `fingerprint` WITHOUT setting `cooldown_until`,
    /// so once prerequisites are satisfied (e.g., upstream workspace enables context export),
    /// a fresh appliable proposal can be created immediately on the next scan.
    pub async fn expire_stale_pending_proposal_by_fingerprint(
        &self,
        fingerprint: &str,
        reason: &str,
    ) -> TaskFlowResult<Option<GovernanceKnowledgeProposal>> {
        let fp = fingerprint.trim();
        if fp.is_empty() {
            return Ok(None);
        }
        let now = Utc::now().to_rfc3339();
        let mut tx = self.begin_write().await?;
        let existing: Option<(String, String)> = sqlx::query_as(
            r#"
            SELECT proposal_id, reason_evidence_json
            FROM governance_knowledge_proposals
            WHERE fingerprint = ? AND status = 'PENDING'
            ORDER BY updated_at DESC
            LIMIT 1
            "#,
        )
        .bind(fp)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some((proposal_id, ev_str)) = existing else {
            tx.rollback().await.map_err(db_err)?;
            return Ok(None);
        };
        let mut ev_val: serde_json::Value =
            serde_json::from_str(&ev_str).unwrap_or_else(|_| serde_json::json!({}));
        if let Some(obj) = ev_val.as_object_mut() {
            let trimmed_reason = reason.trim();
            if !trimmed_reason.is_empty() {
                obj.insert(
                    "reject_reason".to_string(),
                    serde_json::json!(trimmed_reason),
                );
            }
            obj.insert("auto_expired_stale".to_string(), serde_json::json!(true));
        }
        let next_ev = serde_json::to_string(&ev_val).map_err(json_err)?;
        let res = sqlx::query(
            r#"
            UPDATE governance_knowledge_proposals
            SET status = 'REJECTED', cooldown_until = NULL, reason_evidence_json = ?, updated_at = ?
            WHERE proposal_id = ? AND status = 'PENDING'
            "#,
        )
        .bind(&next_ev)
        .bind(&now)
        .bind(&proposal_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            tx.rollback().await.map_err(db_err)?;
            return Ok(None);
        }
        let row = sqlx::query_as::<_, ProposalRow>(&format!(
            "SELECT {PROPOSAL_SELECT_COLS} FROM governance_knowledge_proposals WHERE proposal_id = ?"
        ))
        .bind(&proposal_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(Some(row.into_model()))
    }

    pub async fn mark_proposal_rolled_back(
        &self,
        proposal_id: &str,
    ) -> TaskFlowResult<Option<GovernanceKnowledgeProposal>> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let res = sqlx::query(
            r#"
            UPDATE governance_knowledge_proposals
            SET status = 'ROLLED_BACK', updated_at = ?
            WHERE proposal_id = ? AND status IN ('AUTO_APPLIED', 'APPROVED_APPLIED')
            "#,
        )
        .bind(&now)
        .bind(proposal_id.trim())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            tx.rollback().await.map_err(db_err)?;
            return Ok(None);
        }
        let row = sqlx::query_as::<_, ProposalRow>(&format!(
            "SELECT {PROPOSAL_SELECT_COLS} FROM governance_knowledge_proposals WHERE proposal_id = ?"
        ))
        .bind(proposal_id.trim())
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(Some(row.into_model()))
    }

    pub async fn get_automation_policy_settings(&self) -> TaskFlowResult<AutomationPolicySettings> {
        let mut tx = self.begin_write().await?;
        let row = ensure_automation_policy_row_tx(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(row.into_model())
    }

    pub async fn update_automation_policy_settings(
        &self,
        req: &UpdateAutomationPolicySettingsRequest,
    ) -> TaskFlowResult<AutomationPolicySettings> {
        // Hard mandatory-L2 guardrails: high-impact kinds may never be downgraded from L2.
        for (raw_key, level) in &req.kind_autonomy_overrides {
            if is_mandatory_l2_override_key(raw_key)
                && *level != AutonomyLevel::L2HumanApprovalRequired
            {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "mandatory L2 guardrail '{raw_key}' cannot be downgraded to {}",
                    level.as_str()
                )));
            }
        }
        if let Some(bytes) = req.per_binding_max_bytes
            && !(MIN_PER_BINDING_MAX_BYTES..=MAX_WORKSPACE_SHARED_TOTAL_BYTES as u64)
                .contains(&bytes)
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "per_binding_max_bytes ({bytes}) must be within {MIN_PER_BINDING_MAX_BYTES}..={MAX_WORKSPACE_SHARED_TOTAL_BYTES}"
            )));
        }
        if let Some(turns) = req.cold_binding_zero_hit_turns
            && !(MIN_COLD_BINDING_ZERO_HIT_TURNS..=MAX_COLD_BINDING_ZERO_HIT_TURNS).contains(&turns)
        {
            return Err(TaskFlowError::InvalidRequest(format!(
                "cold_binding_zero_hit_turns ({turns}) must be within {MIN_COLD_BINDING_ZERO_HIT_TURNS}..={MAX_COLD_BINDING_ZERO_HIT_TURNS}"
            )));
        }

        let mut tx = self.begin_write().await?;
        let mut cur = ensure_automation_policy_row_tx(&mut tx).await?.into_model();
        if let Some(v) = req.origin_default_sync_mode {
            cur.origin_default_sync_mode = v;
        }
        if let Some(v) = req.auto_bind_autonomy_level {
            cur.auto_bind_autonomy_level = v;
        }
        if let Some(v) = req.freshness_barrier_failure_policy {
            cur.freshness_barrier_failure_policy = v;
        }
        if let Some(v) = req.per_binding_max_bytes {
            cur.per_binding_max_bytes = v;
        }
        if let Some(v) = req.cold_binding_zero_hit_turns {
            cur.cold_binding_zero_hit_turns = v;
        }
        for (raw_key, level) in &req.kind_autonomy_overrides {
            let norm_key = raw_key.trim().to_ascii_uppercase();
            if !norm_key.is_empty() {
                cur.kind_autonomy_overrides.insert(norm_key, *level);
            }
        }
        let overrides_json = serde_json::to_string(&cur.kind_autonomy_overrides)
            .unwrap_or_else(|_| "{}".to_string());
        cur.updated_at = now_utc_str();

        sqlx::query(
            r#"
            UPDATE automation_policy_settings
            SET origin_default_sync_mode = ?,
                auto_bind_autonomy_level = ?,
                freshness_barrier_failure_policy = ?,
                per_binding_max_bytes = ?,
                cold_binding_zero_hit_turns = ?,
                kind_autonomy_overrides_json = ?,
                updated_at = ?
            WHERE singleton_id = 1
            "#,
        )
        .bind(cur.origin_default_sync_mode.as_str())
        .bind(cur.auto_bind_autonomy_level.as_str())
        .bind(cur.freshness_barrier_failure_policy.as_str())
        .bind(cur.per_binding_max_bytes as i64)
        .bind(cur.cold_binding_zero_hit_turns as i64)
        .bind(&overrides_json)
        .bind(&cur.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(cur)
    }

    pub async fn list_shared_binding_sync_states(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<SharedBindingSyncStateRecord>> {
        let rows = sqlx::query_as::<_, SharedBindingSyncStateRow>(
            r#"
            SELECT workspace_id, alias, binding_health_status, materialization_mode,
                   last_sync_error, zero_hit_streak, is_cold, updated_at
            FROM shared_binding_sync_states
            WHERE workspace_id = ?
            ORDER BY alias ASC
            "#,
        )
        .bind(workspace_id.trim())
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(SharedBindingSyncStateRow::into_model)
            .collect())
    }

    /// Upserts resolved sync health/materialization status while preserving cold-streak counters,
    /// and prunes rows whose aliases are no longer bound to the workspace.
    pub async fn upsert_shared_binding_sync_states(
        &self,
        workspace_id: &str,
        states: &[SharedBindingSyncStateRecord],
    ) -> TaskFlowResult<()> {
        let ws_id = workspace_id.trim();
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let active_aliases: BTreeSet<String> = states
            .iter()
            .map(|s| s.alias.trim().to_string())
            .filter(|a| !a.is_empty())
            .collect();
        let existing_aliases: Vec<(String,)> =
            sqlx::query_as("SELECT alias FROM shared_binding_sync_states WHERE workspace_id = ?")
                .bind(ws_id)
                .fetch_all(&mut *tx)
                .await
                .map_err(db_err)?;
        for (old_alias,) in existing_aliases {
            if !active_aliases.contains(&old_alias) {
                sqlx::query(
                    "DELETE FROM shared_binding_sync_states WHERE workspace_id = ? AND alias = ?",
                )
                .bind(ws_id)
                .bind(&old_alias)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
        }
        for st in states {
            let alias = st.alias.trim();
            if alias.is_empty() {
                continue;
            }
            sqlx::query(
                r#"
                INSERT INTO shared_binding_sync_states (
                    workspace_id, alias, binding_health_status, materialization_mode,
                    last_sync_error, zero_hit_streak, is_cold, updated_at
                ) VALUES (?, ?, ?, ?, ?, 0, 0, ?)
                ON CONFLICT(workspace_id, alias) DO UPDATE SET
                    binding_health_status = CASE
                        WHEN shared_binding_sync_states.is_cold != 0 AND excluded.binding_health_status = 'OK'
                            THEN 'COLD'
                        ELSE excluded.binding_health_status
                    END,
                    materialization_mode = excluded.materialization_mode,
                    last_sync_error = excluded.last_sync_error,
                    updated_at = excluded.updated_at
                "#,
            )
            .bind(ws_id)
            .bind(alias)
            .bind(st.binding_health_status.as_str())
            .bind(st.materialization_mode.as_str())
            .bind(st.last_sync_error.as_deref())
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    /// Updates per-binding zero-hit streaks and L0 cold demotion inside the caller's telemetry
    /// transaction. When a binding reaches `cold_binding_zero_hit_turns` consecutive zero-hit
    /// turns, marks `is_cold = 1` and upserts a deduped L2 `SharedBindingColdCleanup` proposal.
    /// Returns `true` iff any binding flipped between cold and hot (`is_cold` changed).
    pub(crate) async fn record_shared_binding_turn_hits_tx(
        conn: &mut SqliteConnection,
        workspace_id: &str,
        hit_aliases: &[String],
    ) -> TaskFlowResult<bool> {
        let bound_aliases: Vec<(String,)> = sqlx::query_as(
            "SELECT alias FROM workspace_shared_context_bindings WHERE workspace_id = ? ORDER BY alias ASC",
        )
        .bind(workspace_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        if bound_aliases.is_empty() {
            return Ok(false);
        }
        let policy = ensure_automation_policy_row_tx(conn).await?.into_model();
        let threshold = policy.cold_binding_zero_hit_turns.max(1);
        let hits_low: BTreeSet<String> = hit_aliases
            .iter()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        let existing_rows = sqlx::query_as::<_, SharedBindingSyncStateRow>(
            r#"
            SELECT workspace_id, alias, binding_health_status, materialization_mode,
                   last_sync_error, zero_hit_streak, is_cold, updated_at
            FROM shared_binding_sync_states
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        let existing_map: BTreeMap<String, SharedBindingSyncStateRecord> = existing_rows
            .into_iter()
            .map(|r| {
                let m = r.into_model();
                (m.alias.to_ascii_lowercase(), m)
            })
            .collect();

        let now = now_utc_str();
        let mut any_cold_flipped = false;
        for (alias,) in bound_aliases {
            let key = alias.to_ascii_lowercase();
            let prev = existing_map.get(&key);
            let prev_is_cold = prev.is_some_and(|p| p.is_cold);
            let prev_health = prev
                .map(|p| p.binding_health_status)
                .unwrap_or(SharedBindingSyncHealth::Ok);
            let prev_mode = prev
                .map(|p| p.materialization_mode)
                .unwrap_or(SharedMaterializationMode::Projected);
            let prev_err = prev.and_then(|p| p.last_sync_error.clone());
            let prev_streak = prev.map(|p| p.zero_hit_streak).unwrap_or(0);

            if hits_low.contains(&key) {
                if prev_is_cold {
                    any_cold_flipped = true;
                }
                let next_health = if prev_health == SharedBindingSyncHealth::Cold {
                    SharedBindingSyncHealth::Ok
                } else {
                    prev_health
                };
                sqlx::query(
                    r#"
                    INSERT INTO shared_binding_sync_states (
                        workspace_id, alias, binding_health_status, materialization_mode,
                        last_sync_error, zero_hit_streak, is_cold, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 0, 0, ?)
                    ON CONFLICT(workspace_id, alias) DO UPDATE SET
                        binding_health_status = excluded.binding_health_status,
                        zero_hit_streak = 0,
                        is_cold = 0,
                        updated_at = excluded.updated_at
                    "#,
                )
                .bind(workspace_id)
                .bind(&alias)
                .bind(next_health.as_str())
                .bind(prev_mode.as_str())
                .bind(prev_err.as_deref())
                .bind(&now)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;
            } else {
                let next_streak = prev_streak.saturating_add(1);
                let next_cold = next_streak >= threshold;
                if next_cold != prev_is_cold {
                    any_cold_flipped = true;
                }
                let next_health = if next_cold
                    && matches!(
                        prev_health,
                        SharedBindingSyncHealth::Ok | SharedBindingSyncHealth::Cold
                    ) {
                    SharedBindingSyncHealth::Cold
                } else {
                    prev_health
                };
                sqlx::query(
                    r#"
                    INSERT INTO shared_binding_sync_states (
                        workspace_id, alias, binding_health_status, materialization_mode,
                        last_sync_error, zero_hit_streak, is_cold, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(workspace_id, alias) DO UPDATE SET
                        binding_health_status = excluded.binding_health_status,
                        zero_hit_streak = excluded.zero_hit_streak,
                        is_cold = excluded.is_cold,
                        updated_at = excluded.updated_at
                    "#,
                )
                .bind(workspace_id)
                .bind(&alias)
                .bind(next_health.as_str())
                .bind(prev_mode.as_str())
                .bind(prev_err.as_deref())
                .bind(next_streak as i64)
                .bind(if next_cold { 1i64 } else { 0i64 })
                .bind(&now)
                .execute(&mut *conn)
                .await
                .map_err(db_err)?;

                if next_cold && (!prev_is_cold || next_streak == threshold) {
                    let fp = format!("cold_binding:{workspace_id}:{key}");
                    let prop_inp = UpsertPendingProposalInput {
                        fingerprint: fp,
                        kind: GovernanceKnowledgeProposalKind::SharedBindingColdCleanup,
                        autonomy_level: AutonomyLevel::L2HumanApprovalRequired,
                        target_kind: ProposalTargetKind::WorkspaceBinding,
                        target_id: workspace_id.to_string(),
                        title: format!("清理冷共享绑定 '{alias}'（连续 {next_streak} 轮零命中）"),
                        summary: format!(
                            "工作区 {workspace_id} 的共享绑定 '{alias}' 已连续 {next_streak} 轮有效执行零命中（阈值 {threshold}），已 L0 自动降冷移出热锚点；确认后将解除该绑定以释放配额。"
                        ),
                        diff_json: serde_json::json!({
                            "action": "REMOVE_BINDING",
                            "workspace_id": workspace_id,
                            "alias": alias,
                            "zero_hit_streak": next_streak,
                        }),
                        affected_workspace_ids: vec![workspace_id.to_string()],
                        budget_impact_json: serde_json::json!({
                            "t0_chars_before": 0,
                            "t0_chars_after": 0,
                            "binding_bytes_before": 0,
                            "binding_bytes_after": 0,
                        }),
                        reason_evidence_json: serde_json::json!({
                            "source": "COLD_BINDING_TRACKER",
                            "zero_hit_streak": next_streak,
                            "threshold": threshold,
                        }),
                        base_revision: 0,
                    };
                    let _ = upsert_pending_proposal_tx(conn, &prop_inp).await?;
                }
            }
        }
        Ok(any_cold_flipped)
    }

    #[doc(hidden)]
    pub async fn drop_shared_context_table_for_in_memory_test(
        &self,
        table: &str,
    ) -> TaskFlowResult<()> {
        let dbs: Vec<(i64, String, String)> = sqlx::query_as("PRAGMA database_list")
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        if dbs.is_empty() || dbs.iter().any(|(_, _, file)| !file.is_empty()) {
            return Err(TaskFlowError::InvalidRequest(
                "drop_shared_context_table_for_in_memory_test requires sqlite::memory:".into(),
            ));
        }
        let drop_sql = match table {
            "workspaces" => "DROP TABLE workspaces",
            "workspace_context_exports" => "DROP TABLE workspace_context_exports",
            "workspace_shared_context_bindings" => "DROP TABLE workspace_shared_context_bindings",
            other => {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "unsupported test table '{other}'"
                )));
            }
        };
        sqlx::query(drop_sql)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{
        CreateSharedKnowledgePackRequest, KnowledgeVisibility, SharedContextBindingSource,
        SharedKnowledgeEntryInput, SharedVersionMode, WorkspaceSharedContextBindingInput,
    };

    async fn setup_repo() -> TaskFlowRepo {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        repo.create_workspace(
            taskflow_proto::CreateWorkspaceRequest {
                workspace_id: Some("WS-P3".into()),
                name: "Phase 3 WS".into(),
                work_dir: None,
                owner_group: "core".into(),
                common_goal: "test".into(),
                retention_policy: Default::default(),
                git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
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
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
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
        repo
    }

    #[tokio::test]
    async fn proposal_dedup_cooldown_apply_and_rollback_work() {
        let repo = setup_repo().await;
        let inp = UpsertPendingProposalInput {
            fingerprint: "fp-test-1".into(),
            kind: GovernanceKnowledgeProposalKind::SharedPackAutoRefreshBlocked,
            autonomy_level: AutonomyLevel::L0AutoSilent, // forced back to L2
            target_kind: ProposalTargetKind::KnowledgePack,
            target_id: "SKP-1".into(),
            title: "Blocked refresh".into(),
            summary: "secret hit".into(),
            diff_json: serde_json::json!({ "action": "UPDATE_PACK" }),
            affected_workspace_ids: vec!["WS-P3".into()],
            budget_impact_json: serde_json::json!({}),
            reason_evidence_json: serde_json::json!({}),
            base_revision: 2,
        };
        let (p1, created1) = repo
            .upsert_pending_governance_knowledge_proposal(&inp)
            .await
            .unwrap()
            .unwrap();
        assert!(created1);
        assert_eq!(p1.autonomy_level, AutonomyLevel::L2HumanApprovalRequired);

        let mut inp2 = inp.clone();
        inp2.title = "Blocked refresh v2".into();
        let (p2, created2) = repo
            .upsert_pending_governance_knowledge_proposal(&inp2)
            .await
            .unwrap()
            .unwrap();
        assert!(!created2);
        assert_eq!(p2.proposal_id, p1.proposal_id);
        assert_eq!(p2.title, "Blocked refresh v2");

        // Reject sets cooldown and suppresses re-creation.
        let rej = repo
            .mark_proposal_rejected(&p1.proposal_id, Some(24), Some("not now"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rej.status, ProposalStatus::Rejected);
        assert!(
            repo.upsert_pending_governance_knowledge_proposal(&inp)
                .await
                .unwrap()
                .is_none()
        );

        // Distinct fingerprint apply -> rollback lifecycle.
        let mut inp3 = inp.clone();
        inp3.fingerprint = "fp-test-2".into();
        let (p3, _) = repo
            .upsert_pending_governance_knowledge_proposal(&inp3)
            .await
            .unwrap()
            .unwrap();
        let snap = serde_json::json!({ "rev": 2 });
        let applied = repo
            .claim_and_mark_proposal_applied(
                &p3.proposal_id,
                ProposalStatus::ApprovedApplied,
                Some(3),
                Some(&snap),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(applied.status, ProposalStatus::ApprovedApplied);
        assert_eq!(applied.applied_revision, Some(3));
        assert!(
            repo.claim_and_mark_proposal_applied(
                &p3.proposal_id,
                ProposalStatus::ApprovedApplied,
                Some(4),
                Some(&snap),
            )
            .await
            .unwrap()
            .is_none()
        );
        let rb = repo
            .mark_proposal_rolled_back(&p3.proposal_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rb.status, ProposalStatus::RolledBack);
    }

    #[tokio::test]
    async fn automation_settings_reject_mandatory_l2_downgrade() {
        let repo = setup_repo().await;
        let mut overrides = BTreeMap::new();
        overrides.insert(
            "P0_INVARIANTS".to_string(),
            AutonomyLevel::L1AutoVerifiedRollbackable,
        );
        let err = repo
            .update_automation_policy_settings(&UpdateAutomationPolicySettingsRequest {
                kind_autonomy_overrides: overrides,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(err, TaskFlowError::InvalidRequest(_)));

        let updated = repo
            .update_automation_policy_settings(&UpdateAutomationPolicySettingsRequest {
                freshness_barrier_failure_policy: Some(
                    FreshnessBarrierFailurePolicy::BlockOnRequiredGov,
                ),
                cold_binding_zero_hit_turns: Some(15),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            updated.freshness_barrier_failure_policy,
            FreshnessBarrierFailurePolicy::BlockOnRequiredGov
        );
        assert_eq!(updated.cold_binding_zero_hit_turns, 15);

        let mut valid_ov = BTreeMap::new();
        valid_ov.insert(
            "gov_rule_marker_fix".to_string(),
            AutonomyLevel::L1AutoVerifiedRollbackable,
        );
        repo.update_automation_policy_settings(&UpdateAutomationPolicySettingsRequest {
            kind_autonomy_overrides: valid_ov,
            ..Default::default()
        })
        .await
        .unwrap();
        let reloaded = repo.get_automation_policy_settings().await.unwrap();
        assert_eq!(
            reloaded
                .kind_autonomy_overrides
                .get("GOV_RULE_MARKER_FIX")
                .copied(),
            Some(AutonomyLevel::L1AutoVerifiedRollbackable)
        );
    }

    #[tokio::test]
    async fn thirty_zero_hit_turns_demote_to_cold_and_hit_resets() {
        let repo = setup_repo().await;
        let pack = repo
            .create_shared_knowledge_pack(CreateSharedKnowledgePackRequest {
                slug: "cold-pack".into(),
                name: "Cold Pack".into(),
                owner_group: Some("core".into()),
                tags: vec![],
                description: String::new(),
                visibility: KnowledgeVisibility::AllWorkspaces,
                allowed_workspace_ids: vec![],
                entries: vec![SharedKnowledgeEntryInput {
                    path: "doc.md".into(),
                    title: "Doc".into(),
                    content_markdown: "# Doc".into(),
                }],
                origin_metadata: None,
                auto_attach_rules: None,
            })
            .await
            .unwrap();
        repo.replace_workspace_shared_context_bindings(
            "WS-P3",
            &[WorkspaceSharedContextBindingInput {
                alias: "cold-alias".into(),
                source: SharedContextBindingSource::KnowledgePack {
                    pack_id: pack.pack_id,
                    version_mode: SharedVersionMode::FollowLatest,
                    pinned_revision: None,
                },
                match_keywords: vec![],
                sort_order: 0,
                read_only_notice: None,
            }],
        )
        .await
        .unwrap();

        let mut flipped_turns = Vec::new();
        for turn in 1..=31 {
            let mut tx = repo.begin_write().await.unwrap();
            let flipped = TaskFlowRepo::record_shared_binding_turn_hits_tx(&mut tx, "WS-P3", &[])
                .await
                .unwrap();
            tx.commit().await.unwrap();
            if flipped {
                flipped_turns.push(turn);
            }
        }
        assert_eq!(flipped_turns, vec![30]);
        let states = repo.list_shared_binding_sync_states("WS-P3").await.unwrap();
        assert_eq!(states.len(), 1);
        assert!(states[0].is_cold);
        assert_eq!(states[0].zero_hit_streak, 31);
        assert_eq!(
            states[0].binding_health_status,
            SharedBindingSyncHealth::Cold
        );
        let props = repo
            .list_governance_knowledge_proposals(
                Some(ProposalStatus::Pending),
                Some(GovernanceKnowledgeProposalKind::SharedBindingColdCleanup),
                None,
                Some("WS-P3"),
                20,
                0,
            )
            .await
            .unwrap();
        assert_eq!(props.total, 1);

        // Next turn hits the alias -> resets streak, clears cold state, and reports flip=true.
        let mut tx = repo.begin_write().await.unwrap();
        let reheat_flipped = TaskFlowRepo::record_shared_binding_turn_hits_tx(
            &mut tx,
            "WS-P3",
            &["cold-alias".to_string()],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        assert!(reheat_flipped);
        let states_after = repo.list_shared_binding_sync_states("WS-P3").await.unwrap();
        assert!(!states_after[0].is_cold);
        assert_eq!(states_after[0].zero_hit_streak, 0);
        assert_eq!(
            states_after[0].binding_health_status,
            SharedBindingSyncHealth::Ok
        );
    }

    #[tokio::test]
    async fn expire_stale_pending_proposal_sets_no_cooldown_and_allows_immediate_recreate() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let inp = UpsertPendingProposalInput {
            fingerprint: "si_repo_silo:WS-C:WS-O".into(),
            kind: GovernanceKnowledgeProposalKind::SharedBindingAutoAttach,
            autonomy_level: AutonomyLevel::L2HumanApprovalRequired,
            target_kind: ProposalTargetKind::WorkspaceBinding,
            target_id: "WS-C".into(),
            title: "stale silo".into(),
            summary: "needs export".into(),
            diff_json: serde_json::json!({ "action": "ATTACH_WORKSPACE_EXPORT" }),
            affected_workspace_ids: vec!["WS-C".into(), "WS-O".into()],
            budget_impact_json: serde_json::json!({}),
            reason_evidence_json: serde_json::json!({ "source": "SELF_INSPECTION" }),
            base_revision: 0,
        };
        let (first, created) = repo
            .upsert_pending_governance_knowledge_proposal(&inp)
            .await
            .unwrap()
            .unwrap();
        assert!(created);

        let expired = repo
            .expire_stale_pending_proposal_by_fingerprint(
                "si_repo_silo:WS-C:WS-O",
                "上游未开启导出",
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(expired.proposal_id, first.proposal_id);
        assert_eq!(expired.status, ProposalStatus::Rejected);
        assert!(expired.cooldown_until.is_none());
        assert_eq!(
            expired
                .reason_evidence_json
                .get("auto_expired_stale")
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );
        assert_eq!(
            expired
                .reason_evidence_json
                .get("reject_reason")
                .and_then(serde_json::Value::as_str),
            Some("上游未开启导出")
        );

        let (recreated, is_new) = repo
            .upsert_pending_governance_knowledge_proposal(&inp)
            .await
            .unwrap()
            .unwrap();
        assert!(is_new);
        assert_ne!(recreated.proposal_id, first.proposal_id);
        assert_eq!(recreated.status, ProposalStatus::Pending);
    }
}
