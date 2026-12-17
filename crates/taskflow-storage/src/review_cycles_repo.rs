use crate::repo::{SessionIdleAutofixPrepareSnapshot, TaskFlowRepo, db_err, now_utc_str};
use sqlx::{FromRow, Sqlite, Transaction};
use std::collections::BTreeMap;
use taskflow_proto::{
    ReviewAutoFixMeta, ReviewFinding, ReviewTriggerTier, ReviewVerdict, TaskFlowError,
    TaskFlowResult, WorkspaceReviewCycle, WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind,
};

const REVIEW_CYCLE_SELECT: &str = r#"
    SELECT cycle_id, workspace_id, source_kind, source_task_id, source_item_id,
           source_session_key, source_draft_id, status, trigger_tier,
           trigger_reasons_json, review_base_commits_json, review_target_commits_json,
           dirty_fingerprint_before, current_review_item_id, current_review_session_key,
           current_remediate_item_id, remediate_round, max_remediate_rounds,
           total_auto_rounds_used, max_total_auto_rounds, last_verdict,
           last_p0_count, last_p1_count, last_p2_count, findings_json,
           escalation_reason, barrier_released, expected_epoch, context_revision,
           created_at, updated_at, finished_at
    FROM workspace_review_cycles
"#;

#[derive(FromRow)]
struct ReviewCycleRow {
    cycle_id: String,
    workspace_id: String,
    source_kind: String,
    source_task_id: String,
    source_item_id: String,
    source_session_key: String,
    source_draft_id: Option<String>,
    status: String,
    trigger_tier: String,
    trigger_reasons_json: String,
    review_base_commits_json: String,
    review_target_commits_json: String,
    dirty_fingerprint_before: Option<String>,
    current_review_item_id: Option<String>,
    current_review_session_key: Option<String>,
    current_remediate_item_id: Option<String>,
    remediate_round: i64,
    max_remediate_rounds: i64,
    total_auto_rounds_used: i64,
    max_total_auto_rounds: i64,
    last_verdict: Option<String>,
    last_p0_count: i64,
    last_p1_count: i64,
    last_p2_count: i64,
    findings_json: String,
    escalation_reason: Option<String>,
    barrier_released: i64,
    expected_epoch: i64,
    context_revision: i64,
    created_at: String,
    updated_at: String,
    finished_at: Option<String>,
}

impl ReviewCycleRow {
    fn into_model(self) -> TaskFlowResult<WorkspaceReviewCycle> {
        let source_kind = WorkspaceReviewSourceKind::parse(&self.source_kind).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "corrupt workspace_review_cycles source_kind '{}' for {}",
                self.source_kind, self.cycle_id
            ))
        })?;
        let status = WorkspaceReviewCycleStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "corrupt workspace_review_cycles status '{}' for {}",
                self.status, self.cycle_id
            ))
        })?;
        let trigger_tier = ReviewTriggerTier::parse(&self.trigger_tier).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "corrupt workspace_review_cycles trigger_tier '{}' for {}",
                self.trigger_tier, self.cycle_id
            ))
        })?;
        let last_verdict = match self.last_verdict {
            Some(ref raw) if !raw.trim().is_empty() => {
                Some(ReviewVerdict::parse(raw).ok_or_else(|| {
                    TaskFlowError::Internal(format!(
                        "corrupt workspace_review_cycles last_verdict '{}' for {}",
                        raw, self.cycle_id
                    ))
                })?)
            }
            _ => None,
        };
        let trigger_reasons: Vec<String> =
            serde_json::from_str(&self.trigger_reasons_json).unwrap_or_default();
        let review_base_commits: BTreeMap<String, String> =
            serde_json::from_str(&self.review_base_commits_json).unwrap_or_default();
        let review_target_commits: BTreeMap<String, String> =
            serde_json::from_str(&self.review_target_commits_json).unwrap_or_default();
        let findings: Vec<ReviewFinding> =
            serde_json::from_str(&self.findings_json).unwrap_or_default();

        Ok(WorkspaceReviewCycle {
            cycle_id: self.cycle_id,
            workspace_id: self.workspace_id,
            source_kind,
            source_task_id: self.source_task_id,
            source_item_id: self.source_item_id,
            source_session_key: self.source_session_key,
            source_draft_id: self.source_draft_id,
            status,
            trigger_tier,
            trigger_reasons,
            review_base_commits,
            review_target_commits,
            dirty_fingerprint_before: self.dirty_fingerprint_before,
            current_review_item_id: self.current_review_item_id,
            current_review_session_key: self.current_review_session_key,
            current_remediate_item_id: self.current_remediate_item_id,
            remediate_round: self.remediate_round.clamp(0, u8::MAX as i64) as u8,
            max_remediate_rounds: self.max_remediate_rounds.clamp(0, u8::MAX as i64) as u8,
            total_auto_rounds_used: self.total_auto_rounds_used.clamp(0, u8::MAX as i64) as u8,
            max_total_auto_rounds: self.max_total_auto_rounds.clamp(0, u8::MAX as i64) as u8,
            last_verdict,
            last_p0_count: self.last_p0_count.max(0) as u32,
            last_p1_count: self.last_p1_count.max(0) as u32,
            last_p2_count: self.last_p2_count.max(0) as u32,
            findings,
            escalation_reason: self.escalation_reason,
            barrier_released: self.barrier_released != 0,
            expected_epoch: self.expected_epoch,
            context_revision: self.context_revision,
            created_at: self.created_at,
            updated_at: self.updated_at,
            finished_at: self.finished_at,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct ReviewCycleTransitionPatch {
    pub next_status: Option<WorkspaceReviewCycleStatus>,
    pub current_review_item_id: Option<Option<String>>,
    pub current_review_session_key: Option<Option<String>>,
    pub current_remediate_item_id: Option<Option<String>>,
    pub remediate_round: Option<u8>,
    pub total_auto_rounds_used: Option<u8>,
    pub last_verdict: Option<Option<ReviewVerdict>>,
    pub last_p0_count: Option<u32>,
    pub last_p1_count: Option<u32>,
    pub last_p2_count: Option<u32>,
    pub findings: Option<Vec<ReviewFinding>>,
    pub escalation_reason: Option<Option<String>>,
    pub dirty_fingerprint_before: Option<Option<String>>,
    pub review_target_commits: Option<BTreeMap<String, String>>,
    pub barrier_released: Option<bool>,
}

fn is_allowed_review_cycle_transition(
    from: WorkspaceReviewCycleStatus,
    to: WorkspaceReviewCycleStatus,
) -> bool {
    if from.is_terminal() {
        return false;
    }
    if from == to {
        return true;
    }
    use WorkspaceReviewCycleStatus as S;
    matches!(
        (from, to),
        (
            S::PendingReview,
            S::Reviewing | S::AwaitingHuman | S::CancelledByUser | S::Failed
        ) | (
            S::Reviewing,
            S::PendingRemediate
                | S::Remediating
                | S::Passed
                | S::AwaitingHuman
                | S::CancelledByUser
                | S::Failed
        ) | (
            S::PendingRemediate,
            S::Remediating | S::AwaitingHuman | S::CancelledByUser | S::Failed
        ) | (
            S::Remediating,
            S::Reverifying | S::AwaitingHuman | S::CancelledByUser | S::Failed
        ) | (
            S::Reverifying,
            S::PendingRemediate
                | S::Remediating
                | S::Passed
                | S::AwaitingHuman
                | S::CancelledByUser
                | S::Failed
        ) | (
            S::AwaitingHuman,
            S::PendingRemediate
                | S::Remediating
                | S::Reviewing
                | S::Reverifying
                | S::CancelledByUser
                | S::Failed
        )
    )
}

impl TaskFlowRepo {
    async fn get_review_cycle_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
        cycle_id: &str,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        let row: Option<ReviewCycleRow> = sqlx::query_as(&format!(
            "{REVIEW_CYCLE_SELECT} WHERE workspace_id = ? AND cycle_id = ?"
        ))
        .bind(workspace_id)
        .bind(cycle_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "review cycle '{cycle_id}' not found in workspace '{workspace_id}'"
            ))
        })?
        .into_model()
    }

    pub async fn create_review_cycle_if_clear(
        &self,
        cycle: &WorkspaceReviewCycle,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        if cycle.status.is_terminal() {
            return Err(TaskFlowError::InvalidRequest(
                "cannot create review cycle directly in terminal status".into(),
            ));
        }
        let mut tx = self.begin_write().await?;
        let existing_blocking: Option<(String, String)> = sqlx::query_as(
            r#"
            SELECT cycle_id, status
            FROM workspace_review_cycles
            WHERE workspace_id = ?
              AND (
                status IN ('PENDING_REVIEW', 'REVIEWING', 'PENDING_REMEDIATE', 'REMEDIATING', 'REVERIFYING')
                OR (status = 'AWAITING_HUMAN' AND barrier_released = 0)
              )
            LIMIT 1
            "#,
        )
        .bind(&cycle.workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some((existing_id, existing_st)) = existing_blocking {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' already holds blocking review cycle '{}' ({})",
                cycle.workspace_id, existing_id, existing_st
            )));
        }

        let trigger_reasons_json =
            serde_json::to_string(&cycle.trigger_reasons).unwrap_or_else(|_| "[]".into());
        let review_base_commits_json =
            serde_json::to_string(&cycle.review_base_commits).unwrap_or_else(|_| "{}".into());
        let review_target_commits_json =
            serde_json::to_string(&cycle.review_target_commits).unwrap_or_else(|_| "{}".into());
        let findings_json = serde_json::to_string(&cycle.findings).unwrap_or_else(|_| "[]".into());

        let insert_res = sqlx::query(
            r#"
            INSERT INTO workspace_review_cycles (
                cycle_id, workspace_id, source_kind, source_task_id, source_item_id,
                source_session_key, source_draft_id, status, trigger_tier,
                trigger_reasons_json, review_base_commits_json, review_target_commits_json,
                dirty_fingerprint_before, current_review_item_id, current_review_session_key,
                current_remediate_item_id, remediate_round, max_remediate_rounds,
                total_auto_rounds_used, max_total_auto_rounds, last_verdict,
                last_p0_count, last_p1_count, last_p2_count, findings_json,
                escalation_reason, barrier_released, expected_epoch, context_revision,
                created_at, updated_at, finished_at
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            "#,
        )
        .bind(&cycle.cycle_id)
        .bind(&cycle.workspace_id)
        .bind(cycle.source_kind.as_str())
        .bind(&cycle.source_task_id)
        .bind(&cycle.source_item_id)
        .bind(&cycle.source_session_key)
        .bind(&cycle.source_draft_id)
        .bind(cycle.status.as_str())
        .bind(cycle.trigger_tier.as_str())
        .bind(trigger_reasons_json)
        .bind(review_base_commits_json)
        .bind(review_target_commits_json)
        .bind(&cycle.dirty_fingerprint_before)
        .bind(&cycle.current_review_item_id)
        .bind(&cycle.current_review_session_key)
        .bind(&cycle.current_remediate_item_id)
        .bind(cycle.remediate_round as i64)
        .bind(cycle.max_remediate_rounds as i64)
        .bind(cycle.total_auto_rounds_used as i64)
        .bind(cycle.max_total_auto_rounds as i64)
        .bind(cycle.last_verdict.map(|v| v.as_str()))
        .bind(cycle.last_p0_count as i64)
        .bind(cycle.last_p1_count as i64)
        .bind(cycle.last_p2_count as i64)
        .bind(findings_json)
        .bind(&cycle.escalation_reason)
        .bind(if cycle.barrier_released { 1 } else { 0 })
        .bind(cycle.expected_epoch)
        .bind(cycle.context_revision)
        .bind(&cycle.created_at)
        .bind(&cycle.updated_at)
        .bind(&cycle.finished_at)
        .execute(&mut *tx)
        .await;

        if let Err(err) = insert_res {
            let msg = err.to_string();
            if msg.contains("UNIQUE constraint failed") {
                return Err(TaskFlowError::Conflict(format!(
                    "workspace '{}' already holds an active review cycle barrier",
                    cycle.workspace_id
                )));
            }
            return Err(db_err(err));
        }

        let created =
            Self::get_review_cycle_tx(&mut tx, &cycle.workspace_id, &cycle.cycle_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(created)
    }

    /// Returns the single active queue-blocking `WorkspaceReviewCycle` for `workspace_id`, if any.
    pub async fn get_blocking_review_cycle(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceReviewCycle>> {
        let row: Option<ReviewCycleRow> = sqlx::query_as(&format!(
            "{REVIEW_CYCLE_SELECT}
             WHERE workspace_id = ?
               AND (
                 status IN ('PENDING_REVIEW', 'REVIEWING', 'PENDING_REMEDIATE', 'REMEDIATING', 'REVERIFYING')
                 OR (status = 'AWAITING_HUMAN' AND barrier_released = 0)
               )
             LIMIT 1"
        ))
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.map(ReviewCycleRow::into_model).transpose()
    }

    pub async fn get_review_cycle(
        &self,
        workspace_id: &str,
        cycle_id: &str,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        let row: Option<ReviewCycleRow> = sqlx::query_as(&format!(
            "{REVIEW_CYCLE_SELECT} WHERE workspace_id = ? AND cycle_id = ?"
        ))
        .bind(workspace_id)
        .bind(cycle_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "review cycle '{cycle_id}' not found in workspace '{workspace_id}'"
            ))
        })?
        .into_model()
    }

    pub async fn find_active_review_cycle_by_item(
        &self,
        workspace_id: &str,
        item_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceReviewCycle>> {
        let row: Option<ReviewCycleRow> = sqlx::query_as(&format!(
            "{REVIEW_CYCLE_SELECT}
             WHERE workspace_id = ?
               AND status IN ('PENDING_REVIEW', 'REVIEWING', 'PENDING_REMEDIATE', 'REMEDIATING', 'REVERIFYING')
               AND (current_review_item_id = ? OR current_remediate_item_id = ?)
             ORDER BY created_at DESC
             LIMIT 1"
        ))
        .bind(workspace_id)
        .bind(item_id)
        .bind(item_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.map(ReviewCycleRow::into_model).transpose()
    }

    pub async fn list_workspace_review_cycles(
        &self,
        workspace_id: &str,
        limit: usize,
    ) -> TaskFlowResult<Vec<WorkspaceReviewCycle>> {
        let capped = (limit.clamp(1, 50)) as i64;
        let rows: Vec<ReviewCycleRow> = sqlx::query_as(&format!(
            "{REVIEW_CYCLE_SELECT}
             WHERE workspace_id = ?
             ORDER BY created_at DESC, rowid DESC
             LIMIT ?"
        ))
        .bind(workspace_id)
        .bind(capped)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(ReviewCycleRow::into_model).collect()
    }

    pub async fn list_all_in_flight_review_cycles(
        &self,
    ) -> TaskFlowResult<Vec<WorkspaceReviewCycle>> {
        let rows: Vec<ReviewCycleRow> = sqlx::query_as(&format!(
            "{REVIEW_CYCLE_SELECT}
             WHERE status IN ('PENDING_REVIEW', 'REVIEWING', 'PENDING_REMEDIATE', 'REMEDIATING', 'REVERIFYING')
             ORDER BY updated_at ASC"
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(ReviewCycleRow::into_model).collect()
    }

    pub async fn transition_review_cycle_status_checked(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        allowed_from: &[WorkspaceReviewCycleStatus],
        patch: ReviewCycleTransitionPatch,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        let mut tx = self.begin_write().await?;
        let current = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        if current.status.is_terminal() {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' is already terminal ({})",
                current.status.as_str()
            )));
        }
        if !allowed_from.is_empty() && !allowed_from.contains(&current.status) {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' is {}, expected one of {:?}",
                current.status.as_str(),
                allowed_from
            )));
        }
        let target_status = patch.next_status.unwrap_or(current.status);
        if !is_allowed_review_cycle_transition(current.status, target_status) {
            return Err(TaskFlowError::Conflict(format!(
                "illegal review cycle status transition {} -> {} for '{}'",
                current.status.as_str(),
                target_status.as_str(),
                cycle_id
            )));
        }

        let current_review_item_id = patch
            .current_review_item_id
            .unwrap_or(current.current_review_item_id);
        let current_review_session_key = patch
            .current_review_session_key
            .unwrap_or(current.current_review_session_key);
        let current_remediate_item_id = patch
            .current_remediate_item_id
            .unwrap_or(current.current_remediate_item_id);
        let remediate_round = patch.remediate_round.unwrap_or(current.remediate_round);
        let total_auto_rounds_used = patch
            .total_auto_rounds_used
            .unwrap_or(current.total_auto_rounds_used);
        let last_verdict = patch.last_verdict.unwrap_or(current.last_verdict);
        let last_p0_count = patch.last_p0_count.unwrap_or(current.last_p0_count);
        let last_p1_count = patch.last_p1_count.unwrap_or(current.last_p1_count);
        let last_p2_count = patch.last_p2_count.unwrap_or(current.last_p2_count);
        let findings = patch.findings.unwrap_or(current.findings);
        let escalation_reason = patch.escalation_reason.unwrap_or(current.escalation_reason);
        let dirty_fingerprint_before = patch
            .dirty_fingerprint_before
            .unwrap_or(current.dirty_fingerprint_before);
        let review_target_commits = patch
            .review_target_commits
            .unwrap_or(current.review_target_commits);
        let barrier_released = patch.barrier_released.unwrap_or_else(|| {
            if target_status.is_terminal() {
                true
            } else if target_status.is_in_flight() {
                false
            } else {
                current.barrier_released
            }
        });
        let now = now_utc_str();
        let finished_at = if target_status.is_terminal() {
            Some(now.clone())
        } else {
            None
        };

        let findings_json = serde_json::to_string(&findings).unwrap_or_else(|_| "[]".into());
        let target_commits_json =
            serde_json::to_string(&review_target_commits).unwrap_or_else(|_| "{}".into());

        let res = sqlx::query(
            r#"
            UPDATE workspace_review_cycles
            SET status = ?,
                current_review_item_id = ?,
                current_review_session_key = ?,
                current_remediate_item_id = ?,
                remediate_round = ?,
                total_auto_rounds_used = ?,
                last_verdict = ?,
                last_p0_count = ?,
                last_p1_count = ?,
                last_p2_count = ?,
                findings_json = ?,
                escalation_reason = ?,
                dirty_fingerprint_before = ?,
                review_target_commits_json = ?,
                barrier_released = ?,
                updated_at = ?,
                finished_at = ?
            WHERE workspace_id = ?
              AND cycle_id = ?
              AND status = ?
            "#,
        )
        .bind(target_status.as_str())
        .bind(current_review_item_id)
        .bind(current_review_session_key)
        .bind(current_remediate_item_id)
        .bind(remediate_round as i64)
        .bind(total_auto_rounds_used as i64)
        .bind(last_verdict.map(|v| v.as_str()))
        .bind(last_p0_count as i64)
        .bind(last_p1_count as i64)
        .bind(last_p2_count as i64)
        .bind(findings_json)
        .bind(escalation_reason)
        .bind(dirty_fingerprint_before)
        .bind(target_commits_json)
        .bind(if barrier_released { 1 } else { 0 })
        .bind(&now)
        .bind(finished_at)
        .bind(workspace_id)
        .bind(cycle_id)
        .bind(current.status.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            let msg = err.to_string();
            if msg.contains("UNIQUE constraint failed") {
                TaskFlowError::Conflict(format!(
                    "workspace '{workspace_id}' already holds another blocking review cycle"
                ))
            } else {
                db_err(err)
            }
        })?;

        if res.rows_affected() != 1 {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent update on review cycle '{cycle_id}'"
            )));
        }
        let updated = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    /// Atomically marks `cycle_id` as `PASSED`, releases queue barrier, and advances
    /// `workspaces.last_reviewed_commits_json` with `target_commits` inside one transaction.
    #[allow(clippy::too_many_arguments)]
    pub async fn complete_review_cycle_passed_and_advance_commits(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        verdict: ReviewVerdict,
        p0_count: u32,
        p1_count: u32,
        p2_count: u32,
        findings: Vec<ReviewFinding>,
        target_commits: &BTreeMap<String, String>,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        let mut tx = self.begin_write().await?;
        let current = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        if !matches!(
            current.status,
            WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying
        ) {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' in {} cannot complete as PASSED",
                current.status.as_str()
            )));
        }
        let now = now_utc_str();
        let findings_json = serde_json::to_string(&findings).unwrap_or_else(|_| "[]".into());
        let target_commits_json =
            serde_json::to_string(target_commits).unwrap_or_else(|_| "{}".into());

        let res = sqlx::query(
            r#"
            UPDATE workspace_review_cycles
            SET status = 'PASSED',
                last_verdict = ?,
                last_p0_count = ?,
                last_p1_count = ?,
                last_p2_count = ?,
                findings_json = ?,
                review_target_commits_json = ?,
                escalation_reason = NULL,
                barrier_released = 1,
                updated_at = ?,
                finished_at = ?
            WHERE workspace_id = ?
              AND cycle_id = ?
              AND status IN ('REVIEWING', 'REVERIFYING')
            "#,
        )
        .bind(verdict.as_str())
        .bind(p0_count as i64)
        .bind(p1_count as i64)
        .bind(p2_count as i64)
        .bind(findings_json)
        .bind(target_commits_json)
        .bind(&now)
        .bind(&now)
        .bind(workspace_id)
        .bind(cycle_id)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            let msg = err.to_string();
            if msg.contains("UNIQUE constraint failed") {
                TaskFlowError::Conflict(format!(
                    "workspace '{workspace_id}' already holds another blocking review cycle"
                ))
            } else {
                db_err(err)
            }
        })?;
        if res.rows_affected() != 1 {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent modification while passing review cycle '{cycle_id}'"
            )));
        }

        let ws_row: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT last_reviewed_commits_json FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let mut merged_commits: BTreeMap<String, String> = ws_row
            .and_then(|(raw,)| raw)
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();
        for (repo_id, sha) in target_commits {
            let clean = sha.trim();
            if !clean.is_empty() {
                merged_commits.insert(repo_id.clone(), clean.to_string());
            }
        }
        let merged_json = serde_json::to_string(&merged_commits).unwrap_or_else(|_| "{}".into());
        sqlx::query(
            "UPDATE workspaces SET last_reviewed_commits_json = ?, updated_at = ? WHERE workspace_id = ?",
        )
        .bind(merged_json)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            let msg = err.to_string();
            if msg.contains("UNIQUE constraint failed") {
                TaskFlowError::Conflict(format!(
                    "workspace '{workspace_id}' already holds another blocking review cycle"
                ))
            } else {
                db_err(err)
            }
        })?;

        let updated = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(updated)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn mark_review_cycle_awaiting_human(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        reason: &str,
        verdict: Option<ReviewVerdict>,
        p0_count: u32,
        p1_count: u32,
        p2_count: u32,
        findings: Vec<ReviewFinding>,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        self.transition_review_cycle_status_checked(
            workspace_id,
            cycle_id,
            &[],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::AwaitingHuman),
                last_verdict: Some(verdict),
                last_p0_count: Some(p0_count),
                last_p1_count: Some(p1_count),
                last_p2_count: Some(p2_count),
                findings: Some(findings),
                escalation_reason: Some(Some(reason.trim().to_string())),
                barrier_released: Some(false),
                ..Default::default()
            },
        )
        .await
    }

    pub async fn release_review_cycle_barrier(
        &self,
        workspace_id: &str,
        cycle_id: &str,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        self.transition_review_cycle_status_checked(
            workspace_id,
            cycle_id,
            &[WorkspaceReviewCycleStatus::AwaitingHuman],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::AwaitingHuman),
                barrier_released: Some(true),
                ..Default::default()
            },
        )
        .await
    }

    pub async fn cancel_review_cycle_by_user(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        reason: Option<&str>,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        self.transition_review_cycle_status_checked(
            workspace_id,
            cycle_id,
            &[],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::CancelledByUser),
                escalation_reason: reason.map(|r| Some(r.trim().to_string())),
                barrier_released: Some(true),
                ..Default::default()
            },
        )
        .await
    }

    pub async fn fail_review_cycle(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        reason: &str,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        self.transition_review_cycle_status_checked(
            workspace_id,
            cycle_id,
            &[],
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::Failed),
                escalation_reason: Some(Some(reason.trim().to_string())),
                barrier_released: Some(true),
                ..Default::default()
            },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_session_idle_item_for_review_remediation(
        &self,
        workspace_id: &str,
        item_id: &str,
        expected_epoch: i64,
        expected_context_revision: i64,
        expected_min_runtime_seq: u64,
        review_auto_fix: ReviewAutoFixMeta,
        next_exec_command: &str,
    ) -> TaskFlowResult<Option<SessionIdleAutofixPrepareSnapshot>> {
        let item = self.get_task_item(item_id).await?;
        let mut cfg = item.acp_driver_config().unwrap_or_default();
        cfg.guard_auto_fix = None;
        cfg.review_auto_fix = Some(review_auto_fix);
        cfg.prompt = next_exec_command.to_string();
        let next_cfg_json = serde_json::to_string(&cfg).map_err(|e| {
            TaskFlowError::Internal(format!("serialize review remediation driver_config: {e}"))
        })?;
        self.prepare_session_idle_item_for_guard_autofix(
            workspace_id,
            item_id,
            expected_epoch,
            expected_context_revision,
            expected_min_runtime_seq,
            &next_cfg_json,
            next_exec_command,
        )
        .await
    }

    pub async fn revert_review_remediation_item_to_session_idle(
        &self,
        workspace_id: &str,
        item_id: &str,
        snapshot: &SessionIdleAutofixPrepareSnapshot,
    ) -> TaskFlowResult<bool> {
        self.revert_guard_autofix_item_to_session_idle(workspace_id, item_id, snapshot)
            .await
    }

    /// Best-effort increments `total_auto_rounds_used` on any active `REMEDIATING` review cycle
    /// when a v2.7.2 guard auto-fix round is dispatched during review remediation (5A shared budget).
    pub async fn record_guard_autofix_round_on_active_review_cycle(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceReviewCycle>> {
        let Some(blocking) = self.get_blocking_review_cycle(workspace_id).await? else {
            return Ok(None);
        };
        if blocking.status != WorkspaceReviewCycleStatus::Remediating {
            return Ok(Some(blocking));
        }
        let next_used = blocking.total_auto_rounds_used.saturating_add(1);
        let updated = self
            .transition_review_cycle_status_checked(
                workspace_id,
                &blocking.cycle_id,
                &[WorkspaceReviewCycleStatus::Remediating],
                ReviewCycleTransitionPatch {
                    total_auto_rounds_used: Some(next_used),
                    ..Default::default()
                },
            )
            .await?;
        Ok(Some(updated))
    }
}
