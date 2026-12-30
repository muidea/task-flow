use crate::repo::{
    AutofixItemConfigMode, ReviewCycleChangeNotice, SessionIdleAutofixPrepareSnapshot,
    TaskFlowRepo, db_err, now_utc_str,
};
use sqlx::{FromRow, Sqlite, Transaction};
use std::collections::BTreeMap;
use taskflow_proto::{
    MAX_REVIEW_FINDING_DECISIONS_PER_CYCLE, MAX_REVIEW_SUPPLEMENTAL_NOTES_PER_CYCLE,
    ReviewAutoFixMeta, ReviewFinding, ReviewFindingDecision, ReviewFindingDecisionAction,
    ReviewFindingSeverity, ReviewRoundMetric, ReviewSupplementalNote, ReviewTriggerTier,
    ReviewVerdict, TaskFlowError, TaskFlowResult, TaskItemStatus, WorkspaceReviewCycle,
    WorkspaceReviewCycleStatus, WorkspaceReviewSourceKind, WorkspaceStatus,
};

const REVIEW_CYCLE_SELECT: &str = r#"
    SELECT cycle_id, workspace_id, source_kind, source_task_id, source_item_id,
           source_session_key, source_draft_id, status, trigger_tier,
           trigger_reasons_json, review_base_commits_json, review_target_commits_json,
           dirty_fingerprint_before, current_review_item_id, current_review_session_key,
           current_remediate_item_id, remediate_round, max_remediate_rounds,
           total_auto_rounds_used, max_total_auto_rounds, last_verdict,
           last_p0_count, last_p1_count, last_p2_count,
           initial_p0_count, initial_p1_count, initial_p2_count, round_metrics_json,
           findings_json,
           escalation_reason, last_summary, supplemental_notes_json, finding_decisions_json,
           barrier_released, expected_epoch, context_revision,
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
    initial_p0_count: i64,
    initial_p1_count: i64,
    initial_p2_count: i64,
    round_metrics_json: String,
    findings_json: String,
    escalation_reason: Option<String>,
    last_summary: Option<String>,
    supplemental_notes_json: String,
    finding_decisions_json: String,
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
        let round_metrics: Vec<ReviewRoundMetric> =
            serde_json::from_str(&self.round_metrics_json).unwrap_or_default();
        let supplemental_notes: Vec<ReviewSupplementalNote> =
            serde_json::from_str(&self.supplemental_notes_json).unwrap_or_default();
        let finding_decisions: Vec<ReviewFindingDecision> =
            serde_json::from_str(&self.finding_decisions_json).unwrap_or_default();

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
            initial_p0_count: self.initial_p0_count.max(0) as u32,
            initial_p1_count: self.initial_p1_count.max(0) as u32,
            initial_p2_count: self.initial_p2_count.max(0) as u32,
            round_metrics,
            findings,
            escalation_reason: self.escalation_reason,
            last_summary: self.last_summary,
            supplemental_notes,
            finding_decisions,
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
    pub last_summary: Option<Option<String>>,
    pub dirty_fingerprint_before: Option<Option<String>>,
    pub review_target_commits: Option<BTreeMap<String, String>>,
    pub barrier_released: Option<bool>,
    pub supersede_prior_finding_decisions: bool,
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
    async fn load_review_cycle_notice_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
        cycle: WorkspaceReviewCycle,
    ) -> TaskFlowResult<Option<ReviewCycleChangeNotice>> {
        if !cycle.status.is_blocking_queue(cycle.barrier_released) {
            let other_blocking: Option<(String,)> = sqlx::query_as(
                "SELECT cycle_id FROM workspace_review_cycles
                 WHERE workspace_id = ?
                   AND cycle_id != ?
                   AND (
                     status IN ('PENDING_REVIEW', 'REVIEWING', 'PENDING_REMEDIATE', 'REMEDIATING', 'REVERIFYING')
                     OR (status = 'AWAITING_HUMAN' AND barrier_released = 0)
                   )
                 LIMIT 1",
            )
            .bind(workspace_id)
            .bind(&cycle.cycle_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_err)?;
            if other_blocking.is_some() {
                return Ok(None);
            }
        }
        let ws_row: Option<(i64, String, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT current_epoch, status, active_task_id, active_item_id FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let Some((epoch, ws_status_raw, active_task_id, active_item_id)) = ws_row else {
            return Ok(None);
        };
        let workspace_status =
            WorkspaceStatus::parse(&ws_status_raw).unwrap_or(WorkspaceStatus::Idle);
        let (item_status, progress_pct) = if let Some(ref iid) = active_item_id {
            let st_row: Option<(String, i32)> = sqlx::query_as(
                "SELECT status, progress_pct FROM task_items WHERE item_id = ? AND workspace_id = ?",
            )
            .bind(iid)
            .bind(workspace_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_err)?;
            match st_row {
                Some((s, pct)) => (TaskItemStatus::parse(&s), pct.clamp(0, 100) as u8),
                None => (None, 0),
            }
        } else {
            (None, 0)
        };
        let pending_transition = if workspace_status == WorkspaceStatus::Idle {
            if let Some(from_cycle) =
                taskflow_proto::WorkspacePendingTransition::from_blocking_review_cycle(&cycle)
            {
                Some(from_cycle)
            } else {
                // Intentionally check only durable DB state inside `tx` (never `eval_gate` or
                // `post_commit_transitions`) so PASSED/released barrier notices never bounce back
                // to EvaluatingReview while post-commit cleanup is still unwinding.
                let has_queued: Option<(i64,)> = sqlx::query_as(
                    "SELECT 1 FROM workspace_queued_turns WHERE workspace_id = ? AND status IN ('QUEUED', 'DISPATCHING') LIMIT 1",
                )
                .bind(workspace_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(db_err)?;
                if has_queued.is_some() {
                    Some(taskflow_proto::WorkspacePendingTransition::SwitchingTask)
                } else {
                    Self::next_auto_dispatchable_item_exec_type_tx(tx, workspace_id)
                        .await?
                        .map(|exec_type| {
                            if exec_type == "ACP_REVIEW" {
                                taskflow_proto::WorkspacePendingTransition::PendingReview
                            } else {
                                taskflow_proto::WorkspacePendingTransition::SwitchingTask
                            }
                        })
                }
            }
        } else {
            None
        };
        let timestamp = cycle.updated_at.clone();
        Ok(Some(ReviewCycleChangeNotice {
            workspace_id: workspace_id.to_string(),
            epoch,
            workspace_status,
            active_task_id,
            active_item_id,
            item_status,
            progress_pct,
            cycle,
            pending_transition,
            timestamp,
        }))
    }

    fn emit_review_cycle_notice(&self, notice: Option<ReviewCycleChangeNotice>) {
        if let Some(ev) = notice {
            let _ = self.review_cycle_events.send(ev);
        }
    }

    async fn compute_review_item_duration_ms_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        workspace_id: &str,
        review_item_id: Option<&str>,
        fallback_end_rfc3339: &str,
    ) -> TaskFlowResult<Option<u64>> {
        let Some(item_id) = review_item_id.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(None);
        };
        let row: Option<(Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT started_at, completed_at FROM task_items WHERE workspace_id = ? AND item_id = ?",
        )
        .bind(workspace_id)
        .bind(item_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let Some((started_at, completed_at)) = row else {
            return Ok(None);
        };
        let Some(start_str) = started_at.as_deref().filter(|s| !s.trim().is_empty()) else {
            return Ok(None);
        };
        let end_str = completed_at
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(fallback_end_rfc3339);
        let (Ok(start_dt), Ok(end_dt)) = (
            chrono::DateTime::parse_from_rfc3339(start_str),
            chrono::DateTime::parse_from_rfc3339(end_str),
        ) else {
            return Ok(None);
        };
        let ms = (end_dt - start_dt).num_milliseconds();
        Ok((ms >= 0).then_some(ms as u64))
    }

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
        if cycle.barrier_released {
            return Err(TaskFlowError::InvalidRequest(
                "new active review cycle must start with barrier_released = false".into(),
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
        let round_metrics_json =
            serde_json::to_string(&cycle.round_metrics).unwrap_or_else(|_| "[]".into());
        let supplemental_notes_json =
            serde_json::to_string(&cycle.supplemental_notes).unwrap_or_else(|_| "[]".into());
        let finding_decisions_json =
            serde_json::to_string(&cycle.finding_decisions).unwrap_or_else(|_| "[]".into());

        let insert_res = sqlx::query(
            r#"
            INSERT INTO workspace_review_cycles (
                cycle_id, workspace_id, source_kind, source_task_id, source_item_id,
                source_session_key, source_draft_id, status, trigger_tier,
                trigger_reasons_json, review_base_commits_json, review_target_commits_json,
                dirty_fingerprint_before, current_review_item_id, current_review_session_key,
                current_remediate_item_id, remediate_round, max_remediate_rounds,
                total_auto_rounds_used, max_total_auto_rounds, last_verdict,
                last_p0_count, last_p1_count, last_p2_count,
                initial_p0_count, initial_p1_count, initial_p2_count, round_metrics_json,
                findings_json,
                escalation_reason, last_summary, supplemental_notes_json, finding_decisions_json,
                barrier_released, expected_epoch, context_revision,
                created_at, updated_at, finished_at
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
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
        .bind(cycle.initial_p0_count as i64)
        .bind(cycle.initial_p1_count as i64)
        .bind(cycle.initial_p2_count as i64)
        .bind(round_metrics_json)
        .bind(findings_json)
        .bind(&cycle.escalation_reason)
        .bind(&cycle.last_summary)
        .bind(supplemental_notes_json)
        .bind(finding_decisions_json)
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
        let notice =
            Self::load_review_cycle_notice_tx(&mut tx, &cycle.workspace_id, created.clone())
                .await?;
        tx.commit().await.map_err(db_err)?;
        self.emit_review_cycle_notice(notice);
        Ok(created)
    }

    pub async fn append_review_cycle_supplemental_note(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        note: ReviewSupplementalNote,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        let mut tx = self.begin_write().await?;
        let mut current = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        if current.status.is_terminal() {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' is already terminal ({})",
                current.status.as_str()
            )));
        }
        if current.supplemental_notes.len() >= MAX_REVIEW_SUPPLEMENTAL_NOTES_PER_CYCLE {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' reached maximum supplemental notes limit ({MAX_REVIEW_SUPPLEMENTAL_NOTES_PER_CYCLE})"
            )));
        }
        current.supplemental_notes.push(note);
        let notes_json =
            serde_json::to_string(&current.supplemental_notes).unwrap_or_else(|_| "[]".into());
        let now = now_utc_str();
        sqlx::query(
            "UPDATE workspace_review_cycles SET supplemental_notes_json = ?, updated_at = ? WHERE workspace_id = ? AND cycle_id = ?",
        )
        .bind(notes_json)
        .bind(&now)
        .bind(workspace_id)
        .bind(cycle_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let updated = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        let notice =
            Self::load_review_cycle_notice_tx(&mut tx, workspace_id, updated.clone()).await?;
        tx.commit().await.map_err(db_err)?;
        self.emit_review_cycle_notice(notice);
        Ok(updated)
    }

    pub async fn mark_review_cycle_supplemental_note_delivered(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        note_id: &str,
        session_key: &str,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        let mut tx = self.begin_write().await?;
        let mut current = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        let Some(target) = current
            .supplemental_notes
            .iter_mut()
            .find(|n| n.note_id == note_id)
        else {
            return Ok(current);
        };
        if target.delivered_live && target.delivered_session_key.as_deref() == Some(session_key) {
            return Ok(current);
        }
        target.delivered_live = true;
        target.delivered_session_key = Some(session_key.to_string());
        let notes_json =
            serde_json::to_string(&current.supplemental_notes).unwrap_or_else(|_| "[]".into());
        let now = now_utc_str();
        sqlx::query(
            "UPDATE workspace_review_cycles SET supplemental_notes_json = ?, updated_at = ? WHERE workspace_id = ? AND cycle_id = ?",
        )
        .bind(notes_json)
        .bind(&now)
        .bind(workspace_id)
        .bind(cycle_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        let updated = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        let notice =
            Self::load_review_cycle_notice_tx(&mut tx, workspace_id, updated.clone()).await?;
        tx.commit().await.map_err(db_err)?;
        self.emit_review_cycle_notice(notice);
        Ok(updated)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_review_finding_decision(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        finding_id: &str,
        action: ReviewFindingDecisionAction,
        opinion: String,
        expected_revision: Option<u64>,
        idempotency_key: Option<String>,
    ) -> TaskFlowResult<(WorkspaceReviewCycle, ReviewFindingDecision)> {
        let mut tx = self.begin_write().await?;
        let mut current = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        if current.status != WorkspaceReviewCycleStatus::AwaitingHuman {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' is {}, finding decisions can only be modified in AWAITING_HUMAN",
                current.status.as_str()
            )));
        }
        let matched_finding = current
            .findings
            .iter()
            .find(|f| f.id == finding_id)
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!(
                    "finding '{finding_id}' not found in review cycle '{cycle_id}'"
                ))
            })?
            .clone();
        let cur_round = current.round_metrics.len().min(u8::MAX as usize) as u8;
        let pos = current
            .finding_decisions
            .iter()
            .position(|d| d.finding_id == finding_id && d.round == cur_round && !d.superseded);

        // Check idempotency key BEFORE optimistic revision check so retries with the original
        // expected_revision replay safely after the first write already bumped revision.
        if let Some(ref req_idem) = idempotency_key
            && let Some(idx) = pos
            && current.finding_decisions[idx].idempotency_key.as_deref() == Some(req_idem.as_str())
        {
            let existing = &current.finding_decisions[idx];
            if existing.action == action && existing.opinion == opinion {
                return Ok((current.clone(), existing.clone()));
            }
            return Err(TaskFlowError::Conflict(format!(
                "idempotency_key '{req_idem}' reused with different decision payload for finding '{finding_id}'"
            )));
        }

        let current_rev = pos
            .map(|i| current.finding_decisions[i].revision)
            .unwrap_or(0);
        if let Some(exp) = expected_revision
            && exp != current_rev
        {
            return Err(TaskFlowError::Conflict(format!(
                "stale decision revision for finding '{finding_id}': expected {exp}, actual {current_rev}"
            )));
        }

        let saved = ReviewFindingDecision {
            finding_id: finding_id.to_string(),
            action,
            opinion,
            finding_title: matched_finding.title,
            round: cur_round,
            decided_at: now_utc_str(),
            revision: current_rev.saturating_add(1),
            idempotency_key,
            superseded: false,
        };
        if let Some(idx) = pos {
            current.finding_decisions[idx] = saved.clone();
        } else {
            if current.finding_decisions.len() >= MAX_REVIEW_FINDING_DECISIONS_PER_CYCLE {
                if let Some(prune_idx) = current.finding_decisions.iter().position(|d| {
                    (d.superseded || d.round < cur_round)
                        && d.action != ReviewFindingDecisionAction::Dismiss
                }) {
                    current.finding_decisions.remove(prune_idx);
                } else {
                    return Err(TaskFlowError::Conflict(format!(
                        "review cycle '{cycle_id}' reached maximum finding decisions limit ({MAX_REVIEW_FINDING_DECISIONS_PER_CYCLE})"
                    )));
                }
            }
            current.finding_decisions.push(saved.clone());
        }

        let decisions_json =
            serde_json::to_string(&current.finding_decisions).unwrap_or_else(|_| "[]".into());
        let now = now_utc_str();
        let res = sqlx::query(
            "UPDATE workspace_review_cycles
             SET finding_decisions_json = ?, updated_at = ?
             WHERE workspace_id = ? AND cycle_id = ? AND status = 'AWAITING_HUMAN'",
        )
        .bind(decisions_json)
        .bind(&now)
        .bind(workspace_id)
        .bind(cycle_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() != 1 {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent status change while saving decision for finding '{finding_id}' in cycle '{cycle_id}'"
            )));
        }
        let updated = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        let notice =
            Self::load_review_cycle_notice_tx(&mut tx, workspace_id, updated.clone()).await?;
        tx.commit().await.map_err(db_err)?;
        self.emit_review_cycle_notice(notice);
        Ok((updated, saved))
    }

    pub async fn delete_review_finding_decision(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        finding_id: &str,
        expected_revision: Option<u64>,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        let mut tx = self.begin_write().await?;
        let mut current = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        if current.status != WorkspaceReviewCycleStatus::AwaitingHuman {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' is {}, finding decisions can only be reverted in AWAITING_HUMAN",
                current.status.as_str()
            )));
        }
        if !current.findings.iter().any(|f| f.id == finding_id) {
            return Err(TaskFlowError::NotFound(format!(
                "finding '{finding_id}' not found in review cycle '{cycle_id}'"
            )));
        }
        let cur_round = current.round_metrics.len().min(u8::MAX as usize) as u8;
        let pos = current
            .finding_decisions
            .iter()
            .position(|d| d.finding_id == finding_id && d.round == cur_round && !d.superseded);
        let current_rev = pos
            .map(|i| current.finding_decisions[i].revision)
            .unwrap_or(0);
        if let Some(exp) = expected_revision
            && exp != current_rev
        {
            return Err(TaskFlowError::Conflict(format!(
                "stale decision revision for finding '{finding_id}': expected {exp}, actual {current_rev}"
            )));
        }
        let Some(idx) = pos else {
            return Ok(current);
        };
        current.finding_decisions.remove(idx);
        let decisions_json =
            serde_json::to_string(&current.finding_decisions).unwrap_or_else(|_| "[]".into());
        let now = now_utc_str();
        let res = sqlx::query(
            "UPDATE workspace_review_cycles
             SET finding_decisions_json = ?, updated_at = ?
             WHERE workspace_id = ? AND cycle_id = ? AND status = 'AWAITING_HUMAN'",
        )
        .bind(decisions_json)
        .bind(&now)
        .bind(workspace_id)
        .bind(cycle_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() != 1 {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent status change while reverting decision for finding '{finding_id}' in cycle '{cycle_id}'"
            )));
        }
        let updated = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        let notice =
            Self::load_review_cycle_notice_tx(&mut tx, workspace_id, updated.clone()).await?;
        tx.commit().await.map_err(db_err)?;
        self.emit_review_cycle_notice(notice);
        Ok(updated)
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
        if target_status == WorkspaceReviewCycleStatus::Passed {
            return Err(TaskFlowError::InvalidRequest(
                "use complete_review_cycle_passed_and_advance_commits for PASSED transition".into(),
            ));
        }
        if target_status.is_terminal() && patch.barrier_released == Some(false) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "terminal review cycle status {} must have barrier_released = true",
                target_status.as_str()
            )));
        }
        if target_status.is_in_flight() && patch.barrier_released == Some(true) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "in-flight review cycle status {} cannot have barrier_released = true",
                target_status.as_str()
            )));
        }

        let prev_review_item_id = current.current_review_item_id.clone();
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
        let mut finding_decisions = current.finding_decisions;
        let is_new_verdict = patch.last_verdict.is_some()
            && last_verdict.is_some()
            && matches!(
                current.status,
                WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying
            )
            && !matches!(
                target_status,
                WorkspaceReviewCycleStatus::Reviewing | WorkspaceReviewCycleStatus::Reverifying
            );
        if is_new_verdict && patch.supersede_prior_finding_decisions {
            for d in &mut finding_decisions {
                d.superseded = true;
            }
        }
        let now = now_utc_str();
        let mut initial_p0_count = current.initial_p0_count;
        let mut initial_p1_count = current.initial_p1_count;
        let mut initial_p2_count = current.initial_p2_count;
        let mut round_metrics = current.round_metrics;
        if is_new_verdict {
            if round_metrics.is_empty() {
                initial_p0_count = last_p0_count;
                initial_p1_count = last_p1_count;
                initial_p2_count = last_p2_count;
            }
            let duration_ms = Self::compute_review_item_duration_ms_tx(
                &mut tx,
                workspace_id,
                prev_review_item_id.as_deref(),
                &now,
            )
            .await?;
            let metric = ReviewRoundMetric {
                round: current.remediate_round,
                verdict: last_verdict,
                p0: last_p0_count,
                p1: last_p1_count,
                p2: last_p2_count,
                duration_ms,
                finding_ids: findings.iter().map(|f| f.id.clone()).collect(),
            };
            if let Some(existing) = round_metrics
                .iter_mut()
                .find(|m| m.round == current.remediate_round)
            {
                *existing = metric;
            } else {
                round_metrics.push(metric);
            }
        }
        let round_metrics_json =
            serde_json::to_string(&round_metrics).unwrap_or_else(|_| "[]".into());
        let escalation_reason = patch.escalation_reason.unwrap_or(current.escalation_reason);
        let last_summary = patch.last_summary.unwrap_or(current.last_summary);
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
        let finished_at = if target_status.is_terminal() {
            Some(now.clone())
        } else {
            None
        };

        let findings_json = serde_json::to_string(&findings).unwrap_or_else(|_| "[]".into());
        let finding_decisions_json =
            serde_json::to_string(&finding_decisions).unwrap_or_else(|_| "[]".into());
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
                initial_p0_count = ?,
                initial_p1_count = ?,
                initial_p2_count = ?,
                round_metrics_json = ?,
                findings_json = ?,
                finding_decisions_json = ?,
                escalation_reason = ?,
                last_summary = ?,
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
        .bind(initial_p0_count as i64)
        .bind(initial_p1_count as i64)
        .bind(initial_p2_count as i64)
        .bind(round_metrics_json)
        .bind(findings_json)
        .bind(finding_decisions_json)
        .bind(escalation_reason)
        .bind(last_summary)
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
                    "concurrent active blocking review cycle conflict for workspace '{workspace_id}'"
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
        let notice =
            Self::load_review_cycle_notice_tx(&mut tx, workspace_id, updated.clone()).await?;
        tx.commit().await.map_err(db_err)?;
        self.emit_review_cycle_notice(notice);
        Ok(updated)
    }

    async fn merge_workspace_reviewed_commits_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
        target_commits: &BTreeMap<String, String>,
        now: &str,
    ) -> TaskFlowResult<bool> {
        let has_valid = target_commits.values().any(|s| !s.trim().is_empty());
        if !has_valid {
            return Ok(false);
        }
        let ws_row: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT last_reviewed_commits_json FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let Some((raw_existing,)) = ws_row else {
            return Ok(false);
        };
        let mut merged_commits: BTreeMap<String, String> = raw_existing
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();
        let mut changed = false;
        for (repo_id, sha) in target_commits {
            let clean = sha.trim();
            if !clean.is_empty() && merged_commits.get(repo_id).map(String::as_str) != Some(clean) {
                merged_commits.insert(repo_id.clone(), clean.to_string());
                changed = true;
            }
        }
        if !changed {
            return Ok(false);
        }
        let merged_json = serde_json::to_string(&merged_commits).unwrap_or_else(|_| "{}".into());
        sqlx::query(
            "UPDATE workspaces SET last_reviewed_commits_json = ?, updated_at = ? WHERE workspace_id = ?",
        )
        .bind(merged_json)
        .bind(now)
        .bind(workspace_id)
        .execute(&mut **tx)
        .await
        .map_err(|err| {
            let msg = err.to_string();
            if msg.contains("UNIQUE constraint failed") {
                TaskFlowError::Conflict(format!(
                    "conflict updating last_reviewed_commits for workspace '{workspace_id}'"
                ))
            } else {
                db_err(err)
            }
        })?;
        Ok(true)
    }

    pub async fn advance_workspace_reviewed_commits(
        &self,
        workspace_id: &str,
        target_commits: &BTreeMap<String, String>,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let changed =
            Self::merge_workspace_reviewed_commits_tx(&mut tx, workspace_id, target_commits, &now)
                .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(changed)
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
        self.complete_review_cycle_passed_and_advance_commits_with_summary(
            workspace_id,
            cycle_id,
            verdict,
            p0_count,
            p1_count,
            p2_count,
            findings,
            None,
            target_commits,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn complete_review_cycle_passed_and_advance_commits_with_summary(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        verdict: ReviewVerdict,
        p0_count: u32,
        p1_count: u32,
        p2_count: u32,
        findings: Vec<ReviewFinding>,
        last_summary: Option<&str>,
        target_commits: &BTreeMap<String, String>,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        if verdict != ReviewVerdict::Lgtm || p0_count > 0 || p1_count > 0 {
            return Err(TaskFlowError::InvalidRequest(format!(
                "cannot complete review cycle '{cycle_id}' as PASSED with verdict={} p0={} p1={}",
                verdict.as_str(),
                p0_count,
                p1_count
            )));
        }
        if findings.iter().any(|f| {
            matches!(
                f.severity,
                ReviewFindingSeverity::P0 | ReviewFindingSeverity::P1
            )
        }) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "cannot complete review cycle '{cycle_id}' as PASSED while P0/P1 findings remain"
            )));
        }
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
        let mut initial_p0_count = current.initial_p0_count;
        let mut initial_p1_count = current.initial_p1_count;
        let mut initial_p2_count = current.initial_p2_count;
        let mut round_metrics = current.round_metrics;
        if round_metrics.is_empty() {
            initial_p0_count = p0_count;
            initial_p1_count = p1_count;
            initial_p2_count = p2_count;
        }
        let pass_duration_ms = Self::compute_review_item_duration_ms_tx(
            &mut tx,
            workspace_id,
            current.current_review_item_id.as_deref(),
            &now,
        )
        .await?;
        let pass_metric = ReviewRoundMetric {
            round: current.remediate_round,
            verdict: Some(verdict),
            p0: p0_count,
            p1: p1_count,
            p2: p2_count,
            duration_ms: pass_duration_ms,
            finding_ids: findings.iter().map(|f| f.id.clone()).collect(),
        };
        if let Some(existing) = round_metrics
            .iter_mut()
            .find(|m| m.round == current.remediate_round)
        {
            *existing = pass_metric;
        } else {
            round_metrics.push(pass_metric);
        }
        let round_metrics_json =
            serde_json::to_string(&round_metrics).unwrap_or_else(|_| "[]".into());
        let target_commits_json =
            serde_json::to_string(target_commits).unwrap_or_else(|_| "{}".into());
        let eff_summary = match last_summary {
            Some(raw) => {
                let clean = raw.trim();
                (!clean.is_empty()).then(|| clean.to_string())
            }
            None => current.last_summary,
        };

        let res = sqlx::query(
            r#"
            UPDATE workspace_review_cycles
            SET status = 'PASSED',
                last_verdict = ?,
                last_p0_count = ?,
                last_p1_count = ?,
                last_p2_count = ?,
                initial_p0_count = ?,
                initial_p1_count = ?,
                initial_p2_count = ?,
                round_metrics_json = ?,
                findings_json = ?,
                review_target_commits_json = ?,
                escalation_reason = NULL,
                last_summary = ?,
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
        .bind(initial_p0_count as i64)
        .bind(initial_p1_count as i64)
        .bind(initial_p2_count as i64)
        .bind(round_metrics_json)
        .bind(findings_json)
        .bind(target_commits_json)
        .bind(eff_summary)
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
                    "concurrent active blocking review cycle conflict for workspace '{workspace_id}'"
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

        let _ =
            Self::merge_workspace_reviewed_commits_tx(&mut tx, workspace_id, target_commits, &now)
                .await?;

        let updated = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        let notice =
            Self::load_review_cycle_notice_tx(&mut tx, workspace_id, updated.clone()).await?;
        tx.commit().await.map_err(db_err)?;
        self.emit_review_cycle_notice(notice);
        Ok(updated)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn mark_review_cycle_awaiting_human_from(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        allowed_from: &[WorkspaceReviewCycleStatus],
        reason: &str,
        verdict: Option<ReviewVerdict>,
        p0_count: u32,
        p1_count: u32,
        p2_count: u32,
        findings: Vec<ReviewFinding>,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        self.mark_review_cycle_awaiting_human_with_summary_from(
            workspace_id,
            cycle_id,
            allowed_from,
            reason,
            verdict,
            p0_count,
            p1_count,
            p2_count,
            findings,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn mark_review_cycle_awaiting_human_with_summary_from(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        allowed_from: &[WorkspaceReviewCycleStatus],
        reason: &str,
        verdict: Option<ReviewVerdict>,
        p0_count: u32,
        p1_count: u32,
        p2_count: u32,
        findings: Vec<ReviewFinding>,
        last_summary: Option<&str>,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        let patch_summary = last_summary.map(|raw| {
            let clean = raw.trim();
            (!clean.is_empty()).then(|| clean.to_string())
        });
        self.transition_review_cycle_status_checked(
            workspace_id,
            cycle_id,
            allowed_from,
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::AwaitingHuman),
                last_verdict: Some(verdict),
                last_p0_count: Some(p0_count),
                last_p1_count: Some(p1_count),
                last_p2_count: Some(p2_count),
                findings: Some(findings),
                escalation_reason: Some(Some(reason.trim().to_string())),
                last_summary: patch_summary,
                barrier_released: Some(false),
                ..Default::default()
            },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn mark_review_cycle_awaiting_human_with_new_verdict_from(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        allowed_from: &[WorkspaceReviewCycleStatus],
        reason: &str,
        verdict: Option<ReviewVerdict>,
        p0_count: u32,
        p1_count: u32,
        p2_count: u32,
        findings: Vec<ReviewFinding>,
        last_summary: Option<&str>,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        let patch_summary = last_summary.map(|raw| {
            let clean = raw.trim();
            (!clean.is_empty()).then(|| clean.to_string())
        });
        self.transition_review_cycle_status_checked(
            workspace_id,
            cycle_id,
            allowed_from,
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::AwaitingHuman),
                last_verdict: Some(verdict),
                last_p0_count: Some(p0_count),
                last_p1_count: Some(p1_count),
                last_p2_count: Some(p2_count),
                findings: Some(findings),
                escalation_reason: Some(Some(reason.trim().to_string())),
                last_summary: patch_summary,
                barrier_released: Some(false),
                supersede_prior_finding_decisions: true,
                ..Default::default()
            },
        )
        .await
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
        self.mark_review_cycle_awaiting_human_from(
            workspace_id,
            cycle_id,
            &[],
            reason,
            verdict,
            p0_count,
            p1_count,
            p2_count,
            findings,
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
        let (cycle, _) = self
            .cancel_review_cycle_by_user_with_baseline_commits(workspace_id, cycle_id, reason, None)
            .await?;
        Ok(cycle)
    }

    pub async fn cancel_review_cycle_by_user_with_baseline_commits(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        reason: Option<&str>,
        advance_commits: Option<&BTreeMap<String, String>>,
    ) -> TaskFlowResult<(WorkspaceReviewCycle, bool)> {
        let mut tx = self.begin_write().await?;
        let current = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        if current.status.is_terminal() {
            return Err(TaskFlowError::Conflict(format!(
                "review cycle '{cycle_id}' is already terminal ({})",
                current.status.as_str()
            )));
        }
        let (current_rowid,): (i64,) = sqlx::query_as(
            "SELECT rowid FROM workspace_review_cycles WHERE workspace_id = ? AND cycle_id = ?",
        )
        .bind(workspace_id)
        .bind(cycle_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let ws_raw_commits: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT last_reviewed_commits_json FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let ws_existing_commits: BTreeMap<String, String> = ws_raw_commits
            .and_then(|(raw,)| raw)
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        let later_terminal_rows: Vec<(String, String)> = sqlx::query_as(
            r#"
            SELECT status, review_target_commits_json
            FROM workspace_review_cycles
            WHERE workspace_id = ?
              AND cycle_id != ?
              AND (created_at > ? OR (created_at = ? AND rowid > ?))
              AND status IN ('PASSED', 'CANCELLED_BY_USER')
            "#,
        )
        .bind(workspace_id)
        .bind(cycle_id)
        .bind(&current.created_at)
        .bind(&current.created_at)
        .bind(current_rowid)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        let has_later_passed_or_advanced = later_terminal_rows.iter().any(|(st, raw_targets)| {
            if st == "PASSED" {
                return true;
            }
            if st == "CANCELLED_BY_USER" {
                let later_targets: BTreeMap<String, String> =
                    serde_json::from_str(raw_targets).unwrap_or_default();
                return later_targets.iter().any(|(repo_id, target_sha)| {
                    let clean_target = target_sha.trim();
                    !clean_target.is_empty()
                        && ws_existing_commits.get(repo_id).map(|s| s.trim()) == Some(clean_target)
                });
            }
            false
        });
        let filtered_advance_commits: BTreeMap<String, String> = if has_later_passed_or_advanced {
            BTreeMap::new()
        } else if let Some(commits) = advance_commits {
            commits
                .iter()
                .filter_map(|(repo_id, target_sha)| {
                    let clean_target = target_sha.trim();
                    if clean_target.is_empty() {
                        return None;
                    }
                    let existing = ws_existing_commits
                        .get(repo_id)
                        .map(|s| s.trim())
                        .filter(|s| !s.is_empty());
                    let cycle_base = current
                        .review_base_commits
                        .get(repo_id)
                        .map(|s| s.trim())
                        .filter(|s| !s.is_empty());
                    if existing.is_none() || existing == cycle_base {
                        Some((repo_id.clone(), clean_target.to_string()))
                    } else {
                        None
                    }
                })
                .collect()
        } else {
            BTreeMap::new()
        };

        let now = now_utc_str();
        let escalation_reason = reason
            .map(|r| Some(r.trim().to_string()))
            .unwrap_or(current.escalation_reason);
        let eff_target_commits_json = if !filtered_advance_commits.is_empty()
            && current.review_target_commits.is_empty()
        {
            serde_json::to_string(&filtered_advance_commits).unwrap_or_else(|_| "{}".into())
        } else {
            serde_json::to_string(&current.review_target_commits).unwrap_or_else(|_| "{}".into())
        };
        let res = sqlx::query(
            r#"
            UPDATE workspace_review_cycles
            SET status = 'CANCELLED_BY_USER',
                escalation_reason = ?,
                review_target_commits_json = ?,
                barrier_released = 1,
                updated_at = ?,
                finished_at = ?
            WHERE workspace_id = ?
              AND cycle_id = ?
              AND status = ?
            "#,
        )
        .bind(escalation_reason)
        .bind(eff_target_commits_json)
        .bind(&now)
        .bind(&now)
        .bind(workspace_id)
        .bind(cycle_id)
        .bind(current.status.as_str())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() != 1 {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent update on review cycle '{cycle_id}'"
            )));
        }
        let baseline_advanced = if !filtered_advance_commits.is_empty() {
            Self::merge_workspace_reviewed_commits_tx(
                &mut tx,
                workspace_id,
                &filtered_advance_commits,
                &now,
            )
            .await?
        } else {
            false
        };
        let updated = Self::get_review_cycle_tx(&mut tx, workspace_id, cycle_id).await?;
        let notice =
            Self::load_review_cycle_notice_tx(&mut tx, workspace_id, updated.clone()).await?;
        tx.commit().await.map_err(db_err)?;
        self.emit_review_cycle_notice(notice);
        Ok((updated, baseline_advanced))
    }

    pub async fn fail_review_cycle_from(
        &self,
        workspace_id: &str,
        cycle_id: &str,
        allowed_from: &[WorkspaceReviewCycleStatus],
        reason: &str,
    ) -> TaskFlowResult<WorkspaceReviewCycle> {
        self.transition_review_cycle_status_checked(
            workspace_id,
            cycle_id,
            allowed_from,
            ReviewCycleTransitionPatch {
                next_status: Some(WorkspaceReviewCycleStatus::Failed),
                escalation_reason: Some(Some(reason.trim().to_string())),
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
        self.fail_review_cycle_from(workspace_id, cycle_id, &[], reason)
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
        self.prepare_session_idle_item_for_autofix_inner(
            workspace_id,
            item_id,
            expected_epoch,
            expected_context_revision,
            expected_min_runtime_seq,
            AutofixItemConfigMode::ReviewRemediation {
                meta: review_auto_fix,
                prompt: next_exec_command,
            },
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

    /// Atomically increments `total_auto_rounds_used` in SQL on any active `REMEDIATING` review
    /// cycle when a v2.7.2 guard auto-fix round is dispatched during review remediation (5A shared budget).
    pub async fn record_guard_autofix_round_on_active_review_cycle(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceReviewCycle>> {
        let mut tx = self.begin_write().await?;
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
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let blocking = row.into_model()?;
        if blocking.status != WorkspaceReviewCycleStatus::Remediating {
            return Ok(Some(blocking));
        }
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_review_cycles
            SET total_auto_rounds_used = CASE
                    WHEN total_auto_rounds_used < 255 THEN total_auto_rounds_used + 1
                    ELSE 255
                END,
                updated_at = ?
            WHERE workspace_id = ?
              AND cycle_id = ?
              AND status = 'REMEDIATING'
            "#,
        )
        .bind(&now)
        .bind(workspace_id)
        .bind(&blocking.cycle_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() != 1 {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent update while incrementing auto rounds on review cycle '{}'",
                blocking.cycle_id
            )));
        }
        let updated = Self::get_review_cycle_tx(&mut tx, workspace_id, &blocking.cycle_id).await?;
        let notice =
            Self::load_review_cycle_notice_tx(&mut tx, workspace_id, updated.clone()).await?;
        tx.commit().await.map_err(db_err)?;
        self.emit_review_cycle_notice(notice);
        Ok(Some(updated))
    }

    pub async fn patch_task_item_structured_outcome_field(
        &self,
        item_id: &str,
        key: &str,
        value: serde_json::Value,
    ) -> TaskFlowResult<bool> {
        let clean_key = key.trim();
        if clean_key.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "structured_outcome field key cannot be empty".into(),
            ));
        }
        let mut tx = self.begin_write().await?;
        let existing: Option<Option<String>> =
            sqlx::query_scalar("SELECT structured_outcome_json FROM task_items WHERE item_id = ?")
                .bind(item_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let Some(existing_json) = existing else {
            return Ok(false);
        };
        let mut map = match existing_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
        {
            Some(serde_json::Value::Object(obj)) => obj,
            _ => serde_json::Map::new(),
        };
        map.insert(clean_key.to_string(), value);
        let serialized = serde_json::to_string(&serde_json::Value::Object(map))
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?;
        let res =
            sqlx::query("UPDATE task_items SET structured_outcome_json = ? WHERE item_id = ?")
                .bind(&serialized)
                .bind(item_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    #[doc(hidden)]
    pub async fn set_task_item_updated_at_for_test(
        &self,
        item_id: &str,
        updated_at: &str,
    ) -> TaskFlowResult<()> {
        sqlx::query("UPDATE task_items SET updated_at = ? WHERE item_id = ?")
            .bind(updated_at)
            .bind(item_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }
}
