use crate::repo::{TaskFlowRepo, db_err, now_utc_ms_str};
use sqlx::FromRow;
use taskflow_proto::{
    ContextRefreshAuditJob, ContextRefreshAuditStatus, ContextRefreshPreviewResponse,
    GovernanceAuditSuggestion, TaskFlowError, TaskFlowResult,
};

const MAX_RETAINED_TERMINAL_JOBS_PER_WS: i64 = 5;

const JOB_SELECT: &str = r#"
    SELECT job_id, workspace_id, status, agent_profile, model_id, focus_hint,
           base_metadata_version, workspace_was_active, phase, tool_calls_count,
           recent_steps_json, proposal_json, governance_suggestions_json,
           warnings_json, error_message, created_at, updated_at, finished_at
    FROM workspace_context_refresh_jobs
"#;

#[derive(FromRow)]
struct AuditJobRow {
    job_id: String,
    workspace_id: String,
    status: String,
    agent_profile: Option<String>,
    model_id: Option<String>,
    focus_hint: Option<String>,
    base_metadata_version: i64,
    workspace_was_active: i64,
    phase: String,
    tool_calls_count: i64,
    recent_steps_json: String,
    proposal_json: Option<String>,
    governance_suggestions_json: String,
    warnings_json: String,
    error_message: Option<String>,
    created_at: String,
    updated_at: String,
    finished_at: Option<String>,
}

fn row_to_job(r: AuditJobRow) -> TaskFlowResult<ContextRefreshAuditJob> {
    let status = ContextRefreshAuditStatus::parse_str(&r.status).ok_or_else(|| {
        TaskFlowError::Internal(format!(
            "invalid workspace_context_refresh_jobs.status '{}'",
            r.status
        ))
    })?;
    let recent_steps: Vec<String> = serde_json::from_str(&r.recent_steps_json).unwrap_or_default();
    let proposal: Option<ContextRefreshPreviewResponse> = r
        .proposal_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok());
    let governance_suggestions: Vec<GovernanceAuditSuggestion> =
        serde_json::from_str(&r.governance_suggestions_json).unwrap_or_default();
    let warnings: Vec<String> = serde_json::from_str(&r.warnings_json).unwrap_or_default();
    Ok(ContextRefreshAuditJob {
        job_id: r.job_id,
        workspace_id: r.workspace_id,
        status,
        agent_profile: r.agent_profile,
        model_id: r.model_id,
        focus_hint: r.focus_hint,
        base_metadata_version: r.base_metadata_version,
        workspace_was_active: r.workspace_was_active != 0,
        phase: r.phase,
        tool_calls_count: r.tool_calls_count.max(0) as u32,
        recent_steps,
        proposal,
        governance_suggestions,
        warnings,
        error_message: r.error_message,
        created_at: r.created_at,
        updated_at: r.updated_at,
        finished_at: r.finished_at,
    })
}

impl TaskFlowRepo {
    /// Atomically inserts a new RUNNING context refresh audit job if none is currently running
    /// for the workspace, and trims older terminal jobs to keep at most 5 per workspace.
    pub async fn create_context_refresh_audit_job(
        &self,
        job: &ContextRefreshAuditJob,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let active_id: Option<(String,)> = sqlx::query_as(
            "SELECT job_id FROM workspace_context_refresh_jobs WHERE workspace_id = ? AND status = 'RUNNING' LIMIT 1",
        )
        .bind(&job.workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some((existing_id,)) = active_id {
            return Err(TaskFlowError::Conflict(format!(
                "context refresh audit job '{existing_id}' is already running for workspace '{}'",
                job.workspace_id
            )));
        }

        let recent_steps_json = serde_json::to_string(&job.recent_steps)
            .map_err(|e| TaskFlowError::Internal(format!("serialize recent_steps: {e}")))?;
        let proposal_json = job
            .proposal
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| TaskFlowError::Internal(format!("serialize audit proposal: {e}")))?;
        let suggestions_json = serde_json::to_string(&job.governance_suggestions).map_err(|e| {
            TaskFlowError::Internal(format!("serialize governance_suggestions: {e}"))
        })?;
        let warnings_json = serde_json::to_string(&job.warnings)
            .map_err(|e| TaskFlowError::Internal(format!("serialize warnings: {e}")))?;

        sqlx::query(
            r#"
            INSERT INTO workspace_context_refresh_jobs (
                job_id, workspace_id, status, agent_profile, model_id, focus_hint,
                base_metadata_version, workspace_was_active, phase, tool_calls_count,
                recent_steps_json, proposal_json, governance_suggestions_json,
                warnings_json, error_message, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&job.job_id)
        .bind(&job.workspace_id)
        .bind(job.status.as_str())
        .bind(&job.agent_profile)
        .bind(&job.model_id)
        .bind(&job.focus_hint)
        .bind(job.base_metadata_version)
        .bind(i64::from(job.workspace_was_active))
        .bind(&job.phase)
        .bind(i64::from(job.tool_calls_count))
        .bind(&recent_steps_json)
        .bind(&proposal_json)
        .bind(&suggestions_json)
        .bind(&warnings_json)
        .bind(&job.error_message)
        .bind(&job.created_at)
        .bind(&job.updated_at)
        .bind(&job.finished_at)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        // Retain only the 5 most recent terminal jobs per workspace.
        sqlx::query(
            r#"
            DELETE FROM workspace_context_refresh_jobs
            WHERE workspace_id = ?
              AND status != 'RUNNING'
              AND job_id NOT IN (
                  SELECT job_id FROM workspace_context_refresh_jobs
                  WHERE workspace_id = ? AND status != 'RUNNING'
                  ORDER BY created_at DESC, job_id DESC
                  LIMIT ?
              )
            "#,
        )
        .bind(&job.workspace_id)
        .bind(&job.workspace_id)
        .bind(MAX_RETAINED_TERMINAL_JOBS_PER_WS)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn get_context_refresh_audit_job(
        &self,
        workspace_id: &str,
        job_id: &str,
    ) -> TaskFlowResult<ContextRefreshAuditJob> {
        let sql = format!("{JOB_SELECT} WHERE workspace_id = ? AND job_id = ? LIMIT 1");
        let row: Option<AuditJobRow> = sqlx::query_as(&sql)
            .bind(workspace_id)
            .bind(job_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        let r = row.ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "context refresh audit job '{job_id}' not found in workspace '{workspace_id}'"
            ))
        })?;
        row_to_job(r)
    }

    pub async fn get_latest_context_refresh_audit_job(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<ContextRefreshAuditJob>> {
        let sql = format!(
            "{JOB_SELECT} WHERE workspace_id = ? ORDER BY created_at DESC, job_id DESC LIMIT 1"
        );
        let row: Option<AuditJobRow> = sqlx::query_as(&sql)
            .bind(workspace_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        row.map(row_to_job).transpose()
    }

    pub async fn update_context_refresh_audit_progress(
        &self,
        workspace_id: &str,
        job_id: &str,
        phase: &str,
        tool_calls_count: u32,
        recent_steps: &[String],
    ) -> TaskFlowResult<()> {
        let steps_json = serde_json::to_string(recent_steps)
            .map_err(|e| TaskFlowError::Internal(format!("serialize recent_steps: {e}")))?;
        let now = now_utc_ms_str();
        sqlx::query(
            r#"
            UPDATE workspace_context_refresh_jobs
            SET phase = ?, tool_calls_count = ?, recent_steps_json = ?, updated_at = ?
            WHERE workspace_id = ? AND job_id = ? AND status = 'RUNNING'
            "#,
        )
        .bind(phase)
        .bind(i64::from(tool_calls_count))
        .bind(&steps_json)
        .bind(&now)
        .bind(workspace_id)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn complete_context_refresh_audit_job(
        &self,
        workspace_id: &str,
        job_id: &str,
        proposal: &ContextRefreshPreviewResponse,
        governance_suggestions: &[GovernanceAuditSuggestion],
        warnings: &[String],
    ) -> TaskFlowResult<ContextRefreshAuditJob> {
        let proposal_json = serde_json::to_string(proposal)
            .map_err(|e| TaskFlowError::Internal(format!("serialize audit proposal: {e}")))?;
        let suggestions_json = serde_json::to_string(governance_suggestions).map_err(|e| {
            TaskFlowError::Internal(format!("serialize governance_suggestions: {e}"))
        })?;
        let warnings_json = serde_json::to_string(warnings)
            .map_err(|e| TaskFlowError::Internal(format!("serialize warnings: {e}")))?;
        let now = now_utc_ms_str();
        sqlx::query(
            r#"
            UPDATE workspace_context_refresh_jobs
            SET status = 'COMPLETED',
                phase = 'COMPLETED',
                proposal_json = ?,
                governance_suggestions_json = ?,
                warnings_json = ?,
                error_message = NULL,
                updated_at = ?,
                finished_at = ?
            WHERE workspace_id = ? AND job_id = ? AND status = 'RUNNING'
            "#,
        )
        .bind(&proposal_json)
        .bind(&suggestions_json)
        .bind(&warnings_json)
        .bind(&now)
        .bind(&now)
        .bind(workspace_id)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        self.get_context_refresh_audit_job(workspace_id, job_id)
            .await
    }

    pub async fn fail_context_refresh_audit_job(
        &self,
        workspace_id: &str,
        job_id: &str,
        error_message: &str,
    ) -> TaskFlowResult<ContextRefreshAuditJob> {
        let now = now_utc_ms_str();
        sqlx::query(
            r#"
            UPDATE workspace_context_refresh_jobs
            SET status = 'FAILED',
                phase = 'FAILED',
                error_message = ?,
                updated_at = ?,
                finished_at = ?
            WHERE workspace_id = ? AND job_id = ? AND status = 'RUNNING'
            "#,
        )
        .bind(error_message)
        .bind(&now)
        .bind(&now)
        .bind(workspace_id)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        self.get_context_refresh_audit_job(workspace_id, job_id)
            .await
    }

    pub async fn transition_context_refresh_audit_status(
        &self,
        workspace_id: &str,
        job_id: &str,
        target: ContextRefreshAuditStatus,
    ) -> TaskFlowResult<ContextRefreshAuditJob> {
        let now = now_utc_ms_str();
        let mut tx = self.begin_write().await?;
        let select_sql = format!("{JOB_SELECT} WHERE workspace_id = ? AND job_id = ? LIMIT 1");
        let cur_row: Option<AuditJobRow> = sqlx::query_as(&select_sql)
            .bind(workspace_id)
            .bind(job_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
        let cur = row_to_job(cur_row.ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "context refresh audit job '{job_id}' not found in workspace '{workspace_id}'"
            ))
        })?)?;
        if cur.status == target {
            tx.commit().await.map_err(db_err)?;
            return Ok(cur);
        }
        let allowed = matches!(
            (cur.status, target),
            (
                ContextRefreshAuditStatus::Running,
                ContextRefreshAuditStatus::Cancelled
            ) | (
                ContextRefreshAuditStatus::Completed,
                ContextRefreshAuditStatus::Applied
            ) | (
                ContextRefreshAuditStatus::Completed,
                ContextRefreshAuditStatus::Discarded
            )
        );
        if !allowed {
            return Err(TaskFlowError::Conflict(format!(
                "cannot transition context refresh audit job '{job_id}' from {} to {}",
                cur.status.as_str(),
                target.as_str()
            )));
        }
        let res = sqlx::query(
            r#"
            UPDATE workspace_context_refresh_jobs
            SET status = ?, phase = ?, updated_at = ?, finished_at = COALESCE(finished_at, ?)
            WHERE workspace_id = ? AND job_id = ? AND status = ?
            "#,
        )
        .bind(target.as_str())
        .bind(target.as_str())
        .bind(&now)
        .bind(&now)
        .bind(workspace_id)
        .bind(job_id)
        .bind(cur.status.as_str())
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() != 1 {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent status change prevented transition of context refresh audit job '{job_id}' from {} to {}",
                cur.status.as_str(),
                target.as_str()
            )));
        }
        let updated_row: AuditJobRow = sqlx::query_as(&select_sql)
            .bind(workspace_id)
            .bind(job_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        row_to_job(updated_row)
    }

    pub async fn fail_orphaned_running_context_refresh_jobs_on_startup(
        &self,
    ) -> TaskFlowResult<u64> {
        let now = now_utc_ms_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_context_refresh_jobs
            SET status = 'FAILED',
                phase = 'FAILED',
                error_message = 'control restarted during context refresh audit',
                updated_at = ?,
                finished_at = ?
            WHERE status = 'RUNNING'
            "#,
        )
        .bind(&now)
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn context_refresh_jobs_repo_enforces_single_running_retains_five_and_recovers_startup() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(
                taskflow_proto::CreateWorkspaceRequest {
                    workspace_id: None,
                    name: "CRF Test".into(),
                    work_dir: Some("crf-test".into()),
                    owner_group: "core".into(),
                    common_goal: "Test".into(),
                    retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                    git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                        base_ref: "master".into(),
                    },
                    default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
                    allow_auto_plan_mutation: false,
                    priority: taskflow_proto::TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 128,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
                    seed_files: vec![],
                    default_acp_profile: None,
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    resource_bindings: vec![],
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    process_data_store: None,
                    context_manifest: None,
                    governance_bindings: vec![],
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap();

        let make_job = |id: &str, ts: &str| ContextRefreshAuditJob {
            job_id: id.into(),
            workspace_id: ws.workspace_id.clone(),
            status: ContextRefreshAuditStatus::Running,
            agent_profile: Some("agy".into()),
            model_id: None,
            focus_hint: None,
            base_metadata_version: 1,
            workspace_was_active: false,
            phase: "QUEUED".into(),
            tool_calls_count: 0,
            recent_steps: vec![],
            proposal: None,
            governance_suggestions: vec![],
            warnings: vec![],
            error_message: None,
            created_at: ts.into(),
            updated_at: ts.into(),
            finished_at: None,
        };

        repo.create_context_refresh_audit_job(&make_job("CRF-1", "2026-12-25T00:00:01.000Z"))
            .await
            .unwrap();
        let dup_err = repo
            .create_context_refresh_audit_job(&make_job("CRF-2", "2026-12-25T00:00:02.000Z"))
            .await
            .unwrap_err();
        assert!(matches!(dup_err, TaskFlowError::Conflict(_)));

        repo.update_context_refresh_audit_progress(
            &ws.workspace_id,
            "CRF-1",
            "EXPLORING",
            3,
            &["read AGENTS.md".into()],
        )
        .await
        .unwrap();
        let cur = repo
            .get_context_refresh_audit_job(&ws.workspace_id, "CRF-1")
            .await
            .unwrap();
        assert_eq!(cur.tool_calls_count, 3);
        assert_eq!(cur.phase, "EXPLORING");

        let recovered = repo
            .fail_orphaned_running_context_refresh_jobs_on_startup()
            .await
            .unwrap();
        assert_eq!(recovered, 1);
        let failed = repo
            .get_context_refresh_audit_job(&ws.workspace_id, "CRF-1")
            .await
            .unwrap();
        assert_eq!(failed.status, ContextRefreshAuditStatus::Failed);
        assert!(
            failed
                .error_message
                .as_deref()
                .unwrap_or("")
                .contains("control restarted")
        );

        // Insert 6 more jobs and finish them -> only latest 5 terminal retained.
        for i in 2..=7 {
            let id = format!("CRF-{i}");
            let ts = format!("2026-12-25T00:00:0{i}.000Z");
            repo.create_context_refresh_audit_job(&make_job(&id, &ts))
                .await
                .unwrap();
            repo.transition_context_refresh_audit_status(
                &ws.workspace_id,
                &id,
                ContextRefreshAuditStatus::Cancelled,
            )
            .await
            .unwrap();
        }
        assert!(
            repo.get_context_refresh_audit_job(&ws.workspace_id, "CRF-1")
                .await
                .is_err()
        );
        let latest = repo
            .get_latest_context_refresh_audit_job(&ws.workspace_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest.job_id, "CRF-7");

        // Verify transactional CAS status guards reject illegal terminal overwrites while allowing valid + idempotent transitions.
        repo.create_context_refresh_audit_job(&make_job("CRF-8", "2026-12-25T00:00:08.000Z"))
            .await
            .unwrap();
        let dummy_proposal = taskflow_proto::ContextRefreshPreviewResponse {
            workspace_id: ws.workspace_id.clone(),
            metadata_version: 1,
            workspace_status: taskflow_proto::WorkspaceStatus::Idle,
            scan_source: "ACP_AUDIT".into(),
            effective_mode: "ACP_AUDIT".into(),
            llm_available: false,
            llm_endpoint_label: None,
            data_repo_branch: None,
            data_repo_head_sha: None,
            multi_repo_heads: std::collections::BTreeMap::new(),
            data_hotspots: vec![],
            common_goal: "g".into(),
            current_manifest: Default::default(),
            proposed_manifest: Default::default(),
            unassigned_docs: vec![],
            workspace_file_candidates: vec![],
            warnings: vec![],
            shared_context_hints: vec![],
            suggested_common_goal: None,
            llm_error_detail: None,
            anchor_preview: String::new(),
            anchor_preview_budget: 1600,
            change_summary: vec![],
            dead_links: vec![],
            stale_doc_hints: vec![],
            governance_diagnostics: vec![],
            latest_audit_job: None,
            implicit_t3_docs_count: 0,
            scanned_at: "2026-12-25T00:00:08Z".into(),
        };
        let completed = repo
            .complete_context_refresh_audit_job(
                &ws.workspace_id,
                "CRF-8",
                &dummy_proposal,
                &[],
                &[],
            )
            .await
            .unwrap();
        assert_eq!(completed.status, ContextRefreshAuditStatus::Completed);
        assert!(matches!(
            repo.transition_context_refresh_audit_status(
                &ws.workspace_id,
                "CRF-8",
                ContextRefreshAuditStatus::Cancelled
            )
            .await
            .unwrap_err(),
            TaskFlowError::Conflict(_)
        ));
        let applied = repo
            .transition_context_refresh_audit_status(
                &ws.workspace_id,
                "CRF-8",
                ContextRefreshAuditStatus::Applied,
            )
            .await
            .unwrap();
        assert_eq!(applied.status, ContextRefreshAuditStatus::Applied);
        // Idempotent repeat succeeds.
        assert_eq!(
            repo.transition_context_refresh_audit_status(
                &ws.workspace_id,
                "CRF-8",
                ContextRefreshAuditStatus::Applied
            )
            .await
            .unwrap()
            .status,
            ContextRefreshAuditStatus::Applied
        );
        // APPLIED -> DISCARDED must fail with Conflict and keep APPLIED intact.
        assert!(matches!(
            repo.transition_context_refresh_audit_status(
                &ws.workspace_id,
                "CRF-8",
                ContextRefreshAuditStatus::Discarded
            )
            .await
            .unwrap_err(),
            TaskFlowError::Conflict(_)
        ));
        let still_applied = repo
            .get_context_refresh_audit_job(&ws.workspace_id, "CRF-8")
            .await
            .unwrap();
        assert_eq!(still_applied.status, ContextRefreshAuditStatus::Applied);
        assert!(still_applied.proposal.is_some());

        // DISCARDED -> APPLIED and FAILED -> APPLIED must fail with Conflict.
        repo.create_context_refresh_audit_job(&make_job("CRF-9", "2026-12-25T00:00:09.000Z"))
            .await
            .unwrap();
        repo.complete_context_refresh_audit_job(
            &ws.workspace_id,
            "CRF-9",
            &dummy_proposal,
            &[],
            &[],
        )
        .await
        .unwrap();
        repo.transition_context_refresh_audit_status(
            &ws.workspace_id,
            "CRF-9",
            ContextRefreshAuditStatus::Discarded,
        )
        .await
        .unwrap();
        assert!(matches!(
            repo.transition_context_refresh_audit_status(
                &ws.workspace_id,
                "CRF-9",
                ContextRefreshAuditStatus::Applied
            )
            .await
            .unwrap_err(),
            TaskFlowError::Conflict(_)
        ));

        repo.create_context_refresh_audit_job(&make_job("CRF-10", "2026-12-25T00:00:10.000Z"))
            .await
            .unwrap();
        repo.fail_context_refresh_audit_job(&ws.workspace_id, "CRF-10", "boom")
            .await
            .unwrap();
        assert!(matches!(
            repo.transition_context_refresh_audit_status(
                &ws.workspace_id,
                "CRF-10",
                ContextRefreshAuditStatus::Applied
            )
            .await
            .unwrap_err(),
            TaskFlowError::Conflict(_)
        ));
    }
}
