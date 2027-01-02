use sqlx::FromRow;
use taskflow_proto::{
    ManagedSubsessionReviewDecision, ManagedSubsessionStatus, TaskFlowError, TaskFlowResult,
    WorkspaceManagedSubsession,
};

use crate::repo::{TaskFlowRepo, db_err, now_utc_str};

#[derive(FromRow)]
struct ManagedSubsessionRow {
    subsession_id: String,
    workspace_id: String,
    session_key: String,
    parent_session_key: String,
    title: String,
    goal: String,
    context_brief: String,
    context_files_json: String,
    focus_repos_json: Option<String>,
    task_id: String,
    item_id: String,
    status: String,
    review_item_id: Option<String>,
    review_decision: Option<String>,
    review_note: Option<String>,
    rework_count: i64,
    created_at: String,
    updated_at: String,
    destroyed_at: Option<String>,
}

impl ManagedSubsessionRow {
    fn into_model(self) -> TaskFlowResult<WorkspaceManagedSubsession> {
        let status = ManagedSubsessionStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "invalid managed subsession status: {}",
                self.status
            ))
        })?;
        let review_decision = self
            .review_decision
            .as_deref()
            .and_then(ManagedSubsessionReviewDecision::parse);
        let context_files: Vec<String> =
            serde_json::from_str(&self.context_files_json).unwrap_or_default();
        let focus_repos: Vec<String> = self
            .focus_repos_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_default();
        Ok(WorkspaceManagedSubsession {
            subsession_id: self.subsession_id,
            workspace_id: self.workspace_id,
            session_key: self.session_key,
            parent_session_key: self.parent_session_key,
            title: self.title,
            goal: self.goal,
            context_brief: self.context_brief,
            context_files,
            focus_repos,
            task_id: self.task_id,
            item_id: self.item_id,
            status,
            review_item_id: self.review_item_id,
            review_decision,
            review_note: self.review_note,
            rework_count: self.rework_count.max(0) as u32,
            created_at: self.created_at,
            updated_at: self.updated_at,
            destroyed_at: self.destroyed_at,
            agent_profile: None,
            model: None,
            thought_level: None,
            last_activity_at: None,
            live_turn_count: None,
            live_event_count: None,
        })
    }
}

#[derive(Default)]
pub struct CreateManagedSubsessionRecord {
    pub subsession_id: String,
    pub workspace_id: String,
    pub session_key: String,
    pub parent_session_key: String,
    pub title: String,
    pub goal: String,
    pub context_brief: String,
    pub context_files: Vec<String>,
    pub focus_repos: Vec<String>,
    pub task_id: String,
    pub item_id: String,
}

impl TaskFlowRepo {
    pub async fn create_managed_subsession(
        &self,
        rec: CreateManagedSubsessionRecord,
    ) -> TaskFlowResult<WorkspaceManagedSubsession> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let files_json =
            serde_json::to_string(&rec.context_files).unwrap_or_else(|_| "[]".to_string());
        let focus_repos_json = (!rec.focus_repos.is_empty())
            .then(|| serde_json::to_string(&rec.focus_repos).ok())
            .flatten();
        sqlx::query(
            r#"
            INSERT INTO workspace_managed_subsessions (
                subsession_id, workspace_id, session_key, parent_session_key,
                title, goal, context_brief, context_files_json, focus_repos_json,
                task_id, item_id, status, review_item_id, review_decision,
                review_note, rework_count, created_at, updated_at, destroyed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', NULL, NULL, NULL, 0, ?, ?, NULL)
            "#,
        )
        .bind(&rec.subsession_id)
        .bind(&rec.workspace_id)
        .bind(&rec.session_key)
        .bind(&rec.parent_session_key)
        .bind(&rec.title)
        .bind(&rec.goal)
        .bind(&rec.context_brief)
        .bind(&files_json)
        .bind(&focus_repos_json)
        .bind(&rec.task_id)
        .bind(&rec.item_id)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, &rec.workspace_id)
            .await?;
        let row: ManagedSubsessionRow =
            sqlx::query_as("SELECT * FROM workspace_managed_subsessions WHERE subsession_id = ?")
                .bind(&rec.subsession_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        row.into_model()
    }

    pub async fn get_managed_subsession(
        &self,
        workspace_id: &str,
        subsession_id: &str,
    ) -> TaskFlowResult<WorkspaceManagedSubsession> {
        let row: Option<ManagedSubsessionRow> = sqlx::query_as(
            "SELECT * FROM workspace_managed_subsessions WHERE workspace_id = ? AND subsession_id = ?",
        )
        .bind(workspace_id)
        .bind(subsession_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| {
            TaskFlowError::NotFound(format!(
                "managed subsession {subsession_id} not found in workspace {workspace_id}"
            ))
        })?
        .into_model()
    }

    pub async fn list_workspace_managed_subsessions(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<WorkspaceManagedSubsession>> {
        let rows: Vec<ManagedSubsessionRow> = sqlx::query_as(
            r#"
            SELECT * FROM workspace_managed_subsessions
            WHERE workspace_id = ?
            ORDER BY created_at DESC, subsession_id DESC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(ManagedSubsessionRow::into_model)
            .collect()
    }

    pub async fn find_managed_subsession_by_item_id(
        &self,
        workspace_id: &str,
        item_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceManagedSubsession>> {
        let row: Option<ManagedSubsessionRow> = sqlx::query_as(
            r#"
            SELECT * FROM workspace_managed_subsessions
            WHERE workspace_id = ? AND item_id = ?
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .bind(item_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.map(ManagedSubsessionRow::into_model).transpose()
    }

    pub async fn find_managed_subsession_by_review_item_id(
        &self,
        workspace_id: &str,
        review_item_id: &str,
    ) -> TaskFlowResult<Option<WorkspaceManagedSubsession>> {
        let row: Option<ManagedSubsessionRow> = sqlx::query_as(
            r#"
            SELECT * FROM workspace_managed_subsessions
            WHERE workspace_id = ? AND review_item_id = ?
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .bind(review_item_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.map(ManagedSubsessionRow::into_model).transpose()
    }

    pub async fn mark_managed_subsession_running(
        &self,
        workspace_id: &str,
        subsession_id: &str,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_managed_subsessions
            SET status = 'RUNNING', updated_at = ?
            WHERE workspace_id = ? AND subsession_id = ?
              AND status IN ('PENDING', 'REWORK_REQUESTED')
            "#,
        )
        .bind(&now)
        .bind(workspace_id)
        .bind(subsession_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 1 {
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn mark_managed_subsession_pending_review(
        &self,
        workspace_id: &str,
        subsession_id: &str,
        expected_item_id: &str,
        review_note: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_managed_subsessions
            SET status = 'PENDING_MAIN_REVIEW',
                review_item_id = NULL,
                review_note = COALESCE(?, review_note),
                updated_at = ?
            WHERE workspace_id = ? AND subsession_id = ? AND item_id = ?
              AND status IN ('PENDING', 'RUNNING', 'REWORK_REQUESTED', 'FAILED', 'REVIEWING')
            "#,
        )
        .bind(review_note)
        .bind(&now)
        .bind(workspace_id)
        .bind(subsession_id)
        .bind(expected_item_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 1 {
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    /// Forward-only promotion of a terminal managed subsession to `PENDING_MAIN_REVIEW`.
    /// Never reverts `REVIEWING` or terminal (`ACCEPTED`/`CANCELLED`/`DESTROYED`) rows and
    /// never clears an active `review_item_id`.
    pub async fn promote_managed_subsession_to_pending_review(
        &self,
        workspace_id: &str,
        subsession_id: &str,
        expected_item_id: &str,
        review_note: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_managed_subsessions
            SET status = 'PENDING_MAIN_REVIEW',
                review_item_id = NULL,
                review_note = COALESCE(?, review_note),
                updated_at = ?
            WHERE workspace_id = ? AND subsession_id = ? AND item_id = ?
              AND status IN ('PENDING', 'RUNNING', 'REWORK_REQUESTED', 'FAILED')
            "#,
        )
        .bind(review_note)
        .bind(&now)
        .bind(workspace_id)
        .bind(subsession_id)
        .bind(expected_item_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 1 {
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn mark_managed_subsession_reviewing(
        &self,
        workspace_id: &str,
        subsession_id: &str,
        review_item_id: &str,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_managed_subsessions
            SET status = 'REVIEWING',
                review_item_id = ?,
                updated_at = ?
            WHERE workspace_id = ? AND subsession_id = ?
              AND status = 'PENDING_MAIN_REVIEW'
            "#,
        )
        .bind(review_item_id)
        .bind(&now)
        .bind(workspace_id)
        .bind(subsession_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 1 {
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn record_managed_subsession_rework(
        &self,
        workspace_id: &str,
        subsession_id: &str,
        new_item_id: &str,
        note: Option<&str>,
        context_brief_patch: Option<&str>,
    ) -> TaskFlowResult<WorkspaceManagedSubsession> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_managed_subsessions
            SET status = 'REWORK_REQUESTED',
                item_id = ?,
                review_item_id = NULL,
                review_decision = 'REWORK',
                review_note = ?,
                context_brief = CASE
                    WHEN ? IS NOT NULL AND length(trim(?)) > 0 THEN
                        CASE WHEN length(trim(context_brief)) > 0
                             THEN context_brief || char(10) || char(10) || trim(?)
                             ELSE trim(?)
                        END
                    ELSE context_brief
                END,
                rework_count = rework_count + 1,
                updated_at = ?
            WHERE workspace_id = ? AND subsession_id = ?
              AND status IN ('PENDING_MAIN_REVIEW', 'REVIEWING', 'FAILED', 'RUNNING', 'PENDING')
            "#,
        )
        .bind(new_item_id)
        .bind(note)
        .bind(context_brief_patch)
        .bind(context_brief_patch)
        .bind(context_brief_patch)
        .bind(context_brief_patch)
        .bind(&now)
        .bind(workspace_id)
        .bind(subsession_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        if res.rows_affected() != 1 {
            return Err(TaskFlowError::Conflict(format!(
                "controlled subsession '{subsession_id}' cannot transition to REWORK_REQUESTED"
            )));
        }
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;

        let row: ManagedSubsessionRow = sqlx::query_as(
            "SELECT * FROM workspace_managed_subsessions WHERE workspace_id = ? AND subsession_id = ?",
        )
        .bind(workspace_id)
        .bind(subsession_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        row.into_model()
    }

    pub async fn mark_managed_subsession_accepted(
        &self,
        workspace_id: &str,
        subsession_id: &str,
        note: Option<&str>,
    ) -> TaskFlowResult<WorkspaceManagedSubsession> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_managed_subsessions
            SET status = 'ACCEPTED',
                review_decision = 'ACCEPT',
                review_note = COALESCE(?, review_note),
                updated_at = ?
            WHERE workspace_id = ? AND subsession_id = ?
              AND status NOT IN ('CANCELLED', 'DESTROYED')
            "#,
        )
        .bind(note)
        .bind(&now)
        .bind(workspace_id)
        .bind(subsession_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::Conflict(format!(
                "controlled subsession '{subsession_id}' cannot transition to ACCEPTED (already CANCELLED or DESTROYED)"
            )));
        }
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        let row: ManagedSubsessionRow = sqlx::query_as(
            "SELECT * FROM workspace_managed_subsessions WHERE workspace_id = ? AND subsession_id = ?",
        )
        .bind(workspace_id)
        .bind(subsession_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        row.into_model()
    }

    pub async fn mark_managed_subsession_cancelled(
        &self,
        workspace_id: &str,
        subsession_id: &str,
        note: Option<&str>,
    ) -> TaskFlowResult<WorkspaceManagedSubsession> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_managed_subsessions
            SET status = 'CANCELLED',
                review_decision = 'CANCEL',
                review_note = COALESCE(?, review_note),
                review_item_id = NULL,
                updated_at = ?
            WHERE workspace_id = ? AND subsession_id = ?
              AND status NOT IN ('ACCEPTED', 'DESTROYED')
            "#,
        )
        .bind(note)
        .bind(&now)
        .bind(workspace_id)
        .bind(subsession_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::Conflict(format!(
                "controlled subsession '{subsession_id}' cannot transition to CANCELLED (already ACCEPTED or DESTROYED)"
            )));
        }
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        let row: ManagedSubsessionRow = sqlx::query_as(
            "SELECT * FROM workspace_managed_subsessions WHERE workspace_id = ? AND subsession_id = ?",
        )
        .bind(workspace_id)
        .bind(subsession_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        row.into_model()
    }

    pub async fn mark_managed_subsession_destroyed(
        &self,
        workspace_id: &str,
        subsession_id: &str,
    ) -> TaskFlowResult<WorkspaceManagedSubsession> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        sqlx::query(
            r#"
            UPDATE workspace_managed_subsessions
            SET status = 'DESTROYED',
                destroyed_at = COALESCE(destroyed_at, ?),
                updated_at = ?
            WHERE workspace_id = ? AND subsession_id = ?
            "#,
        )
        .bind(&now)
        .bind(&now)
        .bind(workspace_id)
        .bind(subsession_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id).await?;
        let row: ManagedSubsessionRow = sqlx::query_as(
            "SELECT * FROM workspace_managed_subsessions WHERE workspace_id = ? AND subsession_id = ?",
        )
        .bind(workspace_id)
        .bind(subsession_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        row.into_model()
    }

    pub async fn mark_managed_subsession_failed(
        &self,
        workspace_id: &str,
        subsession_id: &str,
        note: Option<&str>,
    ) -> TaskFlowResult<bool> {
        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE workspace_managed_subsessions
            SET status = 'FAILED',
                review_note = COALESCE(?, review_note),
                updated_at = ?
            WHERE workspace_id = ? AND subsession_id = ?
              AND status NOT IN ('ACCEPTED', 'CANCELLED', 'DESTROYED')
            "#,
        )
        .bind(note)
        .bind(&now)
        .bind(workspace_id)
        .bind(subsession_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 1 {
            crate::drafts_repo::invalidate_workspace_harvest_audit_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    pub async fn list_pending_review_managed_subsessions(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<WorkspaceManagedSubsession>> {
        let rows: Vec<ManagedSubsessionRow> = sqlx::query_as(
            r#"
            SELECT * FROM workspace_managed_subsessions
            WHERE workspace_id = ? AND status = 'PENDING_MAIN_REVIEW'
            ORDER BY updated_at ASC, subsession_id ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(ManagedSubsessionRow::into_model)
            .collect()
    }
}
