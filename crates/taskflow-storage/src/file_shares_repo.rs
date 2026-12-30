use crate::repo::{TaskFlowRepo, db_err, now_utc_ms_str, parse_utc};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Duration, Utc};
use ring::rand::{SecureRandom, SystemRandom};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, QueryBuilder, Sqlite};
use taskflow_proto::{
    TaskFlowError, TaskFlowResult, WorkspaceFileScope, WorkspaceFileShareSummary,
};
use uuid::Uuid;

pub const MAX_ACTIVE_SHARES_PER_WORKSPACE: i64 = 200;

#[derive(Debug, Clone)]
pub struct CreateWorkspaceFileShareInput {
    pub workspace_id: String,
    pub scope: WorkspaceFileScope,
    pub repo_id: Option<String>,
    pub file_path: String,
    pub source_mode: String,
    pub ttl_secs: u64,
}

#[derive(FromRow)]
struct FileShareRow {
    share_id: String,
    workspace_id: String,
    scope: String,
    repo_id: Option<String>,
    file_path: String,
    source_mode: String,
    created_at: String,
    expires_at: String,
    revoked_at: Option<String>,
    access_count: i64,
    last_accessed_at: Option<String>,
}

const FILE_SHARE_SELECT: &str = r#"
    SELECT share_id, workspace_id, scope, repo_id, file_path, source_mode,
           created_at, expires_at, revoked_at, access_count, last_accessed_at
    FROM workspace_file_shares
"#;

fn parse_scope(raw: &str) -> WorkspaceFileScope {
    match raw.trim().to_ascii_lowercase().as_str() {
        "data" => WorkspaceFileScope::Data,
        "tmp" => WorkspaceFileScope::Tmp,
        _ => WorkspaceFileScope::Workspace,
    }
}

fn scope_to_db_str(scope: WorkspaceFileScope) -> &'static str {
    match scope {
        WorkspaceFileScope::Workspace => "workspace",
        WorkspaceFileScope::Data => "data",
        WorkspaceFileScope::Tmp => "tmp",
    }
}

fn format_utc_ms(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn row_to_summary(row: FileShareRow, now: DateTime<Utc>) -> WorkspaceFileShareSummary {
    let expires_dt = parse_utc(&row.expires_at);
    let active = row.revoked_at.is_none() && expires_dt.is_some_and(|dt| dt > now);
    WorkspaceFileShareSummary {
        share_id: row.share_id,
        workspace_id: row.workspace_id,
        scope: parse_scope(&row.scope),
        repo_id: row.repo_id,
        path: row.file_path,
        source: row.source_mode,
        created_at: row.created_at,
        expires_at: row.expires_at,
        revoked_at: row.revoked_at,
        access_count: row.access_count,
        last_accessed_at: row.last_accessed_at,
        active,
    }
}

/// Computes the lowercase SHA-256 hex digest of a raw temporary file-share token.
pub fn hash_file_share_token(raw_token: &str) -> String {
    let digest = Sha256::digest(raw_token.as_bytes());
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn generate_file_share_token() -> TaskFlowResult<(String, String)> {
    let mut bytes = [0u8; 32];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| TaskFlowError::Internal("failed generating file share token".into()))?;
    let raw = URL_SAFE_NO_PAD.encode(bytes);
    let hash = hash_file_share_token(&raw);
    Ok((raw, hash))
}

impl TaskFlowRepo {
    /// Creates a persisted single-file share record storing only `SHA-256(token)`.
    /// Returns `(summary, raw_token)`.
    pub async fn create_workspace_file_share(
        &self,
        input: CreateWorkspaceFileShareInput,
    ) -> TaskFlowResult<(WorkspaceFileShareSummary, String)> {
        let mut tx = self.begin_write().await?;
        let exists: Option<(i64,)> =
            sqlx::query_as("SELECT 1 FROM workspaces WHERE workspace_id = ? LIMIT 1")
                .bind(&input.workspace_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "workspace '{}' not found",
                input.workspace_id
            )));
        }

        let now = Utc::now();
        let now_str = format_utc_ms(now);
        let (active_count,): (i64,) = sqlx::query_as(
            r#"
            SELECT COUNT(*) FROM workspace_file_shares
            WHERE workspace_id = ? AND revoked_at IS NULL AND expires_at > ?
            "#,
        )
        .bind(&input.workspace_id)
        .bind(&now_str)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        if active_count >= MAX_ACTIVE_SHARES_PER_WORKSPACE {
            return Err(TaskFlowError::Conflict(format!(
                "workspace '{}' reached maximum active file shares ({MAX_ACTIVE_SHARES_PER_WORKSPACE})",
                input.workspace_id
            )));
        }

        let share_id = format!(
            "FSH-{}",
            Uuid::new_v4().simple().to_string()[..10].to_ascii_uppercase()
        );
        let (raw_token, token_hash) = generate_file_share_token()?;
        let expires_at = now + Duration::seconds(input.ttl_secs as i64);
        let expires_str = format_utc_ms(expires_at);
        let scope_str = scope_to_db_str(input.scope);

        sqlx::query(
            r#"
            INSERT INTO workspace_file_shares (
                share_id, workspace_id, scope, repo_id, file_path, source_mode,
                token_hash, created_at, expires_at, revoked_at, access_count, last_accessed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, 0, NULL)
            "#,
        )
        .bind(&share_id)
        .bind(&input.workspace_id)
        .bind(scope_str)
        .bind(&input.repo_id)
        .bind(&input.file_path)
        .bind(&input.source_mode)
        .bind(&token_hash)
        .bind(&now_str)
        .bind(&expires_str)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        let summary = WorkspaceFileShareSummary {
            share_id,
            workspace_id: input.workspace_id,
            scope: input.scope,
            repo_id: input.repo_id,
            path: input.file_path,
            source: input.source_mode,
            created_at: now_str,
            expires_at: expires_str,
            revoked_at: None,
            access_count: 0,
            last_accessed_at: None,
            active: true,
        };
        Ok((summary, raw_token))
    }

    pub async fn list_workspace_file_shares(
        &self,
        workspace_id: &str,
        scope: Option<WorkspaceFileScope>,
        repo_id: Option<&str>,
        file_path: Option<&str>,
        include_inactive: bool,
    ) -> TaskFlowResult<Vec<WorkspaceFileShareSummary>> {
        let exists: Option<(i64,)> =
            sqlx::query_as("SELECT 1 FROM workspaces WHERE workspace_id = ? LIMIT 1")
                .bind(workspace_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        if exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "workspace '{workspace_id}' not found"
            )));
        }

        let now = Utc::now();
        let now_str = format_utc_ms(now);
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(FILE_SHARE_SELECT);
        qb.push(" WHERE workspace_id = ").push_bind(workspace_id);
        if let Some(sc) = scope {
            qb.push(" AND scope = ").push_bind(scope_to_db_str(sc));
        }
        if let Some(rid) = repo_id.map(str::trim).filter(|s| !s.is_empty()) {
            qb.push(" AND LOWER(COALESCE(repo_id, '')) = LOWER(")
                .push_bind(rid)
                .push(")");
        }
        if let Some(fp) = file_path.map(str::trim).filter(|s| !s.is_empty()) {
            qb.push(" AND file_path = ").push_bind(fp);
        }
        if !include_inactive {
            qb.push(" AND revoked_at IS NULL AND expires_at > ")
                .push_bind(&now_str);
        }
        qb.push(" ORDER BY created_at DESC, share_id DESC");

        let rows: Vec<FileShareRow> = qb
            .build_query_as()
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(rows.into_iter().map(|r| row_to_summary(r, now)).collect())
    }

    pub async fn get_workspace_file_share_by_token_hash(
        &self,
        token_hash: &str,
    ) -> TaskFlowResult<Option<WorkspaceFileShareSummary>> {
        let now = Utc::now();
        let row: Option<FileShareRow> =
            sqlx::query_as(&format!("{FILE_SHARE_SELECT} WHERE token_hash = ? LIMIT 1"))
                .bind(token_hash)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        Ok(row.map(|r| row_to_summary(r, now)))
    }

    pub async fn record_workspace_file_share_access(
        &self,
        share_id: &str,
        accessed_at: DateTime<Utc>,
    ) -> TaskFlowResult<bool> {
        let ts = format_utc_ms(accessed_at);
        let res = sqlx::query(
            r#"
            UPDATE workspace_file_shares
            SET access_count = access_count + 1,
                last_accessed_at = ?
            WHERE share_id = ?
              AND revoked_at IS NULL
              AND expires_at > ?
            "#,
        )
        .bind(&ts)
        .bind(share_id)
        .bind(&ts)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn revoke_workspace_file_share(
        &self,
        workspace_id: &str,
        share_id: &str,
    ) -> TaskFlowResult<WorkspaceFileShareSummary> {
        let mut tx = self.begin_write().await?;
        let row: Option<FileShareRow> = sqlx::query_as(&format!(
            "{FILE_SHARE_SELECT} WHERE share_id = ? AND workspace_id = ? LIMIT 1"
        ))
        .bind(share_id)
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(mut found) = row else {
            return Err(TaskFlowError::NotFound(format!(
                "file share '{share_id}' not found in workspace '{workspace_id}'"
            )));
        };

        let now = Utc::now();
        if found.revoked_at.is_none() {
            let now_str = now_utc_ms_str();
            sqlx::query(
                "UPDATE workspace_file_shares SET revoked_at = ? WHERE share_id = ? AND workspace_id = ?",
            )
            .bind(&now_str)
            .bind(share_id)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
            found.revoked_at = Some(now_str);
        }

        tx.commit().await.map_err(db_err)?;
        let mut summary = row_to_summary(found, now);
        summary.active = false;
        Ok(summary)
    }

    pub async fn sweep_expired_or_revoked_file_shares(
        &self,
        retention_secs: i64,
    ) -> TaskFlowResult<u64> {
        let cutoff = format_utc_ms(Utc::now() - Duration::seconds(retention_secs.max(0)));
        let res = sqlx::query(
            r#"
            DELETE FROM workspace_file_shares
            WHERE (revoked_at IS NOT NULL AND revoked_at <= ?)
               OR expires_at <= ?
            "#,
        )
        .bind(&cutoff)
        .bind(&cutoff)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected())
    }

    #[doc(hidden)]
    pub async fn set_file_share_expires_at_for_test(
        &self,
        share_id: &str,
        expires_at: DateTime<Utc>,
    ) -> TaskFlowResult<()> {
        let ts = format_utc_ms(expires_at);
        let res = sqlx::query("UPDATE workspace_file_shares SET expires_at = ? WHERE share_id = ?")
            .bind(&ts)
            .bind(share_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "file share '{share_id}' not found"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{
        CreateWorkspaceRequest, GitRepoSource, InteractionTimeoutPolicy, TaskPriority,
    };

    async fn create_ws(repo: &TaskFlowRepo, ws_id: &str) {
        repo.create_workspace(
            CreateWorkspaceRequest {
                workspace_id: Some(ws_id.to_string()),
                name: format!("WS {ws_id}"),
                owner_group: "default".into(),
                common_goal: "test file shares".into(),
                retention_policy: Default::default(),
                git_source: GitRepoSource::BuiltinManaged {
                    base_ref: "main".into(),
                },
                default_input_timeout: InteractionTimeoutPolicy::default(),
                allow_auto_plan_mutation: false,
                priority: TaskPriority::P1,
                required_slots: 1,
                disk_quota_mb: 1024,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: None,
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![],
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();
    }

    async fn setup_repo_with_ws(ws_id: &str) -> TaskFlowRepo {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        create_ws(&repo, ws_id).await;
        repo
    }

    #[tokio::test]
    async fn file_shares_lifecycle_isolation_cap_sweep_and_cascade() {
        let repo = setup_repo_with_ws("WS-SHARE-A").await;
        create_ws(&repo, "WS-SHARE-B").await;

        let (summary_a, raw_token_a) = repo
            .create_workspace_file_share(CreateWorkspaceFileShareInput {
                workspace_id: "WS-SHARE-A".into(),
                scope: WorkspaceFileScope::Workspace,
                repo_id: None,
                file_path: "docs/guide.md".into(),
                source_mode: "auto".into(),
                ttl_secs: 3600,
            })
            .await
            .unwrap();
        assert!(summary_a.share_id.starts_with("FSH-"));
        assert!(summary_a.active);
        assert_eq!(summary_a.access_count, 0);
        assert!(raw_token_a.len() >= 40);

        // Raw token must NOT be persisted in DB; only SHA-256 hash matches.
        let stored_hash: (String,) =
            sqlx::query_as("SELECT token_hash FROM workspace_file_shares WHERE share_id = ?")
                .bind(&summary_a.share_id)
                .fetch_one(&repo.pool)
                .await
                .unwrap();
        assert_ne!(stored_hash.0, raw_token_a);
        assert_eq!(stored_hash.0, hash_file_share_token(&raw_token_a));

        let looked_up = repo
            .get_workspace_file_share_by_token_hash(&hash_file_share_token(&raw_token_a))
            .await
            .unwrap()
            .expect("share must exist");
        assert_eq!(looked_up.share_id, summary_a.share_id);
        assert!(looked_up.active);

        assert!(
            repo.record_workspace_file_share_access(&summary_a.share_id, Utc::now())
                .await
                .unwrap(),
            "active share access should increment"
        );
        let after_access = repo
            .get_workspace_file_share_by_token_hash(&hash_file_share_token(&raw_token_a))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_access.access_count, 1);
        assert!(after_access.last_accessed_at.is_some());

        // Cross-workspace isolation: B cannot list or revoke A's share.
        let list_b = repo
            .list_workspace_file_shares("WS-SHARE-B", None, None, None, true)
            .await
            .unwrap();
        assert!(list_b.is_empty());
        let cross_revoke = repo
            .revoke_workspace_file_share("WS-SHARE-B", &summary_a.share_id)
            .await;
        assert!(matches!(cross_revoke, Err(TaskFlowError::NotFound(_))));

        // Revoke inside A succeeds and hides from active list unless include_inactive=true.
        let revoked = repo
            .revoke_workspace_file_share("WS-SHARE-A", &summary_a.share_id)
            .await
            .unwrap();
        assert!(!revoked.active);
        assert!(revoked.revoked_at.is_some());
        assert!(
            !repo
                .record_workspace_file_share_access(&summary_a.share_id, Utc::now())
                .await
                .unwrap(),
            "revoked share must not accept access recording"
        );
        let after_revoked_access = repo
            .get_workspace_file_share_by_token_hash(&hash_file_share_token(&raw_token_a))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_revoked_access.access_count, 1);
        assert!(
            repo.list_workspace_file_shares("WS-SHARE-A", None, None, None, false)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            repo.list_workspace_file_shares("WS-SHARE-A", None, None, None, true)
                .await
                .unwrap()
                .len(),
            1
        );

        // Sweep deletes old revoked/expired shares only when past retention (inclusive <= cutoff).
        assert_eq!(
            repo.sweep_expired_or_revoked_file_shares(3600)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            repo.sweep_expired_or_revoked_file_shares(0).await.unwrap(),
            1
        );

        // Same-millisecond / immediate expiry cutoff is also swept when retention_secs = 0.
        let (expiring_summary, _) = repo
            .create_workspace_file_share(CreateWorkspaceFileShareInput {
                workspace_id: "WS-SHARE-A".into(),
                scope: WorkspaceFileScope::Workspace,
                repo_id: None,
                file_path: "docs/expiring.md".into(),
                source_mode: "auto".into(),
                ttl_secs: 3600,
            })
            .await
            .unwrap();
        repo.set_file_share_expires_at_for_test(&expiring_summary.share_id, Utc::now())
            .await
            .unwrap();
        assert_eq!(
            repo.sweep_expired_or_revoked_file_shares(3600)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            repo.sweep_expired_or_revoked_file_shares(0).await.unwrap(),
            1
        );

        // Enforce active cap per workspace.
        for i in 0..MAX_ACTIVE_SHARES_PER_WORKSPACE {
            repo.create_workspace_file_share(CreateWorkspaceFileShareInput {
                workspace_id: "WS-SHARE-B".into(),
                scope: WorkspaceFileScope::Data,
                repo_id: Some("r1".into()),
                file_path: format!("f{i}.txt"),
                source_mode: "live".into(),
                ttl_secs: 3600,
            })
            .await
            .unwrap();
        }
        let over_cap = repo
            .create_workspace_file_share(CreateWorkspaceFileShareInput {
                workspace_id: "WS-SHARE-B".into(),
                scope: WorkspaceFileScope::Data,
                repo_id: Some("r1".into()),
                file_path: "overflow.txt".into(),
                source_mode: "live".into(),
                ttl_secs: 3600,
            })
            .await;
        assert!(matches!(over_cap, Err(TaskFlowError::Conflict(_))));

        // Workspace deletion cascades / removes file shares.
        repo.delete_workspace("WS-SHARE-B").await.unwrap();
        let (rem,): (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM workspace_file_shares WHERE workspace_id = ?")
                .bind("WS-SHARE-B")
                .fetch_one(&repo.pool)
                .await
                .unwrap();
        assert_eq!(rem, 0);
    }
}
