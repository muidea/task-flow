use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::{
    FromRow, QueryBuilder, Sqlite, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{collections::BTreeMap, str::FromStr, sync::Arc};
use taskflow_proto::{
    AuthoritativeTaskState, CommitReason, CommitTaskStateRequest, CreateNodeRequest,
    CreateTaskRequest, ExecType, HostInfo, HostingMode, MigrateTaskRequest, MigrationActionType,
    MigrationMode, MigrationOrder, MigrationPhase, ModorchRuntimeSummary, NodeAdminStatus,
    NodeHealthStatus, NodeHeartbeatRequest, NodeHeartbeatResponse, OverviewAlertTask,
    OverviewResponse, PatchNodeRequest, ReleaseManifest, ReportTaskStatusRequest, SessionMode,
    TaskAction, TaskFlowError, TaskFlowResult, TaskLifecycleStatus, TaskListQuery, TaskPriority,
    UpdateJob, UpdateJobStatus, UpdateRole, WorkTask, WorkerNode, WorkerNodeView,
};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct CompletedMigrationGc {
    pub order_id: String,
    pub task_id: String,
    pub source_node_id: Option<String>,
    pub from_epoch: i64,
}

#[derive(Debug, Clone)]
pub struct HeartbeatOutcome {
    pub response: NodeHeartbeatResponse,
    pub gc_targets: Vec<CompletedMigrationGc>,
}

#[derive(Debug, Clone)]
pub struct HealthTransition {
    pub node_id: String,
    pub old_health: NodeHealthStatus,
    pub new_health: NodeHealthStatus,
}

#[derive(Clone)]
pub struct TaskFlowRepo {
    pool: SqlitePool,
    slot_alloc_lock: Arc<Mutex<()>>,
}

#[derive(FromRow)]
struct NodeRow {
    node_id: String,
    name: String,
    endpoint: String,
    zone: String,
    capability_tags_json: String,
    max_slots: i32,
    cpu_usage_pct: f64,
    mem_usage_pct: f64,
    disk_total_mb: i64,
    disk_used_mb: i64,
    admin_status: String,
    health_status: String,
    last_report_seq: i64,
    last_heartbeat_at: Option<String>,
    created_at: String,
    host_info_json: String,
}

#[derive(FromRow)]
struct TaskRow {
    task_id: String,
    name: String,
    owner_group: String,
    session_mode: String,
    priority: String,
    exec_type: String,
    exec_command: String,
    env_config_json: String,
    git_repo_url: String,
    git_base_ref: String,
    required_slots: i32,
    disk_quota_mb: i32,
    affinity_tags_json: String,
    status: String,
    progress_pct: i32,
    assigned_node_id: Option<String>,
    current_epoch: i64,
    instance_token: Option<String>,
    head_state_id: Option<String>,
    last_error: Option<String>,
    version: i64,
    created_at: String,
    updated_at: String,
    completed_at: Option<String>,
    head_commit_sha: Option<String>,
    head_stage_name: Option<String>,
}

#[derive(FromRow)]
struct StateRow {
    state_id: String,
    task_id: String,
    parent_state_id: Option<String>,
    epoch: i64,
    state_seq: i64,
    git_branch: String,
    git_commit_sha: String,
    stage_name: String,
    progress_pct: i32,
    session_cursor_json: String,
    workspace_stats_json: String,
    committed_by_node: Option<String>,
    commit_reason: String,
    committed_at: String,
}

#[derive(FromRow)]
struct MigrationRow {
    order_id: String,
    task_id: String,
    action_type: String,
    migration_mode: String,
    source_node_id: Option<String>,
    target_node_id: Option<String>,
    from_epoch: i64,
    to_epoch: i64,
    base_state_id: Option<String>,
    final_state_id: Option<String>,
    phase: String,
    operator: String,
    reason: String,
    error_detail: Option<String>,
    started_at: String,
    finished_at: Option<String>,
    base_commit_sha: Option<String>,
    final_commit_sha: Option<String>,
}

#[derive(FromRow)]
struct UpdateJobRow {
    job_id: String,
    role: String,
    target_id: String,
    from_version: String,
    to_version: String,
    platform: String,
    hosting_mode: String,
    status: String,
    package_sha256: String,
    backup_path: Option<String>,
    restore_admin_status: Option<String>,
    error_detail: Option<String>,
    started_at: String,
    finished_at: Option<String>,
}

impl UpdateJobRow {
    fn into_model(self) -> TaskFlowResult<UpdateJob> {
        let role = UpdateRole::parse(&self.role)
            .ok_or_else(|| TaskFlowError::Internal(format!("bad update role {}", self.role)))?;
        let hosting_mode = HostingMode::parse(&self.hosting_mode).unwrap_or(HostingMode::Manual);
        let status = UpdateJobStatus::parse(&self.status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad update job status {}", self.status))
        })?;
        Ok(UpdateJob {
            job_id: self.job_id,
            role,
            target_id: self.target_id,
            from_version: self.from_version,
            to_version: self.to_version,
            platform: self.platform,
            hosting_mode,
            status,
            package_sha256: self.package_sha256,
            backup_path: self.backup_path,
            restore_admin_status: self.restore_admin_status,
            error_detail: self.error_detail,
            started_at: self.started_at,
            finished_at: self.finished_at,
        })
    }
}

fn now_utc_str() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn parse_utc(ts: &str) -> Option<DateTime<Utc>> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(ts) {
        return Some(dt.with_timezone(&Utc));
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(ts, "%Y-%m-%d %H:%M:%S") {
        return Some(ndt.and_utc());
    }
    None
}

fn db_err(e: sqlx::Error) -> TaskFlowError {
    TaskFlowError::Internal(format!("database error: {e}"))
}

impl NodeRow {
    fn into_model(self) -> TaskFlowResult<WorkerNode> {
        let capability_tags: Vec<String> =
            serde_json::from_str(&self.capability_tags_json).unwrap_or_default();
        let admin_status = NodeAdminStatus::parse(&self.admin_status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad admin_status {}", self.admin_status))
        })?;
        let health_status = NodeHealthStatus::parse(&self.health_status).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad health_status {}", self.health_status))
        })?;
        let host_info: HostInfo = serde_json::from_str(&self.host_info_json).unwrap_or_default();
        Ok(WorkerNode {
            node_id: self.node_id,
            name: self.name,
            endpoint: self.endpoint,
            zone: self.zone,
            capability_tags,
            max_slots: self.max_slots,
            cpu_usage_pct: self.cpu_usage_pct,
            mem_usage_pct: self.mem_usage_pct,
            disk_total_mb: self.disk_total_mb,
            disk_used_mb: self.disk_used_mb,
            admin_status,
            health_status,
            last_report_seq: self.last_report_seq,
            last_heartbeat_at: self.last_heartbeat_at,
            created_at: self.created_at,
            host_info,
        })
    }
}

impl TaskRow {
    fn into_model(self) -> TaskFlowResult<WorkTask> {
        let env_config = serde_json::from_str(&self.env_config_json).unwrap_or_default();
        let affinity_tags: Vec<String> =
            serde_json::from_str(&self.affinity_tags_json).unwrap_or_default();
        let session_mode =
            SessionMode::parse(&self.session_mode).unwrap_or(SessionMode::LongSession);
        let priority = TaskPriority::parse(&self.priority).unwrap_or(TaskPriority::P2);
        let exec_type = ExecType::parse(&self.exec_type).unwrap_or(ExecType::Process);
        let status = TaskLifecycleStatus::parse(&self.status)
            .ok_or_else(|| TaskFlowError::Internal(format!("bad task status {}", self.status)))?;
        Ok(WorkTask {
            task_id: self.task_id,
            name: self.name,
            owner_group: self.owner_group,
            session_mode,
            priority,
            exec_type,
            exec_command: self.exec_command,
            env_config,
            git_repo_url: self.git_repo_url,
            git_base_ref: self.git_base_ref,
            required_slots: self.required_slots,
            disk_quota_mb: self.disk_quota_mb,
            affinity_tags,
            status,
            progress_pct: self.progress_pct.clamp(0, 100) as u8,
            assigned_node_id: self.assigned_node_id,
            current_epoch: self.current_epoch,
            instance_token: self.instance_token,
            head_state_id: self.head_state_id,
            last_error: self.last_error,
            version: self.version,
            created_at: self.created_at,
            updated_at: self.updated_at,
            completed_at: self.completed_at,
            head_commit_sha: self.head_commit_sha,
            head_stage_name: self.head_stage_name,
        })
    }
}

impl StateRow {
    fn into_model(self) -> AuthoritativeTaskState {
        AuthoritativeTaskState {
            state_id: self.state_id,
            task_id: self.task_id,
            parent_state_id: self.parent_state_id,
            epoch: self.epoch,
            state_seq: self.state_seq,
            git_branch: self.git_branch,
            git_commit_sha: self.git_commit_sha,
            stage_name: self.stage_name,
            progress_pct: self.progress_pct.clamp(0, 100) as u8,
            session_cursor: serde_json::from_str(&self.session_cursor_json).unwrap_or_default(),
            workspace_stats: serde_json::from_str(&self.workspace_stats_json).unwrap_or_default(),
            committed_by_node: self.committed_by_node,
            commit_reason: self.commit_reason,
            committed_at: self.committed_at,
        }
    }
}

impl MigrationRow {
    fn into_model(self) -> TaskFlowResult<MigrationOrder> {
        let action_type = MigrationActionType::parse(&self.action_type).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad action_type {}", self.action_type))
        })?;
        let migration_mode = MigrationMode::parse(&self.migration_mode).ok_or_else(|| {
            TaskFlowError::Internal(format!("bad migration_mode {}", self.migration_mode))
        })?;
        let phase = MigrationPhase::parse(&self.phase)
            .ok_or_else(|| TaskFlowError::Internal(format!("bad phase {}", self.phase)))?;
        Ok(MigrationOrder {
            order_id: self.order_id,
            task_id: self.task_id,
            action_type,
            migration_mode,
            source_node_id: self.source_node_id,
            target_node_id: self.target_node_id,
            from_epoch: self.from_epoch,
            to_epoch: self.to_epoch,
            base_state_id: self.base_state_id,
            final_state_id: self.final_state_id,
            phase,
            operator: self.operator,
            reason: self.reason,
            error_detail: self.error_detail,
            started_at: self.started_at,
            finished_at: self.finished_at,
            base_commit_sha: self.base_commit_sha,
            final_commit_sha: self.final_commit_sha,
        })
    }
}

impl TaskFlowRepo {
    pub async fn connect(database_url: &str) -> TaskFlowResult<Self> {
        let is_memory = database_url == "sqlite::memory:" || database_url.contains(":memory:");
        if !is_memory {
            let path_part = database_url.trim_start_matches("sqlite://");
            if let Some(parent) = std::path::Path::new(path_part).parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        TaskFlowError::Internal(format!("failed creating db dir: {e}"))
                    })?;
                }
            }
        }
        let mut opts = SqliteConnectOptions::from_str(database_url)
            .map_err(db_err)?
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(std::time::Duration::from_secs(10));
        if !is_memory {
            opts = opts
                .journal_mode(SqliteJournalMode::Wal)
                .synchronous(SqliteSynchronous::Normal);
        }
        let pool = SqlitePoolOptions::new()
            .max_connections(if is_memory { 1 } else { 16 })
            .connect_with(opts)
            .await
            .map_err(db_err)?;

        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .map_err(|e| TaskFlowError::Internal(format!("migration failed: {e}")))?;

        Ok(Self {
            pool,
            slot_alloc_lock: Arc::new(Mutex::new(())),
        })
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }

    pub async fn list_nodes(&self) -> TaskFlowResult<Vec<WorkerNodeView>> {
        let rows: Vec<NodeRow> = sqlx::query_as(
            r#"
            SELECT node_id, name, endpoint, zone, capability_tags_json, max_slots,
                   cpu_usage_pct, mem_usage_pct, disk_total_mb, disk_used_mb,
                   admin_status, health_status, last_report_seq, last_heartbeat_at, created_at,
                   host_info_json
            FROM worker_nodes
            ORDER BY created_at ASC, node_id ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        let mut views = Vec::with_capacity(rows.len());
        for row in rows {
            let node = row.into_model()?;
            let view = self.enrich_node_view(node).await?;
            views.push(view);
        }
        Ok(views)
    }

    async fn get_node_on<'e, E>(&self, executor: E, node_id: &str) -> TaskFlowResult<WorkerNodeView>
    where
        E: sqlx::Executor<'e, Database = Sqlite>,
    {
        let row: Option<NodeRow> = sqlx::query_as(
            r#"
            SELECT node_id, name, endpoint, zone, capability_tags_json, max_slots,
                   cpu_usage_pct, mem_usage_pct, disk_total_mb, disk_used_mb,
                   admin_status, health_status, last_report_seq, last_heartbeat_at, created_at,
                   host_info_json
            FROM worker_nodes
            WHERE node_id = ?
            "#,
        )
        .bind(node_id)
        .fetch_optional(executor)
        .await
        .map_err(db_err)?;
        let node = row
            .ok_or_else(|| TaskFlowError::NotFound(format!("node {node_id} not found")))?
            .into_model()?;
        self.enrich_node_view(node).await
    }

    pub async fn get_node(&self, node_id: &str) -> TaskFlowResult<WorkerNodeView> {
        self.get_node_on(&self.pool, node_id).await
    }

    async fn enrich_node_view(&self, node: WorkerNode) -> TaskFlowResult<WorkerNodeView> {
        let (used_slots, hosted_count): (i64, i64) = sqlx::query_as(
            r#"
            SELECT COALESCE(SUM(required_slots), 0), COUNT(*)
            FROM work_tasks
            WHERE assigned_node_id = ? AND status != 'COMPLETED'
            "#,
        )
        .bind(&node.node_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;

        let reserved_slots: i64 = sqlx::query_as::<_, (i64,)>(
            r#"
            SELECT COALESCE(SUM(t.required_slots), 0)
            FROM migration_orders m
            JOIN work_tasks t ON m.task_id = t.task_id
            WHERE m.target_node_id = ?
              AND m.phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
              AND (t.assigned_node_id IS NULL OR t.assigned_node_id != ?)
            "#,
        )
        .bind(&node.node_id)
        .bind(&node.node_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?
        .0;

        let used_i32 = used_slots as i32;
        let reserved_i32 = reserved_slots as i32;
        let available_slots = (node.max_slots - used_i32 - reserved_i32).max(0);
        let disk_free_mb = (node.disk_total_mb - node.disk_used_mb).max(0);
        Ok(WorkerNodeView {
            node,
            used_slots: used_i32,
            reserved_slots: reserved_i32,
            available_slots,
            disk_free_mb,
            hosted_task_count: hosted_count,
        })
    }

    async fn enrich_node_view_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        node: WorkerNode,
    ) -> TaskFlowResult<WorkerNodeView> {
        let (used_slots, hosted_count): (i64, i64) = sqlx::query_as(
            r#"
            SELECT COALESCE(SUM(required_slots), 0), COUNT(*)
            FROM work_tasks
            WHERE assigned_node_id = ? AND status != 'COMPLETED'
            "#,
        )
        .bind(&node.node_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?;

        let reserved_slots: i64 = sqlx::query_as::<_, (i64,)>(
            r#"
            SELECT COALESCE(SUM(t.required_slots), 0)
            FROM migration_orders m
            JOIN work_tasks t ON m.task_id = t.task_id
            WHERE m.target_node_id = ?
              AND m.phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
              AND (t.assigned_node_id IS NULL OR t.assigned_node_id != ?)
            "#,
        )
        .bind(&node.node_id)
        .bind(&node.node_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?
        .0;

        let used_i32 = used_slots as i32;
        let reserved_i32 = reserved_slots as i32;
        let available_slots = (node.max_slots - used_i32 - reserved_i32).max(0);
        let disk_free_mb = (node.disk_total_mb - node.disk_used_mb).max(0);
        Ok(WorkerNodeView {
            node,
            used_slots: used_i32,
            reserved_slots: reserved_i32,
            available_slots,
            disk_free_mb,
            hosted_task_count: hosted_count,
        })
    }

    pub async fn upsert_node(&self, req: CreateNodeRequest) -> TaskFlowResult<WorkerNodeView> {
        if req.name.trim().is_empty() || req.endpoint.trim().is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "node name and endpoint are required".into(),
            ));
        }
        if req.max_slots < 1 {
            return Err(TaskFlowError::InvalidRequest(
                "max_slots must be >= 1".into(),
            ));
        }

        let node_id = req
            .node_id
            .unwrap_or_else(|| format!("node-{}", &Uuid::new_v4().simple().to_string()[..8]));
        let tags_json =
            serde_json::to_string(&req.capability_tags).unwrap_or_else(|_| "[]".to_string());
        let now = now_utc_str();

        // Check endpoint uniqueness against other node_ids.
        let conflict: Option<(String,)> =
            sqlx::query_as("SELECT node_id FROM worker_nodes WHERE endpoint = ? AND node_id != ?")
                .bind(&req.endpoint)
                .bind(&node_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        if let Some((other_id,)) = conflict {
            return Err(TaskFlowError::Conflict(format!(
                "endpoint {} already registered by {other_id}",
                req.endpoint
            )));
        }

        let existing: Option<(String,)> =
            sqlx::query_as("SELECT node_id FROM worker_nodes WHERE node_id = ?")
                .bind(&node_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;

        let host_info_opt_json = req
            .host_info
            .as_ref()
            .and_then(|info| serde_json::to_string(info).ok());

        if existing.is_some() {
            if let Some(ref host_json) = host_info_opt_json {
                sqlx::query(
                    r#"
                    UPDATE worker_nodes
                    SET name = ?, endpoint = ?, zone = ?, capability_tags_json = ?,
                        max_slots = ?, disk_total_mb = ?, disk_used_mb = ?,
                        admin_status = CASE WHEN admin_status = 'OFFLINE' THEN 'ONLINE' ELSE admin_status END,
                        health_status = 'HEALTHY', last_report_seq = 0, last_heartbeat_at = ?, host_info_json = ?
                    WHERE node_id = ?
                    "#,
                )
                .bind(&req.name)
                .bind(&req.endpoint)
                .bind(&req.zone)
                .bind(&tags_json)
                .bind(req.max_slots)
                .bind(req.disk_total_mb)
                .bind(req.disk_used_mb)
                .bind(&now)
                .bind(host_json)
                .bind(&node_id)
                .execute(&self.pool)
                .await
                .map_err(db_err)?;
            } else {
                sqlx::query(
                    r#"
                    UPDATE worker_nodes
                    SET name = ?, endpoint = ?, zone = ?, capability_tags_json = ?,
                        max_slots = ?, disk_total_mb = ?, disk_used_mb = ?,
                        admin_status = CASE WHEN admin_status = 'OFFLINE' THEN 'ONLINE' ELSE admin_status END,
                        health_status = 'HEALTHY', last_report_seq = 0, last_heartbeat_at = ?
                    WHERE node_id = ?
                    "#,
                )
                .bind(&req.name)
                .bind(&req.endpoint)
                .bind(&req.zone)
                .bind(&tags_json)
                .bind(req.max_slots)
                .bind(req.disk_total_mb)
                .bind(req.disk_used_mb)
                .bind(&now)
                .bind(&node_id)
                .execute(&self.pool)
                .await
                .map_err(db_err)?;
            }
        } else {
            let insert_host_json = host_info_opt_json.unwrap_or_else(|| "{}".to_string());
            sqlx::query(
                r#"
                INSERT INTO worker_nodes (
                    node_id, name, endpoint, zone, capability_tags_json, max_slots,
                    disk_total_mb, disk_used_mb, admin_status, health_status, last_heartbeat_at, created_at,
                    host_info_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ONLINE', 'HEALTHY', ?, ?, ?)
                "#,
            )
            .bind(&node_id)
            .bind(&req.name)
            .bind(&req.endpoint)
            .bind(&req.zone)
            .bind(&tags_json)
            .bind(req.max_slots)
            .bind(req.disk_total_mb)
            .bind(req.disk_used_mb)
            .bind(&now)
            .bind(&now)
            .bind(&insert_host_json)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        }

        self.get_node(&node_id).await
    }

    pub async fn patch_node(
        &self,
        node_id: &str,
        req: PatchNodeRequest,
    ) -> TaskFlowResult<WorkerNodeView> {
        let (view, active_tasks) = self.patch_node_returning_active_tasks(node_id, req).await?;
        if view.node.admin_status == NodeAdminStatus::Offline && !active_tasks.is_empty() {
            let now = now_utc_str();
            sqlx::query(
                r#"
                UPDATE work_tasks
                SET status = 'PAUSED', updated_at = ?, version = version + 1
                WHERE assigned_node_id = ? AND status IN ('RUNNING', 'SESSION_IDLE')
                "#,
            )
            .bind(&now)
            .bind(node_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        }
        Ok(view)
    }

    pub async fn patch_node_returning_active_tasks(
        &self,
        node_id: &str,
        req: PatchNodeRequest,
    ) -> TaskFlowResult<(WorkerNodeView, Vec<WorkTask>)> {
        let _slot_guard = self.slot_alloc_lock.lock().await;
        let view = self.get_node(node_id).await?;
        if let Some(new_max) = req.max_slots {
            if new_max < 1 {
                return Err(TaskFlowError::InvalidRequest(
                    "max_slots must be >= 1".into(),
                ));
            }
            if new_max < view.used_slots + view.reserved_slots {
                return Err(TaskFlowError::InsufficientSlots(format!(
                    "cannot lower max_slots ({new_max}) below currently used/reserved slots ({})",
                    view.used_slots + view.reserved_slots
                )));
            }
        }

        let name = req.name.unwrap_or(view.node.name);
        let zone = req.zone.unwrap_or(view.node.zone);
        let tags_json =
            serde_json::to_string(&req.capability_tags.unwrap_or(view.node.capability_tags))
                .unwrap_or_else(|_| "[]".to_string());
        let max_slots = req.max_slots.unwrap_or(view.node.max_slots);
        let admin_status = req.admin_status.unwrap_or(view.node.admin_status);

        sqlx::query(
            r#"
            UPDATE worker_nodes
            SET name = ?, zone = ?, capability_tags_json = ?, max_slots = ?, admin_status = ?
            WHERE node_id = ?
            "#,
        )
        .bind(&name)
        .bind(&zone)
        .bind(&tags_json)
        .bind(max_slots)
        .bind(admin_status.as_str())
        .bind(node_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        let active_tasks = if admin_status == NodeAdminStatus::Offline {
            let rows: Vec<TaskRow> = sqlx::query_as(
                r#"
                SELECT t.task_id, t.name, t.owner_group, t.session_mode, t.priority, t.exec_type,
                       t.exec_command, t.env_config_json, t.git_repo_url, t.git_base_ref,
                       t.required_slots, t.disk_quota_mb, t.affinity_tags_json, t.status,
                       t.progress_pct, t.assigned_node_id, t.current_epoch, t.instance_token,
                       t.head_state_id, t.last_error, t.version, t.created_at, t.updated_at,
                       t.completed_at,
                       s.git_commit_sha AS head_commit_sha,
                       s.stage_name AS head_stage_name
                FROM work_tasks t
                LEFT JOIN authoritative_task_states s ON t.head_state_id = s.state_id
                WHERE t.assigned_node_id = ? AND t.status IN ('RUNNING', 'SESSION_IDLE')
                "#,
            )
            .bind(node_id)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
            rows.into_iter()
                .map(TaskRow::into_model)
                .collect::<TaskFlowResult<Vec<_>>>()?
        } else {
            Vec::new()
        };

        let updated_view = self.get_node(node_id).await?;
        Ok((updated_view, active_tasks))
    }

    pub async fn delete_node(&self, node_id: &str) -> TaskFlowResult<()> {
        let view = self.get_node(node_id).await?;
        if view.hosted_task_count > 0 {
            return Err(TaskFlowError::Conflict(format!(
                "node {node_id} still hosts {} active tasks; migrate or unbind them first",
                view.hosted_task_count
            )));
        }
        sqlx::query("DELETE FROM worker_nodes WHERE node_id = ?")
            .bind(node_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    pub async fn record_heartbeat(
        &self,
        node_id: &str,
        req: NodeHeartbeatRequest,
    ) -> TaskFlowResult<HeartbeatOutcome> {
        let mut tx = self.pool.begin().await.map_err(db_err)?;

        let node_row: Option<NodeRow> = sqlx::query_as(
            r#"
            SELECT node_id, name, endpoint, zone, capability_tags_json, max_slots,
                   cpu_usage_pct, mem_usage_pct, disk_total_mb, disk_used_mb,
                   admin_status, health_status, last_report_seq, last_heartbeat_at, created_at,
                   host_info_json
            FROM worker_nodes
            WHERE node_id = ?
            "#,
        )
        .bind(node_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let node = node_row
            .ok_or_else(|| TaskFlowError::NotFound(format!("node {node_id} not found")))?
            .into_model()?;

        if req.report_seq < node.last_report_seq {
            tx.commit().await.map_err(db_err)?;
            return Ok(HeartbeatOutcome {
                response: NodeHeartbeatResponse {
                    accepted: false,
                    ignored_stale: true,
                    fencing_kill_list: vec![],
                    completed_migrations: vec![],
                },
                gc_targets: vec![],
            });
        }

        let now = now_utc_str();
        if let Some(ref info) = req.host_info {
            let host_json = serde_json::to_string(info).unwrap_or_else(|_| "{}".to_string());
            sqlx::query(
                r#"
                UPDATE worker_nodes
                SET cpu_usage_pct = ?, mem_usage_pct = ?, disk_total_mb = ?, disk_used_mb = ?,
                    health_status = 'HEALTHY', last_report_seq = ?, last_heartbeat_at = ?,
                    host_info_json = ?
                WHERE node_id = ?
                "#,
            )
            .bind(req.cpu_usage_pct)
            .bind(req.mem_usage_pct)
            .bind(req.disk_total_mb)
            .bind(req.disk_used_mb)
            .bind(req.report_seq)
            .bind(&now)
            .bind(&host_json)
            .bind(node_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        } else {
            sqlx::query(
                r#"
                UPDATE worker_nodes
                SET cpu_usage_pct = ?, mem_usage_pct = ?, disk_total_mb = ?, disk_used_mb = ?,
                    health_status = 'HEALTHY', last_report_seq = ?, last_heartbeat_at = ?
                WHERE node_id = ?
                "#,
            )
            .bind(req.cpu_usage_pct)
            .bind(req.mem_usage_pct)
            .bind(req.disk_total_mb)
            .bind(req.disk_used_mb)
            .bind(req.report_seq)
            .bind(&now)
            .bind(node_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        let mut fencing_kill_list = Vec::new();
        let mut completed_migrations = Vec::new();
        let mut gc_targets = Vec::new();

        for report in &req.running_tasks {
            let task_info: Option<(Option<String>, i64, Option<String>, String)> = sqlx::query_as(
                "SELECT assigned_node_id, current_epoch, instance_token, status FROM work_tasks WHERE task_id = ?",
            )
            .bind(&report.task_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

            let Some((assigned_node, current_epoch, instance_token, status)) = task_info else {
                fencing_kill_list.push(report.task_id.clone());
                continue;
            };

            let valid_owner = assigned_node.as_deref() == Some(node_id)
                && current_epoch == report.epoch
                && instance_token.as_deref() == Some(report.instance_token.as_str())
                && !matches!(status.as_str(), "PAUSED" | "COMPLETED");

            if !valid_owner {
                fencing_kill_list.push(report.task_id.clone());
                continue;
            }

            // Phase 4 migration closure: if there is an active order in ACTIVATING_TARGET targeting
            // this node with matching epoch, mark it SUCCEEDED and schedule source GC.
            let active_order: Option<(String, Option<String>, i64)> = sqlx::query_as(
                r#"
                SELECT order_id, source_node_id, from_epoch
                FROM migration_orders
                WHERE task_id = ? AND target_node_id = ? AND to_epoch = ? AND phase = 'ACTIVATING_TARGET'
                "#,
            )
            .bind(&report.task_id)
            .bind(node_id)
            .bind(report.epoch)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

            if let Some((order_id, source_node_id, from_epoch)) = active_order {
                sqlx::query(
                    "UPDATE migration_orders SET phase = 'SUCCEEDED', finished_at = ? WHERE order_id = ?",
                )
                .bind(&now)
                .bind(&order_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;

                completed_migrations.push(order_id.clone());
                gc_targets.push(CompletedMigrationGc {
                    order_id,
                    task_id: report.task_id.clone(),
                    source_node_id,
                    from_epoch,
                });
            }
        }

        tx.commit().await.map_err(db_err)?;
        Ok(HeartbeatOutcome {
            response: NodeHeartbeatResponse {
                accepted: true,
                ignored_stale: false,
                fencing_kill_list,
                completed_migrations,
            },
            gc_targets,
        })
    }

    pub async fn sweep_node_health(
        &self,
        suspect_after_secs: i64,
        unreachable_after_secs: i64,
    ) -> TaskFlowResult<Vec<HealthTransition>> {
        let rows: Vec<(String, String, Option<String>)> =
            sqlx::query_as("SELECT node_id, health_status, last_heartbeat_at FROM worker_nodes")
                .fetch_all(&self.pool)
                .await
                .map_err(db_err)?;

        let now = Utc::now();
        let mut transitions = Vec::new();
        for (node_id, health_str, last_hb) in rows {
            let Some(old_health) = NodeHealthStatus::parse(&health_str) else {
                continue;
            };
            let Some(hb_ts) = last_hb.as_deref().and_then(parse_utc) else {
                continue;
            };
            let age_secs = (now - hb_ts).num_seconds();
            let new_health = if age_secs >= unreachable_after_secs {
                NodeHealthStatus::Unreachable
            } else if age_secs >= suspect_after_secs {
                NodeHealthStatus::Suspect
            } else {
                NodeHealthStatus::Healthy
            };
            if new_health != old_health {
                sqlx::query("UPDATE worker_nodes SET health_status = ? WHERE node_id = ?")
                    .bind(new_health.as_str())
                    .bind(&node_id)
                    .execute(&self.pool)
                    .await
                    .map_err(db_err)?;
                transitions.push(HealthTransition {
                    node_id,
                    old_health,
                    new_health,
                });
            }
        }
        Ok(transitions)
    }

    pub async fn list_tasks(&self, query: &TaskListQuery) -> TaskFlowResult<Vec<WorkTask>> {
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            r#"
            SELECT t.task_id, t.name, t.owner_group, t.session_mode, t.priority, t.exec_type,
                   t.exec_command, t.env_config_json, t.git_repo_url, t.git_base_ref,
                   t.required_slots, t.disk_quota_mb, t.affinity_tags_json, t.status,
                   t.progress_pct, t.assigned_node_id, t.current_epoch, t.instance_token,
                   t.head_state_id, t.last_error, t.version, t.created_at, t.updated_at,
                   t.completed_at,
                   s.git_commit_sha AS head_commit_sha,
                   s.stage_name AS head_stage_name
            FROM work_tasks t
            LEFT JOIN authoritative_task_states s ON t.head_state_id = s.state_id
            WHERE 1=1
            "#,
        );

        if let Some(status) = query
            .status
            .as_deref()
            .filter(|s| !s.is_empty() && *s != "all")
        {
            qb.push(" AND t.status = ").push_bind(status.to_uppercase());
        }
        if let Some(priority) = query
            .priority
            .as_deref()
            .filter(|s| !s.is_empty() && *s != "all")
        {
            qb.push(" AND t.priority = ")
                .push_bind(priority.to_uppercase());
        }
        if let Some(node_id) = query
            .node_id
            .as_deref()
            .filter(|s| !s.is_empty() && *s != "all")
        {
            if node_id == "__POOL__" {
                qb.push(" AND t.assigned_node_id IS NULL");
            } else {
                qb.push(" AND t.assigned_node_id = ").push_bind(node_id);
            }
        }
        if let Some(q) = query.q.as_deref().filter(|s| !s.trim().is_empty()) {
            let pattern = format!("%{}%", q.trim());
            qb.push(" AND (t.task_id LIKE ")
                .push_bind(pattern.clone())
                .push(" OR t.name LIKE ")
                .push_bind(pattern.clone())
                .push(" OR t.exec_command LIKE ")
                .push_bind(pattern)
                .push(")");
        }
        qb.push(" ORDER BY t.created_at DESC, t.task_id DESC");

        let rows: Vec<TaskRow> = qb
            .build_query_as()
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        rows.into_iter().map(TaskRow::into_model).collect()
    }

    pub async fn get_task(&self, task_id: &str) -> TaskFlowResult<WorkTask> {
        let row: Option<TaskRow> = sqlx::query_as(
            r#"
            SELECT t.task_id, t.name, t.owner_group, t.session_mode, t.priority, t.exec_type,
                   t.exec_command, t.env_config_json, t.git_repo_url, t.git_base_ref,
                   t.required_slots, t.disk_quota_mb, t.affinity_tags_json, t.status,
                   t.progress_pct, t.assigned_node_id, t.current_epoch, t.instance_token,
                   t.head_state_id, t.last_error, t.version, t.created_at, t.updated_at,
                   t.completed_at,
                   s.git_commit_sha AS head_commit_sha,
                   s.stage_name AS head_stage_name
            FROM work_tasks t
            LEFT JOIN authoritative_task_states s ON t.head_state_id = s.state_id
            WHERE t.task_id = ?
            "#,
        )
        .bind(task_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| TaskFlowError::NotFound(format!("task {task_id} not found")))?
            .into_model()
    }

    pub async fn create_task(
        &self,
        req: CreateTaskRequest,
        idempotency_key: Option<&str>,
    ) -> TaskFlowResult<(WorkTask, bool)> {
        if req.name.trim().is_empty()
            || req.exec_command.trim().is_empty()
            || req.git_repo_url.trim().is_empty()
        {
            return Err(TaskFlowError::InvalidRequest(
                "name, exec_command and git_repo_url are required".into(),
            ));
        }
        if req.required_slots < 1 || req.disk_quota_mb < 128 {
            return Err(TaskFlowError::InvalidRequest(
                "required_slots >= 1 and disk_quota_mb >= 128 required".into(),
            ));
        }

        if let Some(key) = idempotency_key {
            let existing: Option<(String,)> =
                sqlx::query_as("SELECT task_id FROM idempotency_keys WHERE request_id = ?")
                    .bind(key)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(db_err)?;
            if let Some((task_id,)) = existing {
                let task = self.get_task(&task_id).await?;
                return Ok((task, false));
            }
        }

        if let Some(ref target_id) = req.assigned_node_id {
            let node_view = self.get_node(target_id).await?;
            Self::check_node_capacity(&node_view, req.required_slots, req.disk_quota_mb)?;
        }

        let task_id = req.task_id.unwrap_or_else(|| {
            format!(
                "TSK-{}-{}",
                Utc::now().format("%Y%m%d"),
                Uuid::new_v4().simple().to_string()[..6].to_uppercase()
            )
        });
        let env_json = serde_json::to_string(&req.env_config).unwrap_or_else(|_| "{}".into());
        let tags_json = serde_json::to_string(&req.affinity_tags).unwrap_or_else(|_| "[]".into());
        let now = now_utc_str();

        let mut tx = self.pool.begin().await.map_err(db_err)?;
        sqlx::query(
            r#"
            INSERT INTO work_tasks (
                task_id, name, owner_group, session_mode, priority, exec_type,
                exec_command, env_config_json, git_repo_url, git_base_ref,
                required_slots, disk_quota_mb, affinity_tags_json,
                status, progress_pct, assigned_node_id, current_epoch,
                instance_token, version, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, NULL, 0, NULL, 1, ?, ?)
            "#,
        )
        .bind(&task_id)
        .bind(&req.name)
        .bind(&req.owner_group)
        .bind(req.session_mode.as_str())
        .bind(req.priority.as_str())
        .bind(req.exec_type.as_str())
        .bind(&req.exec_command)
        .bind(&env_json)
        .bind(&req.git_repo_url)
        .bind(&req.git_base_ref)
        .bind(req.required_slots)
        .bind(req.disk_quota_mb)
        .bind(&tags_json)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        if let Some(key) = idempotency_key {
            sqlx::query(
                "INSERT OR IGNORE INTO idempotency_keys (request_id, task_id, created_at) VALUES (?, ?, ?)",
            )
            .bind(key)
            .bind(&task_id)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;

        let task = self.get_task(&task_id).await?;
        Ok((task, true))
    }

    pub async fn delete_task(&self, task_id: &str) -> TaskFlowResult<()> {
        let task = self.get_task(task_id).await?;
        if task.status == TaskLifecycleStatus::Migrating {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "task {task_id} is currently migrating"
            )));
        }
        sqlx::query("DELETE FROM work_tasks WHERE task_id = ?")
            .bind(task_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    pub async fn list_task_states(
        &self,
        task_id: &str,
    ) -> TaskFlowResult<Vec<AuthoritativeTaskState>> {
        let _ = self.get_task(task_id).await?;
        let rows: Vec<StateRow> = sqlx::query_as(
            r#"
            SELECT state_id, task_id, parent_state_id, epoch, state_seq, git_branch,
                   git_commit_sha, stage_name, progress_pct, session_cursor_json,
                   workspace_stats_json, committed_by_node, commit_reason, committed_at
            FROM authoritative_task_states
            WHERE task_id = ?
            ORDER BY epoch DESC, state_seq DESC, committed_at DESC
            "#,
        )
        .bind(task_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().map(StateRow::into_model).collect())
    }

    pub async fn get_state(&self, state_id: &str) -> TaskFlowResult<AuthoritativeTaskState> {
        let row: Option<StateRow> = sqlx::query_as(
            r#"
            SELECT state_id, task_id, parent_state_id, epoch, state_seq, git_branch,
                   git_commit_sha, stage_name, progress_pct, session_cursor_json,
                   workspace_stats_json, committed_by_node, commit_reason, committed_at
            FROM authoritative_task_states
            WHERE state_id = ?
            "#,
        )
        .bind(state_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row
            .ok_or_else(|| TaskFlowError::NotFound(format!("state {state_id} not found")))?
            .into_model())
    }

    pub async fn commit_authoritative_state(
        &self,
        task_id: &str,
        req: CommitTaskStateRequest,
    ) -> TaskFlowResult<AuthoritativeTaskState> {
        if req.git_commit_sha.len() != 40 {
            return Err(TaskFlowError::InvalidRequest(
                "git_commit_sha must be a 40-char hex hash".into(),
            ));
        }
        let progress = req.progress_pct.min(100);

        let mut tx = self.pool.begin().await.map_err(db_err)?;
        type TaskStateGuardRow = (i64, Option<String>, Option<String>, Option<String>, String);
        let task_row: Option<TaskStateGuardRow> = sqlx::query_as(
                "SELECT current_epoch, instance_token, head_state_id, assigned_node_id, status FROM work_tasks WHERE task_id = ?",
            )
            .bind(task_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;

        let (current_epoch, instance_token, head_state_id, assigned_node_id, status_str) =
            task_row.ok_or_else(|| TaskFlowError::NotFound(format!("task {task_id} not found")))?;

        if req.epoch != current_epoch {
            return Err(TaskFlowError::EpochFenced(format!(
                "task {task_id} is at epoch {current_epoch}, received stale epoch {}",
                req.epoch
            )));
        }
        if instance_token.as_deref() != Some(req.instance_token.as_str()) {
            return Err(TaskFlowError::EpochFenced(format!(
                "task {task_id} instance_token mismatch at epoch {current_epoch}"
            )));
        }

        let state_id = Uuid::new_v4().to_string();
        let now = now_utc_str();
        let cursor_json =
            serde_json::to_string(&req.session_cursor).unwrap_or_else(|_| "{}".into());
        let stats_json =
            serde_json::to_string(&req.workspace_stats).unwrap_or_else(|_| "{}".into());
        let committed_by = req.committed_by_node.or(assigned_node_id);

        let insert_res = sqlx::query(
            r#"
            INSERT INTO authoritative_task_states (
                state_id, task_id, parent_state_id, epoch, state_seq, git_branch,
                git_commit_sha, stage_name, progress_pct, session_cursor_json,
                workspace_stats_json, committed_by_node, commit_reason, committed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&state_id)
        .bind(task_id)
        .bind(&head_state_id)
        .bind(req.epoch)
        .bind(req.state_seq)
        .bind(&req.git_branch)
        .bind(&req.git_commit_sha)
        .bind(&req.stage_name)
        .bind(progress as i32)
        .bind(&cursor_json)
        .bind(&stats_json)
        .bind(&committed_by)
        .bind(req.commit_reason.as_str())
        .bind(&now)
        .execute(&mut *tx)
        .await;

        if let Err(e) = insert_res {
            return Err(TaskFlowError::Conflict(format!(
                "duplicate or invalid state commit for ({task_id}, epoch={}, seq={}): {e}",
                req.epoch, req.state_seq
            )));
        }

        let new_status = if req.commit_reason == CommitReason::FinalComplete || progress == 100 {
            "COMPLETED"
        } else if req.commit_reason == CommitReason::IdleSuspend {
            "SESSION_IDLE"
        } else {
            status_str.as_str()
        };
        let completed_at = if new_status == "COMPLETED" {
            Some(now.clone())
        } else {
            None
        };

        sqlx::query(
            r#"
            UPDATE work_tasks
            SET head_state_id = ?, progress_pct = ?, status = ?,
                completed_at = COALESCE(?, completed_at),
                updated_at = ?, version = version + 1
            WHERE task_id = ?
            "#,
        )
        .bind(&state_id)
        .bind(progress as i32)
        .bind(new_status)
        .bind(&completed_at)
        .bind(&now)
        .bind(task_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        self.get_state(&state_id).await
    }

    pub async fn apply_task_action(
        &self,
        task_id: &str,
        action: TaskAction,
        expected_version: Option<i64>,
        error_msg: Option<&str>,
    ) -> TaskFlowResult<WorkTask> {
        let task = self.get_task(task_id).await?;
        if let Some(v) = expected_version {
            if task.version != v {
                return Err(TaskFlowError::Conflict(format!(
                    "optimistic lock mismatch for {task_id}: expected {v}, actual {}",
                    task.version
                )));
            }
        }

        let target_status = match (task.status, action) {
            (TaskLifecycleStatus::SessionIdle, TaskAction::Start | TaskAction::Resume) => {
                TaskLifecycleStatus::Running
            }
            (
                TaskLifecycleStatus::Paused,
                TaskAction::Start | TaskAction::Resume | TaskAction::Retry,
            ) => {
                if task.assigned_node_id.is_none() {
                    return Err(TaskFlowError::InvalidRequest(
                        "task has no assigned node; use migrate to dispatch".into(),
                    ));
                }
                TaskLifecycleStatus::Running
            }
            (
                TaskLifecycleStatus::Failed,
                TaskAction::Retry | TaskAction::Start | TaskAction::Resume,
            ) => {
                if task.assigned_node_id.is_none() {
                    return Err(TaskFlowError::InvalidRequest(
                        "task has no assigned node; use migrate to dispatch".into(),
                    ));
                }
                TaskLifecycleStatus::Running
            }
            (
                TaskLifecycleStatus::Running | TaskLifecycleStatus::SessionIdle,
                TaskAction::Pause,
            ) => TaskLifecycleStatus::Paused,
            (from, _) => {
                return Err(TaskFlowError::Conflict(format!(
                    "cannot apply action {action:?} in status {:?}",
                    from
                )));
            }
        };

        // Ensure assigned node is ONLINE + HEALTHY when starting/resuming/retrying.
        if target_status == TaskLifecycleStatus::Running {
            if let Some(ref node_id) = task.assigned_node_id {
                let node = self.get_node(node_id).await?;
                if node.node.admin_status != NodeAdminStatus::Online
                    || node.node.health_status != NodeHealthStatus::Healthy
                {
                    return Err(TaskFlowError::NodeNotSchedulable(format!(
                        "node {node_id} is {:?}/{:?}",
                        node.node.admin_status, node.node.health_status
                    )));
                }
            }
        }

        let now = now_utc_str();
        let res = sqlx::query(
            r#"
            UPDATE work_tasks
            SET status = ?, last_error = ?, updated_at = ?, version = version + 1
            WHERE task_id = ? AND version = ?
            "#,
        )
        .bind(target_status.as_str())
        .bind(error_msg)
        .bind(&now)
        .bind(task_id)
        .bind(task.version)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        if res.rows_affected() == 0 {
            return Err(TaskFlowError::Conflict(format!(
                "concurrent modification on task {task_id}"
            )));
        }

        self.get_task(task_id).await
    }

    pub async fn report_task_status(
        &self,
        task_id: &str,
        req: ReportTaskStatusRequest,
    ) -> TaskFlowResult<WorkTask> {
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        let row: Option<(i64, Option<String>, String)> = sqlx::query_as(
            "SELECT current_epoch, instance_token, status FROM work_tasks WHERE task_id = ?",
        )
        .bind(task_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let (current_epoch, instance_token, status_str) =
            row.ok_or_else(|| TaskFlowError::NotFound(format!("task {task_id} not found")))?;

        if req.epoch != current_epoch {
            return Err(TaskFlowError::EpochFenced(format!(
                "task {task_id} is at epoch {current_epoch}, received stale epoch {}",
                req.epoch
            )));
        }
        if instance_token.as_deref() != Some(req.instance_token.as_str()) {
            return Err(TaskFlowError::EpochFenced(format!(
                "task {task_id} instance_token mismatch at epoch {current_epoch}"
            )));
        }

        let next_status = req
            .status
            .map(|s| s.as_str().to_string())
            .unwrap_or(status_str);
        let err_msg = if req.disk_quota_exceeded && req.last_error.is_none() {
            Some("workspace disk quota exceeded".to_string())
        } else {
            req.last_error
        };
        let now = now_utc_str();

        sqlx::query(
            r#"
            UPDATE work_tasks
            SET status = ?, last_error = COALESCE(?, last_error), updated_at = ?, version = version + 1
            WHERE task_id = ?
            "#,
        )
        .bind(&next_status)
        .bind(&err_msg)
        .bind(&now)
        .bind(task_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        self.get_task(task_id).await
    }

    pub async fn set_task_status(
        &self,
        task_id: &str,
        status: TaskLifecycleStatus,
        last_error: Option<&str>,
    ) -> TaskFlowResult<WorkTask> {
        let now = now_utc_str();
        let completed_at = if status == TaskLifecycleStatus::Completed {
            Some(now.clone())
        } else {
            None
        };
        let res = sqlx::query(
            r#"
            UPDATE work_tasks
            SET status = ?, last_error = ?,
                completed_at = COALESCE(?, completed_at),
                updated_at = ?, version = version + 1
            WHERE task_id = ?
            "#,
        )
        .bind(status.as_str())
        .bind(last_error)
        .bind(&completed_at)
        .bind(&now)
        .bind(task_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!("task {task_id} not found")));
        }
        self.get_task(task_id).await
    }

    fn check_node_capacity(
        node_view: &WorkerNodeView,
        required_slots: i32,
        disk_quota_mb: i32,
    ) -> TaskFlowResult<()> {
        if node_view.node.admin_status != NodeAdminStatus::Online
            || node_view.node.health_status != NodeHealthStatus::Healthy
        {
            return Err(TaskFlowError::NodeNotSchedulable(format!(
                "node {} is {:?}/{:?}",
                node_view.node.node_id, node_view.node.admin_status, node_view.node.health_status
            )));
        }
        if node_view.available_slots < required_slots {
            return Err(TaskFlowError::InsufficientSlots(format!(
                "node {} has {} free slots, requires {}",
                node_view.node.node_id, node_view.available_slots, required_slots
            )));
        }
        if node_view.disk_free_mb < disk_quota_mb as i64 {
            return Err(TaskFlowError::InsufficientDisk(format!(
                "node {} has {} MB free disk, requires {} MB",
                node_view.node.node_id, node_view.disk_free_mb, disk_quota_mb
            )));
        }
        Ok(())
    }

    pub async fn create_migration_order(
        &self,
        task_id: &str,
        req: &MigrateTaskRequest,
    ) -> TaskFlowResult<MigrationOrder> {
        let _slot_guard = self.slot_alloc_lock.lock().await;
        let mut tx = self.pool.begin().await.map_err(db_err)?;

        let task_row: Option<TaskRow> = sqlx::query_as(
            r#"
            SELECT t.task_id, t.name, t.owner_group, t.session_mode, t.priority, t.exec_type,
                   t.exec_command, t.env_config_json, t.git_repo_url, t.git_base_ref,
                   t.required_slots, t.disk_quota_mb, t.affinity_tags_json, t.status,
                   t.progress_pct, t.assigned_node_id, t.current_epoch, t.instance_token,
                   t.head_state_id, t.last_error, t.version, t.created_at, t.updated_at,
                   t.completed_at,
                   s.git_commit_sha AS head_commit_sha,
                   s.stage_name AS head_stage_name
            FROM work_tasks t
            LEFT JOIN authoritative_task_states s ON t.head_state_id = s.state_id
            WHERE t.task_id = ?
            "#,
        )
        .bind(task_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;

        let task = task_row
            .ok_or_else(|| TaskFlowError::NotFound(format!("task {task_id} not found")))?
            .into_model()?;
        if task.status == TaskLifecycleStatus::Completed {
            return Err(TaskFlowError::Conflict(format!(
                "task {task_id} is already COMPLETED"
            )));
        }
        if task.status == TaskLifecycleStatus::Migrating {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "task {task_id} is already migrating"
            )));
        }

        let target_node_id = req
            .target_node_id
            .as_deref()
            .filter(|s| !s.trim().is_empty());
        let action_type = match (task.assigned_node_id.as_deref(), target_node_id) {
            (Some(src), Some(dst)) if src == dst && req.mode != MigrationMode::ColdRestart => {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "task {task_id} is already hosted on {dst}"
                )));
            }
            (None, None) => {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "task {task_id} is already in pending pool"
                )));
            }
            (None, Some(_)) => MigrationActionType::Dispatch,
            (Some(_), Some(_)) => MigrationActionType::Migrate,
            (Some(_), None) => MigrationActionType::Unbind,
        };

        let active: Option<(String,)> = sqlx::query_as(
            r#"
            SELECT order_id FROM migration_orders
            WHERE task_id = ? AND phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')
            "#,
        )
        .bind(task_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if let Some((order_id,)) = active {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "task {task_id} already has active migration order {order_id}"
            )));
        }

        if let Some(dst) = target_node_id {
            let node_row: Option<NodeRow> = sqlx::query_as(
                r#"
                SELECT node_id, name, endpoint, zone, capability_tags_json, max_slots,
                       cpu_usage_pct, mem_usage_pct, disk_total_mb, disk_used_mb,
                       admin_status, health_status, last_report_seq, last_heartbeat_at, created_at,
                       host_info_json
                FROM worker_nodes
                WHERE node_id = ?
                "#,
            )
            .bind(dst)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            let node = node_row
                .ok_or_else(|| TaskFlowError::NotFound(format!("node {dst} not found")))?
                .into_model()?;
            let node_view = self.enrich_node_view_tx(&mut tx, node).await?;
            Self::check_node_capacity(&node_view, task.required_slots, task.disk_quota_mb)?;
        }

        let order_id = format!(
            "MIG-{}-{}",
            Utc::now().format("%Y%m%d"),
            Uuid::new_v4().simple().to_string()[..6].to_uppercase()
        );
        let initial_phase = match action_type {
            MigrationActionType::Dispatch => MigrationPhase::ActivatingTarget,
            MigrationActionType::Migrate => MigrationPhase::PreFetching,
            MigrationActionType::Unbind => MigrationPhase::QuiescingSource,
        };
        let from_epoch = task.current_epoch;
        let to_epoch = from_epoch + 1;
        let now = now_utc_str();

        let res = sqlx::query(
            r#"
            INSERT INTO migration_orders (
                order_id, task_id, action_type, migration_mode,
                source_node_id, target_node_id, from_epoch, to_epoch,
                base_state_id, final_state_id, phase, operator, reason, started_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?)
            "#,
        )
        .bind(&order_id)
        .bind(task_id)
        .bind(action_type.as_str())
        .bind(req.mode.as_str())
        .bind(&task.assigned_node_id)
        .bind(target_node_id)
        .bind(from_epoch)
        .bind(to_epoch)
        .bind(&task.head_state_id)
        .bind(initial_phase.as_str())
        .bind(&req.operator)
        .bind(&req.reason)
        .bind(&now)
        .execute(&mut *tx)
        .await;

        if let Err(e) = res {
            return Err(TaskFlowError::MigrationInProgress(format!(
                "could not insert migration order for {task_id}: {e}"
            )));
        }

        tx.commit().await.map_err(db_err)?;
        self.get_migration(&order_id).await
    }

    pub async fn update_migration_phase(
        &self,
        order_id: &str,
        phase: MigrationPhase,
        final_state_id: Option<&str>,
        error_detail: Option<&str>,
    ) -> TaskFlowResult<MigrationOrder> {
        let finished_at = if !phase.is_active() {
            Some(now_utc_str())
        } else {
            None
        };
        let res = sqlx::query(
            r#"
            UPDATE migration_orders
            SET phase = ?,
                final_state_id = COALESCE(?, final_state_id),
                error_detail = COALESCE(?, error_detail),
                finished_at = COALESCE(?, finished_at)
            WHERE order_id = ?
            "#,
        )
        .bind(phase.as_str())
        .bind(final_state_id)
        .bind(error_detail)
        .bind(&finished_at)
        .bind(order_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        if res.rows_affected() == 0 {
            return Err(TaskFlowError::NotFound(format!(
                "migration order {order_id} not found"
            )));
        }
        self.get_migration(order_id).await
    }

    pub async fn atomic_handover_epoch(
        &self,
        task_id: &str,
        order_id: &str,
        target_node_id: Option<&str>,
        target_status: TaskLifecycleStatus,
        reset_progress: bool,
    ) -> TaskFlowResult<(WorkTask, MigrationOrder)> {
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        let current: Option<(i64,)> =
            sqlx::query_as("SELECT current_epoch FROM work_tasks WHERE task_id = ?")
                .bind(task_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        let (from_epoch,) =
            current.ok_or_else(|| TaskFlowError::NotFound(format!("task {task_id} not found")))?;
        let new_epoch = from_epoch + 1;
        let new_token = target_node_id.map(|_| format!("tok_{}", Uuid::new_v4().simple()));
        let now = now_utc_str();

        if reset_progress {
            sqlx::query(
                r#"
                UPDATE work_tasks
                SET current_epoch = ?, instance_token = ?, assigned_node_id = ?,
                    status = ?, progress_pct = 0, last_error = NULL,
                    updated_at = ?, version = version + 1
                WHERE task_id = ?
                "#,
            )
            .bind(new_epoch)
            .bind(&new_token)
            .bind(target_node_id)
            .bind(target_status.as_str())
            .bind(&now)
            .bind(task_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        } else {
            sqlx::query(
                r#"
                UPDATE work_tasks
                SET current_epoch = ?, instance_token = ?, assigned_node_id = ?,
                    status = ?, last_error = NULL,
                    updated_at = ?, version = version + 1
                WHERE task_id = ?
                "#,
            )
            .bind(new_epoch)
            .bind(&new_token)
            .bind(target_node_id)
            .bind(target_status.as_str())
            .bind(&now)
            .bind(task_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        sqlx::query(
            "UPDATE migration_orders SET from_epoch = ?, to_epoch = ?, phase = 'ACTIVATING_TARGET' WHERE order_id = ?",
        )
        .bind(from_epoch)
        .bind(new_epoch)
        .bind(order_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        tx.commit().await.map_err(db_err)?;
        let task = self.get_task(task_id).await?;
        let order = self.get_migration(order_id).await?;
        Ok((task, order))
    }

    pub async fn get_migration(&self, order_id: &str) -> TaskFlowResult<MigrationOrder> {
        let row: Option<MigrationRow> = sqlx::query_as(
            r#"
            SELECT m.order_id, m.task_id, m.action_type, m.migration_mode, m.source_node_id,
                   m.target_node_id, m.from_epoch, m.to_epoch, m.base_state_id, m.final_state_id,
                   m.phase, m.operator, m.reason, m.error_detail, m.started_at, m.finished_at,
                   sb.git_commit_sha AS base_commit_sha,
                   sf.git_commit_sha AS final_commit_sha
            FROM migration_orders m
            LEFT JOIN authoritative_task_states sb ON m.base_state_id = sb.state_id
            LEFT JOIN authoritative_task_states sf ON m.final_state_id = sf.state_id
            WHERE m.order_id = ?
            "#,
        )
        .bind(order_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        row.ok_or_else(|| TaskFlowError::NotFound(format!("migration {order_id} not found")))?
            .into_model()
    }

    pub async fn list_migrations(&self, limit: i64) -> TaskFlowResult<Vec<MigrationOrder>> {
        let rows: Vec<MigrationRow> = sqlx::query_as(
            r#"
            SELECT m.order_id, m.task_id, m.action_type, m.migration_mode, m.source_node_id,
                   m.target_node_id, m.from_epoch, m.to_epoch, m.base_state_id, m.final_state_id,
                   m.phase, m.operator, m.reason, m.error_detail, m.started_at, m.finished_at,
                   sb.git_commit_sha AS base_commit_sha,
                   sf.git_commit_sha AS final_commit_sha
            FROM migration_orders m
            LEFT JOIN authoritative_task_states sb ON m.base_state_id = sb.state_id
            LEFT JOIN authoritative_task_states sf ON m.final_state_id = sf.state_id
            ORDER BY m.started_at DESC, m.order_id DESC
            LIMIT ?
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(MigrationRow::into_model).collect()
    }

    pub async fn get_overview(
        &self,
        runtime: ModorchRuntimeSummary,
    ) -> TaskFlowResult<OverviewResponse> {
        let tasks = self.list_tasks(&TaskListQuery::default()).await?;
        let nodes = self.list_nodes().await?;
        let migrations = self.list_migrations(1000).await?;

        let mut status_breakdown: BTreeMap<String, i64> = BTreeMap::new();
        for status in [
            TaskLifecycleStatus::Pending,
            TaskLifecycleStatus::Running,
            TaskLifecycleStatus::SessionIdle,
            TaskLifecycleStatus::Migrating,
            TaskLifecycleStatus::Paused,
            TaskLifecycleStatus::Completed,
            TaskLifecycleStatus::Failed,
        ] {
            status_breakdown.insert(status.as_str().to_string(), 0);
        }

        let draining_ids: std::collections::HashSet<String> = nodes
            .iter()
            .filter(|n| n.node.admin_status == NodeAdminStatus::Draining)
            .map(|n| n.node.node_id.clone())
            .collect();

        let mut draining_node_tasks = Vec::new();
        let mut session_idle_tasks = Vec::new();

        for t in &tasks {
            *status_breakdown
                .entry(t.status.as_str().to_string())
                .or_insert(0) += 1;

            if !t.status.is_terminal() {
                if let Some(ref nid) = t.assigned_node_id {
                    if draining_ids.contains(nid) {
                        draining_node_tasks.push(OverviewAlertTask {
                            task_id: t.task_id.clone(),
                            name: t.name.clone(),
                            status: t.status,
                            assigned_node_id: t.assigned_node_id.clone(),
                            current_epoch: t.current_epoch,
                            progress_pct: t.progress_pct,
                        });
                    }
                }
            }
            if t.status == TaskLifecycleStatus::SessionIdle {
                session_idle_tasks.push(OverviewAlertTask {
                    task_id: t.task_id.clone(),
                    name: t.name.clone(),
                    status: t.status,
                    assigned_node_id: t.assigned_node_id.clone(),
                    current_epoch: t.current_epoch,
                    progress_pct: t.progress_pct,
                });
            }
        }

        let total_nodes = nodes.len() as i64;
        let online_nodes = nodes
            .iter()
            .filter(|n| n.node.admin_status == NodeAdminStatus::Online)
            .count() as i64;
        let healthy_nodes = nodes
            .iter()
            .filter(|n| n.node.health_status == NodeHealthStatus::Healthy)
            .count() as i64;
        let schedulable_nodes = nodes
            .iter()
            .filter(|n| {
                n.node.admin_status == NodeAdminStatus::Online
                    && n.node.health_status == NodeHealthStatus::Healthy
            })
            .count() as i64;
        let draining_nodes = nodes
            .iter()
            .filter(|n| n.node.admin_status == NodeAdminStatus::Draining)
            .count() as i64;
        let offline_nodes = nodes
            .iter()
            .filter(|n| n.node.admin_status == NodeAdminStatus::Offline)
            .count() as i64;

        let total_slots = nodes.iter().map(|n| n.node.max_slots as i64).sum();
        let used_slots = nodes.iter().map(|n| n.used_slots as i64).sum();
        let reserved_slots = nodes.iter().map(|n| n.reserved_slots as i64).sum();
        let total_disk_mb = nodes.iter().map(|n| n.node.disk_total_mb).sum();
        let used_disk_mb = nodes.iter().map(|n| n.node.disk_used_mb).sum();

        let total_migrations = migrations.len() as i64;
        let active_migrations = migrations.iter().filter(|m| m.phase.is_active()).count() as i64;

        Ok(OverviewResponse {
            total_tasks: tasks.len() as i64,
            status_breakdown,
            total_nodes,
            online_nodes,
            healthy_nodes,
            schedulable_nodes,
            draining_nodes,
            offline_nodes,
            total_slots,
            used_slots,
            reserved_slots,
            total_disk_mb,
            used_disk_mb,
            total_migrations,
            active_migrations,
            draining_node_tasks,
            session_idle_tasks,
            runtime,
        })
    }

    pub async fn count_active_migrations(&self) -> TaskFlowResult<i64> {
        let row: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM migration_orders WHERE phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET')",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.0)
    }

    pub async fn save_release_cache(&self, manifest: &ReleaseManifest) -> TaskFlowResult<()> {
        let json = serde_json::to_string(manifest)
            .map_err(|e| TaskFlowError::Internal(format!("serialize release manifest: {e}")))?;
        let now = now_utc_str();
        sqlx::query(
            r#"
            INSERT INTO release_cache (version, manifest_json, fetched_at)
            VALUES (?, ?, ?)
            ON CONFLICT(version) DO UPDATE SET
                manifest_json = excluded.manifest_json,
                fetched_at = excluded.fetched_at
            "#,
        )
        .bind(&manifest.version)
        .bind(&json)
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn get_latest_release_cache(
        &self,
    ) -> TaskFlowResult<Option<(ReleaseManifest, String)>> {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT manifest_json, fetched_at FROM release_cache ORDER BY fetched_at DESC LIMIT 1",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        let Some((json, fetched_at)) = row else {
            return Ok(None);
        };
        let manifest: ReleaseManifest = serde_json::from_str(&json)
            .map_err(|e| TaskFlowError::Internal(format!("parse release_cache: {e}")))?;
        Ok(Some((manifest, fetched_at)))
    }

    pub async fn get_release_cache(
        &self,
        version: &str,
    ) -> TaskFlowResult<Option<ReleaseManifest>> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT manifest_json FROM release_cache WHERE version = ?")
                .bind(version)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_err)?;
        let Some((json,)) = row else {
            return Ok(None);
        };
        let manifest: ReleaseManifest = serde_json::from_str(&json)
            .map_err(|e| TaskFlowError::Internal(format!("parse release_cache: {e}")))?;
        Ok(Some(manifest))
    }

    pub async fn create_update_job(&self, job: &UpdateJob) -> TaskFlowResult<UpdateJob> {
        sqlx::query(
            r#"
            INSERT INTO update_jobs (
                job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                status, package_sha256, backup_path, restore_admin_status, error_detail,
                started_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&job.job_id)
        .bind(job.role.as_str())
        .bind(&job.target_id)
        .bind(&job.from_version)
        .bind(&job.to_version)
        .bind(&job.platform)
        .bind(job.hosting_mode.as_str())
        .bind(job.status.as_str())
        .bind(&job.package_sha256)
        .bind(&job.backup_path)
        .bind(&job.restore_admin_status)
        .bind(&job.error_detail)
        .bind(&job.started_at)
        .bind(&job.finished_at)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;

        self.get_update_job(&job.job_id).await
    }

    pub async fn update_job_status(
        &self,
        job_id: &str,
        status: UpdateJobStatus,
        backup_path: Option<&str>,
        error_detail: Option<&str>,
        finished: bool,
    ) -> TaskFlowResult<()> {
        let finished_at = if finished || status.is_terminal() {
            Some(now_utc_str())
        } else {
            None
        };
        sqlx::query(
            r#"
            UPDATE update_jobs
            SET status = ?,
                backup_path = COALESCE(?, backup_path),
                error_detail = COALESCE(?, error_detail),
                finished_at = COALESCE(?, finished_at)
            WHERE job_id = ?
            "#,
        )
        .bind(status.as_str())
        .bind(backup_path)
        .bind(error_detail)
        .bind(finished_at.as_deref())
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    pub async fn get_update_job(&self, job_id: &str) -> TaskFlowResult<UpdateJob> {
        let row: Option<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at
            FROM update_jobs WHERE job_id = ?
            "#,
        )
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;

        row.ok_or_else(|| TaskFlowError::NotFound(format!("update job {job_id} not found")))?
            .into_model()
    }

    pub async fn get_active_update_job(
        &self,
        role: UpdateRole,
        target_id: &str,
    ) -> TaskFlowResult<Option<UpdateJob>> {
        let row: Option<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at
            FROM update_jobs
            WHERE role = ? AND target_id = ?
              AND status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED')
            ORDER BY started_at DESC
            LIMIT 1
            "#,
        )
        .bind(role.as_str())
        .bind(target_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;

        match row {
            Some(r) => Ok(Some(r.into_model()?)),
            None => Ok(None),
        }
    }

    pub async fn list_update_jobs(&self, limit: i64) -> TaskFlowResult<Vec<UpdateJob>> {
        let rows: Vec<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at
            FROM update_jobs
            ORDER BY started_at DESC, job_id DESC
            LIMIT ?
            "#,
        )
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        rows.into_iter().map(UpdateJobRow::into_model).collect()
    }

    pub async fn backup_database_vacuum_into(
        &self,
        target_path: &std::path::Path,
    ) -> TaskFlowResult<String> {
        if let Some(parent) = target_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    TaskFlowError::Internal(format!("failed creating backup dir: {e}"))
                })?;
            }
        }
        if target_path.exists() {
            let _ = std::fs::remove_file(target_path);
        }
        let abs = if target_path.is_absolute() {
            target_path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| TaskFlowError::Internal(e.to_string()))?
                .join(target_path)
        };
        let path_str = abs.to_string_lossy().to_string();
        sqlx::query("VACUUM INTO ?")
            .bind(&path_str)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(path_str)
    }

    pub async fn reconcile_restarted_control_jobs(
        &self,
        current_version: &str,
        rolled_back_from: Option<&str>,
    ) -> TaskFlowResult<usize> {
        let rows: Vec<UpdateJobRow> = sqlx::query_as(
            r#"
            SELECT job_id, role, target_id, from_version, to_version, platform, hosting_mode,
                   status, package_sha256, backup_path, restore_admin_status, error_detail,
                   started_at, finished_at
            FROM update_jobs
            WHERE role = 'CONTROL'
              AND status IN ('APPLYING', 'RESTARTING')
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;

        let mut updated = 0;
        let now = now_utc_str();
        for row in rows {
            let job = row.into_model()?;
            let (new_status, detail): (UpdateJobStatus, Option<String>) =
                if job.to_version == current_version {
                    (
                        UpdateJobStatus::Succeeded,
                        Some("control restarted and startup self-check passed".to_string()),
                    )
                } else if rolled_back_from == Some(job.to_version.as_str()) {
                    (
                        UpdateJobStatus::RolledBack,
                        Some(format!(
                            "control rolled back from {} to {}",
                            job.to_version, current_version
                        )),
                    )
                } else {
                    continue;
                };

            sqlx::query(
                "UPDATE update_jobs SET status = ?, error_detail = COALESCE(?, error_detail), finished_at = ? WHERE job_id = ?",
            )
            .bind(new_status.as_str())
            .bind(detail.as_deref())
            .bind(&now)
            .bind(&job.job_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
            updated += 1;
        }
        Ok(updated)
    }

    pub async fn reconcile_restarted_agent_job(
        &self,
        node_id: &str,
        reported_agent_version: &str,
    ) -> TaskFlowResult<bool> {
        self.reconcile_restarted_agent_job_with_grace(node_id, reported_agent_version, 180)
            .await
    }

    pub async fn reconcile_restarted_agent_job_with_grace(
        &self,
        node_id: &str,
        reported_agent_version: &str,
        rollback_grace_secs: i64,
    ) -> TaskFlowResult<bool> {
        let Some(job) = self
            .get_active_update_job(UpdateRole::Agent, node_id)
            .await?
        else {
            return Ok(false);
        };
        if !matches!(
            job.status,
            UpdateJobStatus::Applying | UpdateJobStatus::Restarting | UpdateJobStatus::Draining
        ) {
            return Ok(false);
        }

        let (new_status, detail): (UpdateJobStatus, Option<String>) = if job.to_version
            == reported_agent_version
        {
            (UpdateJobStatus::Succeeded, None)
        } else if job.from_version == reported_agent_version
            && job.status == UpdateJobStatus::Restarting
        {
            let expired = DateTime::parse_from_rfc3339(&job.started_at)
                .map(|dt| {
                    (Utc::now() - dt.with_timezone(&Utc)).num_seconds() >= rollback_grace_secs
                })
                .unwrap_or(false);
            if !expired {
                return Ok(false);
            }
            (
                    UpdateJobStatus::RolledBack,
                    Some(
                        "agent continued reporting previous version past restart window; marked rolled back"
                            .to_string(),
                    ),
                )
        } else {
            return Ok(false);
        };

        let now = now_utc_str();
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        sqlx::query(
            "UPDATE update_jobs SET status = ?, error_detail = COALESCE(?, error_detail), finished_at = ? WHERE job_id = ?",
        )
        .bind(new_status.as_str())
        .bind(detail.as_deref())
        .bind(&now)
        .bind(&job.job_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let restore = job
            .restore_admin_status
            .as_deref()
            .and_then(NodeAdminStatus::parse)
            .unwrap_or(NodeAdminStatus::Online);
        sqlx::query("UPDATE worker_nodes SET admin_status = ? WHERE node_id = ?")
            .bind(restore.as_str())
            .bind(node_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(true)
    }
}
