CREATE TABLE IF NOT EXISTS worker_nodes (
    node_id              VARCHAR(32) PRIMARY KEY,
    name                 VARCHAR(128) NOT NULL,
    endpoint             VARCHAR(128) NOT NULL UNIQUE,
    zone                 VARCHAR(64) NOT NULL DEFAULT 'AZ-Default',
    capability_tags_json TEXT NOT NULL DEFAULT '[]',
    max_slots            INTEGER NOT NULL DEFAULT 8 CHECK (max_slots >= 1),
    cpu_usage_pct        REAL NOT NULL DEFAULT 0.0,
    mem_usage_pct        REAL NOT NULL DEFAULT 0.0,
    disk_total_mb        BIGINT NOT NULL DEFAULT 102400,
    disk_used_mb         BIGINT NOT NULL DEFAULT 0,
    admin_status         VARCHAR(16) NOT NULL DEFAULT 'ONLINE',
    health_status        VARCHAR(16) NOT NULL DEFAULT 'HEALTHY',
    last_report_seq      BIGINT NOT NULL DEFAULT 0,
    last_heartbeat_at    TIMESTAMP NULL,
    created_at           TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS work_tasks (
    task_id            VARCHAR(32) PRIMARY KEY,
    name               VARCHAR(128) NOT NULL,
    owner_group        VARCHAR(64) NOT NULL DEFAULT 'default',
    session_mode       VARCHAR(24) NOT NULL DEFAULT 'LONG_SESSION',
    priority           VARCHAR(8) NOT NULL DEFAULT 'P2',
    exec_type          VARCHAR(16) NOT NULL DEFAULT 'PROCESS',
    exec_command       VARCHAR(512) NOT NULL,
    env_config_json    TEXT NOT NULL DEFAULT '{}',
    git_repo_url       VARCHAR(256) NOT NULL,
    git_base_ref       VARCHAR(128) NOT NULL DEFAULT 'main',
    required_slots     INTEGER NOT NULL DEFAULT 1 CHECK (required_slots >= 1),
    disk_quota_mb      INTEGER NOT NULL DEFAULT 10240 CHECK (disk_quota_mb >= 128),
    affinity_tags_json TEXT NOT NULL DEFAULT '[]',
    status             VARCHAR(24) NOT NULL DEFAULT 'PENDING',
    progress_pct       INTEGER NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    assigned_node_id   VARCHAR(32) NULL REFERENCES worker_nodes(node_id),
    current_epoch      BIGINT NOT NULL DEFAULT 0,
    instance_token     VARCHAR(64) NULL,
    head_state_id      VARCHAR(36) NULL,
    last_error         VARCHAR(512) NULL,
    version            BIGINT NOT NULL DEFAULT 1,
    created_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at       TIMESTAMP NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_status_priority ON work_tasks(status, priority);
CREATE INDEX IF NOT EXISTS idx_tasks_assigned_node ON work_tasks(assigned_node_id);

CREATE TABLE IF NOT EXISTS authoritative_task_states (
    state_id             VARCHAR(36) PRIMARY KEY,
    task_id              VARCHAR(32) NOT NULL REFERENCES work_tasks(task_id) ON DELETE CASCADE,
    parent_state_id      VARCHAR(36) NULL,
    epoch                BIGINT NOT NULL,
    state_seq            BIGINT NOT NULL,
    git_branch           VARCHAR(128) NOT NULL,
    git_commit_sha       CHAR(40) NOT NULL,
    stage_name           VARCHAR(64) NOT NULL,
    progress_pct         INTEGER NOT NULL CHECK (progress_pct BETWEEN 0 AND 100),
    session_cursor_json  TEXT NOT NULL DEFAULT '{}',
    workspace_stats_json TEXT NOT NULL DEFAULT '{}',
    committed_by_node    VARCHAR(32) NULL,
    commit_reason        VARCHAR(64) NOT NULL,
    committed_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (task_id, epoch, state_seq)
);

CREATE INDEX IF NOT EXISTS idx_auth_states_task_time ON authoritative_task_states(task_id, committed_at DESC);

CREATE TABLE IF NOT EXISTS migration_orders (
    order_id        VARCHAR(32) PRIMARY KEY,
    task_id         VARCHAR(32) NOT NULL REFERENCES work_tasks(task_id) ON DELETE CASCADE,
    action_type     VARCHAR(16) NOT NULL,
    migration_mode  VARCHAR(24) NOT NULL DEFAULT 'LIVE_CHECKPOINT',
    source_node_id  VARCHAR(32) NULL,
    target_node_id  VARCHAR(32) NULL,
    from_epoch      BIGINT NOT NULL,
    to_epoch        BIGINT NOT NULL,
    base_state_id   VARCHAR(36) NULL,
    final_state_id  VARCHAR(36) NULL,
    phase           VARCHAR(24) NOT NULL,
    operator        VARCHAR(64) NOT NULL DEFAULT 'admin',
    reason          VARCHAR(256) NOT NULL DEFAULT '',
    error_detail    VARCHAR(512) NULL,
    started_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at     TIMESTAMP NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_active_migration_per_task
    ON migration_orders(task_id)
    WHERE phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET');

CREATE TABLE IF NOT EXISTS scheduling_policies (
    policy_id   VARCHAR(32) PRIMARY KEY,
    name        VARCHAR(128) NOT NULL,
    strategy    VARCHAR(32) NOT NULL,
    enabled     INTEGER NOT NULL DEFAULT 0,
    config_json TEXT NOT NULL DEFAULT '{}',
    created_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    request_id  VARCHAR(128) PRIMARY KEY,
    task_id     VARCHAR(32) NOT NULL,
    created_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
