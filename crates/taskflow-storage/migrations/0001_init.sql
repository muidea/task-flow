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

CREATE TABLE IF NOT EXISTS workspaces (
    workspace_id               VARCHAR(32) PRIMARY KEY,
    name                       VARCHAR(128) NOT NULL,
    owner_group                VARCHAR(64) NOT NULL DEFAULT 'default',
    common_goal                TEXT NOT NULL,
    retention_policy_json      TEXT NOT NULL DEFAULT '{"mode":"CONTEXT_ONLY"}',
    git_source_json            TEXT NOT NULL DEFAULT '{"source":"BUILTIN_MANAGED","base_ref":"main"}',
    default_input_timeout_json TEXT NOT NULL DEFAULT '{"policy":"KEEP_WAITING"}',
    allow_auto_plan_mutation   INTEGER NOT NULL DEFAULT 0,
    priority                   VARCHAR(8) NOT NULL DEFAULT 'P2',
    required_slots             INTEGER NOT NULL DEFAULT 1 CHECK (required_slots >= 1),
    disk_quota_mb              INTEGER NOT NULL DEFAULT 10240 CHECK (disk_quota_mb >= 128),
    affinity_tags_json         TEXT NOT NULL DEFAULT '[]',
    status                     VARCHAR(24) NOT NULL DEFAULT 'UNBOUND',
    assigned_node_id           VARCHAR(32) NULL REFERENCES worker_nodes(node_id),
    current_epoch              BIGINT NOT NULL DEFAULT 0,
    instance_token             VARCHAR(64) NULL,
    context_revision           BIGINT NOT NULL DEFAULT 0,
    head_state_id              VARCHAR(36) NULL,
    head_commit_sha            CHAR(40) NULL,
    context_digest_sha256      CHAR(64) NULL,
    active_task_id             VARCHAR(32) NULL,
    active_item_id             VARCHAR(32) NULL,
    pending_interaction_json   TEXT NULL,
    last_error                 VARCHAR(512) NULL,
    version                    BIGINT NOT NULL DEFAULT 1,
    created_at                 TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at                 TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_workspaces_node ON workspaces(assigned_node_id);
CREATE INDEX IF NOT EXISTS idx_workspaces_status ON workspaces(status, priority);

CREATE TABLE IF NOT EXISTS work_tasks (
    task_id           VARCHAR(32) PRIMARY KEY,
    workspace_id      VARCHAR(32) NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    seq_order         INTEGER NOT NULL DEFAULT 1,
    name              VARCHAR(128) NOT NULL,
    goal_description  TEXT NOT NULL DEFAULT '',
    priority          VARCHAR(8) NOT NULL DEFAULT 'P2',
    status            VARCHAR(24) NOT NULL DEFAULT 'PENDING',
    progress_pct      INTEGER NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    task_params_json  TEXT NOT NULL DEFAULT '{}',
    created_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at      TIMESTAMP NULL,
    UNIQUE (workspace_id, task_id)
);

CREATE INDEX IF NOT EXISTS idx_work_tasks_ws_order ON work_tasks(workspace_id, seq_order);

CREATE TABLE IF NOT EXISTS task_items (
    item_id                 VARCHAR(32) PRIMARY KEY,
    task_id                 VARCHAR(32) NOT NULL,
    workspace_id            VARCHAR(32) NOT NULL,
    step_index              INTEGER NOT NULL DEFAULT 1,
    depends_on_json         TEXT NOT NULL DEFAULT '[]',
    name                    VARCHAR(128) NOT NULL,
    exec_type               VARCHAR(16) NOT NULL DEFAULT 'PROCESS',
    driver_mode             VARCHAR(24) NOT NULL DEFAULT 'PTY_CONSOLE',
    exec_command            VARCHAR(512) NOT NULL,
    quiesce_hook_cmd        VARCHAR(256) NULL,
    env_overrides_json      TEXT NOT NULL DEFAULT '{}',
    resumable               INTEGER NOT NULL DEFAULT 0,
    cross_platform          INTEGER NOT NULL DEFAULT 0,
    status                  VARCHAR(24) NOT NULL DEFAULT 'PENDING',
    progress_pct            INTEGER NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    structured_outcome_json TEXT NULL,
    last_error              VARCHAR(512) NULL,
    started_at              TIMESTAMP NULL,
    updated_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at            TIMESTAMP NULL,
    FOREIGN KEY (workspace_id, task_id) REFERENCES work_tasks(workspace_id, task_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_task_items_task_step ON task_items(task_id, step_index);
CREATE INDEX IF NOT EXISTS idx_task_items_ws_status ON task_items(workspace_id, status);

CREATE TABLE IF NOT EXISTS authoritative_workspace_states (
    state_id                VARCHAR(36) PRIMARY KEY,
    workspace_id            VARCHAR(32) NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    parent_state_id         VARCHAR(36) NULL,
    epoch                   BIGINT NOT NULL,
    context_revision        BIGINT NOT NULL,
    git_branch              VARCHAR(128) NOT NULL,
    git_commit_sha          CHAR(40) NOT NULL,
    context_digest_sha256   CHAR(64) NOT NULL,
    trigger_task_id         VARCHAR(32) NULL,
    trigger_item_id         VARCHAR(32) NULL,
    active_item_cursor_json TEXT NOT NULL DEFAULT '{}',
    purged_ephemeral_count  INTEGER NOT NULL DEFAULT 0,
    committed_by_node       VARCHAR(32) NULL,
    commit_reason           VARCHAR(64) NOT NULL,
    committed_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (workspace_id, epoch, context_revision)
);

CREATE INDEX IF NOT EXISTS idx_auth_ws_states_rev ON authoritative_workspace_states(workspace_id, context_revision DESC);

CREATE TABLE IF NOT EXISTS migration_orders (
    order_id                VARCHAR(32) PRIMARY KEY,
    workspace_id            VARCHAR(32) NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    action_type             VARCHAR(16) NOT NULL,
    migration_mode          VARCHAR(24) NOT NULL DEFAULT 'LIVE_CHECKPOINT',
    source_node_id          VARCHAR(32) NULL,
    target_node_id          VARCHAR(32) NULL,
    from_epoch              BIGINT NOT NULL,
    to_epoch                BIGINT NOT NULL,
    base_context_revision   BIGINT NOT NULL DEFAULT 0,
    sealed_context_revision BIGINT NULL,
    sealed_commit_sha       CHAR(40) NULL,
    sealed_context_digest   CHAR(64) NULL,
    phase                   VARCHAR(24) NOT NULL,
    operator                VARCHAR(64) NOT NULL DEFAULT 'admin',
    reason                  VARCHAR(256) NOT NULL DEFAULT '',
    error_detail            VARCHAR(512) NULL,
    started_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at             TIMESTAMP NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_active_migration_per_workspace
    ON migration_orders(workspace_id)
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
    request_id   VARCHAR(128) PRIMARY KEY,
    workspace_id VARCHAR(32) NOT NULL,
    result_json  TEXT NULL,
    created_at   TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
