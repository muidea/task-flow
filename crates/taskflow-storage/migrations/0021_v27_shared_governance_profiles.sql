CREATE TABLE IF NOT EXISTS governance_profiles (
    profile_id       TEXT PRIMARY KEY,
    slug             TEXT NOT NULL UNIQUE,
    name             TEXT NOT NULL,
    category         TEXT NOT NULL,
    owner_group      TEXT NOT NULL DEFAULT 'default',
    tags_json        TEXT NOT NULL DEFAULT '[]',
    description      TEXT NOT NULL DEFAULT '',
    is_builtin       INTEGER NOT NULL DEFAULT 0,
    enabled          INTEGER NOT NULL DEFAULT 1,
    revision         INTEGER NOT NULL DEFAULT 1,
    spec_json        TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS governance_profile_revisions (
    profile_id       TEXT NOT NULL REFERENCES governance_profiles(profile_id) ON DELETE CASCADE,
    revision         INTEGER NOT NULL,
    spec_json        TEXT NOT NULL,
    change_note      TEXT NOT NULL DEFAULT '',
    source_ws_id     TEXT,
    created_at       TEXT NOT NULL,
    PRIMARY KEY (profile_id, revision)
);

CREATE TABLE IF NOT EXISTS workspace_governance_bindings (
    binding_id                   TEXT PRIMARY KEY,
    workspace_id                 TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    profile_id                   TEXT NOT NULL REFERENCES governance_profiles(profile_id) ON DELETE RESTRICT,
    version_mode                 TEXT NOT NULL DEFAULT 'FOLLOW_LATEST',
    pinned_revision              INTEGER,
    enabled                      INTEGER NOT NULL DEFAULT 1,
    disabled_guard_rule_ids_json TEXT NOT NULL DEFAULT '[]',
    extra_charter_rules_json     TEXT NOT NULL DEFAULT '[]',
    sort_order                   INTEGER NOT NULL DEFAULT 0,
    created_at                   TEXT NOT NULL,
    updated_at                   TEXT NOT NULL,
    UNIQUE (workspace_id, profile_id)
);

CREATE INDEX IF NOT EXISTS idx_ws_gov_bindings_ws
    ON workspace_governance_bindings (workspace_id, sort_order, created_at);
CREATE INDEX IF NOT EXISTS idx_ws_gov_bindings_profile
    ON workspace_governance_bindings (profile_id);

ALTER TABLE workspaces ADD COLUMN governance_policy_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE task_items ADD COLUMN guard_runs_json TEXT NOT NULL DEFAULT '[]';
