CREATE TABLE IF NOT EXISTS credentials (
    credential_id   TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL,
    owner_group     TEXT NOT NULL DEFAULT 'default',
    tags_json       TEXT NOT NULL DEFAULT '[]',
    description     TEXT NOT NULL DEFAULT '',
    masked_preview  TEXT NOT NULL,
    header_name     TEXT,
    scheme          TEXT,
    secret_nonce    BLOB NOT NULL,
    secret_cipher   BLOB NOT NULL,
    master_key_id   TEXT NOT NULL DEFAULT 'v1',
    revision        INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    rotated_at      TEXT
);

CREATE INDEX IF NOT EXISTS idx_credentials_group ON credentials(owner_group);

CREATE TABLE IF NOT EXISTS shared_resources (
    resource_id     TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL,
    default_alias   TEXT NOT NULL UNIQUE,
    owner_group     TEXT NOT NULL DEFAULT 'default',
    tags_json       TEXT NOT NULL DEFAULT '[]',
    description     TEXT NOT NULL DEFAULT '',
    spec_json       TEXT NOT NULL,
    revision        INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_shared_resources_kind_group
    ON shared_resources(kind, owner_group);

CREATE TABLE IF NOT EXISTS workspace_resource_bindings (
    binding_id      TEXT PRIMARY KEY,
    workspace_id    TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    mode            TEXT NOT NULL,
    target_json     TEXT NOT NULL,
    read_only_note  TEXT,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ws_res_bindings_ws
    ON workspace_resource_bindings(workspace_id);

ALTER TABLE workspaces ADD COLUMN resource_bundle_digest TEXT;
ALTER TABLE workspaces ADD COLUMN node_synced_resource_digest TEXT;
