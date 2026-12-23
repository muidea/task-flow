-- TaskFlow v2.13 Phase 1: Cross-Workspace Information Sharing (dual-track, strictly read-only)

-- Track 1: Centralized shared knowledge packs and revision snapshots
CREATE TABLE IF NOT EXISTS shared_knowledge_packs (
    pack_id                    TEXT PRIMARY KEY,
    slug                       TEXT NOT NULL UNIQUE,
    name                       TEXT NOT NULL,
    owner_group                TEXT NOT NULL DEFAULT 'default',
    tags_json                  TEXT NOT NULL DEFAULT '[]',
    description                TEXT NOT NULL DEFAULT '',
    visibility                 TEXT NOT NULL DEFAULT 'OWNER_GROUP',
    allowed_workspace_ids_json TEXT NOT NULL DEFAULT '[]',
    revision                   INTEGER NOT NULL DEFAULT 1,
    entries_json               TEXT NOT NULL DEFAULT '[]',
    created_at                 TEXT NOT NULL,
    updated_at                 TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS shared_knowledge_pack_revisions (
    pack_id                    TEXT NOT NULL REFERENCES shared_knowledge_packs(pack_id) ON DELETE CASCADE,
    revision                   INTEGER NOT NULL,
    name                       TEXT NOT NULL,
    visibility                 TEXT NOT NULL,
    allowed_workspace_ids_json TEXT NOT NULL,
    entries_json               TEXT NOT NULL,
    content_digest             TEXT NOT NULL,
    created_at                 TEXT NOT NULL,
    PRIMARY KEY (pack_id, revision)
);

-- Track 2: Producer workspace opt-in export policies (default disabled)
CREATE TABLE IF NOT EXISTS workspace_context_exports (
    workspace_id                        TEXT PRIMARY KEY REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    enabled                             INTEGER NOT NULL DEFAULT 0,
    visibility                          TEXT NOT NULL DEFAULT 'DISABLED',
    allowed_consumer_workspace_ids_json TEXT NOT NULL DEFAULT '[]',
    export_globs_json                   TEXT NOT NULL DEFAULT '[]',
    include_delivery_summary            INTEGER NOT NULL DEFAULT 0,
    summary_max_entries                 INTEGER NOT NULL DEFAULT 5,
    export_revision                     INTEGER NOT NULL DEFAULT 0,
    last_content_digest                 TEXT,
    updated_at                          TEXT NOT NULL
);

-- Unified consumer workspace shared-context bindings
CREATE TABLE IF NOT EXISTS workspace_shared_context_bindings (
    binding_id          TEXT PRIMARY KEY,
    workspace_id        TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    alias               TEXT NOT NULL,
    source_kind         TEXT NOT NULL,
    source_ref_id       TEXT NOT NULL,
    source_spec_json    TEXT NOT NULL,
    match_keywords_json TEXT NOT NULL DEFAULT '[]',
    sort_order          INTEGER NOT NULL DEFAULT 0,
    read_only_notice    TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    UNIQUE (workspace_id, alias)
);

CREATE INDEX IF NOT EXISTS idx_shared_bindings_source
    ON workspace_shared_context_bindings (source_kind, source_ref_id);
CREATE INDEX IF NOT EXISTS idx_shared_bindings_ws
    ON workspace_shared_context_bindings (workspace_id, sort_order, created_at);

-- Desired vs node-synced shared-context digests (mirrors resource_bundle_digest)
ALTER TABLE workspaces ADD COLUMN shared_context_digest TEXT;
ALTER TABLE workspaces ADD COLUMN node_synced_shared_context_digest TEXT;
