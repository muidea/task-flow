ALTER TABLE workspaces ADD COLUMN routing_keywords_json TEXT NOT NULL DEFAULT '[]';

CREATE TABLE IF NOT EXISTS draft_entries (
    draft_id TEXT PRIMARY KEY,
    raw_content TEXT NOT NULL,
    source TEXT NOT NULL,
    source_token_id TEXT,
    external_ref TEXT,
    status TEXT NOT NULL,

    title TEXT,
    organized_summary TEXT,
    action_items_json TEXT NOT NULL DEFAULT '[]',
    domain TEXT,
    kind TEXT,
    tags_json TEXT NOT NULL DEFAULT '[]',
    priority TEXT,
    user_locked_fields_json TEXT NOT NULL DEFAULT '[]',

    triage_status TEXT NOT NULL,
    triage_provider TEXT,
    triage_error TEXT,
    triaged_at TEXT,

    matched_workspace_id TEXT,
    match_confidence REAL,
    match_reason TEXT,
    match_candidates_json TEXT NOT NULL DEFAULT '[]',
    suggested_dispatch_mode TEXT,

    merged_from_ids_json TEXT NOT NULL DEFAULT '[]',
    merged_into_draft_id TEXT,
    dispatched_workspace_id TEXT,
    dispatched_task_id TEXT,
    dispatched_item_id TEXT,
    dispatched_session_key TEXT,
    dispatched_commit_sha TEXT,
    dispatched_at TEXT,

    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_draft_entries_status_updated
    ON draft_entries (status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_draft_entries_domain_kind
    ON draft_entries (domain, kind, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_draft_entries_matched_ws
    ON draft_entries (matched_workspace_id, status);
CREATE UNIQUE INDEX IF NOT EXISTS idx_draft_entries_ingest_dedup
    ON draft_entries (source_token_id, external_ref)
    WHERE source_token_id IS NOT NULL AND external_ref IS NOT NULL;

CREATE TABLE IF NOT EXISTS draft_attachments (
    attachment_id TEXT PRIMARY KEY,
    draft_id TEXT NOT NULL REFERENCES draft_entries(draft_id) ON DELETE CASCADE,
    original_filename TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    storage_rel_path TEXT,
    handover_status TEXT NOT NULL DEFAULT 'CONTROL_LOCAL',
    handover_workspace_id TEXT,
    handover_rel_path TEXT,
    handover_commit_sha TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_draft_attachments_draft
    ON draft_attachments (draft_id, created_at ASC);

CREATE TABLE IF NOT EXISTS draft_ingest_tokens (
    token_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    masked_prefix TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    default_source TEXT NOT NULL DEFAULT 'WEBHOOK',
    default_domain TEXT,
    default_kind TEXT,
    default_tags_json TEXT NOT NULL DEFAULT '[]',
    default_workspace_hint TEXT,
    last_used_at TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS draft_triage_settings (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    mode TEXT NOT NULL DEFAULT 'RULES_ONLY',
    llm_endpoint_resource_id TEXT,
    llm_model_override TEXT,
    llm_timeout_secs INTEGER NOT NULL DEFAULT 25,
    enable_vision_for_images INTEGER NOT NULL DEFAULT 0,
    acp_agent_profile TEXT,
    acp_preferred_node_id TEXT,
    updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO draft_triage_settings (singleton_id, mode, updated_at)
VALUES (1, 'RULES_ONLY', strftime('%Y-%m-%dT%H:%M:%SZ', 'now'));
