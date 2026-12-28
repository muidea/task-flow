-- v2.14 Rev.2 Phase 3: Federation Hub-Initiated Workspace Distribute & Absorb
CREATE TABLE IF NOT EXISTS federation_workspace_transfers (
    transfer_id              TEXT PRIMARY KEY,
    side                     TEXT NOT NULL, -- HUB | MEMBER
    channel_session_id       TEXT NOT NULL,
    peer_cluster_id          TEXT NOT NULL,
    direction                TEXT NOT NULL, -- DISTRIBUTE (Hub->Member) | ABSORB (Member->Hub)
    source_workspace_id      TEXT NOT NULL,
    target_workspace_id      TEXT NULL,
    export_mode              TEXT NOT NULL DEFAULT 'MIGRATE',
    git_history_mode         TEXT NOT NULL DEFAULT 'HEAD_SNAPSHOT',
    phase                    TEXT NOT NULL, -- PREFLIGHT | FROZEN | STREAMING | APPLIED_PENDING_ACK | COMMITTED | ROLLED_BACK | FAILED
    prev_workspace_status    TEXT NULL,
    bundle_sha256            CHAR(64) NULL,
    staging_id               TEXT NULL,
    accompanied_assets_json  TEXT NOT NULL DEFAULT '[]',
    dependency_mapping_json  TEXT NOT NULL DEFAULT '[]',
    last_error               TEXT NULL,
    expires_at               TEXT NOT NULL,
    created_at               TEXT NOT NULL,
    updated_at               TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fed_ws_transfers_phase
    ON federation_workspace_transfers(side, phase, expires_at);
