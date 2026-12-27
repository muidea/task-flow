-- TaskFlow v2.14 Rev.2 Phase 1: Offline Workspace Portability (.tfws.tar.gz)

-- Source-side migrated-out marker (UI shows "已迁出 · 已暂停"; never auto-deletes source)
ALTER TABLE workspaces ADD COLUMN migrated_out_meta_json TEXT NULL;

-- Target-side unresolved required credential bindings (blocks START/RESUME with 409 until rebound)
ALTER TABLE workspaces ADD COLUMN portability_pending_creds_json TEXT NULL;

-- Import inspect staging area (default TTL 24h, swept by ControlHttpModule periodic timer)
CREATE TABLE IF NOT EXISTS workspace_import_stagings (
    staging_id               TEXT PRIMARY KEY,
    status                   TEXT NOT NULL DEFAULT 'INSPECTED', -- INSPECTED | APPLYING | APPLIED | EXPIRED | FAILED
    staging_dir_rel          TEXT NOT NULL,
    bundle_sha256            CHAR(64) NOT NULL,
    origin_workspace_id      TEXT NOT NULL,
    export_mode              TEXT NOT NULL,
    manifest_json            TEXT NOT NULL,
    dependency_manifest_json TEXT NOT NULL,
    expires_at               TEXT NOT NULL,
    created_at               TEXT NOT NULL,
    applied_workspace_id     TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_import_stagings_expires
    ON workspace_import_stagings(status, expires_at);

-- Portability audit log (records redaction hits, ID remaps, and dependency bindings)
CREATE TABLE IF NOT EXISTS workspace_portability_audits (
    audit_id                TEXT PRIMARY KEY,
    direction               TEXT NOT NULL, -- EXPORT | IMPORT
    channel                 TEXT NOT NULL, -- OFFLINE_BUNDLE | FEDERATION_DISTRIBUTE | FEDERATION_ABSORB
    workspace_id            TEXT NOT NULL,
    origin_workspace_id     TEXT NOT NULL,
    export_mode             TEXT NOT NULL,
    git_history_mode        TEXT NOT NULL,
    bundle_sha256           CHAR(64) NULL,
    redaction_hits          INTEGER NOT NULL DEFAULT 0,
    id_remap_json           TEXT NOT NULL DEFAULT '{}',
    dependency_mapping_json TEXT NOT NULL DEFAULT '[]',
    result_status           TEXT NOT NULL, -- SUCCEEDED | FAILED
    error_message           TEXT NULL,
    created_at              TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_portability_audits_ws
    ON workspace_portability_audits(workspace_id, created_at DESC);
