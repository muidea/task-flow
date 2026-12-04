CREATE TABLE IF NOT EXISTS update_jobs (
    job_id TEXT PRIMARY KEY,
    role TEXT NOT NULL,
    target_id TEXT NOT NULL,
    from_version TEXT NOT NULL,
    to_version TEXT NOT NULL,
    platform TEXT NOT NULL,
    hosting_mode TEXT NOT NULL,
    status TEXT NOT NULL,
    package_sha256 TEXT NOT NULL DEFAULT '',
    backup_path TEXT,
    restore_admin_status TEXT,
    error_detail TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_update_jobs_role_target
    ON update_jobs (role, target_id, started_at DESC);

CREATE TABLE IF NOT EXISTS release_cache (
    version TEXT PRIMARY KEY,
    manifest_json TEXT NOT NULL,
    fetched_at TEXT NOT NULL
);
