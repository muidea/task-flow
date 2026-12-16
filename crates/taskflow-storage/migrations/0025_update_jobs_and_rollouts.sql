-- Clean up any legacy duplicate non-terminal update_jobs before adding single-active unique index.
UPDATE update_jobs
SET status = 'FAILED',
    error_detail = COALESCE(error_detail, 'superseded duplicate active update job during 0025 migration'),
    finished_at = COALESCE(finished_at, started_at)
WHERE status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
  AND EXISTS (
      SELECT 1 FROM update_jobs u2
      WHERE u2.role = update_jobs.role
        AND u2.target_id = update_jobs.target_id
        AND u2.status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED')
        AND (
            u2.started_at > update_jobs.started_at
            OR (u2.started_at = update_jobs.started_at AND u2.job_id > update_jobs.job_id)
        )
  );

ALTER TABLE update_jobs ADD COLUMN rollout_id TEXT;
ALTER TABLE update_jobs ADD COLUMN progress_pct INTEGER;
ALTER TABLE update_jobs ADD COLUMN downloaded_bytes INTEGER;
ALTER TABLE update_jobs ADD COLUMN total_bytes INTEGER;
ALTER TABLE update_jobs ADD COLUMN updated_at TEXT;

CREATE UNIQUE INDEX IF NOT EXISTS idx_update_jobs_single_active
    ON update_jobs (role, target_id)
    WHERE status NOT IN ('SUCCEEDED', 'ROLLED_BACK', 'FAILED', 'CANCELLED');

CREATE INDEX IF NOT EXISTS idx_update_jobs_rollout
    ON update_jobs (rollout_id, started_at DESC);

CREATE TABLE IF NOT EXISTS update_rollouts (
    rollout_id TEXT PRIMARY KEY,
    target_version TEXT NOT NULL,
    strategy TEXT NOT NULL DEFAULT 'CANARY_THEN_PARALLEL',
    max_concurrency INTEGER NOT NULL DEFAULT 3,
    status TEXT NOT NULL DEFAULT 'PENDING',
    active_slot INTEGER NOT NULL DEFAULT 1,
    total_nodes INTEGER NOT NULL DEFAULT 0,
    succeeded_nodes INTEGER NOT NULL DEFAULT 0,
    failed_nodes INTEGER NOT NULL DEFAULT 0,
    skipped_nodes INTEGER NOT NULL DEFAULT 0,
    in_progress_nodes INTEGER NOT NULL DEFAULT 0,
    platform_summary_json TEXT NOT NULL DEFAULT '{}',
    skipped_json TEXT NOT NULL DEFAULT '[]',
    error_detail TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    finished_at TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_update_rollouts_single_active
    ON update_rollouts (active_slot)
    WHERE status NOT IN ('SUCCEEDED', 'PARTIAL_FAILED', 'FAILED', 'CANCELLED');

CREATE INDEX IF NOT EXISTS idx_update_rollouts_created
    ON update_rollouts (created_at DESC, rollout_id DESC);
