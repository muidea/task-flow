ALTER TABLE update_jobs ADD COLUMN job_mode TEXT NOT NULL DEFAULT 'UPGRADE';
ALTER TABLE update_jobs ADD COLUMN artifact_source TEXT;
