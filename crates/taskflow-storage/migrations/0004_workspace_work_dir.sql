ALTER TABLE workspaces ADD COLUMN work_dir TEXT NOT NULL DEFAULT '';
UPDATE workspaces SET work_dir = workspace_id WHERE work_dir = '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_workspaces_work_dir_ci ON workspaces(LOWER(work_dir));
