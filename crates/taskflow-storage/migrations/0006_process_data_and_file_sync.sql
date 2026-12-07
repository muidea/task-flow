ALTER TABLE worker_nodes ADD COLUMN data_roots_json TEXT NOT NULL DEFAULT '[]';

ALTER TABLE workspaces ADD COLUMN process_data_store_json TEXT NULL;
ALTER TABLE workspaces ADD COLUMN active_data_dir TEXT NULL;
ALTER TABLE workspaces ADD COLUMN data_repo_branch VARCHAR(128) NULL;
ALTER TABLE workspaces ADD COLUMN data_repo_head_sha CHAR(40) NULL;
ALTER TABLE workspaces ADD COLUMN data_repo_dirty_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspaces ADD COLUMN data_disk_used_mb BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workspaces ADD COLUMN node_synced_commit_sha CHAR(40) NULL;

ALTER TABLE authoritative_workspace_states ADD COLUMN data_repo_branch VARCHAR(128) NULL;
ALTER TABLE authoritative_workspace_states ADD COLUMN data_repo_commit_sha CHAR(40) NULL;

ALTER TABLE migration_orders ADD COLUMN sealed_data_branch VARCHAR(128) NULL;
ALTER TABLE migration_orders ADD COLUMN sealed_data_commit_sha CHAR(40) NULL;

UPDATE workspaces
SET node_synced_commit_sha = head_commit_sha
WHERE assigned_node_id IS NOT NULL
  AND head_commit_sha IS NOT NULL
  AND node_synced_commit_sha IS NULL;
