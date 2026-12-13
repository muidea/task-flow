-- v2.6: Polyrepo Portfolio support for Process Data Store ($TASKFLOW_DATA_DIR)
ALTER TABLE workspaces
    ADD COLUMN data_repos_state_json TEXT NULL;

ALTER TABLE authoritative_workspace_states
    ADD COLUMN data_repos_snapshot_json TEXT NULL;

ALTER TABLE migration_orders
    ADD COLUMN sealed_data_repos_json TEXT NULL;

ALTER TABLE draft_entries
    ADD COLUMN dispatched_data_repo_heads_json TEXT NULL;

ALTER TABLE draft_entries
    ADD COLUMN delivered_commits_json TEXT NULL;

ALTER TABLE workspace_managed_subsessions
    ADD COLUMN focus_repos_json TEXT NULL;
