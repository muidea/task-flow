-- v2.5 remediation: record checked-out $TASKFLOW_DATA_DIR commit SHA at draft dispatch for evidence-based auto_review diff_stat.
ALTER TABLE draft_entries ADD COLUMN dispatched_data_repo_head_sha TEXT NULL;
