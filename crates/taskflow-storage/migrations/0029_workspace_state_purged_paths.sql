-- Persist capped list of workspace relative paths purged by WorkspaceSanitizer at each checkpoint.
ALTER TABLE authoritative_workspace_states ADD COLUMN purged_ephemeral_paths_json TEXT NULL;
