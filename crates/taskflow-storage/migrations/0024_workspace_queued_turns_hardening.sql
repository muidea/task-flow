CREATE UNIQUE INDEX IF NOT EXISTS uq_workspace_queued_turns_dispatching
    ON workspace_queued_turns(workspace_id)
    WHERE status = 'DISPATCHING';
