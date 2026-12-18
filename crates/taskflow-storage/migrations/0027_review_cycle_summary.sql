-- Persist concise review conclusion summary for main-console timeline cards across page reloads.
ALTER TABLE workspace_review_cycles ADD COLUMN last_summary TEXT;
