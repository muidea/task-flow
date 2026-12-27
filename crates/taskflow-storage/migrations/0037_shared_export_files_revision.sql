-- Decouple exported static files revision from dynamic delivery summary revision.
ALTER TABLE workspace_context_exports ADD COLUMN files_export_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspace_context_exports ADD COLUMN last_files_content_digest TEXT;
UPDATE workspace_context_exports
SET files_export_revision = export_revision
WHERE files_export_revision = 0 AND export_revision > 0;
