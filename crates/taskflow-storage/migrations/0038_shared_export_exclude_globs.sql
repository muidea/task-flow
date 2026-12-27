-- Allow producer workspace exports to exclude noisy/sensitive subpaths from exported globs.
ALTER TABLE workspace_context_exports ADD COLUMN exclude_globs_json TEXT NOT NULL DEFAULT '[]';
