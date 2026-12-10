-- Allow per-ingest-token opt-in for direct draft dispatch upon submission.
ALTER TABLE draft_ingest_tokens
    ADD COLUMN allow_direct_dispatch INTEGER NOT NULL DEFAULT 0;
