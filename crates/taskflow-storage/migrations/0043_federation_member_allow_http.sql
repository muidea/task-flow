-- v2.14 Federation member explicit plain HTTP transport opt-in
ALTER TABLE federation_members
    ADD COLUMN allow_insecure_http INTEGER NOT NULL DEFAULT 0;
