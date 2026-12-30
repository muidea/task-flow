ALTER TABLE platform_self_inspection_settings
    ADD COLUMN auto_create_p2_config_todos INTEGER NOT NULL DEFAULT 0;

ALTER TABLE platform_self_inspection_settings
    ADD COLUMN auto_p2_config_min_occurrences INTEGER NOT NULL DEFAULT 3;
