-- Layer 2 workspace governance binding guard overrides and extra workspace-local guards.
ALTER TABLE workspace_governance_bindings
    ADD COLUMN guard_overrides_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE workspace_governance_bindings
    ADD COLUMN extra_guard_rules_json TEXT NOT NULL DEFAULT '[]';
