//! Canonical MQTT-valid EventHub topic names used by TaskFlow v2.0 control & agent components.

// Control-plane node topics
pub const CONTROL_NODES_REGISTER: &str = "control/nodes/register/v1";
pub const CONTROL_NODES_PATCH: &str = "control/nodes/patch/v1";
pub const CONTROL_NODES_HEARTBEAT: &str = "control/nodes/heartbeat/v1";
pub const NODE_HEALTH_CHANGED: &str = "node/health/changed/v1";

// Control-plane workspace, task & migration topics
pub const CONTROL_WORKSPACES_ACTION: &str = "control/workspaces/action/v1";
pub const CONTROL_WORKSPACES_STATE_COMMIT: &str = "control/workspaces/state/commit/v1";
pub const CONTROL_WORKSPACES_HANDOVER: &str = "control/workspaces/handover/v1";
pub const CONTROL_WORKSPACES_REPORT: &str = "control/workspaces/report/v1";
pub const CONTROL_ITEMS_ACTION: &str = "control/items/action/v1";
pub const CONTROL_PROPOSALS_SUBMIT: &str = "control/proposals/submit/v1";

pub const WORKSPACE_SCHEDULABLE: &str = "workspace/schedulable/v1";
pub const MIGRATION_EXECUTE: &str = "migration/execute/v1";
pub const MIGRATION_GC: &str = "migration/gc/v1";

// Agent workspace & runtime topics
pub const AGENT_WORKSPACE_PREFETCH: &str = "agent/workspace/prefetch/v1";
pub const AGENT_WORKSPACE_ACTIVATE: &str = "agent/workspace/activate/v1";
pub const AGENT_WORKSPACE_QUIESCE: &str = "agent/workspace/quiesce/v1";
pub const AGENT_WORKSPACE_GC: &str = "agent/workspace/gc/v1";
pub const AGENT_WORKSPACE_FENCED: &str = "agent/workspace/fenced/v1";
pub const AGENT_WORKSPACE_ACTION: &str = "agent/workspace/action/v1";
pub const AGENT_WORKSPACE_ITEM_EXECUTE: &str = "agent/workspace/item/execute/v1";
pub const AGENT_WORKSPACES_SNAPSHOT: &str = "agent/workspaces/snapshot/v1";
pub const AGENT_PROFILES_SNAPSHOT: &str = "agent/profiles/snapshot/v1";
pub const AGENT_PROFILES_REFRESH: &str = "agent/profiles/refresh/v1";
pub const AGENT_WORKSPACE_ACP_PROFILE_OPTIONS: &str = "agent/workspace/acp-profile-options/v1";
pub const AGENT_HEARTBEAT_TRIGGER: &str = "agent/heartbeat/trigger/v1";
pub const AGENT_PREPARE_UPGRADE_QUIESCE: &str = "agent/upgrade/prepare-quiesce/v1";
pub const AGENT_WORKSPACE_SYNC_RESOURCES: &str = "agent/workspace/sync-resources/v1";
pub const AGENT_WORKSPACE_SYNC_SHARED_CONTEXT: &str = "agent/workspace/sync-shared-context/v1";
pub const AGENT_WORKSPACE_RUN_GUARDS: &str = "agent/workspace/run-guards/v1";
