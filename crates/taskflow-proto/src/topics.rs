//! Canonical MQTT-valid EventHub topic names used by TaskFlow control & agent components.

// Control-plane topics
pub const CONTROL_NODES_REGISTER: &str = "control/nodes/register/v1";
pub const CONTROL_NODES_PATCH: &str = "control/nodes/patch/v1";
pub const CONTROL_NODES_HEARTBEAT: &str = "control/nodes/heartbeat/v1";
pub const NODE_HEALTH_CHANGED: &str = "node/health/changed/v1";

pub const CONTROL_TASKS_CREATE: &str = "control/tasks/create/v1";
pub const CONTROL_TASKS_ACTION: &str = "control/tasks/action/v1";
pub const CONTROL_TASKS_STATE_COMMIT: &str = "control/tasks/state/commit/v1";
pub const CONTROL_TASKS_HANDOVER: &str = "control/tasks/handover/v1";
pub const CONTROL_TASKS_DELETE: &str = "control/tasks/delete/v1";
pub const CONTROL_TASKS_REPORT: &str = "control/tasks/report/v1";

pub const TASK_PENDING: &str = "task/pending/v1";
pub const MIGRATION_EXECUTE: &str = "migration/execute/v1";
pub const MIGRATION_GC: &str = "migration/gc/v1";

// Agent topics
pub const AGENT_WORKSPACE_PREFETCH: &str = "agent/workspace/prefetch/v1";
pub const AGENT_WORKSPACE_GC: &str = "agent/workspace/gc/v1";
pub const AGENT_TASK_ACTIVATE: &str = "agent/task/activate/v1";
pub const AGENT_TASK_QUIESCE: &str = "agent/task/quiesce/v1";
pub const AGENT_TASK_FENCED: &str = "agent/task/fenced/v1";
pub const AGENT_TASK_ACTION: &str = "agent/task/action/v1";
pub const AGENT_TASKS_SNAPSHOT: &str = "agent/tasks/snapshot/v1";
pub const AGENT_HEARTBEAT_TRIGGER: &str = "agent/heartbeat/trigger/v1";
