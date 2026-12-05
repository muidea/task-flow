# TaskFlow 增量详细设计说明书：固定工作空间任务协同、纯净上下文迁移与实时交互托管

**文档性质**：专项增量需求详细设计说明书（归档路径：`docs/design_v2_0_workspace_task_management.md`）  
**基线参考**：与原完整设计文档《TaskFlow 统一任务进展管理与跨计算节点调度迁移系统详细设计说明书》（[docs/taskflow_system_design.md](./taskflow_system_design.md)）及 `muidea/task-flow`（`v0.2.0-rc.8`）形成配套补充  
**后端技术栈**：Rust（Edition 2024, MSRV 1.85），基于 `muidea/modorch-rs`（`v0.0.4`）+ `tokio` + `axum 0.8` + `sqlx 0.8` + `portable-pty`

## 1. 文档定位、演进边界与原设计衔接说明

### 1.1 增量需求背景、目标与切替原则

原设计文档定义了基于 `modorch-rs` 的控制面（`taskflow-control`）与节点代理（`taskflow-agent`）单进程模块化架构、计算节点双维状态监控以及基于 Git 仓库的跨节点迁移框架。在此基础上，针对**围绕共同目标执行多任务项协作**与**交互式长会话随时托管**的新增业务诉求，本设计文档定义以下四项核心能力，并明确 **v2.0 采用全新数据结构与接口直接切换（不保留 `v0.2.0` 存量单层任务历史数据兼容包袱）**：

1. **固定工作空间三层协同管理**：所有任务在固定工作空间（`Workspace`）中集中管理共享上下文，支持在同一 `Workspace` 内编排和执行多个阶段任务（`WorkTask`）与具体任务项（`TaskItem`）以达成共同目标；单个 `Workspace` 内同一时刻严格串行执行至多一个活跃 `TaskItem`。
2. **单节点排他绑定与完整上下文零偏差迁移**：同一 `Workspace` 在同一时刻仅绑定在单一计算节点上执行；跨节点迁移（含健康热切换与失联冷接管）时以整座 `Workspace` 为原子单元完整封账迁移最新权威上下文，并通过三重摘要强核验杜绝执行期信息偏差。
3. **目标驱动持久化与过程内容净空原则**：`Workspace` 允许持久化的文件完全由其共同目标规约（`WorkspaceRetentionPolicy`）决定，不预设固定保留代码或特定文件类型；执行过程中的中间过程内容与临时文档严格隔离在瞬态沙箱并及时销毁，严禁滞留 `Workspace`。
4. **Agent 运行态自治维持与 Control 随时托管交互**：`taskflow-agent` 本地常驻维持 `Workspace` 实时任务运行态、跨平台终端输出环形缓冲与双向输入管道，支持用户随时通过 `taskflow-control` 附着托管（Attach）确认实时进展与任务输出，并提供必要的输入交互。

### 1.2 与原完整设计文档的继承与替代映射关系

| 原设计模块 / 机制 | 在本方案中的关系 | 衔接与变更说明 |
| :--- | :--- | :--- |
| **`modorch-rs` 进程编排框架与双二进制架构** | **完全继承复用** | 保持 `taskflow-control` 与 `taskflow-agent` 独立进程及 `Initiator` / `Module` 显式 DAG 装配与受检式优雅停机，Control 维持零外部二进制依赖 |
| **网络拓扑与在线升级框架（`taskflow-updater`）** | **继承升级门禁与新增崩溃自愈** | 保持双向网络可达的 HTTP/SSE 直连拓扑（**网络穿透明确不纳入需求范围**）；**保留在线升级活跃忙碌门禁（`NodeBusy`：存在活跃绑定 `Workspace` 时拒绝升级，需先迁移/排空）**；新增基于 `.taskflow/runtime_state.json` 的异常崩溃/宿主机重启自愈与可选集群/管理端 Token 鉴权 |
| **`WorkerNode` 节点模型与双维健康探针** | **继承并调整槽位口径** | 保持 `admin_status` / `health_status` 与 HostInfo 不变；并发槽位由按单任务扣减调整为按排他绑定的活跃 `Workspace.required_slots` 汇总扣减 |
| **单层 `WorkTask` 模型与 `{task_id}/epoch-{n}` 目录** | **直接替代重构** | 直接切换为 `Workspace -> WorkTask -> TaskItem` 三层模型与 `/api/v1/workspaces*`（下线旧单层 `/api/v1/tasks*` 模型，不做历史表迁移）；节点本地物理目录改为固定路径 `{workspace_root}/active/{workspace_id}`（路径不含 `epoch`），新增独立瞬态沙箱 `TASKFLOW_SCRATCH_DIR` |
| **`AuthoritativeTaskState` 与 `.taskflow/state.json`** | **直接替代重构** | 升级为工作空间级 `AuthoritativeWorkspaceState` 与分层上下文结构（`.taskflow/context.json` + `.taskflow/outcomes/{task_id}.json`），增加 `WorkspaceSanitizer` 提交前白名单净空与安全边界门禁 |
| **控制面与节点端并发串行锁粒度** | **粒度对齐升级** | 控制面 `state-ledger`、`migration-orchestrator`、`hosting-proxy` 与节点端 `session-supervisor` 的 `Dynamic` 车道键，以及 `git-workspace`、`builtin-git` 内部的 `Mutex` 锁表键统一升级为 **`workspace_id`** |

## 2. 增量架构组件扩展设计

在原设计组件图谱基础上，`taskflow-control` 与 `taskflow-agent` 分别新增和重构以下核心组件：

| 所属进程 | 新增 / 扩展组件 ID | `modorch` 角色与依赖 | 增量核心职责 |
| :--- | :--- | :--- | :--- |
| **`taskflow-control`** | `builtin-git`（新增） | `Initiator`（基础服务） | 采用**纯 Rust Git 对象/Packfile 协议实现（零外部 `git` 二进制依赖）**，托管 `{data_dir}/git-repos/{workspace_id}.git` 默认裸库池与 `/git/{ws_id}.git/*` Smart HTTP v1 协议；内置按 `workspace_id` 分片的内部互斥锁保护分支写入与定期修剪过期 `epoch-{n}` 分支（同时兼容外置 Git 仓库） |
| **`taskflow-control`** | `hosting-proxy`（新增） | `Module`，依赖 `["storage", "node-registry", "state-ledger"]` | 在双向可达网络内直连宿主节点的 `advertise_endpoint`，附带 `current_epoch` 围栏校验与可选集群 Token，签发短期 SSE 一次性 `ticket`，透明代理实时运行态快照（`/runtime`）、增量输出流（`/stream` SSE）及交互输入指令（`/input`） |
| **`taskflow-control`** | `migration-orchestrator`（扩展） | `Module`，`LaneKey(workspace_id)` | 将四阶段迁移（`LIVE_CHECKPOINT` 与源节点失联时的 `COLD_TAKEOVER`）粒度升级至整座 `Workspace`；在 `Lifecycle::activate_ingress` 启动就绪阶段派发**未终态迁移工单对账自愈任务（Startup Reconciler）**，确保依赖模块就绪 |
| **`taskflow-agent`** | `git-workspace`（重构） | `Initiator`（内置 `HashMap<workspace_id, Arc<Mutex<()>>>`） | 维护固定路径 `{workspace_root}/active/{workspace_id}`，统一强制 `core.autocrlf=false`，内置 **`WorkspaceSanitizer`** 执行基于 `WorkspaceRetentionPolicy` 的目标文件白名单过滤、符号链接拦截与三重摘要一致性核验 |
| **`taskflow-agent`** | `session-supervisor`（重构） | `Module`，依赖 `["git-workspace"]`，`LaneKey(workspace_id)` | 常驻维护 **`HostedWorkspaceRuntime`**：通过 `portable-pty`（兼容 Linux PTY / Windows Session 0 ConPTY + Job Object 强回收，支持 `Stdio::piped()` 降级）与本地 Loopback IPC 监管活跃 `TaskItem`，维护定长 `OutputRingBuffer`、`PendingInteraction` 与 `TASKFLOW_SCRATCH_DIR` 瞬态沙箱，并支持异常重启恢复 |

## 3. 增量业务领域模型与数据库变更设计

### 3.1 新增与变更的 Rust 核心领域契约（`crates/taskflow-proto/src/model.rs`）

以下领域模型沿用 `crates/taskflow-proto/src/model.rs` 既有的强类型 `TaskPriority`（`P0` / `P1` / `P2` / `P3`），消除重复字段并明确单一数据源：

```rust
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// 目标驱动的 Workspace 文件持久化策略（不预设固定保留源码或某类特定文件）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceRetentionPolicy {
    /// 纯上下文模式：仅持久化 .taskflow/ 权威上下文目录，不保留任何外部业务文件
    ContextOnly,
    /// 目标声明白名单模式：根据 Workspace 目标按需声明允许保留的相对路径 Glob，其余过程文件一律清除
    GoalDeclaredFiles {
        allow_globs: Vec<String>,
        deny_globs: Vec<String>,
        max_file_size_bytes: Option<u64>,
        /// 受管保留产物总大小上限与总文件数上限（防止大量小文件撑爆仓库与迁移同步）
        total_max_bytes: Option<u64>,
        max_file_count: Option<u32>,
    },
}

/// 权威 Git 仓库单一数据源：默认使用控制面纯 Rust 内置裸库（运行时按控制面可达基址动态拼接），可选外置仓库
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum GitRepoSource {
    BuiltinManaged {
        base_ref: String,
    },
    External {
        repo_url: String,
        base_ref: String,
        credential_ref: Option<String>,
    },
}

/// 跨平台任务项执行与交互驱动模式（统一兼容 Linux systemd 与 Windows Service）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExecutionDriverMode {
    /// 跨平台伪终端模式（Linux PTY / Windows ConPTY，不支持 ConPTY 时自动降级 Stdio 管道）：适用于原生 CLI 与交互式脚本
    PtyConsole,
    /// 结构化本地侧信道模式（Loopback TCP NDJSON）：适用于主动上报进度、请求结构化输入、动态提案与响应优雅冻结的程序
    StructuredIpc,
}

/// 等待输入交互（AWAITING_INPUT）超时治理策略
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "policy", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InteractionTimeoutPolicy {
    KeepWaiting,
    AutoSelectDefault { after_secs: u64 },
    /// 超时自动封账暂停并解绑移回待调度池，释放计算节点并发槽位
    PauseAndUnbind { after_secs: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceStatus {
    Unbound,
    Active,
    AwaitingInput,
    Idle,
    Migrating,
    Paused,
    Blocked,
    Completed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskStatus {
    Pending,
    InProgress,
    AwaitingInput,
    Paused,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskItemStatus {
    Pending,
    Ready,
    Running,
    AwaitingInput,
    /// 单任务项会话自然休眠/等待下一轮事件；与整个 Workspace 无待跑项的 WorkspaceStatus::Idle 区分
    SessionIdle,
    Paused,
    Completed,
    Failed,
    Skipped,
}

/// L1：常驻固定工作空间（单节点排他绑定与跨节点迁移原子单元）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Workspace {
    pub workspace_id: String,
    pub name: String,
    pub owner_group: String,
    pub common_goal: String,
    pub retention_policy: WorkspaceRetentionPolicy,
    pub git_source: GitRepoSource,
    pub default_input_timeout: InteractionTimeoutPolicy,
    /// 是否允许自动接纳侧信道新任务项提案（默认 false：所有提案必须经审批交互确认后落库执行）
    pub allow_auto_plan_mutation: bool,
    pub priority: TaskPriority,
    pub required_slots: u32,
    pub disk_quota_mb: u64,
    pub affinity_tags: Vec<String>,
    pub status: WorkspaceStatus,
    pub assigned_node_id: Option<String>,
    pub current_epoch: i64,
    pub instance_token: Option<String>,
    pub context_revision: i64,
    pub head_state_id: Option<String>,
    pub head_commit_sha: Option<String>,
    pub context_digest_sha256: Option<String>,
    pub active_task_id: Option<String>,
    pub active_item_id: Option<String>,
    pub pending_interaction: Option<PendingInteraction>,
    pub last_error: Option<String>,
    pub version: i64,
    pub created_at: String,
    pub updated_at: String,
}

/// L2：阶段目标任务（归属于唯一 Workspace）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkTask {
    pub task_id: String,
    pub workspace_id: String,
    pub seq_order: u32,
    pub name: String,
    pub goal_description: String,
    pub priority: TaskPriority,
    pub status: TaskStatus,
    pub progress_pct: u8,
    pub task_params: serde_json::Value,
    pub created_at: String,
    pub updated_at: String,
    pub completed_at: Option<String>,
}

/// L3：具体执行任务项（同一 Workspace 内串行调度、共享演进权威上下文）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskItem {
    pub item_id: String,
    pub task_id: String,
    pub workspace_id: String,
    pub step_index: u32,
    pub depends_on: Vec<String>,
    pub name: String,
    pub exec_type: String,
    pub driver_mode: ExecutionDriverMode,
    pub exec_command: String,
    pub quiesce_hook_cmd: Option<String>,
    pub env_overrides: BTreeMap<String, String>,
    /// 是否允许节点崩溃/异常重启后自动原地续跑（黑盒 PTY 默认 false，恢复为 PAUSED 待确认）
    pub resumable: bool,
    /// 命令是否明确跨 OS 兼容（false 时禁止在 Windows <-> Linux/WSL 间跨系统迁移）
    pub cross_platform: bool,
    pub status: TaskItemStatus,
    pub progress_pct: u8,
    pub structured_outcome: Option<serde_json::Value>,
    pub last_error: Option<String>,
    pub started_at: Option<String>,
    pub updated_at: String,
    pub completed_at: Option<String>,
}

/// 动态追加后续任务项提案明细（供 ApproveProposedItems 界面展示与审批）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposedTaskItem {
    pub proposal_key: String,
    pub target_task_id: Option<String>,
    pub name: String,
    pub exec_command: String,
    pub driver_mode: ExecutionDriverMode,
    pub depends_on: Vec<String>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum InteractionPromptKind {
    FreeText { placeholder: Option<String>, secret: bool },
    ConfirmChoice { options: Vec<String>, default_option: Option<String> },
    StructuredParams { json_schema: serde_json::Value },
    ApproveProposedItems { proposed_items: Vec<ProposedTaskItem> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingInteraction {
    pub interaction_id: String,
    pub workspace_id: String,
    pub task_id: String,
    pub item_id: String,
    pub prompt_message: String,
    pub prompt_kind: InteractionPromptKind,
    pub timeout_policy: InteractionTimeoutPolicy,
    pub requested_at: String,
    pub deadline_at: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OutputStreamChannel {
    Stdout,
    Stderr,
    SystemEvent,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputChunk {
    pub seq: u64,
    pub workspace_id: String,
    pub task_id: String,
    pub item_id: String,
    pub channel: OutputStreamChannel,
    pub timestamp: String,
    pub text: String,
}

/// Agent 本地常驻维持的工作空间实时托管快照（供 Control 随时 Attach 查询）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostedWorkspaceSnapshot {
    pub workspace_id: String,
    pub node_id: String,
    pub epoch: i64,
    pub workspace_status: WorkspaceStatus,
    pub local_context_revision: i64,
    pub active_task_id: Option<String>,
    pub active_item_id: Option<String>,
    pub active_stage_name: Option<String>,
    pub live_progress_pct: u8,
    pub driver_mode: Option<ExecutionDriverMode>,
    pub child_pid: Option<u32>,
    pub oldest_buffered_seq: u64,
    pub latest_output_seq: u64,
    pub recent_output_tail: Vec<OutputChunk>,
    pub pending_interaction: Option<PendingInteraction>,
    pub items_runtime_summary: BTreeMap<String, (TaskItemStatus, u8)>,
    pub last_activity_at: String,
}

/// 通过 Control 向 Agent 托管工作空间发送的结构化输入或终端控制指令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceInputCommand {
    pub expected_epoch: i64,
    pub idempotency_key: String,
    pub payload: WorkspaceInputPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkspaceInputPayload {
    RawStdin {
        item_id: String,
        input_text: String,
        append_newline: bool,
        close_stdin_eof: bool,
    },
    AnswerInteraction {
        item_id: String,
        interaction_id: String,
        response: serde_json::Value,
    },
    ApproveProposal {
        interaction_id: String,
        approved_proposal_keys: Vec<String>,
    },
    ResizePty {
        cols: u16,
        rows: u16,
    },
}
```

### 3.2 数据库全新表结构 DDL（直接切换，无历史兼容负担）

保留原设计的 `worker_nodes` 与 v1.3 的 `update_jobs` / `release_cache`；所有 SQLite 连接初始化强制开启 `PRAGMA foreign_keys = ON`。任务域直接采用以下五张关联表（`task_items` 通过复合外键 `(workspace_id, task_id)` 保证不可能跨工作空间错挂任务项）：

```sql
CREATE TABLE workspaces (
    workspace_id               VARCHAR(32) PRIMARY KEY,
    name                       VARCHAR(128) NOT NULL,
    owner_group                VARCHAR(64) NOT NULL DEFAULT 'default',
    common_goal                TEXT NOT NULL,
    retention_policy_json      TEXT NOT NULL DEFAULT '{"mode":"CONTEXT_ONLY"}',
    git_source_json            TEXT NOT NULL DEFAULT '{"source":"BUILTIN_MANAGED","base_ref":"main"}',
    default_input_timeout_json TEXT NOT NULL DEFAULT '{"policy":"KEEP_WAITING"}',
    allow_auto_plan_mutation   INTEGER NOT NULL DEFAULT 0,
    priority                   VARCHAR(8) NOT NULL DEFAULT 'P2',
    required_slots             INTEGER NOT NULL DEFAULT 1 CHECK (required_slots >= 1),
    disk_quota_mb              INTEGER NOT NULL DEFAULT 10240 CHECK (disk_quota_mb >= 128),
    affinity_tags_json         TEXT NOT NULL DEFAULT '[]',
    status                     VARCHAR(24) NOT NULL DEFAULT 'UNBOUND',
    assigned_node_id           VARCHAR(32) NULL REFERENCES worker_nodes(node_id),
    current_epoch              BIGINT NOT NULL DEFAULT 0,
    instance_token             VARCHAR(64) NULL,
    context_revision           BIGINT NOT NULL DEFAULT 0,
    head_state_id              VARCHAR(36) NULL,
    head_commit_sha            CHAR(40) NULL,
    context_digest_sha256      CHAR(64) NULL,
    active_task_id             VARCHAR(32) NULL,
    active_item_id             VARCHAR(32) NULL,
    pending_interaction_json   TEXT NULL,
    last_error                 VARCHAR(512) NULL,
    version                    BIGINT NOT NULL DEFAULT 1,
    created_at                 TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at                 TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_workspaces_node ON workspaces(assigned_node_id);
CREATE INDEX idx_workspaces_status ON workspaces(status, priority);

CREATE TABLE work_tasks (
    task_id           VARCHAR(32) PRIMARY KEY,
    workspace_id      VARCHAR(32) NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    seq_order         INTEGER NOT NULL DEFAULT 1,
    name              VARCHAR(128) NOT NULL,
    goal_description  TEXT NOT NULL DEFAULT '',
    priority          VARCHAR(8) NOT NULL DEFAULT 'P2',
    status            VARCHAR(24) NOT NULL DEFAULT 'PENDING',
    progress_pct      INTEGER NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    task_params_json  TEXT NOT NULL DEFAULT '{}',
    created_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at      TIMESTAMP NULL,
    UNIQUE (workspace_id, task_id)
);

CREATE INDEX idx_work_tasks_ws_order ON work_tasks(workspace_id, seq_order);

CREATE TABLE task_items (
    item_id                 VARCHAR(32) PRIMARY KEY,
    task_id                 VARCHAR(32) NOT NULL,
    workspace_id            VARCHAR(32) NOT NULL,
    step_index              INTEGER NOT NULL DEFAULT 1,
    depends_on_json         TEXT NOT NULL DEFAULT '[]',
    name                    VARCHAR(128) NOT NULL,
    exec_type               VARCHAR(16) NOT NULL DEFAULT 'PROCESS',
    driver_mode             VARCHAR(24) NOT NULL DEFAULT 'PTY_CONSOLE',
    exec_command            VARCHAR(512) NOT NULL,
    quiesce_hook_cmd        VARCHAR(256) NULL,
    env_overrides_json      TEXT NOT NULL DEFAULT '{}',
    resumable               INTEGER NOT NULL DEFAULT 0,
    cross_platform          INTEGER NOT NULL DEFAULT 0,
    status                  VARCHAR(24) NOT NULL DEFAULT 'PENDING',
    progress_pct            INTEGER NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    structured_outcome_json TEXT NULL,
    last_error              VARCHAR(512) NULL,
    started_at              TIMESTAMP NULL,
    updated_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at            TIMESTAMP NULL,
    FOREIGN KEY (workspace_id, task_id) REFERENCES work_tasks(workspace_id, task_id) ON DELETE CASCADE
);

CREATE INDEX idx_task_items_task_step ON task_items(task_id, step_index);
CREATE INDEX idx_task_items_ws_status ON task_items(workspace_id, status);

CREATE TABLE authoritative_workspace_states (
    state_id                VARCHAR(36) PRIMARY KEY,
    workspace_id            VARCHAR(32) NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    parent_state_id         VARCHAR(36) NULL,
    epoch                   BIGINT NOT NULL,
    context_revision        BIGINT NOT NULL,
    git_branch              VARCHAR(128) NOT NULL,
    git_commit_sha          CHAR(40) NOT NULL,
    context_digest_sha256   CHAR(64) NOT NULL,
    trigger_task_id         VARCHAR(32) NULL,
    trigger_item_id         VARCHAR(32) NULL,
    active_item_cursor_json TEXT NOT NULL DEFAULT '{}',
    purged_ephemeral_count  INTEGER NOT NULL DEFAULT 0,
    committed_by_node       VARCHAR(32) NULL,
    commit_reason           VARCHAR(64) NOT NULL,
    committed_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (workspace_id, epoch, context_revision)
);

CREATE INDEX idx_auth_ws_states_rev ON authoritative_workspace_states(workspace_id, context_revision DESC);

CREATE TABLE migration_orders (
    order_id                VARCHAR(32) PRIMARY KEY,
    workspace_id            VARCHAR(32) NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    action_type             VARCHAR(16) NOT NULL,
    migration_mode          VARCHAR(24) NOT NULL DEFAULT 'LIVE_CHECKPOINT',
    source_node_id          VARCHAR(32) NULL,
    target_node_id          VARCHAR(32) NULL,
    from_epoch              BIGINT NOT NULL,
    to_epoch                BIGINT NOT NULL,
    base_context_revision   BIGINT NOT NULL DEFAULT 0,
    sealed_context_revision BIGINT NULL,
    sealed_commit_sha       CHAR(40) NULL,
    sealed_context_digest   CHAR(64) NULL,
    phase                   VARCHAR(24) NOT NULL,
    operator                VARCHAR(64) NOT NULL DEFAULT 'admin',
    reason                  VARCHAR(256) NOT NULL DEFAULT '',
    error_detail            VARCHAR(512) NULL,
    started_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at             TIMESTAMP NULL
);

CREATE UNIQUE INDEX uq_active_migration_per_workspace
    ON migration_orders(workspace_id)
    WHERE phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET');
```

## 4. 固定工作空间隔离、分层上下文与净空/内置 Git 机制

### 4.1 节点端双目录物理硬隔离与分层上下文布局

为保证多任务项共享固定上下文的同时，**彻底杜绝中间过程内容与临时文档滞留 `Workspace`**，`taskflow-agent` 实施如下存储分离规范：

| 存储区域 | 节点宿主机物理路径 | 生命周期与 Git 追踪规则 | 承载内容与净空边界 |
| :--- | :--- | :--- | :--- |
| **裸库预热缓存区** | `{workspace_root}/.cache/{workspace_id}.git` | 跨迁移复用，按 `expected_epoch` 校验延迟回收 | 远端 Git 对象缓存库（`--bare`） |
| **活跃主上下文文件** | `{workspace_root}/active/{workspace_id}/.taskflow/context.json` | 随远端分支 `ws/{workspace_id}/epoch-{epoch}` 同步（限制 `<= 256KB`） | 顶层共同目标、全局有效 `shared_facts`、阶段任务摘要索引与当前活跃项恢复游标 |
| **历史阶段结论归档** | `{workspace_root}/active/{workspace_id}/.taskflow/outcomes/{task_id}.json` | 阶段任务完成时落盘入库，按需读取 | 存放已完成 `WorkTask` 下各 `TaskItem` 的结构化结论，避免主 `context.json` 随任务项增多膨胀 |
| **本地托管恢复清单** | `{workspace_root}/active/{workspace_id}/.taskflow/runtime_state.json` | **列入 `.gitignore` 严禁入库** | 记录本节点 `HostedWorkspaceRuntime` 活动元数据（含 `epoch` 与各 `item.resumable` 标记），仅用于进程意外重启后的原地对账恢复 |
| **目标声明保留产物** | `{workspace_root}/active/{workspace_id}/<allowed_globs>` | 受 `WorkspaceRetentionPolicy` 与总量配额强管控 | 仅限该 `Workspace` 目标显式声明保留的结果文件；`ContextOnly` 模式下为空 |
| **瞬态执行过程沙箱（`TASKFLOW_SCRATCH_DIR`）** | **`{scratch_root}/runs/{workspace_id}/{item_id}/attempt-{n}/`** | **步骤结束、暂停或跨节点迁出时待进程树彻底退出后立即物理销毁（`remove_dir_all`）**；严禁入库 | 任务项执行期间生成的一切中间推导草稿、临时过程文档（如临时 `.md`/`.txt` 笔记）、分段计算/构建缓存及溢出日志 |

* **执行目录与沙箱引导约定**：`SessionSupervisorModule` 拉起每个 `TaskItem` 进程时，将其默认工作目录（`current_dir`）设为瞬态沙箱 `TASKFLOW_SCRATCH_DIR`，将 `TMPDIR`/`TEMP`/`TMP` 重定向至 `{TASKFLOW_SCRATCH_DIR}/tmp`，并注入 `TASKFLOW_WORKSPACE_DIR`（由于子进程与 Agent 同 OS 用户，文件写操作并非 OS 内核只读阻断，而是通过沙箱默认 `cwd` 引导隔离，并由提交前 `WorkspaceSanitizer` 强门禁兜底清扫）、`TASKFLOW_CONTEXT_FILE` 与输出补丁路径 `TASKFLOW_OUTCOME_PATCH_FILE`（`{TASKFLOW_SCRATCH_DIR}/outcome_patch.json`）。

### 4.2 `.taskflow/context.json` 标准结构示例

```json
{
  "schema_version": "2.0",
  "workspace_id": "WS-20261204-001",
  "epoch": 3,
  "context_revision": 28,
  "common_goal": "完成分布式订单风控规则引擎重构与基准压测验证",
  "retention_policy": {
    "mode": "GOAL_DECLARED_FILES",
    "allow_globs": ["deliverables/final_ruleset.json"],
    "deny_globs": ["**/*.draft.*", "**/*.log", "**/tmp/**"],
    "max_file_size_bytes": 10485760,
    "total_max_bytes": 104857600,
    "max_file_count": 200
  },
  "shared_facts": {
    "target_throughput_tps": 50000,
    "selected_rule_schema_ver": "v3.2"
  },
  "completed_task_refs": {
    "TSK-01": ".taskflow/outcomes/TSK-01.json"
  },
  "active_execution": {
    "task_id": "TSK-02",
    "item_id": "ITM-0201",
    "stage_name": "await_threshold_confirmation",
    "progress_pct": 65,
    "session_cursor": {
      "replay_batch_index": 40,
      "candidate_p99_ms": 4.8
    },
    "pending_interaction": {
      "interaction_id": "INT-9001",
      "prompt_message": "压测分片 40 检测到峰值延迟 4.8ms，是否确认按当前阈值继续全量回放？",
      "prompt_kind": {
        "kind": "CONFIRM_CHOICE",
        "options": ["continue_full", "adjust_concurrency", "abort"],
        "default_option": "continue_full"
      },
      "requested_at": "2026-12-04T22:28:10Z"
    }
  },
  "retained_files_hashes": {
    "deliverables/final_ruleset.json": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
  },
  "updated_at": "2026-12-04T22:28:12Z"
}
```

### 4.3 提交前白名单净空门禁（`WorkspaceSanitizer`）、确定性摘要与纯 Rust 内置 Git

1. **四步净空封账流水线**：
   * **归并上下文与销毁沙箱**：读取 `outcome_patch.json` 或侧信道提交的 `shared_facts`、阶段结论、`PendingInteraction`（严禁包含 `secret = true` 敏感输入明文）及 `proposed_items` 写入 `.taskflow/`，递增 `context_revision + 1`；若当前 `TaskItem` 已结束或正在迁出，先确认进程树已退出，再物理删除 `TASKFLOW_SCRATCH_DIR`。
   * **目标白名单净化与安全边界门禁（`WorkspaceSanitizer::enforce`）**：
     * 校验 `allow_globs` 不得包含 `..` 或绝对路径，所有路径规范化后必须位于 `{workspace_root}/active/{workspace_id}/` 内。
     * 扫描工作区下除 `.git/` 与 `.taskflow/` 外的全部条目：**任何符号链接（symlink）一律视为越权指针予以清除拒绝入库**（防宿主机任意文件通过软链泄露）；`ContextOnly` 模式下清除全部外部文件；`GoalDeclaredFiles` 模式下清除未匹配 `allow_globs` 或命中 `deny_globs` 的野生过程文档，并核验 `max_file_size_bytes` / `total_max_bytes` / `max_file_count` 配额（超限时按错误阻断封账并告警）。清除计数记入 `purged_ephemeral_count`。
   * **计算跨平台确定性根摘要（`context_digest_sha256`）**：所有工作区检出前强制执行 `git config core.autocrlf false`；将 `.taskflow/context.json`、`.taskflow/outcomes/*.json`（UTF-8 规范序列化字节）以及受管保留文件的 **POSIX 相对路径（强制 `/` 分隔并按字典序升序排序）+ 文件原始字节长度 + SHA-256 摘要** 逐行规范化喂入 SHA-256 计算器，确保 Windows 与 Linux/WSL 对同一提交计算出比特级一致的 `context_digest_sha256`。
   * **推送与零脏残留断言**：推送至 `refs/heads/ws/{workspace_id}/epoch-{epoch}`，断言受追踪工作树 `git status --porcelain` 为空后向控制面登记 `AuthoritativeWorkspaceState`。
2. **控制面纯 Rust 内置默认 Git Smart HTTP 服务（`builtin-git`）**：
   * **零外部依赖实现**：新建 `Workspace` 默认启用 `GitRepoSource::BuiltinManaged`，由 `taskflow-control` 进程内基于纯 Rust Git 协议/对象库实现（`GET /git/{ws_id}.git/info/refs?service=git-upload-pack|git-receive-pack`、`POST .../git-upload-pack`、`POST .../git-receive-pack`），完整支持 Smart HTTP v1 pkt-line、`side-band-64k` 与 `report-status`（不要求服务端实现 partial clone，Agent 端沿用“优先 `--filter=blob:none`，失败自动回退全量 fetch”策略），**保持 Control 单二进制零外部 `git` 命令依赖**。
   * **动态可达地址解析与并发控制**：数据库不持久化写死 `http://127.0.0.1:8080/...`，控制面向节点下发 `Prefetch` / `Activate` 指令时参考既有 `resolve_agent_package_base_url` 逻辑，结合 `control_advertise_url` 与目标节点通告 IP 动态生成可达 `/git/{ws_id}.git` URL 及仅对当前绑定节点/纪元有效的短期 Bearer Token；`builtin-git` 内部通过按 `workspace_id` 分片的异步 `RwLock`/`Mutex` 串行化分支引用更新、压缩对象与过期 `epoch-{old}` 分支修剪，并配置保留窗口（默认保留最近 2 个历史纪元分支）以防迁移中并发剪枝。

## 5. 三层状态联动、Agent 运行态维持、Control 随时托管与零偏差迁移

### 5.1 三层协同状态机、跨 OS 约束与 Agent `HostedWorkspaceRuntime`

* **单 `Workspace` 严格串行与状态汇总规则**：
  * 同一 `Workspace` 内部同时至多运行 1 个 `TaskItem`；创建/追加 `TaskItem` 时校验 `depends_on` 同工作空间归属并执行 DAG 有向无环图检测。前序项 `Completed` 或 `Skipped` 后，首个全部依赖满足且序号最小（`WorkTask.seq_order`, `TaskItem.step_index`）的 `TaskItem` 自动转 `Ready` 并依次激活。
  * 三层状态聚合：`TaskItem` 处于 `Running` → 上层 `WorkTask` 为 `InProgress`、`Workspace` 为 `Active`；遇到 `TaskItemStatus::AwaitingInput` → 三层同步置 `AwaitingInput`；`TaskItemStatus::SessionIdle` 表示单步长会话暂停等下一轮内部事件（若当前仍有未终态项则整体维持上下文活跃，全部非跳过项均达终态时 `WorkTask` 收敛为 `Completed` 并落盘 `outcomes/{task_id}.json`，全部 `WorkTask` 完成后 `Workspace` 收敛为 `Completed`，否则进入 `Idle`）。
* **跨 OS 迁移亲和门禁**：工作空间首次调度或跨节点迁移时，若包含 `cross_platform = false` 的未终态 `TaskItem`，调度器与迁移编排器默认强校验目标节点 `HostInfo.os_family` 与命令声明/首次运行 OS（`linux` vs `windows`）一致，禁止无兼容适配地在 Windows 与 Linux/WSL 间直接跨 OS 迁移。
* **定长环形输出缓冲、防丢帧订阅与 UTF-8 安全切片（`OutputRingBuffer`）**：
  * PTY/管道读取原始字节流时在解码层维护**不完整 UTF-8 尾部字节缓存**，切分完整合法 UTF-8 后分配单调递增 64 位 `seq` 写入定长环形缓冲（默认 `2MB`，不落入 `Workspace`）并广播。
  * `Control` 附着订阅遵守**先注册 `broadcast` 接收器再读取 `OutputRingBuffer` 快照**，客户端按 `since_seq` 去重丢弃重叠序号；若 `since_seq < oldest_buffered_seq`，服务端首帧发送 `OutputStreamChannel::SystemEvent` 提示截断区间，杜绝静默丢行或重复行。
* **跨平台双模执行驱动（兼容 Linux systemd 与 Windows Session 0 Service）**：
  1. **`PTY_CONSOLE`（基于 `portable-pty`）**：Linux 分配 PTY、Windows 分配 `ConPTY`；若受限于 Windows Service Session 0 权限导致 ConPTY 初始化失败，自动优雅降级为 `Stdio::piped()` 并发出 `SystemEvent` 告警提示。**在 Windows 上必须为子进程绑定 Job Object（`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`）**，冻结或中止时同步清理整个子进程树后再执行 `TASKFLOW_SCRATCH_DIR` 删除，彻底杜绝残留子进程句柄导致的 `OS Error 32`。若 `InteractionPromptKind::FreeText { secret: true }` 生效，向终端写入敏感输入时临时抑制回显、**禁止进入 `OutputRingBuffer` 与任何日志/上下文文件/幂等缓存**。
  2. **`STRUCTURED_IPC`（Loopback `127.0.0.1` NDJSON 侧信道）**：注入 `TASKFLOW_IPC_ADDR` 与单次随机密钥 `TASKFLOW_IPC_TOKEN`，约定如下核心帧契约（每行一个 JSON）：
     * 任务 → Agent：`PROGRESS {"pct":65,"stage":"...","cursor":{...}}`、`OUTCOME_PATCH {"shared_facts":{...},"outcome":{...}}`、`ASK_INPUT {"interaction_id":"...","prompt_message":"...","prompt_kind":{...}}`、`PROPOSE_ITEMS {"interaction_id":"...","proposed_items":[...]}`、`IDLE_CHECKPOINT {}`。
     * Agent → 任务：`INPUT_REPLY {"interaction_id":"...","response":...}`、`PROPOSAL_DECISION {"interaction_id":"...","approved_keys":[...]}`、`QUIESCE {"reason":"...","timeout_sec":20}`。
     * 所有 `ASK_INPUT` 与 `PROPOSE_ITEMS` 均需经 `SessionSupervisorModule` 上报 Control 更新权威状态，其中 `PROPOSE_ITEMS` 仅当人工通过 `ApproveProposal` 批准（或显式开启 `allow_auto_plan_mutation`）后才转为正式 `TaskItem` 落库调度。

### 5.2 通过 `control` 随时托管（Attach）、观测输出与输入交互流程

1. **即时附着快照**：工作台请求 `GET /api/v1/workspaces/{ws_id}/runtime?tail_lines=200` → `HostingProxyModule` 校验绑定节点与 `current_epoch` 后直连宿主节点获取 `HostedWorkspaceSnapshot`（毫秒级实时进度、子进程状态、尾部输出与 `PendingInteraction`）。
2. **SSE 增量流与鉴权 ticket**：开启 Token 鉴权时，浏览器先调用 `POST /api/v1/workspaces/{ws_id}/stream-ticket` 换取 30 秒有效的一次性 `ticket`，再连接 `GET /api/v1/workspaces/{ws_id}/stream?ticket=...&since_seq=...`（或使用 `fetch` + `ReadableStream` 携带 `Authorization` 头）；页面关闭自动释放 SSE，不影响节点后台运行。
3. **幂等输入交互与超时释槽**：前端调用 `POST /api/v1/workspaces/{ws_id}/input` 提交 `WorkspaceInputCommand` → 经 `expected_epoch` 围栏与 `(ws_id, idempotency_key)` 内存去重后写入对应通道（`secret = true` 仅记录去重键哈希，不保存明文）；若超出 `InteractionTimeoutPolicy::PauseAndUnbind`，Control 发起封账解绑并移回待调度池，**`auto-scheduler` 对因超时解绑的工作空间附加冷却标记或切换为手动再调度策略，避免无人工介入下立即重新调度造成空转死循环**。

### 5.3 整空间零偏差迁移、固定路径 GC 防冲突与升级/崩溃自愈

1. **四阶段完整上下文迁移（`LIVE_CHECKPOINT`）与失联冷接管（`COLD_TAKEOVER`）**：
   * **`PRE_FETCHING`**：排他锁单，校验目标节点槽位、磁盘及 OS 亲和性后后台预拉取 `{workspace_id}.git`，源节点不中断。
   * **`QUIESCING_SOURCE`**：
     * **`LIVE_CHECKPOINT`**（源节点健康）：暂停接收新输入，停止源节点活跃 `TaskItem` 进程树，销毁源节点 `TASKFLOW_SCRATCH_DIR` 与输出缓冲，经 `WorkspaceSanitizer` 净空推送产出封账三元组 `(sealed_context_revision, sealed_commit_sha, sealed_context_digest)`。
     * **`COLD_TAKEOVER`**（源节点离线失联且用户指定 `force_takeover = true`）：控制面推进 `current_epoch = N + 1`（原节点恢复联网后心跳收到 `fenced_workspace_ids` 立即自杀强杀本地残留进程），迁移直接锚定该工作空间在控制面已登记的**最新一笔权威 `AuthoritativeWorkspaceState`** 作为封账三元组，并在 `ACTIVATING_TARGET` 从上一可用分支检出恢复。
   * **`ACTIVATING_TARGET`**：目标节点先核对并清理同固定路径 `{workspace_root}/active/{workspace_id}` 下的旧纪元残留目录（如发生 `A -> B -> A` 往返），检出目标 `epoch-{N+1}` 分支，**强制执行三重核验（`HEAD == sealed_commit_sha`、本地 `context_revision == sealed_context_revision`、本地重算摘要 `== sealed_context_digest`）**，全部通过后才创建全新 `HostedWorkspaceRuntime`。
   * **`SUCCEEDED`**：首帧心跳确认闭环，前端托管终端自动无感重连至目标节点；延迟 `gc_retain_secs` 后下发原节点 GC 请求时**必须携带 `expected_epoch = N`**，源节点仅当本地目录纪元仍等于 `N` 且当前未绑定活跃运行时方可执行清理，严禁误删已重新迁回的更高纪元工作区。
2. **启动自愈与 v1.3 在线升级协同**：
   * **`taskflow-control` 启动对账自愈**：在 `Lifecycle::activate_ingress` 启动就绪任务中扫描所有未终态 `migration_orders`，未封账的自动安全回滚至源节点/解绑，已封账且已切换纪元的幂等重发 `activate` 直至闭环。
   * **`taskflow-updater` 升级门禁与 `taskflow-agent` 异常重启恢复**：**在线升级保留硬性 `NodeBusy` 门禁**（节点存在任何活跃绑定 `Workspace` 时拒绝执行就地升级，提示用户先迁移排空节点）；而在宿主机意外重启或守护进程崩溃重启场景，Agent 根据本地 `.taskflow/runtime_state.json` 与控制面比对 `assigned_node_id` 和 `current_epoch` 一致后：**仅当任务项为 `STRUCTURED_IPC` 且 `resumable = true` 时自动重新拉起续跑；所有黑盒 `PTY_CONSOLE` 任务项（`resumable = false`）安全停留在 `Paused` 状态并记录告警，等待人工确认或重试，防止非幂等命令静默重跑破坏外部状态**。

## 6. 增量接口契约与轻量鉴权规范

### 6.1 轻量安全鉴权约定（开箱即用与可配置加固）

* **可选管理端与集群鉴权**：当配置中未设置 `admin_api_token` 与 `cluster_token` 时保持零配置开箱免鉴权体验；一旦配置对应 Token：
  * `/api/v1/*` 接口强制校验 `Authorization: Bearer <admin_api_token>`，并记录操作人身份；SSE 流通过 `POST /api/v1/workspaces/{ws_id}/stream-ticket` 签发短期（30s）单次 `ticket` 供 `EventSource` 查询参数携带（或 `fetch` 流携带 `Bearer` 头）。
  * 控制面与节点双向直连通信（`/internal/v1/*` 与 `/agent/v1/*`）强制校验 `X-TaskFlow-Cluster-Token`。
* **内置 Git 强制短期鉴权**：无论管理端是否配置静态 Token，`/git/{ws_id}.git/*` 始终校验控制面针对当前活跃 `assigned_node_id + current_epoch` 动态签发的短期仓库级 Bearer Token，并在迁移切主或解绑后立即失效旧令牌。

### 6.2 新增与升级的 RESTful / SSE / 心跳 / Agent RPC 接口表

| 接口层级 | HTTP 方法与路径 | 增量功能说明 |
| :--- | :--- | :--- |
| **Control API** | `GET / POST / PATCH / DELETE /api/v1/workspaces*` | 固定工作空间 CRUD；`DELETE` 删除活跃工作空间前需先执行节点停机、清理与撤销 Git 令牌（拒绝静默孤儿进程） |
| **Control API** | `GET /api/v1/workspaces/{ws_id}/context` | 查询最新已封账分层上下文（`context.json` 与阶段归档 `outcomes/*`）及受管保留文件清单 |
| **Control API** | `GET /api/v1/workspaces/{ws_id}/runtime` | 随时附着查询宿主节点维持的 `HostedWorkspaceSnapshot` 实时状态与尾部输出 |
| **Control API** | `POST /api/v1/workspaces/{ws_id}/stream-ticket` & `GET .../stream` | 签发短期一次性流凭证，并按 `since_seq` 建立 SSE 实时增量输出与状态事件流（迁移后无感重连） |
| **Control API** | `POST /api/v1/workspaces/{ws_id}/input` | 提交 `WorkspaceInputCommand`（向任务项注入 `stdin`、提交交互应答、批准提案或缩放 PTY） |
| **Control API** | `POST / PATCH / DELETE /api/v1/workspaces/{ws_id}/tasks` & `/tasks/{id}/items` | 在固定工作空间内编排 `WorkTask` 与 `TaskItem`（执行同空间校验与 DAG 环校验） |
| **Control API** | `POST /api/v1/items/{item_id}/actions` | 对任务项执行 `START` / `PAUSE` / `RESUME` / `RETRY` / `SKIP` 受控动作 |
| **Control API** | `POST /api/v1/workspaces/{ws_id}/migrate` | 发起工作空间首次节点绑定、跨节点 `LIVE_CHECKPOINT` 迁移、`COLD_TAKEOVER`（`force_takeover`）或解绑 |
| **Control Internal** | `POST /internal/v1/nodes/{node_id}/heartbeat` | 上报节点当前持有的活跃 `workspace_id` / `epoch` / `active_item_id` 与本地修订号，下发控制面期望状态与 `fenced_workspace_ids`（围栏强杀过期纪元） |
| **Control Git** | `GET / POST /git/{ws_id}.git/*` | 控制面纯 Rust 内置 Git Smart HTTP 权威上下文仓库端点 |
| **Agent RPC** | `GET /agent/v1/workspaces/{ws_id}/runtime` & `/stream` | 读取节点内存 `HostedWorkspaceRuntime` 实时快照及按先订阅后补历史协议读取 `OutputRingBuffer` |
| **Agent RPC** | `POST /agent/v1/workspaces/{ws_id}/input` | 校验 `expected_epoch` 与 `idempotency_key` 后向活跃任务项 PTY / 侧信道写入或控制缩放 |
| **Agent RPC** | `POST /agent/v1/workspaces/{prefetch,quiesce,activate,items/execute,gc}` | 执行工作空间级预拉取、净空封账冻结、三重摘要校验激活、单步启停与带 `expected_epoch` 校验的安全清理 |

## 7. Web 控制台增量视图与分批实施计划

### 7.1 内嵌式 Web 控制台增量交互设计

* **工作空间三层编排与动态提案面板**：左侧导航管理固定 `Workspace`（展示排他绑定节点、持久化模式与 `context_revision`），中部展示 `WorkTask -> TaskItem` 依赖步骤流与动态新增任务项提案明细及审批按钮。
* **实时托管与双向交互终端（Live Attach Console）**：打开工作空间自动附着 `/runtime` + `/stream`（内嵌支持 ANSI 转义序列解析渲染彩色输出，并提示缓冲截断边界）；遇到 `AWAITING_INPUT` 时顶部高亮渲染交互提示、选项或隐藏密码输入栏（`secret: true`），底部常驻命令行输入框支持随时发送终端输入。
* **分层权威上下文检视器（Context Inspector）**：支持随时查阅 `.taskflow/context.json`、`outcomes/*.json`、目标白名单保留文件列表（及配额水位）和 `WorkspaceSanitizer` 自动清除的野生过程文件统计。

### 7.2 基于现有 `v0.2.0-rc.8` 的五个增量实施批次

1. **批次 1（`taskflow-proto`）**：落地 `Workspace` 三层模型、`WorkspaceRetentionPolicy`、`GitRepoSource`（单一数据源）、`ProposedTaskItem`、`WorkspaceInputPayload`、工作空间级心跳/迁移契约。
2. **批次 2（`taskflow-storage` & `builtin_git.rs`）**：启用 `PRAGMA foreign_keys = ON`，全新切替三层 SQL 表结构与单事务封账接口；在控制面实现纯 Rust 内置 Git Smart HTTP 服务、动态可达 URL 推导、短期仓库令牌及旧纪元分支修剪。
3. **批次 3（`taskflow-agent-mods`）**：实现固定路径检出（`core.autocrlf=false`）、`WorkspaceSanitizer` 白名单与符号链接拦截和跨 OS 确定性三重摘要校验；引入 `portable-pty`（含 Windows Session 0 Job Object 与管道降级）及 Loopback IPC 实现 `HostedWorkspaceRuntime`、`OutputRingBuffer`、`TASKFLOW_SCRATCH_DIR` 销毁及异常重启分级恢复。
4. **批次 4（`taskflow-control-mods`）**：升级车道键至 `LaneKey(workspace_id)`，实现跨 OS 亲和与冷接管迁移编排、带 `expected_epoch` 围栏的延迟 GC、`HostingProxyModule` 流式代理、可选 Token 与 SSE 一次性 `ticket` 鉴权、工作空间级心跳围栏与 `activate_ingress` 启动对账自愈。
5. **批次 5（`frontend` & `embedded_ui.rs`）**：升级内嵌式 Web 控制台实现三层任务树、ANSI 实时托管交互终端、分级上下文检视抽屉与整空间拖拽迁移视图。
