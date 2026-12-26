# TaskFlow 统一任务进展管理与跨计算节点调度迁移系统详细设计说明书

**文档版本**：v1.1（Rust + `modorch-rs` 模块化编排架构版）  
**后端技术栈**：Rust（Edition 2024, MSRV 1.85），基于模块化编排框架 [muidea/modorch-rs](https://github.com/muidea/modorch-rs)（`v0.0.4`）+ `tokio` + `axum` + `sqlx`  
**架构定位**：前后端分离架构 —— 前端 SPA 统一工作台 + 基于 `modorch` 装配的控制面单进程服务（`taskflow-control`）+ Git 权威状态仓库 + 基于 `modorch` 装配的计算/服务节点守护代理（`taskflow-agent`）  
**适用阶段**：一期（聚焦统一任务进展管理、Git 权威状态固化与手动受控跨节点迁移；自动化调度通过 `modorch` 可选模块预留至二期）

> **演进状态与 v2.x 索引说明（截至 `v0.2.0-rc.114`）**：本文档为 v1.1 一期基础架构基线（Rust + `modorch-rs` + `axum` + `sqlx`），保留核心组件模型、DAG 依赖拓扑与受检式优雅停机设计。后续演进已覆盖三目录隔离与多仓 PDS、出站 WebSocket 严格反向隧道、共享工程规程与自动只读评审、T0–T3 锚点与隔离只读 ACP 上下文巡检、跨工作区信息共享/统一待办及 WorkOrch ACP 接入（维持 36 份 SQLite 迁移 `0001..0036`）；请结合以下现行设计文档与发行说明查阅：[design_v2_0_workspace_task_management.md](design_v2_0_workspace_task_management.md)、[design_v2.1_process_data_and_file_workspace.md](design_v2.1_process_data_and_file_workspace.md)、[design_v2.2_shared_resources_and_credentials.md](design_v2.2_shared_resources_and_credentials.md)、[design_v2.3_draft_inbox_and_triage.md](design_v2.3_draft_inbox_and_triage.md)、[design_v2.4_draft_lifecycle_and_cleanup.md](design_v2.4_draft_lifecycle_and_cleanup.md)、[v0.2.0-rc.114.md](releases/v0.2.0-rc.114.md) 及工作区权威契约 `artifacts/product_spec_and_ui_invariants.md`。

## 1. 项目背景、设计目标与范围边界

### 1.1 业务背景与核心痛点

在面向计算与服务执行节点的分布式运行场景中，系统需承载大量**长会话任务（Long-Session Tasks）**。此类任务运行周期长（数小时至数天）、存在运行与空闲挂起交替的多阶段特征，并在执行节点本地工作空间持续生成大量**结构化中间状态**与**过程文件**。若缺乏统一控制面与权威状态机制，运维与研发团队将面临以下痛点：

* **任务状态分散难观测**：各计算节点独立维护进程与本地目录，缺少全局工作台统一查看任务阶段进度、健康度与节点并发负载。
* **状态撕裂与脑裂风险高**：节点断联、进程异常或迁移过程中，内存瞬时变量与磁盘半成品文件不一致，或网络恢复后旧节点残留进程继续写入覆盖新节点状态。
* **长会话跨节点迁移停顿久**：传统全量打包拷贝整个工作目录的方式在过程文件较多时耗时极长，导致服务中断窗口不可控。
* **节点与控制面停机易丢状态**：传统服务进程缺乏受检式优雅停机（Inspected Shutdown）编排，进程重启时容易中断正在执行的快照推送或迁移事务。

### 1.2 核心设计目标

* **统一工作台全局纳管**：提供集监控总览、多维任务看板/列表、节点资源拓扑及迁移审计于一体的统一交互工作台。
* **基于 Rust 与 `modorch-rs` 的高可靠单进程模块化编排**：控制面（`taskflow-control`）与节点代理（`taskflow-agent`）均采用 Rust 开发，基于 [muidea/modorch-rs](https://github.com/muidea/modorch-rs) 实现显式组件装配、DAG 依赖拓扑校验、按 `LaneKey` 动态车道并发隔离、进程内 `EventHub` 事件解耦及受检式优雅停机。
* **单一权威任务状态（SSOT）**：在控制面建立唯一受控的权威任务状态版本体系（`AuthoritativeTaskState`），任何跨节点迁移与宕机恢复仅依赖已确认的权威切面。
* **纯 Git 仓库文件与状态交接**：依托标准 Git 仓库、任务专属纪元分支与 `.taskflow/state.json` 约定，实现无需对象存储底座的增量过程文件归档与跨节点检出恢复。
* **低停顿受控热迁移**：通过“运行期后台预拉取（Pre-Fetch）+ 停机期增量推送（Delta Push）+ 纪元围栏（Epoch Fencing）”四阶段机制，将跨节点切换停顿压缩至秒级。

### 1.3 一期范围与二期演进边界

| 功能域 | 一期建设范围（v1.1 落地实现） | 二期演进范围（v2.0 预留扩展） |
| :--- | :--- | :--- |
| **任务生命周期管理** | 任务创建、启动、暂停、长会话空闲挂起、进度与权威状态提交、归档销毁 | 任务有向无环图（DAG）编排与父子任务依赖触发 |
| **执行节点监控** | 节点注册、并发槽位配额、CPU/内存/工作区磁盘水位监控、运维态与健康态双维管控 | 节点弹性自动扩缩容与硬件故障自愈隔离 |
| **跨节点调度与迁移** | **人工受控调度**：拓扑拖拽迁移、弹窗定向指定节点迁移（热迁移/温迁移/冷重启）、解绑回池 | **自动化策略调度**：最小负载优先、标签亲和匹配、节点失联自动故障转移（启用 `auto-scheduler` 模块） |
| **中间状态与文件交接** | 基于 Git 仓库按纪元分支隔离提交与检出、在线 Pre-Fetch 预拉取、源节点延迟垃圾回收 | 超大二进制块对象存储分层卸载（Git LFS / CAS 混合加速） |

## 2. 基于 Rust 与 `modorch-rs` 的总体系统架构设计

### 2.1 技术选型与 `modorch-rs` 契合度设计

根据 [muidea/modorch-rs 仓库规范](https://github.com/muidea/modorch-rs/blob/master/Cargo.toml)，`modorch`（版本 `0.0.4`，Rust `edition = "2024"`，`rust-version = "1.85"`）是面向单进程 Rust 后端应用的模块化编排库：应用自身拥有 `main` 入口、Tokio Runtime、TOML 配置加载、操作系统信号处理与 `tracing` 日志订阅器；`modorch` 框架负责提供 `Initiator` / `Module` 组件模型、DAG 依赖解析、共享服务租约（`modorch-registry`）、进程内消息总线（`modorch-eventhub`）、受管异步任务调度（`modorch-scheduler`）以及多阶段受检式停机（[modorch-core 生命周期定义](https://github.com/muidea/modorch-rs/blob/master/crates/modorch-core/src/lib.rs)）。

据此，后端工程划分为**两个独立部署的 Rust 单进程守护程序**（控制面 `taskflow-control` 与节点端 `taskflow-agent`），进程间通过 HTTP/JSON（`axum` + `reqwest`）与远端 Git 仓库通信，进程内则完全由 [modorch 门面](https://github.com/muidea/modorch-rs/blob/master/crates/modorch/src/lib.rs) 统一编排：

| 技术层次 | 选用 Crate / 组件 | 版本与配置基线 | 核心用途说明 |
| :--- | :--- | :--- | :--- |
| **语言与工作区** | Rust Cargo Workspace | `edition = "2024"`, `resolver = "3"`, MSRV `1.85` | 与 [modorch-rs 工作区基线](https://github.com/muidea/modorch-rs/blob/master/Cargo.toml) 完全对齐，共享编译缓存与依赖版本 |
| **模块化编排核心** | `modorch`（含 `runtime`、`eventhub`、`scheduler`、`config-toml`、`observability` 特性） | `0.0.4`（Git 依赖引入） | 管理组件 DAG 装配、`ServicePublisher`/`ServiceReader` 租约、`EventHub` 事件路由、`TaskScheduler` 受管任务与优雅停机 |
| **异步运行时与工具** | `tokio` + `tokio-util` + `async-trait` + `futures-util` | `tokio 1.x`, `async-trait 0.1` | 应用自有异步运行时、子进程管理（`tokio::process`）、取消令牌与组件异步生命周期 Trait 实现 |
| **Web 网关与 RPC** | `axum` + `tower-http` + `reqwest` | `axum 0.8`, `reqwest 0.12` | 封装在 `modorch` 的 `Initiator` 组件内，承载工作台 RESTful API 与控制面↔Agent 内部指令通信 |
| **持久化与序列化** | `sqlx` + `serde` + `serde_json` + `toml` | `sqlx 0.8`（SQLite/PostgreSQL）, `serde 1` | 编译期/运行期类型安全 SQL 访问、权威状态 `.taskflow/state.json` 序列化及 TOML 配置文件解析 |
| **错误处理与观测** | `thiserror` + `tracing` + `tracing-subscriber` + `sysinfo` | `thiserror 2`, `tracing 0.1` | 领域错误与 `FrameworkError` 映射、结构化追踪日志及执行节点宿主机 CPU/内存/磁盘采集 |

### 2.2 Cargo Workspace 多 Crate 工程结构设计

全栈仓库采用职责清晰的 Cargo Workspace 多 Crate 拆分，确保协议层、存储层、控制面组件与节点代理组件完全解耦：

| 目录 / Crate 名称 | Crate 类型 | 关键依赖 | 职责边界说明 |
| :--- | :--- | :--- | :--- |
| `Cargo.toml` | Workspace 根配置 | 定义 `[workspace.dependencies]` | 统一锁定 `modorch`、`tokio`、`serde`、`sqlx`、`axum`、`thiserror` 版本 |
| `crates/taskflow-proto` | Library Crate | `serde`, `serde_json`, `thiserror` | 定义跨端共享的领域模型结构体、7 态枚举、REST DTO、Agent RPC 载荷及标准业务错误码 |
| `crates/taskflow-storage` | Library Crate | `modorch`, `sqlx`, `taskflow-proto` | 实现 `StorageModule`（`modorch::Module`），管理数据库连接池、ACID 事务并通过 `ServicePublisher` 导出仓储服务 |
| `crates/taskflow-control-mods` | Library Crate | `modorch`, `axum`, `reqwest`, `taskflow-storage` | 实现控制面各业务 `Module`（节点注册表、权威状态账本、迁移编排器、二期自动调度预留模块）与 `ControlHttpInitiator` |
| `crates/taskflow-agent-mods` | Library Crate | `modorch`, `axum`, `reqwest`, `sysinfo`, `taskflow-proto` | 实现节点端各业务 `Module`（Git 工作空间管理器、长会话进程监督器）与 `HeartbeatInitiator`、`AgentRpcInitiator` |
| `bins/taskflow-control` | Binary Crate | `modorch`, `tokio`, `tracing`, `taskflow-control-mods` | 控制面可执行程序入口：初始化 Tokio Runtime、解析 `control.toml`、通过 `ApplicationBuilder` 显式装配并监管停机信号 |
| `bins/taskflow-agent` | Binary Crate | `modorch`, `tokio`, `tracing`, `taskflow-agent-mods` | 计算/服务节点守护进程入口：解析 `agent.toml`、装配节点组件并对接系统 `SIGTERM`/`SIGINT` 触发受检式刷盘停机 |
| `frontend/` | 独立前端工程 | HTML5, Tailwind CSS, ES Modules, Chart.js | 统一任务与节点调度工作台前端 SPA，通过 RESTful API 对接 `taskflow-control` |

### 2.3 控制面与节点端的 `modorch-rs` 组件 DAG 装配设计

依据 [modorch-runtime 组件规范](https://github.com/muidea/modorch-rs/blob/master/crates/modorch-runtime/src/component.rs) 与 [modorch-core 执行策略](https://github.com/muidea/modorch-rs/blob/master/crates/modorch-core/src/lib.rs)，业务功能模块实现 `Module` + `Lifecycle`（被动接收消息与服务调用），外部流量入口与主动探针实现 `Initiator` + `Lifecycle`（所有 `Module` 进入 `Phase::Ready` 后才调用 `Initiator::activate_ingress` 放行流量）。

#### 2.3.1 控制面进程（`taskflow-control`）组件装配清单

| 组件 ID（`ComponentId`） | 组件角色（`ComponentKind`） | DAG 依赖（`requires` / `optional`） | 执行策略（`ExecutionPolicy`）与失败策略 | 核心编排机制说明 |
| :--- | :--- | :--- | :--- | :--- |
| `storage` | `Module` | 无上游依赖 | `Concurrent { max_in_flight: 64 }` / `FailFast` | 在 `setup`/`start` 阶段初始化 `sqlx` 连接池并执行建表迁移；通过 `ServicePublisher` 注册共享 `Arc<TaskFlowRepo>` 租约 |
| `agent-tunnel` | `Initiator` | 无上游依赖 | `Concurrent { max_in_flight: 128 }` / `FailFast` | 维护在线计算节点的出站 WebSocket 反向隧道会话注册表（`AgentTunnelHub`），承担 Control → Agent 全量 RPC、SSE 流代理与断链主动清理 |
| `node-registry` | `Module` | `requires: ["storage", "agent-tunnel"]` | `Partitioned { shards: 16 }` / `Restart` | 按 `LaneKey(node_id)` 分片顺序处理节点心跳，利用 `TaskScheduler` 每 5s 巡检超时节点并向 `EventHub` 广播 `node.health.changed` |
| `state-ledger` | `Module` | `requires: ["storage", "agent-tunnel"]` | **`Dynamic { max_lanes: 2048, idle_timeout: 300s }`** / `StopDependents` | **按 `LaneKey(task_id)` 动态单车道串行化同一任务的状态跃迁与权威状态提交**，不同任务全并行执行，无锁消除单任务并发提交竞态 |
| `migration-orchestrator` | `Module` | `requires: ["storage", "node-registry", "state-ledger", "agent-tunnel"]` | `Dynamic { max_lanes: 512, idle_timeout: 600s }` / `StopDependents` | 订阅 `Topic("migration.execute")`，通过 `ctx.tasks`（`TaskScheduler`）驱动四阶段跨节点迁移协程；在 `Quiesce`/`Drain` 阶段等待进行中的原子纪元切换落盘完毕 |
| `auto-scheduler` | `Module`（二期可选） | `optional: ["node-registry", "migration-orchestrator"]` | `Serial` | **一期在 `ApplicationBuilder` 显式装配列表中默认关闭**；二期启用后监听待调度与失联事件自动投递迁移工单 |
| `control-http` | `Initiator` | `requires: ["node-registry", "state-ledger", "migration-orchestrator", "agent-tunnel"]` | `Concurrent { max_in_flight: 256 }` / `FailFast` | 在 `activate_ingress` 启动 `axum` HTTP 服务；在 `begin_shutdown` 立即停止接收新写请求，配合 `DrainMetrics` 排空在途请求 |

#### 2.3.2 执行节点代理进程（`taskflow-agent`）组件装配清单

| 组件 ID（`ComponentId`） | 组件角色（`ComponentKind`） | DAG 依赖（`requires`） | 执行策略（`ExecutionPolicy`）与失败策略 | 核心编排机制说明 |
| :--- | :--- | :--- | :--- | :--- |
| `git-workspace` | `Module` | 无上游依赖 | `Dynamic { max_lanes: 128, idle_timeout: 300s }` / `Restart` | 按 `LaneKey(task_id)` 串行管理本地工作目录 `/var/lib/taskflow/workspaces/{task_id}` 的 `git fetch`、`commit & push`、`checkout` 及 `TaskScheduler` 延迟 GC 定时任务 |
| `session-supervisor` | `Module` | `requires: ["git-workspace"]` | `Dynamic { max_lanes: 128, idle_timeout: 600s }` / `StopDependents` | 监管长会话子进程/容器生命周期；**深度利用 `Lifecycle::quiesce` 钩子**：节点停机维护时自动向所有托管会话发送检查点信号，完成 `.taskflow/state.json` 刷盘与最终帧 `git push` 后再进入 `teardown` |
| `heartbeat-reporter` | `Initiator` | `requires: ["session-supervisor"]` | `Serial` / `Restart` | 在 `activate_ingress` 注册周期定时任务采集 `sysinfo` 指标与运行实例令牌上报控制面；收到 `fencing_kill_list` 时通过 `EventHub` 通知 `session-supervisor` 立即强杀过期纪元进程 |
| `agent-rpc` | `Initiator` | `requires: ["git-workspace", "session-supervisor"]` | `Concurrent { max_in_flight: 64 }` / `FailFast` | 经主动出站 WebSocket 反向隧道（`/internal/v1/nodes/{node_id}/tunnel`）暴露全量 `/agent/v1/...` 内部指令接口；本机随机回环端口 `127.0.0.1:0` 仅保留 `GET /healthz` 供原地升级看门狗自检 |

### 2.4 一致性与防脑裂核心设计原则

1. **先推 Git、后登记控制面（Data-Before-Metadata）**：节点 `git-workspace` 模块必须先完成本地 `.taskflow/state.json` 落盘与 `git push` 远端成功，拿到不可变的 40 位 `git_commit_sha` 后，再调用控制面 `state-ledger` 接口登记 `AuthoritativeTaskState`。未在控制面完成事务确认的 Git 提交均视为未生效草稿。
2. **双层纪元围栏（Dual-Layer Epoch Fencing）**：
   * **数据库与车道层围栏**：`state-ledger` 模块在 `LaneKey(task_id)` 专属串行车道内将 `WorkTask.current_epoch` 原子递增 `+1` 并签发新 `instance_token`；任何携带旧 `epoch` 或旧 `instance_token` 的心跳与状态提交一律以 `409 Conflict` 拒绝。
   * **Git 分支层围栏**：纪元 `epoch=N` 的执行节点只允许推送至专属分支 `refs/heads/task/{task_id}/epoch-{N}`；迁移进入 `epoch=N+1` 后，目标节点从最新权威 `git_commit_sha` 切出新分支 `refs/heads/task/{task_id}/epoch-{N+1}`。即使旧节点因网络分区恢复继续推送，也无法污染或覆盖新纪元分支。
3. **受检式优雅停机保护（Inspected Shutdown）**：依托 [modorch-core 的生命周期阶段](https://github.com/muidea/modorch-rs/blob/master/crates/modorch-core/src/lib.rs)（`BeginShutdown` → `Quiesce` → `Drain` → `Teardown`），无论是 `taskflow-control` 还是 `taskflow-agent` 升级重启，都会先阻断新入口流量（`BeginShutdown`），完成在途安全点 `git push` 与控制面状态登记（`Quiesce` & `Drain`），核验 `PendingWork` 清零后再释放底层连接池（`Teardown`）。

## 3. 核心业务领域模型与数据库物理设计

### 3.1 Rust 核心领域模型与 `modorch` 组件契约定义

在 `crates/taskflow-proto` 与各模块 Crate 中，使用强类型 Rust 结构体与枚举表达领域约束，消除非法状态组合：

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskLifecycleStatus {
    Pending,
    Running,
    SessionIdle,
    Migrating,
    Paused,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum NodeAdminStatus {
    Online,
    Draining,
    Offline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum NodeHealthStatus {
    Healthy,
    Suspect,
    Unreachable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MigrationMode {
    LiveCheckpoint,
    WarmPause,
    ColdRestart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MigrationPhase {
    PreFetching,
    QuiescingSource,
    ActivatingTarget,
    Succeeded,
    RolledBack,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthoritativeTaskState {
    pub state_id: String,
    pub task_id: String,
    pub parent_state_id: Option<String>,
    pub epoch: i64,
    pub state_seq: i64,
    pub git_branch: String,
    pub git_commit_sha: String,
    pub stage_name: String,
    pub progress_pct: u8,
    pub session_cursor: serde_json::Value,
    pub workspace_stats: serde_json::Value,
    pub committed_by_node: Option<String>,
    pub commit_reason: String,
    pub committed_at: String,
}
```

各控制面与节点端模块严格实现 [modorch-runtime 的 Lifecycle、Module 与 ModuleFactory](https://github.com/muidea/modorch-rs/blob/master/crates/modorch-runtime/src/component.rs)：

```rust
use async_trait::async_trait;
use modorch::prelude::*;
use std::time::Duration;

pub struct StateLedgerModule {
    descriptor: ComponentDescriptor,
    // 运行期从 SetupContext / RuntimeContext 的 ServiceReader 获取共享存储句柄
}

#[async_trait]
impl Lifecycle for StateLedgerModule {
    async fn setup(&mut self, ctx: &SetupContext) -> FrameworkResult<()> {
        // 校验依赖的 "storage" 共享服务已就绪
        let _repo = ctx.services.require::< std::sync::Arc<dyn StateStore> >()?;
        Ok(())
    }

    async fn start(&mut self, _ctx: &RuntimeContext) -> FrameworkResult<()> {
        Ok(())
    }

    async fn quiesce(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        // 等待所有单任务动态车道 (LaneKey = task_id) 在途状态提交事务刷盘完毕
        Ok(())
    }
}

#[async_trait]
impl Module for StateLedgerModule {
    fn descriptor(&self) -> &ComponentDescriptor {
        &self.descriptor
    }

    fn handlers(&mut self) -> FrameworkResult<Option<HandlerRegistration>> {
        // 注册进程内 EventHub 状态提交与纪元递增处理器，按 LaneKey(task_id) 路由到 Dynamic 车道
        Ok(None)
    }
}

pub struct StateLedgerFactory;

impl ModuleFactory for StateLedgerFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        // 声明依赖 storage，启用 Dynamic 车道保证同一 task_id 串行、跨 task_id 高并发
        ComponentDescriptor::module("state-ledger", "0.1.0")
            .requires(["storage"])
            .execution(ExecutionPolicy::Dynamic {
                max_lanes: 2048,
                idle_timeout: Duration::from_secs(300),
            })
    }

    fn create(&self, _config: &ComponentConfig) -> FrameworkResult<Box<dyn Module>> {
        Ok(Box::new(StateLedgerModule {
            descriptor: self.descriptor(),
        }))
    }
}
```

### 3.2 领域模型关系与业务不变量

| 模型名称 | 物理表名 | 领域角色定位 | 核心业务不变量（Invariants） |
| :--- | :--- | :--- | :--- |
| **`WorkTask`** | `work_tasks` | 任务控制聚合根 | 同一时刻至多绑定 `1` 个执行节点；`head_state_id` 始终指向最新已确认的权威状态记录 |
| **`WorkerNode`** | `worker_nodes` | 计算/服务执行宿主 | 节点上所有未完成任务的 `SUM(required_slots) <= max_slots`；仅 `ONLINE + HEALTHY` 节点允许迁入新任务 |
| **`AuthoritativeTaskState`** | `authoritative_task_states` | 权威任务状态切面表 | 联合唯一约束 `(task_id, epoch, state_seq)`；记录一经确认不可篡改，仅追加新版本 |
| **`MigrationOrder`** | `migration_orders` | 派发与跨节点迁移工单 | 同一 `task_id` 在同一时刻至多存在 `1` 条未终态（进行中）工单，防止并发重复调度 |
| **`NodeHeartbeat`** | （RPC 传输协议结构） | 节点与任务运行态探针 | 携带单调递增 `report_seq` 与 `instance_token`，自动过滤乱序心跳包与僵尸进程上报 |
| **`SchedulingPolicy`** | `scheduling_policies` | 二期自动化策略预留表 | 一期仅建表预留结构（默认禁用），供二期 `auto-scheduler` 模块扩展使用 |

### 3.3 各数据表详细字段定义

#### 3.3.1 工作任务主表（`work_tasks`）

| 字段名 | 数据类型 | 必填 | 默认值 | 约束与业务语义说明 |
| :--- | :--- | :--- | :--- | :--- |
| `task_id` | `VARCHAR(32)` | 是 | 无 | 主键（如 `TSK-20261203-0001`） |
| `name` | `VARCHAR(128)` | 是 | 无 | 任务可读名称 |
| `owner_group` | `VARCHAR(64)` | 是 | `'default'` | 归属服务或研发团队 |
| `session_mode` | `VARCHAR(24)` | 是 | `'LONG_SESSION'` | `LONG_SESSION`（常驻长会话）/ `SHORT_BATCH`（短周期批处理） |
| `priority` | `VARCHAR(8)` | 是 | `'P2'` | 优先级枚举：`P0` / `P1` / `P2` / `P3` |
| `exec_type` | `VARCHAR(16)` | 是 | `'PROCESS'` | 执行载体：`PROCESS`（宿主机受控进程）/ `CONTAINER`（Docker 容器） |
| `exec_command` | `VARCHAR(512)` | 是 | 无 | 启动入口命令或镜像运行指令 |
| `env_config_json` | `TEXT` | 否 | `'{}'` | 运行环境变量与参数 JSON 字典 |
| `git_repo_url` | `VARCHAR(256)` | 是 | 无 | 该任务绑定的远端 Git 归档仓库地址 |
| `git_base_ref` | `VARCHAR(128)` | 是 | `'main'` | 初始创建与冷重启时检出的基准分支或 Commit |
| `required_slots` | `INTEGER` | 是 | `1` | 需占用的节点并发槽位数（`>= 1`） |
| `disk_quota_mb` | `INTEGER` | 是 | `10240` | 本地工作空间磁盘上限（MB），超限触发写入保护告警 |
| `affinity_tags_json` | `TEXT` | 否 | `'[]'` | 期望节点具备的环境标签列表（供人工选型匹配提示） |
| `status` | `VARCHAR(24)` | 是 | `'PENDING'` | `PENDING` / `RUNNING` / `SESSION_IDLE` / `MIGRATING` / `PAUSED` / `COMPLETED` / `FAILED` |
| `progress_pct` | `INTEGER` | 是 | `0` | 当前已确认的权威进度百分比（`0`–`100`） |
| `assigned_node_id` | `VARCHAR(32)` | 否 | `NULL` | 当前挂载节点 ID（外键关联 `worker_nodes.node_id`，待调度池中为 `NULL`） |
| `current_epoch` | `BIGINT` | 是 | `0` | 当前调度纪元号；首次派发置 `1`，每次跨节点迁移递增 `+1` |
| `instance_token` | `VARCHAR(64)` | 否 | `NULL` | 当前纪元有效运行实例租约令牌（UUID） |
| `head_state_id` | `VARCHAR(36)` | 否 | `NULL` | 指向 `authoritative_task_states.state_id` 的最新已生效权威状态指针 |
| `last_error` | `VARCHAR(512)` | 否 | `NULL` | 最近一次运行异常或迁移失败摘要 |
| `version` | `BIGINT` | 是 | `1` | 乐观锁版本号，每次更新自增 `+1` |
| `created_at` | `TIMESTAMP` | 是 | 当前时间 | 任务创建时间 |
| `updated_at` | `TIMESTAMP` | 是 | 当前时间 | 最近状态变更时间 |
| `completed_at` | `TIMESTAMP` | 否 | `NULL` | 任务完成归档时间 |

#### 3.3.2 计算/服务执行节点表（`worker_nodes`）

| 字段名 | 数据类型 | 必填 | 默认值 | 约束与业务语义说明 |
| :--- | :--- | :--- | :--- | :--- |
| `node_id` | `VARCHAR(32)` | 是 | 无 | 主键（如 `node-01`） |
| `name` | `VARCHAR(128)` | 是 | 无 | 执行节点可读名称 |
| `endpoint` | `VARCHAR(128)` | 是 | 无 | `taskflow-agent` 通信端点标识（统一为 `tunnel://<node_id>`；测试模拟节点为 `sim://`） |
| `zone` | `VARCHAR(64)` | 是 | `'AZ-Default'` | 所属机房或可用区标识 |
| `capability_tags_json` | `TEXT` | 是 | `'[]'` | 节点软硬件标签列表（如 `["GPU", "CUDA-12", "Docker"]`） |
| `max_slots` | `INTEGER` | 是 | `8` | 最大可分配并发任务槽位数 |
| `cpu_usage_pct` | `DECIMAL(5,2)` | 是 | `0.00` | 最近心跳上报的 CPU 使用率（`0`–`100`） |
| `mem_usage_pct` | `DECIMAL(5,2)` | 是 | `0.00` | 最近心跳上报的内存占用率（`0`–`100`） |
| `disk_total_mb` | `BIGINT` | 是 | `102400` | 本地工作空间分区总容量（MB） |
| `disk_used_mb` | `BIGINT` | 是 | `0` | 本地工作空间分区已用容量（MB） |
| `admin_status` | `VARCHAR(16)` | 是 | `'ONLINE'` | **运维管理态**：`ONLINE`（正常可调度）/ `DRAINING`（排空维护，拒收新任务）/ `OFFLINE`（人工停用） |
| `health_status` | `VARCHAR(16)` | 是 | `'HEALTHY'` | **探针健康态**：`HEALTHY`（正常）/ `SUSPECT`（超 15s 未心跳）/ `UNREACHABLE`（超 45s 失联） |
| `last_report_seq` | `BIGINT` | 是 | `0` | 最近一次接收的合法心跳序列号（丢弃小于该值的乱序包） |
| `last_heartbeat_at` | `TIMESTAMP` | 否 | `NULL` | 最近一次有效心跳时间 |
| `created_at` | `TIMESTAMP` | 是 | 当前时间 | 节点注册时间 |

#### 3.3.3 权威任务状态版本表（`authoritative_task_states`）

| 字段名 | 数据类型 | 必填 | 默认值 | 约束与权威恢复语义说明 |
| :--- | :--- | :--- | :--- | :--- |
| `state_id` | `VARCHAR(36)` | 是 | 无 | 主键（UUID） |
| `task_id` | `VARCHAR(32)` | 是 | 无 | 关联 `work_tasks.task_id`；建联合唯一索引 `(task_id, epoch, state_seq)` |
| `parent_state_id` | `VARCHAR(36)` | 否 | `NULL` | 父权威状态 ID，构成完整状态演进与回退血缘链 |
| `epoch` | `BIGINT` | 是 | 无 | 提交该状态时的调度纪元号 |
| `state_seq` | `BIGINT` | 是 | 无 | 当前纪元内单调递增提交序号（`1, 2, 3...`） |
| `git_branch` | `VARCHAR(128)` | 是 | 无 | 归档所在纪元分支（如 `task/TSK-101/epoch-2`） |
| `git_commit_sha` | `CHAR(40)` | 是 | 无 | **Git 提交 40 位哈希**，唯一锁定 `.taskflow/state.json` 与全部过程文件目录树 |
| `stage_name` | `VARCHAR(64)` | 是 | `'init'` | 当前确定性业务阶段名称 |
| `progress_pct` | `INTEGER` | 是 | `0` | 与该提交安全点严格对应的进度百分比（`0`–`100`） |
| `session_cursor_json` | `TEXT` | 是 | `'{}'` | 从 `.taskflow/state.json` 提取的关键恢复游标（如会话轮次 `turn_id`、流偏移量 `offset`） |
| `workspace_stats_json` | `TEXT` | 否 | `'{}'` | 已归档过程文件统计信息（文件数、工作区总字节数、上次增量变更文件数） |
| `committed_by_node` | `VARCHAR(32)` | 否 | `NULL` | 提交该权威状态的执行节点 ID |
| `commit_reason` | `VARCHAR(64)` | 是 | `'PERIODIC'` | `INIT` / `PERIODIC_SAFEPOINT` / `IDLE_SUSPEND` / `NODE_QUIESCE` / `PRE_MIGRATE_FINAL` / `FINAL_COMPLETE` |
| `committed_at` | `TIMESTAMP` | 是 | 当前时间 | 控制面事务确认生效时间戳 |

#### 3.3.4 调度与跨节点迁移工单表（`migration_orders`）

| 字段名 | 数据类型 | 必填 | 默认值 | 约束与业务语义说明 |
| :--- | :--- | :--- | :--- | :--- |
| `order_id` | `VARCHAR(32)` | 是 | 无 | 主键（如 `MIG-20261203-0001`） |
| `task_id` | `VARCHAR(32)` | 是 | 无 | 关联 `work_tasks.task_id`；对非终态工单建立部分唯一索引确保单任务互斥 |
| `action_type` | `VARCHAR(16)` | 是 | 无 | `DISPATCH`（首次派发）/ `MIGRATE`（跨节点迁移）/ `UNBIND`（解绑回退待调度池） |
| `migration_mode` | `VARCHAR(24)` | 是 | `'LIVE_CHECKPOINT'` | `LIVE_CHECKPOINT`（热迁移续跑）/ `WARM_PAUSE`（温迁移暂停）/ `COLD_RESTART`（冷重启归零） |
| `source_node_id` | `VARCHAR(32)` | 否 | `NULL` | 迁出源节点 ID（首次派发时为空） |
| `target_node_id` | `VARCHAR(32)` | 否 | `NULL` | 迁入目标节点 ID（解绑回池时为空） |
| `from_epoch` | `BIGINT` | 是 | `0` | 迁移前原纪元号 |
| `to_epoch` | `BIGINT` | 是 | `1` | 迁移目标新纪元号（`from_epoch + 1`） |
| `base_state_id` | `VARCHAR(36)` | 否 | `NULL` | 阶段 1 预拉取时锚定的基准权威状态 ID |
| `final_state_id` | `VARCHAR(36)` | 否 | `NULL` | 阶段 2 源节点停机推送后锁定的最终权威状态 ID |
| `phase` | `VARCHAR(24)` | 是 | `'PRE_FETCHING'` | `PRE_FETCHING` → `QUIESCING_SOURCE` → `ACTIVATING_TARGET` → `SUCCEEDED` / `ROLLED_BACK` / `FAILED` |
| `operator` | `VARCHAR(64)` | 是 | `'admin'` | 触发操作的用户标识 |
| `reason` | `VARCHAR(256)` | 否 | `''` | 人工填写的调度或迁移原因说明 |
| `error_detail` | `VARCHAR(512)` | 否 | `NULL` | 失败或回滚原因详情 |
| `started_at` | `TIMESTAMP` | 是 | 当前时间 | 工单创建时间 |
| `finished_at` | `TIMESTAMP` | 否 | `NULL` | 工单闭环结束时间 |

### 3.4 核心数据库建表 DDL（`sqlx` 迁移脚本规范）

```sql
CREATE TABLE worker_nodes (
    node_id              VARCHAR(32) PRIMARY KEY,
    name                 VARCHAR(128) NOT NULL,
    endpoint             VARCHAR(128) NOT NULL UNIQUE,
    zone                 VARCHAR(64) NOT NULL DEFAULT 'AZ-Default',
    capability_tags_json TEXT NOT NULL DEFAULT '[]',
    max_slots            INTEGER NOT NULL DEFAULT 8 CHECK (max_slots >= 1),
    cpu_usage_pct        REAL NOT NULL DEFAULT 0.0,
    mem_usage_pct        REAL NOT NULL DEFAULT 0.0,
    disk_total_mb        BIGINT NOT NULL DEFAULT 102400,
    disk_used_mb         BIGINT NOT NULL DEFAULT 0,
    admin_status         VARCHAR(16) NOT NULL DEFAULT 'ONLINE',
    health_status        VARCHAR(16) NOT NULL DEFAULT 'HEALTHY',
    last_report_seq      BIGINT NOT NULL DEFAULT 0,
    last_heartbeat_at    TIMESTAMP NULL,
    created_at           TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE work_tasks (
    task_id            VARCHAR(32) PRIMARY KEY,
    name               VARCHAR(128) NOT NULL,
    owner_group        VARCHAR(64) NOT NULL DEFAULT 'default',
    session_mode       VARCHAR(24) NOT NULL DEFAULT 'LONG_SESSION',
    priority           VARCHAR(8) NOT NULL DEFAULT 'P2',
    exec_type          VARCHAR(16) NOT NULL DEFAULT 'PROCESS',
    exec_command       VARCHAR(512) NOT NULL,
    env_config_json    TEXT NOT NULL DEFAULT '{}',
    git_repo_url       VARCHAR(256) NOT NULL,
    git_base_ref       VARCHAR(128) NOT NULL DEFAULT 'main',
    required_slots     INTEGER NOT NULL DEFAULT 1 CHECK (required_slots >= 1),
    disk_quota_mb      INTEGER NOT NULL DEFAULT 10240 CHECK (disk_quota_mb >= 128),
    affinity_tags_json TEXT NOT NULL DEFAULT '[]',
    status             VARCHAR(24) NOT NULL DEFAULT 'PENDING',
    progress_pct       INTEGER NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    assigned_node_id   VARCHAR(32) NULL REFERENCES worker_nodes(node_id),
    current_epoch      BIGINT NOT NULL DEFAULT 0,
    instance_token     VARCHAR(64) NULL,
    head_state_id      VARCHAR(36) NULL,
    last_error         VARCHAR(512) NULL,
    version            BIGINT NOT NULL DEFAULT 1,
    created_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at       TIMESTAMP NULL
);

CREATE INDEX idx_tasks_status_priority ON work_tasks(status, priority);
CREATE INDEX idx_tasks_assigned_node ON work_tasks(assigned_node_id);

CREATE TABLE authoritative_task_states (
    state_id             VARCHAR(36) PRIMARY KEY,
    task_id              VARCHAR(32) NOT NULL REFERENCES work_tasks(task_id) ON DELETE CASCADE,
    parent_state_id      VARCHAR(36) NULL,
    epoch                BIGINT NOT NULL,
    state_seq            BIGINT NOT NULL,
    git_branch           VARCHAR(128) NOT NULL,
    git_commit_sha       CHAR(40) NOT NULL,
    stage_name           VARCHAR(64) NOT NULL,
    progress_pct         INTEGER NOT NULL CHECK (progress_pct BETWEEN 0 AND 100),
    session_cursor_json  TEXT NOT NULL DEFAULT '{}',
    workspace_stats_json TEXT NOT NULL DEFAULT '{}',
    committed_by_node    VARCHAR(32) NULL,
    commit_reason        VARCHAR(64) NOT NULL,
    committed_at         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (task_id, epoch, state_seq)
);

CREATE INDEX idx_auth_states_task_time ON authoritative_task_states(task_id, committed_at DESC);

CREATE TABLE migration_orders (
    order_id        VARCHAR(32) PRIMARY KEY,
    task_id         VARCHAR(32) NOT NULL REFERENCES work_tasks(task_id) ON DELETE CASCADE,
    action_type     VARCHAR(16) NOT NULL,
    migration_mode  VARCHAR(24) NOT NULL DEFAULT 'LIVE_CHECKPOINT',
    source_node_id  VARCHAR(32) NULL,
    target_node_id  VARCHAR(32) NULL,
    from_epoch      BIGINT NOT NULL,
    to_epoch        BIGINT NOT NULL,
    base_state_id   VARCHAR(36) NULL,
    final_state_id  VARCHAR(36) NULL,
    phase           VARCHAR(24) NOT NULL,
    operator        VARCHAR(64) NOT NULL DEFAULT 'admin',
    reason          VARCHAR(256) NOT NULL DEFAULT '',
    error_detail    VARCHAR(512) NULL,
    started_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at     TIMESTAMP NULL
);

CREATE UNIQUE INDEX uq_active_migration_per_task
    ON migration_orders(task_id)
    WHERE phase IN ('PRE_FETCHING', 'QUIESCING_SOURCE', 'ACTIVATING_TARGET');
```

## 4. Git 工作空间规范与权威状态提交协议

### 4.1 节点本地工作空间目录结构约定

`taskflow-agent` 中的 `GitWorkspaceModule` 为每个被派发的任务分配独立隔离目录 `/var/lib/taskflow/workspaces/{task_id}/epoch-{epoch}/`，内部结构规范如下：

* **`.taskflow/state.json`（必选受控文件）**：长会话进程与 `SessionSupervisorModule` 协同维护的结构化会话状态文件，纳入 Git 版本追踪。
* **`.taskflow/runtime.lock`（本地运行态锁，写入 `.gitignore`）**：记录当前宿主子进程 PID/容器 ID 与 `instance_token`，绝不提交至 Git。
* **`.gitignore`（过程文件分级过滤规则）**：明确忽略临时套接字、管道缓冲、可重建编译缓存目录（如 `target/`、`tmp_cache/`）与标准输出滚动日志，确保只有业务推进必需的中间产物文件进入 Git 提交树。
* **`artifacts/` 及业务子目录**：长会话各阶段产出的核心中间结果文件，随安全点增量提交至 Git 分支。

### 4.2 `.taskflow/state.json` 标准结构示例

```json
{
  "schema_version": "1.0",
  "task_id": "TSK-20261203-0001",
  "epoch": 2,
  "state_seq": 15,
  "stage_name": "stage_3_index_merge",
  "progress_pct": 68,
  "session_cursor": {
    "session_turn": 42,
    "processed_shard_id": 14,
    "stream_offset": 982041,
    "idempotency_key": "shard-14-batch-88"
  },
  "context_variables": {
    "active_model_profile": "v2-quantized",
    "accumulated_records": 1450000
  },
  "saved_at": "2026-12-03T04:10:00Z"
}
```

### 4.3 周期性安全点与节点受检停机提交流程

在长会话正常执行期间、进入 `SESSION_IDLE` 挂起时，或 `taskflow-agent` 触发 `modorch` 的 `Phase::Quiesce` 受检停机时，`SessionSupervisorModule` 协同 `GitWorkspaceModule` 按以下四步固化权威状态：

1. **一致性切面冻结**：任务子进程到达阶段边界或响应 `SIGUSR1` 检查点信号，暂停对受追踪目录的写入，原子重命名写入 `.taskflow/state.json`。
2. **本地增量提交**：`GitWorkspaceModule` 通过 `tokio::process::Command` 调用 `git add -A` 与 `git commit -m "safepoint: epoch={epoch} seq={seq} prog={pct}%"`（若工作区相对 `HEAD` 无变更则直接读取当前 `HEAD` SHA）。
3. **远端分支推送**：执行 `git push origin HEAD:refs/heads/task/{task_id}/epoch-{epoch}`，确保过程文件与状态文件已完整落盘至远端 Git 仓库。
4. **控制面原子确认**：调用控制面 `POST /internal/v1/tasks/{task_id}/states` 接口上报 `(epoch, state_seq, instance_token, git_commit_sha, session_cursor)`；控制面 `StateLedgerModule` 在该任务的专属动态车道内校验 `epoch == work_tasks.current_epoch` 后写入 `authoritative_task_states` 并更新 `work_tasks.head_state_id`。

## 5. 长会话 7 态状态机与跨节点迁移/恢复时序

### 5.1 任务生命周期 7 态跃迁矩阵

| 起始状态 | 目标状态 | 触发事件 | 核心校验条件与槽位/分支动作 |
| :--- | :--- | :--- | :--- |
| `PENDING` | `RUNNING` | 人工派发至在线节点 | 校验目标节点 `ONLINE + HEALTHY` 且空闲槽位与磁盘充足；`current_epoch` 置 `1`，扣减节点槽位，从 `git_base_ref` 切出 `epoch-1` 分支启动 |
| `RUNNING` | `SESSION_IDLE` | 长会话本轮执行完毕等待新指令 | 自动触发一次安全点 `git push` 并登记权威状态；保持节点挂载，前端标识“空闲推荐迁移窗口” |
| `SESSION_IDLE` | `RUNNING` | 收到新会话输入或继续指令 | 校验节点在线后直接唤醒会话进程继续推进 |
| `RUNNING` / `SESSION_IDLE` | `PAUSED` | 人工暂停，或节点被设为 `OFFLINE` | 向进程发送优雅停止信号，刷盘并推送最新 `git_commit_sha` 后终止进程 |
| `PAUSED` / `FAILED` | `RUNNING` | 人工点击原节点恢复/重试 | 校验原节点 `ONLINE + HEALTHY`；执行 `git reset --hard <head_commit_sha>` 与 `git clean -fd` 清除未提交脏文件后重启 |
| `RUNNING` / `SESSION_IDLE` / `PAUSED` / `FAILED` | `MIGRATING` | 人工发起跨节点迁移工单 | 校验无其他进行中迁移工单，校验目标节点 `ONLINE + HEALTHY` 且槽位与磁盘满足诉求 |
| `MIGRATING` | `RUNNING` / `PAUSED` | 目标节点完成新纪元分支检出激活 | 控制面递增 `current_epoch + 1`，更新 `assigned_node_id` 并释放源节点槽位；热迁移进入 `RUNNING`，温迁移进入 `PAUSED` |
| `RUNNING` | `COMPLETED` | 进度达 `100%` 且终态归档推送成功 | 登记 `FINAL_COMPLETE` 权威状态，释放所在节点并发槽位，通过 `TaskScheduler` 注册本地目录延迟回收任务 |
| `RUNNING` | `FAILED` | 进程异常退出且超过本地重试次数 | 记录错误摘要至 `last_error`，保留最后一次已确认的 `head_state_id` 供原地重试或跨节点迁移恢复 |

### 5.2 四阶段低停顿跨节点迁移流程

由控制面 `MigrationOrchestratorModule` 在 `modorch-scheduler` 的受管异步任务（`TaskScheduler`）中驱动执行：

1. **阶段 1：预检锁槽与后台在线预拉取（`PRE_FETCHING`）**
   * 控制面校验目标节点 `Node B` 满足槽位与磁盘要求，在 `migration_orders` 中创建工单预留目标节点槽位。
   * **此时源节点 `Node A` 上的长会话保持正常运行，业务零中断**。
   * 控制面调用 `Node B` 的 `POST /agent/v1/workspaces/prefetch`，提前执行 `git fetch --filter=blob:none origin refs/heads/task/{id}/epoch-{N}` 将存量历史对象预热至 `Node B` 本地缓存。
2. **阶段 2：源节点停机冻结与增量推送（`QUIESCING_SOURCE`）**
   * **常规在线迁移路径**：`Node B` 预拉取完成后，控制面将任务置为 `MIGRATING`，调用源节点 `Node A` 的 `POST /agent/v1/tasks/quiesce` 优雅冻结会话、刷写 `.taskflow/state.json`、执行增量 `git commit & push`（仅上传阶段 1 期间新产生的差异文件），向控制面登记最终权威状态 `S_final` 后销毁旧进程。
   * **源节点失联强制接管路径**：若源节点 `health_status == UNREACHABLE`（如宿主机断电），编排器自动跳过源节点通知，直接锁定控制面已确认的最新 `head_state_id` 作为恢复锚点 `S_final`。
3. **阶段 3：纪元切换与目标节点检出激活（`ACTIVATING_TARGET`）**
   * 控制面通过 `StateLedgerModule` 在单事务内完成所有权交接：`current_epoch = N + 1`、生成新 `instance_token`、`assigned_node_id = Node B`。
   * 控制面调用 `Node B` 的 `POST /agent/v1/tasks/activate`：
     * **热迁移（`LIVE_CHECKPOINT`）**：增量拉取 `S_final.git_commit_sha`，切出新分支 `task/{id}/epoch-{N+1}`，读取 `.taskflow/state.json` 注入恢复游标并启动子进程。
     * **温迁移（`WARM_PAUSE`）**：完成新纪元分支检出与工作目录准备，但不拉起进程，任务状态置为 `PAUSED`。
     * **冷重启（`COLD_RESTART`）**：从 `git_base_ref` 切出干净的 `task/{id}/epoch-{N+1}` 分支，将进度重置为 `0%` 重新启动。
4. **阶段 4：首帧心跳闭环与源端延迟回收（`SUCCEEDED`）**
   * `Node B` 的 `HeartbeatInitiator` 携带新 `instance_token` 上报首次正常心跳后，控制面将工单标记为 `SUCCEEDED`，释放源节点槽位，并向在线源节点下发 `POST /agent/v1/workspaces/gc`（默认延迟 `30` 分钟后物理删除旧目录）。

### 5.3 迁移各阶段异常回滚保护矩阵

| 故障发生阶段 | 典型故障场景 | 权威状态是否变更 | 确定性回滚与兜底机制 |
| :--- | :--- | :--- | :--- |
| **`PRE_FETCHING`** | 目标节点拉取 Git 仓库超时、鉴权失败或磁盘空间不足 | 未变更（源节点仍在运行） | 工单置为 `FAILED` 并释放目标节点预留槽位；**源节点任务不受任何影响继续执行** |
| **`QUIESCING_SOURCE`** | 源节点进程卡死未能在超时窗口（如 30s）内完成增量 `git push` | 未推进新纪元 | 默认中止迁移（工单置为 `ROLLED_BACK`），恢复源节点运行；若操作员勾选“强制接管”，则放弃未推送内存增量，直接按已有最新 `head_state_id` 进入阶段 3 |
| **`ACTIVATING_TARGET`** | 纪元已切换至目标节点，但目标节点容器/运行环境缺失导致启动报错 | 已安全保存在 `S_final` | 因 `S_final` 已完整推送至远端 Git 仓库，控制面将工单标为 `FAILED`、任务置为 **`PAUSED`（零数据丢失）**，操作员可立即重新指定另一健康节点派发 |

## 6. 接口契约设计（前端 API 与节点 Agent 双向协议）

### 6.1 前端工作台 ↔ 控制面（`ControlHttpInitiator` / `axum`）RESTful API 清单

| 业务域 | HTTP 方法与路径 | 功能说明 | 关键并发与围栏机制 |
| :--- | :--- | :--- | :--- |
| **监控总览** | `GET /api/v1/overview` | 查询全局任务状态统计、节点在线率、槽位与磁盘水位及 `modorch` 运行健康度 | 只读聚合查询 |
| **节点管理** | `GET /api/v1/nodes` | 获取全部计算/服务执行节点列表及实时负载指标 | 只读查询 |
| **节点管理** | `POST /api/v1/nodes` | 手动注册新执行节点或更新节点配额标签 | 按 `endpoint` 唯一性校验 |
| **节点管理** | `PATCH /api/v1/nodes/{node_id}` | 切换节点运维状态（`ONLINE` / `DRAINING` / `OFFLINE`）或调整最大槽位 | 路由至 `node-registry` 分片车道，校验 `max_slots >= used_slots` |
| **任务管理** | `GET /api/v1/tasks` | 支持按状态、优先级、挂载节点、关键词检索任务列表 | 只读查询 |
| **任务管理** | `POST /api/v1/tasks` | 创建长会话/批处理任务（支持放入待调度池或直接指定在线节点） | 客户端请求幂等键 `X-Request-Id` |
| **任务管理** | `GET /api/v1/tasks/{task_id}/states` | 查询指定任务的权威状态演进历史链（含每次 `git_commit_sha` 与游标） | 只读查询 |
| **任务控制** | `POST /api/v1/tasks/{task_id}/actions` | 执行手动启停动作：`START` / `PAUSE` / `RESUME` / `RETRY` | 路由至 `state-ledger` 的 `LaneKey(task_id)` 串行车道 + 乐观锁 `version` |
| **调度迁移** | `POST /api/v1/tasks/{task_id}/migrate` | 发起手动派发、跨节点迁移（热/温/冷）或解绑回退待调度池 | 单任务唯一活跃工单互斥索引 + 目标节点槽位/磁盘预检 |
| **迁移审计** | `GET /api/v1/migrations` | 查询迁移工单列表、当前所处四阶段子状态与历史审计日志 | 只读查询 |

### 6.2 控制面 ↔ 执行节点（`taskflow-agent`）双向通信契约

#### 6.2.1 节点上报控制面接口（`HeartbeatInitiator` → `ControlHttpInitiator`）

1. **周期心跳与运行态批量上报：`POST /internal/v1/nodes/{node_id}/heartbeat`**

```json
{
  "report_seq": 10482,
  "cpu_usage_pct": 62.5,
  "mem_usage_pct": 68.0,
  "disk_total_mb": 204800,
  "disk_used_mb": 84320,
  "running_tasks": [
    {
      "task_id": "TSK-20261203-0001",
      "epoch": 2,
      "instance_token": "tok_9f8a7b6c5d",
      "process_state": "RUNNING",
      "local_head_sha": "7d9e3f1a8c2b4e6d0f1a2b3c4d5e6f7a8b9c0d1e"
    }
  ]
}
```

* **控制面脑裂围栏响应**：若发现上报列表中某任务的 `epoch < current_epoch` 或 `instance_token` 已失效，控制面在响应体的 `fencing_kill_list` 中返回该 `task_id`；节点 `HeartbeatInitiator` 收到后立即向进程内 `EventHub` 发布 `Topic("task.fenced")`，由 `SessionSupervisorModule` 终止本地残留僵尸进程。

2. **安全点权威状态登记：`POST /internal/v1/tasks/{task_id}/states`**

```json
{
  "epoch": 2,
  "state_seq": 15,
  "instance_token": "tok_9f8a7b6c5d",
  "git_branch": "task/TSK-20261203-0001/epoch-2",
  "git_commit_sha": "7d9e3f1a8c2b4e6d0f1a2b3c4d5e6f7a8b9c0d1e",
  "stage_name": "stage_3_index_merge",
  "progress_pct": 68,
  "session_cursor": {
    "session_turn": 42,
    "processed_shard_id": 14
  },
  "commit_reason": "PERIODIC_SAFEPOINT"
}
```

#### 6.2.2 控制面下发节点指令接口（`MigrationOrchestratorModule` → `AgentRpcInitiator`）

| 指令接口路径 | 对应迁移/控制动作 | 请求关键参数 | 节点 `modorch` 组件协同动作 |
| :--- | :--- | :--- | :--- |
| `POST /agent/v1/workspaces/prefetch` | 迁移阶段 1 预拉取 | `task_id`, `git_repo_url`, `source_branch`, `target_sha`, `scoped_git_token` | `GitWorkspaceModule` 在 `TaskScheduler` 中启动非阻塞 `git fetch` |
| `POST /agent/v1/tasks/quiesce` | 迁移阶段 2 冻结推送 | `task_id`, `epoch`, `instance_token`, `timeout_sec` | `SessionSupervisorModule` 冻结子进程并触发 `GitWorkspaceModule` 完成增量推送，返回 `final_commit_sha` |
| `POST /agent/v1/tasks/activate` | 首次派发或迁移阶段 3 激活 | `task_id`, `new_epoch`, `instance_token`, `checkout_sha`, `mode`, `runtime_spec` | `GitWorkspaceModule` 切出 `epoch-{new_epoch}` 分支，`SessionSupervisorModule` 拉起子进程或保持 `PAUSED` |
| `POST /agent/v1/workspaces/gc` | 迁移闭环后源端回收 | `task_id`, `obsolete_epoch`, `retain_secs` | `GitWorkspaceModule` 在 `TaskScheduler` 注册一次性延迟定时器，到期物理清理旧目录 |

### 6.3 标准业务错误码定义

| 错误码 | HTTP 状态码 | 触发场景与前端处置提示 |
| :--- | :--- | :--- |
| `ERR_EPOCH_FENCED` | `409 Conflict` | 节点携带旧 `epoch` 或失效 `instance_token` 提交状态，触发脑裂保护拒绝 |
| `ERR_MIGRATION_IN_PROGRESS` | `409 Conflict` | 当前任务已有进行中的迁移工单，工作台提示等待当前工单完成 |
| `ERR_NODE_NOT_SCHEDULABLE` | `400 Bad Request` | 目标节点处于 `DRAINING`、`OFFLINE` 或 `UNREACHABLE` 状态，禁止迁入 |
| `ERR_INSUFFICIENT_SLOTS` | `400 Bad Request` | 目标节点剩余并发槽位不足以承载该任务的 `required_slots` |
| `ERR_INSUFFICIENT_DISK` | `400 Bad Request` | 目标节点工作区剩余磁盘空间低于任务 `disk_quota_mb` 安全水位 |
| `ERR_GIT_SYNC_FAILED` | `502 Bad Gateway` | 节点 `GitWorkspaceModule` 访问远端 Git 仓库拉取或推送失败，附带 Git stderr 摘要 |

## 7. 统一工作台前端交互与视图设计

前端工作台保持独立 SPA 工程，围绕运维与研发人员的日常受控调度动线划分为四大核心视图：

* **监控总览视图（Overview Dashboard）**：顶部展示纳管总任务数、运行中/迁移中计数、待调度与异常阻塞计数、在线节点与并发槽位占用率；中部配置“各节点槽位与磁盘水位堆叠柱状图”与“任务 7 态分布环形图”；显著提示处于 `DRAINING` 维护节点上的存量任务及处于 `SESSION_IDLE` 最佳迁移窗口的长会话任务。
* **任务进展管理视图（Kanban & Table Dual View）**：支持按状态、优先级、挂载节点及关键词实时过滤；看板与表格内直观呈现任务当前 `epoch`、最新权威 `git_commit_sha`（短哈希徽章）、阶段名称与进度条，提供一键启停、查看权威状态历史链与发起跨节点迁移入口。
* **节点拓扑与可视化迁移视图（Topology & Drag-and-Drop）**：上方设“待调度任务池”，下方按节点卡片展示 `admin_status` / `health_status` 双状态徽章、槽位/CPU/内存/磁盘四维进度条及挂载任务卡片。支持直接将任务卡片拖拽至目标在线节点触发热迁移，或在迁移预检弹窗中对比候选节点的标签匹配度与空闲资源，手动选定迁移模式（热迁移 / 温迁移 / 冷重启）。
* **迁移工单与权威状态审计视图（Audit & Snapshots）**：完整展示每张迁移工单的四阶段执行轨迹、耗时、前后 `epoch` 变化与锁定的 `git_commit_sha`，支持导出 JSON/CSV 运维报表。

## 8. 进程装配启动、安全治理与二期自动调度扩展

### 8.1 基于 `ApplicationBuilder` 的显式装配与优雅停机流程

`bins/taskflow-control/src/main.rs` 与 `bins/taskflow-agent/src/main.rs` 遵循 [modorch-rs 应用装配规范](https://github.com/muidea/modorch-rs/blob/master/crates/modorch-runtime/src/lib.rs)：

1. **进程入口与配置加载**：`main` 初始化 `tokio` 多线程 Runtime 与 `tracing_subscriber`，通过 `toml` 解析 `control.toml`（包含监听端口、数据库连接串、组件队列容量及启用的组件列表）。
2. **工厂注册与 DAG 校验**：调用 `Application::builder("taskflow-control")` 注册 `StorageFactory`、`NodeRegistryFactory`、`StateLedgerFactory`、`MigrationOrchestratorFactory`、`AutoSchedulerFactory`（一期配置不勾选启用）及 `ControlHttpInitiatorFactory`，设置 `max_tasks`、`max_timers` 与消息限额后构建 `Application`（编译后启动即自动执行 DAG 依赖闭环校验）。
3. **信号监听与受检停机**：获取 `ApplicationHandle` 后监听 `tokio::signal::ctrl_c()` 与 `SIGTERM`；收到退出信号时调用带超时配置的受检停机流程（`ShutdownOptions`），依次驱动 `BeginShutdown`（`ControlHttpInitiator` 停止新请求接入）→ `Quiesce` & `Drain`（各业务 `Module` 刷盘在途事务与安全点）→ `Teardown`（`StorageModule` 关闭数据库连接池），并输出 `ShutdownReceipt` 与 `DrainMetrics` 审计日志。

### 8.2 Git 凭据安全与二期自动化调度模块（`AutoSchedulerModule`）无缝接入

* **短期受限 Git 凭据下发**：`taskflow-agent` 不持久化全局高权限 Git 私钥；控制面在调用 `prefetch` / `activate` 指令时动态注入仅对该任务仓库具备读写权限的短期访问令牌（Scoped Token），任务迁出后自动失效。
* **二期自动化调度零侵入启用**：得益于 [modorch-core 的显式装配与 EventHub 解耦能力](https://github.com/muidea/modorch-rs/blob/master/crates/modorch-core/src/lib.rs)，二期开发 `AutoSchedulerModule` 时无需改动一期任何表结构或 `MigrationOrchestratorModule` 代码——仅需在 `control.toml` 的启用组件列表中加入 `"auto-scheduler"`，该模块即通过 `EventHub` 订阅 `Topic("task.pending")` 与 `Topic("node.health.changed")`，按策略计算最优目标节点并向 `Topic("migration.execute")` 投递标准迁移请求，直接复用一期全部预检、Git Pre-Fetch 与纪元围栏机制。