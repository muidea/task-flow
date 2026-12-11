# TaskFlow v2.1 增量详细设计说明书：工作区三目录分层、中间数据 Git 托管与在线编辑分派收口方案

**文档性质**：专项增量详细设计说明书（归档路径：`docs/design_v2.1_process_data_and_file_workspace.md`）  
**基线参考**：基于《TaskFlow 统一任务进展管理与跨计算节点调度迁移系统详细设计说明书》（[`docs/taskflow_system_design.md`](./taskflow_system_design.md)）、[`docs/design_v2_0_workspace_task_management.md`](./design_v2_0_workspace_task_management.md) 及 `muidea/task-flow`（`v0.2.0-rc.24`）增量演进  
**当前状态**：已实现并演进交付至 `v0.2.0-rc.49`（`master` @ `a413143`；下文保留 v2.1 初版设计规格）

---

## 1. 需求背景、收口原则与核心边界

### 1.1 场景与问题剖析

在软件产品研发等典型长周期 Workspace 场景中，单工作区产生的文件按生命周期与体积特征天然分化为三类（当前 `v0.2.0-rc.24` 仅有单一 `git_source` 与节点单一 `workspace_root`，导致重型过程文件与轻量权威上下文混杂）：

1. **工作目录（Workspace Dir）**：存放项目需求目标、架构/详细设计、需要正式归档的交付文档与产品包交付物（`artifacts/`），以及持续管理的相关上下文与计划（`.taskflow/`）。要求**权威一致、支持在节点间快速迁移、支持在控制台统一在线编辑并分派更新到节点**。
2. **临时目录（Temp / Scratch Dir）**：存放执行规程中的各类临时数据（`tmp/` 与 `.scratch` 瞬态目录）。**不涉及跨节点迁移**。
3. **中间数据目录（Process Data Dir，新需求）**：存放研发过程中生成的各类原始代码、编译构建产物、测试与验证记录等。特征是**文件数量多、磁盘占用大**：
   - 不应直接放在工作目录根目录下（避免拖慢内置 Git 同步、引发 `WorkspaceSanitizer` 误清除或污染交付基线）；
   - 需要根据 Workspace 当前所在工作节点的磁盘资源情况，由节点择优选择合适的外部存储目录；
   - 跨节点迁移时**不通过工作目录快照搬运，而是通过独立的远程 Git 仓库进行数据恢复**；
   - 在控制台「工作区文件浏览」中保持**严格只读**，并通过逐级展开加载避免海量文件打爆接口与前端内存。

### 1.2 已对齐的六项核心收口原则

| 序号 | 收口原则 | 核心约束 |
| :--- | :--- | :--- |
| **P1** | **三目录严格解耦** | 工作目录、临时目录、中间数据目录职责、物理路径与同步机制完全隔离；严禁通过软链接将中间数据目录挂载进工作目录根目录 |
| **P2** | **节点候选存储池择优选盘** | Agent 通过 `data_roots` 候选池声明可用大容量挂载路径，激活 Workspace 时按优先级与剩余空间自动选择并固化本地绑定路径 |
| **P3** | **中间数据独立远程 Git 恢复** | 中间数据目录使用独立的远程 Git 仓库与分支策略；工作目录迁移前先冻结并推送中间数据仓库锚点 SHA，目标节点按精确 SHA 恢复 |
| **P4** | **目录树统一逐级展开懒加载** | 工作目录与中间数据目录共用统一的按层懒加载树协议（单层 `dir` + `limit/offset`），废除 5000 条全量递归扫描与“全部展开”操作 |
| **P5** | **中间数据在 Web 端严格只读** | 对 `scope=data` 仅提供逐级浏览、文本/日志 Head/Tail 预览、图片预览、文件下载与 Git 状态摘要（及可选手动推送触发），不开放任何在线修改或上传 |
| **P6** | **工作目录统一在线编辑与分派更新** | 对 `scope=workspace` 的非系统受保护区域开放统一在线编辑（新增/修改/上传/重命名/删除），以 Control 内置 Git 为权威源提交并安全分派更新到节点 |

---

## 2. 工作区三目录分层模型与运行时注入契约

### 2.1 三目录全景对比表

| 维度 | 工作目录（Workspace Dir） | 临时目录（Temp / Scratch Dir） | 中间数据目录（Process Data Dir） |
| :--- | :--- | :--- | :--- |
| **业务内容** | 需求文档、设计文档、正式交付物（`artifacts/`）、工作区上下文（`.taskflow/`） | 过程临时日志、缓存（`tmp/`）；单次 Item 瞬态沙箱（`.scratch`） | 研发原始代码、测试用例、验证记录、构建过程输出 |
| **物理路径** | `<workspace_root>/workspaces/<work_dir>`（或 `<workspace_root>/...` 现有解析路径） | `<ws_dir>/tmp` + `<scratch_root>/runs/<ws_id>/<item_id>/attempt-<n>` | `<selected_data_root>/<work_dir>`（位于工作目录之外的数据盘） |
| **Git 归属** | `Workspace.git_source`（通常为 `BUILTIN_MANAGED`） | 不纳入任何 Git | `Workspace.process_data_store`（独立远程 Git 仓库） |
| **跨节点迁移方式** | 随 Workspace 迁移（Quiesce -> Sanitize -> Push -> Target Checkout） | **不迁移**（目标节点重建空 `tmp/`；`.scratch` 退出即销毁） | **通过自身远程 Git 恢复**（记录分支与 Commit SHA，目标节点 Fetch/Clone + Checkout） |
| **受 `RetentionPolicy` 影响** | 是（继续由 `WorkspaceSanitizer` 按策略净化） | 是（`tmp/` 排除出提交，`.scratch` 进程退出即清理） | **否**（完全由该仓自身 `.gitignore` 与 Git 规则管理） |
| **Web 控制台读写权限** | **统一在线编辑 + 分派更新**（受保护区 `.taskflow/`、`tmp/`、`.git/` 除外） | `tmp/` 仅在线节点时只读预览/下载 | **严格只读**（浏览、预览、下载、可选触发远端同步） |
| **注入环境变量** | `TASKFLOW_WORKSPACE_DIR`、`TASKFLOW_ARTIFACTS_DIR`、`TASKFLOW_CONTEXT_FILE` | `TASKFLOW_TMP_DIR`、`TASKFLOW_SCRATCH_DIR` | `TASKFLOW_DATA_DIR`、`TASKFLOW_DATA_REPO_URL`、`TASKFLOW_DATA_BRANCH` |

### 2.2 进程环境变量与上下文注入契约

基于 `crates/taskflow-agent-mods/src/session_supervisor.rs` 当前实现：
- 目前 `PTY_CONSOLE` / `STRUCTURED_IPC` 进程已注入 `TASKFLOW_WORKSPACE_ID`、`TASKFLOW_TASK_ID`、`TASKFLOW_ITEM_ID`、`TASKFLOW_EPOCH`、`TASKFLOW_WORKSPACE_DIR`、`TASKFLOW_TMP_DIR`、`TASKFLOW_ARTIFACTS_DIR`、`TASKFLOW_CONTEXT_FILE`、`TASKFLOW_SCRATCH_DIR`、`TASKFLOW_OUTCOME_PATCH_FILE` 等环境变量；
- 目前 `ACP_AGENT` 会话（`session_supervisor.rs` L3882-L3887）仅注入了 `TASKFLOW_WORKSPACE_ID`、`TASKFLOW_WORKSPACE_DIR`、`TASKFLOW_SESSION_KEY`，**需在本次演进中同步补齐**。

调整后，**`PTY_CONSOLE`、`STRUCTURED_IPC`、`ACP_AGENT` 三类执行驱动统一注入以下路径环境变量**：

1. 固定三目录基础变量（始终注入）：
   - `TASKFLOW_WORKSPACE_DIR`：工作目录绝对路径（进程默认 `cwd` 保持为工作目录，不改变既有契约）
   - `TASKFLOW_ARTIFACTS_DIR`：`<ws_dir>/artifacts`
   - `TASKFLOW_TMP_DIR`：`<ws_dir>/tmp`
   - `TASKFLOW_SCRATCH_DIR`（Item 级进程注入）：Attempt 瞬态目录
2. 中间数据目录变量（当 `process_data_store.enabled == true` 且节点已解析出绑定路径时注入）：
   - `TASKFLOW_DATA_DIR`：节点选定的中间数据目录绝对路径
   - `TASKFLOW_DATA_REPO_URL`：中间数据仓远程地址（已去除任何内嵌敏感凭据的展示 URL）
   - `TASKFLOW_DATA_BRANCH`：当前工作分支名
3. **`.taskflow/context.json` 与 ACP 首轮引导提示**：
   - `.taskflow/context.json` 仅持久化跨节点不变量锚点：`data_repo_url`、`data_repo_branch`、`data_repo_head_sha`（**严禁把节点本地绝对路径 `TASKFLOW_DATA_DIR` 或 Git 凭据写入入库的 `.taskflow/context.json`**）。
   - ACP 会话启动时由 Agent 在首轮引导说明（Bootstrap Context）中动态附带本节点实际 `TASKFLOW_DATA_DIR` 与职责分工，明确引导 Agent 将源码与验证输出写入 `$TASKFLOW_DATA_DIR`，将临时文件写入 `$TASKFLOW_TMP_DIR`，将需求/设计/最终产物归档到 `$TASKFLOW_WORKSPACE_DIR` 与 `$TASKFLOW_ARTIFACTS_DIR`。

---

## 3. 节点侧存储目录选择策略（Node Storage Placement）

### 3.1 Agent 候选存储池配置（`data_roots`）

目前 Agent 在 `crates/taskflow-agent-mods/src/git_workspace.rs` 的 `GitWorkspaceConfig` 仅配置 `workspace_root` 与 `scratch_root`。新增多候选存储池配置 `data_roots`（支持配置在 `agent.toml` 或通过环境变量 `TASKFLOW_DATA_ROOTS` 传入）：

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataRootConfig {
    /// 候选根目录路径（如 /data1/taskflow-data 或 D:\taskflow-data）
    pub path: String,
    /// 调度选盘优先级，数值越小越优先（默认 100）
    #[serde(default = "default_data_root_priority")]
    pub priority: u32,
    /// 存储标签（如 ["nvme", "ssd", "large"]），用于匹配工作区存储偏好
    #[serde(default)]
    pub tags: Vec<String>,
    /// 最低保留空闲水位（MB，默认 2048）；低于该水位时不接受新工作区分配
    #[serde(default = "default_min_free_mb")]
    pub min_free_mb: u64,
}
```

**为什么坚持「候选池配置 + 实时容量择优」而非全盘无白名单扫描**：
- Linux/Windows 宿主机的普通磁盘挂载点常存在只读分区、系统保留分区、跨用户权限受限目录或无持久化保障的网络挂载。由运维/节点配置声明合法且可写的 `data_roots` 候选池，再结合已有 `sysinfo` / `HostInfo.disks` 探测机制实时采集各路径所在分区的 `total_mb` / `available_mb` 与可写性检查，兼具自动化与生产安全性。
- **零破坏向后兼容**：若某节点未显式配置 `data_roots`，默认自动回退构造单一候选池 `<workspace_root>/.workdata`（优先级最低、水位按默认规则校验），保证老版本配置升级后无缝运行。

### 3.2 `HostInfo` 存储上报与调度准入

利用 `crates/taskflow-agent-mods/src/metrics.rs` 现有的磁盘分区采集能力，在 `HostInfo`（`crates/taskflow-proto/src/model.rs`）中增加 `data_roots: Vec<DataRootInfo>` 字段：

```rust
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct DataRootInfo {
    pub path: String,
    pub mount_point: String,
    pub total_mb: i64,
    pub available_mb: i64,
    pub writable: bool,
    #[serde(default)]
    pub priority: u32,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub active_workspace_count: u32,
}
```

调度器（`scheduler`）在为启用中间数据目录的 Workspace 选择目标节点时：
- 若 Workspace 指定了 `required_data_disk_mb`（或存储标签要求 `data_storage_tags`），过滤掉所有 `data_roots` 中均不满足 `available_mb >= max(min_free_mb, required_data_disk_mb)` 的节点；
- 对满足条件的节点正常参与槽位与亲和性评分。

### 3.3 节点内路径选择与稳定绑定机制

当 `Workspace` 需要在节点上初始化或激活中间数据目录时，Agent 执行以下确定性选盘与绑定逻辑：

1. **优先检查本地既有绑定**：在节点元数据目录（例如 `<workspace_root>/.meta/<workspace_id>.data_binding.json`）检查是否已记录有效绑定目录，且该目录真实存在、属于当前合法的 `data_roots` 之一。若存在且与目标 `work_dir` 一致，直接复用，避免重启或重复激活导致路径漂移、重复克隆。
2. **新分配择优算法**：若无本地绑定：
   - 过滤出 `writable == true` 且 `available_mb >= max(root.min_free_mb, spec.required_data_disk_mb)` 的候选 `data_roots`（若 Workspace 配置了存储标签，优先匹配标签命中的根目录）；
   - 按 `(priority 升序, available_mb 降序, path 字典序)` 选出最优根 `selected_root`；
   - 拼接物理路径 `<selected_root>/<work_dir>`（沿用已有的 `normalize_and_validate_work_dir` 防冲突规则，确保与全局唯一 `work_dir` 对齐）；
   - 写入本地绑定文件并创建目录，在 `ActivateWorkspaceResponse` 与定期心跳中回传 `active_data_dir` 供 Control 展示与排障。
3. **源节点回收（GC）联动**：
   - Workspace 迁移完成且过了保留窗口后，`GcWorkspaceRequest`（及 `GC` 清理逻辑）同步回收源节点上 `<selected_root>/<work_dir>` 中间数据目录（可支持通过节点级开关设置是否立即清理大体积中间目录，以更快释放数据盘空间）。

---

## 4. 领域模型与数据库演进设计

### 4.1 `taskflow-proto` 契约扩展（`model.rs` / `agent.rs` / `api.rs`）

所有新增字段均严格附带 `#[serde(default)]`，保持协议对既有数据的零破坏兼容。

#### （1）`crates/taskflow-proto/src/model.rs` 新增领域模型

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DataRepoSyncPolicy {
    /// 冻结/迁移时若有未提交变更，自动 commit 并推送到工作分支（推荐默认）
    #[default]
    AutoCommitPush,
    /// 要求工作区已自行提交，若存在未提交修改则阻断迁移或报错，仅推送已提交变更
    RequireCleanAndPush,
    /// 仅在目标节点按远程 Git 恢复，TaskFlow 不自动替用户 commit/push
    ManualPushOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ProcessDataStoreConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub git_repo_url: String,
    #[serde(default = "default_base_ref")]
    pub base_ref: String,
    /// 可选专属工作分支；为空时按规则自动派生，例如 taskflow/<work_dir>
    #[serde(default)]
    pub work_branch: Option<String>,
    /// 预留：凭据引用名（一期默认使用节点本机 SSH Key / Credential Helper）
    #[serde(default)]
    pub credential_ref: Option<String>,
    #[serde(default)]
    pub sync_policy: DataRepoSyncPolicy,
    /// 可选：浅克隆深度，加快大仓库跨节点恢复速度
    #[serde(default)]
    pub clone_depth: Option<u32>,
    /// 可选：中间数据目录预估所需最小空间（MB）
    #[serde(default)]
    pub required_disk_mb: u64,
    #[serde(default)]
    pub storage_tags: Vec<String>,
}
```

`Workspace` 结构体增量字段：
- `#[serde(default)] pub process_data_store: Option<ProcessDataStoreConfig>`
- `#[serde(default)] pub active_data_dir: Option<String>`（仅运行时有效，节点上报的物理路径，不参与上下文摘要计算）
- `#[serde(default)] pub data_repo_branch: Option<String>`
- `#[serde(default)] pub data_repo_head_sha: Option<String>`
- `#[serde(default)] pub data_repo_dirty: bool`
- `#[serde(default)] pub node_synced_commit_sha: Option<String>`（工作目录在当前绑定节点最近一次确认同步到位的工作区 `head_commit_sha`，用于驱动控制台「待分派更新」状态提示）

#### （2）`crates/taskflow-proto/src/agent.rs` 增量扩展

- **`WorkspaceRuntimeSpec`**：新增 `process_data_store: Option<ProcessDataStoreConfig>`、`expected_data_branch: Option<String>`、`expected_data_sha: Option<String>`。
- **`PrefetchWorkspaceRequest` / `PrefetchWorkspaceResponse`**：增加可选 `data_store: Option<ProcessDataStoreConfig>`、`target_data_branch: Option<String>`、`target_data_sha: Option<String>`，响应增加 `selected_data_root: Option<String>`、`fetched_data_sha: Option<String>`。
- **`QuiesceWorkspaceRequest` / `QuiesceWorkspaceResponse`**：请求透传 `process_data_store`；响应补充 `data_repo_branch: Option<String>`、`final_data_commit_sha: Option<String>`、`data_repo_auto_committed: bool`。
- **`ActivateWorkspaceResponse`**：补充 `active_data_dir: Option<String>`、`data_repo_branch: Option<String>`、`checked_out_data_sha: Option<String>`。
- **新增工作目录在线分派同步契约**：

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncWorkspaceFilesRequest {
    pub workspace_id: String,
    pub epoch: i64,
    pub instance_token: String,
    pub target_commit_sha: String,
    pub target_context_revision: i64,
    /// 本次受影响的工作目录相对路径列表，用于精准检测本地未提交冲突
    #[serde(default)]
    pub changed_paths: Vec<String>,
    #[serde(default)]
    pub force_overwrite: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncWorkspaceFilesResponse {
    pub workspace_id: String,
    pub epoch: i64,
    pub synced_commit_sha: String,
    pub context_digest_sha256: String,
    #[serde(default)]
    pub conflict_paths: Vec<String>,
}
```

### 4.2 数据库增量迁移（`0006_process_data_and_file_sync.sql`）

对照既有的 [`0001_init.sql`](../crates/taskflow-storage/migrations/0001_init.sql)、[`0004_workspace_work_dir.sql`](../crates/taskflow-storage/migrations/0004_workspace_work_dir.sql) 与 [`0005_acp_sessions.sql`](../crates/taskflow-storage/migrations/0005_acp_sessions.sql)，新增 `crates/taskflow-storage/migrations/0006_process_data_and_file_sync.sql`：

```sql
ALTER TABLE worker_nodes ADD COLUMN data_roots_json TEXT NOT NULL DEFAULT '[]';

ALTER TABLE workspaces ADD COLUMN process_data_store_json TEXT NULL;
ALTER TABLE workspaces ADD COLUMN active_data_dir TEXT NULL;
ALTER TABLE workspaces ADD COLUMN data_repo_branch VARCHAR(128) NULL;
ALTER TABLE workspaces ADD COLUMN data_repo_head_sha CHAR(40) NULL;
ALTER TABLE workspaces ADD COLUMN data_repo_dirty INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspaces ADD COLUMN node_synced_commit_sha CHAR(40) NULL;

ALTER TABLE authoritative_workspace_states ADD COLUMN data_repo_branch VARCHAR(128) NULL;
ALTER TABLE authoritative_workspace_states ADD COLUMN data_repo_commit_sha CHAR(40) NULL;

ALTER TABLE migration_orders ADD COLUMN sealed_data_branch VARCHAR(128) NULL;
ALTER TABLE migration_orders ADD COLUMN sealed_data_commit_sha CHAR(40) NULL;
```

---

## 5. 中间数据目录独立 Git 生命周期与跨节点迁移恢复闭环

### 5.1 仓库初始化、分支约定与凭据模型

1. **远程仓库与分支约定**：
   - 用户在创建或设置 Workspace 时启用中间数据目录并配置外部远程 Git URL（`git_repo_url`）及基线分支（`base_ref`，默认 `main`）。
   - 为避免多个并发或历史 Workspace 在同一个远程代码仓的 `main` 分支互相覆盖，若未显式指定 `work_branch`，默认使用 `taskflow/<work_dir>` 作为当前 Workspace 的独立开发与推送分支：
     - 目标分支在远程已存在时直接拉取并 `checkout`；
     - 目标分支在远程尚不存在（或远程仍是空仓库）时，基于 `base_ref`（空仓则创建首个初始提交或配置追踪分支）在本地初始化并绑定 `origin`。
2. **Git 凭据模型**：
   - **一期（默认，轻量稳妥）**：复用节点宿主机为 `taskflow-agent` 运行账号配置的 SSH Key（`~/.ssh`）或 Git Credential Helper（如 `.git-credentials` / GCM），**明文密钥绝不经 Control 数据库或 `.taskflow/context.json` 流转**。
   - **后续扩展（预留 `credential_ref`）**：保留 `credential_ref` 字段，未来按需由 Control 凭据中心签发短时 `GIT_ASKPASS` / `GIT_SSH_COMMAND` 临时注入单次 Git 命令环境。
3. **大文件与忽略治理**：
   - 中间数据仓的 `target/`、`node_modules/`、`.venv/`、`*.o`、大型编译中间物完全由该仓自身的 `.gitignore`（与可选 Git LFS）控制，与工作目录的 `WorkspaceSanitizer` 彻底隔离，互不干扰。

### 5.2 跨节点迁移时序（扩展四阶段状态机）

在 [`crates/taskflow-control-mods/src/migration_orchestrator.rs`](../crates/taskflow-control-mods/src/migration_orchestrator.rs) 现有四阶段迁移骨架上无缝嵌入中间数据同步：

```mermaid
sequenceDiagram
    autonumber
    participant Ctrl as taskflow-control (Orchestrator)
    participant Src as 源节点 Agent
    participant DataGit as 中间数据远程 Git
    participant WorkGit as 工作目录 Git (Builtin)
    participant Dst as 目标节点 Agent

    Ctrl->>Dst: PRE_FETCHING - PrefetchWorkspace(工作目录与中间数据仓)
    Dst->>Dst: 按 data_roots 选定最大可用空间目录
    par 并行预拉取
        Dst->>WorkGit: git fetch 工作目录分支
    and
        Dst->>DataGit: git clone 或 fetch 中间数据仓到选定数据盘
    end
    Dst-->>Ctrl: Prefetch 完成 (含选定存储根信息)

    Ctrl->>Src: QUIESCING_SOURCE - QuiesceWorkspace(epoch, token)
    Src->>Src: 停止活跃 TaskItem 进程并执行 quiesce_hook
    Src->>DataGit: 按 sync_policy 提交并推送到 work_branch，获得 data_commit_sha
    Src->>Src: 将 data_repo_branch 与 data_commit_sha 写入 .taskflow/context.json
    Src->>WorkGit: Sanitize 工作目录 -> Commit -> Push，获得 final_commit_sha
    Src-->>Ctrl: Quiesce 返回 (final_commit_sha + final_data_commit_sha)

    Ctrl->>Dst: ACTIVATING_TARGET - ActivateWorkspace(new_epoch, checkout_sha, expected_data_sha)
    Dst->>WorkGit: Checkout 工作目录精确 SHA 并重建空 tmp/
    Dst->>DataGit: Fetch 增量并 Checkout expected_data_sha 到选定 data_dir
    Dst->>Dst: 校验工作目录摘要与 data_dir HEAD SHA 一致性
    Dst-->>Ctrl: 激活成功 (含 active_data_dir)

    Ctrl->>Src: GC_SOURCE - 延迟清理源节点工作目录与 data_dir
```

### 5.3 源节点失联冷接管（`COLD_TAKEOVER`）与异常兜底

- **冷接管语义**：当源节点宕机或长期失联触发 `COLD_TAKEOVER` 时，无法向源节点下发 `QuiesceWorkspaceRequest`。目标节点按 `data_roots` 选盘后，从 `DataGit` 拉取最后一次成功记录的 `data_repo_head_sha`（若控制面记录为空则退化拉取远端 `work_branch` 最新提交）。
- **风险透明提示**：在 `migration_orders` 审计记录的 `reason` / 扩展告警及前端 Workspace 提示条中明确标注：“冷接管已从远程 Git 最近一次已推送提交恢复中间数据，源节点失联前尚未推送的本地修改可能未包含在内”。
- **减少丢失窗口的配套措施**：支持在每个 `TaskItem` 正常完成触发 Checkpoint 时，按 `sync_policy` 顺带执行一次中间数据目录轻量推送（并在界面提供「立即推送中间数据」手动按钮）。

---

## 6. 工作区文件浏览升级：统一逐级展开加载与双作用域隔离

结合当前 `files/tree` / `files/content` / `files/download`（[`crates/taskflow-proto/src/api.rs`](../crates/taskflow-proto/src/api.rs#L663-L807)、[`crates/taskflow-agent-mods/src/git_workspace.rs`](../crates/taskflow-agent-mods/src/git_workspace.rs#L1215-L1410)、[`crates/taskflow-control-mods/src/control_http.rs`](../crates/taskflow-control-mods/src/control_http.rs#L1573-L1930)）升级为**统一双作用域 + 逐级展开懒加载**架构。

### 6.1 统一单层列举接口（取代 5000 条全量递归）

1. **新增作用域枚举与目录区域**：
   - 请求新增 `scope: WorkspaceFileScope`（`workspace` 默认 | `data`）。
   - `WorkspaceFileZone` 新增 `ProcessData`（与现有 `Workspace`、`Artifacts`、`Tmp`、`System` 并列）。
2. **`GET /api/v1/workspaces/{ws_id}/files/tree` 查询参数升级**：
   - `scope`：`workspace`（默认） | `data`
   - `dir`：相对目录路径（`""` 或省略代表根层），严格经 `normalize_and_validate_workspace_file_path`（空路径特例允许为根）校验
   - `include_hidden`：`bool`（是否包含 `.` 开头隐藏项；`.git` 始终强制屏蔽）
   - `hide_ignored`：`bool`（默认 `true`，仅 `scope=data` 生效；依据仓库 `.gitignore` 规则或内置高频构建目录规则跳过，如 `target`、`node_modules`、`.venv`、`__pycache__`、`dist`）
   - `limit` / `offset`：单层分页参数（默认 `limit=200`，最大 `1000`），防止单目录下存在数万个验证截图或日志时拖垮渲染
   - `source`：`auto | live | git`（`scope=data` 下仅支持节点在线 `live` 模式）
3. **响应契约增强（`WorkspaceFileEntry` & `WorkspaceFileTreeResponse`）**：
   - `WorkspaceFileEntry` 新增 `has_children: Option<bool>`（Agent 对目录做一次轻量 `read_dir().next().is_some()` 探测，Control Git 快照通过前缀判断是否有子项，无需递归统计总数）；
   - `WorkspaceFileTreeResponse` 新增 `scope`、`dir`、`total_in_dir: Option<usize>`、`has_more: bool`、`next_offset: Option<usize>`，以及 `data_repo_summary: Option<DataRepoStatusSummary>`（`repo_url`、`branch`、`head_sha`、`dirty_count`、`disk_used_mb`、`active_data_dir`）。
4. **轻量后端搜索接口（替代前端全量内存过滤）**：
   - 新增 `GET /api/v1/workspaces/{ws_id}/files/search?scope=workspace|data&q=<keyword>&include_hidden=false&hide_ignored=true&limit=100`；
   - 在 Agent 在线时由节点跳过 `.git` 与忽略目录做受限深度/结果数的快速路径与文件名匹配（Control Git 快照模式下可基于 `list_files_at_commit` 结果做匹配）；前端点击搜索结果项直接自动展开祖先链并预览文件。

### 6.2 双根沙箱安全边界与离线语义

- **双根隔离沙箱**：Agent 侧改造 `resolve_safe_file_path(root_dir, rel_path)`，依据 `scope` 明确绑定物理根为 `ws_dir` 或节点绑定的 `data_dir`；所有操作继续保持禁止 `..`、`\` / 盘符穿越、禁止软链接追踪与 `.git` 目录访问。
- **不实时递归算目录体积**：`files/tree` 单层列表对目录固定返回 `size_bytes: 0`，杜绝因计算子目录大小而产生全盘扫盘 IO。
- **`scope=data` 离线 / 迁移中语义**：
  - Control BuiltinGit 不存中间数据源码，因此在节点离线、未调度或迁移中时，`scope=data` 不回退到 BuiltinGit 快照；
  - API 返回结构化的只读元信息响应（`can_live = false`，附带 `data_repo_summary`），前端在右侧内容区展示清晰的状态卡片：**中间数据仓库 URL、最近同步分支、最近 Commit SHA（支持一键复制）、以及当前节点不可直连的原因说明**。
- **自动刷新 IO 保护**：当用户在前端勾选「自动刷新」时，仅针对**当前已展开的目录集合（上限如最近展开的 10 个目录）+ 当前正在预览的文件**发请求刷新，绝不递归重扫。

---

## 7. 工作目录统一在线编辑与分派更新机制

### 7.1 读写权限与目录编辑边界矩阵

| 作用域与路径区域 | 在线查看 / 下载 | 在线新建 / 编辑 / 上传 / 删除 / 重命名 | 说明 |
| :--- | :--- | :--- | :--- |
| **`scope=data`（中间数据目录全部）** | 允许（节点在线时） | **严格禁止（全部只读）** | 源码与验证数据仅由工作节点进程及 Git 流程写入 |
| **`scope=workspace` -> `.git/`** | 禁止 | **严格禁止** | 内部 Git 元数据隔离区 |
| **`scope=workspace` -> `.taskflow/`** | 允许（开启显示隐藏文件） | **禁止通过文件管理器裸改** | 必须通过专用「上下文」配置入口变更，保障摘要一致性 |
| **`scope=workspace` -> `tmp/`** | 允许（节点在线时） | **禁止在线编辑与分派** | 本机临时文件不纳入权威仓库与跨节点同步 |
| **`scope=workspace` -> 其他目录与文件**（如根目录、`docs/`、`artifacts/`、配置脚本等） | 允许 | **允许统一在线编辑与分派更新** | 文本文件直接在线编辑保存，任意文档/制品可上传、重命名、删改 |

### 7.2 Control 权威提交 + 节点分派更新架构

所有工作目录在线编辑统一经 Control 收口写入 `BuiltinGit`，保证“**Control 永远保有最新权威基线 + 在线节点受控同步生效**”：

```mermaid
flowchart TD
    UI["Web 控制台文件浏览器 (工作目录 scope=workspace)"] -->|"1. 携带 base_sha256 / base_commit_sha 提交变更"| CtrlAPI["Control 在线编辑 API (写 BuiltinGit)"]
    CtrlAPI --> LockCheck{"2. 校验乐观锁 (base_commit / base_sha256)?"}
    LockCheck -- "不匹配" --> Conflict["返回 409 Conflict 与最新内容对比"]
    LockCheck -- "一致" --> Commit["3. BuiltinGit 提交新 Revision, 更新 head_commit_sha"]
    Commit --> StateCheck{"4. 判断 Workspace 当前状态?"}

    StateCheck -- "UNBOUND / OFFLINE" --> Pending["标记待分派 (head != node_synced), 下次上线或调度时自动拉取"]
    StateCheck -- "READY / PAUSED / IDLE" --> SyncRPC["5. 自动调用 Agent POST sync-files (epoch + token)"]
    StateCheck -- "RUNNING" --> RunningWait["标记待分派, 前端提示任务运行中: 可等待空闲分派或手动热更新"]
    StateCheck -- "MIGRATING" --> RejectEdit["迁移窗口禁止编辑/分派 (409)"]

    SyncRPC --> AgentCheck{"Agent 校验 epoch 与修改文件本地冲突?"}
    AgentCheck -- "本地无冲突" --> AtomicApply["原子拉取并更新目标文件, 保留 tmp/ 与 data_dir, 更新 node_synced_commit_sha"]
    AgentCheck -- "本地文件已被运行任务改动" --> NodeConflict["返回 409 冲突路径列表, 由管理员决定强制覆盖或放弃"]
```

### 7.3 Control 与 Agent 新增写/分派接口契约

#### （1）Control 在线编辑与分派接口（仅支持 `git_source = BUILTIN_MANAGED`）

| HTTP 方法与路径 | 用途 | 关键请求体 / 校验规则 |
| :--- | :--- | :--- |
| `PUT /api/v1/workspaces/{ws_id}/files/content` | 在线新建或更新单个文本文件 | `{ path, content, base_sha256?, base_commit_sha?, message?, auto_dispatch: bool }`；`base_sha256` 用于覆盖已有文件时的乐观锁校验 |
| `POST /api/v1/workspaces/{ws_id}/files/batch` | 批量上传文件 / 原子多文件变更提交 | 支持 `multipart/form-data` 或结构化操作集（多文件 upserts + deletes），一次提交生成一个原子 Commit |
| `POST /api/v1/workspaces/{ws_id}/files/mkdir` | 新建目录（通过 `.gitkeep` 占位） | `{ path, auto_dispatch }`；校验不可建在 `.git/`、`.taskflow/`、`tmp/` 下 |
| `POST /api/v1/workspaces/{ws_id}/files/rename` | 文件或目录重命名 / 移动 | `{ from_path, to_path, base_commit_sha?, auto_dispatch }`；双方路径均须在可编辑区内 |
| `DELETE /api/v1/workspaces/{ws_id}/files` | 删除文件或子目录 | `?path=...&recursive=false&base_commit_sha=...&auto_dispatch=true` |
| `POST /api/v1/workspaces/{ws_id}/files/dispatch` | 手动将 Control 待分派版本推送到绑定节点 | `{ force_overwrite: false }`；显式调用 `Agent sync-files` 消除 `head_commit_sha != node_synced_commit_sha` 差异 |

> **说明**：原有的 `POST /api/v1/workspaces/{ws_id}/context/files`（[`state_ledger.rs`](../crates/taskflow-control-mods/src/state_ledger.rs#L303-L390) 中 `CONTROL_WORKSPACES_CONTEXT_MUTATE`）可复用到统一编辑引擎底层（移除“仅限 `UNBOUND` 上传 `docs/*.md`”的窄限制，改为走统一的权限边界校验 + 按状态自动/待分派同步），同时保留旧端点别名以确保 API 向后兼容。  
> 若 Workspace 的主工作目录本身绑定为 `EXTERNAL` 外部 Git（而非 `BUILTIN_MANAGED`），则在线编辑接口明确返回 `400` 提示“外部托管工作目录暂不支持直接在线提交”，维持既有原则。

#### （2）不同 Workspace 状态下的分派行为矩阵

| Workspace 状态 | 允许在线编辑提交 | 提交后默认行为 |
| :--- | :--- | :--- |
| **`UNBOUND`（未调度）** | 允许 | 写入 Control BuiltinGit，`node_synced_commit_sha` 为空，后续调度激活时天然使用最新版本 |
| **`READY` / `PAUSED` / `IDLE`（已绑定且空闲）** | 允许 | 若 `auto_dispatch=true`，Control 立即调用 Agent `/agent/v1/workspaces/{ws_id}/sync-files` 原子更新节点工作目录并同步 `node_synced_commit_sha` |
| **`RUNNING`（节点任务执行中）** | 允许 | 默认仅落盘到 Control BuiltinGit 并置为 **「待分派（pending_sync）」**，避免悄然覆盖进程读取中的配置或文档；管理员可点击「立即分派（热更新）」或在当前 Item 完成后自动下发分派 |
| **`OFFLINE`（节点失联）** | 允许 | 安全保存在 Control BuiltinGit 标记为 **「待分派」**；节点重连上报心跳或通过冷接管迁移至新节点时自动同步 |
| **`MIGRATING`（迁移中）** | **禁止（409）** | 迁移锁定期禁止写入与分派，避免并发竞态 |

---

## 8. 前端控制台交互收口设计

在刚完成收口的 `v0.2.0-rc.24` 视觉体系上做克制增量扩展（不新增一级菜单，复用既有工作区抽屉、节点详情抽屉与文件浏览页面）：

### 8.1 创建 / 编辑工作区弹窗

在配置区域新增可折叠分组 **「中间数据目录（Git 托管）」**：
- 启用开关：`启用独立中间数据目录`
- 仓库地址：`git_repo_url`（支持 HTTPS / SSH 格式提示）
- 基线分支与工作分支：`base_ref`（默认 `main`）、`work_branch`（留空则自动生成 `taskflow/<work_dir>`）
- 冻结/迁移同步策略：`自动提交并推送（推荐）` / `仅推送已提交修改` / `手动控制仅恢复`
- 可选高级项：浅克隆深度（`clone_depth`）、最小可用空间要求（`required_disk_mb`）、存储标签偏好（`storage_tags`）

### 8.2 工作区文件浏览页（`tab-workspace-files`）

```text
+---------------------------------------------------------------------------------------------------+
| <- 返回列表 | [工作区下拉切换] | 状态标签 | [工作目录 | 中间数据目录] (一级切换)                   |
| 位置: /var/lib/taskflow/workspaces/demo-app  (或 /data1/taskflow-data/demo-app)                   |
| [待分派提示条: 控制面已更新 2 项变更 (rev 14 -> 节点 rev 12) · [立即分派到节点] [查看差异]]        |
+---------------------------------------------------------------------------------------------------+
| 左栏：逐级目录树 (默认仅展开根层)          | 右栏：工具条 + 预览 / 在线编辑器                      |
| ----------------------------------------- | ----------------------------------------------------- |
| [工作目录]: 根目录 | artifacts/ | tmp/    | 面包屑：docs / architecture.md  [v 已同步]           |
|   + [+ 新建文件] [+ 新建目录] [+ 上传]     | 操作：[编辑] [保存并分派 (Ctrl+S)] [重命名] [删除]     |
| [中间数据]: Git分支 main · SHA 8a3f12 · 脏3 | ----------------------------------------------------- |
|   + [只读] [隐藏忽略文件 v] [立即推送]     |                                                       |
| ----------------------------------------- |  (工作目录: Markdown/文本双栏编辑预览，或文件上传框)  |
| 搜索：[后端防抖检索 /api/.../files/search] |                                                       |
| > docs/                                   |  (中间数据: 只读代码高亮 / 日志 Head&Tail / 图片 /     |
| > artifacts/                              |   节点离线时显示远端 Git 地址与最近同步 SHA 卡片)      |
| > tmp/                                    |                                                       |
|   README.md                               |                                                       |
|   [加载更多...] (单层超过 200 项时显示)    |                                                       |
+---------------------------------------------------------------------------------------------------+
```

关键前端状态与交互细节：
1. **一级作用域切换（Segmented Switch）**：顶部显眼位置放置 `[工作目录 | 中间数据目录]`；未启用中间数据目录的工作区将第二项置为灰态并提示前往「设置」开启。
2. **逐级懒加载与状态缓存**：
   - 每个目录节点维护 `unloaded | loading | loaded | error` 与分页游标；点击折叠箭头仅在 `unloaded` 时发 `files/tree?scope=...&dir=...`；
   - 移除「全部展开」按钮（保留「全部折叠」）；
   - URL Hash 携带参数（`#workspace-files/<ws_id>?scope=data&path=src/lib.rs`），页面刷新时前端按祖先路径链（`""` -> `"src"`）顺序懒加载还原选中状态。
3. **工作目录在线编辑器体验**：
   - 文本/Markdown/JSON/YAML 等文件支持点击「编辑」切换到轻量内联代码编辑器（带 `Ctrl+S` 快捷键、未保存红点标记，Markdown 支持编辑/预览切换）；
   - 保存后若工作区空闲且勾选了「自动分派」，直接完成保存与节点同步并提示结果；若处于 `RUNNING` 或 `OFFLINE`，顶部亮起黄色 **「待分派更新」** 横幅，提供一键「立即分派」按钮；
   - 若服务端返回 `409 Conflict`（节点本地文件冲突或并发修改），弹出清晰冲突处理弹窗，提供「查看差异 / 刷新最新版本 / 强制覆盖分派」。
4. **节点详情抽屉 & 迁移审计补充**：
   - 节点详情页「磁盘资源」区补充展示 `data_roots` 候选数据目录列表、各自总容量/可用空间与当前承载的工作区数；
   - 迁移记录表格补充展示该次迁移封账的中间数据 Git 分支与提交 SHA（如有）。

---

## 9. 分阶段实施路线图、验证矩阵与决策确认

### 9.1 分阶段落地计划

| 阶段 | 目标与包含范围 | 交付与收益 |
| :--- | :--- | :--- |
| **Phase 1：底座与核心链路**<br>*(三目录 + 选盘 + Git 迁移)* | 1. Proto (`model.rs`/`agent.rs`) 与 SQLite 迁移 `0006`<br>2. Agent `data_roots` 配置、选盘绑定与 `HostInfo` 上报<br>3. `session_supervisor` 为 PTY/IPC/ACP 全量注入三目录环境变量<br>4. 四阶段迁移串联中间数据 Git 推送与恢复、冷接管告警与 GC | 彻底解决大仓库占用工作目录与跨节点迁移问题；AI Agent 自动感知三类目录职责 |
| **Phase 2：文件浏览升级与在线编辑分派** | 1. `files/tree` 升级为双作用域单层懒加载 + `files/search` 接口<br>2. 工作目录 `PUT/POST/DELETE` 在线编辑接口与乐观锁机制<br>3. Agent `/sync-files` 热更新/空闲更新同步与本地冲突检测<br>4. 前端双作用域文件浏览器、内联编辑器、待分派横幅与节点存储视图 | 完成工作目录权威在线编辑分派闭环，中间数据海量文件毫秒级只读浏览不卡顿 |
| **Phase 3：性能增强与企业级治理** | 1. 节点侧 `.git-mirror` 本地 bare 镜像缓存加速大仓克隆<br>2. `TaskItem` 完成触发中间数据阶段推送（降低冷接管丢失窗口）<br>3. Control 统一凭据管理与 `credential_ref` 动态注入<br>4. 可选支持 Control 侧对远端中间数据仓的离线只读镜像查看 | 大仓毫秒级切换、低失联损失窗口、集中式安全凭据管控 |

### 9.2 关键验证矩阵

- **单元测试（Agent / Proto）**：
  - `data_roots` 选盘排序逻辑（优先级、水位淘汰、`workspace_root/.workdata` 兜底、重启复用绑定路径）；
  - 双根路径沙箱校验（跨根逃逸、`..`、软链接、`.git` 禁止、`.taskflow`/`tmp` 写保护）；
  - 逐级目录分页（`limit/offset`）与 `hide_ignored` 过滤测试。
- **E2E 集成测试（`taskflow-control-mods/tests/e2e_migration.rs` 扩展）**：
  - 启用外部局部 bare Git 模拟远程中间数据仓：源节点写入大批量过程文件并运行后触发热迁移 -> 验证工作目录与 `.taskflow` 纯净迁移、中间数据未进入内置 Git、目标节点在选定 `data_root` 按精确 SHA 恢复、源节点 `tmp/` 未迁移且目标节点已清空；
  - 源节点失联触发冷接管 -> 验证从已推送 SHA 恢复并记录告警；
  - 工作目录在线编辑（`UNBOUND` 提交、`READY` 自动分派同步到节点、`RUNNING` 标记待分派并手动下发、本地改动触发 `409` 冲突拦截）。
- **前端与构建门禁**：
  - `node --check` 语法校验、后端 `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --locked -- -D warnings`、`cargo test --workspace --locked`。

### 9.3 收口确认清单（默认值预设）

为便于直接进入后续原型或代码实施，方案已按以下**推荐默认项**对齐收口；如有需要调整的项，可直接指出编号修改：

| 编号 | 决策项 | 方案推荐默认值（已按此收敛） | 备选方案 |
| :--- | :--- | :--- | :--- |
| **D1** | 节点选盘机制 | **Agent 配置候选 `data_roots` 列表 + 按优先级与剩余空间自动择优**（未配置时自动兼容回退 `<workspace_root>/.workdata`） | 扫描全部系统盘自动选区（权限与稳定性风险高，不推荐） |
| **D2** | 中间数据仓来源 | **支持配置独立外部远程 Git 仓库 URL**，可选使用 `taskflow/<work_dir>` 专属工作分支 | 若后续需要，可扩展支持由 Control 自动生成托管仓 |
| **D3** | 迁移/冻结未提交变更 | 默认 **`AutoCommitPush`（自动 commit + push 到专属工作分支）**，同时支持按工作区切换为严格模式或手动模式 | 强制用户/Agent 手动提交否则阻断迁移 |
| **D4** | 远程 Git 凭据 | 一期使用**节点本机预配 SSH Key / Credential Helper**，协议保留 `credential_ref` 字段 | 一期同步开发 Control 密钥托管与下发模块 |
| **D5** | 目录搜索与离线预览 | 统一逐级展开基础上提供**后端受限 `files/search` 接口**；中间数据目录在节点离线时**展示远端仓库地址与最新分支/SHA 卡片** | 仅前端已展开内存过滤 / Control 另存代码镜像 |

---

### 下一步推进建议

确认上述收口设计无误后，建议按以下两步推进：
1. **交互原型确认（可选）**：先更新输出新版「工作区文件浏览（双作用域 + 逐级懒加载 + 工作目录在线编辑与待分派条）+ 中间数据配置」交互原型 HTML，确认界面与文案后再动代码；
2. **直接按 Phase 1 -> Phase 2 实施**：先落地三目录底座、选盘、环境变量注入与独立 Git 迁移闭环，再完成文件浏览器升级与在线编辑分派。
