# TaskFlow v2.4 增量详细设计与交互规格说明书：草案执行终态联动、全生命周期完善与终态清理方案

> **版本基线**：`v0.2.0-rc.35`（v2.3 L0 草案收件箱、自动整理与附件交接 + 优化后 5 项控制台导航菜单）  
> **文档状态**：已实现并演进交付至 `v0.2.0-rc.49`（`master` @ `a413143`；与数据仓 `docs/design_v2.4_draft_lifecycle_and_cleanup.md` 保持同步，下文保留 v2.4 初版设计规格）  
> **配套可交互原型**：[taskflow_console_v2.4_draft_inbox_prototype.html](./taskflow_console_v2.4_draft_inbox_prototype.html)

---

## 1. 背景问题与设计目标

### 1.1 现状痛点（基于 v2.3 现网实现核查）

当前 `DraftStatus` 仅包含 6 个静态状态（`CAPTURED` / `TRIAGED` / `DISPATCHED` / `KEPT` / `MERGED` / `ARCHIVED`），虽已在 `draft_entries` 记录 `dispatched_workspace_id`、`dispatched_task_id`、`dispatched_item_id`、`dispatched_session_key`，但在日常高频使用中暴露出四类核心断链：

1. **分派后成为“黑盒”且永不结单**：任务项完成后草案仍永久停留在 `DISPATCHED`（已分派推进），收件箱里既看不到关联任务是否正在运行、等待审批、已回复待验收或已失败，也无法自动流转至完成态。
2. **终态数据持续堆积、缺乏安全清理手段**：已完成的草案、已合并的源草案、已归档记录会长期累积在 SQLite 与 Control 本地附件目录，当前只支持逐条点进详情删除，既无按状态/时间条件的批量试算清理，也无自动保留期回收策略。
3. **分派闭环与日常待办存在明显缺口**：
   - 「据此预填新建 Workspace」创建新工作区后未回写原草案状态，也未交接 `DRAFT.md` 与附件；
   - 已分派卡片只有「查看工作区文件」，缺少一键直达「交互控制台（对应会话）」；
   - 生活/个人备忘（`KEPT`）没有「直接标为完成」和「可勾选行动项」；
   - 分派失败或误归档的草案不支持一键「退回待处理（Reopen）」重新编辑与再分派。
4. **收件箱筛选与视图体验不完整**：
   - 「备忘」与「归档」混在同一个 `KEPT` 页签；
   - 顶部 KPI「含附件草案数」点击仅跳到 `ALL` 并未真正过滤含附件记录；
   - 缺少按优先级/更新时间排序、推进中执行态子筛选、以及分页加载更多。

### 1.2 核心设计原则（P1–P6）

- **P1（双层状态解耦）**：草案主状态（`DraftStatus`）只承载清晰简洁的业务阶段，新增唯一终态 **`COMPLETED`**；关联执行态（`RUNNING / AWAITING_INPUT / SESSION_IDLE / FAILED / TARGET_DELETED` 等）通过实时联查派生，不引入易失冗余状态爆炸。
- **P2（事务内原子联动，绝不漏刷）**：将草案终态回写直接挂入 `TaskFlowRepo` 的状态提交/滚动事务（`recompute_rollup_tx`），无论任务通过 Agent 上报、权威提交、手工跳过还是工作区完结进入终态，草案状态在同一 SQLite 写事务内同步刷新。
- **P3（多轮 ACP 审慎结单）**：`MultiTurn` ACP 一轮回复结束进入 `SESSION_IDLE` 时**不误判为已完成**，而是展示「ACP 已回复 · 待验收」，用户可一键进入控制台追问，或一键「验收完成」（可选同步结束会话）；显式结束会话变为 `COMPLETED` 时自动结单。
- **P4（终态清理零误伤红线）**：终态清理仅允许命中 **`COMPLETED` / `MERGED` / `ARCHIVED`**，硬性排除 `CAPTURED`、`TRIAGED`、`DISPATCHED` 以及长期备忘 `KEPT`；物理清理**只删除 Control 本地临时附件**，绝不改动已交接到目标工作区 Git 仓库的 `drafts/<draft_id>/` 文件。
- **P5（两步式 Dry-Run 安全确认）**：任何按条件清理操作均先调用预览试算接口展示命中条数、分状态统计、预计释放空间及样本列表，经用户确认后再执行删除；自动清理策略默认关闭且默认保护 `RETAINED_FALLBACK` 唯一附件副本。
- **P6（完全向后兼容）**：新增字段均使用 `DEFAULT` 与 `#[serde(default)]`；`action_items` 兼容旧 `Vec<String>` 与新 `Vec<DraftActionItem>`（含 `done` 勾选态）双向反序列化。

---

## 2. 草案状态机与执行终态联动设计

### 2.1 升级后的 `DraftStatus` 生命周期（7 态）

```mermaid
stateDiagram-v2
    [*] --> CAPTURED: 随手记 / Webhook / 快捷指令
    CAPTURED --> TRIAGED: 自动整理完成 (L1/L2)
    CAPTURED --> KEPT: 直接保留备忘
    TRIAGED --> DISPATCHED: 正式分派 (WorkTask / ACP Turn / 新建工作区)
    TRIAGED --> KEPT: 保留为生活/个人备忘
    TRIAGED --> MERGED: 多条合并为新草案
    TRIAGED --> COMPLETED: 人工直接标为完成
    TRIAGED --> ARCHIVED: 归档放弃

    KEPT --> COMPLETED: 人工标为完成
    KEPT --> DISPATCHED: 备忘转正式分派
    KEPT --> TRIAGED: 退回待处理
    KEPT --> ARCHIVED: 归档

    DISPATCHED --> COMPLETED: 关联 TaskItem/WorkTask/Workspace 完成\n或人工「验收完成」
    DISPATCHED --> TRIAGED: 退回待处理 (失败/目标已删/重派)
    DISPATCHED --> ARCHIVED: 手动归档

    COMPLETED --> TRIAGED: 重新打开 (Reopen)
    ARCHIVED --> TRIAGED: 撤回归档 (Reopen)

    COMPLETED --> [*]: 终态清理 / 手动删除
    MERGED --> [*]: 终态清理 / 手动删除
    ARCHIVED --> [*]: 终态清理 / 手动删除
```

| 状态 | 中文标签 | 分组归属 | 是否终态（可被终态清理命中） |
| --- | --- | --- | --- |
| `CAPTURED` | 待整理 | 待处理 | 否（受保护） |
| `TRIAGED` | 已整理待确认 | 待处理 | 否（受保护） |
| `DISPATCHED` | 已分派推进 | 推进中 | 否（受保护） |
| `KEPT` | 备忘保留 | 备忘 | 否（默认受保护，需先归档/完成或单条删除） |
| **`COMPLETED`** | **已完成** | **已完成** | **是** |
| `MERGED` | 已合并溯源 | 已合并 | **是** |
| `ARCHIVED` | 已归档 | 已归档 | **是** |

### 2.2 分派模式与执行终态自动刷新规则

分派记录新增 `dispatched_mode: Option<DraftDispatchMode>`（`WORK_TASK` / `ACP_TURN` / `NEW_WORKSPACE_PREFILL`），在以下场景触发精准联动：

| 分派模式 | 关联落地实体 | 执行中实时状态展示（`DraftExecutionSnapshot`） | 自动推进为 `COMPLETED` 的条件 | 异常 / 删除场景处理 |
| --- | --- | --- | --- | --- |
| `WORK_TASK` | `workspace_id` + `task_id` + `item_id` | `READY`（排队待调度）、`RUNNING`（执行中 + 进度%）、`AWAITING_INPUT`（待审批/响应）、`SESSION_IDLE`（ACP 已回复待验收）、`PAUSED`（已暂停）、`FAILED`（执行失败 + 错误摘要） | `dispatched_item_id` 变为 `COMPLETED` 或 `SKIPPED`；或 `dispatched_task_id` 变为 `COMPLETED`；或 `dispatched_workspace_id` 变为 `COMPLETED` | 项变为 `FAILED` 或工作区 `BLOCKED`：保持 `DISPATCHED` 并标红告警；若关联实体被删除，标记 `target_deleted = true`，允许「退回待处理」或「归档」 |
| `ACP_TURN`（独立会话 `draft-*`） | `workspace_id` + `task_id` + `item_id` + `session_key` | 同上；一轮回复结束后 `item_status = SESSION_IDLE` 显示「**ACP 已回复 · 待验收**」并展示最新回复预览 | 1) 用户在控制台点「结束会话」使 `item` 变为 `COMPLETED`；<br>2) 目标工作区变为 `COMPLETED`；<br>3) 用户在草案卡片点「验收完成 ✓」（可选同步结束 ACP 会话） | 同上 |
| `ACP_TURN`（共享主会话 `main`） | 同上（可能多条草案复用同一 `item_id`） | 实时展示该会话状态与工作区状态；标识「共享 main 会话」 | 1) 用户在草案卡片点「验收完成 ✓」独立结单；<br>2) 关联 `item` 或工作区显式 `COMPLETED` 时统一结单 | 不因其他回合进入 `SESSION_IDLE` 误关；失败时高亮提示并支持跳转 `main` 控制台 |
| `NEW_WORKSPACE_PREFILL`（新建工作区） | `workspace_id`（新建成功后自动回写） | 展示新建工作区的实时状态（`UNBOUND / IDLE / ACTIVE / AWAITING_INPUT / BLOCKED / PAUSED / COMPLETED`）与整体任务完成率 | 目标 `dispatched_workspace_id` 整体流转为 `COMPLETED`，或人工点「验收完成」 | 工作区 `BLOCKED` 时高亮异常；工作区被删除时标记 `target_deleted = true` |

### 2.3 后端事务内联动机制（`taskflow-storage`）

1. **写时原子联动 `sync_dispatched_drafts_tx(tx, workspace_id)`**：
   - 挂载位置：
     - `TaskFlowRepo::recompute_rollup_tx` 末尾（所有 `report_workspace_status`、`commit_authoritative_state`、`apply_task_item_action`、`apply_workspace_action` 必经路径）；
     - `TaskFlowRepo::delete_workspace` 事务内（无需删草案，仅触发 `updated_at` 刷新或留给读时 `LEFT JOIN` 检测 `workspace_deleted = true`）。
   - 执行 SQL 逻辑（开销极低，命中新索引 `idx_draft_entries_dispatched_ws`）：
     1. 查询该 `workspace_id` 下所有 `status = 'DISPATCHED'` 的草案（通常 0～数条）；
     2. 结合本事务内最新的 `workspace.status`、`work_tasks.status`、`task_items.(status, structured_outcome_json)` 逐条判断是否满足自动结单条件；
     3. 满足条件时更新：
        - `status = 'COMPLETED'`
        - `completed_at = now`
        - `completed_by = 'AUTO_ITEM_COMPLETED' | 'AUTO_ITEM_SKIPPED' | 'AUTO_TASK_COMPLETED' | 'AUTO_WORKSPACE_COMPLETED'`
        - `resolution_summary = COALESCE(resolution_summary, extract_outcome_preview(item.structured_outcome_json))`
        - `updated_at = now`
2. **读时实时聚合（`list_drafts` / `get_draft`）**：
   - 通过批量 `IN` 查询或 `LEFT JOIN` 一次性装配 `DraftEntry.execution: Option<DraftExecutionSnapshot>`（仅对 `dispatched_workspace_id IS NOT NULL` 的草案查询，无 N+1 问题）；
   - 前端收件箱轮询（复用全局 `refreshData` 周期）自动刷新 `counts` 与卡片执行状态，无需用户手动刷新页面。

---

## 3. 数据模型、SQLite 迁移与 API 契约

### 3.1 数据库增量迁移（`0009_draft_lifecycle_and_cleanup.sql`）

```sql
-- 1. draft_entries 增加分派模式、完成审计、结论摘要与重开计数
ALTER TABLE draft_entries ADD COLUMN dispatched_mode TEXT;
ALTER TABLE draft_entries ADD COLUMN completed_at TEXT;
ALTER TABLE draft_entries ADD COLUMN completed_by TEXT;
ALTER TABLE draft_entries ADD COLUMN resolution_summary TEXT;
ALTER TABLE draft_entries ADD COLUMN reopen_count INTEGER NOT NULL DEFAULT 0;

-- 2. 为终态联动与终态清理补齐索引
CREATE INDEX IF NOT EXISTS idx_draft_entries_dispatched_ws
    ON draft_entries (dispatched_workspace_id, status)
    WHERE dispatched_workspace_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_draft_entries_dispatched_item
    ON draft_entries (dispatched_item_id, status)
    WHERE dispatched_item_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_draft_entries_terminal_cleanup
    ON draft_entries (status, completed_at, updated_at);

-- 3. 自动终态清理策略表（单行配置，默认关闭）
CREATE TABLE IF NOT EXISTS draft_cleanup_settings (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    enabled INTEGER NOT NULL DEFAULT 0,
    statuses_json TEXT NOT NULL DEFAULT '["COMPLETED","MERGED","ARCHIVED"]',
    retention_days INTEGER NOT NULL DEFAULT 30,
    preserve_retained_fallback_attachments INTEGER NOT NULL DEFAULT 1,
    last_run_at TEXT,
    last_deleted_count INTEGER NOT NULL DEFAULT 0,
    last_freed_bytes INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO draft_cleanup_settings (singleton_id, updated_at)
VALUES (1, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'));
```

### 3.2 协议结构体扩展（`crates/taskflow-proto/src/drafts.rs`）

1. **`DraftStatus`**：新增 `Completed`（序列化 `"COMPLETED"`）。
2. **`DraftActionItem`（向后兼容 `Vec<String>`）**：
   ```rust
   #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
   pub struct DraftActionItem {
       pub text: String,
       #[serde(default)]
       pub done: bool,
   }
   ```
   > 自定义反序列化：同时接受 `["事项A"]`（旧格式自动转为 `done: false`）与 `[{"text":"事项A","done":true}]`，保证已有数据与历史 Prompt/LLM 输出 100% 兼容。
3. **`DraftExecutionSnapshot`（挂在 `DraftEntry.execution`）**：
   ```rust
   #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
   pub struct DraftExecutionSnapshot {
       pub workspace_id: String,
       pub workspace_name: Option<String>,
       pub workspace_status: Option<WorkspaceStatus>,
       pub workspace_deleted: bool,
       pub task_id: Option<String>,
       pub task_status: Option<TaskStatus>,
       pub task_progress_pct: Option<u8>,
       pub task_deleted: bool,
       pub item_id: Option<String>,
       pub item_status: Option<TaskItemStatus>,
       pub item_progress_pct: Option<u8>,
       pub item_deleted: bool,
       pub session_key: Option<String>,
       pub last_error: Option<String>,
       pub outcome_preview: Option<String>,
       /// 前端直接消费的聚合执行态：QUEUED | RUNNING | AWAITING_INPUT | AWAITING_REVIEW | FAILED | PAUSED | COMPLETED | TARGET_DELETED
       pub summary_state: String,
   }
   ```
4. **`DraftListCounts` 扩展**：
   - `pending`（`CAPTURED + TRIAGED`）
   - `dispatched`（`DISPATCHED`）
   - `dispatched_attention`（推进中处于 `AWAITING_INPUT` / `FAILED` / `TARGET_DELETED` 的告警数）
   - `completed`（`COMPLETED`）
   - `kept`（仅 `KEPT`，不再与归档混算）
   - `merged`（`MERGED`）
   - `archived`（`ARCHIVED`）
   - `cleanable_terminal`（`COMPLETED + MERGED + ARCHIVED` 总数，驱动顶部「清理终态」角标）
   - `all`、`with_attachments`、`life_personal`
5. **`DraftListQuery` 扩展**：
   - `status`: `PENDING | DISPATCHED | COMPLETED | KEPT | MERGED | ARCHIVED | TERMINAL | ALL`
   - `exec_state`: 可选，仅 `DISPATCHED` 时生效（`ALL | RUNNING | AWAITING_INPUT | AWAITING_REVIEW | FAILED | QUEUED`）
   - `has_attachments`: `Option<bool>`（修复 KPI「含附件草案数」真筛选）
   - `sort_by`: `Option<String>`（`updated_desc` 默认 / `created_desc` / `priority_asc`）
   - `limit` / `offset`（支持分页与加载更多）
6. **`CreateWorkspaceRequest` 扩展**（打通 `NEW_WORKSPACE_PREFILL` 闭环）：
   - `#[serde(default)] pub source_draft_id: Option<String>`
   - `#[serde(default)] pub handover_draft_attachments: Option<bool>`（默认 `true`）

### 3.3 新增 / 升级 HTTP API 一览

| 方法与路径 | 用途 | 核心请求/响应字段 |
| --- | --- | --- |
| `POST /api/v1/drafts/{id}/complete` | 人工结单 / 验收完成 | Req: `{ resolution_summary?, complete_acp_session?: bool }` <br>Resp: `DraftEntry`（`status = COMPLETED`） |
| `POST /api/v1/drafts/{id}/reopen` | 退回待处理 | Req: `{ reason? }` <br>Resp: `DraftEntry`（恢复为 `TRIAGED`，`reopen_count += 1`，保留上次分派溯源供参考） |
| `POST /api/v1/drafts/batch` | 批量状态操作（统一收敛批量调用） | Req: `{ draft_ids, action: "COMPLETE" \| "KEEP" \| "ARCHIVE" \| "REOPEN" \| "DELETE" \| "RETRIAGE" }` <br>Resp: `{ succeeded_ids, skipped: [{ draft_id, reason }], freed_bytes }` |
| `POST /api/v1/drafts/cleanup/preview` | 终态清理 Dry-Run 试算 | Req: `{ statuses: ["COMPLETED","MERGED","ARCHIVED"], older_than_days?: u32, domain?: DraftDomain, only_without_retained_attachments?: bool, draft_ids?: Vec<String> }` <br>Resp: `{ matched_count, by_status: { completed, merged, archived }, skipped_non_terminal_count, skipped_protected_attachment_count, local_attachments_count, estimated_freed_bytes, sample_entries: Vec<DraftCleanupSample> }` |
| `POST /api/v1/drafts/cleanup` | 执行终态草案清理 | Req: 同 preview（支持 `confirm_token` 或同条件） <br>Resp: `{ deleted_count, deleted_ids, freed_attachments, freed_bytes, by_status }` |
| `GET /api/v1/drafts/cleanup-settings` | 查询自动清理策略与上次执行结果 | Resp: `DraftCleanupSettings` |
| `PUT /api/v1/drafts/cleanup-settings` | 保存自动清理策略 | Req: `{ enabled, statuses, retention_days, preserve_retained_fallback_attachments }` |

---

## 4. 终态草案清理安全规则与边界详述

1. **状态白名单硬约束**：
   - 服务端强校验 `statuses` 只能是 `COMPLETED`、`MERGED`、`ARCHIVED` 的非空子集；若请求传入 `CAPTURED / TRIAGED / DISPATCHED / KEPT`，直接返回 `400 InvalidRequest`。
   - 即便按 `draft_ids` 显式清理，也会自动拒绝/跳过非终态记录（并在响应中返回 `skipped` 明细）。
2. **保留时间判定基准**：
   - 基准时间 `effective_terminal_at = COALESCE(completed_at, updated_at)`；
   - `older_than_days = N` 命中条件为 `effective_terminal_at <= now - N days`；`older_than_days = None` 表示不限时间（清理所选终态的全部历史记录）。
3. **附件与磁盘空间回收边界**：
   - `HANDED_OVER`（已交接至工作区 BuiltinGit 仓库）：**不触碰目标工作区任何文件**，仅删除 Control 表记录；
   - `CONTROL_LOCAL`（仅存 Control 本地临时目录）：随草案删除物理文件并尝试回收空的 `draft_attachments/<draft_id>/` 目录；
   - `RETAINED_FALLBACK`（外部 Git 工作区未落库，Control 本地为唯一副本）：
     - 在手动清理弹窗与自动清理策略中均提供「保护含外部仓唯一附件的草案」开关（**默认开启**）；关闭时会在确认区以醒目琥珀警告提示将永久删除该附件副本。
4. **合并血缘保护**：
   - 清理 `MERGED` 源草案时，将引用它的 `merged_into_draft_id` 解除不影响合并后目标草案（因合并创建时已将源原文拼接并复制了独立附件副本）；
   - 若清理 `COMPLETED` / `ARCHIVED` 的合并后主草案，会沿用现有逻辑将源草案的 `merged_into_draft_id` 置 `NULL`。
5. **自动清理后台任务**：
   - Control `state-ledger` 或独立轻量受管任务每 6 小时检查一次 `draft_cleanup_settings`；若 `enabled == true` 且距上次运行 ≥ 6 小时，自动执行清理并更新 `last_run_at / last_deleted_count / last_freed_bytes`（并在「清理终态」弹窗的「自动策略」Tab 中可见上次清理摘要）。

---

## 5. 完整交互设计与界面规格

> 所有交互均可在配套高保真原型 [taskflow_console_v2.4_draft_inbox_prototype.html](./taskflow_console_v2.4_draft_inbox_prototype.html) 中直接点击体验。

### 5.1 草案收件箱主视图布局升级

1. **顶部 4 张 KPI 卡片（全量可点击联动筛选）**：
   - **待整理 / 待确认**（靛蓝）：点击切至「待处理」页签；
   - **分派推进中**（蓝绿 + 右上角异常红点，如「2 项需关注」）：点击切至「推进中」页签；
   - **已完成（可清理）**（翠绿）：点击切至「已完成」页签；
   - **含附件草案**（青蓝）：点击开启 `仅看含附件` 过滤胶囊（不再错误跳 `ALL` 丢失过滤）。

2. **一级页签 + 右侧工具栏**：
   - 左侧 7 个清晰页签：`待处理 (n)` | `推进中 (n)`（有失败/待响应时带红点徽章）| `已完成 (n)` | `备忘 (n)` | `已合并 (n)` | `已归档 (n)` | `全部 (n)`；
   - 右侧操作组：整理引擎状态胶囊 + **`清理终态 (N)`**（N 为 `cleanable_terminal` 计数，N > 0 时高亮）+ `整理引擎设置` + `Webhook / 快捷指令`。

3. **筛选与排序栏**：
   - 领域下拉 + 类型下拉 + 匹配/分派工作区下拉 + **排序下拉**（最近更新 / 最近创建 / 优先级 P0→P3）+ **`📎 仅看含附件`** 切换按钮 + 搜索框；
   - 当处于「推进中」页签时，下方动态展示**执行态快捷过滤条**：`全部推进中` / `运行中` / `待人工审批` / `ACP 待验收` / `执行失败` / `排队中`。

4. **草案卡片 Footer 按状态精准呈现**：
   - **待处理 (`CAPTURED / TRIAGED`)**：工作区推荐 + 置信度 + 理由 | `查看/编辑`、`↻ 重整理`、`完成 ✓`、`保留备忘`、`正式分派 →`；
   - **推进中 (`DISPATCHED`) — 实时执行状态条（核心新增）**：
     - 展示目标工作区 + 任务/项 ID + 会话名 + **实时执行态徽章**（带脉冲点/进度条）：
       - `RUNNING`（蓝绿脉冲 + `65%`）→ `进入控制台 ↗`、`查看文件`
       - `AWAITING_INPUT`（紫色脉冲「待审批/响应」）→ 主按钮高亮紫色 **`立即去响应 ↗`**
       - `SESSION_IDLE`（靛蓝「ACP 已回复 · 待验收」+ 回复摘要预览）→ `继续对话 ↗` + 主按钮翠绿 **`验收完成 ✓`**
       - `FAILED`（红色「执行失败」+ 截断报错原因）→ `查看控制台 ↗` + **`退回重派 ↺`**
       - `TARGET_DELETED`（琥珀「关联任务/工作区已删除」）→ **`退回重派 ↺`** + `归档`
   - **已完成 (`COMPLETED`)**：
     - 翠绿完成条：显示完成方式标签（`自动完成` / `人工验收` / `手动完成`）、完成时间、可选结论摘要（`resolution_summary`）；
     - 动作：`查看详情`、`工作区文件 ↗`（若曾分派）、`重新打开 ↺`、`删除`。
   - **备忘 (`KEPT`)**：
     - 若含 `action_items`，卡片直接显示进度芯片（如 `清单 2/3`）；
     - 动作：`查看/编辑`、**`标为完成 ✓`**、`转正式分派 →`、`归档`。
   - **已归档 (`ARCHIVED`) / 已合并 (`MERGED`)**：
     - 清晰溯源条 + `撤回归档 ↺`（仅归档）/`查看合并后草案 →`（仅已合并）+ `删除`。

5. **批量操作悬浮栏（升级）**：
   - 支持勾选非合并态草案（包括终态记录用于批量清理！）：
   - 按所选集合动态启用按钮：`合并选中 (≥2 条待处理/备忘)`、`批量重整理`、`批量标为完成`、`保留备忘`、`归档`、**`批量删除`**（若选中含推进中草案，自动提示跳过受保护项或禁用）。

### 5.2 草案详情抽屉升级

- **新增顶部「分派与执行状态」卡片**（仅 `DISPATCHED / COMPLETED` 显示）：展示目标工作区、任务/项状态、进度条、报错详情或最新结论摘要，提供一键「打开控制台」「查看工作区文件」「验收完成」「退回待处理」；
- **可交互行动项清单（`action_items`）**：
  - 每项支持勾选完成复选框（即时删除线反馈 + 统计进度 `已完成 x/y`），支持行内编辑文本、删除条目、底部 `+ 添加行动项`；
- **底栏动作按状态自适应**：
  - `DISPATCHED`：左侧 `退回待处理 ↺`、`归档`，右侧 `打开控制台 ↗` + `验收完成 ✓`；
  - `COMPLETED`：左侧 `重新打开 ↺`、`删除`，右侧 `打开目标工作区 ↗`（如有）；
  - `KEPT`：左侧 `归档`、`删除`，右侧 `标为完成 ✓` + `转正式分派 →`。

### 5.3 「清理终态草案」双标签弹窗（核心新增交互）

弹窗包含两个切换页签：

1. **Tab 1：立即清理（两步式 Dry-Run 预览 → 确认执行）**
   - **条件区**：
     - 终态范围多选胶囊：`☑ 已完成 (COMPLETED)`、`☑ 已合并 (MERGED)`、`☑ 已归档 (ARCHIVED)`；
     - 保留时长快速选择：`全部终态` / `早于 7 天` / `早于 30 天（推荐）` / `早于 90 天` / `自定义天数`；
     - 领域过滤（全部 / 工作 / 生活 / 个人 / 其他）；
     - 安全开关：`☑ 跳过含外部仓唯一附件 (RETAINED_FALLBACK) 的草案`（默认开启）。
   - **实时试算预览卡片**（任一条件变化自动触发 `cleanup/preview`）：
     - 顶部汇总 3 项指标：**预计清理条数**（分状态明细）、**回收本地附件数**、**预计释放磁盘空间**；
     - 安全提示条：明确说明「`CAPTURED / TRIAGED / DISPATCHED / KEPT` 均受保护不会被清理；已交接至工作区 Git 仓库的 `drafts/<id>/` 文件不受影响」；
     - 可折叠命中样本列表（展示前 20 条命中草案编号、状态徽章、标题、终态时间与本地附件大小）。
   - **确认执行区**：
     - 命中数为 0 时禁用执行按钮；命中数 > 0 时按钮标红显示 **`确认永久清理 N 条终态草案`**，点击后给出轻量二次确认（防止误点）再执行，完成后 Toast 反馈实际清理数量与释放字节数并刷新列表。

2. **Tab 2：自动清理策略（持久化配置）**
   - 总开关：`启用定时自动清理终态草案`（默认关闭）；
   - 勾选纳入自动清理的终态类型；
   - 保留天数输入框（默认 `30` 天，说明仅清理终态时间早于该天数的记录）；
   - 安全开关：`保留含外部仓唯一附件 (RETAINED_FALLBACK) 的草案`（默认开启）；
   - 上次自动运行状态摘要（上次运行时间、累计清理条数、释放空间）+ `立即按当前策略试算` 快捷跳转回 Tab 1；
   - `保存策略` 按钮。

### 5.4 「正式分派」与「验收完成」弹窗优化

- **正式分派弹窗**：
  - 记住用户上次选择的分派模式与「分派后立即触发调度」偏好；
  - `NEW_WORKSPACE_PREFILL` 提示明确说明：「创建新工作区成功后，将自动交接 `DRAFT.md` 与全部附件至新工作区，并将本草案标记为已分派推进，后续随新工作区完成自动结单」；
  - `WORK_TASK` 与 `ACP_TURN` 模式支持勾选「分派后自动跳转控制台」。
- **验收完成确认弹窗**（在推进中 `SESSION_IDLE` / `DISPATCHED` 点「验收完成 ✓」时弹出）：
  - 可选填写简短「结单备注 / 结论摘要」（默认自动预填 ACP 最新回复摘要）；
  - 若当前关联 `ACP_AGENT` 项正处于 `SESSION_IDLE`，提供勾选框：`☑ 同时结束该 ACP 会话（释放会话上下文并标记任务项 COMPLETED）`（独立 `draft-*` 会话默认勾选，共享 `main` 会话默认不勾选，避免误关主会话！）。

---

## 6. 实施分期与验证计划（待设计确认后启动）

1. **阶段 1 · 协议与存储层（`taskflow-proto` + `taskflow-storage`）**：
   - 新增 `0009_draft_lifecycle_and_cleanup.sql` 迁移；
   - 扩展 `DraftStatus::Completed`、`DraftActionItem`、`DraftExecutionSnapshot`、`DraftCleanupSettings`；
   - 实现 `sync_dispatched_drafts_tx`（接入 `recompute_rollup_tx`）、`list_drafts` 实时关联聚合、`complete_draft`、`reopen_draft`、`preview_cleanup_drafts`、`execute_cleanup_drafts`、清理策略读写与单元测试。
2. **阶段 2 · 控制面 API 与新建工作区回写（`taskflow-control-mods`）**：
   - 新增 `complete / reopen / batch / cleanup/preview / cleanup / cleanup-settings` 路由；
   - 打通 `POST /api/v1/workspaces` 的 `source_draft_id` 附件交接与草案状态回写；
   - 接入定时自动清理后台任务；
   - 补全 `draft_inbox_e2e.rs` 端到端回归测试（自动完成联动、ACP `SESSION_IDLE` 验收、新建工作区回写、Dry-Run 与清理红线校验）。
3. **阶段 3 · 前端交互与视觉收口（`frontend/index.html` + `frontend/src/api.js` + `frontend/src/drafts.js` + `frontend/src/app.js`）**：
   - 落地 7 页签、KPI 真筛选、执行态子筛选、实时执行状态条、控制台直达、可勾选行动项、验收完成弹窗与「清理终态」双标签弹窗；
   - 收口全量草案文案与前端回归验证。

---

## 7. 草案自动核验防误触发与控制台补充执行区分（`DRF-20261223-FCA2D9`）

在 `WS-20261220-7F7F93` 排查确认，所谓“同一草案重复派发两次”并非前端双击或后端缺少幂等锁（原草案仅存在 1 个 `WorkTask` 与 `followup_count = 1`），而是三处缺陷叠加触发了误判的自动第 1 轮补充执行，且控制台将其渲染为普通用户气泡：

1. **范围外信息性 `open_items` 不得将 `PASS`/`LGTM` 降级为 `PARTIAL`/`NEEDS_FIX`**：
   - 在 `crates/taskflow-proto/src/governance.rs` 抽出共享阻断/缺陷检测守卫 `has_blocking_defect_or_work_signal`，新增 fail-closed 判定 `is_out_of_scope_informational_open_item` 与组合判定 `is_non_blocking_harvest_open_item`；仅在 `PASS`/`INTENTIONAL_CHANGE`、`LGTM`、`p0=0,p1=0` 且无任何严重度/缺陷/复合待办/祈使动词信号时，允许过滤显式标注范围外（如 `outside this task scope`、`超出本任务范围`、`与本次修改无关`）的既有信息性备注。
   - 收割提示契约（`session_supervisor.rs`）同步明确 `open_items[]` 仅填写本次范围内技术缺口。
2. **Stage 1.5 草案核验提示词与定向补充执行防噪声**：
   - `draft_triage.rs` 规则核验与 LLM 硬阻断统一复用 `is_non_blocking_harvest_open_item`，并在 `build_execution_review_system_prompt` 中明确告知审查模型：`action_items[].checked` 为人工 UI 勾选框，ACP Agent 无法自行勾选，严禁仅因 `checked=false` 判失败；范围外既有备注不阻断通过。
   - `draft_http.rs::build_followup_prompt` 在 `AUTO_FOLLOWUP_TRIGGERED` 时追加 `触发来源：系统自动核验补充（...）` 头部；`state_ledger.rs::maybe_auto_review_and_followup_draft` 在已有定向 `followup_instruction` 时不再重复粘贴全部未勾选行动项（人工补充执行路径行为保持不变）。
3. **控制台补充轮可视化区分与前端防重入**：
   - `frontend/src/app.js` 新增 `parseDraftFollowupPromptMeta` 并在 `renderAcpTurnCard` 中识别 `【来自 L0 临时草案 DRF-... 的第 N 轮补充执行】`（兼容含/不含 `触发来源：` 的历史与新版补充轮），以天蓝色紧凑可折叠卡片（`wc-draft-followup-compact` + `<details data-review-detail="draft-followup-...">`）和 `🔁 草案自动核验补充 第 N 轮` / `🔁 草案补充执行 第 N 轮` 徽章展示，严格维持零内联 CSP。
   - `frontend/src/drafts.js` 在 `submitDraftDispatch` 与 `submitDraftFollowup` 增加 `if (btn?.disabled) return;` 重入守卫，与后端 `DispatchDraftGuard` 形成双保险。
