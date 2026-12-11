# TaskFlow v2.5 增量详细设计与交互规格说明书：多轮目标防偏离、结构化轮次回收与全链路对账审计方案

> **版本基线**：`v0.2.0-rc.49`（`master` @ `a413143`，仓库文档基线 `de0250f`）  
> **文档状态**：设计待评审（确认后进入 v2.5 代码开发）  
> **关联契约基线**：[product_spec_and_ui_invariants.md](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/workspaces/WS-20261208-30A0A3/artifacts/product_spec_and_ui_invariants.md)

---

## 一、背景问题与实测断层定位

在多轮持续迭代的长周期工作区（如 `WS-20261208-30A0A3`）中，随着 ACP 会话推进到数十轮甚至数百轮、多个任务与派生子会话并发流转，当前 `v0.2.0-rc.49` 在**目标一致性**与**信息准确回收**两个维度暴露出 7 处可复现的架构断层：

### 1.1 源码与现场实测证据清单

| 断层编号 | 现象与后果 | 源码与现场精确锚点（`v0.2.0-rc.49`） |
| --- | --- | --- |
| **G-01** | **目标约束不会随轮次持续锚定** | [`session_supervisor.rs#L6965-L7035`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-agent-mods/src/session_supervisor.rs#L6965-L7035)：仅在 `turn_index == 1` 或迁移恢复时注入 `[TaskFlow Directory Layout]`；`HostedWorkspaceRuntime` 虽持有 `common_goal`、`shared_facts_pending`、`completed_task_refs`，却从未注入 ACP Prompt，长对话压缩后易遗忘既有功能与 UI 约定。 |
| **G-02** | **Outcome 摘要截取头部过程播报，丢失最终结论** | [`session_supervisor.rs#L7740-L7757`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-agent-mods/src/session_supervisor.rs#L7740-L7757)：直接对整轮拼接字符串执行 `assistant_chunks.chars().take(1200)`；实测多份 `outcomes/TSK-*.json` 仅保留首段“正在收集取证数据…”，真正结论被截断丢失。 |
| **G-03** | **工作区配置热更新未同步至在线节点与 `context.json`** | [`control_http.rs#L1415-L1490`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-control-mods/src/control_http.rs#L1415-L1490)：`patch_workspace` 仅在改动 `process_data_store` 时调用 `/agent/v1/workspaces/{ws_id}/data-repo/config`；实测 Control 更新 `retention_policy.allow_globs` 并推进 `context_revision = 143` 后，在线 `.taskflow/context.json` 仍残留旧规则。 |
| **G-04** | **`main` 验收回收存在旧轮次串台风险** | [`subsession_lifecycle.rs#L278-L290`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-control-mods/src/subsession_lifecycle.rs#L278-L290) 与实测 `.taskflow/context.json`：`main` 常会话共用同一个 `active_item_id`（`ITM-F8C2B00A`），导致 `shared_facts.reclaimed_subsessions["draft-2215c6"].main_review_summary` 误抓取同项历史旧轮次输出（`v0.2.0-rc.42`）。 |
| **G-05** | **两阶段交付状态脱节，已发版文档仍滞留“未提交”** | [`subsession_lifecycle.rs#L1582-L1692`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-control-mods/src/subsession_lifecycle.rs#L1582-L1692)：`refresh_draft_handover_status_if_linked` 仅在任务项完成瞬间写回当时尚未提交的基线 SHA（如 `dd483ff`），且不涵盖 `artifacts/`、`README.md` 与后续 `git commit / tag / push` 同步。 |
| **G-06** | **`auto_review` 仅看截断文本且缺客观证据** | [`draft_triage.rs#L2708-L2805`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-control-mods/src/draft_triage.rs#L2708-L2805) 与 [`state_ledger.rs#L1976-L2070`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-control-mods/src/state_ledger.rs#L1976-L2070)：默认 `auto_review_enabled = false`，开启后亦仅凭截断文本做 LLM 判定，缺少结构化产出、实际 `git diff --stat` 与测试结果证据。 |
| **G-07** | **CI 前端门禁覆盖不全** | [`.github/workflows/ci.yml#L30-L33`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/.github/workflows/ci.yml#L30-L33) 在 `v0.2.0-rc.49` 基线仅检查 `api.js` 与 `app.js` 语法，漏检 `drafts.js` 且未纳入前端行为/安全回归测试（本设计发布前已作为路径 A 先行补齐）。 |

---

## 二、总体架构与设计原则（G1–G6）

- **G1（最小 token 预算锚定）**：新增轮次目标锚定段 `[TaskFlow Goal & Contract Anchor]`，严格限制在 `<= 1200` 字符以内，仅在首轮、切换新任务项/草案、会话压缩恢复或工作区 `common_goal` 变更后触发一次注入，避免重复刷屏浪费上下文，同时由 `strip_injected_prompt_preamble` 自动剥离，不污染控制台用户气泡与回显历史。
- **G2（配置唯一真源热同步）**：Control `patch_workspace` 变更 `common_goal` 或 `retention_policy` 时，同步推送给在线托管节点并实时刷新 `.taskflow/context.json`（不依赖等到下一次关机或迁移 checkpoint）。
- **G3（结构化回收优先 + 尾部收敛兜底）**：ACP 轮次结果优先提取结构化 `taskflow-harvest` 块与**最终结论段（last segment）**，彻底替代从第 1 字符截取的 `chars().take(1200)`；多轮常会话按 `turn_id` / `turn_index` 严格隔离关联事件，根除跨轮次回收串台。
- **G4（两阶段交付闭环）**：区分**执行完成态（`EXEC_DONE`）**与**仓库交付同步态（`DELIVERED`）**；提交或打标发版后通过统一 API/钩子回刷关联草案与交付台账的最新 `data_repo_head_sha` 与 `release_tag`，消除文档滞后。
- **G5（证据化评审但不越权自动结单）**：升级 `auto_review` 收集真实 `TurnHarvestRecord`、受控 `git diff --stat` 与验证状态后再评估，同时严格遵守现有边界：**绝不自动将 `DISPATCHED` 草案标为 `COMPLETED`**，终态必须保留人工验收。
- **G6（可观测性优于隐式猜测）**：新增工作区级「回收完备性对账审计（`harvest-audit`）」，在任务进入 `AWAITING_REVIEW` 或 `IDLE` 时计算 5 项健康度指标并透出控制台徽章，有遗漏即时亮灯。

---

## 三、分模块详细设计

### 3.1 模块一：工作区配置热同步（Control → Agent `.taskflow/context.json`）

#### 问题根因
`patch_workspace`（`control_http.rs`）更新 Control DB 后，未同步更新运行中的 `HostedWorkspaceRuntime.common_goal` 与 `retention_policy`，导致后续 checkpoint 回写的 `.taskflow/context.json` 与 DB 长期不一致。

#### 接口与协议设计
1. 在 `crates/taskflow-proto/src/agent.rs` 新增：
   ```rust
   pub struct SyncWorkspaceMetadataRequest {
       pub workspace_id: String,
       pub epoch: i64,
       pub instance_token: String,
       #[serde(default)]
       pub name: Option<String>,
       #[serde(default)]
       pub common_goal: Option<String>,
       #[serde(default)]
       pub retention_policy: Option<WorkspaceRetentionPolicy>,
       #[serde(default)]
       pub metadata_version: u64,
   }

   pub struct SyncWorkspaceMetadataResponse {
       pub workspace_id: String,
       pub synced: bool,
       pub goal_changed: bool,
       pub synced_at: String,
   }
   ```
2. Agent RPC（`agent_rpc.rs`）新增受集群令牌保护的路由：`POST /agent/v1/workspaces/{ws_id}/metadata/sync`。
3. Control 侧 `patch_workspace` 当检测到 `name`、`common_goal`、`retention_policy` 任一变更且工作区绑定节点 `ONLINE/HEALTHY` 时，异步/短超时（5s）发送 `SyncWorkspaceMetadataRequest`。
4. Agent 收到请求后更新内存 `HostedWorkspaceRuntime` 字段，如 `common_goal` 发生实质变化则置位 `g.pending_goal_anchor_refresh = true`，并触发一次持久化写入 `.taskflow/context.json`（保留既有 `retained_files_hashes` 与 `shared_facts`）。

---

### 3.2 模块二：轮次目标锚定注入（Goal & Contract Anchor）

#### 触发条件与防重复策略
在 `session_supervisor.rs`（`HostedWorkspaceRuntime` 内存状态 + prompt 拼装逻辑 `~L6965-L7035`）维护工作区/会话维度锚定游标：
- 触发注入的 **4 类事件**：
  1. 会话首轮（`turn_index == 1`）；
  2. 会话压缩/迁移恢复（`bootstrap.is_some()`）；
  3. 当前 `item_id` 与该会话上次注入的 `last_anchored_item_id` 不同（即派发了新任务项或新草案，常会话下同一对话追问不会重复注入）；
  4. Control 热更新了 `common_goal`（`pending_goal_anchor_refresh == true`）。

#### 锚点内容结构（严格 `<= 1200` 字符）
```text
[TaskFlow Goal & Contract Anchor]
- Workspace Goal: <common_goal clipped to 320 chars>
- Authoritative Contract: Check `README.md` and `artifacts/product_spec_and_ui_invariants.md` before changing existing architecture, UI flows, or security rules.
- Active Scope: task=<task_id> item=<item_id> draft=<draft_id or ->
- Key Acceptance: <first <=3 unchecked action items or task name, clipped to 320 chars>
- Harvest Contract: Conclude with a concise `taskflow-harvest` JSON block (scope, goal_alignment, summary, deliverables, verification, open_items) and keep conclusions at the end of your reply.
```

#### 前置提示剥离兼容
在 [`session_supervisor.rs#L5668-L5688`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-agent-mods/src/session_supervisor.rs#L5668-L5688) 的 `strip_injected_prompt_preamble` 增加 `trimmed.starts_with("[TaskFlow Goal & Contract Anchor]")` 识别，确保控制台用户消息气泡与恢复摘要仅展示原始 `[Current Instruction]` 内容。

---

### 3.3 模块三：结构化轮次回收契约与 `main` 摘要精确归属修复

#### 1. 结构化 `TurnHarvestRecord` 模型（`crates/taskflow-proto/src/model.rs`）
```rust
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TurnHarvestRecord {
    #[serde(default)]
    pub scope: Option<String>,
    /// "PASS" | "INTENTIONAL_CHANGE" | "PARTIAL" | "BLOCKED"
    #[serde(default)]
    pub goal_alignment: Option<String>,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub deliverables: TurnHarvestDeliverables,
    #[serde(default)]
    pub verification: Vec<String>,
    #[serde(default)]
    pub open_items: Vec<String>,
    #[serde(default)]
    pub parsed_from_block: bool,
}
```
- **提取规则**：
  1. 在 `session_supervisor.rs` 记录单轮内最后一个自然输出分段 `last_segment_text`（每次出现新的 `TOOL_CALL` 后清空累积分段，使最终 `assistant_chunks` 保留整轮全文供对话回看，而 `last_segment_text` 仅保留最终一轮总结段）；
  2. 从末尾反向扫描最新的 ```` ```taskflow-harvest ... ``` ```` JSON 代码块；若合法解析且经 `SecretRedactor` 脱敏、总体体积 `<= 8 KiB`，生成 `TurnHarvestRecord { parsed_from_block: true, .. }`；
  3. 若 Agent 未输出该块（向后兼容历史模式），自动回退为对 `last_segment_text` 做**尾部优先收口提取（tail-biased `<= 1200` chars，跳过前导思考/过程废话）**，设置 `parsed_from_block: false`。
- **Outcome JSON 落盘升级**：
  - `.taskflow/outcomes/<task_id>.json` 与上报的 `structured_outcome` 保留原有 `response_preview`（改用更准确的最终结论摘要，不再取第 1 个过程片段），并新增 `turn_harvest: TurnHarvestRecord` 与 `turn_index` / `turn_id` 字段。

#### 2. 修复 `main` 常会话回收串台（`subsession_lifecycle.rs`）
- **问题根因**：[`dispatch_prepared_main_turn`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-control-mods/src/subsession_lifecycle.rs#L1136) 复用 `main` 常会话的 `SessionIdle` 项时，多轮派生验收共用同一个 `main_review_item_id`。
- **修复方案**：
  1. 在 `AgentTurnSubmitted` / `ReportItemStatus` 中携带单轮单调递增 `turn_seq`（或唯一 `turn_id`）；
  2. `subsession_lifecycle.rs` 为每次 `MAIN_RECLAIMING` 派发记录精确的 `expected_main_turn_seq`（存储在 `draft_entries.main_review_turn_seq`），仅当回传状态匹配的 `turn_seq` 或该轮明确携带的 `draft_id` 时，才提取对应的本轮 `turn_harvest.summary` / 末段结论作为 `main_review_summary`；
  3. 在 `.taskflow/context.json` 新增有界队列字段 `shared_facts.recent_deliveries`（仅保留最近 **20** 条，含 `task_id` / `draft_id` / `summary` / `data_repo_head_sha` / `completed_at`），严控 `context.json` 体积在数十 KB 内，防止上下文文件线性膨胀。

---

### 3.4 模块四：两阶段交付写回与提交/发版刷新闭环

为消除 `DRAFT.md` / `artifacts/` 在提交推送或发布版本后的状态滞后，将工作区交付同步明确拆分为两阶段：

1. **阶段 A（`EXEC_DONE`：任务项完成即触发）**：
   - `refresh_draft_handover_status_if_linked` 升级：优先写入 `turn_harvest.summary`、`verification`、`open_items`（替代旧版截取的中间播报），并标注数据仓库当时状态（`clean` / `dirty N files`，若尚未提交则显式标为 `pending_commit @ <sha>`）。
2. **阶段 B（`DELIVERED`：提交推送 / 发版后触发刷新）**：
   - Control 新增接口 **`POST /api/v1/workspaces/{ws_id}/sync-delivery-state`**：
     - 入参：`{ "draft_ids": ["DRF-..."], "release_tag": "v0.2.0-rc.xx", "commit_sha": "可选，不传则实时探测数据仓 HEAD", "summary_note": "..." }`；
     - 执行动作：
       1. 实时检查工作区在线 `$TASKFLOW_DATA_DIR` 的 `HEAD SHA`、`branch` 与 `dirty_count`，更新 DB 与 `.taskflow/context.json` 的 `process_data_anchor`；
       2. 对指定的（或关联本次提交范围内仍为 `DISPATCHED / AWAITING_REVIEW` 的）工作区交接 `drafts/<id>/DRAFT.md`，通过 BuiltinGit 原位更新其 `<!-- taskflow:execution-status:... -->` 块中的最新 `数据仓库分支 / Commit`、`发布版本标签`（保留 `## 原始记录（只读留存）` 与正文不动）；
       3. 可选生成一份统一 Markdown 交付索引摘要供一键更新 `artifacts/delivery_status_and_release_checklist.md`。
   - 前端入口：在工作区详情及控制台 Git 状态胶囊旁提供「同步交付状态（Sync Delivery）」操作入口（也可在自动化发版收尾脚本末尾调用）。

---

### 3.5 模块五：证据化 `auto_review` 升级

在 [`draft_triage.rs#L2708-L2805`](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/.workdata/WS-20261208-30A0A3/crates/taskflow-control-mods/src/draft_triage.rs#L2708-L2805) 对 `review_completed_draft_execution` 进行证据升级：
1. **输入证据扩充（带严格字节预算 `<= 12 KB`）**：
   - 原有 `draft.raw_content` + `action_items`；
   - 新增结构化 **`turn_harvest`**（`goal_alignment`、`deliverables`、`verification`、`open_items`）；
   - 从在线 Agent 只读获取当轮/最新状态快照摘要：`data_repo.dirty_count` / `ahead_count` / `branch` 与受控 `git diff --stat`（若可安全读取，超 4KB 截断）。
2. **严格判定策略**：
   - 若 `turn_harvest.open_items` 非空，或 `goal_alignment` 为 `PARTIAL / BLOCKED`，或存在明确声明未执行的检查项，则无需盲猜即可判定 `passed = false` 并生成精准 `followup_instruction`；
   - 若 `verification` 显示核心门禁已通过且 `action_items` 无实质缺口，则标记 `last_review = PASSED` 并保持处于 **`AWAITING_REVIEW` 等待人工最终确认**（严守红线，永不自动 `COMPLETED`）。
3. **配置灵活性**：在 `workspaces` 或 `DraftTriageSettings` 保持可配置开关（默认仍允许全局开关控制，支持对重要开发工作区单独启用证据化自动初审）。

---

### 3.6 模块六：回收完备性对账审计（Harvest Audit）与控制台展示

#### 后端接口与 5 项健康度检查
新增接口 **`GET /api/v1/workspaces/{ws_id}/harvest-audit`**（由 `control_http.rs` 实现，结果按工作区缓存在内存或写入轻量审计状态，无阻塞计算）：

| 检查维度 | 判定逻辑 | 状态分类 |
| --- | --- | --- |
| `outcome_integrity` | 检查最近完成的 `N=10` 个任务项是否存在 `.taskflow/outcomes/<tid>.json` 或有效 `structured_outcome`，且非空/非过程截断 | `OK` / `WARN`（missing 或无结构化摘要） |
| `draft_action_sync` | 检查关联本工作区且 `dispatched_item` 已 `COMPLETED` 的 `DISPATCHED` 草案，是否带有未核验/待结单提醒或旧基线 Commit | `OK` / `INFO`（待人工结单 `M` 条） |
| `data_repo_anchor_parity` | 比对 `.taskflow/context.json` 的 `process_data_anchor` 与实测在线 `data_repo_head_sha` / `branch` 是否一致、且工作区分支配置不冲突 | `OK` / `WARN` |
| `tmp_dir_cleanliness` | 调用已有 `/agent/v1/workspaces/{ws_id}/tmp/stats` 统计临时目录（排除 `chat-attachments/` 活跃文件）；超过阈值（如 > 50 MB 或 24h 过期调试目录）提示可一键清理 | `OK` / `WARN` |
| `orphan_subsessions` | 检查是否存在关联任务已终态但尚未回收销毁的 `draft-*` 或超期未审批 `sub-*` | `OK` / `WARN` |

综合健康状态枚举：**`HEALTHY`**（全绿）、**`ATTENTION`**（存在待人工结单草案或可清理缓存）、**`DRIFT`**（存在配置漂移、锚点不一致或孤儿会话/缺失 outcome）。

#### 前端交互（不增加主布局负担）
- **控制台顶栏 / 详情抽屉胶囊**：紧邻现有 Git 状态胶囊展示紧凑「回收审计：`健康` / `待确认 (N)` / `存在偏差`」徽章；
- 点击弹窗/抽屉展示 5 项核查清单及快捷操作按钮（例如一键清理 `tmp`、跳转到待结单草案筛选页、或触发 `sync-delivery-state`）。

---

## 四、数据模型与 SQLite 迁移规划

新增迁移文件：`crates/taskflow-storage/migrations/0017_v25_goal_anchor_and_harvest_audit.sql`：

```sql
-- 0017_v25_goal_anchor_and_harvest_audit.sql
ALTER TABLE workspaces ADD COLUMN metadata_version BIGINT NOT NULL DEFAULT 1;
ALTER TABLE workspaces ADD COLUMN last_harvest_audit_json TEXT NULL;
ALTER TABLE workspaces ADD COLUMN last_harvest_audited_at TEXT NULL;

ALTER TABLE draft_entries ADD COLUMN main_review_turn_seq BIGINT NULL;
ALTER TABLE draft_entries ADD COLUMN delivered_commit_sha TEXT NULL;
ALTER TABLE draft_entries ADD COLUMN delivered_release_tag TEXT NULL;

ALTER TABLE task_items ADD COLUMN turn_harvest_json TEXT NULL;
```

说明：全部为可空列或带安全默认值，支持旧库原地平滑升级与向后兼容反序列化（所有新增 Rust 字段均带 `#[serde(default)]`）。

---

## 五、分阶段实施路线与验收测试矩阵

### 5.1 分阶段落地计划
1. **Phase 0（已伴随本设计同步落地 — 路径 A 治理与前端门禁）**：
   - 工作目录生效契约 [product_spec_and_ui_invariants.md](file:///home/rangh/.taskflow/agent/workspaces/desktop-algmm1r-wsl-3628d8/workspaces/WS-20261208-30A0A3/artifacts/product_spec_and_ui_invariants.md)；
   - 数据目录零依赖前端回归套件 `$TASKFLOW_DATA_DIR/frontend/tests/*.test.mjs` 与 `.github/workflows/ci.yml` 门禁集成。
2. **Phase 1（目标热同步与轮次锚点）**：
   - 实现 `0017` 迁移、`SyncWorkspaceMetadataRequest`、`patch_workspace` 热同步、`[TaskFlow Goal & Contract Anchor]` 注入与 `strip_injected_prompt_preamble` 剥离。
3. **Phase 2（结构化 `TurnHarvest` 与 `main` 防串台）**：
   - 实现 `session_supervisor.rs` 末段收敛提取 + `taskflow-harvest` 解析、`main_review_turn_seq` 精确归属修复、`shared_facts.recent_deliveries` 有界滚动。
4. **Phase 3（两阶段交付回刷、证据化 `auto_review` 与 `harvest-audit`）**：
   - 实现 `POST /sync-delivery-state`、证据化 `review_completed_draft_execution`、`GET /harvest-audit` 与控制台审计徽章。

### 5.2 自动化验收测试矩阵（实施时必配）

| 层次 | 新增测试名（规划） | 核心覆盖断言 |
| --- | --- | --- |
| `taskflow-agent-mods` 单测 | `goal_anchor_injects_on_new_item_and_metadata_change_and_strips_cleanly` | 同一 `item_id` 追问不重复注入；切换 `item_id` 或热更新 `common_goal` 立即注入；前端气泡剥离还原干净指令 |
| `taskflow-agent-mods` 单测 | `extract_turn_harvest_prefers_final_segment_over_midturn_chatter` | 首段含“正在排查…”中间状态时，仍准确提取文末 `taskflow-harvest` 块与结论并做密钥脱敏 |
| `taskflow-storage` 测试 | `draft_main_review_turn_seq_prevents_cross_turn_summary_mixup` | `main` 常会话连续多轮验收不同草案时，`main_review_summary` 绝不串台 |
| `taskflow-control-mods` E2E | `e2e_v25_patch_metadata_hot_sync_and_harvest_audit` | `patch_workspace` 即时刷新在线 `.taskflow/context.json`；`harvest-audit` 准确识别漂移、孤儿缓存与恢复全绿 |
| `taskflow-control-mods` E2E | `e2e_v25_evidence_based_auto_review_and_two_stage_delivery_sync` | 缺漏触发 `auto-followup`，补齐后进 `AWAITING_REVIEW`（不自动结单）；`sync-delivery-state` 回刷 `DRAFT.md` 提交 SHA 与版本号且不破坏原始记录 |
| 前端回归 (`node --test`) | `frontend/tests/preview_and_console.test.mjs`、`console_attach_and_draft_directives.test.mjs` | 已先行落地：覆盖多格式安全预览、CSP、队列刷新、在线状态判定与前导符解析 |

---

## 六、兼容性与安全回滚边界

- **向后兼容**：旧版 Agent（未携带 `turn_harvest` 或不响应 `/metadata/sync`）下，Control 端回退兼容 `response_preview`，`patch_workspace` 同步失败仅记告警不影响 DB 主更新。
- **可控开关与回滚**：轮次锚点注入与证据化 `auto_review` 均通过配置开关控制，紧急情况可在配置层关闭，零数据损坏风险；SQLite `0017` 迁移仅增列不删改旧列。
- **人工底线**：保留并强化“任务完成停留在 `AWAITING_REVIEW`、必须经人工确认方进入 `COMPLETED`”的契约规则。
