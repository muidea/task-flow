# TaskFlow v2.5 增量详细设计与交互规格说明书：上下文分级与权重裁决、多轮目标防偏离及全链路准确回收方案

> **版本基线**：`v0.2.0-rc.49`（`master` @ `a413143`，仓库文档同步至 `de0250f`）  
> **文档性质**：专项增量详细设计与交互规格说明书（数据仓归档路径：`docs/design_v2.5_goal_alignment_and_turn_harvest.md`；工作区契约锚点：`artifacts/product_spec_and_ui_invariants.md`）  
> **文档状态**：已随 `v0.2.0-rc.50` 完成核心落地，并经 `v0.2.0-rc.51` 补齐 5 项符合性修复与全轮评审（P0+P1+P2）收口验证

---

## 一、背景问题与实测断层定位

在多轮持续迭代的长周期工作区中，随着 ACP 对话推进到数十甚至数百轮、多个任务与派生子会话流转，当前 `v0.2.0-rc.49` 在**全局目标防偏离**、**上下文层级隔离**与**轮次信息准确回收**三个维度暴露出 8 处可复现的架构断层：

### 1.1 源码与运行态实测证据清单

| 断层编号 | 现象与后果 | 源码位置与实测证据（`v0.2.0-rc.49`） |
| --- | --- | --- |
| **G-01** | **目标约束不会随轮次与长对话持续锚定** | [`session_supervisor.rs#L6965-L7035`](../crates/taskflow-agent-mods/src/session_supervisor.rs#L6965-L7035)：仅在 `turn_index == 1` 或重启/迁移恢复（`bootstrap.is_some()`）时注入 `[TaskFlow Directory Layout]`；`HostedWorkspaceRuntime` 虽持有 `common_goal`、`shared_facts_pending`、`completed_task_refs`，却从未按轮次注入 ACP Prompt。长常会话在同一 `item_id` 下推进数十轮产生进程内上下文压缩时，极易丢失全局红线。 |
| **G-02** | **工作空间上下文缺少分级与权重裁决** | 工作区 `artifacts/`、`drafts/`、`README.md` 与 `outcomes/` 在上下文中缺乏权重区分：全局宪法/UI 红线、当前激活任务及命中特性文档、活跃交付记忆、以及已过期历史排查报告混杂，既稀释总目标注意力，又容易让历史状态（如过时的“待评审/未提交”）误导后续轮次。 |
| **G-03** | **Outcome 摘要截取首段过程播报，丢失最终结论** | [`session_supervisor.rs#L7740-L7757`](../crates/taskflow-agent-mods/src/session_supervisor.rs#L7740-L7757)：直接对整轮拼接字符串执行 `assistant_chunks.chars().take(1200)`；实测多份 `.taskflow/outcomes/TSK-*.json` 的 `response_preview` 仅截留首段“正在收集取证数据…”，末尾最终交付结论被丢弃。 |
| **G-04** | **工作区配置热更新未同步至在线节点与 `context.json`** | [`control_http.rs#L1415-L1490`](../crates/taskflow-control-mods/src/control_http.rs#L1415-L1490)：`patch_workspace` 仅在修改 `process_data_store` 时调用 `/agent/v1/workspaces/{ws_id}/data-repo/config`；实测 Control DB 更新 `retention_policy.allow_globs` 后，在线 `.taskflow/context.json` 仍保留旧过滤规则。 |
| **G-05** | **`main` 常会话验收回收跨轮次串台** | [`subsession_lifecycle.rs#L569-L584`](../crates/taskflow-control-mods/src/subsession_lifecycle.rs#L569-L584) 与 [`#L278-L290`](../crates/taskflow-control-mods/src/subsession_lifecycle.rs#L278-L290)：`main` 常会话复用同一 `main_review_item_id` 且仅依赖秒级 `mitem.updated_at < latest_draft_updated_at` 判别完成；在同秒完成或 `SendTurn` 状态竞争时，会误抓取同一常会话旧轮次输出（例如实测 `draft-2215c6` 写入了同常会话的旧版发版摘要）。 |
| **G-06** | **两阶段交付状态脱节，已发版文档滞留“未提交”** | [`subsession_lifecycle.rs#L1582-L1692`](../crates/taskflow-control-mods/src/subsession_lifecycle.rs#L1582-L1692)：`refresh_draft_handover_status_if_linked` 仅在任务项结束瞬间回写当时尚未提交的数据仓 Commit SHA，缺乏提交推送与发布打标后的二阶段联动回刷能力。 |
| **G-07** | **`auto_review` 仅凭截断文本判断且缺乏客观证据** | [`draft_triage.rs#L2708-L2805`](../crates/taskflow-control-mods/src/draft_triage.rs#L2708-L2805) 与 [`state_ledger.rs#L1976-L2070`](../crates/taskflow-control-mods/src/state_ledger.rs#L1976-L2070)：开启后仅依据 `response_preview` 评估是否遗漏，无法获取结构化 `TurnHarvestRecord`、实际 `git diff --stat` 与测试结果证据，也无T0/T1/T2分层判定规则。 |
| **G-08** | **前端回归门禁跨平台覆盖缺口** | [`ci.yml#L30-L33`](../.github/workflows/ci.yml#L30-L33) 在 `v0.2.0-rc.49` 基线仅检查 `api.js` / `app.js` 语法，漏检 `drafts.js` 且未纳入行为/安全回归测试（作为 Phase 0 已先行通过 `frontend/tests/run.mjs` 补齐）。 |

---

## 二、总体架构与设计原则（G1–G7）

- **G1（上下文四级分级与权重保底）**：建立 **T0（核心宪法，权重 100） / T1（当前任务与特性焦点，权重 80） / T2（活跃交付记忆，权重 50） / T3（历史归档与瞬时过程，权重 10）** 模型，通过**分槽位预算拼装器**保证 T0 永不被局部细节挤占或静默覆写。
- **G2（增量轻锚定与前后端同构无痕剥离）**：受控 `[TaskFlow Goal & Contract Anchor]` 按槽位控制总量 `<= 1600` 字符，按需触发并在长常会话按周期重锚；前后端同步识别并剥离锚点前缀，不污染消息气泡。
- **G3（热同步绝不破坏 BuiltinGit 状态机）**：`patch_workspace` 同步元数据仅更新 Agent 内存态并触发标准 `checkpoint_push` 落盘，严禁裸写被 Git 跟踪的 `.taskflow/context.json`。
- **G4（UUID `turn_id` 精确归属 + 末段环形收敛提取）**：用 Control 下发的 UUID `main_review_turn_id` 取代秒级时间戳比较，根除 `main` 回收串台；Outcome 优先提取经占位符与作用域校验的结构化 `taskflow-harvest` 块，并配合 3 段环形文本缓冲消除 `TOOL_CALL` 误清空。
- **G5（两阶段交付闭环与所有权隔离）**：Control 通过并发锁与状态门禁下刷 `DRAFT.md` 交付 Commit/Tag；`.taskflow/context.json` 的 `process_data_anchor` 仍由 Agent 权威维护，双方不抢写。
- **G6（证据化且分权重的 `auto_review`，严守人工终验红线）**：结合只读 `/git-status?include_diff_stat` 与 `TurnHarvestRecord` 分层评估，**绝不自动将 `DISPATCHED` 草案标为 `COMPLETED`**。
- **G7（事件失效驱动的低开销 `harvest-audit`）**：默认读缓存并在关键生命周期事件失效，仅显式请求时实时探针，离线安全降级为 `SKIPPED`。

---

## 三、核心设计：工作空间上下文分级与权重裁决体系（T0–T3）

### 3.1 四级上下文分层定义与权重矩阵

| 层级 | 定位与职责 | 权重与冲突裁决 | 承载载体（工作目录 / Control） | 注入策略与字符槽位预算 | 生命周期与流向 |
| --- | --- | --- | --- | --- | --- |
| **T0 · 核心宪法层**<br>*(Charter & Invariants)* | 项目整体目标、不可变架构/安全红线、核心 UI/交互契约 | **权重 100（最高 / 硬保底）**<br>T1/T2 冲突时以 T0 为准；若确需变更既定契约，须在回收中显式声明 `INTENTIONAL_CHANGE` 并同轮更新 T0 文档 | - Control `common_goal`<br>- `artifacts/product_spec_and_ui_invariants.md`（或 `tier0_charter_files`） | **保底必注槽位：`500` 字符**<br>任何裁剪阶段均**不得裁剪 T0** | 长期常驻，仅随架构演进显式修订 |
| **T1 · 任务与特性焦点层**<br>*(Active Task & Feature Focus)* | 当前正在处理的任务/草案目标、未勾行动项、命中的功能特性规范与回归守卫 | **权重 80（高 · 受 T0 约束）**<br>决定本轮开发范围、目标页面/模块与验收测试；按特性动态按需挂载，屏蔽无关模块文档 | - 当前 `TaskItem` / `drafts/<DRF-ID>/DRAFT.md`<br>- `subsessions/<sub_id>/BRIEF.md`<br>- 命中 `feature_context_map` 的 1–3 份专题设计及测试路径 | **焦点配额槽位：`750` 字符**<br>仅挂载当前命中特性，不挂载全量专题 | 完成后结论**晋升至 T2**，原始焦点卸出活跃注入 |
| **T2 · 活跃交付记忆层**<br>*(Active Delivery Memory)* | 工作区当前全景基线、最新发布版本、近期交付一行摘要与未闭环项（`open_items`） | **权重 50（中 · 只读参考）**<br>维持跨轮连续性，防止重复踩坑或遗忘未闭环待办 | - `README.md`<br>- `artifacts/delivery_status_and_release_checklist.md`<br>- `.taskflow/context.json` `shared_facts.recent_deliveries`（有界 20 条） | **记忆配额槽位：`350` 字符**<br>仅注入版本基线 + 最近 3 条交付/未闭环 + 文件路径索引；超限时优先裁剪此层 | 有界 FIFO 滚动，超限自然下沉至 T3 |
| **T3 · 历史归档与瞬时层**<br>*(Archive & Ephemeral Scratch)* | 已结单草案、历史排查报告、旧版增量设计（`v1.x–v2.x`）、完整 `outcomes/*.json`、`sessions/*.jsonl`、`$TASKFLOW_TMP_DIR/*` | **权重 10（低 · 默认零注入）**<br>仅供溯源查证，禁止自动塞入常规 Prompt 防止过时信息误导 | - 已结单 `drafts/`、`artifacts/report_*.md`、旧 `docs/design_*.md`<br>- `.taskflow/outcomes/*.json`、`.taskflow/sessions/*.jsonl`<br>- `$TASKFLOW_TMP_DIR/*` | **默认预算：`0` 字符**<br>仅在 T1 显式 `context_files` 点名、重启压缩恢复或 Agent 按需检索时读取 | 随清理/销毁/截断策略自动归档回收 |

### 3.2 工作区上下文清单（`WorkspaceContextManifest`）

在工作区配置（Control DB `workspaces.context_manifest_json` 与运行期内存 `HostedWorkspaceRuntime`）引入轻量声明模型（缺省全部提供开箱即用默认值）：

```rust
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FeatureContextEntry {
    pub feature_key: String,              // 如 "console-ui" / "draft-inbox"
    #[serde(default)]
    pub match_keywords: Vec<String>,      // 匹配任务名、草案标签、文件路径前缀
    #[serde(default)]
    pub spec_files: Vec<String>,          // T1 动态挂载的工作区/数据仓相对文档
    #[serde(default)]
    pub test_commands: Vec<String>,       // 建议或必跑特性守卫命令
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceContextManifest {
    #[serde(default = "default_tier0_files")]
    pub tier0_charter_files: Vec<String>, // 默认 ["artifacts/product_spec_and_ui_invariants.md"]
    #[serde(default = "default_tier2_files")]
    pub tier2_index_files: Vec<String>,   // 默认 ["README.md", "artifacts/delivery_status_and_release_checklist.md"]
    #[serde(default)]
    pub feature_context_map: Vec<FeatureContextEntry>,
    #[serde(default = "default_reanchor_turn_interval")]
    pub reanchor_turn_interval: u32,      // 同 item 长会话周期重锚轮次，默认 10
    #[serde(default = "default_reanchor_delta_bytes")]
    pub reanchor_delta_bytes: u64,        // 累计输出增量阈值，默认 131072 (128 KiB)
}
```

### 3.3 分槽位预算拼装器与 `main` / `sub-*` 差异化视图

1. **分槽位拼装（`Budgeted Anchor Composer`）**：
   - 控制总锚点 `<= 1600` 字符（按 **T0=500 / T1=750 / T2=350** 独立截断拼接），彻底杜绝单一过长描述挤掉 T0 核心目标；
   - **T1 特性匹配逻辑**：基于当前 `TaskItem.name`、关联草案 `title / tags / organized_summary` 及 `SubsessionBrief` 对 `feature_context_map` 做大小写不敏感匹配，最多取命中度最高的 2 项特性，附带其 `spec_files` 与 `test_commands`。
2. **会话角色差异化注入**：
   - **主会话 `main`（全局统筹与验收）**：注入 **T0（完整摘要）+ T1（当前任务/特性焦点）+ T2（活跃交付与 `open_items`）**；
   - **受控子会话 `sub-*`（专注定向实施）**：注入 **T0（精简红线摘要防越界）+ 专属 T1（`subsessions/<sub_id>/BRIEF.md` 与显式 `context_files`）**，省略无关 T2/T3 背景，提升执行信噪比；
   - **临时草案子会话 `draft-*`**：同定向任务，仅注 **T0 红线 + 该草案 T1 焦点**，完成后回交 `main` 做 T0/T2 对齐验收。

---

## 四、分模块详细设计（已整合全部 P0/P1 评审修订）

### 4.1 模块一：工作区配置热同步（Control → Agent · 消除 `.taskflow/context.json` 同步冲突）

- **协议扩展**（[`crates/taskflow-proto/src/agent.rs`](../crates/taskflow-proto/src/agent.rs)）：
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
      pub context_manifest: Option<WorkspaceContextManifest>,
      #[serde(default)]
      pub metadata_version: i64,
  }

  pub struct SyncWorkspaceMetadataResponse {
      pub workspace_id: String,
      pub synced: bool,
      pub goal_changed: bool,
      pub checkpoint_triggered: bool,
      pub synced_at: String,
  }
  ```
- **Agent RPC 与 BuiltinGit 安全同步规则（修复 P0-1）**：
  1. Control [`patch_workspace`](../crates/taskflow-control-mods/src/control_http.rs#L1415-L1490) 在 `name`、`common_goal`、`retention_policy` 或 `context_manifest` 任意更新时递增 `workspaces.metadata_version`，若绑定节点 `ONLINE/HEALTHY` 则 5s 超时异步发送 `POST /agent/v1/workspaces/{ws_id}/metadata/sync`。
  2. Agent **仅更新内存 `HostedWorkspaceRuntime` 对应字段**，当 `common_goal` 或 `context_manifest.tier0_charter_files` 发生变化时置位 `g.pending_goal_anchor_refresh = true`。
  3. **严禁直接裸写工作树中的 `.taskflow/context.json`**（否则会在 [`git_workspace.rs#L6190-L6195`](../crates/taskflow-agent-mods/src/git_workspace.rs#L6190-L6195) 的 `sync_files` 阶段被 `git checkout -- .taskflow/context.json` 静默回滚）；仅当工作区处于 `IDLE` 时触发一次标准轻量 checkpoint（经由 Git 提交推送刷新 `.taskflow/context.json` 与 `context_revision`），若当前 `ACTIVE` 则随本轮结束 checkpoint 自然持久化入库。

---

### 4.2 模块二：轮次目标锚定注入与前后端同构无痕剥离（修复 P0-2）

- **5 类注入触发条件**（维护于 `HostedWorkspaceRuntime` 按 `session_key` 的锚定游标）：
  1. 会话首轮（`turn_index == 1`）；
  2. 进程重启或跨节点迁移恢复（`bootstrap.is_some()`）；
  3. 当前任务项切换（`item.item_id != last_anchored_item_id`）；
  4. **T0 变更触发**：`pending_goal_anchor_refresh == true` 或在线检查到 `tier0_charter_files`（如 `artifacts/product_spec_and_ui_invariants.md`）文件哈希/mtime 相比上次注入已发生变化；
  5. **长常会话周期重锚触发**：同一 `item_id` 上距离上次注入已历经 `>= reanchor_turn_interval` 轮（默认 10 轮）或本轮前累计会话日志增量 `>= reanchor_delta_bytes`（默认 128 KiB）。
- **锚点模板（严格按 T0/T1/T2 槽位预算截断）**：
  ```text
  [TaskFlow Goal & Contract Anchor]
  [T0 Charter (Weight 100)] Goal: <common_goal> | Must obey: <tier0_charter_files> (no silent violation of architecture, CSP/redaction, queue/preview UI invariants, or manual draft completion).
  [T1 Scope (Weight 80)] task=<task_id> item=<item_id> draft=<draft_id|-> | Matched features: <feature_keys & spec_files> | Guard: <test_commands> | Accept: <first <=3 unchecked items>
  [T2 Memory (Weight 50)] Index: <tier2_index_files> | Recent: <up to 3 compact deliveries & open_items>
  [Harvest Contract] If this turn completes a task/sub-step, end with a `taskflow-harvest` JSON block (scope, goal_alignment, summary, deliverables, verification, open_items).
  ```
- **前后端同构剥离（修复 P0-2 遗漏）**：
  - 后端 [`strip_injected_prompt_preamble`](../crates/taskflow-agent-mods/src/session_supervisor.rs#L5668-L5688) 新增 `trimmed.starts_with("[TaskFlow Goal & Contract Anchor]")`；
  - 前端 [`splitAcpUserPrompt` 与 `summarizeInjectedContextTags`](../frontend/src/app.js#L4227-L4252) 同步加入 `trimmedStart.startsWith('[TaskFlow Goal & Contract Anchor]')` 剥离规则，并在上下文折叠标签增加 `目标契约锚点`，确保用户消息气泡与历史回放始终干净。

---

### 4.3 模块三：结构化轮次回收契约与 UUID `turn_id` 防串台（修复 P0-3 & P0-4）

#### 1. 结构化 `TurnHarvestRecord` 模型与安全提取规则（[`crates/taskflow-proto/src/model.rs`](../crates/taskflow-proto/src/model.rs)）
```rust
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct TurnHarvestDeliverables {
    #[serde(default)]
    pub workspace_docs: Vec<String>,
    #[serde(default)]
    pub data_repo_commit: Option<String>,
    #[serde(default)]
    pub release_tag: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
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
    pub source_kind: String, // "STRUCTURED_BLOCK" | "FINAL_SEGMENT"
}
```
- **3 段非空文本环形缓存 + 严格解析（修复 P0-3）**：
  1. 在 `session_supervisor.rs` 单轮流式循环中不再在每次 `TOOL_CALL` 时粗暴覆盖丢弃前文，而是维护最近 **3 个非空自然输出文本分段 `recent_text_segments: VecDeque<String>`**（单段有界限制）。若最后一段有效文本长度 `< 40` 字符（例如调收尾工具后的“已完成。”），自动合并或回退前一段有效总结文本；
  2. 从文末反向匹配最后一个 ```` ```taskflow-harvest ... ``` ```` JSON 代码块，执行 **4 项校验**：
     - 总体体积 `<= 8 KiB` 且经 `SecretRedactor` 脱敏；
     - 为合法 JSON 且必填字段 `summary` 非空；
     - 拒绝包含已知文档占位符（如 `"TSK-xxxxxxxx"`、`"PASS | INTENTIONAL_CHANGE"`、`"artifacts/xxx.md"`）；
     - 若存在 `scope`，须与当前轮次 `task_id` / `item_id` / `draft_id` / `sub_id` 兼容；
  3. 通过校验则写入 `source_kind = "STRUCTURED_BLOCK"`；任意一项不满足即自动降级为从末尾有效分段提取（`source_kind = "FINAL_SEGMENT"`，`<= 1200` chars，跳过纯过渡语句），同时将精准 `summary` 填充至 `response_preview`，替换现行 [`session_supervisor.rs#L7740-L7757`](../crates/taskflow-agent-mods/src/session_supervisor.rs#L7740-L7757) 的首部截断逻辑。

#### 2. 基于 UUID `main_review_turn_id` 根治 `main` 常会话串台（修复 P0-4）
- **根因纠正**：[`reconcile_main_reclaiming_drafts`](../crates/taskflow-control-mods/src/subsession_lifecycle.rs#L569-L584) 当前通过比较秒级 `mitem.updated_at < latest_draft_updated_at` 猜测 `main` 是否结束，在 `SendTurn` 状态竞争或同一秒内触发时必然读取旧轮 `structured_outcome`。
- **精确归属机制**：
  1. 在 `dispatch_prepared_main_turn` 为每次 `MAIN_RECLAIMING` 派发生成唯一 UUID 字符串 **`main_review_turn_id`**（如 `"trv_<uuid>"`），持久化至 `draft_entries.main_review_turn_id`，并通过 `SendTurn / TaskItem.driver_config.turn_id` 传入 Agent；
  2. Agent 执行完成后在 `ReportItemStatus` 及 `.taskflow/outcomes/<tid>.json` 中原样携带 `turn_id`；
  3. [`handle_report_item_status_subsession_lifecycle`](../crates/taskflow-control-mods/src/subsession_lifecycle.rs#L2110) 与 `reconcile_main_reclaiming_drafts` 仅当 `reported_turn_id == draft.main_review_turn_id`（或 `mitem.structured_outcome["turn_id"]` 精确匹配）时才结算验收与提取 `main_review_summary`，彻底移除秒级时间戳猜测。
- **有界 T2 记忆沉淀与历史只读兼容（P2-2）**：
  - 每轮完成在 `shared_facts.recent_deliveries` 追加或更新精简条目（严格裁剪最近 **20** 条，`summary <= 240` chars）；
  - 对存量历史上已写入 `.taskflow/context.json` 的旧版 `reclaimed_subsessions`（如 `draft-2215c6`）保持只读向后兼容，不做破坏性全量重写。

---

### 4.4 模块四：两阶段交付写回与并发安全约束（修复 P1-1）

1. **阶段 A（`EXEC_DONE`）**：`refresh_draft_handover_status_if_linked` 写入结构化 `turn_harvest.summary`、`verification`、`open_items`，当数据仓存在未提交变更时显式标注 `pending_commit @ <sha>`，不伪造已发布状态。
2. **阶段 B（`DELIVERED` · `POST /api/v1/workspaces/{ws_id}/sync-delivery-state`）**：
   - **鉴权与校验**：强制 `check_admin_auth`，入参 `commit_sha`（若提供）须满足 `^[0-9a-f]{7,40}$`，`release_tag` 禁止换行与控制字符且 `<= 64` 字符，逐个草案获取 `DispatchDraftGuard`；
   - **工作区并发门禁**：若工作区处于 `ACTIVE`、`AWAITING_INPUT` 或 `MIGRATING`，**仅落库 DB 中的 `draft_entries.delivered_commit_sha` / `delivered_release_tag` 并标记待刷新**（避免 Control 直接通过 BuiltinGit 改写 `DRAFT.md` 与正在运行的工作区同步竞争产生 `PENDING_SYNC`），待工作区进入 `IDLE` 时再通过统一 Ops 提交安全回刷 `DRAFT.md` 的 `execution-status` 区块；
   - **所有权红线**：Control **不得**由控制面直接写入或覆盖 `.taskflow/context.json` 的 `process_data_anchor`，仅通过实时探测与常规 Agent checkpoint 更新该字段。

---

### 4.5 模块五：证据化 & 分权重 `auto_review` + 只读 diff RPC 规格（修复 P1-2）

1. **扩展 Agent 只读 Git 状态接口**（复用并扩展现有 `/agent/v1/workspaces/{ws_id}/git-status`）：
   - 请求新增可选字段：`include_diff_stat: bool`（默认 `false`，保持既有列表查询零额外开销）、`base_sha: Option<String>`（仅校验合法 commit SHA 字符）；
   - 响应 `GitRepoStatusSummary` 新增 `diff_stat_summary: Option<String>`：
     - **执行条件与安全硬限**：设置 `3s` 子进程超时；若工作树脏改则统计 `git diff --stat HEAD`（加未跟踪文件路径清单概要），若工作树已干净提交且 `base_sha` 可达则统计 `git diff --stat <base_sha>..HEAD`；剔除 `.taskflow/runtime`、`ssh/` 等敏感路径，经 `SecretRedactor` 脱敏并截断至 **`<= 4 KiB`**。
2. **按 T0–T3 权重升级 [`review_completed_draft_execution`](../crates/taskflow-control-mods/src/draft_triage.rs#L2708-L2805)**：
   - 组合输入预算 `<= 12 KiB`：`draft.raw_content` + `action_items` + `turn_harvest`（`goal_alignment` / `verification` / `open_items`）+ `diff_stat_summary` + 产品契约红线清单摘要；
   - **分级裁决逻辑**：
     - **T0 违反（一票否决）**：出现破坏 CSP、误读 `node.status`、违背三目录隔离等线索，或 `goal_alignment == PARTIAL / BLOCKED` → 判定 `passed = false`；
     - **T1 缺漏（触发补充执行）**：行动项未闭环、声明 `open_items` 非空或缺少对应门禁验证 → 在额度内创建精准 `followup`；
     - **T2 文档滞后（软告警）**：代码与测试全通过，仅台账/Commit 锚点未刷 → `passed = true` (`PASSED`) 并由 `harvest-audit` 亮起 `ATTENTION` 提醒两阶段同步，避免浪费一轮冗余代码执行；
   - **不变底线**：任何情况均**不自动将草案状态标为 `COMPLETED`**。

---

### 4.6 模块六：缓存化回收对账审计（`harvest-audit`）与离线降级（修复 P1-3）

1. **接口与缓存机制（`GET /api/v1/workspaces/{ws_id}/harvest-audit?refresh=false`）**：
   - 默认读取持久化缓存 `workspaces.last_harvest_audit_json`（当 `last_harvest_audited_at` 在 **30s** 内且此后无任务终态、checkpoint、`sync-delivery-state` 或 `/tmp/clean` 变更时直接命中返回），严防前端 4s 全局轮询引发高频 Agent RPC；
   - 显式传 `?refresh=true` 时才触发实时核验（3s 超时汇总，节点离线或 `UNBOUND` 时涉及节点盘/Git 锚点的检查项自动降级标记为 **`SKIPPED`** 而非阻塞或误报错误）。
2. **5 项健康度核查维度**：
   - `outcome_integrity`（近 10 个已完成项的 Outcome 完整性及是否含 `TurnHarvestRecord`）
   - `draft_action_sync`（底层已完成但仍处 `DISPATCHED` 待人工验收结单的草案计数）
   - `data_repo_anchor_parity`（`process_data_anchor` 与在线 `data_repo` 及配置的 `base_ref`/`work_branch` 一致性）
   - `tmp_dir_cleanliness`（`$TASKFLOW_TMP_DIR` 排除活跃 `chat-attachments/` 后的陈旧残留探测）
   - `orphan_subsessions`（终态工作区/任务遗留的未销毁 `draft-*` / 超期未审 `sub-*`）
   - 综合级别：**`HEALTHY`** / **`ATTENTION`**（含待结单草案或可清理缓存） / **`DRIFT`**（锚点不一致、分支漂移、孤儿会话或 Outcome 缺失）。
3. **版本字段语义隔离**：明确 `workspaces.metadata_version` 仅在工作区元数据配置（`name` / `common_goal` / `retention_policy` / `context_manifest`）修改时递增；既有的 `workspaces.version` 继续独占用于状态机 CAS 乐观并发控制，互不干扰。
4. **前端轻量展示**：控制台顶部紧邻 Git 状态胶囊展示紧凑「回收健康」徽章，点击弹窗展示 5 项明细与快捷入口（「清理 tmp」「跳转待结单草案」「同步交付状态」）。

---

## 五、数据模型与 SQLite 迁移规划

新增迁移文件：`crates/taskflow-storage/migrations/0017_v25_goal_anchor_and_harvest_audit.sql`：

```sql
-- 0017_v25_goal_anchor_and_harvest_audit.sql
ALTER TABLE workspaces ADD COLUMN metadata_version BIGINT NOT NULL DEFAULT 1;
ALTER TABLE workspaces ADD COLUMN context_manifest_json TEXT NULL;
ALTER TABLE workspaces ADD COLUMN last_harvest_audit_json TEXT NULL;
ALTER TABLE workspaces ADD COLUMN last_harvest_audited_at TEXT NULL;

ALTER TABLE draft_entries ADD COLUMN main_review_turn_id TEXT NULL;
ALTER TABLE draft_entries ADD COLUMN delivered_commit_sha TEXT NULL;
ALTER TABLE draft_entries ADD COLUMN delivered_release_tag TEXT NULL;

ALTER TABLE task_items ADD COLUMN turn_harvest_json TEXT NULL;
```

所有新增字段均带默认值或可空，支持无缝滚升；对应 Rust 模型结构体均标注 `#[serde(default)]` 以保持跨版本协议反序列化兼容。

---

## 六、分阶段实施路线与验收测试矩阵

### 6.1 分阶段落地计划
1. **Phase 0（已先行落地待提交）**：
   - 工作目录生效契约（`artifacts/product_spec_and_ui_invariants.md` `[T0]`）与 T0–T3 资产分级索引（`README.md` `[T2]`）；
   - 数据目录零依赖跨平台前端回归套件（`frontend/tests/run.mjs` 驱动 `preview_and_console.test.mjs`、`console_attach_and_draft_directives.test.mjs`）及 `.github/workflows/ci.yml` 门禁集成。
2. **Phase 1（T0–T3 上下文清单、配置热同步与轮次锚点）**：
   - `0017` 迁移、`WorkspaceContextManifest`、`SyncWorkspaceMetadataRequest`（内存热更 + IDLE checkpoint）、`Budgeted Anchor Composer`（T0=500 / T1=750 / T2=350）、周期重锚及前后端同构提示剥离（`session_supervisor.rs` + `frontend/src/app.js`）。
3. **Phase 2（结构化 `TurnHarvestRecord` 与 UUID `main_review_turn_id` 防串台）**：
   - 3 段环形文本缓冲 + 严格 `taskflow-harvest` 校验提取、`main_review_turn_id` 精确归属替换秒级时间戳比较、`shared_facts.recent_deliveries` 有界 20 条滚动。
4. **Phase 3（两阶段交付回刷、证据化 `auto_review` 与缓存化 `harvest-audit`）**：
   - `/git-status?include_diff_stat` 只读扩展、证据化分级 `review_completed_draft_execution`、`POST /sync-delivery-state`、`GET /harvest-audit` 与控制台徽章 UI（同步追加对应前端 `node:test` 用例）。

### 6.2 自动化验收测试矩阵（实施各 Phase 时同步补齐）

| 层次 | 测试名称 | 核心验证断言 |
| --- | --- | --- |
| 前端回归 (`node tests/run.mjs`) | `preview_and_console.test.mjs`、`console_attach_and_draft_directives.test.mjs` | **Phase 0 已落地通过**：跨平台覆盖 HTML 静态 CSP 沙箱、Markdown XSS/ReDoS、多格式缩放/清理、队列 600ms 刷新、附件在线判定与前导符解析；Phase 1/3 实施时同步追加新 UI 钩子用例 |
| `taskflow-agent-mods` 单测 | `budgeted_anchor_pins_t0_and_triggers_periodic_reanchor` | 总锚点超限优先裁剪 T2、T0 保底不丢；同 `item_id` 达周期阈值自动重锚；后端 `strip_injected_prompt_preamble` 无痕剥离 |
| `taskflow-agent-mods` 单测 | `extract_turn_harvest_uses_3seg_ring_and_rejects_template_placeholders` | `TOOL_CALL` 后简短尾语自动回退有效结论；模板占位符或不匹配 `scope` 自动降级 `FINAL_SEGMENT` 并脱敏 |
| `taskflow-storage` 测试 | `main_review_turn_id_isolates_concurrent_and_same_second_reclaims` | 同秒连续派发多个 `main` 验收轮次，`main_review_summary` 按 `main_review_turn_id` 精确归属零串台 |
| `taskflow-control-mods` E2E | `e2e_v25_metadata_sync_checkpoint_parity_and_cached_harvest_audit` | `patch_workspace` 热 sync 不致 `sync_files` 覆盖回滚且随 IDLE checkpoint 刷新 `.taskflow/context.json`；`harvest-audit` 默认读缓存、离线降级 `SKIPPED` |
| `taskflow-control-mods` E2E | `e2e_v25_evidence_auto_review_diff_stat_and_two_stage_delivery_sync` | `/git-status` 含 `diff_stat_summary` 脱敏与 4KiB 限长；缺失验证触发 `followup`，补全后停在 `AWAITING_REVIEW`；`sync-delivery-state` 非 `IDLE` 延后、`IDLE` 安全回刷 `DRAFT.md` |

---

## 七、兼容性与安全回滚边界

- **向后兼容**：旧版 Agent 未实现 `/metadata/sync` 或未返回 `turn_harvest` 时，Control 端平滑回退使用 `response_preview`，热同步失败仅记告警；历史 `context.json` 旧格式 `reclaimed_subsessions` 保持只读兼容。
- **低成本开关回滚**：`WorkspaceContextManifest` 周期重锚与 `auto_review_enabled` 均可按工作区/全局配置热关闭，SQLite `0017` 仅新增可空列或默认值列，升级安全可逆。
- **人工底线**：任何自动验收或交付同步阶段均绝不越权将 `DISPATCHED` 草案自动标记为 `COMPLETED`。
