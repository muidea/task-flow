# TaskFlow v2.3 增量详细设计说明书：L0 临时草案收件箱、自动整理分类与正式分派附件交接方案

> 版本基线：`v0.2.0-rc.30`（v2.1 三目录与工作区文件分派 + v2.2 共享资源与凭据体系）  
> 目标范围：在现有 **L1 `Workspace` → L2 `WorkTask` → L3 `TaskItem` / ACP 会话** 编排模型之上，补齐 **L0 临时草案收集（Draft Inbox）→ 两级混合自动整理（L1 规则 + L2 `LLM_API` / `ACP_AGENT`）→ 多条合并 → 人工确认分派与附件同步交接 → 外部 Webhook / 快捷指令接入** 完整闭环。

---

## 1. 需求背景、收口原则与核心边界

### 1.1 场景与问题剖析

在日常研发与生活协作过程中，用户会高频产生大量碎片化信息：线上突发问题截图、临时的系统改造点子、代码 Review 备忘、手机快捷指令记下的工作/生活待办，以及外部监控/Bot 推送的告警事件。若直接要求用户先判断归属哪个 `Workspace`、手动创建 `WorkTask`/`TaskItem` 或发起 ACP 对话，存在三类痛点：
1. **录入摩擦过高**：需要先切换到特定工作区并选择任务结构，稍纵即逝的想法或问题现场难以及时记录；
2. **上下文碎片化**：跨工作/生活的杂项直接写入工程工作区，容易污染正在运行的工作区上下文甚至触发非预期任务执行；
3. **多媒体与关联丢失**：随手贴入的错误截图、日志文件停留在剪贴板或临时收集箱中，正式立项推进时还要二次手动上传到工作区目录。

为此，TaskFlow v2.3 在现有 L1/L2/L3 模型之前引入 **L0 临时草案收件箱（Draft Inbox & Triage）**：先以零摩擦方式接住所有日常与工作临时记录，再异步完成整理、分类与工作区匹配推荐，最后在用户按需确认分派时，结构化落地为任务并将草案正文与附件同步交接至目标工作区。

### 1.2 七项核心设计原则（P1–P7）

- **P1（零摩擦采集）**：仅正文（或至少一个附件）必填；全局顶栏入口、`Alt+N` 快捷键、独立收件箱页面及 `POST /api/v1/ingest/drafts` 外部接入均先落库即刻返回，不等待 AI 整理完成。
- **P2（原文不可变与整理分离）**：`raw_content` 永久保留用户原始输入不被覆写；自动整理产出的 `title`、`organized_summary`、`action_items`、`domain`、`kind`、`tags`、`priority` 及工作区推荐写入独立结构化字段。
- **P3（L1 规则保底 + L2 双引擎可切换）**：内置 L1 确定性词法规则（解析 `#工作区`、`@工作/@生活`、`!P0~P3`、`+标签` 与元数据匹配）确保毫秒级生效；L2 异步整理同时支持 **`LLM_API`**（复用 v2.2 共享资源 `ENDPOINT` + `API_TOKEN`）与 **`ACP_AGENT`**（Agent 无状态只读整理接口）两种 Provider 随时切换，并在 L2 异常时自动回退 L1 结果。
- **P4（默认人工确认按需分派）**：自动整理仅给出工作区推荐、置信度与匹配理由，默认停留在 `TRIAGED` 状态等待用户核对，绝不自动打断正在运行的 `Workspace`。
- **P5（默认 L2 `WorkTask` + L3 `TaskItem` 落地）**：正式分派默认在目标工作区创建 L2 `WorkTask`（支持新建或归入已有任务）+ `READY` 状态的 L3 `TaskItem`（`ACP_AGENT`）；同时兼容直接投递 ACP 会话（独立 `draft-<id>` 或 `main`）、据此预填新建工作区，以及归档为生活/个人备忘（`KEPT`）。
- **P6（正式分派附件同步交接与单一事实源）**：遵循 v2.1 工作目录边界契约，正式分派时将 `drafts/<draft_id>/DRAFT.md` 与全部附件落入目标工作区根目录 `drafts/<draft_id>/`（可编辑区，禁止放入 `.taskflow/` 受保护区），并复用 Control `BuiltinGit` + Agent `sync-files` 按工作区状态完成交接；`BUILTIN_MANAGED` 交接成功后清理 Control 临时文件，由工作区仓库作为单一事实源。
- **P7（最小权限外部接入与防注入隔离）**：外部 Webhook/快捷指令使用独立的 `draft_ingest_tokens`（与 `admin_api_token` 完全隔离），仅可写入草案及附件，支持 `Idempotency-Key`/`external_ref` 幂等去重；`ACP_AGENT` 执行整理时运行于临时空目录且硬性禁用文件写/终端/审批权限工具调用，阻断恶意正文 Prompt 注入。

---

## 2. 领域模型与协议契约（`taskflow-proto`）

在 `crates/taskflow-proto/src/` 新增 `drafts.rs` 并在 `lib.rs` 导出，同时对 `model.rs` 中的 `Workspace` 做轻量向后兼容扩展。

### 2.1 `Workspace` 路由关键词扩展（`model.rs`）

```rust
pub struct Workspace {
    // ... 既有字段保持不变 ...
    /// 可选工作区路由别名/业务关键词，用于 L0 临时草案自动匹配（向后兼容旧记录默认空列表）。
    #[serde(default)]
    pub routing_keywords: Vec<String>,
}
```

对应 `CreateWorkspaceRequest` 与 `PatchWorkspaceRequest` 增加 `#[serde(default)] pub routing_keywords: Option<Vec<String>>`。

### 2.2 核心枚举与草案契约（`drafts.rs`）

```rust
use crate::model::TaskPriority;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftDomain {
    #[default]
    Work,
    Life,
    Personal,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftKind {
    Idea,
    Issue,
    Todo,
    #[default]
    Note,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftStatus {
    #[default]
    Captured,
    Triaged,
    Dispatched,
    Kept,
    Merged,
    Archived,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftSource {
    #[default]
    WebQuick,
    WebInbox,
    Webhook,
    Shortcut,
    Merge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftTriageStatus {
    #[default]
    Pending,
    Running,
    Done,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftTriageMode {
    #[default]
    RulesOnly,
    LlmApi,
    AcpAgent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DraftDispatchMode {
    #[default]
    WorkTask,
    AcpTurn,
    NewWorkspacePrefill,
    KeepNote,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AttachmentHandoverStatus {
    #[default]
    ControlLocal,
    HandedOver,
    RetainedFallback,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftMatchCandidate {
    pub workspace_id: String,
    pub workspace_name: String,
    pub confidence: f32,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftAttachment {
    pub attachment_id: String,
    pub draft_id: String,
    pub original_filename: String,
    pub mime_type: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub handover_status: AttachmentHandoverStatus,
    #[serde(default)]
    pub handover_workspace_id: Option<String>,
    #[serde(default)]
    pub handover_rel_path: Option<String>,
    #[serde(default)]
    pub handover_commit_sha: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftEntry {
    pub draft_id: String,
    pub raw_content: String,
    pub source: DraftSource,
    #[serde(default)]
    pub source_token_id: Option<String>,
    #[serde(default)]
    pub external_ref: Option<String>,
    pub status: DraftStatus,

    // 整理与分类结果（与 raw_content 解耦）
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub organized_summary: Option<String>,
    #[serde(default)]
    pub action_items: Vec<String>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    #[serde(default)]
    pub kind: Option<DraftKind>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub priority: Option<TaskPriority>,
    #[serde(default)]
    pub user_locked_fields: Vec<String>,

    // 整理执行态
    pub triage_status: DraftTriageStatus,
    #[serde(default)]
    pub triage_provider: Option<DraftTriageMode>,
    #[serde(default)]
    pub triage_error: Option<String>,
    #[serde(default)]
    pub triaged_at: Option<String>,

    // Workspace 推荐匹配
    #[serde(default)]
    pub matched_workspace_id: Option<String>,
    #[serde(default)]
    pub match_confidence: Option<f32>,
    #[serde(default)]
    pub match_reason: Option<String>,
    #[serde(default)]
    pub match_candidates: Vec<DraftMatchCandidate>,
    #[serde(default)]
    pub suggested_dispatch_mode: Option<DraftDispatchMode>,

    // 合并与分派溯源
    #[serde(default)]
    pub merged_from_ids: Vec<String>,
    #[serde(default)]
    pub merged_into_draft_id: Option<String>,
    #[serde(default)]
    pub dispatched_workspace_id: Option<String>,
    #[serde(default)]
    pub dispatched_task_id: Option<String>,
    #[serde(default)]
    pub dispatched_item_id: Option<String>,
    #[serde(default)]
    pub dispatched_session_key: Option<String>,
    #[serde(default)]
    pub dispatched_commit_sha: Option<String>,
    #[serde(default)]
    pub dispatched_at: Option<String>,

    #[serde(default)]
    pub attachments: Vec<DraftAttachment>,
    pub created_at: String,
    pub updated_at: String,
}
```

### 2.3 配置、外部令牌与请求响应契约

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftTriageSettings {
    pub mode: DraftTriageMode,
    #[serde(default)]
    pub llm_endpoint_resource_id: Option<String>,
    #[serde(default)]
    pub llm_model_override: Option<String>,
    #[serde(default)]
    pub llm_timeout_secs: u64,
    #[serde(default)]
    pub enable_vision_for_images: bool,
    #[serde(default)]
    pub acp_agent_profile: Option<String>,
    #[serde(default)]
    pub acp_preferred_node_id: Option<String>,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DraftIngestTokenSummary {
    pub token_id: String,
    pub name: String,
    pub masked_prefix: String,
    pub enabled: bool,
    pub default_source: DraftSource,
    #[serde(default)]
    pub default_domain: Option<DraftDomain>,
    #[serde(default)]
    pub default_kind: Option<DraftKind>,
    #[serde(default)]
    pub default_tags: Vec<String>,
    #[serde(default)]
    pub default_workspace_hint: Option<String>,
    #[serde(default)]
    pub last_used_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateDraftRequest {
    #[serde(default)]
    pub raw_content: String,
    #[serde(default)]
    pub source: Option<DraftSource>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    #[serde(default)]
    pub kind: Option<DraftKind>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub priority: Option<TaskPriority>,
    #[serde(default)]
    pub auto_triage: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchDraftRequest {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub organized_summary: Option<String>,
    #[serde(default)]
    pub action_items: Option<Vec<String>>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    #[serde(default)]
    pub kind: Option<DraftKind>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub priority: Option<TaskPriority>,
    #[serde(default)]
    pub matched_workspace_id: Option<String>,
    #[serde(default)]
    pub status: Option<DraftStatus>,
    #[serde(default)]
    pub lock_edited_fields: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeDraftsRequest {
    pub draft_ids: Vec<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub raw_content_override: Option<String>,
    #[serde(default)]
    pub auto_triage: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DispatchDraftRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub mode: DraftDispatchMode,
    #[serde(default)]
    pub existing_task_id: Option<String>,
    #[serde(default)]
    pub task_name: Option<String>,
    #[serde(default)]
    pub agent_profile: Option<String>,
    #[serde(default)]
    pub session_target: Option<String>, // "isolated" | "main"
    #[serde(default)]
    pub trigger_immediately: Option<bool>,
    #[serde(default)]
    pub handover_attachments: Option<bool>, // 默认 true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DispatchDraftResponse {
    pub draft: DraftEntry,
    #[serde(default)]
    pub created_task_id: Option<String>,
    #[serde(default)]
    pub created_item_id: Option<String>,
    #[serde(default)]
    pub handover_dir: Option<String>,
    #[serde(default)]
    pub handover_commit_sha: Option<String>,
    pub node_sync_state: String, // "SYNCED" | "PENDING_SYNC" | "UNBOUND_QUEUED" | "EXTERNAL_TMP"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestAttachmentPayload {
    pub filename: String,
    pub mime_type: String,
    pub content_base64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestDraftRequest {
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub domain: Option<DraftDomain>,
    #[serde(default)]
    pub kind: Option<DraftKind>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub workspace_hint: Option<String>,
    #[serde(default)]
    pub external_ref: Option<String>,
    #[serde(default)]
    pub attachments: Vec<IngestAttachmentPayload>,
}

/// Agent 无状态整理接口契约 (`POST /agent/v1/triage/run`)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTriageWorkspaceDigest {
    pub workspace_id: String,
    pub name: String,
    pub owner_group: String,
    pub common_goal: String,
    pub affinity_tags: Vec<String>,
    pub routing_keywords: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTriageRequest {
    pub draft_id: String,
    pub agent_profile: String,
    pub raw_content: String,
    pub attachment_hints: Vec<String>,
    pub workspace_catalog: Vec<AgentTriageWorkspaceDigest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTriageResponse {
    pub result_json: Value,
    pub provider_detail: String,
}
```

---

## 3. 存储结构、附件落盘与安全边界（`taskflow-storage`）

### 3.1 数据库增量迁移（`0008_draft_inbox_and_triage.sql`）

紧接 `0007_shared_resources_and_credentials.sql`，新增 `crates/taskflow-storage/migrations/0008_draft_inbox_and_triage.sql`：

```sql
ALTER TABLE workspaces ADD COLUMN routing_keywords_json TEXT NOT NULL DEFAULT '[]';

CREATE TABLE IF NOT EXISTS draft_entries (
    draft_id TEXT PRIMARY KEY,
    raw_content TEXT NOT NULL,
    source TEXT NOT NULL,
    source_token_id TEXT,
    external_ref TEXT,
    status TEXT NOT NULL,

    title TEXT,
    organized_summary TEXT,
    action_items_json TEXT NOT NULL DEFAULT '[]',
    domain TEXT,
    kind TEXT,
    tags_json TEXT NOT NULL DEFAULT '[]',
    priority TEXT,
    user_locked_fields_json TEXT NOT NULL DEFAULT '[]',

    triage_status TEXT NOT NULL,
    triage_provider TEXT,
    triage_error TEXT,
    triaged_at TEXT,

    matched_workspace_id TEXT,
    match_confidence REAL,
    match_reason TEXT,
    match_candidates_json TEXT NOT NULL DEFAULT '[]',
    suggested_dispatch_mode TEXT,

    merged_from_ids_json TEXT NOT NULL DEFAULT '[]',
    merged_into_draft_id TEXT,
    dispatched_workspace_id TEXT,
    dispatched_task_id TEXT,
    dispatched_item_id TEXT,
    dispatched_session_key TEXT,
    dispatched_commit_sha TEXT,
    dispatched_at TEXT,

    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_draft_entries_status_updated
    ON draft_entries (status, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_draft_entries_domain_kind
    ON draft_entries (domain, kind, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_draft_entries_matched_ws
    ON draft_entries (matched_workspace_id, status);
CREATE UNIQUE INDEX IF NOT EXISTS idx_draft_entries_ingest_dedup
    ON draft_entries (source_token_id, external_ref)
    WHERE source_token_id IS NOT NULL AND external_ref IS NOT NULL;

CREATE TABLE IF NOT EXISTS draft_attachments (
    attachment_id TEXT PRIMARY KEY,
    draft_id TEXT NOT NULL REFERENCES draft_entries(draft_id) ON DELETE CASCADE,
    original_filename TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    storage_rel_path TEXT,
    handover_status TEXT NOT NULL DEFAULT 'CONTROL_LOCAL',
    handover_workspace_id TEXT,
    handover_rel_path TEXT,
    handover_commit_sha TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_draft_attachments_draft
    ON draft_attachments (draft_id, created_at ASC);

CREATE TABLE IF NOT EXISTS draft_ingest_tokens (
    token_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    masked_prefix TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    default_source TEXT NOT NULL DEFAULT 'WEBHOOK',
    default_domain TEXT,
    default_kind TEXT,
    default_tags_json TEXT NOT NULL DEFAULT '[]',
    default_workspace_hint TEXT,
    last_used_at TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS draft_triage_settings (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    mode TEXT NOT NULL DEFAULT 'RULES_ONLY',
    llm_endpoint_resource_id TEXT,
    llm_model_override TEXT,
    llm_timeout_secs INTEGER NOT NULL DEFAULT 25,
    enable_vision_for_images INTEGER NOT NULL DEFAULT 0,
    acp_agent_profile TEXT,
    acp_preferred_node_id TEXT,
    updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO draft_triage_settings (singleton_id, mode, updated_at)
VALUES (1, 'RULES_ONLY', strftime('%Y-%m-%dT%H:%M:%SZ', 'now'));
```

### 3.2 Control 附件物理存储与安全边界

- **目录布局**：`<control_data_dir>/draft-attachments/<draft_id>/<attachment_id>`，数据库仅记录相对路径 `<draft_id>/<attachment_id>` 与原始展示文件名 `original_filename`（经规范化清洗，去除路径分隔符、`..` 与控制字符）。
- **体积与格式约束**：
  - 单文件上限默认 `20 MiB`，单条草案总附件上限默认 `50 MiB`；对 `multipart/form-data` 与含 Base64 附件的 JSON 写入端点单独设置匹配的请求体限制。
  - 入库计算 SHA-256，防止文件损坏或重复冗余。
- **预览与下载安全响应头**：
  - 所有附件读取接口统一附带 `X-Content-Type-Options: nosniff`；
  - 仅安全图片类型（`image/png`、`image/jpeg`、`image/webp`、`image/gif`）在 `?inline=1` 时返回 `Content-Disposition: inline`（**严格禁止** `image/svg+xml` 与 `text/html` 内联，防止存储型 XSS）；其余类型强制 `Content-Disposition: attachment`。

---

## 4. 两级混合自动整理引擎（`taskflow-control-mods` + `taskflow-agent-mods`）

### 4.1 异步调度与回退流程

```mermaid
flowchart TD
    Capture["1. 提交草案或合并后落盘<br/>(CAPTURED / TRIAGE=PENDING)"] --> L1["2. L1 内置规则引擎同步预整理<br/>(解析快捷标记 + 词法打分)"]
    L1 --> CheckMode{"3. 检查配置 draft_triage_settings.mode"}
    CheckMode -- "RULES_ONLY" --> DoneL1["4a. 直接落库为 TRIAGED<br/>(provider=RULES_ONLY)"]
    CheckMode -- "LLM_API" --> ProviderLLM["4b. 调用共享资源 ENDPOINT + API_TOKEN<br/>(build_external_http_client_async)"]
    CheckMode -- "ACP_AGENT" --> ProviderACP["4c. 选中健康节点调用<br/>POST /agent/v1/triage/run"]
    ProviderLLM --> ValidJSON{"5. 严格 JSON Schema 校验?"}
    ProviderACP --> ValidJSON
    ValidJSON -- "成功" --> MergeLock["6. 尊重 user_locked_fields 合并结果<br/>落库 TRIAGED"]
    ValidJSON -- "失败/超时/节点离线" --> Fallback["6b. 记录 triage_error 并保留 L1 规则结果<br/>状态置为 TRIAGED (降级可见)"]
```

### 4.2 L1 内置规则与词法匹配引擎

1. **显式快捷语法抽取**（同时支持正文行内提示与 `workspace_hint`）：
   - `@工作` / `@work` → `WORK`，`@生活` / `@life` → `LIFE`，`@个人` / `@personal` → `PERSONAL`
   - `!P0` / `!P1` / `!P2` / `!P3` → `priority`
   - `+标签名` → `tags`
   - `#<workspace_id或name或routing_keyword>` → 直接置为高置信度候选（`0.95`）
2. **多字段加权 Workspace 匹配**：
   - 将每条未归档 `Workspace` 的 `workspace_id`、`name`、`routing_keywords`（高权重 `3.0`）、`affinity_tags`（权重 `2.0`）、`owner_group`（权重 `1.2`）与 `common_goal` 分词/子串匹配，输出 Top-3 `DraftMatchCandidate` 及人类可读 `match_reason`。

### 4.3 L2 Provider A：`LLM_API`（复用 v2.2 共享资源）

- 从 `shared_resources` 读取配置指定的 `ENDPOINT` 资源（复用 `endpoint_url`、`extra_meta.api_style` 支持 `openai` / `anthropic`、`extra_meta.model` 及绑定的解密 `API_TOKEN` 凭据）。
- 复用 `taskflow_updater::build_external_http_client_async` 自动尊重集群外网 HTTP/HTTPS 代理环境。
- Prompt 仅注入：草案正文、附件文件名/类型摘要（勾选 `enable_vision_for_images` 且协议兼容时可附带安全图片缩放 DataURL）以及精简后的 `Workspace` 目录列表，要求返回严格 JSON（含 `title`、`summary`、`action_items`、`domain`、`kind`、`tags`、`priority`、`matches[]`、`suggested_dispatch_mode`）。

### 4.4 L2 Provider B：`ACP_AGENT`（无状态沙箱推理）

- Control 从 `node_registry` 选取在线健康节点（优先匹配 `acp_preferred_node_id`），携带 `cluster_token` 调用 Agent 内部 RPC `POST /agent/v1/triage/run`。
- **安全隔离约束**：
  1. 在一次性临时空目录创建无状态 ACP 会话，**不绑定任何真实 Workspace**，不占用节点调度槽位（`required_slots = 0`）；
  2. 执行 `triage` 专用 `acp_driver` 回调策略：**硬性拒绝**所有 `session/request_permission`、`fs/read_text_file`、`fs/write_text_file`、`terminal/*` 请求，仅允许纯模型推理输出结构化 JSON；
  3. Prompt 中将草案原文与附件名明确包裹在不可信数据定界符中，防范外部 Webhook 注入越权指令。

### 4.5 人工编辑锁定保护（`user_locked_fields`）

- 当用户在详情抽屉手动修改过 `title`、`domain`、`kind`、`tags`、`priority` 或 `matched_workspace_id` 时，默认将该字段名记入 `user_locked_fields`；
- 后续自动重整或点击「重整理」时只刷新未锁定字段；仅当显式勾选「覆盖手动修改并全量重整」时清空锁定集合。

---

## 5. 多条合并、正式分派与附件同步交接闭环（复用 v2.1）

### 5.1 多条草案合并（Merge）

- 在收件箱多选至少 2 条未进入 `MERGED`/`DISPATCHED` 的草案后触发 `POST /api/v1/drafts/merge`：
  1. 在事务内生成一条 `source = MERGE` 的新草案：
     - `raw_content` 按时间正序拼接来源草案的编号、创建时间、来源标记与原文正文，保留完整语境；
     - `tags` 去重并集、`priority` 取最高级别（`P0 > P1 > P2 > P3`）、`merged_from_ids` 记录全部源草案 ID；
     - 将来源草案的附件关联复制或迁移到合并后的新草案（保留完整文件与 SHA-256 校验，来源草案标记为只读 `MERGED` 且 `merged_into_draft_id = new_draft_id`）。
  2. 默认立刻对新草案触发一轮自动整理，生成整合后的统一标题、行动项与匹配推荐。

### 5.2 正式分派与附件同步交接时序（复用 v2.1 `BuiltinGit` + `sync-files`）

```mermaid
sequenceDiagram
    actor User as 管理员
    participant Ctrl as Control HTTP + Ledger
    participant Git as Control BuiltinGit
    participant Agent as 目标节点 Agent RPC

    User->>Ctrl: POST /api/v1/drafts/{id}/dispatch (workspace_id, mode, handover_attachments=true)
    Ctrl->>Ctrl: 校验 Workspace 非 MIGRATING (否则返回 409)
    alt Workspace 为 BUILTIN_MANAGED 且有正文/附件交接
        Ctrl->>Git: 原子提交 drafts/{draft_id}/DRAFT.md + 全部附件
        Git-->>Ctrl: 返回 handover_commit_sha, 更新 Workspace head_commit_sha
        Ctrl->>Ctrl: 附件标记 HANDED_OVER (rel_path, commit_sha), 清理 Control 临时物理文件
        alt Workspace 状态为 READY / PAUSED / IDLE 且节点在线
            Ctrl->>Agent: POST /agent/v1/workspaces/{ws_id}/sync-files (epoch + instance_token)
            Agent-->>Ctrl: 原子检出更新工作目录, node_synced_commit_sha = head_commit_sha
        else UNBOUND / OFFLINE / RUNNING
            Note over Ctrl: 已安全固化在 BuiltinGit, 标记 pending_sync (运行时不打断任务)
        end
    else Workspace 为 EXTERNAL 外部 Git
        Ctrl->>Ctrl: 附件保持 RETAINED_FALLBACK 留在 Control 临时区
        opt 节点在线
            Ctrl->>Agent: 同步副本到未入库临时目录 tmp/drafts/{draft_id}/
        end
    end
    Ctrl->>Ctrl: 按 mode 创建 WorkTask+TaskItem (或投递 ACP 会话) 并注入交接文件清单
    Ctrl->>Ctrl: 草案更新为 DISPATCHED + 关联 task_id / item_id
    Ctrl-->>User: 200 DispatchDraftResponse (含交接目录、Commit SHA 与节点同步态)
```

### 5.3 附件交接边界与清理细则

1. **为什么选择 `drafts/<draft_id>/` 而非 `.taskflow/drafts/`**：
   - 严格遵守 v2.1 [第 7.1 节边界矩阵](file:///home/rangh/aispace/task-flow/docs/design_v2.1_process_data_and_file_workspace.md#L352-L358)：`.taskflow/` 属于系统受保护区，文件浏览器禁止直接编辑与删除；而 `drafts/<draft_id>/` 位于工作目录可编辑区内，Agent 进程可直接通过 `$TASKFLOW_WORKSPACE_DIR/drafts/<draft_id>/` 读写，用户也能在「工作区文件浏览」中在线预览、下载或进一步编辑。
2. **交接的标准化产物结构**：
   - `drafts/<draft_id>/DRAFT.md`：包含 YAML/标题头、分类元信息、整理要点、待办列表、附件索引及折叠的原始输入全文；
   - `drafts/<draft_id>/<sanitized_filename>`：全部随附截图、日志或文档（同一草案下若文件名冲突自动追加短哈希避免覆盖）。
3. **单一事实源与透明预览代理**：
   - `BUILTIN_MANAGED` 工作区原子提交成功并更新 `draft_attachments.handover_status = 'HANDED_OVER'` 后，Control **删除 `<control_data_dir>/draft-attachments/<draft_id>/` 下的冗余原件**；
   - 后续用户在已分配草案卡片点击附件预览/下载时，Control `GET /api/v1/drafts/{id}/attachments/{att_id}` 自动检查 `handover_status == 'HANDED_OVER'`，并从目标 Workspace 权威仓库读取对应 `handover_rel_path` 返回，保持交互完全一致。
4. **`TaskItem` / ACP Prompt 自动注入**：
   - 分派创建的 L2 `WorkTask` / L3 `TaskItem`（默认 `driver_mode = ACP_AGENT`、`status = READY`）或 ACP Turn 会自动拼入整理摘要、行动项清单及「已交接工作区附件清单（相对路径如 `drafts/DRF-.../screenshot.png`）」。
5. **四种落地模式的行为对照**：

| 分派模式 (`mode`) | 写入目标工作区 `drafts/<draft_id>/` | 创建的任务 / 会话实体 | 适用场景 |
| :--- | :--- | :--- | :--- |
| **`WORK_TASK`（默认）** | 是（若开启 `handover_attachments`，默认 `true`） | 创建或追加 L2 `WorkTask` + L3 `TaskItem`（`READY`），可选立即触发调度 | 研发需求、问题排查、正式待办事项 |
| **`ACP_TURN`** | 是 | 向目标工作区新建 `draft-<id>` 独立会话或 `main` 会话投递 Turn（忙时排队） | 希望立即让目标工作区 Agent 互动探讨并着手处理 |
| **`NEW_WORKSPACE_PREFILL`** | — | 返回预填参数（名称、目标、标签、交接附件清单）拉起「新建工作区」弹窗，创建后自动绑定并交接 | 长期新项目/新课题孵化 |
| **`KEEP_NOTE`** | 否 | 不绑定工作区，标记为 `KEPT` 留在个人/生活备忘库长期检索 | 日常灵感、生活事项、阅读笔记 |

---

## 6. 外部 Webhook / 快捷指令接入与安全隔离

### 6.1 统一摄入端点 `POST /api/v1/ingest/drafts`

- **认证方式**：仅校验 `Authorization: Bearer <ingest_token>`，与 `admin_api_token`（管理员控制面认证）分池验证；持有 `ingest_token` 访问任何 `/api/v1/workspaces`、`/api/v1/nodes`、`/api/v1/resources` 或 `/api/v1/drafts` 管理接口一律返回 `401/403`。
- **双协议支持**（为 `axum` 启用 `multipart` feature）：
  1. `Content-Type: application/json`：接收 `IngestDraftRequest`，支持文本字段及 `attachments[].content_base64`（适合 iOS 快捷指令「获取 URL 内容」、GitHub/监控 Webhook、CLI `curl`）。
  2. `Content-Type: multipart/form-data`：接收表单字段 `content`/`metadata`（JSON）及多个文件 part（适合浏览器扩展、截图工具脚本、桌面快捷键脚本）。
- **令牌默认属性继承**：若请求未传 `domain` / `kind` / `tags` / `workspace_hint`，自动继承该 `draft_ingest_tokens` 记录配置的默认值（如“线上报错 Webhook”默认 `WORK + ISSUE`，“手机快捷指令”默认 `LIFE + TODO`）。
- **幂等去重**：支持 `Idempotency-Key` HTTP Header 或 JSON 字段 `external_ref`；命中同一 `(source_token_id, external_ref)` 唯一索引时直接返回已存在草案与 `200 OK`（标明 `deduplicated: true`）。

### 6.2 典型接入示例

```bash
# 1) JSON + Base64 截图（适合 iOS 快捷指令 / 脚本）
curl -X POST https://control.example.com/api/v1/ingest/drafts \
  -H "Authorization: Bearer tf_in_xxxxxxxxxxxxxxxx" \
  -H "Idempotency-Key: shortcut-20261208-001" \
  -H "Content-Type: application/json" \
  -d '{
    "content": "@工作 !P1 #task-flow 控制台全屏切换会话偶现未刷出最新思考气泡",
    "attachments": [
      { "filename": "bug.png", "mime_type": "image/png", "content_base64": "<BASE64>" }
    ]
  }'

# 2) Multipart 文件直传
curl -X POST https://control.example.com/api/v1/ingest/drafts \
  -H "Authorization: Bearer tf_in_xxxxxxxxxxxxxxxx" \
  -F "content=部署报错日志见附件" \
  -F "files=@/tmp/deploy-error.log"
```

---

## 7. Control HTTP API 与 Agent RPC 契约总表

### 7.1 Control 管理员接口（`admin_api_token` 保护）

| 方法与路径 | 用途 | 核心请求 / 说明 |
| :--- | :--- | :--- |
| `GET /api/v1/drafts` | 查询草案列表 | 支持 `status`、`domain`、`kind`、`matched_workspace_id`、`q`、分页参数与各状态统计角标 |
| `POST /api/v1/drafts` | 新增草案（JSON / Multipart） | 写入原文与附件后立即返回 `201`，异步触发 L1/L2 自动整理 |
| `GET /api/v1/drafts/{draft_id}` | 获取草案详情 | 含附件清单、匹配候选与（若已分派）目标任务/交接状态 |
| `PATCH /api/v1/drafts/{draft_id}` | 编辑分类、标题或标签 | 记录 `user_locked_fields` 防止后续重整理覆写人工编辑 |
| `DELETE /api/v1/drafts/{draft_id}` | 删除草案（或归档） | 同时清理未交接的临时物理附件 |
| `POST /api/v1/drafts/{draft_id}/attachments` | 追加上传附件 | Multipart 批量添加图片/文档，受单文件/单草案上限保护 |
| `GET /api/v1/drafts/{draft_id}/attachments/{att_id}` | 预览或下载附件 | 未交接读 Control 临时区；已交接透明读取目标 Workspace 仓库，强制 `nosniff` |
| `DELETE /api/v1/drafts/{draft_id}/attachments/{att_id}` | 删除未交接附件 | 已 `HANDED_OVER` 时提示请到目标工作区文件管理处理 |
| `POST /api/v1/drafts/{draft_id}/triage` | 手动重新整理 | `{ force_overwrite?: bool }` 触发当前 Provider 重跑 |
| `POST /api/v1/drafts/merge` | 多条草案合并 | 合并正文、标签与附件并标记源草案为 `MERGED` |
| `POST /api/v1/drafts/{draft_id}/dispatch` | 正式分派推进并交接附件 | 原子提交 `drafts/<id>/` 至 `BuiltinGit` + `sync-files` + 创建 `WorkTask`/`TaskItem` 或 ACP Turn |
| `GET / PUT /api/v1/drafts/triage-settings` | 读取 / 更新整理引擎配置 | 切换 `RULES_ONLY` / `LLM_API` / `ACP_AGENT` |
| `POST /api/v1/drafts/triage-settings/test` | 连通性测试 | 验证所选共享资源 Endpoint 或集群 ACP 节点可用性 |
| `GET / POST /api/v1/drafts/ingest-tokens` | 列举 / 创建摄入令牌 | 创建时明文仅返回一次，库内仅存 SHA-256 哈希 |
| `PATCH / DELETE /api/v1/drafts/ingest-tokens/{id}` | 启停 / 吊销摄入令牌 | 支持切换 `enabled` 或立即作废 |
| `POST /api/v1/drafts/ingest-tokens/{id}/rotate` | 轮换摄入令牌 | 签发新令牌明文并立即使旧哈希失效 |

### 7.2 外部摄入端点与 Agent 内部 RPC

| 端点路径 | 鉴权方式 | 用途 |
| :--- | :--- | :--- |
| `POST /api/v1/ingest/drafts` | `Authorization: Bearer <ingest_token>` | 外部 Webhook / 快捷指令 / CLI 统一投递草案与附件（JSON 或 Multipart，支持幂等去重） |
| `POST /agent/v1/triage/run` | `Authorization: Bearer <cluster_token>` | Agent 侧无状态沙箱 ACP 整理 RPC，禁用工具与写权限，仅返回结构化分类匹配 JSON |

---

## 8. Web 控制台交互设计与单 HTML 原型说明

基于最新控制台视觉规范（`#0f172a` 深色可折叠侧边栏、`#2563eb` 激活态、顶栏毛玻璃操作条与卡片/抽屉体系），配套输出了零外部依赖的单文件可交互原型：
- 交互原型文件：[taskflow_console_v2.3_draft_inbox_prototype.html](file:///home/rangh/aispace/task-flow/docs/prototypes/taskflow_console_v2.3_draft_inbox_prototype.html)

主要界面模块与交互设计：
1. **全局随手记弹窗（顶栏 `+ 随手记` / 快捷键 `Alt+N`）**：支持 Markdown 输入、快捷语法标签（`#工作区`、`@工作`、`@生活`、`!P1`）、剪贴板粘贴截图（`paste`）、文件拖拽上传与 `Ctrl+Enter` 秒提交。
2. **「临时草案」独立视图（侧边栏第 2 项，带待处理角标）**：
   - 顶部状态分栏（`待处理` / `已分配推进` / `备忘归档` / `已合并` / `全部`）与整理引擎实时状态胶囊；
   - 多维筛选（领域/类型/推荐工作区/关键字）与多选批量工具栏（「合并草案」「重整理」「归档」）；
   - 草案卡片直接呈现整理摘要、附件缩略、推荐工作区置信度与理由，以及快捷分派入口。
3. **草案详情侧滑抽屉**：支持原文与整理结果切换、字段锁定式内联编辑、附件预览与交接路径显示、手工改选工作区候选与重整引擎重跑。
4. **合并弹窗与正式分派附件交接弹窗**：多条合并预览合并后正文与去重附件；正式分派弹窗根据目标工作区状态（`IDLE` / `RUNNING` / `UNBOUND` / `MIGRATING`）及仓类型（`BUILTIN_MANAGED` / `EXTERNAL`）实时预览 `drafts/<draft_id>/` 交接路径与同步行为，确认后直接联动更新工作区任务与文件浏览树。
5. **整理引擎设置抽屉 & Webhook / 快捷指令抽屉**：可视化切换三大 Provider，管理接入令牌并提供可一键复制的 `curl` / 快捷指令配置以及内置「模拟 Webhook 推送」体验闭环。

---

## 9. 分阶段实施路线图与验收测试矩阵

### 9.1 分阶段落地计划

- **Phase 1（核心收件箱、附件管理、合并与正式交接闭环）**：
  - `taskflow-proto/src/drafts.rs` + `Workspace.routing_keywords`；
  - `taskflow-storage` 迁移 `0008_draft_inbox_and_triage.sql` 及 `DraftRepo`；
  - Control HTTP API（开启 `axum` `multipart`）、L1 规则整理引擎、附件安全预览下载、多条合并及复用 v2.1 `BuiltinGit` + `sync-files` 的正式分派附件交接；
  - 前端全局随手记弹窗、临时草案视图、详情抽屉、合并与分派交接弹窗，以及工作区 `routing_keywords` 配置。
- **Phase 2（双 AI 自动整理 Provider 接入）**：
  - `LLM_API` Provider（复用共享资源 `ENDPOINT` + `API_TOKEN` 与 `build_external_http_client_async`）；
  - Agent 侧 `/agent/v1/triage/run` 只读无状态沙箱 RPC 与 Control `ACP_AGENT` Provider 调度；
  - 整理引擎设置 UI、`user_locked_fields` 覆写保护与 L2 异常降级 L1 保障。
- **Phase 3（外部 Webhook / 快捷指令与权限隔离加固）**：
  - `draft_ingest_tokens` CRUD/轮换/吊销与最小权限中间件；
  - `POST /api/v1/ingest/drafts`（JSON + Base64、Multipart、`Idempotency-Key`/`external_ref` 去重）；
  - 前端接入助手抽屉与模拟验证闭环。

### 9.2 核心验收测试矩阵

| 验收维度 | 目标测试场景与通过标准 |
| :--- | :--- |
| **存储与事务合并** | 多条草案合并保留源草案 `MERGED` 溯源，附件合并无丢失；删除未交接草案同步清理临时磁盘目录 |
| **L1 + L2 整理与回退** | 显式 `#工作区`/`@生活`/`!P1` 命中率 100%；`LLM_API` / `ACP_AGENT` 返回非法 JSON 或超时时自动降级保留 L1 结果且不丢失原文 |
| **ACP 整理沙箱安全** | 构造含“写入 `/etc/passwd` 或运行 shell 命令”的注入文本触发 `ACP_AGENT` 整理，验证所有 `fs/*`/`terminal/*`/权限请求被拒绝 |
| **正式分派与附件交接** | `BUILTIN_MANAGED` 工作区在 `IDLE` 下分派后，`BuiltinGit` 生成包含 `drafts/<id>/DRAFT.md` 与附件的新 Commit 且节点工作目录同步存在该文件；Control 临时附件文件清理后，草案附件接口仍能透明读取；`RUNNING` 标记 `pending_sync`；`MIGRATING` 返回 `409` |
| **Webhook 隔离与幂等** | 同一 `external_ref` 重复 POST 返回同一 `draft_id`（`deduplicated=true`）；使用 `ingest_token` 访问 `/api/v1/workspaces` 与 `/api/v1/resources` 返回 `401/403` |
