# TaskFlow v2.2 增量详细设计说明书：通用共享基础数据、多凭证托管与按需动态挂载方案

**文档性质**：专项增量详细设计说明书（归档路径：`docs/design_v2.2_shared_resources_and_credentials.md`）  
**基线参考**：基于《TaskFlow 统一任务进展管理与跨计算节点调度迁移系统详细设计说明书》（[`docs/taskflow_system_design.md`](./taskflow_system_design.md)）、[`docs/design_v2.1_process_data_and_file_workspace.md`](./design_v2.1_process_data_and_file_workspace.md) 及 `muidea/task-flow`（`v0.2.0-rc.26`）增量演进  
**当前状态**：已实现并演进交付至 `v0.2.0-rc.49`（`master` @ `a413143`；下文保留 v2.2 初版设计规格）

---

## 1. 需求背景、收口原则与核心边界

### 1.1 场景与问题剖析

在多 Workspace 协同开发、运维与自动化部署场景下（例如多个工程共用一套云上服务器群、Harbor 镜像仓库、数据库实例、监控/DNS/代码平台 API Token），当前 `v0.2.0-rc.26` 仅支持单 TaskItem 级 `env_overrides` 与单个 Git 字段的 `credential_ref` 字符串，存在以下痛点：

1. **重复录入与难以轮换**：同一台服务器 IP、同一组账号密码或 API Token 需要在多个 Workspace / TaskItem 中反复填写；密钥或 IP 变更时需逐个 Workspace 修改。
2. **多份凭证并存冲突**：单个 Workspace 往往同时需要**多台服务器 + 多组账号密码 + 多个 API Token**（例如云厂商 API Token、镜像仓库账号密码、数据库账密、生产服务器 SSH 与 sudo 密码），手工塞进环境变量极易命名冲突。
3. **明文落盘与泄漏风险**：若将服务器清单或凭证写入 Workspace 工作目录（`work_dir`），会被内置 Git 与 `.taskflow/context.json` 持久化并随快照跨节点传播，极易随终端输出/SSE/智能体上下文泄漏。
4. **缺少按组/环境批量挂载能力**：维护某套环境（如所有带 `env:prod` 标签的服务器）时，按单条手动绑定维护成本高，新增一台机器后需要每个相关 Workspace 逐一补绑。

### 1.2 七项核心设计原则（P1–P7）

| 序号 | 收口原则 | 核心约束 |
| :--- | :--- | :--- |
| **P1** | **敏感凭据与非敏感资产严格分离** | 密码、Token、私钥、AK/SK 等全部收归 **凭据库（`Credentials`）** 并采用 AEAD 强加密落盘；服务器 IP/端口/标签/连接元数据收归 **共享资产目录（`SharedResources`）**，通过引用关联凭据 |
| **P2** | **写后永不回显明文** | 所有 API 与 Web 控制台均不提供明文凭据读取接口，前端列表与详情仅展示凭据类型、掩码摘要（尾号/用户名/公钥指纹）及引用计数 |
| **P3** | **双重维度支持多份凭证并存** | ① 单项资产（如一台 `SERVER`）支持按 `role` 槽位绑定多份凭据（`ssh`/`sudo`/`service_api` 等）；② 单个 Workspace 支持挂载多台服务器与多份独立凭据，按 `alias` 隔离命名空间 |
| **P4** | **显式绑定与资产组/环境标签动态挂载并存** | 支持单个勾选与按 `group` / `tags` 选择器（如 `group=cloud-prod, tag=env:prod`）一键动态挂载；解析冲突时显式绑定优先于选择器 |
| **P5** | **绝不进入 Git、MigrationOrder 与工作区上下文** | 运行时资产清单与凭证文件只由控制面经加密/内部通道下发至节点临时沙箱 `tmp/.taskflow-runtime/`（权限 `0700`/`0600`），工作区停机、迁移 `quiesce` 与 `GC` 时立即擦除，目标节点激活时实时重建 |
| **P6** | **受控更新与执行不中断** | 修改全局资产/凭据或调整 Workspace 绑定后：**空闲态自动下发刷新**；**运行中不打断当前执行，置位“基础数据待同步”**，并在下轮执行派发前自动刷新生效或支持人工显式触发刷新 |
| **P7** | **多凭据全链路日志脱敏** | Agent 自动收集本次注入的全部密文值，在 PTY 与 ACP 输出流中统一脱敏为 `[REDACTED:<alias>]`，降低终端打印与 LLM 上下文意外泄漏风险 |

---

## 2. 三层模型与协议契约（`taskflow-proto`）

### 2.1 三层逻辑架构

```text
+-------------------------------------------------------------------+
| Layer 1: 凭据库 Credentials (AEAD 加密托管)                        |
|   - PASSWORD (账号+密码)        - API_TOKEN (Token + Scheme/Header) |
|   - SSH_KEY  (私钥+可选口令)    - KV_SECRET (AK/SK 等多键值秘钥)     |
+-------------------------------------------------------------------+
                                ^ (按 role 槽位引用 / 或直接引用)
+-------------------------------------------------------------------+
| Layer 2: 共享资产目录 SharedResources (结构化非敏感数据)             |
|   - SERVER   (主机/端口/环境/分组/跳板机/多凭据槽位 [ssh,sudo,...])   |
|   - ENDPOINT (数据库/API/对象存储 URI/区域 + 多凭据槽位)             |
|   - KV_CONFIG(通用非敏感环境/集群清单 JSON 或键值对)                  |
+-------------------------------------------------------------------+
                                ^ (显式绑定 OR 资产组/标签选择器)
+-------------------------------------------------------------------+
| Layer 3: Workspace 按需绑定 WorkspaceResourceBindings              |
|   - alias 命名空间隔离 + 可选标准 CLI env_aliases 映射 + 只读开关      |
|   - Agent 侧仅物化到 tmp/.taskflow-runtime/ (不入 Git，迁移时重建)    |
+-------------------------------------------------------------------+
```

### 2.2 凭据库模型（`Credential`）

```rust
pub enum CredentialKind {
    Password, // 账号密码（username + password）
    ApiToken, // API Token（token + scheme + header_name + base_url_hint）
    SshKey,   // SSH 私钥（username + private_key + passphrase）
    KvSecret, // 多字段密钥包（BTreeMap<String, String>）
}

pub struct CredentialSummary {
    pub credential_id: String,        // 如 CRED-CLOUDFLARE / CRED-HARBOR-BOT
    pub name: String,
    pub kind: CredentialKind,
    pub owner_group: String,
    pub tags: Vec<String>,
    pub description: String,
    pub masked_preview: String,       // 如 "user: ops | ****9f2a" 或 "SHA256:ab12..."
    pub header_name: Option<String>,  // ApiToken 展示用，如 "Authorization" / "X-API-Key"
    pub scheme: Option<String>,       // ApiToken 展示用，如 "Bearer" / "Basic" / "Raw"
    pub revision: i64,                // 每次轮换递增，触发关联工作区同步状态重算
    pub reference_count: u64,         // 被资产槽位 + Workspace + Git/PDS 引用的总次数
    pub created_at: String,
    pub updated_at: String,
    pub rotated_at: Option<String>,
}

/// 仅用于创建 / 轮换请求体，绝不出现在任何 GET 响应中
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CredentialSecretPayload {
    Password {
        username: String,
        password: String,
    },
    ApiToken {
        token: String,
        #[serde(default = "default_token_scheme")]
        scheme: String,       // "Bearer" | "Basic" | "Token" | "Raw"
        #[serde(default = "default_auth_header")]
        header_name: String,  // 默认 "Authorization"
        #[serde(default)]
        endpoint_hint: Option<String>,
    },
    SshKey {
        username: String,
        private_key: String,
        #[serde(default)]
        passphrase: Option<String>,
    },
    KvSecret {
        entries: BTreeMap<String, String>,
    },
}
```

> **兼容现有 Git / 中间数据目录凭据引用**：  
> `GitRepoSource::External { credential_ref }` 与 `ProcessDataStoreConfig.credential_ref` 原有明文值继续保持兼容；若填写格式为 `cred:<credential_id>`，控制面在向 Agent 签发或预拉取前自动从凭据库解密对应 `ApiToken` / `Password` / `SshKey` 并经一次性内部上下文通道下发（仍不落入工作区上下文文件）。

#### 凭据字符支持与安全边界约定（`v2.2` 增补）

- **全字符支持**：凭据保险库（`PASSWORD`、`API_TOKEN`、`SSH_KEY`、`KV_SECRET`）与元数据字段（`name`、`owner_group`、`tags`、`description`）均支持引号（`"`、`'`）、反斜杠（`\`）、空格（含密文首尾空格）、`$`、各类可打印符号（如 `#`、`%`、`|`、`;`、`:`、`` ` ``、`<`、`>`、`&` 等）以及完整 Unicode 字符（中文、Emoji 等），不再限制为“普通字符”。
- **键名 Unicode 与派生环境变量规则**：`KV_SECRET` 与 `KV_CONFIG` 的键名同样支持完整 Unicode（含中文如 `密码`、`账号`、`区域`）与可打印符号（按 Unicode 码点计数 `1–64` 字符，禁止控制字符，最多 `128` 项）；纯 ASCII 且含字母数字的键名沿用 `normalize_env_segment` 规范化段名（100% 向后兼容），非 ASCII 或纯符号键名通过 `derive_kv_env_segment` 对 ASCII 大写修剪后的键名计算确定性 SHA-256 前缀派生 POSIX/Windows 安全环境变量段（`K_<8HEX>` 或 `<ASCII>_U<8HEX>`，防止 `数据库_1` 与 `缓存_1` 碰撞）。`resources.json` 同时输出 `key_envs`（原始键名 → 派生环境变量名）供精确查表，且 `env_aliases` 支持直接填写原始键名（如 `密码`、`app.密码`、`区域`）或派生段名映射自定义环境变量。
- **控制字符与长度安全约束**：
  - 单行字段（`name`、`owner_group`、`tags`、`Password.username`/`password`、`ApiToken.token`/`scheme`/`header_name`/`endpoint_hint`、`SshKey.username`/`passphrase`、`KvSecret` 键名）禁止所有非法控制字符（含 `\0`、`\r`、`\n`、`\t`、`\x1b` 等 C0/C1 控制符）；
  - 多行字段（`description`、`SshKey.private_key`、`KvSecret` 值）允许 `\n`/`\r`/`\t`，禁止 `\0`、`\x1b` 等非法控制字符；
  - 统一长度上限：`name <= 160`、`owner_group <= 128`、`tag <= 64`、`description <= 1024`、`username <= 256`、`kv_secret` 键 `<= 64`（最多 `128` 项）、单条密文 `<= 64 KiB`。
- **下游消费边界校验**：
  - `SSH_KEY` 以及挂载至 `SERVER` `ssh` 槽位的凭据用户名通过 `validate_ssh_username` 校验（允许 `DOMAIN\user` 域账号反斜杠、独立 `$`、Unicode，仍拒绝前导 `-`、空白、OpenSSH 分隔符及 `$(` 命令替换以防 `ssh/config` 注入）；
  - `Password` 凭据用于 Git HTTP Basic Auth 时仍遵循 RFC 7617 拒绝用户名包含 `:` 及 CR/LF/NUL；`API_TOKEN` / `KV_SECRET` 用于 HTTP Header 时仍拒绝 CR/LF/NUL（`API_TOKEN` 在写入 HTTP Header 时去首尾空白，但在保险库存储与环境变量注入中保持原值无损）。
- **端到端无损与零泄漏**：前端表单（含 `KV_SECRET` 行级 DOM `.value` 直赋）→ HTTP JSON → 控制面 AEAD 加解密 → `resource_sync` → Agent `resources.json` / 环境变量 / `SecretRedactor`（含 UTF-8 跨块流式脱敏）全程保证字节级无损往返；所有 `Debug` 实现、日志与 `GET` 接口绝不输出明文凭据。

### 2.3 共享资产目录模型（`SharedResource`）

支持一台服务器 / 服务端点绑定 **多个按 `role` 区分的凭据槽位**：

```rust
pub enum SharedResourceKind {
    Server,   // SSH/运维服务器
    Endpoint, // 通用服务端点（数据库/HTTP API/Harbor/S3/K8s 等）
    KvConfig, // 通用非敏感共享配置（JSON/KV）
}

pub struct ResourceCredentialSlot {
    pub role: String,          // 标准化小写字母数字下划线，如 "ssh", "sudo", "api", "db"
    pub credential_id: String, // 关联凭据库记录
    #[serde(default)]
    pub note: String,
}

#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SharedResourceSpec {
    Server {
        host: String,
        #[serde(default = "default_ssh_port")]
        port: u16,
        #[serde(default)]
        os_family: Option<String>,             // "linux" | "windows"
        #[serde(default)]
        arch: Option<String>,
        #[serde(default)]
        environment: Option<String>,           // "prod" | "staging" | "dev" | "test"
        #[serde(default)]
        bastion_resource_id: Option<String>,   // 可选跳板机 Server 资源 ID
        #[serde(default)]
        credential_slots: Vec<ResourceCredentialSlot>,
        #[serde(default)]
        extra_meta: BTreeMap<String, String>,  // 如 region, instance_id
    },
    Endpoint {
        protocol: String,                      // "https" | "postgres" | "mysql" | "redis" | "s3"
        endpoint_url: String,                  // 例如 "https://api.cloudflare.com/client/v4"
        #[serde(default)]
        environment: Option<String>,
        #[serde(default)]
        credential_slots: Vec<ResourceCredentialSlot>,
        #[serde(default)]
        extra_meta: BTreeMap<String, String>,
    },
    KvConfig {
        entries: BTreeMap<String, String>,     // 仅非敏感配置键值对
    },
}

pub struct SharedResource {
    pub resource_id: String,     // 如 SRV-PROD-WEB-01 / EP-CLOUDFLARE
    pub name: String,
    pub default_alias: String,   // 默认别名，如 "prod_web_01" / "www.muidea.com" / "prod-web-01"（^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$，禁止 .. 与尾随 .）
    pub owner_group: String,     // 资产分组，可用于资产组一键挂载
    pub tags: Vec<String>,       // 标签，如 ["env:prod", "role:web", "cloud:aliyun"]
    pub description: String,
    pub spec: SharedResourceSpec,
    pub revision: i64,
    pub bound_workspace_count: u64,
    pub created_at: String,
    pub updated_at: String,
}
```

### 2.4 Workspace 按需绑定与分组/标签一键挂载契约

```rust
#[serde(tag = "mode", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResourceBindingTarget {
    /// 显式绑定某项共享资产（服务器 / 端点 / 配置）
    DirectResource {
        resource_id: String,
        #[serde(default)]
        alias_override: Option<String>,
        /// 允许单槽位覆盖或透传自定义标准环境变量名：
        /// 例如 "ssh.password" -> "ANSIBLE_BECOME_PASS"，或 "TOKEN" -> "CLOUDFLARE_API_TOKEN"
        #[serde(default)]
        env_aliases: BTreeMap<String, String>,
    },
    /// 显式直接挂载独立凭据（不依赖具体服务器，如多个 API Token / 账号密码同时使用）
    DirectCredential {
        credential_id: String,
        alias: String, // 在当前 Workspace 内唯一，如 "cloudflare" / "harbor"
        #[serde(default)]
        env_aliases: BTreeMap<String, String>,
    },
    /// 按「资产组 / 环境标签」一键动态挂载多个共享资产
    ResourceSelector {
        #[serde(default)]
        owner_group: Option<String>,      // 如 "cloud-prod"
        #[serde(default)]
        required_tags: Vec<String>,       // AND 匹配，如 ["env:prod", "region:cn-hz"]
        #[serde(default)]
        kinds: Vec<SharedResourceKind>,   // 空则匹配所有资产类型
        #[serde(default)]
        alias_prefix: Option<String>,     // 如 "prod_"，自动拼接 default_alias 避免冲突
    },
}

pub struct WorkspaceResourceBinding {
    pub binding_id: String,
    pub workspace_id: String,
    pub target: ResourceBindingTarget,
    #[serde(default)]
    pub read_only_notice: Option<String>, // 展示给智能体与运维的用途/注意事项
    pub created_at: String,
    pub updated_at: String,
}
```

### 2.5 `Workspace` 同步追踪字段与保留环境变量约束

在 `Workspace` 模型中新增（沿用 `node_synced_commit_sha` 同构思路）：
- `resource_bundle_digest: Option<String>`：控制面当前有效绑定解析出的确定性 SHA-256 摘要（含资源版本号、凭据版本号、别名及映射规则）。
- `node_synced_resource_digest: Option<String>`：当前承载节点最近一次激活或刷新时回传确认的摘要。
- 当 `assigned_node_id.is_some()` 且 `resource_bundle_digest != node_synced_resource_digest` 时，控制面与 UI 自动识别为 **「基础数据待同步」**。

**系统保留环境变量保护**：校验自定义 `env_aliases` 禁止覆盖以下保留前缀/变量，防止污染系统与宿主机：
- `TASKFLOW_*`、`TF_SRV_*`、`TF_EP_*`、`TF_CFG_*`、`TF_CRED_*`
- `PATH`、`HOME`、`USERPROFILE`、`SHELL`、`PWD`、`TMP`、`TEMP`、`TMPDIR`、`LD_*`、`DYLD_*`、`GIT_*`、`HTTP_PROXY`、`HTTPS_PROXY`、`NO_PROXY`

---

## 3. 存储、加密安全与引用保护设计（`taskflow-storage`）

### 3.1 数据库增量迁移（`0007_shared_resources_and_credentials.sql`）

```sql
CREATE TABLE IF NOT EXISTS credentials (
    credential_id   TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL,
    owner_group     TEXT NOT NULL DEFAULT 'default',
    tags_json       TEXT NOT NULL DEFAULT '[]',
    description     TEXT NOT NULL DEFAULT '',
    masked_preview  TEXT NOT NULL,
    header_name     TEXT,
    scheme          TEXT,
    secret_nonce    BLOB NOT NULL,
    secret_cipher   BLOB NOT NULL,
    master_key_id   TEXT NOT NULL DEFAULT 'v1',
    revision        INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    rotated_at      TEXT
);

CREATE INDEX IF NOT EXISTS idx_credentials_group ON credentials(owner_group);

CREATE TABLE IF NOT EXISTS shared_resources (
    resource_id     TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL,
    default_alias   TEXT NOT NULL UNIQUE,
    owner_group     TEXT NOT NULL DEFAULT 'default',
    tags_json       TEXT NOT NULL DEFAULT '[]',
    description     TEXT NOT NULL DEFAULT '',
    spec_json       TEXT NOT NULL,
    revision        INTEGER NOT NULL DEFAULT 1,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_shared_resources_kind_group
    ON shared_resources(kind, owner_group);

CREATE TABLE IF NOT EXISTS workspace_resource_bindings (
    binding_id      TEXT PRIMARY KEY,
    workspace_id    TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    mode            TEXT NOT NULL, -- DIRECT_RESOURCE | DIRECT_CREDENTIAL | RESOURCE_SELECTOR
    target_json     TEXT NOT NULL,
    read_only_note  TEXT,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ws_res_bindings_ws
    ON workspace_resource_bindings(workspace_id);

ALTER TABLE workspaces ADD COLUMN resource_bundle_digest TEXT;
ALTER TABLE workspaces ADD COLUMN node_synced_resource_digest TEXT;
```

### 3.2 主密钥托管与 AEAD 加密

- **主密钥来源优先级**：
  1. 控制面环境变量 `TASKFLOW_MASTER_KEY`（32 字节 Hex / Base64 编码，推荐生产环境通过 systemd/Windows 服务凭据注入）；
  2. 控制面数据目录下的本地主密钥文件 `<control_data_dir>/master.key`（首次启动以原子写创建，Linux 下强制 `0600` 权限，Windows 下通过 ACL 限定当前服务账号）。
- **加密原语与 AAD 绑定**：
  - 使用 **`ChaCha20-Poly1305`（或 `AES-256-GCM`）** 对序列化后的 `CredentialSecretPayload` 加密；
  - 每次创建与轮换必须生成全新随机 96-bit Nonce，并将 `format!("{credential_id}:{kind}:{revision}")` 作为 AEAD **AAD（附加认证数据）**，防止密文在库内被跨记录调换。
- **免密模式策略**：
  - 控制面开启免密模式时仍正常落盘 AEAD 加密，Web UI 与 HTTP API **永远不返回明文**；仅允许持有内部 `cluster_token` 的受保护 Agent 运行时下发通道接收短期作用域密文包。

### 3.3 写入校验与引用保护（删除防误操作）

1. **创建/更新 Workspace 绑定前强校验**：
   - 检查绑定展开后的有效 `alias` 是否出现重复（例如显式绑定的别名撞上已存在条目）；
   - 检查所有用户自定义 `env_aliases` 值是否撞名（如两个独立 Token 同时映射 `API_TOKEN`），若冲突直接返回 `409 Conflict` 并列出冲突的资产/凭据名称；
   - **选择器（`ResourceSelector`）展开冲突裁决**：若多个通过选择器命中的资产 `default_alias`（加 `alias_prefix` 后）重名，或与显式绑定重名：
     - 显式绑定始终优先；
     - 同属选择器的重名条目按 `resource_id` 自动加后缀（如 `<alias>_2`）或在 UI 预览提示；
   - 检查是否引入了循环跳板机（`bastion_resource_id` 链存在环或指向非 `Server` 类型时返回 `400 Bad Request`）。
2. **删除引用保护**：
   - 删除某把 `Credential` 前：检查是否有 `SharedResource.credential_slots`、`WorkspaceResourceBinding` 或 `Workspace.git_source` / `process_data_store`（`cred:<id>`）引用；若有，返回 `409 Conflict` 并附带引用对象清单；
   - 删除某项 `SharedResource` 前：检查是否有 `WorkspaceResourceBinding`（`DirectResource`）或其他 `Server.bastion_resource_id` 引用；若有，返回 `409 Conflict`；
   - 选择器匹配属于动态引用，若删除某台仅被 `ResourceSelector` 覆盖的服务器，提示影响到的 Workspace 列表但允许确认后删除，并触发关联 Workspace 重算 `resource_bundle_digest`。

---

## 4. 运行态物化、多凭证命名空间隔离与安全边界（`taskflow-agent-mods`）

### 4.1 物理落盘位置与三目录边界

严格遵照 v2.1 三目录规范：
- **所有运行时解析结果统一写入临时目录 `tmp/.taskflow-runtime/`**（`0700` 权限）：
  - `tmp/.taskflow-runtime/resources.json`：非敏感结构化清单（暴露 `$TASKFLOW_RESOURCES_FILE`）；
  - `tmp/.taskflow-runtime/ssh/config`：生成的标准 OpenSSH 配置（暴露 `$TASKFLOW_SSH_CONFIG`）；
  - `tmp/.taskflow-runtime/ssh/<alias>_<role>.key`：权限 `0600` 的临时私钥文件（仅在存在 `SSH_KEY` 时生成）；
  - `.gitignore` / `WorkspaceSanitizer`：**`tmp/` 目录已被隔离且永不进内置 Git、永不跨节点迁移**；同时为防误复制，每次 `quiesce_workspace`、`gc_workspace` 以及新 Epoch 激活前先递归清零并擦除 `tmp/.taskflow-runtime/`。

### 4.2 非敏感 `resources.json` 清单格式

Agent 与控制面约定以下稳定 JSON 结构（**严禁包含任何明文密码/Token/私钥内容**，只写清“怎么消费”以及对应的环境变量名）：

```json
{
  "schema_version": "2.2",
  "workspace_id": "WS-CLOUD-CFG",
  "bundle_digest": "e3a9...",
  "servers": [
    {
      "alias": "prod_web_01",
      "resource_id": "SRV-PROD-WEB-01",
      "host": "10.0.1.11",
      "port": 22,
      "owner_group": "cloud-prod",
      "tags": ["env:prod", "role:web"],
      "ssh_host_alias": "prod_web_01",
      "bastion_alias": "jump_hz",
      "credentials": {
        "ssh": {
          "credential_id": "CRED-PROD-SSH",
          "kind": "SSH_KEY",
          "username_env": "TF_SRV_PROD_WEB_01_SSH_USER",
          "key_file": "/.../tmp/.taskflow-runtime/ssh/prod_web_01_ssh.key"
        },
        "sudo": {
          "credential_id": "CRED-PROD-SUDO",
          "kind": "PASSWORD",
          "username_env": "TF_SRV_PROD_WEB_01_SUDO_USER",
          "password_env": "TF_SRV_PROD_WEB_01_SUDO_PASS"
        }
      }
    }
  ],
  "endpoints": [
    {
      "alias": "harbor",
      "resource_id": "EP-HARBOR",
      "protocol": "https",
      "endpoint_url": "https://registry.example.com",
      "credentials": {
        "auth": {
          "credential_id": "CRED-HARBOR-BOT",
          "kind": "PASSWORD",
          "username_env": "TF_EP_HARBOR_AUTH_USER",
          "password_env": "TF_EP_HARBOR_AUTH_PASS"
        }
      }
    }
  ],
  "credentials": [
    {
      "alias": "cloudflare",
      "credential_id": "CRED-CF-DNS",
      "kind": "API_TOKEN",
      "scheme": "Bearer",
      "header_name": "Authorization",
      "token_env": "TF_CRED_CLOUDFLARE_TOKEN",
      "env_aliases": ["CLOUDFLARE_API_TOKEN"]
    },
    {
      "alias": "aliyun_ak",
      "credential_id": "CRED-ALIYUN-RAM",
      "kind": "KV_SECRET",
      "keys": ["ACCESS_KEY_ID", "ACCESS_KEY_SECRET"],
      "env_prefix": "TF_CRED_ALIYUN_AK_"
    }
  ],
  "kv_configs": [
    {
      "alias": "cluster_vars",
      "resource_id": "CFG-CLUSTER-HZ",
      "entries": { "REGION": "cn-hangzhou", "VPC_ID": "vpc-123" }
    }
  ]
}
```

### 4.3 多份凭证命名空间环境变量注入规则

设规范化函数 `norm(s)` = 转大写并将非 `[A-Z0-9]` 字符替换为 `_`（连续 `_` 合并）。Agent 在构建 PTY/ACP 进程环境时注入以下变量（**每次重启/派发新轮次前先清理旧的 `TF_SRV_*`、`TF_EP_*`、`TF_CFG_*`、`TF_CRED_*` 与上次记录的 `env_aliases`，避免解绑后残留**）：

| 挂载来源 | 凭据类型 | 自动生成环境变量（隔离永不冲突） | 可选 `env_aliases` 支持 |
| --- | --- | --- | --- |
| **`SERVER`**（别名 `A`，槽位 `R`） | `PASSWORD` | `TF_SRV_<A>_<R>_USER`, `TF_SRV_<A>_<R>_PASS` | 如 `env_aliases["ssh.password"] = "PROD_SSH_PASS"` |
| | `API_TOKEN` | `TF_SRV_<A>_<R>_TOKEN`, `TF_SRV_<A>_<R>_HEADER`, `TF_SRV_<A>_<R>_SCHEME` | 如 `env_aliases["api.token"] = "NODE_EXPORTER_TOKEN"` |
| | `SSH_KEY` | `TF_SRV_<A>_<R>_USER`, `TF_SRV_<A>_<R>_KEY_FILE`（及 `<R>_PASSPHRASE` 若设置） | 同步写入 `$TASKFLOW_SSH_CONFIG` |
| | `KV_SECRET` | `TF_SRV_<A>_<R>_<KEY>` | 按 `<role>.<key>` 映射 |
| | 服务器元数据 | `TF_SRV_<A>_HOST`, `TF_SRV_<A>_PORT` | — |
| **`ENDPOINT`**（别名 `A`，槽位 `R`） | 任意类型 + 元数据 | `TF_EP_<A>_URL` + 同上 `TF_EP_<A>_<R>_*` | 如 `env_aliases["auth.token"] = "CF_API_TOKEN"` |
| **`DirectCredential`**（别名 `A`） | `PASSWORD` | `TF_CRED_<A>_USER`, `TF_CRED_<A>_PASS` | `USERNAME` -> `DOCKER_USER`, `PASSWORD` -> `DOCKER_PASS` |
| | `API_TOKEN` | `TF_CRED_<A>_TOKEN`, `TF_CRED_<A>_HEADER`, `TF_CRED_<A>_SCHEME` | `TOKEN` -> `CLOUDFLARE_API_TOKEN` / `GH_TOKEN` |
| | `KV_SECRET` | `TF_CRED_<A>_<KEY>` | `<KEY>` -> 自定义标准 CLI 变量名 |
| | `SSH_KEY` | `TF_CRED_<A>_USER`, `TF_CRED_<A>_KEY_FILE` | — |
| **`KV_CONFIG`**（别名 `A`） | 非敏感 KV | `TF_CFG_<A>_<KEY>` | 仅非敏感配置透传 |
| 索引入口文件 | — | `TASKFLOW_RESOURCES_FILE`, `TASKFLOW_SSH_CONFIG` | — |

### 4.4 SSH 配置生成与跳板机串联

Agent 在 `tmp/.taskflow-runtime/ssh/config` 为每台绑定了 `ssh` 凭据（或显式启用 SSH）的 `Server` 生成独立 `Host <alias>` 段：

```sshconfig
Host jump_hz
  HostName 47.98.10.2
  Port 2222
  User bastion
  IdentityFile "/.../tmp/.taskflow-runtime/ssh/jump_hz_ssh.key"
  IdentitiesOnly yes
  StrictHostKeyChecking accept-new
  UserKnownHostsFile "/.../tmp/.taskflow-runtime/ssh/known_hosts"

Host prod_web_01
  HostName 10.0.1.11
  Port 22
  User ops
  ProxyJump jump_hz
  IdentityFile "/.../tmp/.taskflow-runtime/ssh/prod_web_01_ssh.key"
  IdentitiesOnly yes
  StrictHostKeyChecking accept-new
  UserKnownHostsFile "/.../tmp/.taskflow-runtime/ssh/known_hosts"
```

- 当 `ssh` 槽位为 `PASSWORD` 时，不写 `IdentityFile`（设置 `PreferredAuthentications password,keyboard-interactive`），并在 `$TASKFLOW_RESOURCES_FILE` 指明 `$TF_SRV_<A>_SSH_PASS`；
- Windows Agent 上若存在 SSH 私钥文件，调用 `icacls` 仅保留当前用户读权限，确保 OpenSSH for Windows 不会因权限过宽拒用私钥。

### 4.5 ACP 边界与全链路多凭据脱敏

1. **ACP 文件工具防御**：在 `acp_driver.rs` 中拒绝 `fs/read_text_file` 读取 `tmp/.taskflow-runtime/ssh/*.key` 私钥文件与 `tmp/.taskflow-runtime/.secrets.json`（只允许通过 `ssh -F "$TASKFLOW_SSH_CONFIG" <alias>` 或环境变量消费）；
2. **输出流实时脱敏（`OutputRingBuffer` / PTY & ACP stdout/stderr）**：
   - 激活或刷新资源束时，Agent 将所有长度 `>= 6` 的密文值（包含多行私钥、Token、密码、AK/SK）注册到本 Workspace 的 `SecretRedactor`（按长度降序或 Aho-Corasick 自动机匹配）；
   - PTY 分块输出与 ACP 工具返回文本在写入 SSE 与输出缓存前经过脱敏过滤，替换为 `[REDACTED:<alias>]`（单块边界做跨 chunk 前缀缓冲匹配，防止 Token 恰好被缓冲边界截断漏脱敏）。

---

## 5. 动态同步、跨节点迁移与运行态重建闭环（`taskflow-control-mods`）

### 5.1 控制面集中下发与摘要一致性

- **绝不在节点本地缓存长期明文凭据**：
  - `MigrationOrder` 与 `AgentRuntimeMeta` 只携带 `resource_bundle_digest`；
  - 控制面仅在 **2 个时机** 通过带 `X-TaskFlow-Cluster-Token` 的内部 RPC 向承载节点即时下发解密后的 `ResolvedWorkspaceResourcesPayload`：
    1. **目标节点激活后（`POST /agent/v1/workspaces/{id}/resources/sync`）**；
    2. **资源更新或手动同步触发时（`POST /api/v1/workspaces/{id}/resources/sync`）**。

### 5.2 变更同步策略（与 v2.1 文件编辑保持严格一致）

当用户执行以下任一操作时，控制面重算受影响 Workspace 的 `resource_bundle_digest`：
- 修改或轮换了某个被绑定的 `Credential`；
- 修改了某个 `SharedResource`（如变更服务器 IP、端口、标签、分组、凭据槽位）；
- 增删或修改了某个 `WorkspaceResourceBinding`（含资产组新增服务器命中既有 `ResourceSelector`）。

随后按 Workspace 当前状态自动分发：

| Workspace 当前状态 | 控制面与 Agent 行为 | 用户态表现 |
| --- | --- | --- |
| **`UNBOUND` / `COMPLETED`** | 仅更新控制面 DB 中的目标 `resource_bundle_digest`，无需推送节点 | 调度激活时自动携带最新资源下发 |
| **`IDLE` / `BLOCKED` / `PAUSED`** | 控制面异步/即时调用 Agent `POST /resources/sync`，Agent 重写 `tmp/.taskflow-runtime/` 并更新内存 env，成功后更新 `node_synced_resource_digest` | 状态提示已同步最新基础数据（若节点离线或短暂失败则保持“待同步”，待心跳/下次触发补齐） |
| **`ACTIVE` / `AWAITING_INPUT` / `MIGRATING`** | **不中断当前正在运行的 PTY/ACP 进程**，保持 `node_synced_resource_digest != resource_bundle_digest` | Web UI 显示 **「基础数据待同步」** 横幅与手动刷新按钮；`state_ledger` 在**分派下一条 `READY` TaskItem 前**自动先执行一次 `/resources/sync`；若当前处于等待输入，用户可手动重启或等本轮结束后生效 |

### 5.3 跨节点迁移时序

```text
Control                        Source Agent                       Target Agent
   |                                |                                  |
   |-- POST /quiesce -------------->|                                  |
   |                                |-- 停机并立即擦除 ---------------->| (N/A)
   |                                |   tmp/.taskflow-runtime/         |
   |<-- Quiesce OK -----------------|                                  |
   |                                                                   |
   |-- POST /activate (工作目录 + data_dir 恢复) ---------------------->|
   |<-- Activate OK ---------------------------------------------------|
   |                                                                   |
   |-- POST /resources/sync (解密下发最新服务器列表 + 多凭据物化包) ----->|
   |                                |   写入 tmp/.taskflow-runtime/     |
   |                                |   注册 SecretRedactor 脱敏规则    |
   |<-- Sync OK (confirmed resource_bundle_digest) --------------------|
   |-- 更新 DB: node_synced_resource_digest = resource_bundle_digest --|
```

- **Agent 进程重启恢复**：若某节点 `taskflow-agent` 原地升级或意外重启，Control 在收到该节点带 `hosted_workspaces` 的首次心跳时发现本地缺少运行时资源（或 `agent` 上报的 `synced_resource_digest != db.resource_bundle_digest`），后台自动触发 `/resources/sync` 补齐。

---

## 6. Control HTTP API 与 Agent RPC 契约

### 6.1 Control HTTP API（全部受管理员 Bearer Auth 保护）

| 方法与路径 | 用途 | 关键请求/响应说明 |
| --- | --- | --- |
| `GET /api/v1/credentials` | 凭据列表 | 支持 `?kind=&group=&q=` 筛选；仅返回 `CredentialSummary`（含 `masked_preview`、`reference_count`） |
| `POST /api/v1/credentials` | 新增凭据 | 请求含 `CredentialSecretPayload`，AEAD 加密存储 |
| `PATCH /api/v1/credentials/{id}` | 更新凭据元数据 | 修改 `name`/`owner_group`/`tags`/`description` |
| `POST /api/v1/credentials/{id}/rotate` | 轮换凭据密文 | 更新密文并 `revision += 1`，触发受影响空闲 Workspace 自动同步 |
| `GET /api/v1/credentials/{id}/references` | 查看凭据引用详情 | 返回引用该凭据的资产列表、Workspace 绑定及 `git_source`/`process_data_store` |
| `DELETE /api/v1/credentials/{id}` | 删除凭据 | 存在任意引用时返回 `409 Conflict` |
| `GET /api/v1/resources` | 共享资产列表 | 支持 `?kind=&group=&tag=&q=` 筛选 |
| `POST /api/v1/resources` | 新增共享资产 | 校验 `default_alias` 唯一、`credential_slots` 存在、`bastion_resource_id` 无环 |
| `PATCH /api/v1/resources/{id}` | 更新共享资产 | `revision += 1`；若变更分组/标签/槽位/IP，重算关联与匹配选择器的 Workspace 摘要并推送空闲节点 |
| `GET /api/v1/resources/{id}/references` | 查看资产引用详情 | 返回直接绑定/选择器命中的 Workspace 及以其为跳板机的 Server |
| `DELETE /api/v1/resources/{id}` | 删除共享资产 | 被 `DirectResource` 或 `bastion_resource_id` 引用时返回 `409 Conflict` |
| `GET /api/v1/workspaces/{id}/resources` | 查看 Workspace 绑定与展开解析结果 | 返回原始 `bindings`、按当前资产池实时展开后的有效列表（含自动生成环境变量名表 + 脱敏预览）、`bundle_digest`、`node_synced_resource_digest` |
| `PUT /api/v1/workspaces/{id}/resources` | 整体保存 Workspace 资源绑定（或分组增删 API） | 保存前验证 `alias` 与 `env_aliases` 无冲突；返回 `{ resolved, dispatched, pending_sync }` |
| `POST /api/v1/workspaces/{id}/resources/preview` | 绑定试算预览 | 给定待保存的 `bindings`（如刚选的资产组/标签），实时返回命中的服务器/凭据清单及是否存在环境变量名冲突 |
| `POST /api/v1/workspaces/{id}/resources/sync` | 手动同步下发基础数据至节点 | 运行中（`ACTIVE`/`AWAITING_INPUT`）默认需提示或等待空闲；空闲/暂停态立即推送并刷新 `node_synced_resource_digest` |

### 6.2 Agent Internal RPC（`taskflow-agent-mods`）

| 方法与路径 | 用途 | 关键语义 |
| --- | --- | --- |
| `POST /agent/v1/workspaces/{id}/resources/sync` | 接收控制面加密频道下发的 `ResolvedWorkspaceResourcesPayload` | 校验 `epoch` + `instance_token` 栅栏；写入 `tmp/.taskflow-runtime/resources.json` 与 `ssh/config`（`0600` 私钥）；更新内存运行环境变量与 `SecretRedactor`；返回 `synced_resource_digest` |
| 心跳扩展 `HostedWorkspaceReport` | 上报本机当前同步的资源摘要 | 新增 `local_resource_digest: Option<String>`，用于 Agent 重启/漂移后自动检测重同步 |

---

## 7. Web 控制台交互设计

### 7.1 导航与信息架构

在左侧主导航中保留原有 3 项，克制新增 1 项一级菜单 **「基础数据」**（图标与全局一致），内部设 2 个二级子标签页：
1. **共享资产目录**（`#/resources`）：默认聚焦 **服务器列表（`SERVER`）**，通过类型筛选 Pill 切换「全部 / 服务器 / 服务端点 / 通用配置」；
2. **访问凭据库**（`#/resources/credentials`）：集中管理 `PASSWORD`、`API_TOKEN`、`SSH_KEY`、`KV_SECRET`。

### 7.2 「基础数据」视图核心交互

- **服务器与共享资产管理**：
  - 列表卡片展示：`别名 (default_alias)`、资产类型标签（`SERVER` / `ENDPOINT` / `KV_CONFIG`）、地址 `host:port`（含跳板机标识 `经由 jump_hz`）、分组与环境标签（`prod` / `staging`）、已配置的**多凭据槽位徽标**（如 `ssh:SSH_KEY` + `sudo:PASSWORD` + `api:API_TOKEN`）、关联 Workspace 计数；
  - 新增/编辑弹窗根据所选类型动态切换字段区域：
    - 选 `SERVER` 时支持选择多个凭据槽位（可点 `+ 添加凭据槽位`，如新增 `ssh`、`sudo`、`service_api` 并分别绑定不同凭据库条目）及可选跳板机；
  - 点击「被 N 个工作区使用」打开轻量引用抽屉，列出绑定了该资产的 Workspace 并可一键跳转。
- **访问凭据管理**：
  - 列表严格仅展示 `name`、`kind`、`owner_group`、`masked_preview`、最后轮换时间与引用计数；
  - 独立「**轮换密文**」弹窗：密码/Token/私钥输入框留空表示新建输入、不回显旧值，提交后立即全量触发已绑定空闲 Workspace 自动刷新、运行中 Workspace 标黄待同步。

### 7.3 Workspace 侧接入交互

1. **「新建工作区」弹窗与「工作区设置」弹窗**：
   - 在高级配置 / 设置弹窗新增「**共享基础数据与访问凭据绑定**」折叠卡片（摘要显示当前已绑定资产数与凭据数）：
     - **Tab A — 逐项勾选**：按「服务器 / 端点 / 配置 / 独立凭据」多选，行内可直接修改 Workspace 内 `alias` 及设置自定义标准环境变量映射（如 `CLOUDFLARE_API_TOKEN`），保存前实时检测并标红提示变量名冲突；
     - **Tab B — 按资产组 / 环境标签一键挂载**：选择 `分组 (owner_group)` + `标签 (tags)`（例如 `group=cloud-prod` 或 `tag=env:prod`），界面**即时预览**当前命中了哪些服务器与凭据，确认后一条 `ResourceSelector` 规则即可自动动态覆写/挂载整组环境。
2. **「Git / 中间数据目录」凭据选择集成**：
   - 在外部 Git 仓库与中间数据目录配置框中，原「访问凭证 / Token」输入旁增加快速下拉「从凭据库引用（`cred:...`）」，支持直接选用托管好的 `API_TOKEN` / `PASSWORD` / `SSH_KEY`，无需重复粘贴。
3. **工作区详情抽屉 & 文件浏览器联动**：
   - 工作区详情抽屉新增「**已挂载基础数据与环境变量速查**」折叠面板（完全脱敏，只展示别名、主机/URL、SSH 别名与应读取的变量名如 `$TF_SRV_PROD_WEB_01_SUDO_PASS`、`$TASKFLOW_SSH_CONFIG`、`$TASKFLOW_RESOURCES_FILE` 及一键复制按钮）；
   - 当 `resource_bundle_digest != node_synced_resource_digest` 时，工作区详情与控制台头部显示 **「基础数据待同步」** 横幅 + 「立即同步到节点」按钮。

---

## 8. 分阶段实施路线与验收测试矩阵

### 8.1 分阶段落地计划

1. **阶段 1（Proto + Storage + Crypto）**：
   - 新增 `taskflow-proto` 契约与保留变量校验；
   - 新增 SQLite 迁移 `0007`、`MasterKey` 加载器、`AEAD` 加解密服务、引用计数与 `409` 删除保护、绑定冲突检测单元单测。
2. **阶段 2（Control HTTP API + 动态展开器）**：
   - 实现凭据/资产 CRUD、轮换、引用反查、`Direct + ResourceSelector` 展开与冲突裁决、`cred:<id>` 对 Git/PDS 凭据的透明解引用、`bundle_digest` 计算及变更触发同步推送。
3. **阶段 3（Agent 运行时物化 + SSH/环境变量 + 脱敏）**：
   - 实现 `POST /agent/v1/workspaces/{id}/resources/sync`、`tmp/.taskflow-runtime/` 文件物化（Unix `0600` / Windows ACL）、`ProxyJump` `ssh_config` 生成、PTY/ACP 环境变量注入与切换清理、`SecretRedactor` 流式多凭据脱敏、ACP 私钥读取拦截、`quiesce`/`gc` 彻底擦除。
4. **阶段 4（Web 控制台原型确认 + 前端落地）**：
   - 先输出单 HTML 交互原型 `docs/prototypes/taskflow_console_v2.2_shared_resources_prototype.html` 评审定稿，再将交互集成到 `frontend/`。
5. **阶段 5（跨节点 E2E 回归与发布）**：
   - Linux & Windows CI 门禁与 E2E 全量通过后发版。

### 8.2 核心验收测试矩阵

| 编号 | 验收场景 | 验证要点 |
| --- | --- | --- |
| **T1** | 凭据加密与只写不回显 | SQLite 密文列不可读明文，AAD 篡改校验失败；所有 HTTP `GET` 接口仅返回 `masked_preview` |
| **T2** | 多凭据并存与冲突检测 | 单台 Server 同时挂 `ssh` + `sudo` + `api` 三份不同凭据 + Workspace 同时挂 2 个 API Token + 1 组 AK/SK；同名自定义 `env_aliases` 返回 `409` |
| **T3** | 资产组/环境标签一键动态挂载 | 绑定 `tags=["env:prod"]` 后新增第 2 台 `env:prod` 服务器，空闲工作区自动同步并在 `$TASKFLOW_RESOURCES_FILE` 生效 |
| **T4** | 跨节点迁移防泄漏重建 | 源节点 `quiesce` 立即擦除 `tmp/.taskflow-runtime/`；Git 提交与 `context.json` 中不含任何资源与密文；目标节点激活后自动恢复全套环境变量与 `ssh_config` |
| **T5** | 运行中轮换凭据不中断 | `ACTIVE` 态轮换 API Token，当前任务继续跑通，`node_synced_resource_digest` 保持旧值并提示待同步；下一条 Item 启动或手动刷新后注入新 Token |
| **T6** | 全链路脱敏与 ACP 边界 | PTY/ACP 打印 `$TF_CRED_*_TOKEN` 或私钥内容时输出流被替换为 `[REDACTED:<alias>]`；ACP `fs/read_text_file` 尝试读取 `tmp/.taskflow-runtime/ssh/*.key` 被拒绝 |
