# TaskFlow v1.3 演进设计说明书：在线版本更新与多托管模式安全重启

> **状态**：已实现并收口（含 Control + Agent 双角色在线升级、空闲节点门禁、SQLite `VACUUM INTO` 热备、`节点与迁移` 内置版本视图、GitHub Release Manifest 发布及 multi-hosting 安装脚本）  
> **关联交互原型**：[`docs/prototypes/taskflow-v1.3-online-update-preview.html`](prototypes/taskflow-v1.3-online-update-preview.html)（完全自包含单文件交互原型，可直接离线浏览器打开体验）

---

## 1. 已确认设计原则与核心约束

基于产品与运维边界对齐，本次在线版本更新方案确立以下四项核心原则：

1. **单一权威更新源：GitHub Releases（`muidea/task-flow`）**
   - Control 端直接查询 GitHub Releases API 与下载发布资产，**Agent 不需要访问公网/GitHub**。
   - Control 验证 SHA256 后本地缓存发布包，通过内网 HTTP 端点 `/internal/v1/updates/packages/{version}/{platform}/{role}` 统一下发给各 Agent。
   - 可选支持 `TASKFLOW_GITHUB_TOKEN`（提高 API 配额或访问私有镜像）与 `update_http_proxy`（仅作用于 Control 请求 GitHub 的外网 HTTP 客户端；Control <-> Agent 内网 RPC 保持 `no_proxy()`）。
2. **双角色在线自更新：同时支持 `taskflow-control` 与 `taskflow-agent`**
   - 推荐并引导**先升级 Control、再升级 Agent**（Control 协议层通过 `#[serde(default)]` 向后兼容旧版 Agent）。
   - Control 自更新前自动通过 SQLite `VACUUM INTO` 生成一致性快照备份，防止数据库迁移失败导致数据损坏。
   - Control 持久化 `update_jobs` 升级工单与审计表（新增迁移 `0003_update_jobs.sql`）。
3. **严格的运行中任务保护门禁（要求节点排空/空闲才允许升级）**
   - **Control 端准入校验**：若目标 Agent 存在未结束/占位任务（`hosted_task_count > 0`），直接拒绝升级并返回 HTTP `409 ERR_NODE_BUSY`（提示先设置 `DRAINING` 等待任务完成，或人工迁出存量任务）。
   - **Agent 端二次复核**：Agent 收到 `POST /agent/v1/upgrade` 后再次向本地 `session-supervisor` 查询 `AGENT_TASKS_SNAPSHOT`，若本地仍有运行中或激活会话同样拒绝升级，防止 Control 与 Agent 短暂状态窗不一致误杀任务。
   - **排空加锁窗口**：空闲节点进入升级流程时，Control 自动将其置为 `DRAINING`（阻止调度器或拖拽期间新任务落入）；节点重启并以新版本重新心跳上线后，Control 自动将其恢复为 `ONLINE`（若升级前本身即为 `DRAINING` 且管理员未要求恢复，则记录升级前状态按配置处理，默认空闲一键升级恢复 `ONLINE`）。
   - **Control 自更新门禁**：若集群存在活跃迁移（`active_migrations > 0`），禁止 Control 发起自更新，避免四阶段迁移中途中断。
4. **全场景运行托管兼容：Windows 服务、Linux systemd 与手动启动**
   - 同时支持 **Linux `systemd`**、**Windows Service（SCM）** 以及 **Linux/Windows 手动前后台脚本启动**，避免不同部署方式下“升级重启失效”或端口未释放冲突。

---

## 2. 发布流水线与清单规范（`.github/workflows/release.yml`）

### 2.1 新增标准产物

当前 [`.github/workflows/release.yml`](../.github/workflows/release.yml) 已发布：
- `taskflow-<version>-windows-x64.zip`
- `taskflow-<version>-linux-x86_64.tar.gz`（建议将构建脚本包名随 `Cargo.toml` 版本联动，与 Windows 对齐）
- `SHA256SUMS`

为降低在线更新传输体积并免去跨平台解包差异，发布流水线补充产物：

1. **单二进制直传包（gzip/原始可执行文件）**：
   - `taskflow-control-linux-x86_64`
   - `taskflow-agent-linux-x86_64`
   - `taskflow-control-windows-x86_64.exe`
   - `taskflow-agent-windows-x86_64.exe`
2. **标准发布清单 `release-manifest.json`**：
   ```json
   {
     "schema_version": "1.0",
     "repo": "muidea/task-flow",
     "tag": "v0.2.0",
     "version": "0.2.0",
     "prerelease": false,
     "published_at": "2026-12-04T12:00:00Z",
     "notes_url": "https://github.com/muidea/task-flow/releases/tag/v0.2.0",
     "notes_summary": "- Web 全宽控制台与 HostInfo 档案\n- Agent 零配置自动注册与在线更新",
     "min_compatible_control_version": "0.2.0",
     "artifacts": {
       "linux-x86_64": {
         "control": {
           "filename": "taskflow-control-linux-x86_64",
           "url": "https://github.com/muidea/task-flow/releases/download/v0.2.0/taskflow-control-linux-x86_64",
           "sha256": "<64-hex>",
           "size_bytes": 18432100
         },
         "agent": {
           "filename": "taskflow-agent-linux-x86_64",
           "url": "https://github.com/muidea/task-flow/releases/download/v0.2.0/taskflow-agent-linux-x86_64",
           "sha256": "<64-hex>",
           "size_bytes": 15210400
         }
       },
       "windows-x86_64": {
         "control": {
           "filename": "taskflow-control-windows-x86_64.exe",
           "url": "https://github.com/muidea/task-flow/releases/download/v0.2.0/taskflow-control-windows-x86_64.exe",
           "sha256": "<64-hex>",
           "size_bytes": 17890200
         },
         "agent": {
           "filename": "taskflow-agent-windows-x86_64.exe",
           "url": "https://github.com/muidea/task-flow/releases/download/v0.2.0/taskflow-agent-windows-x86_64.exe",
           "sha256": "<64-hex>",
           "size_bytes": 14650800
         }
       }
     }
   }
   ```

---

## 3. 多托管模式安全替换、重启与自动回滚机制

这是跨平台自更新的核心难点：不同操作系统与启动方式对文件锁、进程树、服务控制器（SCM/systemd）的要求完全不同。

### 3.1 托管模式识别（自动识别 + 启动参数显式覆写）

二进制新增可选参数 `--hosting-mode auto|systemd|win-service|manual`（默认 `auto`）：

| 平台 | 运行方式 | 自动探测依据 | 环境变量 / 脚本支持 |
| --- | --- | --- | --- |
| Linux | `systemd` 服务 | `INVOCATION_ID` 非空 或 `NOTIFY_SOCKET` 存在（或父进程 PID 1 且非交互脚本） | [install-agent.sh](../scripts/install-agent.sh) `--systemd` 写入 `Restart=always` |
| Linux | 手动前/后台启动 | 无 systemd 标识（如 `start-cluster.sh`、`nohup`、前台终端） | 直接替换后 `exec` 原地接管 |
| Windows | Windows 服务（SCM） | 以 `--service`（由 SCM 拉起）启动；同时记录 `--service-name` | `install-agent.ps1 -AsService` / `install-control.ps1 -AsService` 注册为 Native SCM 服务 |
| Windows | 手动前/后台启动 | 非 `--service` 模式启动（`start-cluster.ps1`、`start-agent.cmd`、命令行直启） | 重启接力器按原工作目录与原始参数重拉进程 |

> **关键设计**：在 [Cargo.toml](../Cargo.toml) 如有需要引入 `windows-service`（仅 `cfg(windows)` 依赖）时实现原生 SCM 集成：服务注册名默认 `TaskFlowControl` / `TaskFlowAgent-<node_id>`；`Stop` 控制码无缝触发 `modorch` `shutdown_checked` 优雅停机。

### 3.2 Linux 升级与回滚流程

1. **下载与校验**：
   - 将新二进制下载（Agent 从 Control 内网接口流式下载）到同目录 `<exe>.stage.<version>`，逐块计算 SHA256，严格比对 `manifest` 中的 `sha256`。
   - 设置可执行权限 `0755`。
2. **备份与原子覆盖**：
   - 备份当前运行文件至 `<data_dir>/updates/backup/<bin>.v<old_version>`（或同目录 `.bak`）。
   - 执行 `std::fs::rename(&stage_path, &current_exe)`：Linux 内核允许替换正在执行的 inode，旧进程继续在原 inode 上运行直到退出，磁盘路径已指向新版本。
3. **双路径优雅重启**：
   - 先调用 `modorch` 受检停机 `shutdown_checked`（关闭 HTTP 监听 Socket、落盘 SQLite WAL、停掉定时器与 RPC 服务）。
   - **若 `systemd` 模式**：直接以退出码 `0` 退出（`systemd` 凭 `Restart=always` 在 `1~3s` 内自动拉起新版本）；需确认单元配置为 `Restart=always`（目前 `install-agent.sh` 已是 `Restart=always`，文档中的 `control.service` 建议也从 `on-failure` 升级为 `always` 或以特殊退出码/服务重启完成，统一改为 `Restart=always` 并以 `systemctl stop` 管理手动停机最一致）。
   - **若手动启动模式**：在 `shutdown_checked` 成功释放端口与锁文件后，主线程保存原始 `std::env::args_os()` 与 `current_exe`，调用 `std::os::unix::process::CommandExt::exec` **原地 `execv` 替换当前进程映像为新二进制**——不仅保留原 PID，连 `start-cluster.sh` / `stop-cluster.sh` 中的 `data/pids/*.pid` 文件也天然保持有效！
4. **启动期自检与自动回滚**：
   - 新进程收到内部标记 `--post-update-check --rollback-backup <path> --from-version <old>`（systemd 模式通过写入 `<data_dir>/updates/pending-verify.json` 状态文件识别）：
   - 新进程仅当成功完成 `modorch` `start()` 并且通过本地核心初始化（DB 迁移 / HTTP bind / Agent 首帧心跳）后，才清除 `pending-verify.json` 并标记本次升级 `SUCCEEDED`；
   - 若新进程在启动阶段 Panic 或 `setup/start` 返回错误（连续失败或 `pending-verify.json` 未被清除且退出异常）：恢复 `.bak` 覆盖回原路径并记录失败日志（manual 模式 `exec` 回旧版本，systemd 模式恢复二进制后让 systemd 下次拉起旧版本）。

### 3.3 Windows 升级与回滚流程（解决 `.exe` 运行中文件锁）

Windows 禁止直接覆盖或删除正在运行的 `.exe`（会报 `SHARING_VIOLATION`），但 **允许对正在运行的 `.exe` 执行同卷重命名**，且子进程可独立运行。完整闭环如下：

1. **下载校验**：下载到 `<exe>.new`，核对 SHA256 与 PE 可执行头（`MZ` 魔数）。
2. **Control 额外步骤**：先执行 SQLite `VACUUM INTO '<data_dir>/backups/taskflow-pre-<target>.db'`，备份失败则立即中止升级。
3. **重命名换位**：
   - 将当前运行的 `<exe>` 重命名为 `<exe>.old`（或先清理遗留 `.old` 后再重命名）。
   - 将 `<exe>.new` 重命名为 `<exe>`。
   - **关键保护**：如果在下一步启动接力器前出错，立即将 `<exe>.old` 改回 `<exe>`。
4. **拉起独立重启接力器（内置子模式 `--complete-update`）**：
   - 在触发自身 `modorch` `shutdown_checked` 之前（或拷贝当前 `<exe>.old` 到临时 `%TEMP%\tf-updater-<pid>.exe` 执行，避免占用目标目录文件），通过 `DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP` 启动接力进程，传入：
     - `--complete-update`
     - `--old-pid <current_pid>`
     - `--mode win-service|manual`
     - `--service-name <TaskFlow...>`（服务模式）或 `--exe-path <target_exe> --work-dir <cwd> --args-json <base64>`（手动模式）
     - `--backup-path <exe.old>`
     - `--health-url <http://127.0.0.1:port/healthz>`（Control / Agent 均暴露 `/healthz`）
5. **接力器执行序列**：
   1. 等待 `--old-pid` 完全退出（`OpenProcess(SYNCHRONIZE)` + `WaitForSingleObject`，超时 35s；保证旧进程已彻底释放 SQLite 文件锁与监听端口）。
   2. 启动新版本：
      - **`win-service` 模式**：执行 `sc.exe start <ServiceName>`（注意先确认服务已进入 `STOPPED` 状态）；
      - **`manual` 模式**：在原工作目录以原命令行参数启动 `<target_exe>`（若原在窗口运行，可重建进程；若以无窗口/后台启动，沿用 `CREATE_NO_WINDOW`；并更新 `data\pids\*.pid` 若检测到约定 pid 文件存在）。
   3. 轮询 `--health-url` 最长 `25s`：
      - 返回 HTTP `200 OK` -> 升级成功！延迟清理旧 `.old` 与临时更新器自身，退出接力器。
      - 超时或新进程启动即崩溃 -> **自动回滚**：停止失败进程/服务，将 `<target_exe>` 移走，把 `<exe.old>` 恢复为 `<target_exe>`，再启动旧版本服务/进程，向本地状态文件/Control 上报 `ROLLED_BACK`。

> 说明：建议在 `agent-rpc.rs` 新增 `GET /healthz`（返回 `{ "status": "ok", "version": "..." }`），以便 Windows 接力器与外部探活统一检查 Agent 健康状态。

---

## 4. 协议、存储与 API 设计

### 4.1 协议扩展（`crates/taskflow-proto`）

- 新增更新相关 DTO（`crates/taskflow-proto/src/update.rs`）：
  - `HostingMode`：`Systemd` | `WindowsService` | `Manual`
  - `UpdateRole`：`Control` | `Agent`
  - `UpdateJobStatus`：`Pending` | `Downloading` | `Verifying` | `Draining` | `Applying` | `Restarting` | `Succeeded` | `RolledBack` | `Failed`
  - `ReleaseManifest`、`PlatformArtifacts`、`ArtifactEntry`
  - `UpdateStatusResponse`（当前 Control 版本、最新版本、是否有更新、缓存状态、推荐顺序、各节点版本对比、进行中工单）
  - `TriggerControlUpdateRequest`（`target_version`、`allow_prerelease`）
  - `TriggerAgentUpdateRequest`（`node_ids: Vec<String>`、`target_version`）
  - `AgentUpgradeRequest`（`target_version`、`package_url`、`sha256`、`expected_size_bytes`）
  - `AgentUpgradeResponse`（`accepted`、`job_id`、`hosting_mode`、`message`）
- `HostInfo` 新增可选字段 `#[serde(default)] pub hosting_mode: String`（`"systemd" | "win-service" | "manual"`），由 Agent 自动采集并在心跳上报，Web 控制台一眼可见每台主机当前托管方式。

### 4.2 数据库迁移（`0003_update_jobs.sql`）

```sql
CREATE TABLE IF NOT EXISTS update_jobs (
    job_id TEXT PRIMARY KEY,
    role TEXT NOT NULL,                 -- 'CONTROL' | 'AGENT'
    target_id TEXT NOT NULL,            -- 'control' | node_id
    from_version TEXT NOT NULL,
    to_version TEXT NOT NULL,
    platform TEXT NOT NULL,             -- 'linux-x86_64' | 'windows-x86_64'
    hosting_mode TEXT NOT NULL,         -- 'systemd' | 'win-service' | 'manual'
    status TEXT NOT NULL,               -- 'PENDING' | ... | 'SUCCEEDED' | 'ROLLED_BACK' | 'FAILED'
    package_sha256 TEXT NOT NULL DEFAULT '',
    backup_path TEXT,
    restore_admin_status TEXT,          -- 升级前节点状态，完成后自动恢复
    error_detail TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT
);

CREATE TABLE IF NOT EXISTS release_cache (
    version TEXT PRIMARY KEY,
    manifest_json TEXT NOT NULL,
    fetched_at TEXT NOT NULL
);
```

### 4.3 Control & Agent HTTP 契约

| 端 | 方法与路径 | 说明 |
| --- | --- | --- |
| Control 外部 API | `GET /api/v1/updates/status` | 返回当前 Control 版本、各节点版本分布、最近一次检查的 GitHub Release 信息、进行中更新工单 |
| Control 外部 API | `POST /api/v1/updates/check` | 强制请求 GitHub Releases 获取最新 `release-manifest.json` 并落库缓存（支持 `?prerelease=true`） |
| Control 外部 API | `POST /api/v1/updates/control/apply` | 校验无活跃迁移 -> 下载并校验 Control 包 -> SQLite 备份 -> 写入 `update_jobs` -> 触发自更新重启 |
| Control 外部 API | `POST /api/v1/updates/nodes/{node_id}/apply` | **强制准入检查 `hosted_task_count == 0`（否则 409 `ERR_NODE_BUSY`）** -> 置节点 `DRAINING` -> 预缓存对应平台 Agent 包 -> 调用 Agent `/agent/v1/upgrade` |
| Control 外部 API | `POST /api/v1/updates/nodes/batch-apply` | 仅对选中的空闲节点串行或分批触发升级（自动跳过有任务节点并返回跳过明细） |
| Control 外部 API | `GET /api/v1/updates/jobs` | 查询历史更新工单与回滚审计 |
| Control 内部 API | `GET /internal/v1/updates/packages/{version}/{platform}/{role}` | Agent 内网流式下载已校验的升级包（支持 `Range` / 流式传输） |
| Agent RPC API | `GET /healthz` | 本地健康检查（供升级接力器探活） |
| Agent RPC API | `POST /agent/v1/upgrade` | 复核本地活跃任务为 0 -> 从 Control 下载并核验 SHA256 -> 按宿主模式执行备份、替换与受控重启 |

---

## 5. Control Web 控制台交互规划（直接集成于「节点与迁移」）

**保持左侧 4 个主导航菜单不变**（`监控总览` / `任务管理` / `节点与迁移` / `迁移记录`），不单独拆分第 5 个菜单，将在线版本更新完整融入「**节点与迁移**」视图：

1. **顶部与侧栏轻量化提示**：
   - Topbar 版本徽章实时显示当前 Control 版本（如 `Control v0.1.0`），后台定时（每 6 小时）或手动检查发现新 Release 时显示绿色标签「发现新版 `v0.2.0`」；
   - 左侧导航「节点与迁移」右侧附带简洁徽标 `新版`，点击即直达更新操作区。
2. **「节点与迁移」顶部「集群版本与在线更新」条带**：
   - **紧凑摘要栏**：默认一行展示 Control 当前版本、GitHub Latest 版本、空闲可升节点数 vs 任务占位拦截数、以及快捷操作按钮：**「检查 GitHub Releases」「详情 / 发布说明」「升级 Control 至 vX.Y.Z」「升级全部空闲节点」「更新记录」**。
   - **可展开升级详情区**：展示 Control 当前托管模式（`Linux systemd` / `Windows 服务` / `手动启动`）、最近一次 SQLite `VACUUM INTO` 备份路径、5 阶段执行进度条（拉取校验 → DB 备份 → 替换二进制 → 停机重启 → `/healthz` 收口）以及 GitHub Release 更新说明。
3. **节点卡片内嵌版本状态与升级门禁控制**：
   - 每张计算节点卡片在标题旁展示当前 `agent_version`（若低于最新 Release 则高亮 `v0.1.0 → v0.2.0`），并在副标题标明该主机托管方式；
   - 卡片内置**升级门禁状态栏**：
     - **有运行中任务（`hosted_task_count > 0`）**：直接提示「门禁限制：仍有 N 个活跃任务，需先排空/迁出」，旁置快捷「设为排空 (`DRAINING`)」或直接把下面任务卡片拖拽迁往其他节点；
     - **已空闲（`hosted_task_count == 0`）**：显示「已空闲，允许安全升级」与「升级至 `vX.Y.Z`」按钮，升级过程中在卡片内实时展示下载、SHA256 校验、重启恢复 `ONLINE` 的进度条。
4. **右侧「更新审计记录」滑出抽屉**：
   - 与「主机配置详情抽屉」保持一致的交互习惯，点击顶部或条带中的「更新记录」打开右侧抽屉展示 `update_jobs`（升级/回滚时间、目标、版本跃迁、托管方式与 SHA256）。

---

## 6. 新增配置项规划（`config/control.toml`）

```toml
[modules.update-coordinator]
enabled = true

[modules.update-coordinator.config]
github_repo = "muidea/task-flow"
check_interval_secs = 21600          # 每 6 小时后台检查一次；设为 0 则仅手动检查
include_prereleases = false
cache_dir = "./data/updates/cache"
backup_dir = "./data/backups"
update_http_proxy = ""               # 可选，仅用于 Control 访问 GitHub；留空继承/直连
```

---

## 7. 待确认代码改造清单（经确认后分期实施）

1. **`.github/workflows/release.yml` + 打包脚本**：发布 `release-manifest.json` 及 4 个独立平台单二进制资产，统一版本名推导。
2. **`taskflow-proto` + `taskflow-storage`**：更新域 DTO、`HostInfo.hosting_mode`、`0003_update_jobs.sql`、SQLite `VACUUM INTO` 备份与升级工单 CRUD。
3. **公共自更新运行时模块（`crates/taskflow-updater` 或归并入现有 crate）**：
   - SHA256 流式下载校验器；
   - Linux（`systemd` / `exec`）与 Windows（`--service` SCM 集成 + `--complete-update` 重启接力与失败回滚）；
   - 启动期升级验证状态机（`pending-verify.json`）。
4. **`taskflow-control-mods` + `bins/taskflow-control`**：新增 `update-coordinator` 模块（GitHub Releases 拉取、本地缓存、内网分发展开、Control 自更新与节点升级编排、`ERR_NODE_BUSY` 门禁及 `DRAINING -> ONLINE` 自动闭环）。
5. **`taskflow-agent-mods` + `bins/taskflow-agent`**：新增 `GET /healthz`、`POST /agent/v1/upgrade`、本地二次空闲校验与受控自更新；更新 [install-agent.ps1](../scripts/windows/install-agent.ps1)（支持 `-AsService`）与配套 Control 安装脚本。
6. **`frontend/`**：在「节点与迁移」页面内嵌「集群版本与在线更新」条带、节点卡片内联版本与 `ERR_NODE_BUSY` 门禁控制，以及右侧「更新审计记录」抽屉（保持 4 项侧边栏不变）。
7. **测试验证**：本地 Mock HTTP GitHub Release Server 端到端测试（覆盖：`ERR_NODE_BUSY` 拒绝有任务节点、SHA256 篡改拒绝、Control VACUUM 备份、手动重启自更新跨进程版本号跃迁、模拟新包崩溃自动回滚旧版本）。
