# TaskFlow v1.2 演进设计说明书：全屏自适应控制台、Agent 零配置接入与主机配置自动采集

> **状态**：已实现并通过验证  
> **关联交互原型**：[`docs/prototypes/taskflow-v1.2-ui-preview.html`](prototypes/taskflow-v1.2-ui-preview.html)（自包含单文件交互原型）

---

## 1. 背景与目标

针对当前版本的三个核心体验与部署痛点，本次 v1.2 规划覆盖以下三项改进：

1. **Web 端全屏自适应布局优化**：解决在高分屏/宽屏（`1920x1080`、`2560x1440`）下因全局 `max-w-7xl mx-auto` 导致页面两侧出现大面积留白的问题（见用户截图），同时兼顾笔记本与平板/窄屏浏览体验。
2. **安装 Agent 时直接指定 Control 并自动注册**：无需手工编写 TOML 配置文件，安装或启动 `taskflow-agent` 时仅指定控制端地址即可生成持久化配置、可选托管系统自启动，并可靠地自动注册、断线重连重注册到 Control。
3. **Control 端自动查看各个 Agent 所在宿主机的基本配置信息**：Agent 启动与心跳周期采集宿主机 OS、CPU 型号与核数、内存总量、IP 地址列表、Git 版本及运行时长，Control 持久化后在 Web 节点卡片与详情抽屉中直观呈现；同时补全 Windows 下 `CPU %` / `内存 %` 实时采集（修复当前 Windows 节点显示 `0.0%` 的问题）。

---

## 2. 需求一：Web 端全屏自适应布局优化

### 2.1 现网问题定位

- 当前 [frontend/index.html](../../frontend/index.html) 中 `<header>` 内部与 `<main>` 均被 `max-w-7xl mx-auto` 死锁在最大 `1280px` 宽度，导致 `1920px+` 显示器左右各自留出超过 `300px` 空白，且在“节点与迁移”页双卡居中显得拥挤。
- 顶部 Header 同时承载标题、状态徽章、4 个主 Tab 以及创建/注册操作按钮，在窄屏下容易多行折行。

### 2.2 响应式 App Shell 架构设计

采用 **固定/可折叠左侧导航栏 + 全宽流式主画布（Fluid Canvas）**：

| 视口断点 | 侧边导航栏 | 主工作区宽度 | 节点拓扑列数 | KPI 卡片列数 |
| --- | --- | --- | --- | --- |
| `< 1024px`（移动 / 窄窗） | 顶部菜单按钮呼出滑出抽屉 | `100%`（`px-4`） | `1 列` | `2 列` |
| `1024px ~ 1535px`（笔记本 / 普通桌面） | 左侧固定 `224px`（可一键折叠为 `64px` 图标栏） | 占满剩余全部宽度（`px-6`） | `2 列`（`lg:grid-cols-2`） | `3~6 列` |
| `>= 1536px`（1080p 全屏 / 2K / 4K 宽屏） | 左侧 `224px`（无 `max-w-7xl` 限制） | 100% 铺满剩余视口（`px-8`） | `3 列`（`2xl:grid-cols-3`） | `6 列`（`xl:grid-cols-6`） |

### 2.3 页面级响应式细节

1. **监控总览**：
   - 顶部 KPI Strip 使用 `grid-cols-2 sm:grid-cols-3 xl:grid-cols-6 gap-3.5`，始终均衡填满宽度。
   - 中部告警条（待维护节点 / 空闲挂起任务）在宽屏两栏并排，窄屏自动堆叠。
   - 底部双图表区采用 `grid-cols-1 lg:grid-cols-12`（节点资源条形图占 `8` 列，任务状态环形图占 `4` 列），配合 `ResizeObserver` 确保切换侧边栏或缩放浏览器时 Chart.js 立即无闪烁重排。
2. **节点与迁移**：
   - 顶部“待调度任务池”支持自动多列网格展示（`grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 2xl:grid-cols-4`），无任务时紧凑折叠为单行提示栏，不占用大块空白。
   - 下方计算节点拓扑卡片在宽屏自动扩展至 `2~3 列`（`grid-cols-1 lg:grid-cols-2 2xl:grid-cols-3`），每张卡片展示硬件摘要标签、实时资源条、`主机配置` 抽屉入口及挂载任务拖拽区。
3. **任务管理 & 迁移记录**：
   - 全宽表格容器（`w-full overflow-x-auto`），在 `>= 1280px` 下命令/仓库/原因列自动获得更充裕空间减少截断；窄屏保持横向滚动与看板自适应折行。

---

## 3. 需求二：安装 Agent 时指定 Control 并自动注册

### 3.1 CLI 零配置文件直连（`taskflow-agent` 入口增强）

保留现有 `--config <path>`，同时新增高优先级 CLI 参数与环境变量覆盖，允许不传 `--config` 直接运行：

| CLI 参数 | 环境变量 | 默认推导逻辑 |
| --- | --- | --- |
| `--control-url <URL>` | `TASKFLOW_CONTROL_URL` | 必填其一（若未传 `--config`） |
| `--node-id <ID>` | `TASKFLOW_NODE_ID` | 默认取本机规范化 Hostname（小写 `[a-z0-9-]`, 如 `win-dev-01`） |
| `--node-name <NAME>` | `TASKFLOW_NODE_NAME` | 默认取本机 Hostname |
| `--listen-addr <ADDR>` | `TASKFLOW_AGENT_LISTEN_ADDR` | 默认 `0.0.0.0:8081` |
| `--advertise-endpoint <URL>` | `TASKFLOW_ADVERTISE_ENDPOINT` | 若省略：自动通过向 `control_url` 建立 UDP/TCP socket probing 提取本机出向网卡 IPv4（如 `http://192.168.3.50:8081`），回环控制面时回落 `127.0.0.1` |
| `--zone <ZONE>` | `TASKFLOW_ZONE` | 默认 `default` |
| `--max-slots <N>` | `TASKFLOW_MAX_SLOTS` | 默认等于逻辑 CPU 核数（上限夹逼至 `1..=64`） |
| `--workspace-root <DIR>` | `TASKFLOW_WORKSPACE_ROOT` | 默认 `./data/workspaces/<node-id>` |
| `--tags <T1,T2>` | `TASKFLOW_CAPABILITY_TAGS` | 默认按 OS 自动带出 `["Process", "Git-Sync", "windows"/"linux"]` |

**配置合成规则**：
- 若仅传 `--control-url http://10.0.0.10:8080`（未传 `--config`），`bins/taskflow-agent/src/main.rs` 在内存中构造标准 `CompositionConfig`（启用 `git-workspace`、`session-supervisor`、`heartbeat-reporter`、`agent-rpc` 且 `auto_register = true`）。
- 若同时传入 `--config` 与 CLI 参数，则 CLI 参数精准覆盖 `agent.toml` 中对应模块字段。

### 3.2 一键安装脚本（Windows & Linux）

1. **Windows 安装脚本**：`scripts/windows/install-agent.ps1`
   - 参数：`-ControlUrl`（必传）、`-InstallDir`（默认 `D:\taskflow-agent` 或 `C:\taskflow-agent`）、`-NodeId`、`-NodeName`、`-ListenPort`（默认 `8081`）、`-AdvertiseEndpoint`、`-Zone`、`-MaxSlots`、`-AutoStart`（开关参数）。
   - 执行流程：
     1. 自动探测 `git --version` 是否可用；
     2. 复制 `taskflow-agent.exe` 至 `<InstallDir>\`，初始化 `data\workspaces\<node_id>`；
     3. 若未指定 `-AdvertiseEndpoint`，自动通过 TCP socket 探测连向 Control 的本机内网 IP；
     4. 生成标准化的 `<InstallDir>\config\agent.toml`；
     5. 生成便捷启动命令 `<InstallDir>\start-agent.cmd`；若指定 `-AutoStart`，通过 `schtasks` 注册当前用户开机/立即自启计划任务，或直接拉起后台进程并等待控制面 `/api/v1/nodes` 出现该节点 `ONLINE/HEALTHY`。
2. **Linux 安装脚本**：`scripts/install-agent.sh`
   - 参数：`--control-url`（必传）、`--install-dir`（默认 `/opt/taskflow-agent`）、`--node-id`、`--node-name`、`--listen-port`、`--advertise-endpoint`、`--zone`、`--max-slots`、`--systemd`。
   - 生成 `config/agent.toml`；若指定 `--systemd` 则写入并启用 `taskflow-agent.service`（`KillSignal=SIGTERM`, `TimeoutStopSec=40`）。

### 3.3 自愈注册与幂等重连机制

当前 `heartbeat_reporter.rs` 仅在进程启动时调用一次 `register_self`，存在两处隐患：
1. 若 Agent 先于 Control 启动，启动瞬间的 `register_self` 失败后后续心跳一直返回 `404 NotFound`，节点永远无法上线；
2. 若 Control 端曾注销过该节点或重建数据库，Agent 也不会主动重注册。

**改进方案**：
- **Agent 侧**：在 `heartbeat-reporter` 中跟踪 `registered: AtomicBool`。若 `send_heartbeat_once` 收到 HTTP `404`，或尚未 `registered`，立即触发一次 `register_self` 并在成功后置 `registered = true`，紧接着发送首帧心跳。
- **Control 侧**：`TaskFlowRepo::register_node` 采用幂等 `UPSERT`（按 `node_id` 或新 `endpoint` 冲突处理）：同一 `node_id` 带着更新后的 `endpoint` / `max_slots` / `host_info` 重新注册时自动更新元数据并恢复 `admin_status = ONLINE, health_status = HEALTHY`（若原为 `DRAINING` 则可保留管理态或按参数处理，新建默认 `ONLINE`）。

### 3.4 Control Web 端接入引导交互

将右上角「`+ 注册节点`」升级为「**+ 接入节点**」弹窗，提供两个页签：
- **Tab A — 自动安装接入（默认）**：交互式表单填写控制端地址（自动预填当前浏览器 Origin）、节点 ID（可选）、节点名称、监听端口、所属区域、最大槽位、开启自启开关；页面实时拼接生成可直接复制的 **Windows PowerShell** / **Linux Bash** 安装脚本命令，以及 **免配置直启命令**，支持一键复制。
- **Tab B — 手动登记节点**：保留原有表单手工录入 `node_id` / `name` / `endpoint` / `zone` / `max_slots` / `tags`（适用于无 Agent 自动注册权限的受限网络）。

---

## 4. 需求三：Control 端自动采集与展示 Agent 宿主机基本配置信息

### 4.1 数据模型扩展（`crates/taskflow-proto`）

在 `crates/taskflow-proto/src/model.rs` 新增 `HostInfo`：

```rust
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct HostInfo {
    #[serde(default)]
    pub hostname: String,
    #[serde(default)]
    pub os_name: String,        // e.g. "Windows 11 Pro" / "Ubuntu 24.04.1 LTS"
    #[serde(default)]
    pub os_family: String,      // "windows" | "linux" | "macos"
    #[serde(default)]
    pub os_version: String,     // e.g. "24H2 (Build 26100)" / "6.8.0-45-generic"
    #[serde(default)]
    pub arch: String,           // "x86_64" | "aarch64"
    #[serde(default)]
    pub cpu_model: String,      // e.g. "AMD Ryzen 9 7950X 16-Core Processor"
    #[serde(default)]
    pub cpu_cores: u32,         // 逻辑处理器核数
    #[serde(default)]
    pub mem_total_mb: i64,      // 物理内存总量 (MB)
    #[serde(default)]
    pub ip_addresses: Vec<String>,
    #[serde(default)]
    pub git_version: String,    // e.g. "2.47.1"
    #[serde(default)]
    pub agent_version: String,  // env!("CARGO_PKG_VERSION")
    #[serde(default)]
    pub boot_uptime_secs: u64,  // 宿主机已运行时长（秒）
}
```

关联契约更新：
- `WorkerNode`（[model.rs](../../crates/taskflow-proto/src/model.rs)）：增加 `#[serde(default)] pub host_info: HostInfo`。
- `CreateNodeRequest` & `NodeHeartbeatRequest`（[api.rs](../../crates/taskflow-proto/src/api.rs)）：均增加 `#[serde(default)] pub host_info: Option<HostInfo>`（完全向后兼容旧版不带该字段的请求）。

### 4.2 数据库持久化扩展（`crates/taskflow-storage`）

- 新增平滑迁移脚本：`crates/taskflow-storage/migrations/0002_node_host_info.sql`：
  ```sql
  ALTER TABLE worker_nodes ADD COLUMN host_info_json TEXT NOT NULL DEFAULT '{}';
  ```
- `TaskFlowRepo::register_node`：写入 `host_info_json`（支持同 `node_id` 重新注册更新）。
- `TaskFlowRepo::record_heartbeat`：当心跳携带 `host_info: Some(info)` 时同步更新 `host_info_json`（确保节点重启升级 OS/Git/内存后 Control 自动刷新，同时 `boot_uptime_secs` 保持最新）。
- `NodeRow` 查询映射反序列化 `host_info_json` 为 `WorkerNode.host_info`（解析失败安全回落 `HostInfo::default()`）。

### 4.3 跨平台宿主机信息与实时资源采集（`crates/taskflow-agent-mods/src/metrics.rs`）

静态配置（`os_name`、`cpu_model`、`cpu_cores`、`mem_total_mb`、`ip_addresses`、`git_version`）启动时采集一次并按需每 `60s` 刷新一次（避免每次心跳重复执行系统查询），动态运行指标（`cpu_usage_pct`、`mem_usage_pct`、`disk_total_mb`、`disk_used_mb`、`boot_uptime_secs`）随心跳周期采集：

- **Linux (`target_os = "linux"`)**：
  - OS：读取 `/etc/os-release`（`PRETTY_NAME` / `VERSION_ID`）+ `uname -r`。
  - CPU：`cpu_cores` 取 `std::thread::available_parallelism()`，`cpu_model` 读取 `/proc/cpuinfo` 的 `model name`（兼容 ARM `Model` / `Hardware`）。
  - 内存：`mem_total_mb` 与 `mem_usage_pct` 从 `/proc/meminfo` 计算。
  - IP：`hostname -I` 过滤非回环地址；运行时长：读取 `/proc/uptime`。
- **Windows (`target_os = "windows"`)**：
  - 静态信息（启动缓存 + 周期刷新）：单次 PowerShell CIM 查询 `Win32_OperatingSystem`（`Caption`, `Version`, `TotalVisibleMemorySize`, `LastBootUpTime`）、`Win32_Processor`（`Name`, `NumberOfLogicalProcessors`）与 `Get-NetIPAddress -AddressFamily IPv4`（过滤 `127.0.0.1` / `169.254.*`）。
  - 实时 CPU & 内存利用率（**同时修复截图中 Windows 节点显示 `0.0%` 的问题**）：通过 PowerShell 读取 `Win32_Processor.LoadPercentage`（或 `Get-Counter '\Processor(_Total)\% Processor Time'`）与 `Win32_OperatingSystem` 的 `TotalVisibleMemorySize`/`FreePhysicalMemory`，耗时控制在心跳异步任务内且失败时安全回退。
- **跨平台通用字段**：
  - `hostname`：`HOSTNAME` / `COMPUTERNAME` 环境变量回落 `hostname` 命令；
  - `arch`：`std::env::consts::ARCH`；`os_family`：`std::env::consts::OS`；
  - `git_version`：`git --version` 提取版本号；`agent_version`：`env!("CARGO_PKG_VERSION")`。

### 4.4 Control Web 端展示交互

1. **节点卡片硬件摘要 Chips**（“节点与迁移”页）：
   - 在节点卡片标题与状态下方展示 3 个紧凑信息标签：`OS (图标 + 系统名)`、`CPU 核数 + 架构`、`内存总量 (GB)` + `主 IP`。
   - 卡片右上角新增「**主机配置**」按钮（与状态选择器、注销按钮并列）。
2. **主机配置详情滑出抽屉（Host Detail Drawer）**：
   - 展示完整分类卡片：**基础标识**（Node ID、主机名、Agent 版本、RPC 地址、运行时长）、**系统环境**（操作系统、内核/构建版本、架构、Git 版本）、**计算与存储资源**（CPU 型号、逻辑核数、实时 CPU%、物理内存总计/已用%、工作区磁盘总计/已用%）、**网络接口**（IPv4 地址列表）、**节点状态与能力标签**。
   - 同时保留“修改运行状态”、“查看节点日志路径提示”等运维辅助信息。

---

## 5. 待确认代码改造清单与验证计划

确认本设计及 [`docs/prototypes/taskflow-v1.2-ui-preview.html`](prototypes/taskflow-v1.2-ui-preview.html) 交互效果后，将按以下范围收口实现：

1. **后端协议与存储**：`taskflow-proto`（`HostInfo`）、`taskflow-storage`（`0002_node_host_info.sql` + 幂等注册/心跳更新）、`taskflow-control-mods`（`register_node` 兼容重注册）。
2. **Agent 采集、自愈重注册与 CLI 零配置**：`taskflow-agent-mods`（`metrics.rs` 跨平台宿主采集 + Windows CPU/内存修复、`heartbeat_reporter.rs` 404 自愈重注册）与 `bins/taskflow-agent/src/main.rs`（CLI/环境变量直连参数与自动出口 IP 探测）。
3. **跨平台安装脚本**：新增 `scripts/install-agent.sh` 与 `scripts/windows/install-agent.ps1`，并同步纳入 `build-verify-bundle.sh` 与 `package-windows.py`。
4. **Control Web 前端重塑**：重构 `frontend/index.html`、`frontend/src/app.js`、`frontend/src/styles.css` 实现全宽左侧栏布局、接入节点引导弹窗与主机配置详情抽屉（同步编入 `taskflow-control` 单二进制）。
5. **回归与验收测试**：新增存储层 `host_info` 持久化/幂等重注册测试、E2E 零配置直连自动注册与宿主信息端到端测试，并执行 `cargo fmt`、`clippy`、`cargo test --workspace`、Linux 冒烟包实测与 Windows CI 校验。
