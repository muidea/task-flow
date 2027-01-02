# TaskFlow

> **当前发布基线**：`v0.2.0-rc.141`（`master`）

TaskFlow 是一个**统一任务进展管理、ACP 智能体协同与跨计算节点调度迁移平台**，用于在多台计算节点之间集中编排长耗时工作区任务与临时草案流转，支持暂停恢复、在线版本升级以及跨节点迁移接力。

## 核心功能

- **工作区三目录分层与双仓 Git 治理（v2.1+）**：清晰隔离**工作目录**（权威文档、`artifacts/`、`drafts/`、`.taskflow/`，由 BuiltinGit 托管并轻量跨节点迁移）、**数据目录**（独立 Git 仓托管源码、脚本与大型构建产物）与**临时目录**（免跟踪临时附件与过程缓存），并实时监测工作目录与数据目录的本地未提交状态及远端一致性（`IN_SYNC / AHEAD / BEHIND / DIVERGED`）。
- **多节点资源调度与跨节点平滑迁移**：实时采集各节点主机环境、OS/CPU/内存/磁盘余量与并发槽位占用，支持维护节点排空隔离，以及不停服热迁移（`LIVE_CHECKPOINT`）、温迁移（`WARM_PAUSE`）和冷重启（`COLD_RESTART`）。
- **共享基础资源与加密多凭据托管（v2.2）**：集中管理共享服务端点与 AEAD 加密多凭据（Git Token、SSH 私钥、LLM Endpoint / API Key 等），支持工作区按需动态绑定且全链路严格脱敏防泄露。
- **L0 草案收件箱与受控派生子会话生命周期（v2.3 / v2.4+）**：支持随手记与外部 Webhook 接入，异步 L1/L2 智能分拣整理、显式绑定工作区及 `@`/`#` 前导符直接分派执行、主/子会话（`main` / `draft-*` / `sub-*`）串行隔离编排、自动回收销毁，以及任务/草案原子事务一致性与终态联动。
- **ACP 多轮交互控制台与安全富媒体实时预览**：支持运行中动态热切换 ACP 模型与思考等级（`thought_level`）并跨恢复重放，支持对话多模态附件输入、统一提交队列与多队列自动调度即时刷新；同时提供 Markdown（含内联图片）、图片（含 `.avif`/`.bmp`/`.svg` 缩放/源码切换）及严格 CSP 默认无脚本沙箱 HTML 实时预览。
- **控制面与节点在线更新**：内置 GitHub Releases 检查、SHA-256 校验与内网节点缓存分发，适配 Linux `systemd`、Windows Service 与手动部署模式。
- **开箱即用 Web 控制台**：前端资源直接内嵌在控制面二进制中，无需额外构建或运行环境即可使用。

---

## 快速开始

> **运行前置条件**：Control 机器建议预先安装 `curl`（Linux）；Agent 计算节点需提前安装 **`git`**（Windows 节点需安装 Git for Windows 并确保 `git --version` 可用）。

### 1. 一键部署 Control 控制面

#### Linux

```bash
# 方式 A：安装并注册为 systemd 服务（推荐，默认监听 0.0.0.0:8080，服务属主自动设为当前 sudo 用户）
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/install-control.sh | \
  sudo bash -s -- --listen-port 8080 --systemd

# 方式 B：普通用户后台运行（无需 sudo / systemd）
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/install-control.sh | \
  bash -s -- --listen-port 8080 --start
```

#### Windows (PowerShell)

```powershell
# 方式 A：安装并注册为 Windows Service（推荐，需管理员 PowerShell，服务名 TaskFlowControl）
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/install-control.ps1))) `
  -ListenPort 8080 -AsService

# 方式 B：普通用户后台运行
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/install-control.ps1))) `
  -ListenPort 8080 -AutoStart
```

安装完成后即可通过浏览器访问控制面 Web 控制台：`http://<CONTROL_IP>:8080/`。

---

### 2. 一键部署 Agent 计算节点

Control 启动后，在任意计算节点执行以下任一命令即可完成安装并主动建立出站 WebSocket 反向隧道上线注册：

#### Linux

```bash
# 方式 A：内网零公网一键部署（推荐：直接从 Control 拉取脚本与 Agent 二进制并做 SHA256 校验）
curl -fsSL "http://<CONTROL_IP>:8080/install/agent.sh" | \
  sudo bash -s -- --control-url "http://<CONTROL_IP>:8080" --from-control --systemd

# 方式 B：联网从 GitHub Releases 一键部署（无 systemd 环境可替换为 --start）
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/install-agent.sh | \
  sudo bash -s -- --control-url "http://<CONTROL_IP>:8080" --systemd
```

> **WSL2 与多机重名支持**：在 **WSL2** 中可直接执行上述 Linux 命令（建议填入 Control 的局域网 IP）；脚本会自动识别 WSL、附加 `wsl` 标签并在未启用 systemd 时自动降级后台运行。所有 Agent 均通过出站 WebSocket 反向隧道接入控制面（零入站开放端口，仅在本机 `127.0.0.1:0` 监听 `GET /healthz` 用于原地升级自检）。未显式传 `--node-id` 时，默认会结合主机名与机器指纹自动生成 `<hostname>[-wsl]-<6位指纹>`，支持多节点（含同机 Windows + WSL2 或克隆虚机）主机名重复共存。

#### Windows (PowerShell)

```powershell
# 方式 A：内网零公网一键部署并注册 Windows Service（推荐，需管理员 PowerShell）
& ([scriptblock]::Create((irm "http://<CONTROL_IP>:8080/install/agent.ps1"))) `
  -ControlUrl "http://<CONTROL_IP>:8080" -FromControl -AsService

# 方式 B：联网从 GitHub Releases 一键部署（普通用户后台模式可替换为 -AutoStart）
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/install-agent.ps1))) `
  -ControlUrl "http://<CONTROL_IP>:8080" -AsService
```

> 控制面右上角点击 **「`+ 接入节点`」** 可直接在页面中填写区域、可用区或自定义 `--data-dir` 并复制对应的一键部署命令（默认通过出站反向隧道接入，无需配置 Agent 入站端口）。

---

### 3. 默认程序目录与数据目录速查

程序目录与数据目录默认分离，所有数据（SQLite 数据库、任务工作区、日志、更新缓存）默认存放在**当前用户 Home 目录**下，避免系统目录权限冲突；如需挂载独立数据盘，可通过 `--data-dir`（Linux）或 `-DataDir`（Windows）覆盖。

| 角色 | 平台 | 默认程序目录（`--install-dir` / `-InstallDir`） | 默认数据目录（`--data-dir` / `-DataDir`） |
| --- | --- | --- | --- |
| **Control** | Linux | root/`--systemd`：`/opt/taskflow-control`<br>普通用户：`$HOME/.local/taskflow-control` | `$USER_HOME/.taskflow/control`（含 `taskflow.db`、`logs/`、`updates/`） |
| **Control** | Windows | 管理员/`-AsService`：`C:\taskflow-control`<br>普通用户：`%LOCALAPPDATA%\taskflow-control` | `%USERPROFILE%\.taskflow\control`（含 `taskflow.db`、`logs\`、`updates\`） |
| **Agent** | Linux | root/`--systemd`：`/opt/taskflow-agent`<br>普通用户：`$HOME/.local/taskflow-agent` | `$USER_HOME/.taskflow/agent`（含 `workspaces/<node_id>/`、`logs/`、`updates/`） |
| **Agent** | Windows | 管理员/`-AsService`：`C:\taskflow-agent`<br>普通用户：`%LOCALAPPDATA%\taskflow-agent` | `%USERPROFILE%\.taskflow\agent`（含 `workspaces\<node_id>\`、`logs\`、`updates\`） |

---

### 4. 本地三节点演示包（快速体验）

从 Releases 下载 `taskflow-<version>-<platform>.{zip,tar.gz}` 解压后，也可直接运行内置三节点本地演示集群（Control `:19080` + `node-a` (`tunnel://node-a`) + `node-b` (`tunnel://node-b`)）：

#### Windows (PowerShell)

```powershell
Expand-Archive -Path .\taskflow-<version>-windows-x86_64.zip -DestinationPath .\taskflow-win
cd .\taskflow-win\taskflow

powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start-cluster.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\stop-cluster.ps1
```

#### Linux

```bash
# 如需从源码本地生成 Linux 部署验证包可先执行：./scripts/build-verify-bundle.sh
tar -xzf taskflow-<version>-linux-x86_64.tar.gz
cd taskflow-<version>-linux-x86_64

./scripts/start-cluster.sh   # 启动演示集群
./scripts/smoke-verify.sh    # 运行 10 项全自动功能验收
./scripts/stop-cluster.sh    # 优雅停止集群
```

启动后访问 `http://127.0.0.1:19080/` 即可使用演示集群工作台。

---

### 5. 从源码直接构建与测试

```bash
# 构建 Control 与 Agent Release 二进制
cargo build --release --bins

# 终端 1：启动控制端（默认地址 http://127.0.0.1:8080/）
cargo run --release --bin taskflow-control -- --config config/control.toml

# 终端 2：启动计算节点代理
cargo run --release --bin taskflow-agent -- --config config/agent.toml

# 运行全量单元与集成测试
cargo test --workspace --locked
```

## 仓库目录结构

- `crates/`：核心工作区库，包含 `taskflow-proto`（协议与载荷压缩）、`taskflow-storage`（SQLite 存储与 `0001..0043` 迁移）、`taskflow-updater`（自更新模块）、`taskflow-control-mods`（控制面 HTTP/BuiltinGit/调度与 E2E 测试）与 `taskflow-agent-mods`（计算节点 RPC/ACP/Git 同步与裁剪审计）。联邦管理默认要求 `https://`（TLS）；如需对接可信内网/专线明文 `http://` 从属节点，须显式开启成员级 `allow_insecure_http=true`（与 `allow_insecure_loopback` 正交，凭据仍受单通道 `X25519 + ChaCha20-Poly1305` 信封加密，但 Peer Token 与普通元数据无 TLS 保护）。联邦纳管成员端前置条件：从 `STANDALONE`/`HUB` 切换 `role=MEMBER` 时默认自动开启 `member_enabled=true`（仍须在成员端签发 Peer Token 后主控方可打开通道；若显式传入或手动关闭 `member_enabled=false` 则暂停受管接入，非 `MEMBER` 角色拒签令牌并在 `channel/open` 返回区分于 `member_enabled=false` 的 `403` 诊断信息）。
- `bins/`：可执行入口 `taskflow-control` 与 `taskflow-agent`。
- `frontend/`：内嵌于控制面的 Web 控制台静态资源（`index.html`、`src/{api,app,drafts}.js`、`src/styles.css`、`vendor/`）。
- `scripts/`：Linux 与 Windows 一键安装/卸载、本地三节点演示集群、打包及冒烟验证脚本（共 14 个脚本）。
- `config/`：默认配置文件模板（`control.toml`、`agent.toml`）。
- `docs/`：部署指南、架构/增量设计文档、`prototypes/` 交互原型与 `releases/` 各版本发行说明。

## 相关文档

- [使用与部署指南](docs/DEPLOYMENT.md)（包含 Control / Agent 一键部署参数、默认 Home 数据目录规划、托管服务运维与卸载、TOML 配置参考、任务接入规范与故障排查）
- [系统详细设计说明书](docs/taskflow_system_design.md)（核心系统架构、状态机与协议细节）
- [v1.2 UI 与主机信息安装设计](docs/design_v1.2_ui_install_hostinfo.md)
- [v1.3 在线版本更新设计说明](docs/design_v1.3_online_update.md)（包含升级安全门禁、多托管安全重启与回滚机制）
- [v2.0 工作区与任务管理设计](docs/design_v2_0_workspace_task_management.md)
- [v2.1 三目录分层、数据目录 Git 托管与在线编辑分派方案](docs/design_v2.1_process_data_and_file_workspace.md)
- [v2.2 共享基础资源、多凭据托管与动态挂载方案](docs/design_v2.2_shared_resources_and_credentials.md)
- [v2.3 L0 草案收件箱、自动整理与附件交接方案](docs/design_v2.3_draft_inbox_and_triage.md)
- [v2.4 草案执行终态联动、全生命周期与终态清理方案](docs/design_v2.4_draft_lifecycle_and_cleanup.md)
- [最新发行说明：v0.2.0-rc.141](docs/releases/v0.2.0-rc.141.md)（完整发布历史见 [`docs/releases/`](docs/releases/)）
