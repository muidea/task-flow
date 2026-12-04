# TaskFlow

TaskFlow 是一个**统一任务进展管理与跨计算节点调度迁移平台**，用于在多台计算节点之间集中管理长耗时任务，并支持任务在运行过程中暂停、恢复、在线版本升级与平滑迁往其他节点继续执行。

## 核心功能

- **任务全生命周期管理**：统一跟踪任务从创建、运行、暂停、完成到异常阻断的状态与实时进度，支持一键启动、暂停、恢复与重试。
- **多节点资源可视化**：实时查看各计算节点的在线状态、主机环境（OS / CPU / 内存 / Git / 版本）、并发槽位占用与磁盘余量，并可对维护节点做排空隔离。
- **跨节点平滑迁移**：支持不停服热迁移（`LIVE_CHECKPOINT`）、温迁移（`WARM_PAUSE`）与冷重启（`COLD_RESTART`）；任务代码与运行现场通过 Git 自动同步接力。
- **控制面与节点在线更新**：内置 GitHub Releases 检查、SHA256 校验与内网节点缓存分发，适配 Linux `systemd`、Windows Service 与手动部署模式。
- **开箱即用 Web 控制台**：控制台直接内嵌在控制面二进制中，无需额外前端环境，离线内网也可直接使用。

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

Control 启动后，在任意计算节点执行以下任一命令即可完成安装、自动探测出口 IP 并上线注册：

#### Linux

```bash
# 方式 A：内网零公网一键部署（推荐：直接从 Control 拉取脚本与 Agent 二进制并做 SHA256 校验）
curl -fsSL "http://<CONTROL_IP>:8080/install/agent.sh" | \
  sudo bash -s -- --control-url "http://<CONTROL_IP>:8080" --from-control --systemd

# 方式 B：联网从 GitHub Releases 一键部署（无 systemd 环境可替换为 --start）
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/install-agent.sh | \
  sudo bash -s -- --control-url "http://<CONTROL_IP>:8080" --systemd
```

> **WSL2 与多机重名支持**：在 **WSL2** 中可直接执行上述 Linux 命令（建议填入 Control 的局域网 IP）；脚本会自动识别 WSL、附加 `wsl` 标签并在未启用 systemd 时自动降级后台运行，若 `8081` 已被 Windows 占用会自动挑选 `8082..8099`。未显式传 `--node-id` 时，默认会结合主机名与机器指纹/地址自动生成 `<hostname>[-wsl]-<6位指纹>`，支持多节点（含同机 Windows + WSL2 或克隆虚机）主机名重复共存。

#### Windows (PowerShell)

```powershell
# 方式 A：内网零公网一键部署并注册 Windows Service（推荐，需管理员 PowerShell）
& ([scriptblock]::Create((irm "http://<CONTROL_IP>:8080/install/agent.ps1"))) `
  -ControlUrl "http://<CONTROL_IP>:8080" -FromControl -AsService

# 方式 B：联网从 GitHub Releases 一键部署（普通用户后台模式可替换为 -AutoStart）
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/install-agent.ps1))) `
  -ControlUrl "http://<CONTROL_IP>:8080" -AsService
```

> 控制面右上角点击 **「`+ 接入节点`」** 可直接在页面中填写端口、区域、自定义 `--data-dir` 并复制对应的一键部署命令。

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

从 Releases 下载 `taskflow-<version>-<platform>.{zip,tar.gz}` 解压后，也可直接运行内置三节点本地演示集群（Control `:19080` + `node-a` `:19081` + `node-b` `:19082`）：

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

## 相关文档

- [使用与部署指南](docs/DEPLOYMENT.md)（包含 Control / Agent 一键部署参数、默认 Home 数据目录规划、托管服务运维与卸载、TOML 配置参考、任务接入规范与故障排查）
- [在线版本更新设计说明](docs/design_v1.3_online_update.md)（包含升级安全门禁、多托管安全重启与回滚机制）
- [系统详细设计说明书](docs/taskflow_system_design.md)（包含系统架构、状态机与协议细节）
