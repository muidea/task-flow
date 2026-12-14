# TaskFlow 使用与部署指南

本文档面向开发者与运维人员，说明 **TaskFlow**（`taskflow-control` 控制面、`taskflow-agent` 计算节点代理及内置 Web 控制台）的环境依赖、**Control 与 Agent 一键部署命令**、**默认安装与用户 Home 数据目录规划**、服务运维卸载、完整 TOML 配置、Worker 任务接入规范、在线版本更新及故障排查。

---

## 1. 环境要求与部署拓扑

### 1.1 系统与软件依赖

| 角色 | 依赖项 | 说明 |
| --- | --- | --- |
| 编译机 | Rust `>= 1.85`（Edition 2024）、Cargo | 仅源码编译需要；使用一键安装或预编译包无需 Rust 工具链 |
| 控制机（Control） | Linux x86_64（`bash`、`curl`）或 Windows x64（PowerShell 5.1+） | 建议控制机可联网查询 GitHub Releases 以缓存分发安装包 |
| 计算节点（Agent） | Linux x86_64（`git`、`bash`、`curl`）或 Windows x64（**Git for Windows**、PowerShell） | Agent 依赖本机 `git` CLI 拉取工作区与推送纪元分支；内网模式无需公网 |
| 中心 Git 仓库 | Bare Git 仓库（本地目录、SSH 或 HTTP/HTTPS Git 服务） | 存放 `refs/heads/task/{task_id}/epoch-{epoch}` 权威工作区提交 |
| 持久化存储 | SQLite（内置 `sqlx` WAL 模式） | 控制面自动建库并执行迁移，无需外部数据库 |
| 浏览器（可选） | 现代浏览器（Chrome / Edge / Firefox） | 访问 Web 控制台；Tailwind CSS 与 Chart.js 已内嵌在控制面中 |

### 1.2 标准部署拓扑与端口规划

```text
                      HTTP / WebSocket :8080 (Web UI + /api/v1/* + /install/agent.*)
  [管理员 / 调度端] ──────────────────────────────────────────▶ [taskflow-control]
                                                                      ▲  │
                           WS 反向隧道 /internal/v1/nodes/*/tunnel    │  ▲ 心跳 / 状态上报 / 内网拉包
                         （出站建连承载 /agent/v1/* + SSE + 升级指令） ▼  │ (/internal/v1/*)
                                                        ┌─────────────┴─────────────┐
                                                        │                           │
                                                 [taskflow-agent A]          [taskflow-agent B]
                                               (tunnel://node-a, 无入站)   (tunnel://node-b, 无入站)
                                                        │                           │
                                                        └───────────▶ [中心 Git 仓库] ◀───────────┘
                                                             refs/heads/task/{id}/epoch-{n}
```

- `taskflow-control` 默认监听 `0.0.0.0:8080`（演示验证包使用 `19080` 避免冲突）。
- `taskflow-agent` 统一通过主动出站 WebSocket 反向隧道（`/internal/v1/nodes/{node_id}/tunnel`）接入控制面并宣告虚拟端点 `tunnel://<node_id>`；本机仅绑定回环临时端口 `127.0.0.1:0` 且仅提供 `GET /healthz` 供升级看门狗自检，无需任何节点入站端口。

### 1.3 程序目录与用户 Home 数据目录分离原则

为解决系统目录写权限受限及后续数据盘独立扩容问题，一键安装脚本将**程序目录**与**数据目录**严格分离，且**数据目录默认放在当前用户的 Home 目录下**：

| 角色 | 平台 | 默认程序目录（`--install-dir` / `-InstallDir`） | 默认数据目录（`--data-dir` / `-DataDir`） |
| --- | --- | --- | --- |
| **Control** | Linux | root/`--systemd`：`/opt/taskflow-control`<br>普通用户：`$HOME/.local/taskflow-control` | `$USER_HOME/.taskflow/control` |
| **Control** | Windows | 管理员/`-AsService`：`C:\taskflow-control`<br>普通用户：`%LOCALAPPDATA%\taskflow-control` | `%USERPROFILE%\.taskflow\control` |
| **Agent** | Linux | root/`--systemd`：`/opt/taskflow-agent`<br>普通用户：`$HOME/.local/taskflow-agent` | `$USER_HOME/.taskflow/agent` |
| **Agent** | Windows | 管理员/`-AsService`：`C:\taskflow-agent`<br>普通用户：`%LOCALAPPDATA%\taskflow-agent` | `%USERPROFILE%\.taskflow\agent` |

> **关键设计细节**：
> 1. 所有写入 `control.toml` 与 `agent.toml` 的路径（`database_url`、`workspace_root`、`cache_dir`、`backup_dir`、`state_dir`、`update_state_dir`）均会自动展开为**绝对路径**，确保在 `systemd` 或 Windows Service SCM（工作目录默认 `C:\Windows\System32`）下路径稳定。
> 2. 如需将数据落到独立大容量磁盘，直接追加 `--data-dir /data/taskflow-agent` 或 `-DataDir D:\taskflow-data\agent` 即可，不影响程序目录位置。
> 3. 当前版本若仓库尚无正式 Release（`releases/latest` 为 404），在线安装脚本会自动回退至最新的非草稿预发布版（如 `v0.2.0-rc.1`）；也可随时通过 `--version` / `-Version` 显式锁定版本。

---

## 2. Control 控制面一键部署

### 2.1 Linux 一键部署

```bash
# 1. 在线一键部署并注册为 systemd 服务（推荐，自动归属调用 sudo 的用户及对应 ~/.taskflow/control）
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/install-control.sh | \
  sudo bash -s -- --listen-port 8080 --systemd

# 2. 普通用户后台手动启动（无需 sudo，安装至 ~/.local/taskflow-control）
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/install-control.sh | \
  bash -s -- --listen-port 8080 --start

# 3. 自定义数据盘路径、指定版本或代理
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/install-control.sh | \
  sudo bash -s -- --listen-port 8080 --data-dir /data/taskflow/control --version v0.2.0-rc.1 --systemd

# 4. 离线解压包内本地执行（自动识别同目录或 ../bin/taskflow-control，无需公网）
sudo ./scripts/install-control.sh --listen-port 8080 --systemd
```

### 2.2 Windows 一键部署 (PowerShell)

> Windows 上采用 `& ([scriptblock]::Create((irm ...)))` 形式可直接传命名参数且不受默认 `Restricted` 本地脚本策略限制；所有与本机回环/内网相关的探活与包校验请求均自动绕过系统代理。

```powershell
# 1. 在线一键部署并注册为 Windows Service（推荐，需管理员 PowerShell，服务名 TaskFlowControl）
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/install-control.ps1))) `
  -ListenPort 8080 -AsService

# 2. 普通用户后台运行（安装至 %LOCALAPPDATA%\taskflow-control，数据目录 %USERPROFILE%\.taskflow\control）
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/install-control.ps1))) `
  -ListenPort 8080 -AutoStart

# 3. 自定义数据盘路径或指定版本
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/install-control.ps1))) `
  -ListenPort 8080 -DataDir "D:\taskflow-data\control" -Version v0.2.0-rc.1 -AsService

# 4. 离线解压包内本地执行（自动识别同目录或上层 taskflow-control.exe）
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\install-control.ps1 -ListenPort 8080 -AsService
```

### 2.3 Control 安装参数对照表

| Linux 参数 | Windows 参数 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--listen-port <PORT>` | `-ListenPort <PORT>` | `8080` | Control HTTP 与 Web 控制台监听端口 |
| `--install-dir <DIR>` | `-InstallDir <DIR>` | Linux: `/opt/taskflow-control` 或 `~/.local/taskflow-control`<br>Win: `C:\taskflow-control` 或 `%LOCALAPPDATA%\taskflow-control` | 程序与配置安装根目录 |
| `--data-dir <DIR>` | `-DataDir <DIR>` | Linux: `<USER_HOME>/.taskflow/control`<br>Win: `%USERPROFILE%\.taskflow\control` | 数据库、日志与升级缓存根目录 |
| `--user <USER>` | — | `${SUDO_USER:-$(id -un)}` | Linux 服务与数据目录属主 |
| `--control-advertise-url <URL>` | `-ControlAdvertiseUrl <URL>` | 空（自动推导） | NAT/多网卡环境下下发给 Agent 的控制面拉包基址 |
| `--version <VER>` | `-Version <VER>` | 空（最新可用版本） | 锁定安装指定 GitHub Release 版本 |
| `--prerelease` | `-Prerelease` | 关闭（无正式版时自动回退） | 强制允许选择预发布版本 |
| `--github-repo <OWNER/REPO>` | `-GitHubRepo <OWNER/REPO>` | `muidea/task-flow` | 发布源 GitHub 仓库 |
| `--proxy <URL>` | `-Proxy <URL>` | 自动探测宿主机系统代理 | 手动覆盖 GitHub API/下载代理（留空自动读取环境变量、Windows 系统代理 / 注册表、Linux `/etc/environment`/桌面代理与 WSL 宿主机代理，内网/回环流量自动直连） |
| `--binary <PATH>` | `-BinaryPath <PATH>` | 自动探测 | 指定本地已有二进制路径（跳过联网下载） |
| `--systemd` / `--start` | `-AsService` / `-AutoStart` | 仅安装不启动 | 分别注册系统服务或直接后台运行 |
| `--uninstall` | `-Uninstall` | 关闭 | 卸载服务与可执行文件（默认保留数据目录） |

### 2.4 Control 安装后目录与数据目录结构

**程序与配置目录**（以 Linux `/opt/taskflow-control`、Windows `C:\taskflow-control` 为例）：

```text
<control-install-dir>/
├── bin/
│   └── taskflow-control(.exe)      # 控制面二进制（已编译内嵌 Web 控制台）
├── config/
│   └── control.toml                # 自动生成的控制面配置（数据路径全部为绝对路径）
└── start-control.sh / .cmd         # 手动前台启动辅助脚本
```

**持久化数据目录**（默认 `~/.taskflow/control` 或 `%USERPROFILE%\.taskflow\control`）：

```text
<control-data-dir>/
├── taskflow.db                     # SQLite WAL 主库（随附 taskflow.db-wal / taskflow.db-shm）
├── logs/
│   └── control.log                 # 手动后台运行日志（Windows 为 control.out.log / control.err.log）
├── control.pid                     # Linux 手动后台模式 PID 文件
└── updates/
    ├── cache/                      # Control 代理拉取并校验后的 GitHub 安装包缓存（供内网 Agent 拉取）
    ├── backup/                     # Control 在线升级前的 SQLite 热备（VACUUM INTO）与旧版二进制备份
    └── state/                      # 在线更新状态标记与失败回滚自检状态
```

> **Linux systemd 权限归属**：即使使用 `sudo ... | bash -s -- --systemd` 安装，脚本也会自动识别 `$SUDO_USER`（或显式 `--user`），将其真实 `$HOME/.taskflow/control` 作为数据目录，并在 `taskflow-control.service` 中写入 `User=<RUN_USER>` 与 `Environment=HOME=<USER_HOME>`，使普通用户即可直接备份 `taskflow.db`、查看日志及执行在线更新写操作。
> **Windows Service 权限归属**：管理员模式下安装脚本会自动为 `%USERPROFILE%\.taskflow\control` 授予 `NT AUTHORITY\SYSTEM`（`*S-1-5-18`）与当前用户的完全访问权限。

---

## 3. Agent 计算节点一键部署

### 3.1 Linux 一键部署

```bash
# 1. 内网零公网一键部署（推荐：节点无需访问 GitHub，直接从 Control 拉取脚本与二进制并校验 X-TaskFlow-Sha256）
curl -fsSL "http://<CONTROL_IP>:8080/install/agent.sh" | \
  sudo bash -s -- --control-url "http://<CONTROL_IP>:8080" --from-control --systemd

# 2. 联网一键部署（自动优先尝试 Control，不可达时回退 GitHub Releases；自动采集主机名与 CPU 核数并建立出站反向隧道）
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/install-agent.sh | \
  sudo bash -s -- --control-url "http://<CONTROL_IP>:8080" --systemd

# 3. 普通用户后台运行（自定义节点 ID、可用区与独立数据盘）
curl -fsSL "http://<CONTROL_IP>:8080/install/agent.sh" | \
  bash -s -- --control-url "http://<CONTROL_IP>:8080" --from-control \
  --data-dir /data/taskflow/agent --node-id gpu-worker-01 --zone gpu-pool \
  --max-slots 8 --start

# 4. 离线解压包内本地执行
sudo ./scripts/install-agent.sh --control-url "http://<CONTROL_IP>:8080" --systemd

# 5. 免配置直接前台启动（适合临时节点或调试）
./taskflow-agent --control-url "http://<CONTROL_IP>:8080"
```

### 3.2 Windows 一键部署 (PowerShell)

> 目标 Windows 节点需提前安装 **Git for Windows**，并确保命令行可运行 `git --version`。

```powershell
# 1. 内网零公网一键部署并注册 Windows Service（推荐，需管理员 PowerShell，服务名 TaskFlowAgent）
& ([scriptblock]::Create((irm "http://<CONTROL_IP>:8080/install/agent.ps1"))) `
  -ControlUrl "http://<CONTROL_IP>:8080" -FromControl -AsService

# 2. 联网一键部署（普通用户后台运行 + 注册登录自启任务）
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/install-agent.ps1))) `
  -ControlUrl "http://<CONTROL_IP>:8080" -AutoStart

# 3. 自定义数据盘路径、节点 ID 与可用区
& ([scriptblock]::Create((irm "http://<CONTROL_IP>:8080/install/agent.ps1"))) `
  -ControlUrl "http://<CONTROL_IP>:8080" -FromControl -DataDir "D:\taskflow-data\agent" `
  -NodeId win-worker-01 -Zone windows-pool -AsService

# 4. 离线解压包内本地执行
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\install-agent.ps1 `
  -ControlUrl "http://<CONTROL_IP>:8080" -AsService

# 5. 免配置直接前台启动
.\taskflow-agent.exe --control-url "http://<CONTROL_IP>:8080"
```

> 控制面 Web 工作台右上角点击 **「`+ 接入节点`」**，可选择「内网 Control 一键部署 / GitHub 在线一键部署 / 本地离线包 / 免配置 CLI」与托管方式，实时生成可复制的一键命令。

### 3.3 Agent 安装参数对照表

| Linux 参数 | Windows 参数 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `--control-url <URL>` | `-ControlUrl <URL>` | 必填（卸载除外） | Control 服务访问地址，如 `http://192.168.10.10:8080` |
| `--from-control` | `-FromControl` | 关闭（未指定本地包时默认先尝试 Control 再回退 GitHub） | 强制仅从 Control 端点下载二进制，禁用 GitHub 回退；Control 拉取并缓存对应平台 Agent 时也会自动使用 Control 宿主机系统代理 |
| `--install-dir <DIR>` | `-InstallDir <DIR>` | Linux: `/opt/taskflow-agent` 或 `~/.local/taskflow-agent`<br>Win: `C:\taskflow-agent` 或 `%LOCALAPPDATA%\taskflow-agent` | 程序与配置安装根目录 |
| `--data-dir <DIR>` | `-DataDir <DIR>` | Linux: `<USER_HOME>/.taskflow/agent`<br>Win: `%USERPROFILE%\.taskflow\agent` | 工作区、日志与更新状态根目录 |
| `--user <USER>` | — | `${SUDO_USER:-$(id -un)}` | Linux 服务与数据目录属主（复用该用户 `~/.ssh` 与 `~/.gitconfig`） |
| `--node-id <ID>` | `-NodeId <ID>` | 自动生成 `<hostname>[-wsl]-<hash>` | 节点唯一 ID（全集群唯一；留空自动带实例指纹后缀，支持主机名重复；重装自动沿用既有 `agent.toml` 中的 `node_id`） |
| `--node-name <NAME>` | `-NodeName <NAME>` | 本机主机名（WSL 自动带 `(WSL <Distro>)`） | Web 控制台节点展示名称（允许不同节点展示相同名称） |
| `--cluster-token <TOKEN>` | `-ClusterToken <TOKEN>` | 沿用既有配置或留空 | 集群内部接入认证 Token（控制面启用 `cluster_token` 时在反向隧道 WS 握手与 `/internal/*` 请求中自动携带） |
| `--zone <ZONE>` | `-Zone <ZONE>` | `default` | 节点调度可用区标签 |
| `--max-slots <N>` | `-MaxSlots <N>` | CPU 核数（限制在 `1..64`） | 节点最大并发任务槽位数 |
| `--tags <T1,T2,...>` | — | `Process,Git-Sync,linux`（Win 内置含 `windows`） | 逗号分隔能力标签，用于调度亲和匹配 |
| `--version <VER>` / `--prerelease` | `-Version <VER>` / `-Prerelease` | 与 Control 同版本 / 最新可用版本 | 显式锁定安装版本 |
| `--proxy <URL>` | `-Proxy <URL>` | 自动探测宿主机系统代理 | 手动覆盖下载代理（留空时自动读取宿主机系统代理，用于公网域名访问控制面或 GitHub 下载；局域网/回环 Control 地址默认直连） |
| `--binary <PATH>` | `-BinaryPath <PATH>` | 自动探测 | 指定本地已有二进制路径 |
| `--systemd` / `--start` | `-AsService` / `-AutoStart` | 仅安装不启动 | 注册系统服务或后台启动（Win `-AutoStart` 另创建登录自启任务） |
| `--uninstall` | `-Uninstall` | 关闭 | 卸载服务与可执行文件（默认保留数据目录） |

### 3.4 Agent 安装后目录与数据目录结构

**程序与配置目录**（以 Linux `/opt/taskflow-agent`、Windows `C:\taskflow-agent` 为例）：

```text
<agent-install-dir>/
├── bin/
│   └── taskflow-agent(.exe)        # 节点代理二进制
├── config/
│   └── agent.toml                  # 自动生成的节点配置（含绝对路径 workspace_root 与 update_state_dir）
└── start-agent.sh / .cmd           # 手动前台启动辅助脚本
```

**运行数据目录**（默认 `~/.taskflow/agent` 或 `%USERPROFILE%\.taskflow\agent`）：

```text
<agent-data-dir>/
├── workspaces/
│   └── <node_id>/                  # 任务本地 Git 纪元工作区根目录（Agent 会上报该目录所在分区磁盘水位）
├── logs/
│   └── agent.log                   # 手动后台运行日志（Windows 为 agent.out.log / agent.err.log）
├── agent.pid                       # Linux 手动后台模式 PID 文件
└── updates/
    └── state/                      # Agent 在线自更新暂存（staging/）、旧版备份（backup/）与回滚校验状态
```

> **私有 Git 仓库凭据复用**：Linux 下通过 `User=<RUN_USER>` 与 `Environment=HOME=<USER_HOME>` 运行 Agent 时，执行任务同步私有 Git 仓库会直接复用对应用户的 `~/.ssh/id_*` 密钥与 `~/.gitconfig`；Windows Service 下可通过 Control `TASKFLOW_GIT_TOKEN` 或系统级 Git Credential 配置认证。

### 3.5 WSL2 部署与主机名重复支持说明

1. **允许主机名重复（同机双开 / 克隆虚机）**：
   - 未显式指定 `--node-id` / `-NodeId` 时，安装脚本及免配置直启模式会基于规范化主机名与机器指纹哈希自动生成 `<= 32` 字符的唯一节点 ID（普通主机为 `<hostname>-<6位指纹>`，WSL 环境为 `<hostname>-wsl-<6位指纹>`），覆盖重装时会自动沿用已存在的 `agent.toml` 中的 `node_id`。
   - 节点展示名称（`node_name` / `host_info.hostname`）允许完全重复，多台同主机名虚机或同机 Windows 宿主机 + WSL2 可同时在线运行而不冲突。
2. **WSL2 一键部署适配**：
   - 在 WSL2（如 Ubuntu 24.04）直接运行 `install-agent.sh` 即可（支持 `--from-control` 内网装机与 GitHub 联网装机）。
   - **systemd 自动降级**：若当前 WSL 未在 `/etc/wsl.conf` 开启 `[boot] systemd=true`，即使命令携带 `--systemd`，脚本也会自动提示并平滑切换为普通用户后台进程启动。
   - **零入站端口与遗留 ID 自动避让**：所有 Agent 仅主动向 Control 发起出站 WebSocket 反向隧道并固定绑听 `127.0.0.1:0`（仅对本机升级看门狗提供 `/healthz`），不再开放入站 RPC 端口，因此与 Windows 宿主机 Agent 或同机多实例无端口争抢；若旧版 `agent.toml` 残留无后缀主机名或与 Windows 节点重名的 `node_id`，WSL 重装会自动迁移生成唯一 `-wsl-<6位指纹>`，且加载旧版 `http://` 配置时自动告警收敛为 `tunnel://<node_id>`，确保 NAT / Mirrored 两种 WSL2 网络模式下均可无缝共存。
   - **网络互通提示**：WSL2 默认 NAT 模式下，`127.0.0.1` 指向 WSL 自身而非 Windows 宿主机；若 Control 部署在 Windows 宿主机上，`--control-url` 请填写 **Windows 宿主机局域网 IP**（或当前默认网关 IP，可通过 `ip route show default` 查看）。
   - **OS 与能力标签识别**：自动为节点追加 `wsl` 标签，并在主机名后缀、系统名称及宿主机磁盘列表中自动过滤 WSL2 只读驱动挂载（如 `9p`、`/usr/lib/wsl/*`）。

---

## 4. 服务日常运维、幂等升级与安全卸载

### 4.1 启停与日志排查命令

| 操作 | Linux (`systemd`) | Windows (`Windows Service`) |
| --- | --- | --- |
| 查看服务状态 | `sudo systemctl status taskflow-control`<br>`sudo systemctl status taskflow-agent` | `Get-Service TaskFlowControl, TaskFlowAgent` |
| 实时查看日志 | `journalctl -u taskflow-control -f`<br>`journalctl -u taskflow-agent -f` | 手动模式查看 `%USERPROFILE%\.taskflow\{control,agent}\logs\`；系统服务可通过控制台 `主机配置` / `迁移记录` 与 Windows 事件查看器排查 |
| 重启 / 停止服务 | `sudo systemctl restart taskflow-agent`<br>`sudo systemctl stop taskflow-agent` | `Restart-Service TaskFlowAgent`<br>`Stop-Service TaskFlowAgent` |
| 健康检查 | `curl --noproxy '*' -s http://127.0.0.1:8080/healthz` | `Invoke-RestMethod http://127.0.0.1:8080/healthz` |

### 4.2 重装覆盖升级与安全卸载

- **幂等覆盖重装**：重新运行对应的一键安装命令（携带新 `--version` 或最新 Release）时，安装脚本会自动先停止运行中的 `systemd` 服务 / Windows Service / 后台进程，再原子替换 `bin/` 二进制并保留已有数据目录。日常线上版本更新更推荐直接通过 Web 控制台触发 v1.3 在线更新。
- **专用卸载脚本（默认保留数据与配置目录，可选 `--deregister` / `--purge-config` / `--purge`）**：

```bash
# Linux / WSL 卸载 Control 或 Agent（在线 / 内网 / 离线均可；默认保留 ~/.taskflow/{control,agent}）
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/uninstall-control.sh | sudo bash
curl -fsSL "http://<CONTROL_IP>:8080/uninstall/agent.sh" | sudo bash -s -- --deregister

# 若需彻底清理（删除安装目录、配置与全部历史数据库/工作区），可额外附加 --purge：
curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/uninstall-agent.sh | sudo bash -s -- --deregister --purge
```

```powershell
# Windows 卸载 Control 或 Agent（管理员 PowerShell；默认保留 %USERPROFILE%\.taskflow\{control,agent}）
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/uninstall-control.ps1)))
& ([scriptblock]::Create((irm "http://<CONTROL_IP>:8080/uninstall/agent.ps1"))) -Deregister

# 若需彻底清理（含配置、计划任务与全部工作区/日志/数据库），可额外附加 -Purge：
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/uninstall-agent.ps1))) -Deregister -Purge
```

> - 本地解压验证包内也可直接执行 `./scripts/uninstall-control.sh` / `./scripts/uninstall-agent.sh` 或 `.\scripts\uninstall-control.ps1` / `.\scripts\uninstall-agent.ps1`（仍兼容旧参数 `install-*.sh --uninstall` 与 `install-*.ps1 -Uninstall`）。
> - `--purge-config` / `-PurgeConfig` 仅删 `config/` 与空安装目录而保留业务数据；`--purge` / `-Purge` 会连同数据目录一并清除（脚本内置关键系统目录保护防误删）。

---

## 5. 独立验证包（三节点本地演示）与源码部署

### 5.1 使用预编译验证包体验三节点演示集群

若下载了 `taskflow-<version>-linux-x86_64.tar.gz` 或 `taskflow-<version>-windows-x86_64.zip`，解压后即可一键拉起 **1 个 Control (`19080`) + 2 个本地节点（`node-a` `tunnel://node-a`、`node-b` `tunnel://node-b`）** 并执行完整功能验收：

#### Linux
```bash
sha256sum -c taskflow-<version>-linux-x86_64.tar.gz.sha256
tar -xzf taskflow-<version>-linux-x86_64.tar.gz
cd taskflow-<version>-linux-x86_64

./scripts/start-cluster.sh    # 自动初始化 ./data/demo-repo.git 并启动演示集群
./scripts/smoke-verify.sh     # 运行 10 项全流程自动化验收（热迁移/围栏/大输出/OFFLINE等）
./scripts/stop-cluster.sh     # 优雅停机（触发 modorch 四阶段受检退出）
```

#### Windows (PowerShell)
```powershell
Get-FileHash .\taskflow-<version>-windows-x86_64.zip -Algorithm SHA256
Expand-Archive -Path .\taskflow-<version>-windows-x86_64.zip -DestinationPath D:\taskflow
cd D:\taskflow\taskflow

powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start-cluster.ps1
# 访问 http://127.0.0.1:19080/ 后可使用 .\scripts\demo-worker.ps1 验证长会话迁移
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\stop-cluster.ps1
```

### 5.2 从源码编译构建与打包

```bash
cd /path/to/task-flow

# 1. 编译 Release 二进制（产物：target/release/taskflow-control 与 target/release/taskflow-agent）
cargo build --release --bins --locked

# 2. 前台调试启动
./target/release/taskflow-control --config config/control.toml
./target/release/taskflow-agent --config config/agent.toml

# 3. 构建本地离线发布验证包
./scripts/build-verify-bundle.sh                                    # Linux tar.gz
python scripts/package-windows.py --binary-dir target/release --validation  # Windows zip
```

---

## 6. 完整配置参考

### 6.1 控制面配置（`control.toml`）

| Section | 配置项 | 默认值 / 一键脚本默认值 | 说明 |
| --- | --- | --- | --- |
| `[application]` | `name` | `"taskflow-control"` | `modorch` 应用实例名 |
| `[initiators.storage.config]` | `database_url` | 一键安装：`sqlite://<DATA_DIR>/taskflow.db` | SQLite 连接串，自动开启 WAL 与执行内嵌迁移 |
| `[modules.node-registry.config]` | `health_sweep_interval_secs` | `5` | 节点心跳超时巡检周期（秒） |
| `[modules.node-registry.config]` | `suspect_after_secs` | `20`（二进制默认 `15`） | 超过该秒数无心跳标为 `SUSPECT` |
| `[modules.node-registry.config]` | `unreachable_after_secs` | `60`（二进制默认 `45`） | 超过该秒数无心跳标为 `UNREACHABLE` |
| `[modules.migration-orchestrator.config]` | `quiesce_timeout_secs` | `30` | Phase 2 源节点冻结超时（秒） |
| `[modules.migration-orchestrator.config]` | `activation_timeout_secs` | `60` | Phase 4 等待目标节点激活看门狗超时（秒） |
| `[modules.migration-orchestrator.config]` | `gc_retain_secs` | `1800` | 迁移成功后源节点旧工作区保留时长（秒） |
| `[modules.migration-orchestrator.config]` | `wait_for_heartbeat` | `true` | 是否等待目标节点心跳确认新纪元后再置 `SUCCEEDED` |
| `[modules.migration-orchestrator.config]` | `git_scoped_token` | `None` | 可选 HTTPS Git Bearer Token；未设置时自动读取 `TASKFLOW_GIT_TOKEN` |
| `[modules.auto-scheduler]` | `enabled` | 一键安装：`true`（示例 `false`） | 自动调度模块开关，支持按 `scan_interval_secs` 调度待分配任务及断联再平衡 |
| `[modules.control-http.config]` | `listen_addr` | `"0.0.0.0:8080"` | 控制面 HTTP 监听地址 |
| `[modules.control-http.config]` | `enable_ui` | `true` | 是否启用同进程内嵌 Web 工作台 |
| `[modules.control-http.config]` | `frontend_dir` | `None` | 可选外部前端目录覆盖项（仅本地前端调试时配置） |
| `[modules.control-http.config.update]` | `github_repo` | `"muidea/task-flow"` | GitHub Releases 检查仓库 |
| `[modules.control-http.config.update]` | `cache_dir` / `backup_dir` / `state_dir` | `<DATA_DIR>/updates/{cache,backup,state}` | 安装包缓存目录、SQLite/二进制备份目录、更新状态目录 |
| `[modules.control-http.config.update]` | `control_advertise_url` | `None` | 可选覆盖 Control 供远端 Agent 下载升级包的基址 |
| `[modules.control-http.config.update]` | `update_http_proxy` | `None` | 手动覆盖查询 GitHub Releases 的外网代理（留空时自动跟随宿主机系统代理，访问内网/回环地址自动直连） |
| `[shutdown]` | `grace_period_secs` | `30` | 优雅停机总超时（秒） |

### 6.2 节点代理配置（`agent.toml`）

| Section | 配置项 | 一键脚本默认值 | 说明 |
| --- | --- | --- | --- |
| `[application]` | `name` | `"taskflow-agent"` | `modorch` 应用实例名 |
| `[initiators.git-workspace.config]` | `workspace_root` | `<DATA_DIR>/workspaces/<node_id>` | 本地任务工作区根目录（启动时自动规范化为绝对路径） |
| `[initiators.git-workspace.config]` | `git_user_name` / `git_user_email` | `"TaskFlow <node_name>"` / `"<node_id>@localhost"` | 自动写入各任务仓库本地 Git 提交身份 |
| `[modules.session-supervisor.config]` | `node_id` / `control_url` | 一键生成或主机名推导 | 节点唯一 ID 与控制面地址 |
| `[modules.session-supervisor.config]` | `safepoint_interval_secs` | `10` | 定期安全点刷新周期（下限保护 `>= 2` 秒） |
| `[modules.session-supervisor.config]` | `max_local_retries` | `2` | 子进程非零退出时本机原地最大自动重试次数 |
| `[modules.session-supervisor.config]` | `gc_retain_secs` | `1800` | 任务 `FinalComplete` 后旧工作区延迟清理时间（秒） |
| `[modules.heartbeat-reporter.config]` | `advertise_endpoint` | `"tunnel://<node_id>"` | 节点反向隧道虚拟标识（运行期若加载历史 `http://` 配置，将输出告警并自动收敛为 `tunnel://<node_id>`） |
| `[modules.heartbeat-reporter.config]` | `zone` / `capability_tags` / `max_slots` | `"default"` / 平台标签 / CPU 核数 | 节点可用区、亲和标签与最大并发槽位 |
| `[modules.heartbeat-reporter.config]` | `interval_secs` / `auto_register` | `5` / `true` | 心跳上报周期与启动/404 自愈重注册开关 |
| `[modules.heartbeat-reporter.config]` | `workspace_root` | `<DATA_DIR>/workspaces/<node_id>` | 用于采集所在分区磁盘总量与已用空间上报给控制面 |
| `[modules.agent-rpc.config]` | `listen_addr` | `"127.0.0.1:0"` | Agent 本地随机回环监听地址（仅提供 `GET /healthz` 供升级看门狗自检；全部 26 条 `/agent/v1/*` 路由经反向隧道透传） |
| `[modules.agent-rpc.config]` | `control_url` / `node_id` | 与 `[modules.heartbeat-reporter]` 一致 | 出站反向隧道建连目标 Control 基址与节点 ID（`agent-rpc` 启动强校验非空） |
| `[modules.agent-rpc.config]` | `cluster_token` | 沿用既有配置或留空 | 集群内网鉴权 Token（用于出站反向隧道 WebSocket 握手校验） |
| `[modules.agent-rpc.config]` | `update_state_dir` | `<DATA_DIR>/updates/state` | 在线更新暂存、旧版二进制备份与回滚校验目录 |

### 6.3 关键环境变量与 Nginx 反代参考

- **`RUST_LOG`**：控制日志级别，例如 `RUST_LOG=info,taskflow_control=debug,modorch=info`。
- **`TASKFLOW_GIT_TOKEN`**：控制面下发给 Agent 的 HTTP/HTTPS Git Bearer Token，通过 `GIT_CONFIG_COUNT` 等环境变量安全透传给 `git`，不会暴露在命令行参数中。
- **`TASKFLOW_GITHUB_TOKEN`**：提高控制面查询 GitHub Releases API 限额。

Nginx 反向代理参考（前端 `frontend/src/api.js` 自动使用 `${window.location.origin}/api/v1`，反代无需改前端代码）：

```nginx
server {
    listen 80;
    server_name taskflow.internal;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_read_timeout 3600s;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
}
```

---

## 7. Worker 任务接入规范与常用 REST API

### 7.1 注入给任务进程的环境变量与状态约定

TaskFlow 支持 `exec_type = "PROCESS"`（Linux 使用 `sh -c`、Windows 使用 `cmd /C` 在独立进程组启动），标准输出与标准错误自动追加重定向至工作区 `.taskflow/session.log`。

| 变量名 | 说明 |
| --- | --- |
| `TASKFLOW_TASK_ID` | 任务唯一 ID |
| `TASKFLOW_EPOCH` | 当前执行纪元号（从 `1` 开始随每次迁移递增） |
| `TASKFLOW_INSTANCE_TOKEN` | 当前实例令牌 |
| `TASKFLOW_STATE_FILE` | 权威状态文件绝对路径（`<workspace>/.taskflow/state.json`） |
| `TASKFLOW_PROGRESS_PCT` | 恢复/迁移启动时的上一权威进度百分比 |
| `TASKFLOW_SESSION_CURSOR` | 恢复/迁移启动时的上一权威会话游标 JSON |

状态刷盘与退出码约定：
1. **原子更新 `.taskflow/state.json`**：先写入临时文件再原子覆盖 `.taskflow/state.json`，避免控制点读取半截 JSON；跨节点产物放在工作区普通路径或 `artifacts/` 目录下。
2. **信号协同（Linux）**：Agent 在巡检和 Quiesce 前检测进程 `SigCgt` 位掩码，**仅当主进程显式捕获 `SIGUSR1` 时**才发送 `SIGUSR1` 通知立即刷盘；`SIGTERM` 用于暂停、迁出或节点停机（5 秒内未退出将清理整个进程组）。
3. **退出码语义**：`exit 0` 自动以 `FINAL_COMPLETE` 收口 `100%` 并置 `COMPLETED`；非 `0` 退出按 `max_local_retries` 自动重试，耗尽后转 `FAILED`。

### 7.2 常用 REST API 操作示例

```bash
CTRL=http://127.0.0.1:8080

# 1. 健康检查与集群总览
curl --noproxy '*' -s "${CTRL}/healthz"
curl --noproxy '*' -s "${CTRL}/api/v1/overview"

# 2. 查看节点列表与槽位占用
curl --noproxy '*' -s "${CTRL}/api/v1/nodes"

# 3. 幂等创建并派发任务
curl --noproxy '*' -s -X POST "${CTRL}/api/v1/tasks" \
  -H "Content-Type: application/json" \
  -H "X-Request-Id: req-demo-001" \
  -d '{
    "task_id": "TSK-DEMO-001",
    "name": "Long Running Job",
    "owner_group": "ops",
    "session_mode": "LONG_SESSION",
    "priority": "P1",
    "exec_type": "PROCESS",
    "exec_command": "echo working; sleep 60",
    "git_repo_url": "/path/to/repo.git",
    "git_base_ref": "main",
    "required_slots": 1,
    "disk_quota_mb": 256,
    "affinity_tags": ["Process"],
    "assigned_node_id": "node-01"
  }'

# 4. 触发跨节点迁移（mode 可选: LIVE_CHECKPOINT | WARM_PAUSE | COLD_RESTART | UNBIND）
curl --noproxy '*' -s -X POST "${CTRL}/api/v1/tasks/TSK-DEMO-001/migrate" \
  -H "Content-Type: application/json" \
  -d '{"target_node_id":"node-02","mode":"LIVE_CHECKPOINT","operator":"admin","reason":"rebalance","force_takeover":false}'

# 5. 节点置为 DRAINING 或 OFFLINE
curl --noproxy '*' -s -X PATCH "${CTRL}/api/v1/nodes/node-01" \
  -H "Content-Type: application/json" \
  -d '{"admin_status":"DRAINING"}'
```

---

## 8. 在线版本更新（v1.3）与故障排查

### 8.1 在线版本更新机制

TaskFlow 内置**控制面代理拉取、SHA256 校验与多托管安全重启**能力，集成在 Web 工作台 **「节点与迁移」** 顶部更新条与各节点卡片中：

1. **单一外网出口与内网分发**：仅 `taskflow-control` 查询 GitHub Releases 并将安装包缓存至 `<control-data-dir>/updates/cache/`；Agent 无论是线上自更新还是初次 `--from-control` 装机，均通过内网 `/internal/v1/updates/packages/{version}/{platform}/{role}` 拉取并校验 SHA256。
2. **节点空闲与迁移安全门禁**：存在托管任务（`hosted_task_count > 0`）的节点返回 `409 ERR_NODE_BUSY`；存在活跃迁移工单时禁止升级 Control。
3. **排空加锁与自动回滚**：Control 在替换二进制前执行 SQLite `VACUUM INTO` 热备至 `<control-data-dir>/updates/backup/`；Agent 进入升级后自动置为 `DRAINING`，新版本上线心跳确认后恢复 `ONLINE`，启动失败自动回退旧二进制。

| 托管模式 | 一键脚本参数 | 升级后重启机制 |
| --- | --- | --- |
| **Linux systemd** | `--systemd`（Unit 自动传 `--hosting-mode systemd`） | 新二进制落盘后应用优雅停机以 code 0 退出，由 `systemd` `Restart=always` 自动拉起新版本 |
| **Windows Service (SCM)** | `-AsService`（服务命令行自动传 `--service --service-name ... --hosting-mode win-service`） | 后台拉起 `--complete-update --mode win-service` watchdog 等待服务停止、替换被锁定的 `.exe` 并调用 SCM 启动与 `/healthz` 失败回滚 |
| **Linux / Windows 手动运行** | `--start` / `-AutoStart` 或直接运行二进制 | Linux 在优雅停机释放监听端口后原地 `exec`；Windows 通过 `--complete-update --mode manual` watchdog 等待原 PID 退出后替换重启 |

### 8.2 数据备份与常见故障排查

- **控制面备份**：停机或在线使用 `sqlite3 ~/.taskflow/control/taskflow.db ".backup '/backup/taskflow.db'"` 即可一致性热备主库；任务运行现场权威提交全部保存在中心 Git 仓库各 `refs/heads/task/{task_id}/epoch-{epoch}` 分支中。

| 现象 / 错误 | 常见原因 | 处理建议 |
| --- | --- | --- |
| `Address already in use` | 控制面监听端口（如 `8080`）被占用 | 通过 `taskflow-control` 的 `--listen-port` / `-ListenPort` 更换端口，或检查是否已有旧实例运行 |
| 内网 `curl` 访问 Control 超时或报 502 | Shell 中存在 `HTTP_PROXY` / `HTTPS_PROXY` 环境变量 | 加 `--noproxy '*'`（安装脚本与 Rust 内部客户端访问控制面和本机回环时已自动绕过代理） |
| PowerShell 报错 `PSSecurityException` | Windows 默认禁止直接运行未签名 `.ps1` | 在线一键请使用 `& ([scriptblock]::Create((irm ...))) ...`；本地包脚本请加 `powershell -NoProfile -ExecutionPolicy Bypass -File ...` |
| GitHub 下载版本报 404 | 仓库当前仅发布了预发布版（如 `v0.2.0-rc.1`）或版本号拼写有误 | 安装脚本默认会自动回退至最新非草稿预发布版；也可显式传 `--version v0.2.0-rc.1` / `-Version v0.2.0-rc.1` |
| `--from-control` 安装 Agent 失败 | Control 机器无外网无法缓存 GitHub 包且控制面 `bin/` 下未放对应平台 `taskflow-agent` | 确保 Control 可访问 GitHub（必要时给 Control 配 `--proxy`），或手工将 `taskflow-agent` 放入 Control 的缓存/同级目录，或改用 GitHub 在线/离线包安装 |
| `409 ERR_EPOCH_FENCED` | 旧实例携带过期 `epoch` / `instance_token` 提交状态 | 属防脑裂预期行为，Agent 将按控制面返回的 `fencing_kill_list` 清理旧进程 |
| `ERR_GIT_SYNC_FAILED` | Git 仓库不可达、凭证缺失或分支不存在 | 检查 `git_repo_url`、`git_base_ref`、`TASKFLOW_GIT_TOKEN` 或运行用户的 `~/.ssh` 权限，并查看工作区 `.taskflow/session.log` |
