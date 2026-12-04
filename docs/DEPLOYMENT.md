# TaskFlow v1.1 使用与部署指南

本文档面向开发者与运维人员，说明 **TaskFlow v1.1**（`taskflow-control` 控制面、`taskflow-agent` 计算节点代理及 Web 控制台）的环境依赖、多种部署方案、完整 TOML 配置参考、Worker 任务接入规范、API 操作示例及常见故障排查。

---

## 1. 环境要求与部署拓扑

### 1.1 系统与软件依赖

| 角色 | 依赖项 | 说明 |
| --- | --- | --- |
| 编译机 | Rust `>= 1.85`（Edition 2024）、Cargo | 仅源码编译需要；使用预编译验证包可免安装 Rust |
| 运行机（Control / Agent） | Linux x86_64（`git`、`bash`、`curl`）或 Windows x64（`git`、PowerShell） | Agent 需本机 `git` CLI 执行工作区拉取与纪元分支推送 |
| 中心 Git 仓库 | Bare Git 仓库（本地目录、SSH、或 HTTP/HTTPS Git 服务） | 用于存放 `refs/heads/task/{task_id}/epoch-{epoch}` 权威工作区提交 |
| 持久化存储 | SQLite（内置 `sqlx` WAL 模式） | 控制面自动创建库文件与执行 `0001_init.sql` 迁移，无需外部 DB |
| 浏览器（可选） | 现代浏览器（Chrome / Edge / Firefox） | 访问 Web 控制台；Tailwind CSS 与 Chart.js 已离线内嵌于二进制，内网零外网依赖 |

### 1.2 标准部署拓扑

```text
                    HTTP :8080 (Web UI + /api/v1/*)
  [管理员 / 调度端] ──────────────────────────────────▶ [taskflow-control]
                                                             │  ▲
                         HTTP /agent/v1/* (Quiesce/Activate) │  │ 心跳 / 状态提交 / 状态上报
                                                             ▼  │ (/internal/v1/*)
                                               ┌────────────────┴────────────────┐
                                               │                                 │
                                        [taskflow-agent A]                [taskflow-agent B]
                                         (:8081, node-a)                   (:8082, node-b)
                                               │                                 │
                                               └──────────────▶ [中心 Git 仓库] ◀┘
                                                    refs/heads/task/{id}/epoch-{n}
```

- **端口规划**：
  - `taskflow-control` 默认监听 `0.0.0.0:8080`（独立验证包默认改用 `19080` 以避开常见本机占用）。
  - 每个 `taskflow-agent` 默认监听 `0.0.0.0:8081`（多机部署每台可用相同端口，同机多实例需分别配置不同端口，如 `19081` / `19082`）。

---

## 2. 三种部署方式

### 方式 A：使用独立验证包（开箱即用，推荐快速验收）

若已获取或通过 `./scripts/build-verify-bundle.sh` 构建了 `dist/taskflow-<version>-linux-x86_64.tar.gz`（例如 `taskflow-0.2.0-rc.1-linux-x86_64.tar.gz`）：

```bash
sha256sum -c taskflow-<version>-linux-x86_64.tar.gz.sha256
tar -xzf taskflow-<version>-linux-x86_64.tar.gz
cd taskflow-<version>-linux-x86_64

# 1. 启动控制面 + node-a + node-b（自动初始化 ./data/demo-repo.git）
./scripts/start-cluster.sh

# 2. 运行 10 项全流程自动化验收（API / 热迁移 / 围栏 / 大输出 / OFFLINE 等）
./scripts/smoke-verify.sh

# 3. 访问 Web 工作台
# 浏览器打开 http://127.0.0.1:19080/

# 4. 优雅停止集群（触发 modorch 四阶段受检停机）
./scripts/stop-cluster.sh
```

验证包内各目录结构与校验说明另见包内 `README_VERIFY.md` 与 `MANIFEST.txt`。

---

### Windows x64 平台部署包说明

GitHub Releases / Actions（`.github/workflows/ci.yml` / `.github/workflows/release.yml`）或原生 Windows 构建环境会产出独立安装包 `taskflow-<version>-windows-x86_64.zip` 与校验清单 `SHA256SUMS`。

> **前置依赖**：目标 Windows 主机需已安装 **Git for Windows**，并确保命令行执行 `git --version` 可用。

```powershell
# 1. 校验压缩包 SHA256（对照 SHA256SUMS）
Get-FileHash .\taskflow-<version>-windows-x86_64.zip -Algorithm SHA256

# 2. 解压并进入部署目录（路径中若含空格请做好引号包裹）
Expand-Archive -Path .\taskflow-<version>-windows-x86_64.zip -DestinationPath D:\taskflow
cd D:\taskflow\taskflow

# 3. 一键启动演示集群（控制面 :19080 + node-a :19081 + node-b :19082）
# 注意：Windows 默认禁止直接运行 .ps1，推荐加 -ExecutionPolicy Bypass 启动
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start-cluster.ps1
# 启动后浏览器打开 http://127.0.0.1:19080/

# 4. 停止演示集群
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\stop-cluster.ps1
```

#### 如需简化后续命令（可选，当前用户一次性放开本地脚本）

```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
Get-ChildItem -Path .\scripts -Filter *.ps1 | Unblock-File
# 放开并解除锁定后可直接执行：.\scripts\start-cluster.ps1 与 .\scripts\stop-cluster.ps1
```

#### Windows 多主机与单节点独立运行

- **单机拆分前台启动**（分别在不同 PowerShell 窗口运行）：
  ```powershell
  .\taskflow-control.exe --config .\config\control.toml
  .\taskflow-agent.exe --config .\config\agent-node-a.toml
  ```
- **跨主机分布式部署（推荐免手写 TOML 一键接入）**：
  1. 在控制机运行 `taskflow-control.exe`，确保防火墙放行 `control.toml` 中的端口（如 `19080` 或 `8080`）。
  2. 在每台计算节点无需手写 `agent.toml`，直接指定控制面地址安装或启动 Agent（自动探测出口 IP、自动注册并上报 Host 主机配置）：
     - **Windows（安装并注册开机自启）**：
       ```powershell
       powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\install-agent.ps1 -ControlUrl "http://<控制机IP>:19080" -AutoStart
       ```
     - **Windows 免配置直接前台启动**：
       ```powershell
       .\taskflow-agent.exe --control-url http://<控制机IP>:19080
       ```
     - **Linux（一键安装与启动）**：
       ```bash
       ./scripts/install-agent.sh --control-url http://<控制机IP>:19080 --start
       # 或免配置直启：
       ./taskflow-agent --control-url http://<控制机IP>:19080
       ```
  3. 控制面 Web 控制台右上角点击「`+ 接入节点`」可直接填写参数并复制对应平台的安装命令；节点上线后点击卡片右上角「**主机配置**」即可查看宿主机 OS、CPU、内存、IP 与 Git 版本详情。
- **在页面快速创建测试任务**：`start-cluster.ps1` 会自动初始化演示仓库 `.\data\demo-repo.git`（分支 `main`）；在控制台新建任务时，可将 `Git 仓库地址` 填为该仓库绝对路径，长会话测试命令可使用启动横幅打印出的 `powershell -NoProfile -ExecutionPolicy Bypass -File "...\scripts\demo-worker.ps1"`。

> 若从源码在 Windows 主机手动构建，可依次执行 `cargo build --workspace --release --bins --locked` 与 `python scripts/package-windows.py --binary-dir target/release --validation` 生成本地部署验证包。

---

### 方式 B：源码编译与前台启动（开发 / 测试环境）

```bash
cd /path/to/task-flow

# 1. 构建 Release 二进制
cargo build --release --bins
# 产物：target/release/taskflow-control 与 target/release/taskflow-agent

# 2. 终端 1：启动控制面（默认监听 0.0.0.0:8080，直接提供二进制内嵌 Web 工作台）
./target/release/taskflow-control --config config/control.toml

# 3. 终端 2：启动计算节点代理（默认监听 0.0.0.0:8081 并自动向控制面注册）
./target/release/taskflow-agent --config config/agent.toml
```

> 若要在同一台机器上源码启动多个 Agent，请复制 `config/agent.toml` 并修改其中的：
> `[initiators.git-workspace.config].workspace_root`、`[modules.session-supervisor.config].node_id`、`[modules.heartbeat-reporter.config].{node_id, node_name, advertise_endpoint, workspace_root}` 以及 `[modules.agent-rpc.config].listen_addr`。

如需直接从源码重新打包独立验证包：

```bash
./scripts/build-verify-bundle.sh
```

---

### 方式 C：生产多节点 `systemd` 部署

推荐将控制面与各计算节点分别部署在不同主机，控制面主机同时提供中心 Git 仓库或通过 HTTPS/SSH 连接已有 Git 服务器。

#### 1. 安装目录规划

```text
/opt/taskflow/
├── bin/
│   ├── taskflow-control          # 仅控制面机器需要（已内嵌离线 Web 工作台，无需外带前端目录）
│   └── taskflow-agent            # 仅计算节点需要
├── config/
│   ├── control.toml
│   └── agent.toml
└── data/
    ├── taskflow.db               # 控制面 SQLite WAL 数据文件
    └── workspaces/               # Agent 节点本地 Git 纪元工作区根目录
```

#### 2. 控制面 `systemd` 单元示例（`/etc/systemd/system/taskflow-control.service`）

```ini
[Unit]
Description=TaskFlow v1.1 Control Plane
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/taskflow
Environment=RUST_LOG=info,taskflow_control=info,modorch=info
# 若使用私有 HTTP/HTTPS Git 仓库，建议通过环境变量文件注入凭证：
# EnvironmentFile=/etc/taskflow/control.env
ExecStart=/opt/taskflow/bin/taskflow-control --config /opt/taskflow/config/control.toml
KillSignal=SIGTERM
TimeoutStopSec=40
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
```

#### 3. 节点代理 `systemd` 单元示例（`/etc/systemd/system/taskflow-agent.service`）

```ini
[Unit]
Description=TaskFlow v1.1 Compute Node Agent
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/taskflow
Environment=RUST_LOG=info,taskflow_agent=info,modorch=info
ExecStart=/opt/taskflow/bin/taskflow-agent --config /opt/taskflow/config/agent.toml
KillSignal=SIGTERM
TimeoutStopSec=40
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
```

> **停机超时要求**：`TimeoutStopSec` 应大于配置文件中的 `[shutdown].grace_period_secs`（默认 `30s`），确保 `modorch` 在收到 `SIGTERM` 后有充足时间完成 `BeginShutdown -> Quiesce -> Drain -> Teardown` 刷盘交接与 `GracefullyStopped` 收尾。

#### 4. Nginx 反向代理参考（可选 HTTPS/统一入口）

```nginx
server {
    listen 80;
    server_name taskflow.internal;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
}
```

前端 `frontend/src/api.js` 会自动使用 `${window.location.origin}/api/v1`，因此反代至任意域名或端口均无需修改前端代码。

---

## 3. 完整配置参考

### 3.1 控制面配置（`control.toml`）

| Section | 配置项 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `[application]` | `name` | `"taskflow-control"` | `modorch` 应用实例名 |
| `[initiators.storage.config]` | `database_url` | `"sqlite://./data/taskflow.db"` | SQLite 连接串，自动开启 WAL 与运行内嵌迁移 |
| `[modules.node-registry.config]` | `health_sweep_interval_secs` | `5` | 节点心跳超时巡检周期（秒） |
| `[modules.node-registry.config]` | `suspect_after_secs` | `15` | 超过该秒数无心跳标为 `SUSPECT` |
| `[modules.node-registry.config]` | `unreachable_after_secs` | `45` | 超过该秒数无心跳标为 `UNREACHABLE` |
| `[modules.migration-orchestrator.config]` | `quiesce_timeout_secs` | `30` | Phase 2 源节点冻结超时（秒） |
| `[modules.migration-orchestrator.config]` | `activation_timeout_secs` | `60` | Phase 4 等待目标节点激活/首帧心跳看门狗超时（秒） |
| `[modules.migration-orchestrator.config]` | `gc_retain_secs` | `1800` | 迁移成功后源节点旧工作区保留时长（秒） |
| `[modules.migration-orchestrator.config]` | `wait_for_heartbeat` | `true` | 是否在 Phase 4 等待目标节点心跳确认新纪元后再置 `SUCCEEDED` |
| `[modules.migration-orchestrator.config]` | `git_scoped_token` | `None` | 可选 HTTPS Git Bearer Token；未设置时自动回退读取环境变量 `TASKFLOW_GIT_TOKEN` |
| `[modules.auto-scheduler]` | `enabled` | `false` | Phase 2 自动调度模块开关（v1.1 默认关闭，支持手动按需开启） |
| `[modules.control-http.config]` | `listen_addr` | `"0.0.0.0:8080"` | 控制面 HTTP 监听地址 |
| `[modules.control-http.config]` | `enable_ui` | `true` | 是否启用同进程 Web 工作台（默认提供编译内嵌的离线静态资源） |
| `[modules.control-http.config]` | `frontend_dir` | `None` | 可选外部前端目录覆盖项（如 `"./frontend"`）；仅在本地前端调试覆盖内嵌资源时配置 |
| `[messaging]` | `default_queue_capacity` | `256` | `modorch` EventHub 默认队列容量 |
| `[messaging]` | `per_shard_capacity` | `64` | 分片/动态车道单车道容量 |
| `[messaging]` | `publish_when_full` | `"reject"` | 队列满策略 |
| `[shutdown]` | `grace_period_secs` | `30` | 优雅停机总超时（秒） |

### 3.2 节点代理配置（`agent.toml`）

| Section | 配置项 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `[application]` | `name` | `"taskflow-agent"` | `modorch` 应用实例名 |
| `[initiators.git-workspace.config]` | `workspace_root` | `"/var/lib/taskflow/workspaces"` | 本地任务工作区根目录（支持相对路径，启动时自动规范化为绝对路径） |
| `[initiators.git-workspace.config]` | `git_user_name` | `"TaskFlow Agent"` | 自动写入各任务仓库本地 `git config user.name` |
| `[initiators.git-workspace.config]` | `git_user_email` | `"taskflow-agent@localhost"` | 自动写入各任务仓库本地 `git config user.email` |
| `[modules.session-supervisor.config]` | `node_id` | `"node-01"` | 当前节点唯一 ID（需与 `heartbeat-reporter.config.node_id` 一致） |
| `[modules.session-supervisor.config]` | `control_url` | `"http://127.0.0.1:8080"` | 控制面 HTTP 地址 |
| `[modules.session-supervisor.config]` | `safepoint_interval_secs` | `10` | 定期安全点刷新周期（秒，代码下限保护为 `>= 2` 秒） |
| `[modules.session-supervisor.config]` | `max_local_retries` | `2` | 子进程非零退出时本机原地最大自动重试次数 |
| `[modules.session-supervisor.config]` | `gc_retain_secs` | `1800` | 任务 `FinalComplete` 后本地旧目录延迟回收时间（秒） |
| `[modules.heartbeat-reporter.config]` | `node_id` | `"node-01"` | 上报控制面的节点 ID |
| `[modules.heartbeat-reporter.config]` | `node_name` | `"Compute Node 01"` | 节点展示名称 |
| `[modules.heartbeat-reporter.config]` | `advertise_endpoint` | `"http://127.0.0.1:8081"` | 控制面回访本节点的 RPC 地址（跨机部署请填内网可达 IP/域名） |
| `[modules.heartbeat-reporter.config]` | `zone` | `"AZ-Compute-A"` | 节点所属可用区/分组标签 |
| `[modules.heartbeat-reporter.config]` | `capability_tags` | `["Process"]` | 节点能力标签数组（用于调度亲和匹配） |
| `[modules.heartbeat-reporter.config]` | `max_slots` | `8` | 节点最大并发任务槽位 |
| `[modules.heartbeat-reporter.config]` | `control_url` | `"http://127.0.0.1:8080"` | 控制面 HTTP 地址 |
| `[modules.heartbeat-reporter.config]` | `interval_secs` | `5` | 心跳上报间隔（秒） |
| `[modules.heartbeat-reporter.config]` | `auto_register` | `true` | 启动时自动调用 `/api/v1/nodes` 完成自注册 |
| `[modules.heartbeat-reporter.config]` | `workspace_root` | `"/var/lib/taskflow/workspaces"` | 用于采集所在分区磁盘总量与已用空间上报给控制面 |
| `[modules.agent-rpc.config]` | `listen_addr` | `"0.0.0.0:8081"` | Agent RPC 监听地址 |

### 3.3 关键环境变量

- **`RUST_LOG`**：控制日志级别，例如 `RUST_LOG=info,taskflow_control=debug,modorch=info`。
- **`TASKFLOW_GIT_TOKEN`**：控制面用于下发给 Agent 的 HTTP/HTTPS Git Bearer Token；Agent 会通过 `GIT_CONFIG_COUNT`/`GIT_CONFIG_KEY_0`/`GIT_CONFIG_VALUE_0` 环境变量透传给 `git`，不会暴露在命令行参数中。

---

## 4. Worker 任务接入规范

TaskFlow v1.1 通过 `sh -c "<exec_command>"` 在独立进程组（`process_group(0)`）中启动任务子进程，并自动将标准输出与标准错误追加重定向至工作区 `.taskflow/session.log`（彻底避免大输出管道阻塞）。

> **执行类型说明**：当前版本完整支持 `exec_type = "PROCESS"`；`CONTAINER` 执行类型会在校验阶段被显式拒绝并将任务保持/回退至 `PAUSED`（附带错误说明）。

### 4.1 注入给任务进程的环境变量

| 变量名 | 说明 |
| --- | --- |
| `TASKFLOW_TASK_ID` | 任务唯一 ID |
| `TASKFLOW_EPOCH` | 当前执行纪元号（从 `1` 开始随每次迁移递增） |
| `TASKFLOW_INSTANCE_TOKEN` | 当前实例令牌 |
| `TASKFLOW_STATE_FILE` | 权威状态文件绝对路径（`<workspace>/.taskflow/state.json`） |
| `TASKFLOW_PROGRESS_PCT` | 恢复/迁移启动时的上一权威进度百分比 |
| `TASKFLOW_SESSION_CURSOR` | 恢复/迁移启动时的上一权威会话游标 JSON |

### 4.2 状态刷盘与信号处理约定

1. **原子更新 `.taskflow/state.json`**：Worker 应先写入 `.taskflow/state.json.tmp` 再 `mv` 覆盖 `.taskflow/state.json`，避免控制点抓取半截 JSON。
2. **过程文件存放**：需跨节点延续的产物放在工作区普通路径或 `artifacts/` 目录下；`.taskflow/runtime.lock`、`target/`、`tmp_cache/`、`*.log` 会被自动加入 `.gitignore`。
3. **信号协同（强烈建议在长会话脚本中实现）**：
   - **`SIGUSR1`**：Agent 会在安全点巡检和 Quiesce 前检测进程 `/proc/{pid}/status` 的 `SigCgt` 位掩码，**仅当主进程显式捕获 `SIGUSR1` 时**才向主进程发送 `SIGUSR1` 通知其立即刷盘（因此未捕获 `SIGUSR1` 的普通命令不会被误杀）。
   - **`SIGTERM`**：用于暂停、迁出或节点停机；Worker 收到后应完成最后一次状态刷盘并 `exit 0`（5 秒内未退出将被发送 `SIGKILL` 清理整个进程组）。
4. **运行退出码语义**：
   - `exit 0`：Agent 自动以 `FINAL_COMPLETE` 提交，进度强制置为 `100%` 且控制面状态转入 `COMPLETED`。
   - 非 `0` 退出：Agent 按 `max_local_retries` 自动重试，重试耗尽后上报控制面将任务转入 `FAILED` 并记录 `last_error`。

示例脚本模板见：`scripts/demo-worker.sh`（独立验证包内）。

---

## 5. 使用说明与运维操作

### 5.1 Web 工作台四大模块

访问控制面根地址（默认 `http://127.0.0.1:8080/`，演示包 `http://127.0.0.1:19080/`）：

1. **监控总览**：查看纳管总任务、运行/空闲/迁移/待调度状态计数、可调度健康节点数与并发槽位占用、节点槽位与磁盘使用率图表、任务状态分布图，以及待维护/空闲挂起任务快捷迁移提示。
2. **任务管理**：支持按关键字、状态、优先级、节点筛选与表格/看板双视图切换；可一键创建任务，以及在列表中直接触发 **暂停 / 恢复 / 重试 / 迁移 / 删除**，并点击 **检查点** 查看快照历史。
3. **节点与迁移**：查看待调度任务池及各计算节点的在线状态、槽位与 CPU/内存/磁盘水位，支持修改节点状态（`在线` / `排空中` / `已下线`），或直接拖拽任务卡片到目标节点发起跨节点迁移。
4. **迁移记录**：审计每笔派发与迁移工单的类型、模式、轮次跃迁、执行状态、耗时及前后提交 SHA，并支持导出 JSON / CSV。

### 5.2 常用 REST API 操作示例

以下示例以 `CTRL=http://127.0.0.1:8080` 为例（如本机存在 `HTTP_PROXY` 环境变量，本地调用请加 `--noproxy '*'`）：

```bash
CTRL=http://127.0.0.1:8080

# 1. 健康检查与集群总览
curl --noproxy '*' -s "${CTRL}/healthz"
curl --noproxy '*' -s "${CTRL}/api/v1/overview"

# 2. 查看节点列表与槽位占用
curl --noproxy '*' -s "${CTRL}/api/v1/nodes"

# 3. 幂等创建并派发任务到指定节点（重复携带同一 X-Request-Id 返回同一 task_id）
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

# 4. 暂停任务（需匹配当前乐观锁 version，可选传 expected_version）
curl --noproxy '*' -s -X POST "${CTRL}/api/v1/tasks/TSK-DEMO-001/actions" \
  -H "Content-Type: application/json" \
  -d '{"action":"PAUSE","expected_version":2,"reason":"manual pause"}'

# 5. 触发跨节点迁移（mode 可选: LIVE_CHECKPOINT | WARM_PAUSE | COLD_RESTART | UNBIND）
curl --noproxy '*' -s -X POST "${CTRL}/api/v1/tasks/TSK-DEMO-001/migrate" \
  -H "Content-Type: application/json" \
  -d '{
    "target_node_id": "node-02",
    "mode": "LIVE_CHECKPOINT",
    "operator": "admin",
    "reason": "rebalance",
    "force_takeover": false
  }'

# 6. 节点置为 DRAINING（禁止新派发与迁入）或 OFFLINE（先优雅冻结运行中任务再暂停）
curl --noproxy '*' -s -X PATCH "${CTRL}/api/v1/nodes/node-01" \
  -H "Content-Type: application/json" \
  -d '{"admin_status":"DRAINING"}'
```

---

## 6. 数据备份与常见故障排查

### 6.1 数据备份与迁移

- **控制面元数据**：SQLite 使用 WAL 模式（`taskflow.db`、`taskflow.db-wal`、`taskflow.db-shm`），建议停机后备份或在运行期使用 `sqlite3 data/taskflow.db ".backup '/backup/taskflow.db'"` 做一致性热备。
- **任务运行现场**：权威运行现场全部保存在中心 Git 仓库各 `refs/heads/task/{task_id}/epoch-{epoch}` 分支上，只需定时备份中心 Git 仓库即可实现跨节点重建与 `COLD_RESTART`。

### 6.2 常见故障排查

| 现象 / 错误 | 常见原因 | 处理建议 |
| --- | --- | --- |
| `Address already in use (os error 98)` | 控制面或 Agent 监听端口已被占用 | 修改 `control.toml` / `agent.toml` 的 `listen_addr`（独立验证包默认已改为 `19080-19082`） |
| `curl` 访问 `127.0.0.1` 超时或返回 502 | 终端中存在 `HTTP_PROXY` / `http_proxy` 环境变量 | 调用时使用 `curl --noproxy '*'` 或先 `unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY`（Rust 内部客户端已内置 `.no_proxy()`） |
| `409 Conflict`（乐观锁版本不匹配） | 在执行 `PAUSE` / 状态刷新期间 `work_tasks.version` 已由 Agent 安全点提交推进 | 重新 `GET /api/v1/tasks/{id}` 读取最新 `version` 后再发起 `RESUME` 或操作 |
| `409 ERR_EPOCH_FENCED` | 旧实例携带已过期 `epoch` 或 `instance_token` 提交状态 | 属纪元防脑裂预期行为，Agent 将自动根据控制面下发的 `fencing_kill_list` 清理旧进程 |
| `ERR_GIT_SYNC_FAILED` | Git 仓库路径不可达、凭证缺失或分支不存在 | 检查 `git_repo_url`、`git_base_ref`、`TASKFLOW_GIT_TOKEN`；若日志包含 `session.log` 线索可在工作区 `.taskflow/session.log` 排查命令标准输出 |
| 任务失败且 `last_error` 含磁盘配额提示 | 工作区体积超过创建任务时指定的 `disk_quota_mb` | 清理不必要中间产物并提高任务 `disk_quota_mb`，或执行 `RETRY` |
| Windows PowerShell 报错 `PSSecurityException`（在此系统上禁止运行脚本） | Windows 默认脚本执行策略为 `Restricted`，或下载的压缩包带来源锁定标记 | 使用 `powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start-cluster.ps1`，或执行 `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` 与 `Get-ChildItem .\scripts -Filter *.ps1 \| Unblock-File` |
| Windows 任务启动报 `git` 找不到或 shell 命令失败 | 未安装 Git for Windows 或任务命令使用了 Linux shell 语法 | 安装 Git for Windows 并确认在 `PATH` 中；Windows 节点任务通过 `cmd /C` 执行，运行 `.ps1` 脚本请填写 `powershell -NoProfile -ExecutionPolicy Bypass -File ...` |

---

## 7. 在线版本更新与多托管模式（v1.3）

TaskFlow v1.3 起内置**控制面代理拉取、SHA256 校验与多托管安全重启**能力，集成在 Web 工作台 **「节点与迁移」** 顶部状态条与各节点卡片中，同时保留 `taskflow-control` 与 `taskflow-agent` 两条独立升级链路。

### 7.1 核心安全约束

1. **单一外网出口**：仅 `taskflow-control` 查询 GitHub Releases（`muidea/task-flow`）并将校准后的发布包缓存至本地目录，各 Worker Agent 通过内网 `/internal/v1/updates/packages/{version}/{platform}/{role}` 从 Control 拉取安装包。
2. **节点空闲 / 排空门禁**：无论页面触发还是直接调用 `POST /api/v1/updates/nodes/{node_id}/apply`，Control 与 Agent 均执行双重校验；若节点仍有托管任务（`hosted_task_count > 0`），直接返回 `409 ERR_NODE_BUSY`，需先将节点置为 `DRAINING` 并迁出或等待任务结束后再升级。
3. **Control SQLite 自动备份**：`taskflow-control` 在替换二进制前自动执行 `VACUUM INTO` 生成一致性数据库快照；集群存在活跃迁移订单时禁止触发 Control 升级。
4. **排空加锁与自动上线**：空闲节点进入升级流程后 Control 自动置为 `DRAINING` 防新任务落入，新版本 Agent 携带新 `agent_version` 心跳上线后自动恢复为 `ONLINE` 并回填 `update_jobs` 审计工单；若新版本启动自检失败，启动器自动回退至备份二进制。

### 7.2 Control 在线升级配置（`control.toml`）

```toml
[modules.control-http.config.update]
enabled = true
github_repo = "muidea/task-flow"
github_api_base = "https://api.github.com"
check_interval_secs = 21600
include_prereleases = false
cache_dir = "./data/updates/cache"
backup_dir = "./data/backups"
state_dir = "./data/updates"
# 可选：外网访问 GitHub 的代理（Control <-> Agent 内网请求保持 no_proxy）
# update_http_proxy = "http://127.0.0.1:7890"
# control_advertise_url = "http://10.0.1.10:8080"
```

- 如需提高 GitHub API 限额或访问受限仓库，可在 Control 进程环境变量中配置 `TASKFLOW_GITHUB_TOKEN`。

### 7.3 三种托管运行模式部署与重启策略

| 托管模式 | 启动方式 / 安装脚本参数 | 升级后重启机制 |
| --- | --- | --- |
| **Linux systemd** | 使用 `./scripts/install-agent.sh --systemd`（自动写入 `--hosting-mode systemd`），或 systemd Unit 中传 `--hosting-mode systemd` | 新二进制落盘后应用优雅停机并以 code 0 退出，由 systemd `Restart=always` 自动拉起新版本 |
| **Windows Service（SCM）** | Control：`.\scripts\windows\install-control.ps1 -AsService`；Agent：`.\scripts\windows\install-agent.ps1 -ControlUrl http://<IP>:8080 -AsService` | 程序后台拉起 `--complete-update --mode win-service`  watchdog，当前进程停止后由 watchdog 替换被锁定的 `.exe` 并调用 SCM 启动服务 + `/healthz` 失败回滚 |
| **Linux / Windows 手动启动** | 直接运行二进制或 `start-control.*` / `start-agent.*`（默认 `--hosting-mode auto`） | Linux 在优雅停机释放监听端口后通过 `CommandExt::exec` 原地替换进程映像；Windows 通过 `--complete-update --mode manual` watchdog 等待原 PID 退出、替换 `.exe` 后重新拉起并校验 `/healthz` |
