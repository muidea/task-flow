# TaskFlow (v1.1)

TaskFlow 是一个**统一任务进展管理与跨计算节点调度迁移平台**，用于在多台计算节点之间集中管理长耗时任务，并支持任务在运行过程中暂停、恢复与平滑迁往其他节点继续执行。

## 核心功能

- **任务全生命周期管理**：统一跟踪任务从创建、运行、暂停、完成到异常阻断的状态与实时进度，支持一键启动、暂停、恢复与重试。
- **多节点资源可视化**：实时查看各计算节点的在线状态、并发槽位占用与磁盘余量，并提前对维护节点做下线隔离。
- **跨节点平滑迁移**：支持不停服直接迁移或先暂停再迁移；任务的代码与运行现场通过 Git 自动同步，在目标节点接力续跑。
- **开箱即用 Web 控制台**：控制台已直接内置在服务端程序中，无需额外部署前端环境，离线内网也可直接使用。

## 快速开始

### 方式一：使用预编译部署包运行（推荐）

从 Releases 下载对应平台压缩包并解压（需预先安装 Git）：

#### Windows (PowerShell)

```powershell
Expand-Archive -Path .\taskflow-<version>-windows-x86_64.zip -DestinationPath .\taskflow-win
cd .\taskflow-win\taskflow

# 启动本地 1 控制端 + 2 节点演示集群（使用 -ExecutionPolicy Bypass 避免默认脚本策略拦截）
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start-cluster.ps1

# 停止集群
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\stop-cluster.ps1
```

#### Linux

```bash
# 如从源码本地生成 Linux 验证包可先运行：./scripts/build-verify-bundle.sh
tar -xzf taskflow-<version>-linux-x86_64.tar.gz
cd taskflow-<version>-linux-x86_64

./scripts/start-cluster.sh   # 启动演示集群
./scripts/smoke-verify.sh    # 运行自动化功能体验检查
./scripts/stop-cluster.sh    # 停止集群
```

启动后在浏览器打开 `http://127.0.0.1:19080/` 即可使用管理工作台。

### 方式二：从源码直接启动

```bash
# 终端 1：启动控制端（默认地址 http://127.0.0.1:8080/）
cargo run --release --bin taskflow-control -- --config config/control.toml

# 终端 2：启动计算节点代理
cargo run --release --bin taskflow-agent -- --config config/agent.toml
```

如需验证源码全部单元测试与集成测试，可运行：

```bash
cargo test --workspace
```

## 相关文档

- [使用与部署指南](docs/DEPLOYMENT.md)（包含 Windows / Linux 部署、多机配置参数、任务接入规范与故障排查）
- [系统详细设计说明书](docs/taskflow_system_design.md)（包含系统架构、状态机与协议细节）
