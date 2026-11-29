# Zig SoloPool

使用 Zig 构建的 Bitcoin Stratum V1 独挖矿池，连接自己的 Bitcoin Core 节点，为矿机提供作业、share 校验、区块提交、运行统计和节点管理。

**所有区块奖励支付到配置中的固定 Bitcoin 地址。** 矿机用户名仅用于区分 worker，不参与收款地址选择或收益分账。

## 功能

- Stratum V1、BIP310 version rolling、独立 extranonce 分配与 VarDiff。
- 共享非阻塞 Stratum 事件循环，Linux 使用 epoll，Windows 使用 AFD Poll；接收缓冲按需增长。
- 基于 Longpoll 的事件驱动作业更新，无周期性 GBT 轮询。
- P2P `headers` / `cmpctblock` 快速作业，以及 Bitcoin Core 权威模板接管。
- 原生 ZMTP/SUB 区块通知，无 libzmq 运行依赖。
- 候选区块持久化、失败重试、统计恢复和正常关闭。
- Web 控制台、P2P 新区块动态和 UUID 认证的节点管理。
- Windows / Linux 回归工作流，使用真实 Bitcoin Core regtest 验证区块接收与故障恢复。

矿池程序仅依赖 Zig 标准库。Python 用于安装工具链、配置转换和测试，不是生产程序的运行依赖。

## 环境要求

| 组件 | 要求 |
| --- | --- |
| Zig | 0.17.1；下载地址和 SHA256 见 [工具链清单](docs/toolchain.json) |
| Bitcoin Core | 已启用 RPC、完成同步，并与矿池配置使用相同网络；CI 使用 31.1 |
| Python | 使用安装器、转换工具或测试时需要 Python 3.10+；CI 使用 3.13 |
| 网络 | 矿池可访问 Core RPC；启用 P2P 或 ZMQ 时还需对应连接 |

CI 覆盖 Windows x64 和 Linux x86_64；配置支持 `mainnet`、`testnet`、`regtest`。其他架构需要自行构建并完成部署验证。

## 快速开始

以下命令均在仓库根目录执行。

### Windows / PowerShell

```powershell
$zig = ./scripts/bootstrap.ps1
& $zig build test
& $zig build -Doptimize=fast
Copy-Item config.example.json config.local.json
```

### Linux x86_64

安装器会下载并校验固定版本的 Zig 和 Bitcoin Core，文件保存在 `tools/`：

```sh
python3 scripts/ci.py --stage install
./tools/latest/zig-x86_64-linux-0.17.1/zig build test
./tools/latest/zig-x86_64-linux-0.17.1/zig build -Doptimize=fast
cp config.example.json config.local.json
```

已安装 Zig 0.17.1 时，可直接使用 `zig build`。优化选项为 `debug`、`safe`、`fast`、`small`。

### 配置并启动

编辑 `config.local.json`，至少填写：

1. `bitcoind.rpc_url` 与 Core RPC 认证信息，或设置 `rpc_cookie_file`。
2. `coinbase.address`：所选网络的固定收款地址。
3. `stratum.listen_addr`：需要接受局域网矿机时，改为可达的监听地址。

先检查配置，再启动服务：

```powershell
# Windows
& ./zig-out/bin/zig-solopool.exe --config config.local.json --check-config
& ./zig-out/bin/zig-solopool.exe --config config.local.json
```

```sh
# Linux
./zig-out/bin/zig-solopool --config config.local.json --check-config
./zig-out/bin/zig-solopool --config config.local.json
```

`--check-config` 检查配置结构与参数，不连接 Core。实际启动还会检查节点网络、创世块和同步状态。

默认 Stratum 为 `127.0.0.1:3333`，Web 控制台为 `http://127.0.0.1:7152/`。矿机使用配置的 Stratum 地址连接，用户名填写 worker 名称。Web 页面通过运行中的 HTTP 服务访问。

## 运行与管理

| 入口 | 用途 |
| --- | --- |
| `/` | Web 控制台 |
| `/healthz` | 进程存活检查 |
| `/readyz` | 就绪检查；未就绪时返回 HTTP 503 |
| `/api/stats` | 当前作业、连接、share、区块和运行统计 |
| `/api/workers`、`/api/shares`、`/api/blocks` | 矿工、share 和区块查询 |
| `/api/p2p/activity` | 新区块播报与来源标识 |
| `/p2p-fast-peers` | P2P 管理登录；需要配置管理 UUID |

公开新区块动态显示公网数字 IP 端点，域名和非公网地址显示匿名 Peer ID。登录后可查看完整节点地址、连接与探测详情、候选和黑名单。节点修改使用会话及 CSRF 令牌。有关地址公开范围、配置和接入方式，请见[配置指南](docs/CONFIGURATION.md)。

矿工、share 和区块列表使用 `userAgent` 与 `extranonce1` 标识连接，不公开矿机用户名或内部会话编号。历史记录缺少这些身份字段时显示未知身份，不回退显示旧用户名。

`runtime.data_dir` 保存统计、节点状态及待提交区块。升级和备份时保留完整目录。正常停止使用 Ctrl+C、Windows Ctrl+Break 或 POSIX 服务停止信号；后台线程退出后保存最终统计。

CLI 支持 `--config PATH`、`--check-config`、`--version`，以及在指定秒数后进入正常关闭流程的 `--run-for SECONDS`。

## 文档

| 文档 | 内容 |
| --- | --- |
| [配置指南](docs/CONFIGURATION.md) | RPC、收款、Stratum、VarDiff、P2P、存储和配置转换 |
| [架构设计](docs/ARCHITECTURE.md) | 作业生命周期、share 热路径、故障恢复和模块职责 |
| [部署与运维](deploy/README.md) | Linux 二进制、systemd、Docker Compose、备份与升级 |
| [HTTPS 与反向代理](deploy/REVERSE-PROXY.md) | 外部 Origin、代理 Host、管理登录和 cookie |
| [Umbrel 主网部署](deploy/UMBREL-MAINNET.md) | 容器网络、配置、镜像选择和上线检查 |
| [测试指南](docs/VALIDATION.md) | 单元测试、真实 Core 回归、故障矩阵和压力测试 |
| [CI 工作流](.github/workflows/README.md) | 构建、跨平台回归、镜像发布及测试报告 |

## 开发与贡献

提交前运行格式检查、单元测试及受影响的协议回归。测试使用隔离的 regtest 数据目录和随机回环端口，具体命令见[测试指南](docs/VALIDATION.md)。提交内容应限于源码、测试、公开配置示例和文档；私有配置、运行数据及生成文件保留在本地。

许可证：[GPL-3.0-only](LICENSE)。
