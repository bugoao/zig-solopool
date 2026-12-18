# 测试指南

Zig SoloPool 使用原生 Zig 单元测试和独立 Python 协议测试。集成测试启动真实 Bitcoin Core regtest，创建隔离的数据目录和随机回环端口，不使用已有节点的钱包或链数据。

## 环境与完整检查

需要 Python 3.10+；CI 使用 Python 3.13。下文 `python` 表示该版本的解释器，Linux 上可使用 `python3`。

在仓库根目录依次执行本地验证。

```sh
python scripts/ci.py --stage install
python scripts/ci.py --stage build
python scripts/ci.py --stage protocol
python scripts/ci.py --stage fanout
python scripts/ci.py --stage collect
```

安装器支持 Windows / Linux x86_64，校验 [Zig 工具链](toolchain.json) 和 [Core 工具链](ci-toolchains.json) 中固定的官方归档 SHA256。下载及解压文件保存在 `tools/`。

| 阶段 | 检查内容 |
| --- | --- |
| `build` | 报告收集器、格式、Zig 单测、Debug、ReleaseFast、Linux musl 交叉构建 |
| `protocol` | 配置转换、反代认证、日志、旧状态恢复、RPC 就绪竞态、512 连接 I/O、真实 Core 基础回归、P2P 管理和 IPv6、重连负载、掩码、扩展矩阵及 10,001 笔交易出块 |
| `container` | 仅 Linux：Compose、镜像、非 root 运行、实际 Stratum 出块、健康检查、Docker SIGTERM 及挂载状态恢复 |
| `fanout` | 16 个正常矿工、4 个慢连接、30 秒压力及恢复 |
| `collect` | 收集允许的结果和执行日志，排除配置、钱包和运行数据 |

长压力使用：

```sh
python scripts/ci.py --stage fanout --full
```

该模式使用 64 个正常矿工、8 个慢连接和 120 秒负载。报告分别记录 share RTT、从触发到 HTTP 观测到模板应用的耗时、以及所有正常矿工收到通知的耗时。通知计时包含客户端约 200 毫秒的请求及读取节奏。Windows 测试进程请求 1 毫秒计时周期，报告记录是否生效，退出时恢复。压测结果适用于所记录的硬件、计时与网络条件。

## 单元测试

PowerShell：

```powershell
$zig = ./scripts/bootstrap.ps1 -VerifyOnly
& $zig fmt --check src build.zig
& $zig build test --summary all
```

Linux 在安装器执行后使用 `tools/latest/zig-x86_64-linux-0.17.1/zig`，或使用 PATH 中的同版本 `zig`。单测覆盖 Bitcoin 编码、地址、目标、作业 ownership、难度、版本协商、节点状态、传输及就绪状态等逻辑。

## 定向协议测试

先完成 `build` 阶段。PowerShell 中显式选择已构建的矿池与隔离 Core 程序：

```powershell
$pool = (Resolve-Path zig-out/release-fast/bin/zig-solopool.exe).Path
$core = 'C:\Program Files\Bitcoin\daemon\bitcoind.exe'
python tests/proxy_auth.py --pool $pool --bitcoind $core
python tests/rpc_readiness.py --pool $pool --bitcoind $core
python tests/stratum_recovery.py --pool $pool --bitcoind $core
python tests/submit_recovery.py --pool $pool --bitcoind $core
python tests/regtest.py --pool $pool --bitcoind $core
python tests/p2p_management.py --pool $pool --bitcoind $core
python tests/p2p_matrix.py --pool $pool --bitcoind $core
python tests/p2p_load.py --pool $pool --bitcoind $core
python tests/mask_matrix.py --pool $pool --bitcoind $core
python tests/extended.py --pool $pool --bitcoind $core
python tests/large_mempool.py --pool $pool --bitcoind $core
python tests/config_conversion.py --pool $pool
```

Linux 使用相同参数，将程序路径去掉 `.exe`。例如：

```sh
pool="$PWD/zig-out/release-fast/bin/zig-solopool"
core="$PWD/tools/ci/bitcoin-31.1/bin/bitcoind"
python3 tests/proxy_auth.py --pool "$pool" --bitcoind "$core"
python3 tests/rpc_readiness.py --pool "$pool" --bitcoind "$core"
```

| 测试 | 主要覆盖 |
| --- | --- |
| `proxy_auth.py` | 反代保留 Host、`$host` 去端口、无 Origin 配置时自动兼容 Host 改写、页面令牌隔离、显式 Origin 限制、HTTPS cookie、UUID、CSRF 和登录限流 |
| `log_output.py` | 实际进程日志级别、单行转义、隐私字段、P2P 持续离线单次告警及恢复摘要 |
| `state_compat.py` | 旧版统计及待提交文件中的 worker 标签仍可读取，候选真实接收且不重复计数，公开接口不回退泄露用户名 |
| `rpc_readiness.py` | 分别扣留 Longpoll / 普通 GBT 成功响应，验证旧响应不能覆盖故障、延长宽限期或恢复作业；新请求能够恢复 |
| `cross_pool_failover.py` | Zig 和 Miningcore 轮流作为主池。每轮挂起主池 RPC，四个 Stratum 客户端收到断线后连到备用池、授权并提交 share，主池恢复后重新订阅、授权、接收权威 clean job 并再次提交 share |
| `stratum_recovery.py` | 难度调整仅影响当前连接、连续缓存轮换、旧任务与重复 share 拒绝、轮换后真实出块及小队列背压 |
| `submit_recovery.py` | 成功回执后立即强杀并重启、在途容量、降低容量后排空、临时文件、异常 RPC、磁盘与 Core 同时故障、首次重试更新失败后的恢复、回执前存储恢复及损坏文件隔离。进程强杀覆盖进程崩溃，物理断电需要在部署环境单独验证 |
| `stratum_io.py` | 默认 512 个真实矿机连接、唯一 en1、分片/粘包、首尾矿机提交、线程数不随连接数线性增加及资源回收；记录进程 RSS 样本 |
| `regtest.py` | Stratum、BIP310、VarDiff、SegWit、固定收款、真实区块接收、P2P/ZMQ、重组、RPC 中断及重启恢复。同父块全模板以 `clean_jobs=false` 接管后，核对原快作业在 15 秒后仍可提交 share 和真实区块 |
| `p2p_matrix.py` | IPv4/IPv6、畸形帧、握手故障、addr/addrv2、发现、晋升、黑名单及持久化边界 |
| `p2p_management.py` | 分页与概览、增量导入及分类计数、黑名单单条解除、并发设置、取消扫描、无效批次回滚和五次 TCP 探测 |
| `p2p_load.py` | 4 个重复重连节点和 4 个并行管理客户端，记录刷新延迟、INFO 生命周期行数和状态文件改写次数。传入 `--baseline` 可顺序对照原二进制 |
| `p2p_blacklist_perf.py` | 4,096 个候选与 4,096 / 10,914 / 65,536 条黑名单，测量设置保存的进程 CPU 时间；传入 `--baseline` 对照原程序，五次中位数须至少降低 80%，同时验证状态内容不变 |
| `mask_matrix.py` | 65,536 种 mask、561 个位数边界、required bits 切换、历史分配与真实区块接收 |
| `extended.py` | 64 组 extranonce 长度、ZMTP 异常/分片/恢复及系统停止事件 |
| `fanout.py` | 慢连接隔离、正常矿工持续收取作业与 share 进度、压力后区块接收和最终统计 |
| `large_mempool.py` | 10,001 笔独立 SegWit 交易经 Core GBT、Stratum、持久提交进入同一活跃链区块，并核对最终统计及提交队列 |
| `config_conversion.py` | JSON / dotenv、类型与边界、认证与收款、原生校验、输出保护及错误信息 |
| `ci_support.py` | 报告白名单与私有配置、钱包、运行状态排除 |
| `docker_runtime.py` | 非 root 镜像中的实际 Core 出块、健康检查、活跃矿机关闭、SIGTERM 最终保存与同一容器重启恢复 |

`extended.py --extranonce-only`、`--zmtp-only` 和 `--shutdown-only` 可分别复验对应阶段，三个选择互斥。系统停止测试按运行平台发送真实控制事件。P2P 矩阵需要回环 IPv6 支持，不会把缺少 IPv6 的场景记为通过。

Linux 上在 `build` 后运行 `python scripts/ci.py --stage container`。该阶段需要可用的 Docker daemon，使用隔离的 regtest 节点、随机端口和一次性容器；不把镜像构建或 `--version` 成功当作矿池已经运行通过。

黑名单性能对照使用相同优化模式和 CPU 目标构建的旧、新程序，测量时避免同时运行其他构建或压测：

```powershell
python tests/p2p_blacklist_perf.py --pool $pool --baseline zig-out/baseline/bin/zig-solopool.exe --bitcoind $core
```

该测试在 Windows 和 Linux 读取矿池进程的用户态及内核态 CPU 累计时间；隔离 Core 保持模板稳定，关闭 P2P 外连，避免将节点网络延迟计入热点计算。

`stratum_io.py --miners 1024` 可扩大接入规模，Windows 与 Linux 分别读取真实进程线程数及 RSS。`--baseline --pool <旧程序>` 仅用于记录旧版对照，跳过固定线程数断言；对照报告必须保留该标记与二进制 SHA256。Windows 实测结果不能代替 Linux/Docker 的运行时测试。

## 双池切换与恢复

在两个相邻的仓库分别构建 Zig ReleaseFast 和 Miningcore Release。以下命令在 Zig 仓库根目录运行。

```powershell
python tests/cross_pool_failover.py --pool zig-out/release-fast/bin/zig-solopool.exe --miningcore ../miningcore-btc-solo/build/MiningcoreBtcSolo.exe --bitcoind 'C:/Program Files/Bitcoin/daemon/bitcoind.exe'
```

脚本为两个矿池启动独立的 regtest Core，使用随机回环端口及 4 秒测试宽限期。加 `--default-grace` 会使用两池各自默认的 30 秒宽限期，并额外验证 RPC 在宽限期内恢复时，原连接仍能提交 share、接收同链尖的新 clean job 并继续提交。

每轮只挂起主池的模板和链尖 RPC，并验证主池返回 HTTP 503、关闭现有连接、拒绝新连接，以及备用池持续接受 share。客户端在 TCP 断开后切换，在主池恢复就绪后回切。脚本将每个客户端的断线、收到备用池作业和回主池收到 clean job 的时间写入 `artifacts/cross-pool-failover-latest.json`。时间从该轮挂起 RPC 起算，报告也记录 RPC 放行到收到 clean job 的耗时。实体矿机的切换和回切时机由其固件决定。

## 页面与持续运行


独立启动交互实例：

```powershell
python tests/dev_server.py --pool $pool --bitcoind $core --api-port 7152
```

工具打印页面地址和管理 UUID，实例元数据位于 `artifacts/dev-latest.json`。默认运行两小时；也可用 `--duration` 指定时长。

可选浏览器检查需要 Node.js、`playwright-core` 和 Chrome/Chromium：

```sh
node tests/browser.cjs
python tests/soak.py --seconds 120
```

浏览器脚本读取上述实例元数据，检查桌面/手机布局、动态错误恢复和管理登录。通过 `SOLOPOOL_PLAYWRIGHT_MODULE` 指定已安装的 Playwright 模块，通过 `SOLOPOOL_BROWSER` 指定浏览器程序。依赖目录和生成截图保留在本地。

## 结果与验收

每次协议测试在 `artifacts/` 下建立独立目录，保存 `result.json`，并更新对应的 `*-latest.json`。同一目录还可能包含配置、钱包或运行数据；自动收集器只复制允许的结果与执行日志到 `artifacts/ci-evidence/`，同时生成清单。

检查 `status`、测试项、程序 SHA256（报告提供时）和参数，确认报告对应待验证的二进制。失败结果保留用于定位，不修改为通过或用其他版本的成功报告替代。测试产物不提交到 Git。

[GitHub Actions](../.github/workflows/README.md) 只提供手动编译与镜像发布。请在本地分别记录跨平台回归、容器启动和部署验收结果，部署前按[上线检查](../deploy/README.md#上线检查)验证目标环境。
