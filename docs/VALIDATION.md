# 验证记录

环境：Windows x64、Zig 0.17.1、Python 3.10.11、真实 Bitcoin Core v31.1.0（`C:\Program Files\Bitcoin\daemon\bitcoind.exe`）。每次回归创建独立 datadir 和随机本机端口。

## 单测和构建

- `zig build test --summary all`：25 项通过，包含原 17 项及 4 项 peer、2 项 ZMTP、1 项 mask 穷举和 1 项定时 IO 取消完成竞态。
- `zig build` 和 `zig build -Doptimize=fast -p zig-out/release-fast` 均通过。
- 当前 Windows fast 二进制 SHA256：`6e3e114bc810541299db5614b7595ef1721161f7429f6c06b001361eeeb92e6a`。
- `zig build -Dtarget=x86_64-linux-musl -Doptimize=fast -p zig-out/linux` 通过；Linux ELF SHA256：`c806d5d80f7f1d56705d1bbe06fa7db9c2cbffee1034998e12769253be4889a4`。仅交叉编译，未在 Linux 执行。
- 配置示例填入合法固定地址后，`--check-config` 通过。格式检查、Python 编译检查、UTF-8 检查通过。

## 真实 Core 回归基线

当前 27 项完整回归已通过：`artifacts/regtest-20261129-061932-cbb72e/result.json`，耗时 122.282 秒。该轮使用 CI 安装器下载并校验的 `tools/ci/bitcoin-31.1/bin/bitcoind.exe`。覆盖：

- 独立 Python Stratum 矿工、BIP310、extranonce/权限/ntime/hex/长度/版本位、duplicate/stale/low difficulty。
- 空块和含多笔真实 SegWit 交易的区块由 Core 接收；独立检查固定收款、手续费、witness reserved value 与 commitment。
- 真实 P2P 握手与新区块动态、headers/cmpctblock 快速作业、无效 PoW/截断消息拒绝、fast 超时和权威 GBT 接管。
- 真实 ZMTP hashblock、真实 longpoll mempool 更新、reorg 回滚/恢复、RPC 宽限和连接恢复。
- 提交中断后持久化，进程重启后恢复 `.json` / `.json.tmp`、统计历史和节点设置，旧管理会话失效。
- 空闲窗口内新增普通 GBT 请求数为 0。
- 无新 GBT 时仍执行 VarDiff/suggest_difficulty 的新作业分配、静默下调；旧作业按旧 target 接受并计权，跨新作业的相同 hash 被拒绝为 duplicate。

基础回归的单连接请求/响应采样保存在对应 result.json；它不含矿工求解时间，不代表多矿机容量或相对性能提升。

## 长度矩阵、ZMTP 与 OS 停止

- `artifacts/extended-20261129-054130-060552/result.json`：10 项通过，124.515 秒。64 组 extranonce1/2 长度组合（各 1–8 字节），传统与 BIP310 共 128 个连接；核对唯一 extranonce、正常 share、重复拒绝、错误长度和最终计数。
- 同一扩展结果包含 7 类 ZMTP 拒绝：错误 greeting、错误 Socket-Type、超长帧、帧分片超时、多帧消息超时、topic/body 长度不匹配及错误 sequence；故障后分片 hashblock/真实 Core rawblock、未知主题和空/非空 PING 上下文正常恢复。
- 隔离测试每批 4 组结束后生成一个 regtest 区块释放 Core 中残留的 longpoll，并等待旧请求结束。此前连续启动 16 个短实例耗尽 Core RPC 线程的失败轮保留；该测试清理不改变生产程序的事件驱动、无周期 GBT 行为。
- `artifacts/shutdown-20261129-054815-bb72ff/result.json`：2 项通过，6.515 秒。Windows 隐藏控制台向矿池子进程组发送真实 CTRL_BREAK。
- 最终保存用例关闭定时统计保存，在矿工/P2P/ZMQ 活跃时停止，检查矿工 socket 关闭、进程正常退出、此前不存在的 `stats.json` 最终包含已接收区块；该次停止耗时 0.484 秒。
- 在途提交用例暂停 submit RPC，停止后检查候选持久化和最终未确认统计；释放 RPC、重启后接收候选，清空 pending 且只计数一次。
- 加强用例首次因测试错误读取顶层 `blocksAccepted` 失败，修复为 `totals.blocks_accepted`，并清除重启时遗留的停止标记；结果保留在 `artifacts/extended-20261129-054501-69fbe5/result.json`。修复后仅重跑停止专项，未把该失败轮计为全通过。

## 转换工具与部署状态

- `artifacts/config-conversion-20261129-054314-f8478c.json`：14 项通过。覆盖嵌套 JSON、环境变量式 JSON、`.env`、小数难度、数组/布尔类型、别名/端口优先级、重复键、无效数字、固定地址/认证缺失、原生验证失败不落盘、既有输出不覆盖以及错误日志不回显参数值。
- 转换工具不迁移 SQLite、旧节点/统计/候选状态；`DATABASE_PATH` 仅提取目录并报告复核。Linux 真实权限和旧状态格式迁移不在本次通过范围。
- `artifacts/deployment-20261129-054649-14b903.json`：PyYAML 解析 Compose、严格 INI 解析服务文件、构建路径及 ELF64 x86_64 无动态解释器检查通过。安装和运行步骤见 `deploy/README.md`。
- 本机无 Docker CLI/daemon 和可用 WSL/Linux 运行环境。Docker 镜像构建、Compose 原生校验/启停、systemd-analyze/服务运行及 POSIX SIGINT/SIGTERM/SIGHUP 均未执行；Windows Ctrl+C/关闭窗口等事件也未作为实测通过项。不可将静态检查或交叉编译计为部署验收通过。

## 本轮 P2P、mask、fanout 与 CI

- P2P/IPv6 共 49 个不同场景，分批证据：`p2p-matrix-20261129-055525-47998f`（25 项）、`p2p-complement-20261129-055805-29fcfa`（19 项）和 `p2p-persistence-20261129-055719-1c8022`（6 项，门禁检查重复一次），均在 `artifacts/` 下保留 result.json。IPv6 直连真实 Core 握手/出块，12 类故障及 6 类畸形发现消息各覆盖两种传输，另含晋升、离线快照失活、候选耗尽、重选和持久失败边界。
- mask 原生单测穷举 65,536 × 33 个 min-bit-count 组合；真实协商 66,097 次通过证据为 `artifacts/mask-matrix-20261129-060201-f9b674/result.json` 首项，该轮后续用例受到 VarDiff 干扰，整轮 failed 状态保留。固定测试 burst 后，22 个矿工、19 次 required 切换及真实 Core 接收在 `artifacts/mask-transitions-20261129-060249-2e5a1b/result.json` 两项通过。没有穷举 mask/required 的 2^32 笛卡尔积。
- 完整 fanout：`artifacts/fanout-20261129-061654-feb393/result.json`，64 个正常矿工、8 个不读取连接、120 秒负载，37,244 个有效非区块 share、0 stale、1,126 个观测作业、8 个慢连接隔离、保留作业峰值 65；压力后 Core 接收区块且最终统计精确。4 个慢连接仅不读取，另 4 个使用有界超长 ID 错误响应制造背压。
- 受压阶段 share RTT p50/p95/p99 为 1.588/3.501/4.390 ms；全部正常矿工读到通知的 p95 为 268.655 ms，包含客户端 200 ms 读取节奏。RSS 采样 18.13–55.80 MB，非长期无泄漏或多主机容量证明。
- 压力发现并修复 Windows 反复取消 receive 的丢字节风险，失败轮保留。改为 AFD poll 就绪等待后受保护读取；修复后 27 项基础回归、`artifacts/zmtp-20261129-062013-393949/result.json`（8 项）和 `artifacts/shutdown-20261129-062107-3def3a/result.json`（2 项）通过。
- 工作流 `.github/workflows/regtest.yml` 通过 actionlint 1.7.12；Windows 下载/校验入口、收集器测试和 CI 入口的 16+4、30 秒 fanout 实跑通过。首次托管 Ubuntu real-core 运行发现 Zig 0.17.1 POSIX `connect` timeout 后端 panic，已移除该后端不支持的 timeout 参数并新增 loopback 回归测试；Windows 单测 26 项和 Linux musl 交叉构建通过，修复后的 GitHub Linux 实跑仍待结果。详细证据和边界见 DEVELOPMENT.md 阶段四及 `.github/workflows/README.md`。

## 持续运行和浏览器

- `artifacts/soak-20261129-042248.json`：91.02 秒、90 次正常采样、周期模板刷新为 0、Core 始终只有 1 个活跃 longpoll、无 RPC 队列溢出。
- `artifacts/browser-1795897277255/result.json`：桌面页面、390px 手机布局、P2P 动态独立故障/恢复、UUID 登录与配置节点保护，4 项通过；该目录保留截图。

## 可复现命令

```powershell
$zig = ./scripts/bootstrap.ps1 -VerifyOnly
& $zig build test --summary all
& $zig build -Doptimize=fast -p zig-out/release-fast
python tests/regtest.py --pool zig-out/release-fast/bin/zig-solopool.exe
python tests/extended.py --pool zig-out/release-fast/bin/zig-solopool.exe
python tests/extended.py --shutdown-only --pool zig-out/release-fast/bin/zig-solopool.exe
python tests/config_conversion.py --pool zig-out/release-fast/bin/zig-solopool.exe
python tests/p2p_matrix.py
python tests/mask_matrix.py
python tests/fanout.py --seconds 120 --miners 64 --slow 8
python scripts/ci.py --stage collect
& $zig build -Dtarget=x86_64-linux-musl -Doptimize=fast -p zig-out/linux
# 另启开发实例后：
python tests/dev_server.py --api-port 7152 --pool zig-out/release-fast/bin/zig-solopool.exe
python tests/soak.py --seconds 90
node tests/browser.cjs
```

基础回归最新结果在 `artifacts/regtest-latest.json`，停止专项在 `artifacts/shutdown-latest.json`。`extended-latest.json` 保留加强用例误读字段的失败轮；当前扩展矩阵通过证据与修复后的停止专项分别列于上文。完整移植的来源映射、剩余功能与未覆盖矩阵见根目录 `DEVELOPMENT.md`。
