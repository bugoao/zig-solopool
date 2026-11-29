# 回归工作流

`regtest.yml` 为 Windows 和 Ubuntu 24.04 各启动独立 job，按顺序执行：

1. 从固定官方 URL 下载 Zig 0.17.1 和 Bitcoin Core 31.1，校验归档 SHA256。
2. 格式、单测、debug/fast 构建、Linux musl 交叉编译和 CI 证据收集器测试。
3. 配置转换、RPC 迟到响应与就绪状态竞态、真实 Core 基础回归、P2P/IPv6、mask 穷举、extranonce/ZMTP/停止专项。
4. 慢读取连接的 fanout 压力和恢复。
5. Linux 上校验 Compose、构建容器镜像并执行 `--version` 冒烟。

push main / pull request 使用 16 个正常矿工、4 个慢连接和 30 秒压力。周日 03:00 UTC 定时运行与手动默认运行使用 64+8、120 秒；手动取消 `full_stress` 可选择短压力。两种配置都只是各 runner 的本地回环采样，不作为硬件容量承诺。

所有 Actions 均固定 commit SHA，权限为 `contents: read`；并发的新运行可以取消同分支旧运行。每个系统最多运行 30 分钟，失败不会取消另一系统的 job。

每个结果包含独立 Core datadir 和随机回环端口；P2P regtest 发现需要显式回环种子，不连接公网。若 runner 无 IPv6，矩阵会失败而不会静默跳过。

`scripts/ci.py --stage collect` 仅收集允许的测试 result/summary 和 CI 执行日志，排除配置、钱包、运行时数据与开发会话。无论前面步骤成功或失败，都会尝试上传独立系统的回归证据，保留 14 天。

本地可逐步执行 `python scripts/ci.py --stage install`、`build`、`protocol`、`fanout`（可加 `--full`）和 `collect`。`--stage collect` 不要求先安装工具链。

`tests/rpc_readiness.py --pool <binary> --bitcoind <bitcoind>` 可独立运行就绪状态回归。它分别扣留 Longpoll 校验响应和事件触发的 GBT 响应，在另一路请求报告故障后放行旧成功结果，验证 503、作业宽限期及新请求恢复；使用事件同步等待处理结果，不依赖固定睡眠碰撞线程调度。

仓库已配置 `origin/main`。本地结果与 GitHub 托管结果分别验收，托管结果以对应提交的 Actions 为准；本地 Linux 交叉编译不代表 Linux 运行或 Docker 验收通过。
