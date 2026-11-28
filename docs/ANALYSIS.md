# 移植实现与边界

Zig SoloPool 统一使用固定收款地址，不提供按矿机用户名改变收款的路径；作业、提交、统计和管理均由原生 Zig 模块实现。

## 运行路径

`main.zig` 依次启动 RPC/engine、提交队列、Stratum、P2P manager、API 和 ZMQ。GBT/longpoll/P2P/ZMQ 共用 engine 的作业生命周期。引用计数 Job 持有不可变交易集合、coinbase 两段和两份预编码 notify；每个矿机连接持有独立 target/version mask assignment，share 校验使用分配时的难度。

没有周期性 GBT poll。longpoll 持续等待并直接应用模板；ZMQ/提交/故障恢复和 fast 到期按事件请求 GBT。VarDiff 重新分配当前已验证模板，不请求 GBT；重发作业引用 payload 的原 owner，避免引用链和 arena 遗漏。

正常 share 在栈上拼 coinbase、merkle root 和 header，使用 hash 识别重复。网络目标独立于 share 目标，达到网络目标的区块即使未达到较高的 share 目标也进入提交队列。仅区块候选组装完整交易并进入持久提交路径。

P2P 的 `headers` / `cmpctblock` 经完整帧和预填交易边界校验后进入 header 快速路径，核对已验证父块、PoW、bits 和时间；符合条件时发布临时空交易作业。GBT 提供权威接管，超时恢复最近验证的模板；retarget / testnet 等不具备推断条件的情况关闭快速推测。快速作业并不替代 Core 的完整区块验证。

ZMQ 使用原生 ZMTP3 NULL/SUB 子集，收到 Core 的 hashblock/rawblock 主题后请求 GBT 刷新，无 libzmq 运行依赖。P2P 自动发现使用独立连接和 getaddr，持久管理配置节点、固定节点、自动节点、候选与黑名单。

## 公共页面与管理

公开 API 使用限定字段输出，不返回 Stratum 配置、RPC 地址或固定收款地址。`/api/p2p/activity` 只返回计数、区块 hash、匿名 Peer ID、接收时间和确认状态。匿名 ID 由每次启动的随机盐派生；公开接口无法获得真实 peer endpoint。最近 64 条播报保存在有界内存环中，同一 hash 保留首次来源，GBT 确认只更新状态。

`/p2p-fast-peers` 提供固定登录入口。UUID 通过 POST 交换随机 HttpOnly/SameSite 会话；修改操作检查 CSRF 和 Origin。`/api/p2p-fast/activity` 在认证后返回真实来源地址，节点表也显示与公开动态一致的 Peer ID。管理 UUID 和会话不会写入公开页面、公开 API 或带 UUID 的 URL。

## 仍需完成的移植范围

- 自动发现、晋升/失活、IPv6 与 addr/addrv2 已有实现和部分单测，尚需覆盖模拟主网候选、黑名单耗尽及进程重启的完整故障矩阵。
- extranonce 1–8 字节全部组合、网络条件下的 VarDiff 定时/历史难度、长时间慢矿工与 fanout 压力仍需专项验证。当前延迟采样仅是一条本机连接，不代表多矿机容量。
- ZMTP 异常握手、分片超时、rawblock 与未知命令的系统负向矩阵尚需扩展。
- 配置转换工具和部署服务文件尚未实现；当前原生 JSON 配置见 `src/config.zig`，示例见根目录。
- Windows 本机已验证；Linux 运行、主网长期运行和第三方 ASIC 兼容性尚无本轮实测证据。关闭行为目前以 CLI `--run-for` 为可复现的正常关闭路径，OS 服务停止信号集成仍待完善。

原始开发任务、两仓库的解构入口和功能映射见根目录 [DEVELOPMENT.md](../DEVELOPMENT.md)；当前证据见 [VALIDATION.md](VALIDATION.md)。
