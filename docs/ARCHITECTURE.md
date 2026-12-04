# 架构设计

Zig SoloPool 将模板获取、矿机作业分配、share 验证和区块提交分开处理。Bitcoin Core 提供权威链状态和区块验证；矿池负责 Stratum 服务、快速作业、运行统计及持久提交。

## 数据流

```mermaid
flowchart LR
    Core[Bitcoin Core] -->|RPC / Longpoll| Engine[作业引擎]
    Peers[P2P 节点] -->|headers / cmpctblock| Engine
    Core -->|ZMQ 区块通知| ZMQ[ZMTP 订阅]
    ZMQ -->|请求刷新| Engine
    Engine -->|不可变作业与独立分配| Stratum[Stratum V1]
    Stratum -->|作业| Miners[矿机]
    Miners -->|share| Stratum
    Stratum -->|区块候选| Submitter[持久提交队列]
    Submitter -->|submitblock| Core
    Submitter -->|提交结果触发刷新| Engine
    Engine --> API[Web / JSON API]
    Stratum --> Metrics[运行统计]
    Metrics --> API
```

生产程序仅使用 Zig 标准库。Python 回归工具独立实现矿工和故障注入，用真实 Core 检查协议结果。

## Stratum I/O

Stratum 使用一个接入线程和一个共享事件循环线程，矿机数量增加时不再为每个连接创建读取、发送线程。Linux 使用 epoll；Windows 使用与 Zig AFD 套接字兼容的 AFD Poll，并显式执行立即返回的非阻塞收发。其他后台服务的线程独立于这两个 Stratum 线程。

事件循环负责会话读取、请求解析、输出序列化、部分写入续传和最终清理。作业生产者向每连接的单个待发送槽加入引用计数作业，合并为最新通知，再通过唤醒通道通知事件循环；不会同步写入矿机套接字。只有存在待发数据时才关注可写事件；作业期限从实际写入开始计算，普通响应保留写入超时。响应队列满时暂停读取，发送恢复后继续处理。

输入缓冲从空缓冲开始按需增长，`max_message_bytes` 仍约束单条请求大小。每轮限制单连接的读取、解析和发送工作量，已缓冲的完整请求继续调度，防止粘包、请求洪泛或不读响应的矿机占用整个循环。VarDiff 和历史作业维护由事件循环定时执行。

## 作业生命周期

启动时获取一次 GBT，此后 Longpoll 持续等待新区块或内存池变化，并直接应用返回模板。ZMQ、区块提交结果和故障恢复可触发普通刷新；VarDiff 只为当前连接重新分配现有模板，不发布全局模板或额外请求 GBT。

`Job` 使用引用计数管理不可变交易集合、coinbase 分段和预编码通知。每条矿机连接持有自己的难度目标、版本掩码及 assignment 到期时间；已经分配的作业按分配时的目标校验，不受后续 VarDiff 调整影响。

作业、交易缓存、重复 share 记录和响应队列均有配置上限。连接内分配或去重缓存达到预算时，轮换 coinbase 工作标识并立即失效旧任务，以有界内存继续接收新 share。无法在期限内完成实际写入的连接会被断开。

## P2P 快速路径

`headers` 读取数量前缀和首个 80 字节头，`block` / `cmpctblock` 读取首个 80 字节头后立即核对已验证父块、PoW、bits 和时间；剩余 payload 按 frame 声明长度流式丢弃，不累积 body 或校验 checksum。通过验证的首个 peer 触发临时空交易作业，重复头在 job 构造前跳过。POSIX 上的 P2P 和 Stratum TCP socket 关闭 Nagle，以减少控制帧和 job 通知的发送延迟。

快速作业不替代 Core 验证。完整 GBT 接管交易和权威链状态；快速作业超时后回退到最近验证的模板。testnet、难度调整边界、required bits 等不适合推断的情况不会使用这条推测路径。

P2P 发现使用独立连接，通过 `getaddr`、`addr`、`addrv2` 收集候选。主网轮询种子、管理节点及缓存候选，regtest 使用显式回环入口。发现线程按时间或管理操作唤醒，关闭发现会使当前扫描代次失效。移除节点时先摘除并关闭套接字，维护线程在锁外回收已退出的线程。

管理器以 `p2p-fast-addresses.json` 的原子改名提交设置、固定/自动节点历史和黑名单地址，写入 v4 状态并兼容 v1/v2/v3 升级。候选单独保存为 `p2p-fast-auto.json` 地址字符串数组，按首次入池顺序取用，与已知节点及黑名单去重；旧候选缓存升级时清空。候选少于自动目标的五倍时补充，达到 4096 条时暂停。各文件仅在自身数据变化时保存，固定列表变化时同步导出镜像；辅助文件保存失败保留重试状态，不撤销已经提交的节点状态。JSON 导入原子增量合并。探测在管理锁外执行，使用端点和实例编号匹配结果。

### 三个仓库的实现对照

| 维度 | `solopool` | `miningcore-btc-solo` | `zig-solopool` |
| --- | --- | --- | --- |
| 管理 | 节点状态、探测数据和按页面可见性暂停刷新 | 配置、固定和自动节点，支持策略更新和 JSON 导出 | 汇总快照、分类搜索、候选分页、单条解除黑名单和增量导入统计 |
| 发现与连接 | 独立发现任务，参考快速记录、来源和延迟排序 | 发现唤醒信号、按表现筛选、带取消的探测 | 同一时间最多一轮发现，实例编号隔离迟到结果，锁外回收线程 |
| 作业与验证 | 共享作业及扇出基准，覆盖共享与不同收款地址 | 固定地址提交，真实 Core 验证 10,001 笔交易出块 | 固定收款、异步 Stratum 与 Longpoll，复用慢连接压力并加入大内存池回归 |

## Share 与区块提交

普通 share 在栈上组装 coinbase、merkle root 和区块头，再执行目标、版本、时间及重复哈希检查。只有区块候选才组装完整交易并进入提交队列。

网络目标与 share 目标分别判断。达到网络目标的有效候选，即使没有达到更高的已分配 share 目标，也会进入区块提交路径。

提交器使用 `pending-blocks/` 保存待提交候选，按结果确认、重试或转入 `failed-blocks/`。进程重启时恢复候选，统计在确认路径中更新，避免重复记账。运行数据采用文件持久化，不依赖数据库服务。

## RPC 故障与就绪状态

就绪状态同时依赖作业引擎、Stratum 监听、提交存储和节点管理状态。检测到 RPC 失败时退出就绪状态；现有作业可在 `failure_grace_ms` 内继续使用，宽限期结束后失效。

普通刷新与 Longpoll 请求均记录故障代次。故障处理与作业发布串行化，故障前发出请求的迟到成功结果会被丢弃，不能恢复就绪、清空故障时间或发布旧响应作业。只有故障后发起的新请求成功完成，才可恢复服务；作业宽限期已经结束时，会发出新的干净作业分配。

`/readyz` 的 HTTP 状态码和 JSON 内容使用同一份引擎快照。`/healthz` 只检查进程存活，不代表 RPC 或矿工作业已经就绪。

## Web 与管理边界

公开查询使用限定字段输出，隐藏固定收款、Stratum 接入设置及 RPC 认证。新区块动态保留最近 64 条有效播报，公开接口返回最近 8 条。同一哈希保留首次来源和时间。公开播报展示公网数字端点，域名及非公网端点通过每次启动随机派生的匿名 Peer ID 显示。管理接口包含完整端点。

矿工、share 和区块输出只使用 UA 与 extranonce1 作为连接身份。用户名仍可用于内部统计及兼容查询，但不进入公开 DTO；历史区块与待提交文件保持可读，缺少新身份字段时不回退公开旧用户名。

管理入口通过 UUID 登录交换随机 HttpOnly / SameSite 会话。登录页提供独立随机令牌，认证后修改操作检查会话及其 CSRF；两种令牌不互通。有效页面令牌可在默认配置下证明页面访问，从而兼容反代改写 Host 或丢失公网端口，同时拒绝无效 Origin 和跨站请求。可选的 `api.public_origin` 始终严格限制外部来源，不隐式信任客户端可伪造的转发头。认证后的管理查询可查看真实 peer 地址；UUID 不进入登录 URL，进程重启后旧会话及页面令牌失效。

## 启停与模块

`main.zig` 依次启动引擎、提交器、Stratum、P2P 管理、API 和 ZMQ。关闭时设置统一停止标志，停止接入并等待后台生产者退出，持久化剩余候选后保存最终统计。

| 模块 | 职责 |
| --- | --- |
| `src/main.zig`、`src/config.zig` | CLI、配置校验与进程生命周期 |
| `src/engine.zig`、`src/job.zig` | 模板、作业、缓存、故障代次和发布 |
| `src/stratum.zig`、`src/vardiff.zig`、`src/version_rolling.zig` | 矿工会话、难度与版本协商 |
| `src/bitcoin.zig`、`src/address.zig` | Bitcoin 编码、哈希、目标和地址 |
| `src/rpc.zig`、`src/p2p.zig`、`src/zmq.zig` | Core RPC、Bitcoin P2P 和 ZMTP 传输 |
| `src/peers.zig`、`src/activity.zig` | 节点策略、持久状态与新区块动态 |
| `src/submit.zig`、`src/metrics.zig` | 区块提交、统计和恢复 |
| `src/api.zig`、`src/http_origin.zig`、`src/assets/` | HTTP API、认证与 Web 页面 |
| `src/runtime.zig`、`src/socket_poller.zig`、`src/shutdown.zig` | IO、套接字就绪通知、时钟、同步及系统停止事件 |

接口与部署参数见[配置指南](CONFIGURATION.md)，回归覆盖与复现方法见[测试指南](VALIDATION.md)。
