# 配置指南

从仓库根目录的 [config.example.json](../config.example.json) 复制生成 `config.local.json`，通过 `--config config.local.json` 加载。JSON 字段及默认值以 [src/config.zig](../src/config.zig) 为准；示例文件会显式配置部分可选项，例如本地 P2P 节点。

配置包含 RPC 认证、收款和管理凭据，应保留在本地。`config.local.json`、`.env` 和部署本地目录均由 Git 忽略。

## 网络与收款

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `network` | `mainnet` | `mainnet`、`testnet` 或 `regtest`；必须与 Core 一致 |
| `log_level` | `info` | 支持 `debug`、`info`、`warn`、`error`；`debug` 包含传输调试信息 |
| `coinbase.address` | 空，必须填写 | 当前网络的固定 Bitcoin 收款地址 |
| `coinbase.message` | `ZigSolo` | Coinbase 标记，最多 80 字节 |
| `coinbase.segwit_commitment` | `true` | 构建 SegWit coinbase commitment |

所有 worker 共享此固定收款地址。矿机用户名用于统计标签，不作为地址或账户解析；矿池不维护 worker 收益分账账户。

用户名仅保留为内部标签和兼容查询条件。公开矿工、share 和区块记录通过 `userAgent` 与 `extranonce1` 识别连接，不返回 `name`、`worker` 或内部 `sessionId`，避免用户名中包含的地址进入公开页面。

日志写入 stderr，格式为 `UTC时间戳  INFO 事件 key=value`，时间保留六位小数。INFO 记录启动、新区块、模板更新、P2P/ZMQ 连接及矿机连接、订阅和断开；VarDiff 作业重发与传输细节使用 DEBUG。`job_id` 和 `nbits` 使用十六进制，`reward` 的单位是 sat，`en1` 与 Stratum 下发值一致；P2P 和 ZMQ 的区块哈希均采用 Core RPC 的显示顺序。

## Bitcoin Core 连接

| `bitcoind` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `rpc_url` | `http://127.0.0.1:8332` | RPC URL，可包含钱包路径 |
| `rpc_user`、`rpc_password` | 空 | 用户名和密码认证 |
| `rpc_cookie_file` | 空 | Cookie 文件；非空时优先于用户名和密码 |
| `rpc_timeout_ms` | `10000` | 普通 RPC 截止时间，100–120000 ms |
| `failure_grace_ms` | `30000` | RPC 故障后保留已有作业的宽限期，0–120000 ms |
| `p2p_fast_peer` | `null` | 可选 Bitcoin P2P endpoint，例如 `127.0.0.1:8333` |
| `p2p_fast_job_timeout_ms` | `5000` | 临时快速作业时限，100–30000 ms |
| `zmq_block_urls` | `[]` | Core 的 `hashblock` 或 `rawblock` 发布地址 |

Core 必须开启 RPC、完成同步并使用匹配的网络和创世块。配置校验不会发起连接，这些检查在启动时执行。

Longpoll 是持续等待的独立请求，不使用普通 RPC 超时作为空闲超时。模板由 Longpoll 和事件更新，不配置周期性 GBT 轮询。检测到 RPC 失败后会令 `/readyz` 返回 503，已有作业在宽限期内仍可处理；迟到的旧成功响应不会延长宽限期。

使用 ZMQ 时，例如在 Core 中配置 `zmqpubhashblock=tcp://127.0.0.1:28332`，矿池对应填写：

```json
{
  "bitcoind": {
    "zmq_block_urls": ["tcp://127.0.0.1:28332"]
  }
}
```

此处及下文的 JSON 片段均需合并到完整配置。容器中 `127.0.0.1` 指当前容器，应改为矿池可达的 Core 地址。RPC、P2P、ZMQ 可以使用带下划线的 Docker DNS 名称，其他 DNS 标签与长度检查仍生效。

## Stratum 接入

| `stratum` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `listen_addr`、`listen_port` | `127.0.0.1`、`3333` | 矿机监听地址与端口 |
| `extranonce1_size`、`extranonce2_size` | `4`、`8` | 单位为字节，各为 1–8 |
| `max_message_bytes` | `65536` | 单条请求的大小预算，接收缓冲按需增长 |
| `send_queue_capacity` | `64` | 每连接发送队列容量 |
| `write_timeout_secs` | `5` | 矿机写入超时 |
| `clean_broadcast_timeout_ms` | `1500` | 干净作业通知的排队时限 |
| `late_share_grace_ms` | `2000` | 历史作业 share 处理窗口 |
| `idle_timeout_secs` | `60` | 空闲连接超时 |

局域网接入时，将 `listen_addr` 设置为服务器的 LAN 地址或 `0.0.0.0`，并向矿机提供实际 endpoint。矿池不会在公开 API 中发布该接入信息。兼容字段 `stratum.public_url` 不用于公开 API 输出。

程序不设置矿机连接数上限。旧配置中的 `stratum.max_connections` 仍可读取，但其值被忽略。统计模块也不会因在线矿机超过 4096 个而拒绝授权，超过该数量的统计快照可以正常恢复。

Stratum 由一个接入线程和一个共享非阻塞 I/O 线程处理连接，不按矿机数创建读写线程。Linux 使用 epoll，Windows 使用 AFD Poll。

每个连接仍须分配唯一的 extranonce1；1 字节有 256 个可用值，2 字节有 65536 个，默认 4 字节有 4294967296 个。编号用尽时拒绝新增连接，已有连接不受影响；连接释放后编号可复用。实际接入数量还取决于主机内存、线程和文件描述符资源。慢连接超出队列或写入预算会被断开。

## 难度与 VarDiff

| `difficulty` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `min`、`max` | `0.00001`、`1e12` | 难度范围 |
| `default` | `8192` | 连接初始难度，必须处于范围内 |
| `target_time_secs` | `5` | 目标 share 间隔 |
| `retarget_time_secs` | `30` | 调整周期 |
| `retarget_share_burst` | `8` | 突发 share 调整门槛 |
| `variance_percent` | `30` | 允许的间隔偏差百分比 |
| `retarget_smoothing` | `0.25` | 调整平滑系数 |
| `max_step_up` | `2` | 常规上调倍数上限 |
| `max_step_up_burst` | `32` | 突发上调倍数上限 |
| `max_step_down` | `0.5` | 单次下调比例下限 |

新难度通过新的作业分配生效，历史分配保留原目标。VarDiff 重新分配当前已验证模板，不额外请求 Core GBT。难度参数需要按矿机算力和期望 share 频率设置。

## Web 与节点管理

| `api` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 是否启动 HTTP 服务 |
| `public_origin` | `null` | 反代外部 Origin，例如 `https://pool.example.com`；不包含路径或尾部 `/` |
| `listen_addr`、`listen_port` | `127.0.0.1`、`7152` | Web 与 API 共用的监听设置 |
| `p2p_fast_peer_uuid` | `null` | 管理登录 UUID；`null` 关闭管理入口 |

PowerShell 可使用 `[guid]::NewGuid().ToString()` 生成 UUID。填写后访问 `/p2p-fast-peers`，在表单中登录；UUID 不写入 URL。页面处理会话及修改请求的 CSRF 令牌。反代改写 Host 时应配置 `public_origin`；未配置时需保留外部 Host。系统不隐式信任转发头，详见[反向代理配置](../deploy/REVERSE-PROXY.md)。

公开查询包括 `/api/config`、`/api/stats`、`/api/workers`、`/api/shares`、`/api/blocks`、`/api/info/chart` 和 `/api/p2p/activity`。兼容查询还包括 `/api/pool`、`/api/network`、`/api/info` 及固定收款地址范围内的 `/api/client/:address/...`。

登录后的节点管理接口位于 `/api/p2p-fast/`，包括 `authenticate`、`peers`、`peers/import`、`peers/export`、`peers/probe`、`auto`、`auto/blacklist` 和 `activity`。公开动态使用匿名 Peer ID，真实地址仅由认证后的管理查询返回。

## P2P 策略

| `p2p` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled`、`auto_enabled` | `true`、`true` | P2P 与自动发现开关 |
| `target_peers` | `30` | 自动连接目标，1–128 |
| `inactive_hours` | `24` | 自动节点失活窗口，1–168 小时 |
| `fixed_inactive_hours` | `24` | 固定节点失活窗口，1–168 小时 |
| `enable_ipv6` | `false` | 自动候选的 IPv6 开关 |
| `discovery_seeds` | `[]` | 自定义发现种子 |
| `allow_regtest_fast` | `true` | 在 regtest 中启用快速作业 |
| `regtest_discovery` | `false` | 隔离回环发现测试开关 |

自动发现要求 P2P 已启用、配置管理 UUID，并处于 mainnet，或显式开启隔离 regtest 发现。关闭自动发现后，仍可使用明确配置或管理添加的节点。

启用 `regtest_discovery` 必须使用 `regtest`，且 `discovery_seeds` 非空并全部为数字回环 IP；该模式的候选也限制为回环 IP，不使用公网发现。

## 运行数据与预算

| `runtime` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `data_dir` | `data` | 可写持久化目录 |
| `keep_old_jobs` | `3` | 历史作业保留预算 |
| `max_retired_jobs` | `8` | 额外退役作业预算 |
| `retired_job_max_age_secs` | `15` | 退役作业最长保留时间 |
| `max_retained_transaction_bytes` | `67108864` | 保留交易数据预算，64 MiB |
| `max_share_keys` | `16384` | Share 去重记录预算 |
| `max_pending_blocks` | `256` | 待提交区块预算 |
| `stats_interval_secs` | `30` | 统计采样与保存间隔 |

保留整个数据目录，而不只是 `stats.json`。其中还包含 `p2p-fast-auto.json`、`p2p-fast-peers.json`、`pending-blocks/`、`failed-blocks/` 等状态。服务停止并完成落盘后进行一致性备份。

## 配置转换

转换器接受嵌套 JSON、环境变量键名的 JSON 和 `.env`，生成原生 JSON。推荐同时提供矿池程序进行校验：

```sh
python scripts/convert-config.py input.json config.local.json \
  --payout YOUR_FIXED_BITCOIN_ADDRESS \
  --pool zig-out/release-fast/bin/zig-solopool
```

Windows 将 `--pool` 指向 `.exe`；也可用 `--network mainnet`、`testnet` 或 `regtest` 明确选择网络。缺少固定收款地址时必须提供 `--payout`。

转换失败不会写出文件，已有输出不会覆盖；不支持的设置会列出参数名供复核。`.env` 支持简单引号、`export` 和行尾注释，不执行变量插值或 shell 命令。转换器只处理配置，不转换数据库、统计、节点状态或候选区块文件。

生产部署的文件权限、服务管理和备份流程见[部署与运维](../deploy/README.md)。
