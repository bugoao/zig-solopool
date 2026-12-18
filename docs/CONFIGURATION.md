# 配置指南

从仓库根目录的 [config.example.json](../config.example.json) 复制生成 `config.local.json`，通过 `--config config.local.json` 加载。JSON 字段及默认值以 [src/config.zig](../src/config.zig) 为准；示例文件会显式配置部分可选项，例如本地 P2P 节点。

配置包含 RPC 认证、收款和管理凭据，应保留在本地。`config.local.json`、`.env` 和部署本地目录均由 Git 忽略。

## 网络与收款

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `network` | `mainnet` | `mainnet`、`testnet` 或 `regtest`；必须与 Core 一致 |
| `log_level` | `info` | 支持 `debug`、`info`、`warn`、`error`；`debug` 包含传输调试信息 |
| `coinbase.address` | 空，必须填写 | 当前网络的固定 Bitcoin 收款地址 |
| `coinbase.message` | `ZigSolo` | Coinbase 标记，最多 80 字节；空间或重量不足时省略，另为工作轮次预留 9 字节 |
| `coinbase.segwit_commitment` | `true` | 构建 SegWit coinbase commitment。主网（`mainnet` 或 `bitcoin`）必须启用 |

所有 worker 共享此固定收款地址。矿机用户名用于统计标签，不作为地址或账户解析；矿池不维护 worker 收益分账账户。

用户名仅保留为内部标签和兼容查询条件。公开矿工、share 和区块记录通过 `userAgent` 与 `extranonce1` 识别连接，不返回 `name`、`worker` 或内部 `sessionId`，避免用户名中包含的地址进入公开页面。

日志写入 stderr，时间为 UTC，精确到微秒。INFO 记录启动、新区块、模板更新、P2P 管理启动与恢复、ZMQ 连接和矿机生命周期。逐节点的 P2P 建连、握手、失败重试及扫描细节使用 DEBUG。存在预期监听节点时，全部离线持续 30 秒输出一次 WARN，恢复连接后输出一次 INFO。`job_id` 和 `nbits` 使用十六进制，`reward` 以 sat 为单位，`en1` 与 Stratum 下发值一致。P2P 和 ZMQ 的区块哈希采用 Core RPC 的显示顺序。

## Bitcoin Core 连接

| `bitcoind` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `rpc_url` | `http://127.0.0.1:8332` | RPC URL，可包含钱包路径 |
| `rpc_user`、`rpc_password` | 空 | 用户名和密码认证 |
| `rpc_cookie_file` | 空 | Cookie 文件；非空时优先于用户名和密码 |
| `rpc_timeout_ms` | `10000` | 普通 RPC 截止时间，100–120000 ms |
| `failure_grace_ms` | `30000` | RPC 失去有效响应时，保留已有作业的宽限期，0–120000 ms。耗尽后关闭 Stratum 连接，直到通过校验的权威 GBT 恢复服务 |
| `p2p_fast_peer` | `null` | 可选 Bitcoin P2P endpoint，例如 `127.0.0.1:8333` |
| `zmq_block_urls` | `[]` | Core 的 `hashblock` 或 `rawblock` 发布地址 |

已移除 `bitcoind.p2p_fast_job_timeout_ms`。旧 JSON 中的该字段会被忽略，配置转换工具会省略它。快作业按模板和缓存状态保留。

P2P 抢先发布 clean 后，ZMQ 和 Longpoll 继续请求模板。Core 仍在上一链尖时，旧 GBT 只能推进 Longpoll 游标。快父块的确认期限使用 `failure_grace_ms`，从快作业发布起算。旧链尖的 RPC 成功不会延长期限。超期暂停发工，直到 Core 确认快父块、选择其他活动链尖或明确报告快父块无效。关闭 P2P 时，由 ZMQ 和 Longpoll 竞争发布新区块的 clean 作业。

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
| `connection_limit` | `1024` | 同时连接的矿机上限，范围为 1–4096 |
| `extranonce1_size`、`extranonce2_size` | `4`、`8` | 单位为字节，各为 1–8 |
| `max_message_bytes` | `65536` | 单条请求的大小预算，接收缓冲按需增长 |
| `send_queue_capacity` | `64` | 每连接响应队列容量；作业另有一个合并槽 |
| `write_timeout_secs` | `5` | 矿机写入超时 |
| `clean_broadcast_timeout_ms` | `1500` | 干净作业通知的实际写入时限，与 `write_timeout_secs` 取较小值 |
| `late_share_grace_ms` | `2000` | clean 通知写入后，旧普通作业分配继续接收迟到 share 的窗口，仍受模板状态限制 |
| `idle_timeout_secs` | `60` | 连接建立后未完成授权的超时，不作用于已授权矿机 |

局域网接入时，将 `listen_addr` 设置为服务器的 LAN 地址或 `0.0.0.0`，并向矿机提供实际 endpoint。矿池不会在公开 API 中发布该接入信息。兼容字段 `stratum.public_url` 不用于公开 API 输出。

同时连接的矿机数由 `connection_limit` 限制，默认值为 1024，允许范围为 1–4096。达到上限时，新连接会被关闭，且不会分配矿机状态；现有连接不受影响。旧配置中的 `stratum.max_connections` 仍可读取，但其值被忽略。

Stratum 由一个接入线程和一个共享非阻塞 I/O 线程处理连接，不按矿机数创建读写线程。Linux 使用 epoll，Windows 使用 AFD Poll。

每个连接仍须分配唯一的 extranonce1；1 字节有 256 个可用值，2 字节有 65536 个，默认 4 字节有 4294967296 个。连接数达到 `connection_limit` 或 extranonce 编号用尽时，新连接会被拒绝；连接释放后编号可复用。实际接入能力还取决于主机内存和文件描述符等资源。无法在预算内完成写入的连接会被断开。

### 连接内任务与缓存轮换

模板发布 ID 按发布顺序递增。`/api/stats` 中的 `job.jobId` 是模板 ID，矿机收到的提交 ID 还标识该连接的难度分配，二者可以不同。VarDiff 和 `mining.suggest_difficulty` 仅更新当前连接，不获取额外 GBT，也不淘汰其他连接的任务。旧 assignment 在有界保留窗口内继续按分配时的目标校验。

当 ZMQ 或 Longpoll 取得的全模板在同一父块和高度上以 `clean_jobs=false` 接管快作业，旧快作业继续接收普通 share 和达到网络难度的区块候选，包括 Core 对上一份 GBT 返回 `submitold=false` 的情况。此时按作业数量、连接分配数量和交易数据预算保留旧作业。真正退役后才适用 `retired_job_max_age_secs`。

`max_share_keys` 达到上限或连接内 assignment 预算耗尽时，该连接自动更新 coinbase 中的 8 字节工作轮次，并发送 `clean_jobs=true`。旧任务立即失效，迟到 share 返回 21；新任务继续接收，不断开连接，也不改变 extranonce1/extranonce2 大小。工作轮次占用 coinbase scriptSig 共 9 字节，计入长度与区块重量校验。正常区块切换仍使用 `late_share_grace_ms`，版本 mask 变化仍立即失效旧分配。

尚未开始发送的作业合并为最新通知，并保留必要的 clean 标志。响应队列满时暂停读取，发送恢复后继续处理；已开始写入的通知使用实际写入超时。`miner disconnected` 的 INFO 日志包含关闭原因、队列长度和最近任务；`info` 和 `warn` 配置会输出 `WARN share rejected`，包含拒绝原因、Stratum 错误码、矿机连接及提交字段。任务分配可用时会附上模板 ID、区块高度、版本掩码、分配难度和目标。完成哈希计算后会附上份额哈希和实际难度。近期退役的连接任务显示为 `stale_job`。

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

每次分配按当前网络难度的 99.9999% 限制实际下发难度，并以整数复核 share 目标至少等于网络目标。该上限优先于配置的最低难度，也适用于初次连接及 `mining.suggest_difficulty`。网络难度暂时过低时保留期望难度，后续模板可恢复。支持 BIP310 的矿机一次请求多个扩展时，每个未支持的扩展均返回 `false`。

## Web 与节点管理

| `api` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled` | `true` | 是否启动 HTTP 服务 |
| `public_origin` | `null` | 可选的严格管理 Origin；默认凭页面令牌自动兼容反代。填写时不包含路径或尾部 `/` |
| `listen_addr`、`listen_port` | `127.0.0.1`、`7152` | Web 与 API 共用的监听设置 |
| `p2p_fast_peer_uuid` | `null` | 管理登录 UUID；`null` 关闭管理入口 |

PowerShell 可使用 `[guid]::NewGuid().ToString()` 生成 UUID。填写后访问 `/p2p-fast-peers`，在表单中登录；UUID 不写入 URL。页面自动携带独立登录令牌，认证后的修改请求携带会话 CSRF 令牌；默认兼容代理的 `$host`、`$http_host` 及后端 Host 改写，无需配置 `public_origin`。如显式填写该字段，协议、域名和端口仍须严格匹配。系统不隐式信任转发头，详见[反向代理配置](../deploy/REVERSE-PROXY.md)。

公开查询包括 `/api/config`、`/api/stats`、`/api/workers`、`/api/shares`、`/api/blocks`、`/api/info/chart` 和 `/api/p2p/activity`。兼容查询还包括 `/api/pool`、`/api/network`、`/api/info` 及固定收款地址范围内的 `/api/client/:address/...`。

`/api/blocks` 中的 `accepted` 记录节点曾接收该区块，重组不会修改历史计数。后台通过 `getblockheader` 复核已接收的区块，优先查询近期记录，每个区块至少间隔 15 秒复查。主链区块的 `chain_status` 为 `active_chain`，`confirmations` 为确认数。脱离主链时分别为 `orphaned` 和 `-1`。重启后尚未查询或查询失败时分别为 `unknown` 和 `null`。历史记录较多或 RPC 响应慢时，更新可能延迟。

公开 `/api/p2p/activity` 的 `peer` 字段仅包含可判定为公网的数字 IPv4 或 IPv6 地址和端口。对域名和非公网地址，该字段返回 `null`，页面显示匿名 `peerId`。判断基于地址字面值。认证后的列表、详情和播报包含完整端点。

管理接口使用 `/api/p2p-fast/` 前缀。原有 `peers`、`peers/export`、`peers/probe`、`auto` 和 `activity` 可单独查询或操作，管理页面使用以下接口。

| 接口 | 返回或行为 |
| --- | --- |
| `GET overview` | 同时返回 `peers`、`auto` 和最近 64 条 `activity` |
| `GET auto/candidates`、`GET auto/blacklist` | 搜索和分页，返回 `items`、`total`。参数为 `q`、`offset`、`limit`，默认每页 50 条，上限 100 条 |
| `POST auto/discovery` | 请求发现并返回 202 和扫描状态，自动发现关闭时返回 409 |
| `DELETE auto/blacklist?peer=地址` | 解除单条并返回 `removed`。省略查询参数时清空并返回自动发现状态 |
| `POST peers/import?summary=1` | 返回 `added`、`skippedDuplicate`、`skippedExisting` 和 `skippedBlocked`。导入黑名单地址会解除屏蔽，`skippedBlocked` 保留为 0。默认响应为节点数组 |

## P2P 策略

| `p2p` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `enabled`、`auto_enabled` | `true`、`true` | P2P 与自动发现开关 |
| `target_peers` | `30` | 自动连接目标，1–128 |
| `inactive_hours` | `24` | 自动节点无快速新区块记录时限，1–168 小时 |
| `fixed_inactive_hours` | `24` | 固定节点无快速新区块记录时限，1–168 小时 |
| `enable_ipv6` | `false` | 自动候选的 IPv6 开关 |
| `discovery_seeds` | `[]` | 可选的自定义发现入口；主网为空时使用内置种子，无需手动填写 |
| `allow_regtest_fast` | `true` | 在 regtest 中启用快速作业 |
| `regtest_discovery` | `false` | 隔离回环发现测试开关 |

自动发现要求 P2P 已启用、配置管理 UUID，并处于 mainnet，或显式开启隔离 regtest 发现。关闭自动发现后，仍可使用明确配置或管理添加的节点。

启用 `regtest_discovery` 必须使用 `regtest`，且 `discovery_seeds` 非空并全部为数字回环 IP；该模式的候选也限制为回环 IP，不使用公网发现。

主网通过独立的 `getaddr` 连接轮询种子、已管理节点及缓存候选。单条消息最多接收 1000 个地址，候选缓存最多 4096 条。启用发现时立即唤醒工作线程，扫描每 20 秒最多启动一次，重复的手动请求合并。页面显示排队、扫描、完成时间、候选新增数量和最近错误。关闭自动发现会取消进行中的扫描。

“导入 JSON”读取“导出 JSON”生成的节点字符串数组，例如 `["node.example.com:8333", "[2606:4700::1111]:8333"]`，也兼容两个参考项目的同类导出。导入增量合并固定列表，跳过已有固定/配置节点、文件内重复地址及黑名单节点；不删除文件中缺少的已有节点，也不重置其固定时间或快速记录。最多保留 128 个固定节点，合并后超限或任一地址无效时整批失败。

节点表支持地址搜索、来源与状态筛选，以及按 TCP 延迟、快速记录排名、快速新区块数、首次连接或状态排序。首次握手后执行五次 TCP 探测，管理员也可手动探测。页面分别显示最近 P2P 建连耗时、探测最低值和成功次数。自动及手动探测共享四个并行名额，每次建连最多等待三秒。同一节点已有探测时返回 409，达到并行上限时返回 429。TCP 建连和重试次数仅统计 P2P 会话。

黑名单规则：

- 手动“删除并拉黑”立即断开并加入黑名单。
- 固定或自动节点的失败重试窗口达到 1 分钟且仍未连接时，移除并拉黑；不足 1 分钟的短暂连接不重置窗口，稳定连接至少 1 分钟后再断开才开始新的窗口。
- 自动节点从选择时间与最近快速记录的较晚时间起，超过 `inactiveHours` 无新记录时拉黑；获胜后可晋升为固定节点。
- 固定节点从固定时间与最近快速记录的较晚时间起，超过 `fixedInactiveHours` 无新记录时拉黑。
- 配置文件中的 `bitcoind.p2p_fast_peer` 不受上述自动淘汰规则影响，也不能通过页面删除。降低自动节点目标或关闭自动 IPv6 不会因此拉黑节点。
- 黑名单随状态持久化并保存原因和时间，不设条目数上限。支持单条解除、手动添加节点时解除和确认后清空。

## 运行数据与预算

| `runtime` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `data_dir` | `data` | 可写持久化目录 |
| `keep_old_jobs` | `3` | 历史作业预算的一部分，引擎最多缓存 `keep_old_jobs + max_retired_jobs + 1` 个作业 |
| `max_retired_jobs` | `8` | 额外的作业数量预算，与 `keep_old_jobs` 合计 |
| `retired_job_max_age_secs` | `15` | 退役作业最长保留时间 |
| `max_retained_transaction_bytes` | `67108864` | 保留交易数据预算，64 MiB |
| `max_share_keys` | `16384` | Share 去重记录预算 |
| `max_pending_blocks` | `256` | 同时接纳的唯一候选上限，范围 1–4096，含写盘、等待、在途、退避和本地确认清理 |
| `stats_interval_secs` | `30` | 统计采样与保存间隔 |

降低上限后仍会恢复原有候选。积压达到上限时，新候选返回 Stratum 错误码 20，连接保持可用，`/readyz` 返回 HTTP 503。`/readyz` 和 `/api/stats` 均提供 `submission` 对象，其中 `available` 表示队列是否接纳新候选，`pending` 为已占用数量，`capacity` 为上限，`rejected` 为本次启动以来因容量不足拒绝的次数。

请监控 `SubmitQueueFull`、`block storage failed` 和 `pending block recovery invalid` 日志，检查 Core、磁盘空间、目录权限及保留的损坏文件。对同一数据目录只运行一个实例。

服务停止并完成落盘后，备份包含 `stats.json`、`p2p-fast-auto.json`、`p2p-fast-addresses.json`、`p2p-fast-peers.json`、`pending-blocks/` 和 `failed-blocks/` 的完整数据目录。P2P 节点状态使用 v4 格式，启动时不会迁移旧格式状态或从固定节点导出镜像恢复节点。黑名单持久化只保留地址，重启后原因和时间标为未知。如需回退到旧版本，恢复升级前的数据备份。

### 轻量持久化文件职责

- `stats.json` v2：汇总统计、最近 24 小时算力曲线（最多 2880 点）、最佳 share 和最近 4096 个区块；区块使用字符串保存 hash、UA、en1 和结果。兼容 v1，worker 会话和最近 share 列表只保存在内存中。
- `p2p-fast-addresses.json` v4：节点设置、固定/自动节点的必要状态和快速区块历史、黑名单地址。这是节点成员关系的权威状态。
- `p2p-fast-auto.json`：待选择候选的地址字符串数组。数组顺序表示本机首次发现入池顺序，队首先取；重复发现不改变位置，重启保持顺序。与已知状态、黑名单和配置节点去重，关闭 IPv6 时过滤 IPv6 候选。
- `p2p-fast-peers.json`：固定节点导出镜像，只从权威状态重建，不作为节点状态读取。

候选数严格低于自动目标的 5 倍时开始补充，持续至 4096；默认目标 30，低于 150 时补充。补充只追加到队尾，不会让剩余旧候选一直用不到。手动发现结束后恢复正常水位判断。

各文件仅在自身内容变化时写入。状态提交后，候选池或固定列表镜像写入失败会告警并重试，不撤销已提交的操作；启动时再次过滤跨文件重复。正常停止会尝试保存剩余变更。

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
