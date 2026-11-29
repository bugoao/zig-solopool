# Zig SoloPool 开发与交接

> 更新日期：2026-11-29。新会话先阅读本文、检查工作树和 artifacts。代码存在、编译通过和真实运行通过应分别记录。每个阶段完成后更新本文。

## 最初开发任务（交接时必须保留）

> 分析解构目录下 solopool 和 miningcore-btc-solo 两个仓库比特币矿池：完整移植到 Zig，结合两者优点（p2p_fast 实现和管理，热路径优化，作业管理，share 验证，vidff，regtest 验证回归等覆盖）；在新目录实现，保留所有现有功能（可以发挥创造力增强或精简改进）。使用真实 `C:\Program Files\Bitcoin\daemon\bitcoind.exe` 和 regtest 稳扎稳打进行。

这里的 `vidff` 按 VarDiff 实现与验证。参照仓库是同一工作区的 `../solopool`（TypeScript）和 `../miningcore-btc-solo`（C#），新实现位于 `zig-solopool`。目标是完整移植并融合两者优势，不只是写一个能运行的简化矿池。本文必须保留原始任务、来源解构、功能映射、已确认精简、真实证据与未完成项。

公开 README/页面可精简来源展示；这不改变内部交接文档的参照仓库、开发范围或验收要求。不得再因整理展示文字删除本节或下面的移植覆盖清单。

## 目标与约束

1. 分析解构同目录 `solopool` 和 `miningcore-btc-solo`，在新目录完整移植到 Zig，保留功能并融合 P2P fast/管理、热路径、作业、share、VarDiff、回归和前端统计的优点。生产逻辑仅使用 Zig 标准库。
2. 只支持固定收款地址：全部 coinbase 支付 `coinbase.address`，用户名仅作为 worker 标签。
3. 覆盖 Stratum V1、BIP310、VarDiff、不可变作业和每连接分配、P2P 快速作业/发现/管理、ZMQ、持久提交和统计恢复。
4. 使用官方稳定 Zig 0.17.1（2026-11-02）；不使用 dev/master 替代。官方元数据和归档 SHA256 见 `docs/toolchain.json`。
5. 真实验收使用 `C:\Program Files\Bitcoin\daemon\bitcoind.exe`，当前版本 v31.1.0。所有测试均创建隔离 datadir 和随机本机端口，不接触现有节点数据。
6. 前端包含总览、算力趋势、workers/shares/blocks 和 UUID 保护的 P2P 管理。公开页面/API 不提供固定收款地址或 Stratum 端点、主机 IP/DNS。
7. 本轮用户将 P2P 排名调整为“最近收到新区块 hash 的来源 peer 动态”。公开页面展示匿名 Peer ID、hash、时间和状态；认证管理可查询真实地址。
8. 已按用户要求执行 `git init -b main` 并重新加载开发文档。没有创建提交或 remote。未获明确要求时不启动子 agent。
9. 展示文档要求：不保留独立第三方说明，公开文案省略旧仓库引用；LICENSE 使用简短许可证标识和全文链接；配置示例完整列出 difficulty、extranonce、RPC user/password 等参数。**DEVELOPMENT.md 必须保留两仓库的移植参考与最初提示词。**
10. 最新架构要求：移除定时 GBT poll，由 Longpoll 持续等待并直接应用模板；P2P/ZMQ/提交事件触发更新，失败重试和 fast 超时处理保留。

## 参考工作树与保护范围

- 原仓库只读参考，不修改或回滚其中的用户工作。`miningcore-btc-solo` 当前工作树干净。
- `solopool` 现有用户修改：`package.json`、`scripts/p2p-fast-combination.cjs`、`src/models/MiningJob.spec.ts`、`src/models/MiningJob.ts`、`src/models/StratumV1Client.ts`；未跟踪 `docs/stratum-fanout-2026-11-28.md`、`test/p2p-fanout-benchmark.test.cjs`。本轮复核仍保留，未覆盖。
- 已检查父目录和项目内 AGENTS.md，未发现适用文件。没有启动子 agent。
- 采矿模式收敛为固定地址、移除公开端点/收款展示、改为 P2P 动态、移除周期 GBT，均来自用户明确要求；其他功能不能因这些调整而无记录丢失。

## 两仓库解构与具体参考入口

### miningcore-btc-solo（C#）

相对根目录 `../miningcore-btc-solo/src/MiningcoreBtcSolo/`：

- `Template/JobBuilder.cs`、`TransactionSet.cs`：BIP34 coinbase、BIP141 witness commitment、txid/wtxid/Merkle、bits/target、vbrequired、交易集合复用、weight/sigops 和 coinbase 预算。
- `Template/TemplateEngine.cs`、`JobTemplate.cs`：不可变模板、作业保留/清退/字节预算、clean delivery、late share grace、P2P 推测 tip 与权威 GBT 的关系、fast 超时、reorg 和过期 RPC 回包处理。
- `Rpc/BitcoinRpcClient.cs`、`ChainGuard.cs`：普通 RPC 与 longpoll 的不同等待行为、cookie/Basic、chain/genesis/IBD guard。`TemplateEngine.LongpollLoop` 收包后直接应用 GBT，失败才转直接 GBT；无固定周期成功请求循环。
- `Share/ShareValidator.cs`：栈上 coinbase/header/Merkle、独立 share/network target，达到网络目标才组装完整区块，不受更高 share 难度阻止。
- `Stratum/StratumServer.cs`、`VarDiffCalculator.cs`：每连接 assignment、出站队列隔离慢连接、按分配难度计权、EWMA/burst 上调、无 share 定时下调、新难度只在新分配生效。
- `Submit/BlockSubmitQueue.cs`：submit-first；null/duplicate 接受，inconclusive 和未知父块重试，永久拒绝归档，原子持久化与临时文件恢复。
- `P2p/P2pFastPeer.cs`、`P2pFastPeerManager.cs`、`P2pAddressDiscovery.cs`：握手/headers/cmpctblock，configured/fixed/auto 节点、独立 getaddr、IPv4/IPv6、addr/addrv2、黑名单、胜出晋升、独立失活清理和持久管理。
- `Metrics/MetricsStore.cs`、`Api/DashboardApi.cs`：统计恢复、健康/就绪、公开查询、UUID/session/CSRF 管理、导入/导出/探测、自动发现配置。

### solopool（TypeScript）

相对根目录 `../solopool/`：

- `src/models/MiningJob.ts`、`mining-template-cache.ts`、`services/template-transaction-cache.ts`、`stratum-v1-jobs.service.ts`：共享模板/交易/coinbase/notify 缓存、不可变全局作业与各连接独立分配，ref 生命周期和 bounded retirement。
- `src/models/StratumV1Client.ts` 及 `shared-jobs` / `queue` / `vardiff` / `logging` 测试：BIP310 mask 交集和 required bits、同 tip 同工作 hash 去重、旧难度计权、队列/慢写隔离、发布不得等待矿工 socket、热路径日志成本。
- `src/services/bitcoin-block-template.ts`、`bitcoin-block-submit.service.ts`、`bitcoin-rpc*.ts`：模板本地核对、RPC 故障宽限、区块接收/拒绝/重试和重启恢复。
- `src/services/bitcoin-p2p-fast.service.ts`、`bitcoin-p2p-peer-manager.service.ts`、`bitcoin-p2p-address-discovery.ts`、`bitcoin-p2p-transport.spec.ts`、`bitcoin-p2p-lifecycle.spec.ts`：fast 协议与连接生命周期、节点发现和故障组合。
- `src/http-p2p-management.ts`、`http-ui.ts`、`controllers/`、`ORM/` 和 `ui/`：UUID 管理、worker/session/hashrate/blocks 历史、dashboard 与查询 API。
- `test/independent-miner.test.py`、`scripts/live-regtest.py`、`p2p-fast-combination.cjs`、`test/p2p-fanout-benchmark.test.cjs`：独立矿工、真实节点、故障组合和 fanout 验收思路。原脚本验证原程序，不能直接充当 Zig 的通过证据。

## 功能移植覆盖与未闭环项

| 功能/参考优势 | Zig 对应实现 | 当前验证与欠缺 |
| --- | --- | --- |
| 固定地址 coinbase、SegWit、fees、target、required bits | `bitcoin.zig`、`address.zig`、`job.zig` | 真实空块/多交易 SegWit 和固定支付通过；篡改/weight/sigops/signed version 单测通过 |
| 共享不可变作业、TxSet/notify 缓存、生命周期预算 | `job.zig`、`engine.zig` | 核心路径及 RPC/reorg/grace 已回归；极限退休预算、内存与 clean 并发矩阵仍需补 |
| 每连接 target/mask、BIP310、hash 去重 | `stratum.zig`、`version_rolling.zig` | 64 组 extranonce、65,536 mask 真实协商、全 min-bit-count 单测和 19 次 required 切换通过，范围见接续阶段二 |
| VarDiff：EWMA、burst、静默恢复、旧工作计权 | `vardiff.zig`、`stratum.zig` | 已新增无新 GBT 的重新分配、静默下调、旧 target/计权与跨作业 hash 去重的真实连接验证；完整参数组合与多连接压力继续补齐 |
| P2P fast、headers/cmpctblock、超时、GBT 接管 | `p2p.zig`、`engine.zig` | 真实握手、独立有效 header、compact、无效 PoW/截断、超时、接管/reorg 通过 |
| configured/fixed/auto、发现、IPv6、晋升/失活、黑名单 | `peers.zig`、`p2p.zig` | IPv4/IPv6 故障、addr/addrv2、晋升/失活、候选耗尽和持久边界共 49 个不同隔离场景通过，见阶段一 |
| UUID/session/CSRF、import/export/probe、管理设置 | `api.zig`、`src/assets/peers.html` | 认证/CSRF/持久设置和浏览器检查通过；高并发及异常导入完整矩阵待补 |
| submit-first、inconclusive/unknown parent、归档和恢复 | `submit.zig` | 实际 Core 接收、故障持久化、`.tmp` 去重和重启恢复通过；全部拒绝分类矩阵待补 |
| Longpoll/ZMQ 事件更新、无周期 GBT | `rpc.zig`、`engine.zig`、`zmq.zig` | 真实 longpoll、Core ZMQ、空闲零定时 GBT 通过；7 类 ZMTP 异常、分片 hashblock/rawblock、未知主题、PING/PONG 和重连恢复已通过 |
| 统计持久化、worker/session、历史、dashboard/API | `metrics.zig`、`api.zig`、`src/assets/` | JSON 保存/重启恢复与 4 项浏览器检查通过；旧数据迁移及所有兼容 API 契约仍待补 |
| 热路径、慢矿工隔离、fanout/回压 | `stratum.zig`、`runtime.zig` | 64+8、120 秒压力和 Core 恢复通过；修复 Windows 超时读取竞态并补齐慢连接计数；不推导长期/跨主机容量，见阶段三 |
| 配置/启动/服务生命周期/平台兼容 | `config.zig`、`main.zig`、`shutdown.zig`、`scripts/`、`deploy/` | 转换工具 14 项通过，Windows CTRL_BREAK 的最终保存/在途提交恢复通过，Linux x86_64-musl 交叉编译通过；Linux 信号、systemd/Docker 和 ASIC 仍未实测 |

实现方式可按已确认目标合理改进，例如固定地址模式、JSON 统计替代运行时数据库依赖、原生 ZMTP 替代动态库；**功能等价性、兼容范围和验证欠缺必须逐项记录，不能将“有模块”当成“完整移植已完成”。**

## 工具链与入口

PowerShell，工作目录为本项目。工具链：`tools/latest/zig-x86_64-windows-0.17.1/zig.exe`。Windows 官方 zip SHA256：`b03f477a1943673e02aca0f570e8030dffd536ce1f45cbc4d3326ec31159562e`。

```powershell
$zig = ./scripts/bootstrap.ps1 -VerifyOnly
& $zig build
& $zig build test --summary all
& $zig build -Doptimize=fast -p zig-out/release-fast
python tests/regtest.py --pool zig-out/release-fast/bin/zig-solopool.exe
python tests/extended.py --pool zig-out/release-fast/bin/zig-solopool.exe
python tests/extended.py --shutdown-only --pool zig-out/release-fast/bin/zig-solopool.exe
python tests/config_conversion.py --pool zig-out/release-fast/bin/zig-solopool.exe
& $zig build -Dtarget=x86_64-linux-musl -Doptimize=fast -p zig-out/linux
python tests/dev_server.py --api-port 7152
node tests/browser.cjs
```

- `bootstrap.ps1 -VerifyOnly` 已通过；下载分支使用官方元数据和 SHA256，未在本轮重新下载整个归档。
- 0.17 优化枚举为 `debug` / `safe` / `fast` / `small`，不能使用 `ReleaseFast` 或 `release_fast`。
- Python 3.10.11 用于独立矿工和测试编排，生产程序不依赖 Python/Node。浏览器检查可用已安装的 `playwright-core`、Chrome，通过 `SOLOPOOL_PLAYWRIGHT_MODULE` / `SOLOPOOL_BROWSER` 指定。
- CLI：`--config PATH`、`--check-config`、`--version`、`--run-for SECONDS`。默认配置路径为 `config.json`；本地配置用被忽略的 `config.local.json`。
- Web 必须通过 API 服务访问，直接双击 HTML 文件无法取得同源 API 数据。
- 开发实例的地址、UUID、PID、隔离目录在私有 `artifacts/dev-latest.json`；不要把随机 UUID/会话提交到文档或公开 API。

## 已实现模块

| 模块 | 当前实现 |
| --- | --- |
| `runtime.zig` | allocator/Io、锁、计时、原子文件、带取消/超时的 Stream 操作、日志 |
| `shutdown.zig` | Windows 控制台与 POSIX 信号处理；回调设置原子停止标记，Windows 关闭类事件短暂等待正常所有者回收线程并落盘 |
| `bitcoin.zig` / `address.zig` | SHA256d、u256/u512 target、CompactSize、交易/weight/txid/wtxid、Merkle、BIP34、Base58Check、Bech32/Bech32m 和网络校验 |
| `config.zig` | 固定地址、认证、监听、extranonce、难度/VarDiff、队列/内存边界、P2P/管理配置 |
| `rpc.zig` | HTTP/HTTPS、Basic/cookie、并发超时取消、chain/genesis/IBD guard，非 JSON HTTP 错误按临时故障处理 |
| `job.zig` | 不可变引用计数 Job / 共享 TxSet、预编码 clean/continue notify、payload/元数据缓存指纹、witness commitment 本地核对、精确 weight 和 sigops 预算 |
| `engine.zig` | GBT/longpoll/P2P/ZMQ 发布、去重、tip/epoch、retirement、RPC grace、fast 超时与 GBT 接管、失联恢复后的新作业分配 |
| `stratum.zig` / `vardiff.zig` | subscribe/authorize/configure/submit/suggest_difficulty/ping、唯一 extranonce、每连接 target/mask、旧分配保留、重复 hash、队列/慢写隔离、EWMA/burst/静默调整 |
| `submit.zig` | 独立提交队列、网络目标优先、inconclusive/未知父块重试、永久拒绝归档、原子持久化及 `.json.tmp` 恢复 |
| `p2p.zig` / `peers.zig` | v1 handshake、headers/cmpctblock/inv、完整边界校验、addr/addrv2、IPv4/IPv6、独立发现、配置/固定/自动 peer、晋升/失活/黑名单、持久管理 |
| `zmq.zig` | 原生 ZMTP3 NULL/SUB、hashblock/rawblock 刷新信号，无 libzmq 运行依赖 |
| `metrics.zig` / `api.zig` | worker/session、share/block、算力历史、统计保存恢复、健康/就绪、兼容查询、UUID POST 登录、HttpOnly/SameSite、CSRF/Origin 校验 |
| `activity.zig` / `src/assets/` | 最近 64 条有界播报、hash 去重保留首次来源、匿名 Peer ID、Core 确认更新、中文响应式 dashboard/管理页 |

公开 `/api/p2p/activity` 返回最近 8 条，dashboard 显示最近 4 条；`/api/p2p-fast/activity` 认证后返回真实来源地址。动态只保留在当前进程内，重启清空。公开 `/api/config` 仅提供名称、网络和不含 UUID 的管理入口路径。

## 本轮修复与实现

- 移除 Stratum 端点展示以及公开配置中的 URL/端口；删除收款卡后新增 P2P 新区块动态及管理按钮，管理未启用时显示明确状态。
- 同一个 hash 的 headers/cmpctblock 保留首次来源和时间；GBT 先到时仍记录相应 P2P 播报，后续确认不重复插入。
- 快速连续的 inv 采用有界合并后补发 getheaders；locator 保留最近实际观察的 P2P header，不能直接跟随更快的 RPC tip 跳过尚未接收的播报。
- 修复管理页把 `isConfigured` 误写为中文字段名的问题，配置节点的来源与禁止移除状态已由浏览器验证。
- compact block 先验证全部差分索引和完整预填交易，再允许 header 进入 fast 路径；截断尾部不能触发快速作业。
- 修复 regtest fast coinbase 使用主网减半周期的问题，按 150 块减半。
- 缓存指纹加入交易 payload、长度边界、weight/sigops；实际交易 weight 与声明值比较，包含 coinbase 的 sigops 预算和精确块 weight。
- RPC 宽限期耗尽后，即使 GBT 内容完全相同，也发布新的 jobId 和 clean notify，恢复已清掉旧 assignment 的矿机；专门单测覆盖不变模板。
- 最终统计保存移到所有后台生产者退出之后，避免在途提交的最终结果遗漏。
- 持续运行发现 Core 会在客户端取消后继续处理 longpoll；最终实现改为持续等待同一个请求，不因空闲而取消/重建，避免占满 Core RPC 队列，服务关闭时取消。
- 定时 GBT poll 和相关配置已删除；Longpoll 回包直接应用，带过期响应检查。维护线程仅处理事件、失败退避重试、fast 到期及作业清理，空闲时不请求 GBT。
- VarDiff/suggest_difficulty 触发共享已验证模板的重新分配，发布新的作业 ID，不请求 GBT；旧作业保留原 target/难度，不延长 fast 作业到期时间。
- 重新分配保留 payload 的原始 owner，避免形成引用链；arena 完成所有分配后再转移给 Job，当前 25 项单测含反复重新分配的无泄漏检查。
- 完整配置示例、README、工具链引导和 UTF-8 编辑配置已加入。LICENSE 保留简短 GPL-3.0-only 标识及官方全文链接。
- 接续时没有仍在运行的扩展测试进程；旧 `extended-20261129-044444-0c4018` 实际已失败。16 个短生命周期实例留下的 Core longpoll 占满 RPC 线程，导致第 17 个实例启动超时。测试改为每批 4 组结束后，在隔离节点生成一块并确认旧 longpoll 全部释放；生产路径没有增加定时 GBT。
- 扩展测试逐组保存 64 组 extranonce 结果，覆盖传统与 BIP310 矿工、相同连接重复 share、错误长度和连接唯一性；ZMTP 故障后接收真实 Core rawblock 字节，并检查通知计数和恢复。
- Windows 停止专项禁用周期统计保存，保持活跃矿工/P2P/ZMQ 连接，验证停止时关闭矿工 socket 并最终落盘；暂停 submit RPC 后停止，验证候选保存、重启恢复和恰好一次统计。隐藏控制台辅助进程只向自己的子进程组发送 CTRL_BREAK。
- 配置转换支持嵌套 JSON、环境变量式 JSON 和 `.env`。修复小数难度被当作整数、重复键、布尔/数字混用、未知字段类型、RPC URL/端口优先级和错误消息泄露参数值；可先执行原生校验，校验失败不输出，已有文件不覆盖。只转换配置，不迁移旧 SQLite 或运行时状态。
- systemd、Docker/Compose 模板和安装说明位于 `deploy/`；服务创建独立状态目录，容器使用非 root UID 10001，显式设置可执行权限和停止信号。`.dockerignore` 限定构建上下文为指定 Linux 二进制与 Dockerfile。部署运行状态单独记录，不能把 YAML/INI 解析或交叉编译当作实际部署成功。

## 已有真实验证与证据

- 首次固定地址、空块/多交易 SegWit、Core 接收：`artifacts/regtest-20261129-020549-2def4a/result.json`（9 项历史里程碑）。
- 本轮扩展的持久提交/统计/peers 恢复：`artifacts/regtest-20261129-035443-8596bf/result.json`（20 项）。
- 优化构建的参数矩阵、单连接延迟采样、reorg、RPC grace、持久恢复：`artifacts/regtest-20261129-040254-64adc5/result.json`（25 项）。
- 单测当前通过 25 项：原 17 项 target/编码、地址、VarDiff、P2P framing/discovery、活动、模板/预算与重新分配生命周期，另有 4 项 peer 策略/持久化、2 项 ZMTP、1 项 mask 穷举和 1 项定时 IO 取消完成竞态。
- Chrome 浏览器 4 项检查已通过：桌面隐私/动态、390px 手机无横向页面溢出、动态失败独立恢复、UUID 登录及配置节点不可移除。初轮截图和结果：`artifacts/browser-1795895352993/`。
- 删除定时 poll 前的一轮完整修复回归：`artifacts/regtest-20261129-041513-b32e3e/result.json`（26 项）。
- **无周期 GBT 基线**：`artifacts/regtest-20261129-041944-e2f44c/result.json`，26 项通过，126.094 秒。
- 历史 27 项优化构建基线：`artifacts/regtest-20261129-042930-c05e9a/result.json`，127.297 秒；新增不请求 GBT 的 VarDiff 调整/静默下调、旧 target/计权、跨作业 hash 去重。
- **本次完整 Core 回归**：`artifacts/regtest-20261129-054527-2d3ab9/result.json`，27 项全部通过，122.390 秒；包含真实 longpoll mempool、reorg、RPC 宽限、空闲零普通 GBT、最终保存及持久恢复。
- **64 组扩展矩阵与 ZMTP**：`artifacts/extended-20261129-054130-060552/result.json`，10 项全部通过，124.515 秒；extranonce1/2 各 1–8 字节、128 个传统/BIP310 连接，以及 7 类 ZMTP 异常和正向分片恢复。
- **加强后的 Windows 停止专项**：`artifacts/shutdown-20261129-054815-bb72ff/result.json`，2 项通过，6.515 秒。活跃连接/最终统计用例停止耗时 0.484 秒；另一个用例覆盖在途提交取消、候选落盘、重启接收和计数不重复。此前加强用例的一轮因测试误读 `blocksAccepted` 字段失败，已改为实际 API 的 `totals.blocks_accepted`，并清除重启时残留的测试停止标记；只重跑受影响专项，未重复已通过的长度/ZMTP 阶段。
- **转换工具**：`artifacts/config-conversion-20261129-054314-f8478c.json`，14 项通过，含三种输入格式、原生校验门禁、不覆盖输出及错误信息隐私检查。
- **部署边界**：`artifacts/deployment-20261129-054649-14b903.json`，Compose YAML、systemd INI 和无动态解释器的 x86_64 ELF 静态检查通过；Linux 交叉编译通过。本机没有 Docker CLI/daemon 或可用 WSL/Linux 运行环境，Docker build/run、systemd 启停及 POSIX 信号尚未执行。
- **当前无轮询持续检查**：`artifacts/soak-20261129-042248.json`，91.02 秒、90 次正常采样、周期模板刷新为 0、Core 始终只有 1 个活跃 longpoll，未出现 RPC 队列溢出。
- **当前浏览器结果**：`artifacts/browser-1795897277255/result.json`，4 项全部通过。当前配置示例填入合法地址后已由 `--check-config` 验证。
- 构建/验收命令、采样边界和当前 fast 二进制校验值见 `docs/VALIDATION.md`。新的修改需要对应验证，不能复用不覆盖修改的旧证据宣称完成。
- 最新基础回归入口为 `artifacts/regtest-latest.json`，停止专项为 `artifacts/shutdown-latest.json`。`artifacts/extended-latest.json` 当前指向加强用例误读字段的失败轮；长度/ZMTP 的通过证据和修复后停止专项分别见上面两个结果，不将失败轮改写为通过。所有中间失败证据均保留。本次结束时无残留的测试 Core/矿池/Python 进程。

## 2026-11-29 接续阶段记录

### 阶段一：P2P/IPv6 故障矩阵（已通过）

- 新增 `tests/p2p_matrix.py`、`tests/p2p_harness.py` 和共享证据记录；所有测试连接隔离的真实 Core regtest。Core 同时监听 IPv4/IPv6 回环，IPv6 握手后由矿池提交的区块已被 Core 接收。
- 12 类传输/握手/消息故障分别在 IPv4 与 IPv6 验证拒绝和正常重连；6 类 addr/addrv2 非法消息也在两种传输验证全包拒绝、不产生部分候选。
- addr 与 addrv2 均验证候选去重、服务位/时间/范围过滤、IPv6 开关、候选实际连接、有效 header 胜出晋升、Core 接收完整区块、配置节点保护、129 项/重复导入拒绝、提交失败回滚、重启后失活黑名单、候选耗尽和清除黑名单后重选。失活通过停机修改隔离快照时间戳触发真实策略时钟，未等待现实一小时。
- 增加默认关闭的 `p2p.regtest_discovery`；仅 regtest 且显式给出数字回环 IP 种子时允许，候选和持久化候选只接受回环 IP。mainnet 默认策略和公网地址过滤保持原样。
- 主矩阵 `artifacts/p2p-matrix-20261129-055525-47998f/result.json`：25 项通过，77.156 秒；另一半传输组合 `artifacts/p2p-complement-20261129-055805-29fcfa/result.json`：19 项通过；配置/持久边界 `artifacts/p2p-persistence-20261129-055719-1c8022/result.json`：6 项通过。两次门禁检查有重复，合计 49 个不同场景，非 50 个不同场景。
- 持久边界覆盖不合法版本、Label 长度、非回环候选、4097 项候选和重复记录，实际启动失败且不改写原快照。当前默认完整命令已合并两种传输和这些边界；本机按上述分批证据验收，没有重复已完成阶段。新增逻辑后 Zig 单测仍为 23 项通过。

### 阶段二：BIP310 mask 与 required bits（已通过）

- 将原有位运算提取为 `src/version_rolling.zig`，生产路径仍使用相同的 16 位服务 mask。新增单测穷举 65,536 种有效子集 × 33 种 min-bit-count（2,162,688 组）；同时验证逐位 required 基底、遍历全部 required 子集的置换、禁滚动位/required 位保持和头版本组装。Zig 单测增加为 24 项通过。没有宣称穷举 65,536 × 65,536 的 required/mask 笛卡尔积。
- `tests/mask_matrix.py` 对真实 Stratum 发送 65,536 种 mask（包含所有服务 mask 外位）和 561 个位数门限边界，共 66,097 次协商，通过证据位于 `artifacts/mask-matrix-20261129-060201-f9b674/result.json` 的首项检查。该轮后续阶段被测试自身的 VarDiff 触发干扰 clean 断言，整轮状态保留 failed，不改写为通过。
- 将矩阵用例的 burst 门限调高以隔离测试变量后，只重跑 required 切换阶段：`artifacts/mask-transitions-20261129-060249-2e5a1b/result.json`，2 项通过，5.750 秒。22 个矿工、19 次 required 变化，覆盖全部 16 个可滚动位、全位、交错位和恢复零值；验证 set_version_mask、clean、旧 assignment 失效、传统矿工历史工作保留、非法版本位拒绝，以及最终滚动区块由真实 Core 接收。
- required/version 是在真实 Core GBT 上显式注入的可控模板元数据，由 ZMTP 事件刷新；未伪称 Core 自己在 regtest 发出了这些 required 组合。默认完整命令包含协商和切换两阶段，`--transitions-only` 供定点复验。

### 阶段三：慢矿机与 fanout 压力（已通过）

- 新增 `tests/fanout.py`：64 个正常矿工（传统/BIP310 各半）、8 个停止读取的连接，120 秒负载按 24/72/24 秒划分基线、受压与恢复；10 次/秒请求 ZMTP 事件刷新真实 Core 模板，在 GBT 上仅改变可控版本位以产生新分配。
- 首轮压力暴露 Windows 定时 read 取消时的已消费字节丢失风险：正常 share 停滞而通知继续。失败证据 `artifacts/fanout-20261129-060527-d0e881/result.json` 保留。先补齐成功完成与取消竞争的单测，再将 Windows 读取改为无数据消费的 AFD poll 内核超时、就绪后受取消保护的单读者 receive，避免反复取消实际 receive。单纯回收 Select 成功结果不足以解决底层返回 Canceled 的情况，后续失败轮同样保留。
- 补齐 `slow_disconnects`：队列满、写超时/排队过期的关闭只计数一次；正常连接关闭不计入。4 条慢连接仅停止读取，另 4 条使用有界超长 ID 请求制造错误响应背压（不是有效 ping 成功响应）。
- 全量通过证据：`artifacts/fanout-20261129-061654-feb393/result.json`，总计 124.453 秒；37,244 个有效非区块 share、0 stale、8 个慢连接被隔离、1,126 个已观测分配，各正常矿工收到纳入统计的全部分配。保留作业峰值 65，未超配置上限；各正常矿工最终接受 581–583 个 share（其中一个含最后的区块 share）。
- 受压阶段 share RTT p50/p95/p99 为 1.588/3.501/4.390 ms；所有正常矿工读到通知的尾部延迟 p95 为 268.655 ms，包含测试客户端每 200 ms 请求/读取节奏，不能作为纯服务端 fanout 耗时。RSS 采样约 18.13–55.80 MB；此有限时长采样不证明长期无泄漏或 ASIC 容量。
- 压力后由矿池提交的区块被 Core 接收；退出后的 `stats.json` 精确包含 37,245 个 accepted share 和 1 个 accepted block。另有 8+2 连接 15 秒预检通过：`artifacts/fanout-20261129-061608-9d826f/result.json`。
- 新增接收响应绝对截止时间和持续 share 进度断言，防止持续通知掩盖未返回的请求。Windows IO 修复后的基础/Core 与分片协议复验另列最终验证记录，不复用旧二进制结果冒充新验证。

### 阶段四：GitHub Actions 与修复后收尾验证（本地通过，托管未运行）

- `.github/workflows/regtest.yml` 配置 Windows/Ubuntu 双矩阵，顺序执行固定工具下载校验、构建/单测、真实 Core/P2P/IPv6/mask/扩展回归和 fanout；Linux 另含 Compose 校验、Docker 构建及可执行入口冒烟。Actions 固定 commit SHA，失败仍收集允许的结果和日志。
- push/PR 默认 16+4、30 秒；定时和手动默认 64+8、120 秒。`scripts/ci.py` 提供相同本地入口；官方归档 SHA256 固定在工具链元数据中。Windows Core 归档下载、哈希与版本入口已实际验证，未接触已安装节点数据。
- actionlint 1.7.12 校验通过；CI 收集器 1 项测试通过，覆盖排除配置、钱包、运行时数据、开发会话和递归收集。CI 入口实际跑通 `artifacts/fanout-20261129-062337-dc6c1a/result.json` 的 16+4、30 秒压力。
- 修复后的 Windows IO 二进制：25 项单测、debug/fast 与 Linux musl 交叉构建通过。真实 Core 基础回归 `artifacts/regtest-20261129-061932-cbb72e/result.json`：27 项，122.282 秒；`artifacts/zmtp-20261129-062013-393949/result.json`：8 项，54.282 秒；`artifacts/shutdown-20261129-062107-3def3a/result.json`：2 项，6.516 秒，全部通过。
- 首次 GitHub 托管 Ubuntu real-core 运行在启动后发生连接重置。日志定位为 Zig 0.17.1 POSIX Threaded 后端对非空 connect timeout 直接 panic；Windows 原有分支不受影响。`runtime.connect` 已改为 POSIX 使用标准库支持的无 timeout connect，并新增 loopback 连接回归测试；本机 26 项单测与 Linux musl 交叉构建通过，Linux 实际运行需由修复后的工作流确认。
- 本地 CI 状态另见 `artifacts/ci-validation-20261129-dc6c1a.json`。仓库快照 `9d1e045` 已推送 `origin/main`；本次修复提交后的 GitHub 托管运行尚待验收。Linux/POSIX 实际运行、Docker 构建/启停结果不计为本机已通过。

### 阶段五：RPC 就绪状态竞态与源码快照（2026-11-29）

- GitHub 运行 `46202401639` 的 Ubuntu real-core 已通过，Windows real-core 在 `regtest.py:511` 因故障期间 `/readyz` 返回成功而失败。已用真实 Core 和可控响应顺序复现：RPC 故障仍生效时，迟到的 Longpoll 成功响应可将 503/false 改回 200/true。
- Engine 为普通刷新和 Longpoll 请求记录故障代次，故障处理与模板发布串行化；故障前请求的成功结果不能恢复就绪、重置宽限期或发布作业，只触发新请求重试。`/readyz` 状态码、JSON 就绪值和 RPC 状态来自同一次引擎快照。
- 新增 Zig 回归覆盖两条成功路径、连续故障、过期作业及新请求恢复；`tests/rpc_readiness.py` 通过事件控制真实 RPC 响应交错，分别验证 Longpoll 和事件刷新路径，共 4 项。该集成测试先在旧二进制上触发同一错误，再在修复后二进制上通过，已加入 Windows/Ubuntu 的 CI protocol 阶段及结果收集白名单。
- 本机验证全部通过：31 项 Zig 单测、格式、Debug/ReleaseFast、Linux musl 交叉构建、配置转换 14 项、完整真实 Core 基础回归 27 项、P2P/IPv6 矩阵、65,536 种掩码及 561 个位数边界、64 组 extranonce、ZMTP 异常/分片/恢复和 Windows 控制事件；16+4、30 秒 fanout 压力及压力后真实 Core 出块接收通过。Linux 实际运行与容器验收仍由对应提交的托管工作流确认。
- 当前快照也纳入工作区原有的 Docker 下划线主机名兼容修复、4 项网络测试及 Umbrel 部署说明，均随本次构建/回归一起验证。以单个新提交记录并推送源码快照；测试产物、构建输出、缓存、工具链、依赖目录、运行数据和私有配置均不进入 Git 提交。
- 本轮本地证据：`artifacts/rpc-readiness-20261129-080031-0e3651/result.json`、`artifacts/regtest-20261129-080038-dfbb60/result.json`、`artifacts/p2p-matrix-20261129-080241-4517b9/result.json`、`artifacts/mask-matrix-20261129-080507-b471e0/result.json`、`artifacts/extended-20261129-080517-5e54dd/result.json`、`artifacts/fanout-20261129-080734-82e2e5/result.json`；证据文件仅保留本地，不随源码快照提交。

## 继续开发的明确未完成项

1. 本轮 P2P/IPv6 隔离故障矩阵已通过，范围和真实证据见阶段一；公网多地域长时间发现仍未作为本地 regtest 的验收结论。
2. extranonce 64 组、mask 穷举及 required 切换已通过；64+8、120 秒 fanout 压力通过，范围见阶段二/三。更长时间、多主机及真实 ASIC 压力仍不能由该本机采样替代。
3. 已完成 ZMTP 异常握手、分片超时、rawblock、未知主题和恢复；继续补协议剩余边界与长时间故障恢复压力。
4. 配置转换 14 项、Windows CTRL_BREAK 两项集成已通过；旧 SQLite/运行时状态转换未实现。部署文件已加入，Linux/POSIX、systemd/Docker 启停恢复与 Windows 其他控制事件仍需目标环境实测。
5. Linux 和真实 ASIC 兼容验收；本机单连接延迟仅是采样，不能推导多矿机容量或性能提升。

完整移植仍有上述待办。每个阶段保持简短中文进度更新，持续完成已授权工作，不用文档总结替代实现和验证。
