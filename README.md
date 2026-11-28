# Zig SoloPool

固定收款地址的 Bitcoin Stratum V1 独挖矿池。生产程序使用 Zig 0.17.1 标准库，集成 Bitcoin Core RPC、longpoll、P2P 快速作业、ZMTP/SUB、中文 dashboard 和 UUID 认证的节点管理。

矿机用户名只标识 worker；全部 coinbase 收款由 `coinbase.address` 决定。公开页面与 `/api/config` 不输出收款地址、Stratum 主机名、IP 或端口。新区块动态按首次接收时间展示区块 hash 和匿名 Peer ID，真实 peer 地址需登录管理页后查看。

## 构建与运行

Windows x64 / PowerShell：

```powershell
$zig = ./scripts/bootstrap.ps1
& $zig build test
& $zig build -Doptimize=fast
Copy-Item config.example.json config.local.json
# 编辑 config.local.json 的节点认证信息、固定收款地址及监听设置。
& ./zig-out/bin/zig-solopool.exe --config config.local.json --check-config
& ./zig-out/bin/zig-solopool.exe --config config.local.json
```

其他平台使用 `docs/toolchain.json` 中的官方 0.17.1 工具链。Zig 0.17 的优化选项为 `debug`、`safe`、`fast`、`small`。开发现场与已验证边界见 [DEVELOPMENT.md](DEVELOPMENT.md)。

默认 dashboard 为 `http://127.0.0.1:7152/`；应通过运行中的 API 服务访问页面，直接打开 HTML 文件无法请求同源 API。

## 配置

`config.example.json` 列出了 RPC、extranonce、difficulty/VarDiff、连接队列、P2P 和运行预算。示例默认使用 `rpc_user` / `rpc_password`；填入 Core 对应的认证信息和固定收款地址后运行。若改用 cookie，设置 `rpc_cookie_file` 为文件路径；**非空 cookie 路径优先于用户名/密码**。Core 必须启用 RPC，完成同步，网络与创世块必须匹配配置。ZMQ 可选，例如 Core 设置 `zmqpubhashblock=tcp://127.0.0.1:28332`，对应 `bitcoind.zmq_block_urls` 填入该地址。

`stratum.extranonce1_size` / `extranonce2_size` 的单位为字节，范围均为 1–8，默认 4 / 8。`difficulty.default` 为连接初始难度，`min` / `max` 限定 VarDiff 范围；`target_time_secs` 为目标 share 间隔，`retarget_time_secs` 为调整周期，其他字段控制 burst、平滑和单次上下调幅度。新难度在后续作业分配时生效，历史作业保持原分配目标。

难度调整会重新分配已有的验证模板，使用新的作业 ID，独立于 Core 是否产生新模板；该过程不额外请求 GBT。

模板更新由事件触发，不进行定时 GBT poll。启动时获取一次 GBT，随后 longpoll 持续等待区块或 mempool 模板变化并直接应用结果；P2P 抢先发布 header 快速作业，ZMQ 和区块提交结果可触发直接 GBT。只有请求失败时进行退避重试，fast 作业到期时进行一次回退刷新。longpoll 空闲等待不按普通 RPC 超时取消，关闭服务时可取消并回收请求。配置不再使用周期 poll 或 longpoll 空闲超时参数。

`stratum.listen_addr` / `listen_port` 控制矿机接入；连接信息由管理员另行提供。旧 `stratum.public_url` 配置仍可读取，但不再提供给公开 API。`api.listen_addr` / `listen_port` 控制 Web 服务。两者默认仅监听本机，需远程连接时修改对应监听地址。

要启用节点管理，使用 `[guid]::NewGuid().ToString()` 生成 UUID，填入 `api.p2p_fast_peer_uuid` 后启动。总览的管理按钮跳转至 `/p2p-fast-peers`，在登录表单输入 UUID。UUID 不放在 URL 中；服务用 HttpOnly / SameSite 会话和 CSRF 令牌保护修改操作。`null` 表示关闭管理入口，P2P 新区块动态仍可读取。

自动发现默认仅在 mainnet、P2P 已启用且配置管理 UUID 时启用；regtest 可连接明确配置或手动添加的本机 peer。隔离 regtest 可显式设置 `p2p.regtest_discovery=true`，并在 `discovery_seeds` 中填写数字回环 IP 种子；该模式的种子和候选仅接受回环 IP，不使用公网发现。开关默认关闭，非 regtest 或缺少回环种子时配置校验失败。

新区块动态保留进程内最近 64 个有效播报，公开接口返回最近 8 个，页面显示最近 4 个；同一 hash 保留首次来源和时间，Core 模板确认后更新状态，重启后清空。

## 验证与本地检查

```powershell
& $zig build
python tests/regtest.py
python tests/dev_server.py --api-port 7152
```

`regtest.py` 使用真实 Core v31.1.0、随机本机端口和隔离 datadir，输出 `artifacts/regtest-latest.json`。`dev_server.py` 创建单独的可交互 regtest 实例，打印页面地址及随机 UUID，默认运行两小时；元数据在 `artifacts/dev-latest.json`。两种工具均不使用已有节点的数据目录。

可选 `node tests/browser.cjs` 使用已安装的 `playwright-core` 和 Chrome 检查当前开发实例的桌面/手机布局、动态错误恢复与管理登录。也可用 `SOLOPOOL_PLAYWRIGHT_MODULE` 指定测试依赖路径，或 `SOLOPOOL_BROWSER` 指定浏览器程序。测试结果和截图均写入 `artifacts/`。

`data/` 包含统计历史、节点设置与候选区块持久队列；迁移实例时应保留该目录。`--run-for SECONDS` 提供可复现的正常关闭路径，后台线程退出后保存最终统计。

专项回归：`python tests/p2p_matrix.py` 检查 IPv4/IPv6、发现和持久化故障；`python tests/mask_matrix.py` 穷举协商 mask 并验证 required 切换；`python tests/fanout.py --seconds 120 --miners 64 --slow 8` 检查慢读取连接下的分配、share 与恢复。三者均使用隔离的真实 Core regtest，可通过 `--bitcoind`、`--pool` 指定程序；本机采样不代表 ASIC 或多主机容量。

Windows/Linux GitHub Actions 配置见 [工作流说明](.github/workflows/README.md)，本地入口为 `scripts/ci.py`。托管 runner 的实际运行状态与本地通过结果分别记录。

## 配置转换与部署

`scripts/convert-config.py` 支持嵌套 JSON、环境变量键名的 JSON 和 `.env`，输出原生配置。没有原固定收款地址时必须通过 `--payout` 明确指定。建议总是传入 `--pool`，由程序先校验临时配置；校验失败不写输出文件，已有文件也不会被覆盖。

```powershell
python scripts/convert-config.py old-config.json config.local.json --payout YOUR_FIXED_ADDRESS --pool zig-out/release-fast/bin/zig-solopool.exe
# 也可将第一个参数改为旧 .env；跨网络迁移时显式传入 --network。
```

工具仅转换配置，不迁移 SQLite、旧统计、节点状态或候选区块文件。`DATABASE_PATH` 只用于推导数据目录并列入复核清单；其他未支持或已移除参数也仅打印参数名。首次运行前使用独立的新数据目录，并复核 skipped 清单、网络、收款地址、RPC 认证、监听设置和 P2P 节点。`.env` 支持简单引号、`export` 和行尾注释，不执行变量插值或 shell 命令。

Windows 支持控制台 Ctrl+C/Ctrl+Break；POSIX 已接入 SIGINT/SIGTERM/SIGHUP。停止时提交线程持久化剩余候选，所有后台线程退出后保存最终统计。Windows Ctrl+Break 集成测试的结果与 Linux 尚未实测的边界见 `docs/VALIDATION.md`。

Linux 构建、systemd 服务和 Docker Compose 的安装及配置步骤见 [部署说明](deploy/README.md)。Docker 与 systemd 在目标平台上的启动、停止和恢复仍需实际验收。

## API

公开：`/api/config`、`/api/stats`、`/api/workers`、`/api/shares`、`/api/blocks`、`/api/info/chart`、`/api/p2p/activity`、`/healthz`、`/readyz`。保留 `/api/pool`、`/api/network`、`/api/info` 和固定地址范围内的 `/api/client/:address/...` 查询。

登录后：`/api/p2p-fast/peers`、`peers/import`、`peers/export`、`peers/probe`、`auto`、`auto/blacklist` 和带真实地址的 `activity`。修改请求使用页面创建的 CSRF 令牌及同源 Origin。

许可证：[GPLv3](LICENSE)。
