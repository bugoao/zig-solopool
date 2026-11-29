# 部署与运维

本文说明 Linux 二进制、systemd 和 Docker Compose 的部署方式。容器网络部署另见 [Umbrel 主网部署](UMBREL-MAINNET.md)，HTTPS 管理入口见[反向代理配置](REVERSE-PROXY.md)。

## 部署准备

准备已同步并启用 RPC 的 Bitcoin Core、固定收款地址，以及可持久化的数据目录。矿池和 Core 的网络必须一致。根据实际部署配置 RPC、P2P 和可选 ZMQ 地址；监听地址、凭据和文件权限见[配置指南](../docs/CONFIGURATION.md)。

从 [config.example.json](../config.example.json) 复制生成 `config.local.json`。配置检查与服务就绪是两个步骤：`--check-config` 验证参数，启动后通过 `/readyz` 确认运行状态。

## Linux 二进制

使用 Zig 0.17.1，在仓库根目录构建 Linux x86_64-musl 程序：

```sh
zig build -Dtarget=x86_64-linux-musl -Doptimize=fast -p zig-out/linux
./zig-out/linux/bin/zig-solopool --version
./zig-out/linux/bin/zig-solopool --config config.local.json --check-config
```

Windows 可使用 `scripts/bootstrap.ps1` 返回的 Zig 路径，以 PowerShell 的 `& $zig build ...` 执行相同构建。其他架构需要选择对应 target；Compose 示例的 `platform` 也应同步调整。

## systemd

将 `runtime.data_dir` 设置为 `/var/lib/zig-solopool`。按矿机网络配置 Stratum 监听，API 可保留 `127.0.0.1` 并由反代提供外部访问。

以下安装命令在目标 Linux 主机以 root 执行；已有 `zigpool` 用户时跳过创建：

```sh
useradd --system --user-group --home-dir /var/lib/zig-solopool --shell /usr/sbin/nologin zigpool
install -d -m 0755 /opt/zig-solopool
install -d -m 0750 -o root -g zigpool /etc/zig-solopool
install -m 0755 zig-out/linux/bin/zig-solopool /opt/zig-solopool/zig-solopool
install -m 0640 -o root -g zigpool config.local.json /etc/zig-solopool/config.json
install -m 0644 deploy/zig-solopool.service /etc/systemd/system/zig-solopool.service
runuser -u zigpool -- /opt/zig-solopool/zig-solopool --config /etc/zig-solopool/config.json --check-config
systemd-analyze verify /etc/systemd/system/zig-solopool.service
systemctl daemon-reload
systemctl enable --now zig-solopool
journalctl -u zig-solopool -f
```

systemd 通过 `StateDirectory` 创建服务数据目录并交给服务用户。配置必须允许该用户读取；RPC cookie 也需要相应读取权限。

日常操作：

```sh
systemctl status zig-solopool
systemctl restart zig-solopool
systemctl stop zig-solopool
```

服务使用 SIGTERM 正常关闭，最多等待 30 秒。检查日志中的停止流程以及数据落盘情况，不使用强制结束代替日常停止。

## Docker Compose

先构建 `zig-out/linux/bin/zig-solopool`，再准备完整的 `config.local.json`。容器中的监听和数据路径至少包含：

```json
{
  "stratum": { "listen_addr": "0.0.0.0", "listen_port": 3333 },
  "api": { "listen_addr": "0.0.0.0", "listen_port": 7152 },
  "runtime": { "data_dir": "/data" }
}
```

将片段合并到完整配置。Compose 示例把宿主端口绑定到 `127.0.0.1`；LAN 矿机接入时，将 Stratum 的宿主绑定改为指定 LAN 地址。API 可继续只向本机反代开放。

容器内 `127.0.0.1` 指容器自身。Core 位于宿主机时，可使用示例中的 `host.docker.internal`，同时让 Core 的监听、RPC 授权和防火墙允许相应连接；Core 位于其他容器时，使用共享 Docker 网络中的 DNS 名称。

```sh
docker compose -f deploy/compose.yaml config --quiet
docker compose -f deploy/compose.yaml build
docker compose -f deploy/compose.yaml run --rm pool --config /etc/zig-solopool/config.json --check-config
docker compose -f deploy/compose.yaml up -d
docker compose -f deploy/compose.yaml logs -f pool
```

配置以只读方式挂载，文件不存在时不会自动创建目录。镜像使用 UID/GID 10001；配置须可读，`/data` 命名卷须可写。构建上下文仅包含 Dockerfile 和目标 Linux 二进制，不包含本地配置、工具链或测试数据。

## 上线检查

1. 从运行环境访问 `/healthz` 与 `/readyz`，确认就绪返回 200。
2. 连接一台矿机，确认收到作业、worker 出现、share 被接受。
3. 启用 P2P / ZMQ 时检查握手及新区块事件，确认 RPC 能获取权威模板。
4. 测试正常停止与重启，确认统计、节点设置和候选队列恢复。
5. 再按实际矿机数量扩大接入，观察连接数、发送队列、RPC 错误和资源使用。

```sh
curl -fsS http://127.0.0.1:7152/healthz
curl -fsS http://127.0.0.1:7152/readyz
```

`/healthz` 正常而 `/readyz` 返回 503 时，应检查 Core 连接、链同步、作业获取及数据目录状态。主网没有找到区块时，不能仅靠 share 计数判断真实区块接收；可用[隔离 regtest 回归](../docs/VALIDATION.md) 验证完整提交路径。

## 备份、升级与回滚

正常停止后备份完整 `runtime.data_dir`，包括统计、peer 状态和 `pending-blocks/`、`failed-blocks/`。备份配置与数据时保持访问权限，不将其提交到源码仓库。

二进制部署保留上一版本程序，替换后重新执行配置检查再启动。容器部署选择已经发布的 `sha-*` 镜像标签，或使用明确的镜像 digest；保留原数据卷并重建容器。回滚时恢复上一版本程序或镜像，并核对配置与数据兼容性。

日常停止使用 `docker compose -f deploy/compose.yaml stop`。升级和回滚不删除数据卷；`down -v` 会删除持久数据，不用于日常运维。

## 常见问题

| 现象 | 检查项 |
| --- | --- |
| Core 连接被拒绝或超时 | RPC 监听、端口、容器网络、授权和防火墙 |
| `ChainMismatch` / `InitialBlockDownload` | 配置网络与 Core 一致，并等待节点同步 |
| `InvalidHostName` | 使用当前二进制，检查 DNS 名称和 endpoint 格式 |
| 管理登录来源错误或操作返回 403 | 外部 Origin、代理 Host、`api.public_origin` 及 CSRF；见[反代说明](REVERSE-PROXY.md) |
| 登录尝试返回 429 | 等待限流窗口结束后再试 |
| 数据目录写入失败 | 服务用户或容器 UID 的目录权限及挂载模式 |
