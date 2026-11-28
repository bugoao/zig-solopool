# 部署模板

当前已在 Windows 构建并交叉编译 Linux x86_64-musl 二进制；systemd、Docker 和 Linux 信号路径需要在目标 Linux 主机实际验收。模板存在或交叉编译成功不表示已部署运行。

## Linux 二进制

在项目根目录使用 Zig 0.17.1：

```powershell
$zig = ./scripts/bootstrap.ps1 -VerifyOnly
& $zig build -Dtarget=x86_64-linux-musl -Doptimize=fast -p zig-out/linux
```

Linux 主机也可用同版本 Zig 执行最后一条构建命令。产物为 `zig-out/linux/bin/zig-solopool`。模板使用 x86_64；其他架构需重新选择 target 并调整 Compose 的 `platform`。

## systemd

以下安装命令在目标 Linux 主机以 root 执行。先从根目录 `config.example.json` 复制并编辑独立的 `config.local.json`，填写真实 RPC 认证和固定收款地址。将 `runtime.data_dir` 设为 `/var/lib/zig-solopool`。根据矿机所在网络设置 Stratum 监听地址；API 可继续仅监听 `127.0.0.1`。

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

已有 `zigpool` 用户时跳过创建。`StateDirectory` 由 systemd 创建并交给服务用户。配置文件须允许该用户读取；使用 RPC cookie 时还须给予相应只读权限。停止使用 `systemctl stop zig-solopool`，服务发送 SIGTERM，最多等待 30 秒；目标主机需确认正常退出以及最终 `stats.json` 和候选队列落盘。

## Docker Compose

先构建上面的 Linux 二进制。项目根目录必须存在已填写的 `config.local.json`；Compose 不会在文件缺失时自动创建目录。容器配置至少调整：

```json
{
  "stratum": { "listen_addr": "0.0.0.0", "listen_port": 3333 },
  "api": { "listen_addr": "0.0.0.0", "listen_port": 7152 },
  "runtime": { "data_dir": "/data" }
}
```

这是需要合并到完整配置的片段。容器内两个服务都须监听 `0.0.0.0` 才能通过端口映射访问；Compose 对宿主机的发布默认限定为 `127.0.0.1`。LAN 矿机接入时，将 Stratum 的宿主绑定改为指定 LAN 地址，并按实际网络配置防火墙。

容器内的 `127.0.0.1` 指容器自身。若 Core 在宿主机，RPC/P2P/ZMQ 地址应使用容器可达的地址，例如模板配置的 `host.docker.internal`；Core 的监听、RPC 授权和防火墙也须允许该网络。不要只替换主机名而保留仅绑定宿主机回环的 Core 服务。

```sh
docker compose -f deploy/compose.yaml config --quiet
docker compose -f deploy/compose.yaml build
docker compose -f deploy/compose.yaml run --rm pool --config /etc/zig-solopool/config.json --check-config
docker compose -f deploy/compose.yaml up -d
docker compose -f deploy/compose.yaml logs -f pool
docker compose -f deploy/compose.yaml stop
```

镜像以 UID/GID 10001 运行。挂载配置须可由该 UID 读取；限制包含认证信息的配置文件的宿主访问权限。命名卷 `pool-data` 保存 `/data`；已有卷须允许 UID 10001 写入。`.dockerignore` 仅允许部署 Dockerfile 和指定 Linux 二进制进入构建上下文，排除本地配置、测试 artifacts 和工具链。

容器使用 exec 形式 ENTRYPOINT，SIGTERM 直接送到矿池，Compose 等待 30 秒。不要用删除数据卷的命令作为日常停止操作。实际验收应检查 `/readyz`、矿机连接、Core 接收区块、停止后最终统计和重启恢复；当前开发机没有 Docker daemon 或可用 WSL，尚未执行这些部署验收。
