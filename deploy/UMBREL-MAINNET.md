# Umbrel 主网部署

此部署使用已经发布到 GHCR 的 Linux x86_64 镜像。先在 `docker-compose.umbrel.yml` 中替换镜像 owner、repository 和 release SHA，再在 `config.umbrel.json` 中填写 RPC 密码、主网收款地址和管理 UUID。不要把真实配置提交到仓库。

## 部署前检查

确认 Bitcoin Core 与矿池容器加入同一个 `umbrel_main_network`。先查看实际容器名称：

```sh
docker network inspect umbrel_main_network \
  --format '{{range .Containers}}{{.Name}} {{.IPv4Address}}{{"\n"}}{{end}}'
```

配置中的 RPC、P2P 和 ZMQ 地址必须使用 Bitcoin 容器在该网络中的 DNS 名称。Bitcoin Core 需要允许来自该网络的 RPC，并让 `hashblock` ZMQ 发布地址可被矿池容器访问；仅监听 Bitcoin 容器自身的 `127.0.0.1` 不够。

填写配置后先执行检查：

```sh
docker compose -f docker-compose.umbrel.yml run --rm zig-solopool \
  --config /etc/zig-solopool/config.json --check-config
```

检查通过后启动：

```sh
docker compose -f docker-compose.umbrel.yml pull
docker compose -f docker-compose.umbrel.yml up -d
docker compose -f docker-compose.umbrel.yml ps
```

## 启动时出现 InvalidHostName

旧镜像使用 Zig 的 RFC 1123 主机名校验，会拒绝 `bitcoin_bitcoind_1` 等带下划线的 Docker 容器名。首次 RPC 请求失败后程序退出，`restart: unless-stopped` 会反复启动容器。修复后的程序允许 HTTP RPC、P2P 和 ZMQ 使用这些名称，并保留 DNS 标签长度及其他字符检查。

暂时无法更新镜像时，用上面的 `docker network inspect` 命令查出 Bitcoin 容器在 `umbrel_main_network` 中的 IPv4 地址，将 `config.umbrel.json` 中这三个地址的主机部分全部替换为该 IP：

```json
{
  "bitcoind": {
    "rpc_url": "http://BITCOIN_CONTAINER_IP:8332",
    "p2p_fast_peer": "BITCOIN_CONTAINER_IP:8333",
    "zmq_block_urls": ["tcp://BITCOIN_CONTAINER_IP:28332"]
  }
}
```

这只是合并到原配置的片段，保留原有认证等字段；端口使用 Core 实际监听的值。`BITCOIN_CONTAINER_IP` 必须替换为真实 IP。仅修改 RPC 地址仍会在 P2P 或 ZMQ 初始化时失败。保存后重建矿池容器，使配置挂载重新生效：

```sh
docker compose -f docker-compose.umbrel.yml up -d --force-recreate zig-solopool
docker compose -f docker-compose.umbrel.yml logs --tail=100 -f zig-solopool
```

容器 IP 可能在 Bitcoin 容器重建后变化；长期部署应更新到包含修复的镜像，或为 Bitcoin 容器配置不含下划线的稳定网络别名。`--check-config` 只检查配置内容，不会连接 Core，不能替代启动和 `/readyz` 验收。

## 上线验收

确认两个端口可用，并确认 Core 已同步且矿池 ready：

```sh
curl -fsS http://127.0.0.1:7152/healthz
curl -fsS http://127.0.0.1:7152/readyz
docker compose -f docker-compose.umbrel.yml logs --tail=200 zig-solopool
```

先用一台矿机连接 `Umbrel 主机:3333`，确认收到作业和 share 被接受，再扩大矿机数量。观察 `/api/stats`、`/api/workers`、Core 日志和 `data/stats.json`。测试停止和重新启动后，应确认统计、peer 状态以及 pending/failed 区块目录仍然存在且只计数一次。

`7152` 同时提供 dashboard、公开查询和节点管理入口。生产环境应使用 Umbrel 防火墙或反向代理限制它的访问范围；矿机只需要访问 `3333`，不要把 RPC `8332` 或 ZMQ `28332` 发布给外部网络。

## 回滚与数据

升级时只替换镜像 SHA，保留 `zig-solopool-data` 卷。回滚时恢复上一个已验证的 SHA 后执行 `docker compose ... up -d`。不要使用 `down -v`，它会删除持久化统计、peer 状态和待提交区块。
