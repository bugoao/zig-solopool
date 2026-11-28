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
