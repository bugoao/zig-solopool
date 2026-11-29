# Umbrel 主网部署

此部署将矿池容器接入 Bitcoin 应用所在的 Docker 网络，使用独立数据卷保存统计、节点状态和区块候选。镜像由本仓库的 GHCR 工作流发布，选择已完成构建对应的镜像标签或 digest。

## 准备本地部署目录

在仓库根目录执行，将模板复制到 Git 忽略的部署目录中：

```sh
mkdir -p deploy/local/umbrel
cp docker-compose.umbrel.yml deploy/local/umbrel/compose.yaml
cp config.umbrel.json deploy/local/umbrel/config.umbrel.json
cd deploy/local/umbrel
```

后续命令在这个目录执行。编辑本地 `compose.yaml`，将 `image` 替换为实际发布的镜像，例如：

```yaml
image: ghcr.io/bugoao/zig-solopool@sha256:REPLACE_WITH_PUBLISHED_IMAGE_DIGEST
```

也可使用工作流生成的实际 `sha-*` 标签。镜像 digest 与 Git 提交 SHA 不同，应从发布的镜像信息中取得。

编辑本地 `config.umbrel.json`，填写 RPC 认证、主网固定收款地址和管理 UUID。HTTPS 反代默认支持 `$host` 和 Host 改写，无需填写 `api.public_origin`；如需严格固定管理来源，可选设置该字段，见[反代配置](REVERSE-PROXY.md)。仓库中的同名文件只作为公开模板，不填写真实凭据。

## Bitcoin 容器网络

确认 Bitcoin Core 与矿池加入同一网络。示例使用 `umbrel_main_network`；如果部署中的网络名称不同，同步调整 `compose.yaml` 的网络配置。

```sh
docker network inspect umbrel_main_network \
  --format '{{range .Containers}}{{.Name}} {{.IPv4Address}}{{"\n"}}{{end}}'
```

将 RPC、P2P 和可选 ZMQ 的主机部分设为实际 Bitcoin 容器 DNS 名称。配置示例使用 `bitcoin_bitcoind_1`，带下划线的 Docker 名称可以直接使用。端口必须与 Core 的实际监听一致。

Core 需要完成主网同步，允许来自共享网络的 RPC 请求。P2P 和 ZMQ 如需跨容器使用，也必须监听可达地址；Bitcoin 容器自己的 `127.0.0.1` 对其他容器不可达。

## 检查与启动

```sh
docker compose -f compose.yaml config --quiet
docker compose -f compose.yaml pull
docker compose -f compose.yaml run --rm zig-solopool \
  --config /etc/zig-solopool/config.json --check-config
docker compose -f compose.yaml up -d
docker compose -f compose.yaml ps
docker compose -f compose.yaml logs --tail=100 -f zig-solopool
```

`--check-config` 不连接 Core。启动后检查就绪与矿机接入：

```sh
curl -fsS http://127.0.0.1:7152/healthz
curl -fsS http://127.0.0.1:7152/readyz
```

先用一台矿机连接 Umbrel 主机的 Stratum 端口，确认作业、worker 与 share 统计，再扩大接入。示例发布 `3333` 和 `7152`；按实际 LAN 与管理访问范围限制端口。矿机只需要 Stratum，Core RPC 和 ZMQ 不作为公网服务发布。

## 更新、备份与恢复

正常停止后备份本地配置及整个 `zig-solopool-data` 卷。升级时替换为已发布的新镜像标签或 digest，再拉取并重建容器：

```sh
docker compose -f compose.yaml pull
docker compose -f compose.yaml up -d
docker compose -f compose.yaml logs --tail=100 zig-solopool
```

回滚时恢复先前的镜像引用，并核对配置兼容性。保留命名卷；日常停止使用 `docker compose -f compose.yaml stop`，不使用 `down -v`。

重新启动后确认统计、peer 状态及 pending/failed 区块记录仍然存在。服务以 UID/GID 10001 运行，配置文件必须可读，数据卷必须可写。

连接、DNS 和权限问题见[部署与运维](README.md)，登录来源问题见[HTTPS 与反向代理](REVERSE-PROXY.md)。
