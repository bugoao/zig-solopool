# CI 工作流

仓库使用固定工具链和固定 Action 提交 SHA。工作流结果与源码提交关联，回归日志和允许的测试结果通过 Actions artifact 提供。

## 工作流分工

| 文件 | 触发方式 | 内容 |
| --- | --- | --- |
| [ci.yml](ci.yml) | Push、Pull Request、手动 | Ubuntu 构建、单测、配置转换及 Docker 内实际挖矿、停止与恢复 |
| [regtest.yml](regtest.yml) | main Push、Pull Request、手动、定时 | Windows / Ubuntu 真实 Core 协议矩阵及 fanout；Linux 另检查容器 |
| [ghcr-build.yml](ghcr-build.yml) | main Push、`v*` 标签、手动 | 构建 Linux amd64 镜像并发布到 GHCR |

构建与回归使用 `contents: read`；镜像发布额外使用 `packages: write`。同分支的新运行可取消旧运行；跨平台回归关闭矩阵 fail-fast，一侧失败不会取消另一侧。

## 跨平台回归

`regtest.yml` 在 `windows-latest` 和 `ubuntu-24.04` 上分别执行：

1. 下载 Zig 0.17.1 和 Bitcoin Core 31.1，验证固定 SHA256 与版本。
2. 校验格式、报告收集器和 Zig 单测，构建 Debug、ReleaseFast 及 Linux musl 程序。
3. 运行配置转换、反代认证、日志与旧状态恢复、RPC 就绪竞态、512 连接 I/O、真实 Core、P2P/IPv6、版本掩码和扩展回归。
4. 检查慢连接 fanout、恢复和最终区块接收。
5. Linux 上校验 Compose、构建镜像、检查非 root 和镜像内二进制，验证实际挖矿出块、健康检查、Docker SIGTERM 与挂载状态恢复。
6. 无论前面成功或失败，收集并上传允许的结果和日志，保留 14 天。

默认 Push / PR 压力为 16 个正常矿工、4 个慢连接、30 秒。周日 03:00 UTC 定时运行和手动默认配置使用 64+8、120 秒；手动关闭 `full_stress` 可选择短压力。每个回归 job 最长 30 分钟。

测试使用独立 regtest datadir 和随机回环端口。发现测试只接受明确的回环种子；IPv6 场景需要 runner 提供回环 IPv6。

## 镜像发布

镜像名称按当前仓库 owner/name 转为小写生成，本仓库对应 `ghcr.io/bugoao/zig-solopool`。工作流生成 `sha-*` 标签和适用的 Git 标签 / 语义版本标签；`latest` 仅由 main 或符合版本规则的发布标签更新。

部署时选用已经成功发布的标签或镜像 digest，不把 Git 提交 SHA 当成镜像 digest。GHCR 构建是独立工作流，部署者应同时查看测试结果和镜像发布结果。

## 本地入口与报告

本地执行同一阶段：

```sh
python scripts/ci.py --stage install
python scripts/ci.py --stage build
python scripts/ci.py --stage protocol
python scripts/ci.py --stage fanout
python scripts/ci.py --stage collect
```

Windows / Linux x86_64 的程序路径由安装器自动选择。`--stage fanout --full` 启用长压力；`collect` 不要求预先安装工具链。

Linux Docker 运行验证使用 `python scripts/ci.py --stage container`；需要本机 Docker daemon，并使用隔离的 regtest 数据、随机端口和一次性容器。

报告收集采用白名单，仅复制测试摘要、结果和执行日志。配置、钱包、运行数据、浏览器实例元数据和开发会话不会被整体打包。源码仓库也不提交这些生成文件。

单项测试与环境说明见[测试指南](../../docs/VALIDATION.md)，部署流程见[部署与运维](../../deploy/README.md)。
