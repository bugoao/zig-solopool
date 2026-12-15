# GitHub Actions

两个工作流均只接受手动触发。在 Actions 页面选择工作流和分支或标签，再点击 **Run workflow**。推送和拉取请求不会触发这些工作流。

| 工作流 | 内容 | 发布行为 |
| --- | --- | --- |
| [Build Zig SoloPool](ci.yml) | 使用仓库指定的 Zig 版本在 Windows x64 和 Linux x86_64 上编译 | 不发布制品 |
| [Build and push GHCR image](ghcr-build.yml) | 构建 Linux amd64 镜像 | 推送到 GHCR |

## 镜像标签

镜像路径为 `ghcr.io/<仓库所有者>/<仓库名>`，名称转为小写。每次发布都会生成 `sha-*` 标签。只有从 `main` 分支或形如 `v1.2.3` 的正式版本标签运行时才更新 `latest`。需要固定部署版本时，请使用镜像摘要（digest）。

## 本地验证

编译工作流不运行自动回归。Bitcoin Core regtest 和其他测试在本地按[验证说明](../../docs/VALIDATION.md)执行。容器部署请参阅[部署说明](../../deploy/README.md)。
