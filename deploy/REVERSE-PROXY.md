# HTTPS 与反向代理

Web 页面和 `/api/` 应在同一个外部 Origin 下提供服务。Origin 是协议、主机名和可选端口，例如 `https://pool.example.com` 或 `https://pool.example.com:8443`，不包含路径或尾部 `/`。

## 矿池配置

为管理入口显式设置浏览器实际访问的 Origin：

```json
{
  "api": {
    "listen_addr": "127.0.0.1",
    "listen_port": 7152,
    "public_origin": "https://pool.example.com",
    "p2p_fast_peer_uuid": "REPLACE_WITH_YOUR_MANAGEMENT_UUID"
  }
}
```

将片段合并到私有配置并填写真实值。代理运行在另一容器或主机时，监听地址应改为代理可达的地址，并限制后端访问范围。

`public_origin` 配置后，登录及管理修改请求必须来自该 Origin，代理可以改写后端 Host。保持 `null` 时，系统按浏览器 Origin 与请求 Host 校验，代理必须保留外部 Host。系统不会把任意 `Forwarded` 或 `X-Forwarded-Host` 当作可信来源。

## Nginx 示例

将域名、证书路径和上游地址替换为实际值：

```nginx
server {
    listen 443 ssl;
    server_name pool.example.com;

    ssl_certificate     /etc/nginx/tls/pool.fullchain.pem;
    ssl_certificate_key /etc/nginx/tls/pool.key;

    location / {
        proxy_pass http://127.0.0.1:7152;
        proxy_http_version 1.1;
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_cache off;
    }
}
```

保留浏览器发送的 `Origin`，不要用固定值覆盖它来绕过校验。外部使用非默认端口时，`public_origin` 和转发的 Host 都应保留端口。这里代理整个站点；前端使用根路径 API，不将站点挂载到 `/pool/` 等路径前缀。

代理应传递 `Set-Cookie`，浏览器后续请求应携带 `p2p_session`。HTTPS 登录返回的 cookie 包含 `Secure`、`HttpOnly` 和 `SameSite=Strict`。不要缓存管理页、认证接口或 API 响应；管理页内含当前会话的 CSRF 令牌。

## 验证与排错

修改矿池配置后重启服务；修改 Nginx 配置后先执行 `nginx -t`，再按部署方式重新加载代理。使用外部 HTTPS 地址打开管理页，输入 UUID，确认登录后可读取节点并修改管理设置。

| HTTP 状态 / 错误码 | 含义与处理 |
| --- | --- |
| 403 / `origin_mismatch` | 外部 Origin 与配置或 Host 不匹配，或请求被标记为跨站；检查协议、域名、端口和代理路由 |
| 401 / `Invalid UUID` | 请求来源通过，但 UUID 不匹配；核对服务实际加载的私有配置 |
| 429 / `login_rate_limited` | 一分钟内已达到 10 次登录尝试；遵循 `Retry-After` 后重试 |
| 401 / `Authentication required` | 会话缺失或过期；检查 cookie 转发并重新登录 |
| 403 / `CSRF validation failed` | 修改请求缺少有效 CSRF 或来源不匹配；刷新管理页并排除页面缓存 |

如果现有版本显示笼统的 `Authentication unavailable`，先检查代理是否把 Host 改为后端地址，并等待登录限流窗口结束。升级后可通过错误码区分来源不匹配和登录限流。

对应回归为 `tests/proxy_auth.py`：实际 HTTP 代理改写后端 Host，覆盖 HTTPS 卸载时的会话 cookie、节点查询、管理修改、错误 Origin、CSRF 和限流。复现命令见[测试指南](../docs/VALIDATION.md)。
