# HTTPS 与反向代理

Web 页面和 `/api/` 应在同一个外部 Origin 下提供服务。Origin 是协议、主机名和可选端口，例如 `https://pool.example.com` 或 `https://pool.example.com:8443`，不包含路径或尾部 `/`。

## 矿池配置

默认不需要手动配置公网 Origin。管理登录页会提供独立的页面令牌，浏览器在登录时自动携带；认证后修改设置使用会话对应的 CSRF 令牌。因此代理使用 `$host` 丢弃公网端口，或把 Host 改为后端地址时，仍可正常登录及管理：

```json
{
  "api": {
    "listen_addr": "127.0.0.1",
    "listen_port": 7152,
    "public_origin": null,
    "p2p_fast_peer_uuid": "REPLACE_WITH_YOUR_MANAGEMENT_UUID"
  }
}
```

将片段合并到私有配置并填写真实值。代理运行在另一容器或主机时，监听地址应改为代理可达的地址，并限制后端访问范围。

`public_origin` 保持 `null` 或省略即可自动兼容。登录令牌不授予管理权限；仍需输入正确 UUID，修改操作仍需有效会话及其 CSRF 令牌。缺少页面令牌的直接登录请求仍须通过 Origin 与 Host 校验。登录及修改请求必须包含有效的 HTTP(S) Origin，并拒绝标记为跨站的请求；系统不隐式信任 `Forwarded` 或 `X-Forwarded-Host`。

如需把管理入口严格限制到一个公网 Origin，可选填 `public_origin`，例如 `https://pool.example.com:8443`。此时协议、域名和端口都必须匹配，页面令牌不会绕过该限制。升级后重新打开管理登录页以加载新的登录令牌。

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
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_cache off;
    }
}
```

保留浏览器发送的 `Origin`、`X-P2P-CSRF-Token` 和 Cookie。`$host` 与保留完整端口的 `$http_host` 均可用于管理页面；如果显式填写 `public_origin`，其中必须包含实际使用的非默认公网端口。这里代理整个站点；前端使用根路径 API，不将站点挂载到 `/pool/` 等路径前缀。

代理应传递 `Set-Cookie`，浏览器后续请求应携带 `p2p_session`。HTTPS 登录返回的 cookie 包含 `Secure`、`HttpOnly` 和 `SameSite=Strict`。不要缓存管理页、认证接口或 API 响应；管理页内含当前会话的 CSRF 令牌。

## 验证与排错

修改矿池配置后重启服务；修改 Nginx 配置后先执行 `nginx -t`，再按部署方式重新加载代理。使用外部 HTTPS 地址打开管理页，输入 UUID，确认登录后可读取节点并修改管理设置。

| HTTP 状态 / 错误码 | 含义与处理 |
| --- | --- |
| 403 / `origin_mismatch` | Origin 缺失或无效、请求被标记为跨站、显式 `public_origin` 不匹配，或 Host 改写且登录页面令牌缺失；重新打开登录页并检查请求头转发 |
| 401 / `Invalid UUID` | 请求来源通过，但 UUID 不匹配；核对服务实际加载的私有配置 |
| 429 / `login_rate_limited` | 一分钟内已达到 10 次登录尝试；遵循 `Retry-After` 后重试 |
| 401 / `Authentication required` | 会话缺失或过期；检查 cookie 转发并重新登录 |
| 403 / `CSRF validation failed` | 修改请求缺少有效 CSRF 或来源不匹配；刷新管理页并排除页面缓存 |

如果现有版本显示笼统的 `Authentication unavailable`，先检查代理是否把 Host 改为后端地址，并等待登录限流窗口结束。升级后可通过错误码区分来源不匹配和登录限流。

对应回归为 `tests/proxy_auth.py`：实际 HTTP 代理保留 Host、模拟 `$host` 去掉端口，以及改写后端 Host；覆盖无公网 Origin 配置时的登录及管理、HTTPS cookie、页面令牌权限隔离、显式 Origin 限制、CSRF 和限流。`tests/browser.cjs` 还通过真实浏览器检查去端口与改写 Host 的完整登录流程。复现命令见[测试指南](../docs/VALIDATION.md)。
