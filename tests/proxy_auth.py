"""Real-Core management login through a Host-rewriting reverse proxy."""
from __future__ import annotations

import argparse
import http.client
import http.server
import json
import re
import subprocess
import threading
from pathlib import Path
from urllib.parse import urlsplit

from integration import Core, Pool
from matrix_support import Evidence

PUBLIC_ORIGIN = "https://pool.example:8443"
UUID = "11111111-1111-4111-8111-111111111111"
AUTH = "/api/p2p-fast/authenticate"


class ReverseProxy:
    def __init__(self, pool, preserve_host=False):
        self.backend = urlsplit(pool.base)
        self.preserve_host = preserve_host
        self.strip_host_port = False
        self.forwarded_headers = True
        proxy = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def forward(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                headers = {k: v for k, v in self.headers.items() if k.lower() not in {"host", "connection", "content-length"}}
                headers["Host"] = self.headers["Host"] if proxy.preserve_host else proxy.backend.netloc
                if proxy.preserve_host and proxy.strip_host_port:
                    host = urlsplit("//" + headers["Host"]).hostname
                    headers["Host"] = f"[{host}]" if ":" in host else host
                if proxy.forwarded_headers:
                    headers["X-Forwarded-Host"] = self.headers["Host"]
                    headers["X-Forwarded-Proto"] = "https"
                connection = http.client.HTTPConnection(proxy.backend.hostname, proxy.backend.port, timeout=5)
                try:
                    connection.request(self.command, self.path, body=body, headers=headers)
                    response = connection.getresponse()
                    data = response.read()
                    self.send_response(response.status)
                    for key, value in response.getheaders():
                        if key.lower() not in {"connection", "content-length", "server", "date"}:
                            self.send_header(key, value)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                finally:
                    connection.close()

            do_GET = do_POST = do_PUT = do_DELETE = do_OPTIONS = forward

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def request(self, path=AUTH, method="POST", body=None, origin=PUBLIC_ORIGIN, cookie=None, csrf=None, extra=None):
        headers = {"Host": "pool.example:8443", "Content-Type": "application/json", "Sec-Fetch-Site": "same-origin"}
        if origin is not None:
            headers["Origin"] = origin
        if cookie:
            headers["Cookie"] = cookie
        if csrf:
            headers["X-P2P-CSRF-Token"] = csrf
        headers.update(extra or {})
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request(method, path, body=None if body is None else json.dumps(body), headers=headers)
            response = connection.getresponse()
            data = response.read().decode()
            return response.status, dict(response.getheaders()), json.loads(data) if "application/json" in response.getheader("Content-Type", "") else data
        finally:
            connection.close()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(3)

    def login_token(self):
        status, headers, page = self.request("/p2p-fast-peers", "GET", origin=None)
        assert status == 200 and headers["Cache-Control"] == "no-store"
        assert 'const token = ""' in page and "Set-Cookie" not in headers
        match = re.search(r'const loginToken = "([0-9a-f]{64})"', page)
        assert match, "Login page has no CSRF challenge"
        return match.group(1)


def run(args):
    evidence = Evidence("proxy-auth", args.pool)
    core = pool = proxy = None
    try:
        core = Core(evidence.directory, args.bitcoind)
        config = core.config()
        pool = Pool(args.pool, evidence.directory / "host-preserved", config, duration=60)
        proxy = ReverseProxy(pool, preserve_host=True)
        status, _, result = proxy.request(body={"uuid": UUID})
        assert status == 200 and result["authenticated"], (status, result)
        proxy.strip_host_port = True
        status, _, result = proxy.request(body={"uuid": UUID})
        assert status == 403 and result["code"] == "origin_mismatch", (status, result)
        login_token = proxy.login_token()
        for token in (None, "0" * 64):
            status, _, result = proxy.request(body={"uuid": UUID}, csrf=token)
            assert status == 403 and result["code"] == "origin_mismatch", (status, result)
        status, _, result = proxy.request(body={"uuid": UUID}, csrf=login_token,
                                         extra={"Sec-Fetch-Site": "cross-site"})
        assert status == 403 and result["code"] == "origin_mismatch", (status, result)
        for origin in (None, "null", "https://pool.example:8443/path"):
            status, _, result = proxy.request(body={"uuid": UUID}, origin=origin, csrf=login_token)
            assert status == 403 and result["code"] == "origin_mismatch", (status, result)
        status, _, _ = proxy.request("/api/p2p-fast/peers", "GET", csrf=login_token)
        assert status == 401
        status, headers, _ = proxy.request(method="OPTIONS", origin="https://attacker.invalid", extra={
            "Sec-Fetch-Site": "cross-site", "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type,x-p2p-csrf-token"})
        assert status == 405 and "Access-Control-Allow-Origin" not in headers
        evidence.check("login_page_token_cannot_replace_session_or_bypass_cross_site_and_origin_validation")

        status, headers, result = proxy.request(body={"uuid": UUID}, csrf=login_token)
        assert status == 200 and result["authenticated"], (status, result)
        assert all(flag in headers["Set-Cookie"] for flag in ("HttpOnly", "SameSite=Strict", "; Secure"))
        cookie = headers["Set-Cookie"].split(";", 1)[0]
        csrf = result["csrfToken"]
        assert csrf != login_token
        status, _, result = proxy.request(body={"uuid": UUID}, cookie=cookie, csrf=csrf)
        assert status == 403 and result["code"] == "origin_mismatch", (status, result)
        status, _, _ = proxy.request("/api/p2p-fast/peers", "GET", cookie=cookie)
        assert status == 200
        status, _, _ = proxy.request("/api/p2p-fast/auto/blacklist", "DELETE", cookie=cookie, csrf=csrf)
        assert status == 200
        evidence.check("nginx_host_without_public_port_supports_login_queries_and_mutations_without_public_origin")

        for token, extra in ((None, None), (login_token, None), (csrf, {"Sec-Fetch-Site": "cross-site"})):
            status, _, _ = proxy.request("/api/p2p-fast/auto/blacklist", "DELETE", cookie=cookie, csrf=token, extra=extra)
            assert status == 403
        assert csrf not in proxy.request("/p2p-fast-peers", "GET")[2]
        evidence.check("automatic_proxy_mode_still_requires_private_session_csrf_and_rejects_cross_site_mutations")

        proxy.preserve_host = False
        proxy.strip_host_port = False
        status, _, result = proxy.request(body={"uuid": UUID})
        assert status == 403 and result["code"] == "origin_mismatch", (status, result)
        evidence.check("preserved_host_login_works_and_untrusted_forwarded_host_cannot_bypass_origin")
        proxy.forwarded_headers = False
        status, _, result = proxy.request(body={"uuid": "00000000-0000-4000-8000-000000000000"}, csrf=login_token)
        assert status == 401 and result["error"] == "Invalid UUID", (status, result)
        status, headers, result = proxy.request(body={"uuid": UUID}, csrf=login_token)
        assert status == 200 and result["authenticated"], (status, result)
        cookie = headers["Set-Cookie"].split(";", 1)[0]
        status, _, _ = proxy.request("/api/p2p-fast/auto/blacklist", "DELETE", cookie=cookie, csrf=result["csrfToken"])
        assert status == 200
        evidence.check("rewritten_backend_host_works_without_public_origin_or_forwarded_headers_and_still_checks_uuid")
        proxy.close(); proxy = None
        pool.close(); pool = None
        core.drain_longpolls()

        config["api"]["public_origin"] = PUBLIC_ORIGIN
        pool = Pool(args.pool, evidence.directory / "host-rewritten", config, duration=60)
        proxy = ReverseProxy(pool)
        login_token = proxy.login_token()
        for origin in (None, "null", "https://attacker.invalid", "https://pool.example:8443.attacker.invalid", "https://pool.example", "http://pool.example:8443", "https://pool.example:8443/path"):
            for token in (None, login_token):
                status, _, result = proxy.request(body={"uuid": UUID}, origin=origin, csrf=token)
                assert status == 403 and result["code"] == "origin_mismatch", (origin, status, result)
        status, _, result = proxy.request(body={"uuid": UUID}, csrf=login_token, extra={"Sec-Fetch-Site": "cross-site"})
        assert status == 403 and result["code"] == "origin_mismatch", (status, result)
        evidence.check("configured_origin_rejects_missing_foreign_scheme_port_and_cross_site_requests")

        status, headers, result = proxy.request(body={"uuid": UUID}, csrf=login_token)
        assert status == 200 and result["authenticated"], (status, result)
        cookie = headers["Set-Cookie"]
        assert all(flag in cookie for flag in ("HttpOnly", "SameSite=Strict", "; Secure", "Path=/")), cookie
        cookie = cookie.split(";", 1)[0]
        csrf = result["csrfToken"]
        status, _, page = proxy.request("/p2p-fast-peers", "GET", cookie=cookie)
        assert status == 200 and f'const token = "{csrf}"' in page
        status, _, _ = proxy.request("/api/p2p-fast/peers", "GET", cookie=cookie)
        assert status == 200
        status, _, _ = proxy.request("/api/p2p-fast/auto/blacklist", "DELETE", cookie=cookie, csrf=csrf)
        assert status == 200
        evidence.check("https_offload_with_rewritten_host_preserves_secure_cookie_session_and_mutations")

        for origin, token, extra in ((PUBLIC_ORIGIN, None, None), ("https://attacker.invalid", csrf, None),
                                     (None, csrf, None), (PUBLIC_ORIGIN, csrf, {"Sec-Fetch-Site": "cross-site"})):
            status, _, _ = proxy.request("/api/p2p-fast/auto/blacklist", "DELETE", origin=origin, cookie=cookie, csrf=token, extra=extra)
            assert status == 403
        evidence.check("proxy_mutations_still_require_csrf_and_the_configured_origin")

        # Invalid origins above must not consume the UUID attempt budget.
        for _ in range(9):
            status, _, result = proxy.request(body={"uuid": "00000000-0000-4000-8000-000000000000"})
            assert status == 401 and result["error"] == "Invalid UUID", (status, result)
        status, headers, result = proxy.request(body={"uuid": UUID})
        assert status == 429 and result["code"] == "login_rate_limited" and headers["Retry-After"] == "60", (status, headers, result)
        evidence.check("invalid_uuid_and_login_rate_limit_have_distinct_statuses_and_errors")

        for index, origin in enumerate(("https://user@pool.example", "https://pool.example/path", "ftp://pool.example", "null")):
            invalid = core.config()
            invalid["api"]["public_origin"] = origin
            path = evidence.directory / f"invalid-origin-{index}.local.json"
            path.write_text(json.dumps(invalid), encoding="utf-8")
            checked = subprocess.run([str(args.pool.resolve()), "--config", str(path), "--check-config"], capture_output=True)
            assert checked.returncode != 0 and b"InvalidPublicOrigin" in checked.stdout + checked.stderr
        evidence.check("invalid_public_origin_configuration_is_rejected_before_startup")
    except Exception as error:
        return 0 if evidence.finish(error) else 1
    finally:
        if proxy:
            proxy.close()
        if pool:
            pool.close()
        if core:
            core.close()
    return 0 if evidence.finish() else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--bitcoind", type=Path, required=True)
    raise SystemExit(run(parser.parse_args()))
