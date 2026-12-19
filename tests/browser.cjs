// Optional browser regression; production has no Node.js dependency.
const fs = require("node:fs");
const path = require("node:path");
const assert = require("node:assert/strict");
const http = require("node:http");
const crypto = require("node:crypto");
const { chromium } = require(process.env.SOLOPOOL_PLAYWRIGHT_MODULE || "playwright-core");

(async () => {
  const root = path.resolve(__dirname, "..");
  const server = JSON.parse(fs.readFileSync(path.join(root, "artifacts/dev-latest.json"), "utf8"));
  const output = path.join(root, "artifacts", "browser-" + Date.now());
  fs.mkdirSync(output, { recursive: true });
  const browser = await chromium.launch({
    executablePath: process.env.SOLOPOOL_BROWSER || "C:/Program Files/Google/Chrome/Application/chrome.exe",
    headless: true,
  });
  const errors = [];
  const results = [];
  try {
    const page = await browser.newPage({ viewport: { width: 1360, height: 1200 } });
    page.on("pageerror", (error) => errors.push(error.message));
    await page.addInitScript(() => {
      window.__intervalDelays = [];
      const nativeSetInterval = window.setInterval.bind(window);
      window.setInterval = (callback, delay, ...args) => {
        window.__intervalDelays.push(delay);
        return nativeSetInterval(callback, delay, ...args);
      };
    });
    await page.goto(server.dashboard);
    await page.locator("#status").filter({ hasText: "运行正常" }).waitFor();
    await page.locator("#p2p-events li").first().waitFor();
    const intervalDelays = await page.evaluate(() => window.__intervalDelays);
    assert.equal(intervalDelays.filter((delay) => delay === 10000).length, 2, intervalDelays);
    assert.equal(intervalDelays.includes(3000), false, intervalDelays);
    results.push("dashboard_stats_and_peer_refresh_intervals_are_10_seconds");
    assert.equal(await page.locator("#endpoint").count(), 0);
    await page.waitForFunction(() => document.querySelector("#network-hashrate").textContent !== "—");
    const dashboardStats = await (await page.request.get(new URL("/api/stats", server.dashboard).href)).json();
    assert.ok(Number.isFinite(dashboardStats.networkHashRate), dashboardStats);
    assert.ok(Number.isSafeInteger(dashboardStats.job.rewardSatoshis), dashboardStats.job);
    assert.equal(await page.locator("#reward").innerText(), await page.evaluate((satoshis) => btcFromSatoshis(satoshis), dashboardStats.job.rewardSatoshis));
    assert.equal(await page.evaluate(() => btcFromSatoshis(314617697)), "3.14617697");
    assert.ok(await page.locator("#chart-y-axis text").count() >= 2);
    assert.equal(await page.locator("#chart-x-axis text").count(), 5);
    assert.ok(await page.locator("#best-share-axis text").count() >= 2);
    const bestShareFixture = Array.from({ length: 48 }, (_, index) => ({
      time: Date.now() - (47 - index) * 30 * 60 * 1000,
      difficulty: index === 47 ? 98_890_000 : Math.pow(10, 4 + (index % 5)),
    }));
    await page.evaluate((points) => bestShareChart(points), bestShareFixture);
    const hasExponentLabels = await page.locator("#best-share-axis text").allTextContents();
    assert.deepEqual(hasExponentLabels.slice(1), ["10K", "100K", "1M", "10M", "100M"]);
    assert.equal(await page.locator("#best-share-start, #best-share-end").count(), 0);
    assert.equal(await page.locator(".best-share-chart + .axisticks").innerText(), "最近 24 小时");
    await page.evaluate(async () => bestShareChart(await api("/api/info/best-share-chart")));
    const desktopSvgSizes = await page.evaluate(() => ["#hashrate-chart", "#best-share-svg"].map((selector) => {
      const svg = document.querySelector(selector);
      return [svg.viewBox.baseVal.width, svg.clientWidth, svg.viewBox.baseVal.height, svg.clientHeight];
    }));
    assert.ok(desktopSvgSizes.every(([viewWidth, clientWidth, viewHeight, clientHeight]) => viewWidth === clientWidth && viewHeight === clientHeight), desktopSvgSizes);

    let mockedNetworkHashRate = 1_000_000_000_000;
    await page.route("**/api/stats", async (route) => {
      const response = await route.fetch();
      const data = await response.json();
      data.networkHashRate = mockedNetworkHashRate;
      await route.fulfill({ response, body: JSON.stringify(data) });
    });
    await page.waitForFunction(() => !loading);
    await page.evaluate(() => refresh());
    assert.equal(await page.locator("#network-hashrate").innerText(), "1");
    assert.equal(await page.locator("#network-hashunit").innerText(), "TH/s");
    mockedNetworkHashRate = 2_000_000_000_000;
    await page.waitForFunction(() => !loading);
    await page.evaluate(() => refresh());
    assert.equal(await page.locator("#network-hashrate").innerText(), "2");
    const mockedTrend = Array.from({ length: 25 }, (_, index) => ({
      time: Date.now() - (24 - index) * 60 * 60 * 1000,
      hashrate: (index + 1) * 1_000_000_000_000,
      workers: 1,
    }));
    await page.evaluate((points) => chart(points), mockedTrend);
    const trendLabels = await page.locator("#chart-y-axis text").allTextContents();
    assert.ok(trendLabels.length >= 3, trendLabels);
    assert.ok(trendLabels.every((label) => /TH\/s$/.test(label)), trendLabels);
    await page.unroute("**/api/stats");
    await page.waitForFunction(() => !loading);
    await page.evaluate(() => refresh());
    results.push("network_hashrate_card_updates_from_api_and_btc_reward_formats_satoshis");

    const activity = await (await page.request.get(new URL("/api/p2p/activity", server.dashboard).href)).json();
    assert.equal(await page.locator("#p2p-events li .row span").first().innerText(), activity.events[0].peer || `Peer ${activity.events[0].peerId}`);
    assert.equal(await page.locator("#p2p-events .mono").first().getAttribute("title").then((s) => /^[0-9a-f]{64}$/.test(s)), true);
    await page.screenshot({ path: path.join(output, "dashboard-desktop.png"), fullPage: true });
    results.push("live_dashboard_activity_uses_anonymous_loopback_source");

    for (const view of ["workers", "shares", "blocks"]) {
      const response = await page.request.get(new URL("/api/" + view, server.dashboard).href);
      const rows = await response.json();
      assert.ok(rows.length, view + " should contain the dev miner's activity");
      for (const row of rows) {
        for (const key of ["name", "worker", "sessionId", "peer", "ip"]) assert.equal(Object.hasOwn(row, key), false);
        assert.equal(typeof row.userAgent, "string");
        assert.equal(typeof row.extranonce1, "string");
      }
      await page.locator(`[data-tab="${view}"]`).click();
      await page.waitForFunction(({ view, expected }) => {
        const column = view === "blocks" ? 2 : 0;
        return [...document.querySelectorAll("#tbody tr")].some((row) => row.cells[column]?.textContent === expected);
      }, { view, expected: rows[0].userAgent + " · en1=" + rows[0].extranonce1 });
    }
    results.push("all_activity_tabs_and_api_use_only_ua_and_en1");

    const fallbacks = await page.evaluate(() => {
      const savedState = state, savedTab = tab;
      const unrecognized = { name: "private.worker", identifier: "private.worker", internalId: 12345 };
      const rendered = [];
      try {
        for (const view of ["workers", "shares", "blocks"]) {
          state = { workers: [unrecognized], shares: [unrecognized], blocks: [unrecognized] };
          tab = view;
          render();
          rendered.push(document.querySelector("#tbody tr").cells[view === "blocks" ? 2 : 0].textContent);
        }
      } finally { state = savedState; tab = savedTab; render(); }
      return rendered;
    });
    assert.deepEqual(fallbacks, ["Unknown", "Unknown", "Unknown"]);
    await page.locator('[data-tab="workers"]').click();
    results.push("missing_identity_does_not_expose_unrecognized_fields");

    await page.setViewportSize({ width: 390, height: 844 });
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    await page.waitForFunction(() => ["#hashrate-chart", "#best-share-svg"].every((selector) => {
      const svg = document.querySelector(selector);
      return svg.viewBox.baseVal.width === svg.clientWidth && svg.viewBox.baseVal.height === svg.clientHeight;
    }));
    const mobileSvgSizes = await page.evaluate(() => ["#hashrate-chart", "#best-share-svg"].map((selector) => {
      const svg = document.querySelector(selector);
      return [svg.viewBox.baseVal.width, svg.clientWidth, svg.viewBox.baseVal.height, svg.clientHeight];
    }));
    assert.ok(mobileSvgSizes.every(([viewWidth, clientWidth, viewHeight, clientHeight]) => viewWidth === clientWidth && viewHeight === clientHeight), mobileSvgSizes);
    assert.equal(await page.locator(".cards > .card").count(), 5);
    await page.screenshot({ path: path.join(output, "dashboard-mobile.png"), fullPage: true });
    results.push("mobile_layout_without_page_overflow");

    await page.route("**/api/p2p/activity", (route) => route.fulfill({ status: 503, body: "{}" }));
    await page.evaluate(() => refreshPeers());
    assert.equal(await page.locator("#p2p-status").innerText(), "连接中断");
    assert.equal(await page.locator("#status").innerText(), "运行正常");
    await page.unroute("**/api/p2p/activity");
    await page.evaluate(() => refreshPeers());
    assert.match(await page.locator("#p2p-status").innerText(), /在线/);
    results.push("activity_failure_and_recovery_independent_of_pool_stats");

    await page.locator("#management-link").click();
    await page.locator("#login").waitFor({ state: "visible" });
    assert.equal(page.url(), server.management);
    await page.locator("#uuid").fill(server.uuid);
    await page.locator("#loginform button").click();
    await page.locator("#management").waitFor({ state: "visible" });
    await page.locator("#rows tr").first().waitFor();
    const configured = page.locator("#rows tr").filter({ hasText: "配置节点" }).first();
    assert.equal(await configured.locator('[data-action="remove"]').isDisabled(), true);
    assert.equal(await configured.locator('[data-action="probe"]').isEnabled(), true);
    const cookies = await page.context().cookies();
    assert.equal(cookies.find((c) => c.name === "p2p_session").httpOnly, true);
    await page.screenshot({ path: path.join(output, "management-mobile.png"), fullPage: true });
    results.push("management_login_and_configured_peer_protection");

    assert.deepEqual(await page.locator("#management th").allTextContents(), ["Peer / 来源", "连接状态", "TCP 延迟", "快速新区块", "排名", "连接信息", "操作"]);
    assert.equal((await page.locator("#rows").innerText()).includes("(Peer "), false);
    const sorted = await page.evaluate(() => {
      const saved = currentPeers, mode = $("sort").value, now = Date.now(), orders = {};
      const base = { state: "ready", isManaged: true, isConfigured: false, isAuto: false, pingSamples: 5,
        reconnectCount: 0, connectionCount: 2, connectedSinceMs: now - 10000, lastConnectedMs: now - 10000, lastError: "", probeError: "", lastFastBlockMs: now - 1000 };
      try {
        currentPeers = [
          { ...base, peer: "64.53.186.171:8333", tcpPingMs: 10, fastBlockCount: 2, fastRank: 2, firstConnectedMs: now - 3000 },
          { ...base, peer: "18.138.201.150:8333", tcpPingMs: 20, fastBlockCount: 9, fastRank: 1, firstConnectedMs: now - 9000 },
          { ...base, peer: "148.251.157.220:8333", tcpPingMs: null, fastBlockCount: 0, fastRank: 0, firstConnectedMs: 0 },
        ];
        for (const value of ["ping", "rank", "blocks", "connected"]) {
          $("sort").value = value; $("sort").dispatchEvent(new Event("change"));
          orders[value] = [...$("rows").rows].map((row) => row.dataset.peer);
        }
        orders.unranked = $("rows").rows[2].cells[4].textContent;
      } finally { currentPeers = saved; $("sort").value = mode; renderPeers(); }
      return orders;
    });
    const byLatency = ["64.53.186.171:8333", "18.138.201.150:8333", "148.251.157.220:8333"];
    assert.deepEqual(sorted.ping, byLatency);
    for (const mode of ["rank", "blocks", "connected"]) assert.deepEqual(sorted[mode], [byLatency[1], byLatency[0], byLatency[2]]);
    assert.equal(sorted.unranked, "--");
    results.push("peer_columns_four_sort_modes_endpoint_labels_and_unranked_zero_wins");

    const configuredEndpoint = await configured.getAttribute("data-peer");
    const port = new URL("http://" + configuredEndpoint).port;
    const retained = `127.0.0.2:${port}`, imported = `localhost:${port}`;
    await page.evaluate(async (peer) => { await api("peers", "POST", { peer }); await refresh(true); }, retained);
    const beforeImport = await page.evaluate(async (peer) => (await api("peers")).find((p) => p.peer === peer), retained);
    await page.locator("#importbutton").evaluate((button) => { button.closest("details").open = true; });
    const downloadReady = page.waitForEvent("download");
    await page.locator("#export").click();
    const exportedFile = path.join(output, "exported-peers.json");
    await (await downloadReady).saveAs(exportedFile);
    assert.ok(JSON.parse(fs.readFileSync(exportedFile, "utf8")).includes(retained));
    async function importFile(contents) {
      await page.waitForFunction(() => !busy);
      const response = page.waitForResponse((r) => new URL(r.url()).pathname === "/api/p2p-fast/peers/import" && r.request().method() === "POST");
      await page.locator("#importfile").setInputFiles({ name: "peers.json", mimeType: "application/json", buffer: Buffer.from(contents) });
      assert.equal((await response).status(), 200);
      await page.waitForFunction(() => !busy);
    }
    await importFile(fs.readFileSync(exportedFile, "utf8"));
    await importFile(JSON.stringify([configuredEndpoint, imported, imported.toUpperCase()]));
    const merged = await page.evaluate(() => api("peers"));
    assert.equal(merged.find((p) => p.peer === retained).fixedSinceMs, beforeImport.fixedSinceMs);
    assert.equal(merged.find((p) => p.peer === retained).isManaged, true);
    assert.equal(merged.filter((p) => p.peer === imported && p.isManaged).length, 1);
    assert.equal(merged.find((p) => p.isConfigured).isManaged, false);
    await page.locator("#importfile").setInputFiles({ name: "invalid.json", mimeType: "application/json", buffer: Buffer.from('{"peers":[]}') });
    await page.locator("#message").filter({ hasText: "JSON 必须是节点地址字符串数组" }).waitFor();
    assert.equal((await page.evaluate(() => api("peers/export"))).length, 2);
    results.push("json_file_export_reimport_and_additive_import_preserve_existing_fixed_peers");

    const probeResponse = page.waitForResponse((r) => r.url().endsWith("/api/p2p-fast/peers/probe"));
    await page.locator(`[data-peer="${imported}"] [data-action="probe"]`).click();
    assert.equal((await probeResponse).status(), 200);
    await page.waitForFunction(() => !busy);
    assert.match(await page.locator(`[data-peer="${imported}"]`).innerText(), /5 次成功探测取最小值/);
    await page.locator("#blacklist-summary").evaluate((summary) => { summary.closest("details").open = true; });
    assert.match(await page.locator("#blacklist-rules").innerText(), /重试满 1 分钟/);
    await page.locator("#source").selectOption("managed");
    await page.locator("#peer-search").fill("LOCALHOST");
    assert.deepEqual(await page.locator("#rows tr").evaluateAll((rows) => rows.map((row) => row.dataset.peer)), [imported]);
    await page.locator(`[data-peer="${imported}"] [data-action="detail"]`).click();
    assert.equal(await page.locator("#peer-detail-title").innerText(), imported);
    assert.match(await page.locator("#peer-detail-fields").innerText(), /最近 TCP 建连/);
    await page.locator("#target").fill("7");
    await page.route("**/api/p2p-fast/overview", (route) => route.fulfill({ status: 503, body: "{}" }));
    await page.evaluate(() => refresh(true));
    await page.locator("#data-error").waitFor({ state: "visible" });
    assert.equal(await page.locator("#peer-detail-title").innerText(), imported);
    await page.unroute("**/api/p2p-fast/overview");
    await page.evaluate(() => refresh(true));
    assert.equal(await page.locator("#target").inputValue(), "7");
    assert.equal(await page.locator("#source").inputValue(), "managed");
    assert.equal(await page.locator("#peer-search").inputValue(), "LOCALHOST");
    await page.locator("#data-error").waitFor({ state: "hidden" });
    await page.evaluate(async (peer) => { await api("peers", "DELETE", { peer }); await refresh(true); }, retained);
    const restorePeer = page.getByRole("button", { name: "解除 " + retained });
    await restorePeer.click();
    await restorePeer.waitFor({ state: "detached" });
    results.push("management_filters_details_poll_recovery_settings_draft_blacklist_unblock");
    await page.setViewportSize({ width: 1440, height: 1100 });
    await page.screenshot({ path: path.join(output, "management-details-desktop.png"), fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
    await page.screenshot({ path: path.join(output, "management-details-mobile.png"), fullPage: true });
    results.push("peer_probe_updates_row_blacklist_rules_and_responsive_details");

    for (const mode of ["hostname_only", "backend_host"]) {
      const backend = new URL(server.dashboard);
      const proxy = http.createServer((request, response) => {
        const host = mode === "hostname_only" ? new URL("http://" + request.headers.host).hostname : backend.host;
        const upstream = http.request({ hostname: backend.hostname, port: backend.port,
          method: request.method, path: request.url, headers: { ...request.headers, host } }, (incoming) => {
          response.writeHead(incoming.statusCode, incoming.headers);
          incoming.pipe(response);
        });
        upstream.on("error", (error) => { errors.push(error.message); response.writeHead(502); response.end(); });
        request.pipe(upstream);
      });
      await new Promise((resolve) => proxy.listen(0, "127.0.0.1", resolve));
      const context = await browser.newContext();
      try {
        const proxied = await context.newPage();
        proxied.on("pageerror", (error) => errors.push(error.message));
        await proxied.goto(`http://127.0.0.1:${proxy.address().port}/p2p-fast-peers`);
        await proxied.locator("#login").waitFor({ state: "visible" });
        const authentication = proxied.waitForRequest((request) => request.url().endsWith("/api/p2p-fast/authenticate"));
        await proxied.locator("#uuid").fill(server.uuid);
        await proxied.locator("#loginform button").click();
        assert.match((await authentication).headers()["x-p2p-csrf-token"], /^[0-9a-f]{64}$/);
        await proxied.locator("#management").waitFor({ state: "visible" });
        const statuses = await proxied.evaluate(async () => {
          const allowed = await fetch("/api/p2p-fast/auto/blacklist", { method: "DELETE", headers: { "X-P2P-CSRF-Token": token } });
          const rejected = await fetch("/api/p2p-fast/auto/blacklist", { method: "DELETE" });
          return [allowed.status, rejected.status];
        });
        assert.deepEqual(statuses, [200, 403]);
        results.push(`browser_proxy_${mode}_login_and_csrf_without_public_origin`);
      } finally {
        await context.close();
        await new Promise((resolve) => proxy.close(resolve));
      }
    }
    await page.bringToFront();
    await page.evaluate(() => refresh(true));
    await page.locator("#login").waitFor({ state: "visible" });
    assert.match(await page.locator("#login-status").innerText(), /会话已过期/);
    assert.equal(await page.locator("#management").isHidden(), true);
    results.push("expired_management_session_returns_to_login");
    assert.deepEqual(errors, []);
    const binary = fs.readdirSync(server.directory).find((filename) => /^zig-solopool(?:\.exe)?$/.test(filename));
    const binary_sha256 = crypto.createHash("sha256").update(fs.readFileSync(path.join(server.directory, binary))).digest("hex");
    fs.writeFileSync(path.join(output, "result.json"), JSON.stringify({ status: "passed", binary_sha256, tests: results, pageErrors: errors }, null, 2));
    console.log(JSON.stringify({ status: "passed", tests: results, artifact_dir: output }, null, 2));
  } finally {
    await browser.close();
  }
})().catch((error) => { console.error(error); process.exitCode = 1; });
