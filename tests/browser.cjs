// Optional browser regression; production has no Node.js dependency.
const fs = require("node:fs");
const path = require("node:path");
const assert = require("node:assert/strict");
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
    await page.goto(server.dashboard);
    await page.locator("#status").filter({ hasText: "运行正常" }).waitFor();
    await page.locator("#p2p-events li").first().waitFor();
    assert.equal(await page.locator("#endpoint").count(), 0);
    assert.equal(await page.locator("#p2p-events").innerText().then((s) => s.includes("127.0.0.1")), false);
    assert.equal(await page.locator("#p2p-events .mono").first().getAttribute("title").then((s) => /^[0-9a-f]{64}$/.test(s)), true);
    await page.screenshot({ path: path.join(output, "dashboard-desktop.png"), fullPage: true });
    results.push("live_dashboard_activity_and_privacy");

    await page.setViewportSize({ width: 390, height: 844 });
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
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
    assert.equal(await configured.locator("button").isDisabled(), true);
    const cookies = await page.context().cookies();
    assert.equal(cookies.find((c) => c.name === "p2p_session").httpOnly, true);
    await page.screenshot({ path: path.join(output, "management-mobile.png"), fullPage: true });
    results.push("management_login_and_configured_peer_protection");
    assert.deepEqual(errors, []);
    fs.writeFileSync(path.join(output, "result.json"), JSON.stringify({ status: "passed", tests: results, pageErrors: errors }, null, 2));
    console.log(JSON.stringify({ status: "passed", tests: results, artifact_dir: output }, null, 2));
  } finally {
    await browser.close();
  }
})().catch((error) => { console.error(error); process.exitCode = 1; });
