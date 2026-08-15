#!/usr/bin/env node

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import http from "node:http";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const gatewayEntry = path.join(root, "gateway.mjs");
const healthPath = "/__codex_retry_gateway/health";
const uiPath = "/__codex_retry_gateway/ui";
const statusPath = "/__codex_retry_gateway/api/status";
const configPathname = "/__codex_retry_gateway/api/config";
const healthReleasePath = "/__codex_retry_gateway/api/provider-pool/health/release";
const fixtureStopPath = "/__fixture_stop";
const visibleBrowserHold = process.env.PROVIDER_POOL_UI_TEST_HOLD === "1";
const originalSecret = "provider-pool-ui-original-secret";
const replacementSecret = "provider-pool-ui-replacement-secret";
const newProviderSecret = "provider-pool-ui-new-provider-secret";

async function loadChromium() {
  try {
    return (await import("playwright")).chromium;
  } catch (error) {
    throw new Error(`provider-pool UI 回归需要 Playwright Chromium: ${error?.message || error}`);
  }
}

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForVisibleBrowserStop(stopPromise, timeoutMs = 10 * 60 * 1000) {
  let timeout;
  try {
    await Promise.race([
      stopPromise,
      new Promise((_, reject) => {
        timeout = setTimeout(
          () => reject(new Error("可见浏览器验收夹具等待停止超时")),
          timeoutMs,
        );
      }),
    ]);
  } finally {
    clearTimeout(timeout);
  }
}

async function freePort() {
  const server = net.createServer();
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const port = server.address()?.port || 0;
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  assert.ok(Number.isSafeInteger(port) && port > 0 && port !== 4610);
  return port;
}

async function listen(server) {
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const port = server.address()?.port || 0;
  assert.ok(Number.isSafeInteger(port) && port > 0 && port !== 4610);
  return port;
}

async function closeServer(server) {
  if (!server?.listening) return;
  const closing = new Promise((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
  });
  server.closeAllConnections?.();
  await closing;
}

function startGateway(configPath, logPath) {
  return spawn(process.execPath, [gatewayEntry, "--config", configPath, "--log", logPath], {
    cwd: root,
    stdio: "ignore",
  });
}

async function stopChild(child) {
  if (!child || child.exitCode !== null || child.signalCode) return;
  child.kill("SIGTERM");
  await Promise.race([new Promise((resolve) => child.once("exit", resolve)), wait(5000)]);
  if (child.exitCode === null && !child.signalCode) {
    child.kill("SIGKILL");
    await Promise.race([new Promise((resolve) => child.once("exit", resolve)), wait(5000)]);
  }
}

async function request(url, options = {}) {
  const response = await fetch(url, options);
  const text = await response.text();
  let payload = null;
  try { payload = text ? JSON.parse(text) : null; } catch { /* 保留 text。 */ }
  return { response, text, payload };
}

async function waitForHealth(origin, child, listenAddress) {
  const deadline = Date.now() + 15000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null || child.signalCode) {
      throw new Error(`隔离 gateway 提前退出: ${child.exitCode || child.signalCode}`);
    }
    try {
      const result = await request(`${origin}${healthPath}`, { signal: AbortSignal.timeout(1000) });
      if (
        result.response.ok &&
        result.payload?.process_id === child.pid &&
        result.payload?.listen === listenAddress
      ) return;
    } catch {
      // 启动竞争窗口内继续等待。
    }
    await wait(80);
  }
  throw new Error("隔离 gateway health 超时");
}

function createProviderPool(upstreamPort) {
  return {
    enabled: true,
    max_queued_requests: 100,
    upstream_fetch_concurrency: { enabled: true, limit: 4 },
    selection: {
      mode: "priority_overflow",
      max_provider_switches_per_round: 2,
      max_provider_switches_per_request: 8,
    },
    model_routing: { enabled: true },
    cooldown: { enabled: true },
    circuit_breaker: {
      enabled: true,
      http_5xx_failure_threshold: 1,
      http_5xx_window_ms: 60000,
      transport_failure_threshold: 2,
      transport_window_ms: 30000,
      open_base_ms: 30000,
      open_max_ms: 300000,
      half_open_max_probes: 1,
      recovery_successes_per_step: 3,
      recovery_weight_steps_bps: [2500, 5000, 7500, 10000],
    },
    stateful_affinity: {
      enabled: true,
      max_entries: 50000,
      idle_ttl_ms: 86400000,
      cleanup_interval_ms: 60000,
      miss_policy: "discover_and_bind",
      preserve_previous_response_id: true,
    },
    providers: [{
      id: "provider-a",
      name: "Provider <img src=x onerror=globalThis.__providerPoolXss=1>",
      enabled: true,
      base_url: `http://127.0.0.1:${upstreamPort}/v1`,
      priority: 1,
      weight: 1,
      max_concurrency: 4,
      state_namespace: "provider-a-state",
      cooldown_mode: "inherit",
      circuit_breaker_mode: "inherit",
      responses_state_not_found_codes: ["previous_response_not_found"],
      model_routing: {
        unmapped_policy: "passthrough",
        routes: [{
          id: "route-a",
          requested_model: "gpt-5.6-sol",
          routed_model: "gpt-5.6-terra",
        }],
      },
      accounts: [{
        id: "account-a",
        name: "Account A",
        enabled: true,
        max_concurrency: 4,
        state_scope_id: "provider-a-state",
        credential: { type: "bearer", api_key: originalSecret },
      }],
    }],
  };
}

function attachBrowserDiagnostics(page, origin, diagnostics) {
  page.on("console", (message) => {
    if (message.type() !== "error") return;
    const text = message.text();
    if (text.includes("status of 409") && text.includes("(Conflict)")) {
      diagnostics.casConflictConsole.push(text);
      return;
    }
    diagnostics.console.push(text);
  });
  page.on("pageerror", (error) => diagnostics.console.push(`${error}`));
  page.on("requestfailed", (failedRequest) => {
    if (failedRequest.url().startsWith(origin)) {
      diagnostics.requests.push(
        `${failedRequest.method()} ${failedRequest.url()} ${failedRequest.failure()?.errorText || "failed"}`,
      );
    }
  });
  page.on("response", (response) => {
    if (
      response.url().startsWith(origin) &&
      !response.ok() &&
      !(response.status() === 409 && response.url().endsWith(configPathname))
    ) {
      diagnostics.responses.push(`${response.status()} ${response.request().method()} ${response.url()}`);
    }
  });
}

async function run() {
  const chromium = visibleBrowserHold ? null : await loadChromium();
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-provider-pool-ui-"));
  const upstreamRequests = [];
  let releaseVisibleBrowser;
  const visibleBrowserStopped = new Promise((resolve) => {
    releaseVisibleBrowser = resolve;
  });
  const upstream = http.createServer(async (req, res) => {
    if (req.url === fixtureStopPath) {
      if (req.method !== "POST") {
        res.writeHead(405, { allow: "POST" });
        res.end();
        return;
      }
      res.writeHead(204);
      res.end();
      releaseVisibleBrowser();
      return;
    }
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = Buffer.concat(chunks).toString("utf8");
    let payload = null;
    try { payload = body ? JSON.parse(body) : null; } catch { /* 原始正文由断言暴露。 */ }
    upstreamRequests.push({ authorization: req.headers.authorization, payload });
    if (payload?.metadata?.open_breaker === true) {
      res.writeHead(503, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { type: "server_error", code: "fixture_503" } }));
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ id: "resp-ui", model: payload?.model, output: [] }));
  });
  let child = null;
  let browser = null;
  try {
    const upstreamPort = await listen(upstream);
    const gatewayPort = await freePort();
    const origin = `http://127.0.0.1:${gatewayPort}`;
    const configPath = path.join(tempRoot, "config.json");
    const logPath = path.join(tempRoot, "gateway.log");
    await writeFile(configPath, `${JSON.stringify({
      listen_host: "127.0.0.1",
      listen_port: gatewayPort,
      upstream_base_url: `http://127.0.0.1:${upstreamPort}/v1`,
      intercept_rule_mode: "none",
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      http_5xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      active_probe: { enabled: false },
      provider_pool: createProviderPool(upstreamPort),
    }, null, 2)}\n`, "utf8");
    child = startGateway(configPath, logPath);
    await waitForHealth(origin, child, `127.0.0.1:${gatewayPort}`);

    const breakerTrigger = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        model: "gpt-5.6-sol",
        input: "open breaker",
        metadata: { open_breaker: true },
      }),
    });
    assert.equal(breakerTrigger.response.status, 503, breakerTrigger.text);

    if (visibleBrowserHold) {
      console.log(
        `READY ${origin}${uiPath} stop=http://127.0.0.1:${upstreamPort}${fixtureStopPath}`,
      );
      await waitForVisibleBrowserStop(visibleBrowserStopped);
      console.log(`PASS provider pool visible browser fixture on isolated port ${gatewayPort}`);
      return;
    }

    browser = await chromium.launch({ headless: true });
    const diagnostics = { console: [], requests: [], responses: [], casConflictConsole: [] };
    const page = await browser.newPage({ viewport: { width: 1280, height: 900 } });
    attachBrowserDiagnostics(page, origin, diagnostics);
    await page.goto(`${origin}${uiPath}`, { waitUntil: "networkidle", timeout: 15000 });
    await page.waitForSelector("#providerPoolSection", { state: "visible" });

    const providerA = page.locator('[data-provider-editor][data-provider-id="provider-a"]');
    assert.equal(await providerA.count(), 1, "管理页必须渲染 provider A");
    assert.equal(await providerA.locator('[data-provider-field="id"]').isEditable(), false);
    assert.equal(
      await providerA.locator('[data-account-editor][data-account-id="account-a"] [data-account-field="credential_value"]').inputValue(),
      "",
      "credential 输入框初始必须为空",
    );
    assert.equal((await page.locator("body").innerText()).includes(originalSecret), false);
    assert.equal(await page.evaluate(() => globalThis.__providerPoolXss || 0), 0);
    assert.equal(await page.locator("#providerPoolProviders img").count(), 0, "provider 名称必须按文本渲染");

    const breakerRow = page.locator(
      '[data-health-entry][data-health-feature="circuit_breaker"][data-provider-id="provider-a"]',
    );
    await breakerRow.waitFor({ state: "visible", timeout: 5000 });
    const releaseResponsePromise = page.waitForResponse(
      (response) => response.url().endsWith(healthReleasePath) && response.request().method() === "POST",
    );
    await breakerRow.locator("[data-health-release]").click();
    const releaseResponse = await releaseResponsePromise;
    assert.equal(releaseResponse.status(), 200);
    assert.deepEqual(releaseResponse.request().postDataJSON(), {
      feature: "circuit_breaker",
      scope: { kind: "provider", provider_id: "provider-a", account_id: null, route_id: null },
    });

    await page.locator("#providerPoolSelectionModeSelect").selectOption("weighted_share");
    await page.locator("#providerPoolFetchLimitInput").fill("7");
    await providerA.locator('[data-provider-field="weight"]').fill("3");
    await providerA.locator('[data-route-editor][data-route-id="route-a"] [data-route-field="routed_model"]').fill("gpt-5.6-terra-v2");
    await providerA.locator('[data-account-editor][data-account-id="account-a"] [data-account-field="credential_op"]').selectOption("replace");
    await providerA.locator('[data-account-editor][data-account-id="account-a"] [data-account-field="credential_value"]').fill(replacementSecret);

    await page.locator("#providerPoolAddProviderButton").click();
    const providerEditors = page.locator("[data-provider-editor]");
    assert.equal(await providerEditors.count(), 2, "新增 provider 应立即进入本地草稿");
    const providerB = providerEditors.nth(1);
    assert.equal(await providerB.locator('[data-provider-field="id"]').isEditable(), true);
    const providerBAccount = providerB.locator("[data-account-editor]").first();
    const providerBAccountId = await providerBAccount.locator('[data-account-field="id"]').inputValue();
    assert.equal(
      await providerBAccount.locator('[data-account-field="state_scope_id"]').inputValue(),
      providerBAccountId,
      "新增 provider 的首个账号必须默认使用自己的 account ID 作为 state scope",
    );
    await providerB.locator('[data-action="add-account"]').click();
    const providerBAccounts = providerB.locator("[data-account-editor]");
    assert.equal(await providerBAccounts.count(), 2, "新增账号应立即进入本地草稿");
    const addedProviderBAccount = providerBAccounts.nth(1);
    const addedProviderBAccountId = await addedProviderBAccount.locator('[data-account-field="id"]').inputValue();
    assert.equal(
      await addedProviderBAccount.locator('[data-account-field="state_scope_id"]').inputValue(),
      addedProviderBAccountId,
      "新增账号必须默认使用自己的 account ID 作为 state scope",
    );
    await addedProviderBAccount.locator('[data-action="remove-account"]').click();
    assert.equal(await providerBAccounts.count(), 1, "移除临时账号后保存 payload 应保持原测试规模");
    await providerB.locator('[data-provider-field="name"]').fill("Provider B");
    await providerB.locator('[data-provider-field="base_url"]').fill(`http://127.0.0.1:${upstreamPort}/v1`);
    await providerB.locator('[data-account-field="credential_value"]').fill(newProviderSecret);
    await providerB.locator('[data-action="add-route"]').click();
    const providerBRoute = providerB.locator("[data-route-editor]").first();
    await providerBRoute.locator('[data-route-field="requested_model"]').fill("gpt-5.6-sol");
    await providerBRoute.locator('[data-route-field="routed_model"]').fill("gpt-5.6-terra-b");

    const saveResponsePromise = page.waitForResponse(
      (response) => response.url().endsWith(configPathname) && response.request().method() === "POST",
    );
    await page.locator("#providerPoolSaveButton").click();
    const saveResponse = await saveResponsePromise;
    assert.equal(saveResponse.status(), 200, await saveResponse.text());
    const saveRequest = saveResponse.request().postDataJSON();
    assert.equal(saveRequest.expected_revision, 1);
    assert.equal(saveRequest.provider_pool.selection.mode, "weighted_share");
    assert.equal(saveRequest.provider_pool.upstream_fetch_concurrency.limit, 7);
    assert.equal(saveRequest.provider_pool.providers.length, 2);
    assert.deepEqual(
      saveRequest.credential_ops.map((operation) => operation.op),
      ["replace", "replace"],
      "保留账号必须各有一个明确 credential operation",
    );
    assert.equal(saveRequest.credential_ops[0].value, replacementSecret);
    assert.equal(saveRequest.credential_ops[1].value, newProviderSecret);
    const savePayload = await saveResponse.json();
    assert.equal(JSON.stringify(savePayload).includes(replacementSecret), false);
    assert.equal(JSON.stringify(savePayload).includes(newProviderSecret), false);
    await page.waitForSelector("#providerPoolMessage[data-tone='success']", { timeout: 5000 });
    assert.equal(
      await page.locator('[data-provider-id="provider-a"] [data-account-id="account-a"] [data-account-field="credential_value"]').inputValue(),
      "",
      "保存后 credential 输入框必须重新清空",
    );

    const currentRevision = savePayload.config.config_revision;
    const externalPool = structuredClone(savePayload.config.provider_pool);
    externalPool.providers[0].name = "External winner";
    const externalUpdate = await request(`${origin}${configPathname}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: currentRevision,
        provider_pool: externalPool,
        credential_ops: externalPool.providers.flatMap((provider) => provider.accounts.map((account) => ({
          provider_id: provider.id,
          account_id: account.id,
          op: "keep",
        }))),
      }),
    });
    assert.equal(externalUpdate.response.status, 200, externalUpdate.text);

    const localNameInput = page.locator('[data-provider-id="provider-a"] [data-provider-field="name"]');
    await localNameInput.fill("Local draft preserved");
    const conflictResponsePromise = page.waitForResponse(
      (response) => response.url().endsWith(configPathname) && response.request().method() === "POST",
    );
    await page.locator("#providerPoolSaveButton").click();
    const conflictResponse = await conflictResponsePromise;
    assert.equal(conflictResponse.status(), 409);
    await page.waitForFunction(
      () => document.querySelector("#providerPoolMessage")?.dataset.tone === "error",
    );
    assert.equal(await localNameInput.inputValue(), "Local draft preserved", "409 不得覆写本地草稿");

    const refreshResponsePromise = page.waitForResponse(
      (response) => response.url().endsWith(statusPath) && response.request().method() === "GET",
    );
    await page.locator("#providerPoolRefreshButton").click();
    await refreshResponsePromise;
    await page.waitForFunction(
      () => document.querySelector('[data-provider-id="provider-a"] [data-provider-field="name"]')?.value === "External winner",
    );

    const mobile = await browser.newPage({ viewport: { width: 375, height: 812 } });
    attachBrowserDiagnostics(mobile, origin, diagnostics);
    await mobile.goto(`${origin}${uiPath}`, { waitUntil: "networkidle", timeout: 15000 });
    await mobile.waitForSelector("#providerPoolSection", { state: "visible" });
    const geometry = await mobile.evaluate(() => {
      const rootElement = document.documentElement;
      const section = document.querySelector("#providerPoolSection");
      const rect = section?.getBoundingClientRect();
      return {
        scrollWidth: rootElement.scrollWidth,
        clientWidth: rootElement.clientWidth,
        sectionLeft: rect?.left ?? -1,
        sectionRight: rect?.right ?? Number.POSITIVE_INFINITY,
      };
    });
    assert.ok(geometry.scrollWidth <= geometry.clientWidth + 1, JSON.stringify(geometry));
    assert.ok(geometry.sectionLeft >= 0 && geometry.sectionRight <= 375, JSON.stringify(geometry));

    const affinityInput = mobile.locator("#providerPoolAffinityEnabledInput");
    await affinityInput.waitFor({ state: "visible" });
    const affinityRowFound = await affinityInput.evaluate((input) => {
      const row = input.closest(".provider-pool-toggle");
      row?.scrollIntoView({ block: "end", inline: "nearest", behavior: "auto" });
      return Boolean(row);
    });
    assert.equal(affinityRowFound, true, "Affinity 开关必须存在稳定的可见容器");

    const themeCollision = await mobile.evaluate(() => {
      const input = document.querySelector("#providerPoolAffinityEnabledInput");
      const row = input?.closest(".provider-pool-toggle");
      const button = document.querySelector("#themeToggleButton");
      const box = (element) => {
        if (!element) return null;
        const { left, top, right, bottom, width, height } = element.getBoundingClientRect();
        return { left, top, right, bottom, width, height };
      };
      const rowBox = box(row);
      const buttonBox = box(button);
      const fullyInViewport = (rect) => Boolean(
        rect &&
        rect.width > 0 &&
        rect.height > 0 &&
        rect.left >= -0.5 &&
        rect.top >= -0.5 &&
        rect.right <= window.innerWidth + 0.5 &&
        rect.bottom <= window.innerHeight + 0.5
      );
      const overlapWidth = rowBox && buttonBox
        ? Math.max(0, Math.min(rowBox.right, buttonBox.right) - Math.max(rowBox.left, buttonBox.left))
        : Number.NaN;
      const overlapHeight = rowBox && buttonBox
        ? Math.max(0, Math.min(rowBox.bottom, buttonBox.bottom) - Math.max(rowBox.top, buttonBox.top))
        : Number.NaN;
      return {
        viewport: { width: window.innerWidth, height: window.innerHeight },
        rowBox,
        buttonBox,
        rowFullyInViewport: fullyInViewport(rowBox),
        buttonHasLayoutBox: Boolean(buttonBox && buttonBox.width > 0 && buttonBox.height > 0),
        overlapArea: overlapWidth * overlapHeight,
      };
    });
    assert.ok(
      themeCollision.rowFullyInViewport && themeCollision.buttonHasLayoutBox,
      `主题按钮必须存在且目标行必须完整处于 375x812 可视区: ${JSON.stringify(themeCollision)}`,
    );
    assert.equal(
      themeCollision.overlapArea,
      0,
      `主题按钮不得遮挡已滚入可视区的 Affinity 开关: ${JSON.stringify(themeCollision)}`,
    );

    assert.deepEqual(diagnostics.console, [], "管理页不得出现 console/page error");
    assert.equal(
      diagnostics.casConflictConsole.length,
      1,
      "浏览器通用 409 console 只能来自已归因的 config revision 冲突",
    );
    assert.deepEqual(diagnostics.requests, [], "管理页不得出现同源 request failure");
    assert.deepEqual(diagnostics.responses, [], "除已归因 CAS 409 外不得出现同源非 2xx");
    assert.equal(upstreamRequests[0]?.authorization, `Bearer ${originalSecret}`);

    const saved = JSON.parse(await readFile(configPath, "utf8"));
    assert.equal(saved.config_revision, currentRevision + 1);
    assert.equal(saved.provider_pool.providers.length, 2);
    assert.equal(saved.provider_pool.providers[0].name, "External winner");
    assert.equal(saved.provider_pool.providers[0].accounts[0].credential.api_key, replacementSecret);
    assert.equal(saved.provider_pool.providers[1].accounts[0].credential.api_key, newProviderSecret);
    console.log(`PASS provider pool management UI on isolated port ${gatewayPort}`);
  } finally {
    if (browser) await browser.close().catch(() => {});
    await stopChild(child).catch(() => {});
    await closeServer(upstream).catch(() => {});
    await rm(tempRoot, { recursive: true, force: true });
  }
}

run().catch((error) => {
  console.error(error?.stack || error);
  process.exitCode = 1;
});
