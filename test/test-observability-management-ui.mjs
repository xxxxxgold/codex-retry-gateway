#!/usr/bin/env node

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import http from "node:http";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const root = path.resolve(__dirname, "..");
const gatewayEntry = path.join(root, "gateway.mjs");
const healthPath = "/__codex_retry_gateway/health";
const uiPath = "/__codex_retry_gateway/ui";
const configApiPath = "/__codex_retry_gateway/api/config";

async function loadChromium() {
  try {
    return (await import("playwright")).chromium;
  } catch (error) {
    throw new Error(
      `此浏览器回归需要当前 Node 环境可解析 playwright 并已安装 Chromium: ${error?.message || error}`,
    );
  }
}

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function freePort() {
  const server = net.createServer();
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  const port = typeof address === "object" && address ? address.port : 0;
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  assert.notEqual(port, 4610, "浏览器夹具不得使用真实 gateway 端口 4610");
  return port;
}

function startGateway(configPath, logPath) {
  return spawn(process.execPath, [gatewayEntry, "--config", configPath, "--log", logPath], {
    cwd: root,
    stdio: "ignore",
  });
}

async function stopChild(child) {
  if (!child || child.exitCode !== null || child.signalCode) {
    return;
  }
  child.kill("SIGTERM");
  await Promise.race([
    new Promise((resolve) => child.once("exit", resolve)),
    wait(5000),
  ]);
  if (child.exitCode === null && !child.signalCode) {
    child.kill("SIGKILL");
    await Promise.race([
      new Promise((resolve) => child.once("exit", resolve)),
      wait(5000),
    ]);
  }
}

async function waitHealth(origin, child, expectedListen) {
  const deadline = Date.now() + 15000;
  let lastError = null;
  while (Date.now() < deadline) {
    if (child.exitCode !== null || child.signalCode) {
      throw new Error(`隔离 gateway 提前退出，exit=${child.exitCode} signal=${child.signalCode}`);
    }
    try {
      const remainingMs = Math.max(1, deadline - Date.now());
      const response = await fetch(`${origin}${healthPath}`, {
        signal: AbortSignal.timeout(Math.min(1000, remainingMs)),
      });
      const payload = await response.json();
      if (
        response.ok &&
        payload?.ok === true &&
        payload.process_id === child.pid &&
        payload.listen === expectedListen
      ) {
        return;
      }
      lastError = new Error(
        `health 未匹配隔离 gateway: status=${response.status} pid=${payload?.process_id} listen=${payload?.listen}`,
      );
    } catch (error) {
      lastError = error;
    }
    await wait(100);
  }
  throw lastError || new Error("隔离 gateway 未在限定时间内就绪");
}

async function startFakeUpstream() {
  const server = http.createServer(async (req, res) => {
    for await (const _chunk of req) { /* 消耗请求体，避免夹具连接悬挂。 */ }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ object: "fixture", data: [] }));
  });
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  const port = typeof address === "object" && address ? address.port : 0;
  assert.ok(port > 0, "假上游必须获得动态端口");
  return {
    origin: `http://127.0.0.1:${port}`,
    async close() {
      await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    },
  };
}

async function run() {
  const chromium = await loadChromium();
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-observability-ui-"));
  let child = null;
  let browser = null;
  let upstream = null;
  try {
    const port = await freePort();
    const origin = `http://127.0.0.1:${port}`;
    const configPath = path.join(tempRoot, "config.json");
    const logPath = path.join(tempRoot, "gateway.log");
    upstream = await startFakeUpstream();
    await writeFile(configPath, `${JSON.stringify({
      listen_host: "127.0.0.1",
      listen_port: port,
      upstream_base_url: upstream.origin,
      endpoints: ["/responses"],
      active_probe: { enabled: false },
      observability: { persistence_mode: "lightweight" },
    }, null, 2)}\n`, "utf8");
    child = startGateway(configPath, logPath);
    await waitHealth(origin, child, `127.0.0.1:${port}`);

    const browserErrors = [];
    const failedRequests = [];
    const failedResponses = [];
    browser = await chromium.launch({ headless: true });
    const page = await browser.newPage({ viewport: { width: 1280, height: 900 } });
    page.on("console", (message) => {
      if (message.type() === "error") {
        browserErrors.push(message.text());
      }
    });
    page.on("pageerror", (error) => browserErrors.push(`${error}`));
    page.on("requestfailed", (request) => {
      if (request.url().startsWith(origin)) {
        failedRequests.push(`${request.method()} ${request.url()} ${request.failure()?.errorText || "failed"}`);
      }
    });
    page.on("response", (response) => {
      if (response.url().startsWith(origin) && response.status() >= 400) {
        failedResponses.push(`${response.status()} ${response.request().method()} ${response.url()}`);
      }
    });

    await page.goto(`${origin}${uiPath}`, { waitUntil: "networkidle", timeout: 15000 });
    await page.waitForSelector("#observabilityPersistenceModeSelect", { state: "visible" });
    assert.equal(
      await page.locator("#observabilityPersistenceModeSelect").inputValue(),
      "lightweight",
      "管理页初始观测模式应为 lightweight",
    );
    assert.equal(
      await page.locator("#analyticsFlushMegabytesInput").isDisabled(),
      true,
      "lightweight 模式下 audit 专属阈值应禁用",
    );

    await page.locator("#observabilityPersistenceModeSelect").selectOption("audit");
    assert.equal(
      await page.locator("#analyticsFlushMegabytesInput").isEnabled(),
      true,
      "切换 audit 后 analytics 阈值应可编辑",
    );
    await page.locator("#analyticsFlushSampleThresholdInput").fill("7");
    await page.locator("#analyticsFlushMegabytesInput").fill("8");
    await page.locator("#analyticsFlushSecondsInput").fill("3");
    await page.locator("#analyticsMemoryMegabytesInput").fill("16");
    await page.locator("#interceptErrorsFlushRecordThresholdInput").fill("5");
    await page.locator("#interceptErrorsFlushMegabytesInput").fill("2");
    await page.locator("#interceptErrorsFlushSecondsInput").fill("4");
    await page.locator("#interceptErrorsMemoryMegabytesInput").fill("8");
    await page.locator("#logFlushKilobytesInput").fill("128");
    await page.locator("#logFlushSecondsInput").fill("0.75");
    await page.locator("#logMaxFileMegabytesInput").fill("60");
    await page.locator("#logRetentionMegabytesInput").fill("300");
    await page.locator("#logQueueMegabytesInput").fill("8");

    const saveResponsePromise = page.waitForResponse(
      (response) => response.url().endsWith(configApiPath) && response.request().method() === "POST",
      { timeout: 15000 },
    );
    await page.locator("#saveButton").click();
    const saveResponse = await saveResponsePromise;
    assert.equal(saveResponse.status(), 200, "管理页观测配置保存应返回 200");
    const savePayload = await saveResponse.json();
    assert.equal(
      savePayload?.config?.observability?.persistence_mode,
      "audit",
      "保存响应应返回 audit 模式",
    );
    await page.waitForSelector("#messageBox[data-tone='success']", { timeout: 5000 });
    assert.deepEqual(browserErrors, [], "管理页不应出现 console 或页面错误");
    assert.deepEqual(failedRequests, [], "管理页不应出现同源请求失败");
    assert.deepEqual(failedResponses, [], "管理页不应出现同源 HTTP 错误响应");

    const saved = JSON.parse(await readFile(configPath, "utf8"));
    assert.deepEqual(saved.observability, {
      persistence_mode: "audit",
      analytics: {
        flush_sample_threshold: 7,
        flush_byte_threshold: 8 * 1024 * 1024,
        flush_max_delay_ms: 3000,
        memory_limit_bytes: 16 * 1024 * 1024,
      },
      intercept_errors: {
        flush_record_threshold: 5,
        flush_byte_threshold: 2 * 1024 * 1024,
        flush_max_delay_ms: 4000,
        memory_limit_bytes: 8 * 1024 * 1024,
      },
      logs: {
        max_file_bytes: 60 * 1024 * 1024,
        retention_max_bytes: 300 * 1024 * 1024,
        queue_max_bytes: 8 * 1024 * 1024,
        flush_byte_threshold: 128 * 1024,
        flush_max_delay_ms: 750,
      },
    }, "管理页单位换算后写入的 observability 配置不正确");
    console.log("PASS observability management UI on isolated dynamic port");
  } finally {
    if (browser) {
      await browser.close().catch(() => {});
    }
    try {
      await stopChild(child);
    } finally {
      if (upstream) {
        await upstream.close().catch(() => {});
      }
      await rm(tempRoot, { recursive: true, force: true });
    }
  }
}

run().catch((error) => {
  console.error(error?.stack || error);
  process.exit(1);
});
