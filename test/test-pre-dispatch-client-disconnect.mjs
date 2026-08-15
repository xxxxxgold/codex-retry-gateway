#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";

const gatewayRoot = path.resolve(import.meta.dirname, "..");
const gatewayEntry = path.join(gatewayRoot, "gateway.mjs");

function assert(condition, message) {
  if (!condition) {
    throw new Error(message);
  }
}

async function getFreePort() {
  const server = net.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  const port = address && typeof address === "object" ? address.port : null;
  server.close();
  await once(server, "close");
  if (!port) {
    throw new Error("无法分配动态空闲端口");
  }
  return port;
}

function startGateway(configPath, logPath, preloadPath, triggerPath) {
  const child = spawn(
    process.execPath,
    ["--require", preloadPath, gatewayEntry, "--config", configPath, "--log", logPath],
    {
      cwd: gatewayRoot,
      env: {
        ...process.env,
        CRG_TEST_STATE_READ_TRIGGER: triggerPath,
      },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  let output = "";
  const collectOutput = (chunk) => {
    output = `${output}${chunk}`.slice(-12000);
  };
  child.stdout.on("data", collectOutput);
  child.stderr.on("data", collectOutput);
  child.getOutput = () => output;
  return child;
}

async function waitForHealth(origin, child, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`隔离 gateway 提前退出:\n${child.getOutput()}`);
    }
    try {
      const response = await fetch(`${origin}/__codex_retry_gateway/health`, {
        cache: "no-store",
      });
      const payload = await response.json();
      if (response.ok && payload?.ok === true && payload?.process_id === child.pid) {
        return;
      }
    } catch {
      // gateway 尚未完成监听时继续轮询。
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`等待隔离 gateway 健康检查超时:\n${child.getOutput()}`);
}

async function waitForChildExit(child, timeoutMs = 5000) {
  let timeoutId = null;
  try {
    await Promise.race([
      once(child, "exit"),
      new Promise((_, reject) => {
        timeoutId = setTimeout(() => reject(new Error("隔离 gateway 未能及时退出")), timeoutMs);
      }),
    ]);
  } finally {
    if (timeoutId !== null) {
      clearTimeout(timeoutId);
    }
  }
}

async function stopGateway(child) {
  if (!child || child.exitCode !== null) {
    return;
  }
  child.kill();
  try {
    await waitForChildExit(child);
  } catch (error) {
    child.kill("SIGKILL");
    await waitForChildExit(child);
    throw error;
  }
}

async function closeServer(server) {
  if (!server?.listening) {
    return;
  }
  const closed = once(server, "close");
  server.close();
  server.closeAllConnections?.();
  await closed;
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-pre-dispatch-disconnect-"));
  let gateway = null;
  let upstream = null;
  let upstreamRequestCount = 0;

  try {
    const upstreamPort = await getFreePort();
    upstream = http.createServer((_req, res) => {
      upstreamRequestCount += 1;
      res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
      res.end(JSON.stringify({ ok: true }));
    });
    upstream.listen(upstreamPort, "127.0.0.1");
    await once(upstream, "listening");

    const gatewayPort = await getFreePort();
    assert(gatewayPort !== 4610, "隔离测试不得使用正在运行的 4610 端口");
    const configPath = path.join(tempRoot, "config.json");
    const logPath = path.join(tempRoot, "gateway.log");
    const statePath = path.join(tempRoot, "state.json");
    const codexConfigPath = path.join(tempRoot, "codex-config.toml");
    const preloadPath = path.join(tempRoot, "delay-state-read.cjs");
    const triggerPath = path.join(tempRoot, "delay-next-state-read.trigger");

    await writeFile(
      configPath,
      `${JSON.stringify({
        listen_host: "127.0.0.1",
        listen_port: gatewayPort,
        upstream_base_url: `http://127.0.0.1:${upstreamPort}`,
        endpoints: ["/responses"],
        intercept_rule_mode: "none",
      }, null, 2)}\n`,
      "utf8",
    );
    await writeFile(statePath, `${JSON.stringify({ codex_config_path: codexConfigPath })}\n`, "utf8");
    await writeFile(codexConfigPath, 'model = "gpt-test"\n', "utf8");
    await writeFile(
      preloadPath,
      [
        'const fs = require("node:fs");',
        'const fsPromises = require("node:fs/promises");',
        'const { syncBuiltinESMExports } = require("node:module");',
        'const originalReadFile = fsPromises.readFile.bind(fsPromises);',
        'async function patchedReadFile(filePath, ...args) {',
        '  const value = await originalReadFile(filePath, ...args);',
        '  const normalizedPath = String(filePath).replace(/\\\\/g, "/").toLowerCase();',
        '  const triggerPath = process.env.CRG_TEST_STATE_READ_TRIGGER;',
        '  if (triggerPath && normalizedPath.endsWith("/state.json") && fs.existsSync(triggerPath)) {',
        '    fs.unlinkSync(triggerPath);',
        '    process.stdout.write("TEST_STATE_READ_DELAY\\n");',
        '    await new Promise((resolve) => setTimeout(resolve, 400));',
        '  }',
        '  return value;',
        '}',
        'fsPromises.readFile = patchedReadFile;',
        'fs.promises.readFile = patchedReadFile;',
        'syncBuiltinESMExports();',
        '',
      ].join("\n"),
      "utf8",
    );

    gateway = startGateway(configPath, logPath, preloadPath, triggerPath);
    const origin = `http://127.0.0.1:${gatewayPort}`;
    await waitForHealth(origin, gateway);
    await writeFile(triggerPath, "delay\n", "utf8");

    const controller = new AbortController();
    const requestPromise = fetch(`${origin}/responses?case=pre-dispatch-disconnect`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "gpt-test", stream: false, input: "pre-dispatch-disconnect" }),
      signal: controller.signal,
    }).then(
      () => null,
      (error) => error,
    );

    const delayDeadline = Date.now() + 3000;
    while (!gateway.getOutput().includes("TEST_STATE_READ_DELAY") && Date.now() < delayDeadline) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    assert(gateway.getOutput().includes("TEST_STATE_READ_DELAY"), "夹具未进入本地配置读取延迟");
    controller.abort();
    const requestError = await requestPromise;
    assert(requestError?.name === "AbortError", "客户端主动取消应收到 AbortError");
    await new Promise((resolve) => setTimeout(resolve, 500));

    const linksPayload = await fetch(
      `${origin}/__codex_retry_gateway/api/request-links?limit=100`,
      { cache: "no-store" },
    ).then((response) => response.json());
    const entry = (linksPayload.entries || []).find((candidate) => {
      try {
        return new URL(candidate.url).searchParams.get("case") === "pre-dispatch-disconnect";
      } catch {
        return false;
      }
    });
    const statusPayload = await fetch(
      `${origin}/__codex_retry_gateway/api/status`,
      { cache: "no-store" },
    ).then((response) => response.json());
    const analyticsPayload = await fetch(
      `${origin}/__codex_retry_gateway/api/analytics/reasoning`,
      { cache: "no-store" },
    ).then((response) => response.json());
    const sample = (analyticsPayload.recent_samples || []).find((candidate) =>
      `${candidate.request_payload_excerpt || ""}`.includes("pre-dispatch-disconnect"),
    );

    assert(upstreamRequestCount === 0, "客户端断连后不应真实请求上游");
    assert(entry?.status === "failed", "派发前断连的请求链接应收口为 failed");
    assert(
      entry?.attempt_count === 0 && entry?.retry_count === 0,
      "派发前断连不得伪造上游 attempt 或 retry",
    );
    assert(entry?.final_action === "client_disconnected", "派发前断连应保留稳定终态动作");
    assert(sample?.upstream_fetch_started_at_ms === null, "派发前断连样本不得伪造 fetch 开始时间");
    assert(
      statusPayload.metrics?.total_proxy_request_count === 0 &&
        statusPayload.metrics?.active_proxy_request_count === 0,
      "派发前断连不得增加代理总数或 active 计数",
    );

    process.stdout.write(`PASS pre-dispatch disconnect on isolated port ${gatewayPort}\n`);
  } finally {
    try {
      await stopGateway(gateway);
    } finally {
      try {
        await closeServer(upstream);
      } finally {
        await rm(tempRoot, { recursive: true, force: true });
      }
    }
  }
}

run().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
