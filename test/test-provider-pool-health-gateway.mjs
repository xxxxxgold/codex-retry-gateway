#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const gatewayEntry = path.join(root, "gateway.mjs");
const healthPath = "/__codex_retry_gateway/health";
const statusPath = "/__codex_retry_gateway/api/status";
const releasePath = "/__codex_retry_gateway/api/provider-pool/health/release";
const secrets = {
  a: "health-provider-a-secret",
  b: "health-provider-b-secret",
  c: "health-provider-c-secret",
};

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

async function listen(server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return server.address().port;
}

async function freePort() {
  const server = net.createServer();
  const port = await listen(server);
  server.close();
  await once(server, "close");
  assert(port !== 4610, "测试必须使用动态非 4610 端口");
  return port;
}

async function closeServer(server) {
  if (!server?.listening) return;
  server.close();
  await once(server, "close");
}

async function request(url, options = {}) {
  const response = await fetch(url, options);
  const text = await response.text();
  let payload = null;
  try { payload = text ? JSON.parse(text) : null; } catch { /* 保留原始正文。 */ }
  return { response, text, payload };
}

function startGateway(configPath, logPath) {
  const child = spawn(process.execPath, [gatewayEntry, "--config", configPath, "--log", logPath], {
    cwd: root,
    env: { ...process.env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout.on("data", (chunk) => { output += chunk.toString(); });
  child.stderr.on("data", (chunk) => { output += chunk.toString(); });
  child.output = () => output;
  return child;
}

async function waitForHealth(origin, child) {
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error(`gateway 提前退出: ${child.output()}`);
    try {
      const result = await request(`${origin}${healthPath}`);
      if (result.response.ok && result.payload?.process_id === child.pid) return;
    } catch {
      // 启动竞态。
    }
    await new Promise((resolve) => setTimeout(resolve, 40));
  }
  throw new Error(`gateway health 超时: ${child.output()}`);
}

async function stopChild(child) {
  if (!child || child.exitCode !== null) return;
  child.kill("SIGTERM");
  await Promise.race([
    once(child, "exit"),
    new Promise((_, reject) => setTimeout(() => reject(new Error("gateway 未退出")), 8000)),
  ]);
}

function provider(id, port, priority) {
  return {
    id: `provider-${id}`,
    name: `Provider ${id.toUpperCase()}`,
    enabled: true,
    base_url: `http://127.0.0.1:${port}/v1`,
    priority,
    weight: 1,
    max_concurrency: 2,
    state_namespace: `provider-${id}-state`,
    cooldown_mode: "inherit",
    circuit_breaker_mode: "inherit",
    responses_state_not_found_codes: ["previous_response_not_found"],
    model_routing: { unmapped_policy: "passthrough", routes: [] },
    accounts: [{
      id: `account-${id}`,
      name: `Account ${id.toUpperCase()}`,
      enabled: true,
      max_concurrency: 2,
      state_scope_id: `provider-${id}-state`,
      credential: { type: "bearer", api_key: secrets[id] },
    }],
  };
}

function createUpstream(id, behavior) {
  const requests = [];
  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = Buffer.concat(chunks).toString("utf8");
    const payload = body ? JSON.parse(body) : null;
    requests.push({ payload, authorization: req.headers.authorization || null });
    assert(
      req.headers.authorization === `Bearer ${secrets[id]}`,
      `provider-${id} 收到错误 credential`,
    );
    if (behavior === "transport_failure") {
      req.socket.destroy();
      return;
    }
    if (behavior === "rate_limit_once" && payload?.metadata?.rate_limit === true) {
      res.writeHead(429, {
        "content-type": "application/json; charset=utf-8",
        "retry-after": "60",
      });
      res.end(JSON.stringify({ error: { code: "rate_limit_exceeded", message: "limited" } }));
      return;
    }
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({
      id: `response-${id}-${requests.length}`,
      model: payload?.model || "unknown",
      output: [{ type: "message", content: [{ type: "output_text", text: id }] }],
      usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
    }));
  });
  return { server, requests };
}

async function proxy(origin, metadata = {}) {
  return request(`${origin}/responses`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ model: "gpt-health", input: "hello", metadata }),
  });
}

async function release(origin, feature, scope, headers = {}) {
  return request(`${origin}${releasePath}`, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify({ feature, scope }),
  });
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-provider-health-gateway-"));
  const configPath = path.join(tempRoot, "config.json");
  const logPath = path.join(tempRoot, "gateway.log");
  const upstreamA = createUpstream("a", "transport_failure");
  const upstreamB = createUpstream("b", "rate_limit_once");
  const upstreamC = createUpstream("c", "success");
  let child = null;
  try {
    const [aPort, bPort, cPort, gatewayPort] = await Promise.all([
      listen(upstreamA.server),
      listen(upstreamB.server),
      listen(upstreamC.server),
      freePort(),
    ]);
    const origin = `http://127.0.0.1:${gatewayPort}`;
    const providerPool = {
      enabled: true,
      max_queued_requests: 100,
      upstream_fetch_concurrency: { enabled: true, limit: 4 },
      selection: {
        mode: "priority_overflow",
        max_provider_switches_per_round: 3,
        max_provider_switches_per_request: 8,
      },
      model_routing: { enabled: false },
      cooldown: {
        enabled: true,
        default_429_ms: 60000,
        all_accounts_429_window_ms: 60000,
        capacity_ms: 30000,
        model_error_ms: 300000,
        retry_after_min_ms: 1000,
        retry_after_max_ms: 900000,
      },
      circuit_breaker: {
        enabled: true,
        transport_failure_threshold: 2,
        transport_window_ms: 30000,
        http_5xx_failure_threshold: 3,
        http_5xx_window_ms: 60000,
        open_base_ms: 30000,
        open_max_ms: 300000,
        half_open_max_probes: 1,
        recovery_successes_per_step: 3,
        recovery_weight_steps_bps: [2500, 5000, 7500, 10000],
      },
      stateful_affinity: {
        enabled: false,
        max_entries: 50000,
        idle_ttl_ms: 86400000,
        cleanup_interval_ms: 60000,
        miss_policy: "discover_and_bind",
        preserve_previous_response_id: true,
      },
      providers: [provider("a", aPort, 1), provider("b", bPort, 2), provider("c", cPort, 3)],
    };
    await writeFile(configPath, `${JSON.stringify({
      listen_host: "127.0.0.1",
      listen_port: gatewayPort,
      upstream_base_url: `http://127.0.0.1:${cPort}/v1`,
      intercept_rule_mode: "none",
      upstream_unavailable_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      http_429_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      http_4xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      http_5xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      error_message_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      provider_pool: providerPool,
    }, null, 2)}\n`, "utf8");
    child = startGateway(configPath, logPath);
    await waitForHealth(origin, child);

    for (let index = 0; index < 3; index += 1) {
      const result = await proxy(origin);
      assert(result.response.status === 200, `breaker 场景请求失败: ${result.text}`);
    }
    assert(upstreamA.requests.length === 2, "两个 distinct transport failure 后 A 应 OPEN");
    assert(upstreamB.requests.length === 3, "A OPEN 后第三个请求应直接由 B 处理");

    const rateLimited = await proxy(origin, { rate_limit: true });
    assert(rateLimited.response.status === 200, `B 429 后 C 切换失败: ${rateLimited.text}`);
    assert(upstreamB.requests.length === 4, "B 应收到一次 429 请求");
    assert(upstreamC.requests.length === 1, "B 冷却后同一请求应切换到 C");
    const afterCooldown = await proxy(origin);
    assert(afterCooldown.response.status === 200);
    assert(upstreamC.requests.length === 2, "A OPEN 且 B 冷却时后续请求应由 C 处理");

    const status = await request(`${origin}${statusPath}`);
    assert(status.response.status === 200, `status 失败: ${status.text}`);
    const publicText = JSON.stringify(status.payload);
    assert(!Object.values(secrets).some((secret) => publicText.includes(secret)), "status 不得泄露 credential");
    assert(!publicText.includes("RuntimeIdentity"), "status 不得泄露 runtime identity 字段");
    assert(
      status.payload.provider_pool_health.breakers.some((entry) =>
        entry.scope.provider_id === "provider-a" && entry.state === "OPEN"),
      "status 应公开 A 的 OPEN 聚合状态",
    );
    assert(
      status.payload.provider_pool_health.cooldowns.some((entry) =>
        entry.scope.provider_id === "provider-b" && entry.scope.account_id === "account-b"),
      "status 应公开 B account cooldown",
    );
    assert(
      status.payload.provider_pool_health.cooldowns.some((entry) =>
        entry.scope.kind === "provider" && entry.scope.provider_id === "provider-b"),
      "单账号 provider 的 429 还应触发 provider 聚合 cooldown",
    );

    const hostile = await release(
      origin,
      "cooldown",
      { kind: "account", provider_id: "provider-b", account_id: "account-b" },
      { origin: "https://hostile.example" },
    );
    assert(hostile.response.status === 403, "hostile Origin 必须被管理 mutation guard 拒绝");

    const releaseB = await release(
      origin,
      "cooldown",
      { kind: "account", provider_id: "provider-b", account_id: "account-b" },
    );
    assert(releaseB.response.status === 200 && releaseB.payload.state === "HALF_OPEN");
    const releaseBProvider = await release(
      origin,
      "cooldown",
      { kind: "provider", provider_id: "provider-b" },
    );
    assert(
      releaseBProvider.response.status === 200 && releaseBProvider.payload.state === "HALF_OPEN",
      "精确解除 account 后还必须单独解除 provider 聚合 cooldown",
    );
    const probeB = await proxy(origin);
    assert(probeB.response.status === 200);
    assert(upstreamB.requests.length === 5, "人工解除后只能由 B 的 half-open probe 恢复");

    const releaseA = await release(
      origin,
      "circuit_breaker",
      { kind: "provider", provider_id: "provider-a" },
    );
    assert(releaseA.response.status === 200 && releaseA.payload.state === "HALF_OPEN");
    const failedProbeA = await proxy(origin);
    assert(failedProbeA.response.status === 200, "A 探针失败后应切回健康 B");
    assert(upstreamA.requests.length === 3, "A 人工解除后只应放行一个真实 probe");

    console.log(`PASS provider pool health gateway on isolated port ${gatewayPort}`);
  } finally {
    await stopChild(child).catch(() => {});
    await closeServer(upstreamA.server).catch(() => {});
    await closeServer(upstreamB.server).catch(() => {});
    await closeServer(upstreamC.server).catch(() => {});
    await rm(tempRoot, { recursive: true, force: true });
  }
}

run().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
