#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import {
  acquireCompositeLease,
  createProviderPoolRuntime,
  hasStaticProviderPoolCandidate,
  releaseCompositeLease,
  retireProviderPoolRuntime,
  tryAcquireCompositeLease,
} from "../provider-pool-runtime.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const gatewayEntry = path.join(root, "gateway.mjs");
const healthPath = "/__codex_retry_gateway/health";
const requestLinksPath = "/__codex_retry_gateway/api/request-links";
const providerSecret = "provider-lease-secret";

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

function deferred() {
  let resolve;
  const promise = new Promise((settle) => { resolve = settle; });
  return { promise, resolve };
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

function startGateway(configPath, logPath, { preloadPath = null, env = {} } = {}) {
  const args = preloadPath
    ? ["--import", pathToFileURL(preloadPath).href, gatewayEntry]
    : [gatewayEntry];
  args.push("--config", configPath, "--log", logPath);
  const child = spawn(process.execPath, args, {
    cwd: root,
    env: { ...process.env, ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout.on("data", (chunk) => { output += chunk.toString(); });
  child.stderr.on("data", (chunk) => { output += chunk.toString(); });
  child.output = () => output;
  return child;
}

async function stopChild(child) {
  if (!child || child.exitCode !== null) return;
  child.kill("SIGTERM");
  await Promise.race([
    once(child, "exit"),
    new Promise((_, reject) => setTimeout(() => reject(new Error("gateway 未退出")), 8000)),
  ]);
}

async function request(url, options = {}) {
  let response;
  try {
    response = await fetch(url, options);
  } catch (error) {
    return { response: null, text: "", payload: null, error };
  }
  const text = await response.text();
  let payload = null;
  try { payload = text ? JSON.parse(text) : null; } catch { /* keep raw */ }
  return { response, text, payload };
}

async function waitFor(predicate, label, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`等待 ${label} 超时`);
}

async function waitForRequestPhase(origin, id, expectedPhase, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const snapshot = await request(`${origin}${requestLinksPath}`);
    const entry = [
      ...(snapshot.payload?.entries || []),
      ...(snapshot.payload?.queued_entries || []),
    ].find((candidate) => {
      try {
        return new URL(candidate.url).searchParams.get("lease_id") === id;
      } catch {
        return false;
      }
    });
    if (entry?.phase === expectedPhase) return entry;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`等待 ${id} request-link phase=${expectedPhase} 超时`);
}

async function waitForHealth(origin, child) {
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error(`gateway 提前退出: ${child.output()}`);
    try {
      const result = await request(`${origin}${healthPath}`);
      if (result.response?.ok && result.payload?.process_id === child.pid) return;
    } catch {
      // startup race
    }
    await new Promise((resolve) => setTimeout(resolve, 40));
  }
  throw new Error(`gateway health 超时: ${child.output()}`);
}

function buildProviderPool(upstreamPort) {
  return {
    enabled: true,
    max_queued_requests: 100,
    upstream_fetch_concurrency: { enabled: true, limit: 1 },
    selection: {
      mode: "priority_overflow",
      max_provider_switches_per_round: 0,
      max_provider_switches_per_request: 0,
    },
    model_routing: { enabled: false },
    cooldown: { enabled: false },
    circuit_breaker: { enabled: false },
    stateful_affinity: {
      enabled: false,
      max_entries: 50000,
      idle_ttl_ms: 86400000,
      cleanup_interval_ms: 60000,
      miss_policy: "discover_and_bind",
      preserve_previous_response_id: true,
    },
    providers: [{
      id: "provider-a",
      name: "Provider A",
      enabled: true,
      base_url: `http://127.0.0.1:${upstreamPort}/v1`,
      priority: 1,
      weight: 1,
      max_concurrency: 1,
      state_namespace: "provider-a-state",
      cooldown_mode: "inherit",
      circuit_breaker_mode: "inherit",
      responses_state_not_found_codes: [],
      model_routing: { unmapped_policy: "passthrough", routes: [] },
      accounts: [{
        id: "account-a",
        name: "Account A",
        enabled: true,
        max_concurrency: 1,
        state_scope_id: "provider-a-state",
        credential: { type: "bearer", api_key: providerSecret },
      }],
    }],
  };
}

function postResponse(origin, id, options = {}) {
  return request(`${origin}/responses?lease_id=${encodeURIComponent(id)}`, {
    method: "POST",
    ...options,
    headers: { "content-type": "application/json", ...(options.headers || {}) },
    body: JSON.stringify({ model: "gpt-test", input: id, metadata: { id } }),
  });
}

function postModelResponse(origin, id, model) {
  return request(`${origin}/responses`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ model, input: id, metadata: { id } }),
  });
}

function runtimeTask(requestId, extra = {}) {
  return {
    requestId,
    endpointKind: "responses",
    requestedModel: "gpt-test",
    ...extra,
  };
}

function requireLease(result, message) {
  assert(result.lease, `${message}: ${result.reason || "无 lease"}`);
  return result.lease;
}

async function testPureDispatchWaiterLifecycle() {
  const pool = buildProviderPool(12345);
  const runtime = createProviderPoolRuntime(pool);
  const holder = requireLease(
    tryAcquireCompositeLease(runtime, runtimeTask("holder")),
    "holder 应取得复合租约",
  );

  const abortController = new AbortController();
  const abortedWaiter = acquireCompositeLease(
    runtime,
    runtimeTask("aborted-waiter"),
    { signal: abortController.signal },
  );
  assert(runtime.dispatchWaiters.length === 1, "满载请求应进入 dispatch waiter");
  abortController.abort();
  const abortedResult = await abortedWaiter;
  assert(abortedResult.reason === "client_aborted", "client abort 应原位清理 dispatch waiter");
  assert(runtime.dispatchWaiters.length === 0, "abort 后不得残留 dispatch waiter");

  const shutdownWaiter = acquireCompositeLease(runtime, runtimeTask("shutdown-waiter"));
  assert(runtime.dispatchWaiters.length === 1, "shutdown 前请求应保持等待");
  retireProviderPoolRuntime(runtime, "gateway_shutting_down");
  const shutdownResult = await shutdownWaiter;
  assert(shutdownResult.reason === "gateway_shutting_down", "shutdown 应解开 dispatch waiter");
  assert(runtime.dispatchWaiters.length === 0, "shutdown 后不得残留 dispatch waiter");
  releaseCompositeLease(runtime, holder);

  const strictPool = buildProviderPool(12346);
  strictPool.model_routing.enabled = true;
  strictPool.providers[0].model_routing = { unmapped_policy: "strict", routes: [] };
  const strictRuntime = createProviderPoolRuntime(strictPool);
  assert(
    !hasStaticProviderPoolCandidate(strictRuntime, runtimeTask("strict-miss")),
    "strict 未映射模型不得形成静态候选",
  );
  const strictResult = await acquireCompositeLease(strictRuntime, runtimeTask("strict-miss"));
  assert(strictResult.reason === "no_static_candidate", "静态无路由候选应立即返回明确原因");
  assert(strictRuntime.dispatchWaiters.length === 0, "静态无候选不得制造永久 waiter");
}

async function testPureDispatchWaiterBypass() {
  const pool = buildProviderPool(12347);
  const providerB = JSON.parse(JSON.stringify(pool.providers[0]));
  providerB.id = "provider-b";
  providerB.name = "Provider B";
  providerB.base_url = "http://127.0.0.1:12348/v1";
  providerB.state_namespace = "provider-b-state";
  providerB.accounts[0].id = "account-b";
  providerB.accounts[0].name = "Account B";
  providerB.accounts[0].state_scope_id = "provider-b-state";
  providerB.accounts[0].credential.api_key = "provider-b-secret";
  pool.providers.push(providerB);
  pool.upstream_fetch_concurrency.limit = 2;
  const runtime = createProviderPoolRuntime(pool);
  const affinityA = {
    providerId: "provider-a",
    accountId: "account-a",
    routedModel: "gpt-test",
  };
  const affinityB = {
    providerId: "provider-b",
    accountId: "account-b",
    routedModel: "gpt-test",
  };
  const holder = requireLease(
    tryAcquireCompositeLease(runtime, runtimeTask("holder-a", { affinity: affinityA })),
    "A holder 应取得租约",
  );
  let earlierSettled = false;
  const earlier = acquireCompositeLease(
    runtime,
    runtimeTask("earlier-a", { affinity: affinityA }),
  ).finally(() => { earlierSettled = true; });
  assert(runtime.dispatchWaiters.length === 1, "A-only 早票据应等待");
  const laterResult = await acquireCompositeLease(
    runtime,
    runtimeTask("later-b", { affinity: affinityB }),
  );
  const laterLease = requireLease(laterResult, "B-only 后票据应绕过 A-only waiter");
  assert(laterLease.providerId === "provider-b", "后票据必须使用自己的 B 候选");
  assert(!earlierSettled, "被绕过的早票据必须继续保留");
  releaseCompositeLease(runtime, laterLease);
  releaseCompositeLease(runtime, holder);
  const earlierLease = requireLease(await earlier, "A 释放后早票据应优先获租约");
  releaseCompositeLease(runtime, earlierLease);
}

async function run() {
  await testPureDispatchWaiterLifecycle();
  await testPureDispatchWaiterBypass();
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-provider-pool-leases-"));
  const configPath = path.join(tempRoot, "config.json");
  const logPath = path.join(tempRoot, "gateway.log");
  const codexConfigPath = path.join(tempRoot, "codex-config.toml");
  const restoreBackupPath = path.join(tempRoot, "codex-config.backup.toml");
  const runtimeStatePath = path.join(tempRoot, "state.json");
  const cancelPreloadPath = path.join(tempRoot, "delay-reader-cancel.mjs");
  const cancelStartedPath = path.join(tempRoot, "reader-cancel-started");
  const cancelReleasePath = path.join(tempRoot, "reader-cancel-release");
  const bypassCancelStartedPath = path.join(tempRoot, "bypass-reader-cancel-started");
  const bypassCancelReleasePath = path.join(tempRoot, "bypass-reader-cancel-release");
  const holdGates = new Map([
    ["hold-first", deferred()],
    ["hold-hot", deferred()],
    ["hold-shutdown", deferred()],
  ]);
  const records = [];
  const attemptsById = new Map();
  const upstream = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const payload = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    const id = payload?.metadata?.id;
    const attempt = (attemptsById.get(id) || 0) + 1;
    attemptsById.set(id, attempt);
    records.push({ id, attempt, at: Date.now(), authorization: req.headers.authorization || null });
    if (id !== "hot-waiter") {
      assert(req.headers.authorization === `Bearer ${providerSecret}`, "上游必须收到受管 credential");
    }

    if (holdGates.has(id)) {
      await holdGates.get(id).promise;
    }
    if (id === "retry-holder" && attempt === 1) {
      res.writeHead(503, { "content-type": "application/json; charset=utf-8" });
      res.end(JSON.stringify({ error: { type: "server_error", code: "temporary", message: "retry" } }));
      return;
    }
    if (id === "sse-cleanup-holder" || id === "sse-bypass-error-holder") {
      res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8" });
      res.flushHeaders();
      res.write(`data: ${JSON.stringify({
        type: "response.completed",
        response: {
          id: `${id}-response`,
          status: "completed",
          usage: {
            output_tokens_details: {
              reasoning_tokens: id === "sse-cleanup-holder" ? 516 : 128,
            },
          },
        },
      })}\n\n`);
      return;
    }
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ id: `${id}-${attempt}`, model: payload.model, output: [] }));
  });

  let child = null;
  try {
    const upstreamPort = await listen(upstream);
    const gatewayPort = await freePort();
    const origin = `http://127.0.0.1:${gatewayPort}`;
    await writeFile(codexConfigPath, '[model_providers.test]\nbase_url = "http://gateway.invalid"\n', "utf8");
    await writeFile(restoreBackupPath, '[model_providers.test]\nbase_url = "http://original.invalid"\n', "utf8");
    await writeFile(runtimeStatePath, `${JSON.stringify({
      provider_name: "test",
      codex_config_path: codexConfigPath,
      latest_backup_path: restoreBackupPath,
    }, null, 2)}\n`, "utf8");
    await writeFile(cancelPreloadPath, `
import { existsSync, writeFileSync } from "node:fs";

const originalFetch = globalThis.fetch;
globalThis.fetch = async function delayedReaderCancelFetch(input, init = {}) {
  let requestId = null;
  try {
    const body = Buffer.isBuffer(init.body) ? init.body.toString("utf8") : String(init.body || "");
    requestId = JSON.parse(body)?.metadata?.id || null;
  } catch {
    requestId = null;
  }
  const response = await originalFetch(input, init);
  if (
    !["sse-cleanup-holder", "sse-bypass-error-holder"].includes(requestId) ||
    !response.body
  ) return response;
  const originalGetReader = response.body.getReader.bind(response.body);
  response.body.getReader = (...args) => {
    const reader = originalGetReader(...args);
    let readCount = 0;
    const cancelStartedPath = requestId === "sse-bypass-error-holder"
      ? process.env.PROVIDER_POOL_BYPASS_CANCEL_STARTED_PATH
      : process.env.PROVIDER_POOL_CANCEL_STARTED_PATH;
    const cancelReleasePath = requestId === "sse-bypass-error-holder"
      ? process.env.PROVIDER_POOL_BYPASS_CANCEL_RELEASE_PATH
      : process.env.PROVIDER_POOL_CANCEL_RELEASE_PATH;
    return {
      get closed() { return reader.closed; },
      read(...readArgs) {
        readCount += 1;
        if (requestId === "sse-bypass-error-holder" && readCount > 1) {
          return Promise.reject(new TypeError("terminated"));
        }
        return reader.read(...readArgs);
      },
      releaseLock: (...releaseArgs) => reader.releaseLock(...releaseArgs),
      async cancel(reason) {
        writeFileSync(cancelStartedPath, "started", "utf8");
        while (!existsSync(cancelReleasePath)) {
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
        return reader.cancel(reason);
      },
    };
  };
  return response;
};
`, "utf8");
    await writeFile(configPath, `${JSON.stringify({
      listen_host: "127.0.0.1",
      listen_port: gatewayPort,
      upstream_base_url: `http://127.0.0.1:${upstreamPort}/v1`,
      max_concurrent_requests_enabled: true,
      max_concurrent_requests: 4,
      intercept_rule_mode: "reasoning_tokens",
      guard_retry_attempts: 0,
      http_5xx_retry: { enabled: true, max_retries: 1, interval_ms: 300 },
      provider_pool: buildProviderPool(upstreamPort),
    }, null, 2)}\n`, "utf8");
    child = startGateway(configPath, logPath, {
      preloadPath: cancelPreloadPath,
      env: {
        PROVIDER_POOL_CANCEL_STARTED_PATH: cancelStartedPath,
        PROVIDER_POOL_CANCEL_RELEASE_PATH: cancelReleasePath,
        PROVIDER_POOL_BYPASS_CANCEL_STARTED_PATH: bypassCancelStartedPath,
        PROVIDER_POOL_BYPASS_CANCEL_RELEASE_PATH: bypassCancelReleasePath,
      },
    });
    await waitForHealth(origin, child);

    const first = postResponse(origin, "hold-first");
    await waitFor(() => records.some((entry) => entry.id === "hold-first"), "首个持槽请求到达上游");
    await waitForRequestPhase(origin, "hold-first", "running");
    let secondSettled = false;
    const second = postResponse(origin, "hold-second").finally(() => { secondSettled = true; });
    const abortController = new AbortController();
    const abortedWaiter = postResponse(origin, "abort-waiter", {
      signal: abortController.signal,
    });
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert(!secondSettled, "provider/account 满载时后续请求应等待，不得立即返回错误");
    assert(!records.some((entry) => entry.id === "hold-second"), "满载等待期间不得突破 physical cap");
    const dispatchWaitingEntry = await waitForRequestPhase(
      origin,
      "hold-second",
      "dispatch_waiting",
    );
    assert(dispatchWaitingEntry.attempt_count === 0, "dispatch wait 不得伪造 upstream attempt");
    abortController.abort();
    const abortedResult = await abortedWaiter;
    assert(abortedResult.error, "dispatch waiter client abort 应终止客户端请求");
    assert(!records.some((entry) => entry.id === "abort-waiter"), "abort waiter 不得创建 upstream attempt");
    holdGates.get("hold-first").resolve();
    const [firstResult, secondResult] = await Promise.all([first, second]);
    assert(firstResult.response?.status === 200, `首个持槽请求失败: ${firstResult.error || firstResult.text}`);
    assert(secondResult.response?.status === 200, `等待后的请求失败: ${secondResult.error || secondResult.text}`);

    const retryHolder = postResponse(origin, "retry-holder");
    await waitFor(
      () => records.some((entry) => entry.id === "retry-holder" && entry.attempt === 1),
      "retry-holder 首次 503",
    );
    const retryWaitingEntry = await waitForRequestPhase(
      origin,
      "retry-holder",
      "retry_waiting",
    );
    assert(retryWaitingEntry.attempt_count === 1, "retry wait 必须保留已完成的真实 attempt 计数");
    const retryFollower = await postResponse(origin, "retry-follower");
    assert(retryFollower.response?.status === 200, `retry wait 期间后继请求失败: ${retryFollower.error || retryFollower.text}`);
    const retryHolderResult = await retryHolder;
    assert(retryHolderResult.response?.status === 200, `retry-holder 最终失败: ${retryHolderResult.error || retryHolderResult.text}`);
    const retryOrder = records
      .filter((entry) => entry.id === "retry-holder" || entry.id === "retry-follower")
      .map((entry) => `${entry.id}:${entry.attempt}`);
    assert(
      retryOrder.join(",") === "retry-holder:1,retry-follower:1,retry-holder:2",
      `retry wait 必须释放 physical lease，实际顺序: ${retryOrder.join(",")}`,
    );

    const cleanupHolder = request(`${origin}/responses?lease_id=sse-cleanup-holder`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        model: "gpt-test",
        input: "sse-cleanup-holder",
        stream: true,
        metadata: { id: "sse-cleanup-holder" },
      }),
    });
    await waitFor(() => existsSync(cancelStartedPath), "SSE reader.cancel 开始");
    let cleanupFollowerSettled = false;
    const cleanupFollower = postResponse(origin, "sse-cleanup-follower")
      .finally(() => { cleanupFollowerSettled = true; });
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert(!cleanupFollowerSettled, "reader.cancel cleanup 未完成前后继请求必须继续等待 physical lease");
    assert(
      !records.some((entry) => entry.id === "sse-cleanup-follower"),
      "reader.cancel cleanup 未完成前不得开始第二个真实 fetch",
    );
    await writeFile(cancelReleasePath, "release", "utf8");
    const [cleanupHolderResult, cleanupFollowerResult] = await Promise.all([
      cleanupHolder,
      cleanupFollower,
    ]);
    assert(cleanupHolderResult.response?.status === 502, "reasoning block 应在 cleanup 后返回 502");
    assert(cleanupFollowerResult.response?.status === 200, "cleanup 完成后 waiter 应取得 lease");

    const bypassStatus = await request(`${origin}/__codex_retry_gateway/api/status`);
    const bypassPool = JSON.parse(JSON.stringify(bypassStatus.payload.config.provider_pool));
    bypassPool.stateful_affinity.enabled = true;
    const bypassSave = await request(`${origin}/__codex_retry_gateway/api/config`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: bypassStatus.payload.config.config_revision,
        endpoints: ["/chat/completions"],
        provider_pool: bypassPool,
        credential_ops: [{ provider_id: "provider-a", account_id: "account-a", op: "keep" }],
      }),
    });
    assert(bypassSave.response?.status === 200, `启用 bypass affinity fixture 失败: ${bypassSave.text}`);
    const bypassHolder = request(`${origin}/responses?lease_id=sse-bypass-error-holder`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        model: "gpt-test",
        input: "sse-bypass-error-holder",
        stream: true,
        metadata: { id: "sse-bypass-error-holder" },
      }),
    });
    await waitFor(
      () => existsSync(bypassCancelStartedPath),
      "bypass SSE read error 后 reader.cancel 开始",
    );
    let bypassFollowerSettled = false;
    const bypassFollower = postResponse(origin, "sse-bypass-error-follower")
      .finally(() => { bypassFollowerSettled = true; });
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert(
      !bypassFollowerSettled,
      "bypass reader.cancel cleanup 未完成前后继请求必须继续等待 physical lease",
    );
    assert(
      !records.some((entry) => entry.id === "sse-bypass-error-follower"),
      "bypass reader.cancel cleanup 未完成前不得开始第二个真实 fetch",
    );
    await writeFile(bypassCancelReleasePath, "release", "utf8");
    const [bypassHolderResult, bypassFollowerResult] = await Promise.all([
      bypassHolder,
      bypassFollower,
    ]);
    assert(bypassHolderResult.response?.status === 502, "bypass SSE 断流应稳定失败");
    assert(bypassFollowerResult.response?.status === 200, "bypass cleanup 后 waiter 应取得 lease");

    const strictStatus = await request(`${origin}/__codex_retry_gateway/api/status`);
    const strictPool = JSON.parse(JSON.stringify(strictStatus.payload.config.provider_pool));
    strictPool.model_routing.enabled = true;
    strictPool.providers[0].model_routing = {
      unmapped_policy: "strict",
      routes: [{
        id: "gpt-test-route",
        requested_model: "gpt-test",
        routed_model: "gpt-test",
      }],
    };
    const strictSave = await request(`${origin}/__codex_retry_gateway/api/config`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: strictStatus.payload.config.config_revision,
        provider_pool: strictPool,
        credential_ops: [{ provider_id: "provider-a", account_id: "account-a", op: "keep" }],
      }),
    });
    assert(strictSave.response?.status === 200, `启用 strict route 失败: ${strictSave.text}`);
    const strictMiss = await postModelResponse(origin, "strict-miss", "gpt-unmapped");
    assert(
      strictMiss.response?.status === 503 &&
        strictMiss.payload?.error?.code === "provider_pool_no_eligible_candidate",
      `静态无路由候选应立即返回明确错误: ${strictMiss.text}`,
    );
    assert(!records.some((entry) => entry.id === "strict-miss"), "静态无候选不得调用 upstream");

    const hotHolder = postResponse(origin, "hold-hot");
    await waitFor(() => records.some((entry) => entry.id === "hold-hot"), "热关闭前持槽请求到达上游");
    let hotWaiterSettled = false;
    const hotWaiter = postResponse(origin, "hot-waiter", {
      headers: { authorization: "Bearer client-legacy-secret" },
    }).finally(() => { hotWaiterSettled = true; });
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert(!hotWaiterSettled, "热关闭前 waiter 应受 pool physical cap 约束");

    const status = await request(`${origin}/__codex_retry_gateway/api/status`);
    const disabledPool = JSON.parse(JSON.stringify(status.payload.config.provider_pool));
    disabledPool.enabled = false;
    const disableResult = await request(`${origin}/__codex_retry_gateway/api/config`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: status.payload.config.config_revision,
        provider_pool: disabledPool,
        credential_ops: [{ provider_id: "provider-a", account_id: "account-a", op: "keep" }],
      }),
    });
    assert(disableResult.response?.status === 200, `热关闭 provider pool 失败: ${disableResult.text}`);
    const hotWaiterResult = await hotWaiter;
    assert(hotWaiterResult.response?.status === 200, `热关闭后的 legacy 请求失败: ${hotWaiterResult.text}`);
    const hotWaiterRecord = records.find((entry) => entry.id === "hot-waiter");
    assert(
      hotWaiterRecord?.authorization === "Bearer client-legacy-secret",
      "热关闭后尚未开始的 waiter 应切到 legacy Authorization",
    );
    holdGates.get("hold-hot").resolve();
    const hotHolderResult = await hotHolder;
    assert(hotHolderResult.response?.status === 200, "热关闭不得中断已经开始的 pool attempt");

    const reenabledPool = JSON.parse(JSON.stringify(disableResult.payload.config.provider_pool));
    reenabledPool.enabled = true;
    const reenableResult = await request(`${origin}/__codex_retry_gateway/api/config`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: disableResult.payload.config.config_revision,
        provider_pool: reenabledPool,
        credential_ops: [{ provider_id: "provider-a", account_id: "account-a", op: "keep" }],
      }),
    });
    assert(reenableResult.response?.status === 200, `关机场景重开 provider pool 失败: ${reenableResult.text}`);
    const shutdownHolder = postResponse(origin, "hold-shutdown");
    await waitFor(
      () => records.some((entry) => entry.id === "hold-shutdown"),
      "关机前持槽请求到达上游",
    );
    let shutdownWaiterSettled = false;
    const shutdownWaiter = postResponse(origin, "shutdown-waiter")
      .finally(() => { shutdownWaiterSettled = true; });
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert(!shutdownWaiterSettled, "关机前 dispatch waiter 应保持等待");
    const restoreResult = await request(`${origin}/__codex_retry_gateway/api/restore`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{}",
    });
    assert(
      restoreResult.response?.status === 202 && restoreResult.payload?.ok === true,
      `隔离 restore 应触发 graceful shutdown: ${restoreResult.text}`,
    );
    const shutdownWaiterResult = await shutdownWaiter;
    assert(
      shutdownWaiterResult.response?.status === 503 &&
        shutdownWaiterResult.payload?.error?.code === "gateway_shutting_down",
      `shutdown 应以稳定 503 解开 dispatch waiter: ${shutdownWaiterResult.text}`,
    );
    assert(
      !records.some((entry) => entry.id === "shutdown-waiter"),
      "shutdown waiter 不得创建 upstream attempt",
    );
    holdGates.get("hold-shutdown").resolve();
    const shutdownHolderResult = await shutdownHolder;
    assert(shutdownHolderResult.response?.status === 200, "shutdown 不得中断已开始的 pool attempt");
    if (child.exitCode === null) {
      await Promise.race([
        once(child, "exit"),
        new Promise((_, reject) => setTimeout(() => reject(new Error("shutdown 后 gateway 未退出")), 8000)),
      ]);
    }

    console.log(`PASS provider pool lease lifecycle on isolated port ${gatewayPort}`);
  } finally {
    await writeFile(cancelReleasePath, "release", "utf8").catch(() => {});
    await writeFile(bypassCancelReleasePath, "release", "utf8").catch(() => {});
    for (const gate of holdGates.values()) gate.resolve();
    await stopChild(child).catch(() => {});
    await closeServer(upstream).catch(() => {});
    await rm(tempRoot, { recursive: true, force: true });
  }
}

run().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
