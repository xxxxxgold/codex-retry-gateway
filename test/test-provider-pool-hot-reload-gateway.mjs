#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const gatewayEntry = path.join(root, "gateway.mjs");
const healthPath = "/__codex_retry_gateway/health";
const statusPath = "/__codex_retry_gateway/api/status";
const configPathname = "/__codex_retry_gateway/api/config";
const oldSecret = "provider-hot-reload-old-secret-5f6a91";
const newSecret = "provider-hot-reload-new-secret-a8c247";

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

function deferred() {
  let resolve;
  const promise = new Promise((settle) => {
    resolve = settle;
  });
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

function startGateway(configPath, logPath) {
  const child = spawn(process.execPath, [gatewayEntry, "--config", configPath, "--log", logPath], {
    cwd: root,
    env: { ...process.env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout.on("data", (chunk) => {
    output += chunk.toString();
  });
  child.stderr.on("data", (chunk) => {
    output += chunk.toString();
  });
  child.output = () => output;
  return child;
}

async function stopChild(child) {
  if (!child || child.exitCode !== null) return;
  child.kill("SIGTERM");
  await Promise.race([
    once(child, "exit"),
    new Promise((_, reject) => {
      setTimeout(() => reject(new Error("gateway 未退出")), 8000);
    }),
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
  try {
    payload = text ? JSON.parse(text) : null;
  } catch {
    // 测试断言会保留原始响应文本。
  }
  return { response, text, payload, error: null };
}

async function waitFor(predicate, label, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error("等待 " + label + " 超时");
}

async function waitForHealth(origin, child) {
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error("gateway 提前退出: " + child.output());
    }
    const result = await request(origin + healthPath);
    if (result.response?.ok && result.payload?.process_id === child.pid) return;
    await new Promise((resolve) => setTimeout(resolve, 40));
  }
  throw new Error("gateway health 超时: " + child.output());
}

function createUpstream(label, holdGates) {
  const records = [];
  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const payload = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    const id = payload?.metadata?.id;
    records.push({
      label,
      id,
      authorization: req.headers.authorization || null,
      payload,
      at: Date.now(),
    });
    const gate = holdGates.get(id);
    if (gate) await gate.promise;
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({
      id: "resp-" + label + "-" + id,
      model: payload.model,
      output: [],
    }));
  });
  return { server, records };
}

function buildProviderPool(upstreamPort, secret, limits = {}) {
  const globalLimit = limits.globalLimit || 2;
  const providerLimit = limits.providerLimit || 2;
  const accountLimit = limits.accountLimit || 2;
  const stateNamespace = limits.stateNamespace || "provider-hot-state-v1";
  const stateScopeId = limits.stateScopeId || "provider-hot-state-v1";
  return {
    enabled: true,
    max_queued_requests: 100,
    upstream_fetch_concurrency: { enabled: true, limit: globalLimit },
    selection: {
      mode: "priority_overflow",
      max_provider_switches_per_round: 0,
      max_provider_switches_per_request: 0,
    },
    model_routing: {
      enabled: true,
      provider_rules: [{
        id: "hot-rule-v1",
        requested_model: "gpt-hot-reload",
        mode: "exclusive",
        provider_ids: ["provider-a"],
      }],
    },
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
      base_url: "http://127.0.0.1:" + upstreamPort + "/v1",
      priority: 1,
      weight: 1,
      max_concurrency: providerLimit,
      state_namespace: stateNamespace,
      cooldown_mode: "inherit",
      circuit_breaker_mode: "inherit",
      responses_state_not_found_codes: [],
      model_routing: { unmapped_policy: "passthrough", routes: [] },
      accounts: [{
        id: "account-a",
        name: "Account A",
        enabled: true,
        max_concurrency: accountLimit,
        state_scope_id: stateScopeId,
        credential: { type: "bearer", api_key: secret },
      }],
    }],
  };
}

function postResponse(origin, id) {
  return request(origin + "/responses", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: "Bearer arbitrary-client-key",
    },
    body: JSON.stringify({
      model: "gpt-hot-reload",
      input: id,
      metadata: { id },
    }),
  });
}

function postConfig(origin, expectedRevision, providerPool, credentialOp) {
  return request(origin + configPathname, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      expected_revision: expectedRevision,
      provider_pool: providerPool,
      credential_ops: [{
        provider_id: "provider-a",
        account_id: "account-a",
        ...credentialOp,
      }],
    }),
  });
}

async function readStatus(origin) {
  const result = await request(origin + statusPath);
  assert(result.response?.status === 200, "status 请求失败: " + (result.error || result.text));
  return result.payload;
}

function findRuntimeAccount(snapshot) {
  return snapshot?.providers?.[0]?.accounts?.[0] || null;
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-provider-pool-hot-reload-"));
  const configPath = path.join(tempRoot, "config.json");
  const logPath = path.join(tempRoot, "gateway.log");
  const holdGates = new Map([
    ["cap-old-1", deferred()],
    ["cap-old-2", deferred()],
    ["identity-old", deferred()],
  ]);
  const upstreamA = createUpstream("a", holdGates);
  const upstreamB = createUpstream("b", holdGates);
  const pendingRequests = new Set();
  let child = null;

  const track = (promise) => {
    pendingRequests.add(promise);
    promise.finally(() => pendingRequests.delete(promise)).catch(() => {});
    return promise;
  };

  try {
    const upstreamAPort = await listen(upstreamA.server);
    const upstreamBPort = await listen(upstreamB.server);
    const gatewayPort = await freePort();
    const origin = "http://127.0.0.1:" + gatewayPort;
    const initialPool = buildProviderPool(upstreamAPort, oldSecret);
    await writeFile(configPath, JSON.stringify({
      listen_host: "127.0.0.1",
      listen_port: gatewayPort,
      upstream_base_url: "http://127.0.0.1:" + upstreamAPort + "/v1",
      max_concurrent_requests_enabled: true,
      max_concurrent_requests: 8,
      intercept_rule_mode: "none",
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      http_429_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      http_4xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      http_5xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      error_message_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      provider_pool: initialPool,
    }, null, 2) + "\n", "utf8");

    child = startGateway(configPath, logPath);
    await waitForHealth(origin, child);

    const oldOne = track(postResponse(origin, "cap-old-1"));
    const oldTwo = track(postResponse(origin, "cap-old-2"));
    await waitFor(
      () => upstreamA.records.filter((entry) => entry.id?.startsWith("cap-old-")).length === 2,
      "两个旧 revision 请求占满上游",
    );
    const beforeLower = await readStatus(origin);
    assert(beforeLower.provider_pool_runtime.global.inflight === 2, "旧 revision 应持有两个 global lease");
    assert(beforeLower.provider_pool_runtime.providers[0].inflight === 2, "旧 revision 应持有两个 provider lease");
    assert(findRuntimeAccount(beforeLower.provider_pool_runtime)?.inflight === 2, "旧 revision 应持有两个 account lease");

    const loweredPool = JSON.parse(JSON.stringify(beforeLower.config.provider_pool));
    loweredPool.upstream_fetch_concurrency.limit = 1;
    loweredPool.providers[0].max_concurrency = 1;
    loweredPool.providers[0].accounts[0].max_concurrency = 1;
    loweredPool.model_routing.provider_rules[0].id = "hot-rule-v2";
    const lowerResult = await postConfig(
      origin,
      beforeLower.config.config_revision,
      loweredPool,
      { op: "keep" },
    );
    assert(lowerResult.response?.status === 200, "降低 cap 失败: " + lowerResult.text);
    const loweredRevision = lowerResult.payload.config.config_revision;
    assert(lowerResult.payload.provider_pool_runtime.global.inflight === 2, "新 revision 必须继承旧 global inflight");
    assert(lowerResult.payload.provider_pool_runtime.providers[0].inflight === 2, "新 revision 必须继承旧 provider inflight");
    assert(findRuntimeAccount(lowerResult.payload.provider_pool_runtime)?.inflight === 2, "新 revision 必须继承旧 account inflight");

    const loweredWaiter = track(postResponse(origin, "cap-new-waiter"));
    await new Promise((resolve) => setTimeout(resolve, 120));
    assert(!upstreamA.records.some((entry) => entry.id === "cap-new-waiter"), "降 cap 后 waiter 不得从零计数提前 dispatch");

    holdGates.get("cap-old-1").resolve();
    const oldOneResult = await oldOne;
    assert(oldOneResult.response?.status === 200, "第一个旧请求失败");
    await new Promise((resolve) => setTimeout(resolve, 120));
    assert(!upstreamA.records.some((entry) => entry.id === "cap-new-waiter"), "inflight 等于新 cap 时仍不得 grant");

    holdGates.get("cap-old-2").resolve();
    const oldTwoResult = await oldTwo;
    assert(oldTwoResult.response?.status === 200, "第二个旧请求失败");
    await waitFor(
      () => upstreamA.records.some((entry) => entry.id === "cap-new-waiter"),
      "旧 lease 全释放后唤醒新 revision waiter",
    );
    const loweredWaiterResult = await loweredWaiter;
    assert(loweredWaiterResult.response?.status === 200, "降 cap waiter 最终失败");
    const afterLower = await readStatus(origin);
    assert(afterLower.config.config_revision === loweredRevision, "waiter 必须使用降低 cap 后的 revision");
    assert(afterLower.provider_pool_runtime.global.inflight === 0, "cap 场景结束后 global inflight 应归零");
    const hotRuleSamples = afterLower.reasoning_behavior?.recent_samples || [];
    assert(
      hotRuleSamples.filter((sample) => sample.provider_rule_id === "hot-rule-v1").length === 2,
      "热更新前已经取得的两个 physical lease 必须保留旧 rule snapshot",
    );
    assert(
      hotRuleSamples.some((sample) =>
        sample.provider_rule_id === "hot-rule-v2" &&
        sample.provider_rule_mode === "exclusive" &&
        sample.provider_rule_tier === "exclusive"),
      "runtime replacement 唤醒的 waiter 必须从新 snapshot 重新计算 rule",
    );

    const identityOld = track(postResponse(origin, "identity-old"));
    await waitFor(
      () => upstreamA.records.some((entry) => entry.id === "identity-old"),
      "旧 identity holder 到达 A",
    );
    const beforeIdentityChange = await readStatus(origin);
    const replacedPool = JSON.parse(JSON.stringify(beforeIdentityChange.config.provider_pool));
    replacedPool.providers[0].base_url = "http://127.0.0.1:" + upstreamBPort + "/v1";
    replacedPool.providers[0].state_namespace = "provider-hot-state-v2";
    replacedPool.providers[0].accounts[0].state_scope_id = "provider-hot-state-v2";
    const replaceResult = await postConfig(
      origin,
      beforeIdentityChange.config.config_revision,
      replacedPool,
      { op: "replace", value: newSecret },
    );
    assert(replaceResult.response?.status === 200, "替换 identity 配置失败: " + replaceResult.text);
    const replacedRevision = replaceResult.payload.config.config_revision;
    const duringDrain = replaceResult.payload.provider_pool_runtime;
    assert(duringDrain.global.inflight === 1, "旧 holder 必须继续占用跨 revision global lease");
    assert(
      duringDrain.draining.some((entry) =>
        entry.providerId === "provider-a" &&
        entry.configRevision === beforeIdentityChange.config.config_revision &&
        entry.inflight === 1),
      "旧 provider/account identity 应在引用归零前公开为 draining",
    );
    const publicReplaceText = JSON.stringify(replaceResult.payload);
    assert(!publicReplaceText.includes(oldSecret), "配置响应不得泄露旧 credential");
    assert(!publicReplaceText.includes(newSecret), "配置响应不得泄露新 credential");
    assert(!publicReplaceText.includes("RuntimeIdentity"), "配置响应不得泄露 runtime identity 字段");
    const diskConfig = JSON.parse(await readFile(configPath, "utf8"));
    assert(
      diskConfig.provider_pool.providers[0].accounts[0].credential.api_key === newSecret,
      "replace credential 只应写入受保护 config",
    );

    const identityNew = track(postResponse(origin, "identity-new"));
    await new Promise((resolve) => setTimeout(resolve, 120));
    assert(upstreamB.records.length === 0, "旧 lease 未释放前新 identity 不得绕过 global cap");

    holdGates.get("identity-old").resolve();
    const identityOldResult = await identityOld;
    assert(identityOldResult.response?.status === 200, "旧 identity 在途请求不得被热更新中断");
    await waitFor(
      () => upstreamB.records.some((entry) => entry.id === "identity-new"),
      "旧 identity 释放后新 waiter 到达 B",
    );
    const identityNewResult = await identityNew;
    assert(identityNewResult.response?.status === 200, "新 identity 请求失败");

    const oldIdentityRecord = upstreamA.records.find((entry) => entry.id === "identity-old");
    const newIdentityRecord = upstreamB.records.find((entry) => entry.id === "identity-new");
    assert(oldIdentityRecord?.authorization === "Bearer " + oldSecret, "旧 attempt 必须保留旧 credential snapshot");
    assert(newIdentityRecord?.authorization === "Bearer " + newSecret, "新 attempt 必须使用新 credential");
    assert(newIdentityRecord?.payload?.metadata?.id === "identity-new", "热更新不得改写请求内容");

    await waitFor(async () => {
      const status = await readStatus(origin);
      return status.provider_pool_runtime.draining.length === 0;
    }, "旧 identity tombstone 引用归零后清理");
    const finalStatus = await readStatus(origin);
    assert(finalStatus.config.config_revision === replacedRevision, "最终 status 应公开新 revision");
    assert(
      finalStatus.config.provider_pool.providers[0].base_url ===
        "http://127.0.0.1:" + upstreamBPort + "/v1",
      "最终 public config 应公开新 base URL",
    );
    assert(
      finalStatus.config.provider_pool.providers[0].accounts[0].state_scope_id === "provider-hot-state-v2",
      "最终 public config 应公开新 state scope",
    );
    const finalText = JSON.stringify(finalStatus);
    assert(!finalText.includes(oldSecret) && !finalText.includes(newSecret), "status 不得泄露 credential");
    assert(!finalText.includes("RuntimeIdentity"), "status 不得泄露 runtime identity");

    const disabledRoutingPool = JSON.parse(JSON.stringify(finalStatus.config.provider_pool));
    disabledRoutingPool.model_routing.enabled = false;
    const disableRouting = await postConfig(
      origin,
      finalStatus.config.config_revision,
      disabledRoutingPool,
      { op: "keep" },
    );
    assert(disableRouting.response?.status === 200, "关闭 model routing 失败: " + disableRouting.text);
    const defaultResult = await postResponse(origin, "rule-disabled-default");
    assert(defaultResult.response?.status === 200, "关闭规则后的默认 dispatch 失败");
    const disabledStatus = await readStatus(origin);
    const defaultSample = disabledStatus.reasoning_behavior?.recent_samples?.[0];
    assert(defaultSample?.provider_rule_id === null, "关闭规则后 rule id 必须恢复 null");
    assert(defaultSample?.provider_rule_mode === null, "关闭规则后 rule mode 必须恢复 null");
    assert(defaultSample?.provider_rule_tier === "default", "关闭规则后 tier 必须恢复 default");

    console.log("PASS provider pool hot reload gateway on isolated port " + gatewayPort);
  } finally {
    for (const gate of holdGates.values()) gate.resolve();
    await Promise.allSettled([...pendingRequests]);
    await stopChild(child).catch(() => {});
    await closeServer(upstreamA.server).catch(() => {});
    await closeServer(upstreamB.server).catch(() => {});
    await rm(tempRoot, { recursive: true, force: true });
  }
}

run().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
