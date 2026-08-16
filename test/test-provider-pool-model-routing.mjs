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
const requestLinksPath = "/__codex_retry_gateway/api/request-links";
const interceptErrorsPath = "/__codex_retry_gateway/api/intercept-errors";
const reasoningBehaviorPath = "/__codex_retry_gateway/api/analytics/reasoning";
const logsPath = "/__codex_retry_gateway/api/logs";
const clientSecret = "client-secret-must-not-leave-gateway";
const providerASecret = "CREDENTIAL";
const providerBSecret = "provider-b-secret-routing";
const providerBoundarySecret = "q[";
const providerSelfOverlapSecret = "aa";
const providerCredentialRedaction = "[MASKED]";
const invalidatedRepresentationHeaders = [
  "etag",
  "content-md5",
  "digest",
  "content-digest",
  "repr-digest",
  "last-modified",
  "content-range",
  "accept-ranges",
];

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

async function freePort() {
  const server = net.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = server.address()?.port;
  server.close();
  await once(server, "close");
  assert(port && port !== 4610, "测试必须使用动态非 4610 端口");
  return port;
}

async function listen(server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return server.address().port;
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
  try { payload = text ? JSON.parse(text) : null; } catch { /* keep raw */ }
  return { response, text, payload };
}

async function readLatestRequestLinkDetail(origin) {
  const list = await request(`${origin}${requestLinksPath}`);
  assert(list.response.status === 200, `读取 request-links 失败: ${list.text}`);
  const latest = list.payload?.entries?.at(-1);
  assert(Number.isInteger(latest?.seq), "request-links 缺少最新请求 seq");
  const detail = await request(`${origin}${requestLinksPath}/${latest.seq}`);
  assert(detail.response.status === 200, `读取 request-link 详情失败: ${detail.text}`);
  return detail.payload?.entry;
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
      // startup race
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

function createProviderPool(aPort, bPort) {
  return {
    enabled: true,
    max_queued_requests: 100,
    upstream_fetch_concurrency: { enabled: true, limit: 4 },
    selection: {
      mode: "priority_overflow",
      max_provider_switches_per_round: 2,
      max_provider_switches_per_request: 8,
    },
    model_routing: {
      enabled: true,
      provider_rules: [{
        id: "sol-provider-preference",
        requested_model: "gpt-5.6-sol",
        mode: "fallback",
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
    providers: [
      {
        id: "provider-a",
        name: "Provider A",
        enabled: true,
        base_url: `http://127.0.0.1:${aPort}/v1`,
        priority: 1,
        weight: 1,
        max_concurrency: 4,
        state_namespace: "provider-a-state",
        cooldown_mode: "inherit",
        circuit_breaker_mode: "inherit",
        responses_state_not_found_codes: ["previous_response_not_found"],
        model_routing: {
          unmapped_policy: "passthrough",
          routes: [{ id: "a-sol", requested_model: "gpt-5.6-sol", routed_model: "gpt-5.6-terra-a" }],
        },
        accounts: [{
          id: "account-a",
          name: "Account A",
          enabled: true,
          max_concurrency: 4,
          state_scope_id: "provider-a-state",
          credential: { type: "bearer", api_key: providerASecret },
        }],
      },
      {
        id: "provider-b",
        name: "Provider B",
        enabled: true,
        base_url: `http://127.0.0.1:${bPort}/v1`,
        priority: 2,
        weight: 1,
        max_concurrency: 4,
        state_namespace: "provider-b-state",
        cooldown_mode: "inherit",
        circuit_breaker_mode: "inherit",
        responses_state_not_found_codes: ["previous_response_not_found"],
        model_routing: {
          unmapped_policy: "passthrough",
          routes: [{ id: "b-sol", requested_model: "gpt-5.6-sol", routed_model: "gpt-5.6-terra-b" }],
        },
        accounts: [{
          id: "account-b",
          name: "Account B",
          enabled: true,
          max_concurrency: 4,
          state_scope_id: "provider-b-state",
          credential: { type: "bearer", api_key: providerBSecret },
        }],
      },
    ],
  };
}

function createUpstream(alias, secret, { failWhen = null, errorWhen = null } = {}) {
  const requests = [];
  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = Buffer.concat(chunks).toString("utf8");
    let payload = null;
    try { payload = body ? JSON.parse(body) : null; } catch { /* keep raw */ }
    const record = {
      alias,
      path: req.url,
      authorization: req.headers.authorization || null,
      cookie: req.headers.cookie || null,
      body,
      payload,
    };
    requests.push(record);
    const expectedSecret = typeof secret === "function" ? secret() : secret;
    assert(record.authorization === `Bearer ${expectedSecret}`, `${alias} 收到错误的上游 credential`);
    assert(!body.includes(clientSecret), `${alias} 不得看到客户端 credential`);
    const configuredError = typeof errorWhen === "function" ? errorWhen(record) : null;
    if (configuredError) {
      const contentType = configuredError.contentType || "application/json; charset=utf-8";
      if (configuredError.statusMessage) res.statusMessage = configuredError.statusMessage;
      res.writeHead(configuredError.status, {
        "content-type": contentType,
        "set-cookie": `${alias}-error-session=must-not-reach-client; HttpOnly`,
        ...(configuredError.headers || {}),
      });
      if (configuredError.terminateStream) {
        res.flushHeaders();
        res.write(configuredError.prefix || ": keepalive\n\n");
        setTimeout(() => res.destroy(), 20);
      } else if (Array.isArray(configuredError.chunks)) {
        res.socket.setNoDelay(true);
        res.flushHeaders();
        for (const chunk of configuredError.chunks) {
          res.write(chunk);
          const chunkDelayMs = configuredError.chunkDelayMs ?? 20;
          if (chunkDelayMs > 0) {
            await new Promise((resolve) => setTimeout(resolve, chunkDelayMs));
          }
        }
        res.end();
      } else {
        res.end(configuredError.body ?? JSON.stringify(configuredError.payload));
      }
      return;
    }
    if (typeof failWhen === "function" && failWhen(record)) {
      req.socket.destroy();
      return;
    }
    res.writeHead(200, {
      "content-type": "application/json; charset=utf-8",
      "set-cookie": `${alias}-session=must-not-reach-client; HttpOnly`,
    });
    res.end(JSON.stringify({
      id: `${alias}-response-${requests.length}`,
      model: payload?.model || "unknown",
      output: [{ type: "message", content: [{ type: "output_text", text: alias }] }],
      usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
    }));
  });
  return { server, requests };
}

function copyPublicPool(pool) {
  return JSON.parse(JSON.stringify(pool));
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-provider-pool-routing-"));
  const configPath = path.join(tempRoot, "config.json");
  const logPath = path.join(tempRoot, "gateway.log");
  let providerAExpectedSecret = providerASecret;
  const providerA = createUpstream("provider-a", () => providerAExpectedSecret, {
    failWhen: (record) => record.payload?.metadata?.failover === true,
    errorWhen: (record) => {
      switch (record.payload?.metadata?.switch_failure) {
        case "http_401":
          return { status: 401, payload: { error: { code: "unauthorized", message: "bad key" } } };
        case "structured_auth":
          return { status: 403, payload: { error: { code: "invalid_api_key", message: "bad key" } } };
        case "model_error":
          return { status: 400, payload: { error: { code: "model_not_found", message: "missing model" } } };
        case "capacity":
          return { status: 400, payload: { error: { code: "server_is_overloaded", message: "busy" } } };
        case "capacity_message_only":
          return {
            status: 400,
            payload: {
              error: {
                message: "Selected model is at capacity. Please try a different model.",
              },
            },
          };
        case "credential_echo_non_stream":
          return {
            status: 200,
            statusMessage: providerASecret,
            headers: {
              "x-provider-debug": `credential=${providerASecret}`,
              etag: '"stale-provider-representation"',
              "content-md5": "c3RhbGU=",
              digest: "sha-256=c3RhbGU=",
              "content-digest": "sha-256=:c3RhbGU=:",
              "repr-digest": "sha-256=:c3RhbGU=:",
              "last-modified": "Fri, 15 Aug 2025 00:00:00 GMT",
              "content-range": "bytes 0-9/10",
              "accept-ranges": "bytes",
            },
            payload: {
              id: "provider-a-credential-echo-non-stream",
              object: "response",
              status: "completed",
              model: record.payload?.model || "unknown",
              output: [{
                type: "message",
                content: [{ type: "output_text", text: `upstream saw ${providerASecret}` }],
              }],
              usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
            },
          };
        case "credential_echo_sse_split": {
          const body = `data: ${JSON.stringify({
            type: "response.completed",
            response: {
              id: "provider-a-credential-echo-sse",
              object: "response",
              status: "completed",
              model: record.payload?.model || "unknown",
              output: [{
                type: "message",
                content: [{ type: "output_text", text: `upstream saw ${providerASecret}` }],
              }],
              usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
            },
          })}\n\ndata: [DONE]\n\n`;
          const bodyBytes = Buffer.from(body, "utf8");
          const secretBytes = Buffer.from(providerASecret, "utf8");
          const secretOffset = bodyBytes.indexOf(secretBytes);
          const splitWithinSecret = Number(record.payload?.metadata?.credential_split_at);
          const chunks = record.payload?.metadata?.credential_one_byte_chunks === true
            ? [...bodyBytes].map((byte) => Buffer.from([byte]))
            : [
                bodyBytes.subarray(0, secretOffset + splitWithinSecret),
                bodyBytes.subarray(secretOffset + splitWithinSecret),
              ];
          return {
            status: 200,
            contentType: "text/event-stream; charset=utf-8",
            chunks,
            chunkDelayMs: record.payload?.metadata?.credential_one_byte_chunks === true ? 0 : 5,
          };
        }
        case "credential_echo_sse_repeated": {
          const body = `data: ${JSON.stringify({
            type: "response.completed",
            response: {
              id: "provider-a-credential-echo-sse-repeated",
              object: "response",
              status: "completed",
              model: record.payload?.model || "unknown",
              output: [{
                type: "message",
                content: [{
                  type: "output_text",
                  text: `first=${providerASecret}; second=${providerASecret}`,
                }],
              }],
            },
          })}\n\ndata: [DONE]\n\n`;
          return {
            status: 200,
            contentType: "text/event-stream; charset=utf-8",
            chunks: [...Buffer.from(body, "utf8")].map((byte) => Buffer.from([byte])),
            chunkDelayMs: 0,
          };
        }
        case "credential_prefix_clean_eof": {
          const prefixLength = Number(record.payload?.metadata?.credential_prefix_length);
          return {
            status: 200,
            contentType: "text/plain; charset=utf-8",
            body: Buffer.from(providerASecret, "utf8").subarray(0, prefixLength),
          };
        }
        case "credential_prefix_error_eof": {
          const prefixLength = Number(record.payload?.metadata?.credential_prefix_length);
          return {
            status: 200,
            contentType: "text/plain; charset=utf-8",
            terminateStream: true,
            prefix: Buffer.from(providerASecret, "utf8").subarray(0, prefixLength),
          };
        }
        case "credential_null_body":
          return {
            status: 204,
            contentType: "text/plain; charset=utf-8",
            body: null,
          };
        case "credential_marker_boundary":
          return {
            status: 200,
            statusMessage: `${providerAExpectedSecret[0]}${providerAExpectedSecret}`,
            contentType: "text/plain; charset=utf-8",
            headers: {
              "x-provider-debug": `${providerAExpectedSecret[0]}${providerAExpectedSecret}`,
            },
            body: `${providerAExpectedSecret[0]}${providerAExpectedSecret}`,
          };
        case "credential_self_overlap":
          return {
            status: 200,
            contentType: "text/plain; charset=utf-8",
            body: `${providerAExpectedSecret}${providerAExpectedSecret[0]}`,
          };
        case "credential_partial_content":
          return {
            status: 206,
            contentType: "text/plain; charset=utf-8",
            headers: {
              "content-range": "bytes 0-6/12",
              "accept-ranges": "bytes",
            },
            body: `prefix ${providerAExpectedSecret}`,
          };
        case "credential_echo_policy":
          return {
            status: 400,
            payload: {
              error: {
                message:
                  `Selected model is at capacity. Please try a different model. credential=${providerASecret}`,
              },
            },
          };
        case "sse_capacity":
          return {
            status: 200,
            contentType: "text/event-stream; charset=utf-8",
            body: `data: ${JSON.stringify({
              type: "response.failed",
              response: { error: { code: "server_is_overloaded", message: "busy" } },
            })}\n\ndata: [DONE]\n\n`,
          };
        case "sse_terminated":
          return {
            status: 200,
            contentType: "text/event-stream; charset=utf-8",
            terminateStream: true,
            prefix: ": keepalive\n\n",
          };
        case "sse_terminated_after_progress":
          return {
            status: 200,
            contentType: "text/event-stream; charset=utf-8",
            terminateStream: true,
            prefix: `data: ${JSON.stringify({
              type: "response.output_text.delta",
              delta: "partial-output",
            })}\n\n`,
          };
        default:
          return null;
      }
    },
  });
  const providerB = createUpstream("provider-b", providerBSecret);
  let child = null;
  try {
    const aPort = await listen(providerA.server);
    const bPort = await listen(providerB.server);
    const gatewayPort = await freePort();
    const origin = `http://127.0.0.1:${gatewayPort}`;
    const providerPool = createProviderPool(aPort, bPort);
    await writeFile(configPath, `${JSON.stringify({
      listen_host: "127.0.0.1",
      listen_port: gatewayPort,
      upstream_base_url: `http://127.0.0.1:${aPort}/v1`,
      intercept_rule_mode: "none",
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      capacity_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
      http_4xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
      provider_pool: providerPool,
    }, null, 2)}\n`, "utf8");
    child = startGateway(configPath, logPath);
    await waitForHealth(origin, child);

    const replaceProviderASecret = async (nextSecret) => {
      const status = await request(`${origin}${statusPath}`);
      assert(status.response.status === 200, status.text);
      const result = await request(`${origin}${configPathname}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          expected_revision: status.payload.config.config_revision,
          provider_pool: copyPublicPool(status.payload.config.provider_pool),
          credential_ops: [
            {
              provider_id: "provider-a",
              account_id: "account-a",
              op: "replace",
              value: nextSecret,
            },
            { provider_id: "provider-b", account_id: "account-b", op: "keep" },
          ],
        }),
      });
      assert(result.response.status === 200, `替换 provider A credential 失败: ${result.text}`);
      providerAExpectedSecret = nextSecret;
    };

    const originalBody = {
      model: "gpt-5.6-sol",
      input: [{ role: "user", content: [{ type: "input_text", text: "hello" }] }],
      instructions: "keep instructions",
      tools: [{ type: "function", name: "tool" }],
      metadata: { sentinel: "keep metadata" },
      previous_response_id: "opaque-state-id",
    };
    const first = await request(`${origin}/responses`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${clientSecret}`,
        cookie: "client-session=must-not-reach-provider",
      },
      body: JSON.stringify(originalBody),
    });
    assert(first.response.status === 200, `A 路由请求失败: ${first.text}`);
    assert(first.response.headers.get("set-cookie") === null, "pool 响应不得向客户端转发 Set-Cookie");
    assert(providerA.requests.length === 1, "首个请求应到达 A");
    assert(providerA.requests[0].cookie === null, "pool 请求不得向 A 转发客户端 Cookie");
    assert(providerA.requests[0].payload.model === "gpt-5.6-terra-a", "A 应将 sol 映射为 terra-a");
    assert(providerA.requests[0].payload.previous_response_id === originalBody.previous_response_id, "模型路由不得删除 previous_response_id");
    assert(providerA.requests[0].payload.input[0].content[0].text === "hello", "模型路由不得改变 input");

    const firstRequestLink = await readLatestRequestLinkDetail(origin);
    assert(firstRequestLink?.phase === "completed", "成功请求的 request-link phase 应收口为 completed");
    assert(firstRequestLink?.attempts?.length === 1, "首个请求应公开一个真实 provider attempt");
    const firstAttempt = firstRequestLink.attempts[0];
    assert(firstAttempt.provider_id === "provider-a", "attempt 必须公开 provider_id");
    assert(firstAttempt.account_id === "account-a", "attempt 必须公开 account_id");
    assert(firstAttempt.route_id === "a-sol", "attempt 必须公开 route_id");
    assert(firstAttempt.provider_rule_id === "sol-provider-preference", "attempt 必须公开 provider_rule_id");
    assert(firstAttempt.provider_rule_mode === "fallback", "attempt 必须公开 provider_rule_mode");
    assert(firstAttempt.provider_rule_tier === "preferred", "首选 attempt 必须公开 preferred tier");
    assert(Number.isSafeInteger(firstAttempt.config_revision), "attempt 必须公开 config_revision");
    assert(firstAttempt.requested_model === "gpt-5.6-sol", "attempt 必须区分 requested_model");
    assert(firstAttempt.routed_model === "gpt-5.6-terra-a", "attempt 必须区分 routed_model");
    assert(firstAttempt.observed_model === "gpt-5.6-terra-a", "attempt 必须区分 observed_model");
    assert(firstAttempt.selection_mode === "priority_overflow", "attempt 必须公开 selection_mode");
    assert(firstAttempt.selection_reason === "priority_overflow", "首个 attempt 必须公开选择原因");
    assert(firstAttempt.switch_index === 0, "首个 attempt 的 switch_index 必须为 0");
    assert(firstAttempt.health_before?.recovery_factor_bps === 10000, "attempt 必须公开 dispatch 前健康状态");
    assert(firstAttempt.health_after?.outcome === "success", "attempt 必须公开 success 后健康结果");
    assert(firstAttempt.half_open_probe === false, "普通 attempt 不得误标 half-open probe");
    assert(Number.isFinite(firstAttempt.lease_acquired_at_ms), "attempt 必须公开 lease acquire 时间");
    assert(Number.isFinite(firstAttempt.lease_released_at_ms), "attempt 必须公开 lease release 时间");
    assert(firstAttempt.lease_released_at_ms >= firstAttempt.lease_acquired_at_ms, "lease release 不得早于 acquire");
    assert(firstAttempt.delivery_committed === true, "成功响应必须标记 delivery committed");

    const statusAfterFirst = await request(`${origin}${statusPath}`);
    const firstRecentSample = statusAfterFirst.payload?.reasoning_behavior?.recent_samples?.find(
      (sample) => sample.attempt_id === firstAttempt.attempt_id,
    );
    assert(firstRecentSample?.provider_rule_id === "sol-provider-preference", "status recent sample 必须投影 rule id");
    assert(firstRecentSample?.provider_rule_mode === "fallback", "status recent sample 必须投影 rule mode");
    assert(firstRecentSample?.provider_rule_tier === "preferred", "status recent sample 必须投影 preferred tier");
    const currentPublicPool = copyPublicPool(statusAfterFirst.payload.config.provider_pool);
    currentPublicPool.model_routing.enabled = false;
    const disableRouting = await request(`${origin}${configPathname}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: statusAfterFirst.payload.config.config_revision,
        provider_pool: currentPublicPool,
        credential_ops: [
          { provider_id: "provider-a", account_id: "account-a", op: "keep" },
          { provider_id: "provider-b", account_id: "account-b", op: "keep" },
        ],
      }),
    });
    assert(disableRouting.response.status === 200, `关闭模型路由失败: ${disableRouting.text}`);
    const passthrough = await request(`${origin}/chat/completions`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "gpt-5.6-sol", messages: [{ role: "user", content: "hi" }] }),
    });
    assert(passthrough.response.status === 200, `关闭模型路由请求失败: ${passthrough.text}`);
    assert(providerA.requests.at(-1).payload.model === "gpt-5.6-sol", "关闭路由时必须原样发送 requested model");
    const passthroughRequestLink = await readLatestRequestLinkDetail(origin);
    assert(passthroughRequestLink?.attempts?.length === 1, "关闭路由后仍应公开一个 provider attempt");
    assert(passthroughRequestLink.attempts[0].provider_rule_id === null, "default tier 的 rule id 必须为 null");
    assert(passthroughRequestLink.attempts[0].provider_rule_mode === null, "default tier 的 rule mode 必须为 null");
    assert(passthroughRequestLink.attempts[0].provider_rule_tier === "default", "关闭路由后的 tier 必须为 default");

    const reenablePublicPool = copyPublicPool(disableRouting.payload.config.provider_pool);
    reenablePublicPool.model_routing.enabled = true;
    const enableRouting = await request(`${origin}${configPathname}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: disableRouting.payload.config.config_revision,
        provider_pool: reenablePublicPool,
        credential_ops: [
          { provider_id: "provider-a", account_id: "account-a", op: "keep" },
          { provider_id: "provider-b", account_id: "account-b", op: "keep" },
        ],
      }),
    });
    assert(enableRouting.response.status === 200, `重新开启模型路由失败: ${enableRouting.text}`);

    const failover = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({ ...originalBody, metadata: { failover: true } }),
    });
    assert(failover.response.status === 200, `A 失败后 B 切换失败: ${failover.text}`);
    assert(providerA.requests.length === 3, "A 应记录首个成功、chat passthrough 和一次失败 attempt");
    assert(providerB.requests.length === 1, "A transport failure 后应只切换一次到 B");
    assert(providerB.requests[0].payload.model === "gpt-5.6-terra-b", "B 必须从 immutable requested sol 重新路由");
    assert(providerB.requests[0].payload.metadata.failover === true, "切换供应商不得丢失 metadata");
    assert(providerB.requests[0].payload.previous_response_id === originalBody.previous_response_id, "切换供应商不得删除 previous_response_id");

    const failoverRequestLink = await readLatestRequestLinkDetail(origin);
    assert(failoverRequestLink?.attempts?.length === 2, "provider failover 必须公开两个真实 attempt");
    const [failedAttempt, recoveredAttempt] = failoverRequestLink.attempts;
    assert(
      failedAttempt.provider_id === "provider-a" &&
        failedAttempt.provider_rule_id === "sol-provider-preference" &&
        failedAttempt.provider_rule_mode === "fallback" &&
        failedAttempt.provider_rule_tier === "preferred" &&
        failedAttempt.switch_index === 0 &&
        failedAttempt.health_after?.outcome === "transport_failure" &&
        failedAttempt.delivery_committed === false,
      `失败 attempt 的 provider/switch/health/delivery 字段错误: ${JSON.stringify(failedAttempt)}`,
    );
    assert(
      recoveredAttempt.provider_id === "provider-b" &&
        recoveredAttempt.provider_rule_id === "sol-provider-preference" &&
        recoveredAttempt.provider_rule_mode === "fallback" &&
        recoveredAttempt.provider_rule_tier === "fallback" &&
        recoveredAttempt.switch_index === 1 &&
        recoveredAttempt.selection_reason === "provider_switch" &&
        recoveredAttempt.health_after?.outcome === "success" &&
        recoveredAttempt.delivery_committed === true,
      `恢复 attempt 的 provider/switch/health/delivery 字段错误: ${JSON.stringify(recoveredAttempt)}`,
    );

    const statusBeforeStructuredSwitches = await request(`${origin}${statusPath}`);
    const http4xxRetriesBefore = statusBeforeStructuredSwitches.payload?.metrics?.http_4xx_retry_count;
    const capacityRetriesBefore = statusBeforeStructuredSwitches.payload?.metrics?.capacity_retry_count;
    for (const scenario of [
      { signal: "http_401", family: "auth" },
      { signal: "structured_auth", family: "auth" },
      { signal: "model_error", family: "model_error" },
      { signal: "capacity", family: "capacity" },
      { signal: "sse_capacity", family: "capacity", stream: true },
      { signal: "sse_terminated", family: "transport_failure", stream: true },
    ]) {
      const aRequestsBefore = providerA.requests.length;
      const bRequestsBefore = providerB.requests.length;
      const switched = await request(`${origin}/responses`, {
        method: "POST",
        headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
        body: JSON.stringify({
          ...originalBody,
          stream: scenario.stream === true,
          metadata: { switch_failure: scenario.signal },
        }),
      });
      assert(switched.response.status === 200, `${scenario.signal} 后应立即切换到 B: ${switched.text}`);
      assert(providerA.requests.length === aRequestsBefore + 1, `${scenario.signal} 在 A 只应有一个 attempt`);
      assert(providerB.requests.length === bRequestsBefore + 1, `${scenario.signal} 应立即切换一次到 B`);
      assert(providerB.requests.at(-1).payload.model === "gpt-5.6-terra-b", `${scenario.signal} 切换后必须重新路由 immutable model`);
      assert(
        providerB.requests.at(-1).payload.previous_response_id === originalBody.previous_response_id,
        `${scenario.signal} 切换不得删除 previous_response_id`,
      );
      const detail = await readLatestRequestLinkDetail(origin);
      assert(detail?.attempts?.length === 2, `${scenario.signal} 必须形成两个真实 attempt`);
      assert(
        detail.attempts[0].health_after?.outcome === scenario.family &&
          detail.attempts[0].delivery_committed === false,
        `${scenario.signal} 首 attempt 健康归因错误: ${JSON.stringify(detail.attempts[0])}`,
      );
      assert(
        detail.attempts[1].provider_id === "provider-b" &&
          detail.attempts[1].selection_reason === "provider_switch" &&
          detail.attempts[1].switch_index === 1,
        `${scenario.signal} 恢复 attempt 的 switch 观测错误: ${JSON.stringify(detail.attempts[1])}`,
      );
    }
    const statusAfterStructuredSwitches = await request(`${origin}${statusPath}`);
    assert(
      statusAfterStructuredSwitches.payload?.metrics?.http_4xx_retry_count === http4xxRetriesBefore,
      "立即 provider switch 不得消耗或增加旧 http_4xx policy retry budget",
    );
    assert(
      statusAfterStructuredSwitches.payload?.metrics?.capacity_retry_count === capacityRetriesBefore,
      "SSE typed failure 的立即 provider switch 不得增加旧 capacity policy retry budget",
    );

    const poolBeforeMessageOnlyCapacity = copyPublicPool(
      statusAfterStructuredSwitches.payload.config.provider_pool,
    );
    poolBeforeMessageOnlyCapacity.cooldown.enabled = true;
    const enableCooldown = await request(`${origin}${configPathname}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: statusAfterStructuredSwitches.payload.config.config_revision,
        provider_pool: poolBeforeMessageOnlyCapacity,
        credential_ops: [
          { provider_id: "provider-a", account_id: "account-a", op: "keep" },
          { provider_id: "provider-b", account_id: "account-b", op: "keep" },
        ],
      }),
    });
    assert(enableCooldown.response.status === 200, `开启 cooldown 失败: ${enableCooldown.text}`);
    const statusBeforeMessageOnlyCapacity = await request(`${origin}${statusPath}`);
    const capacityTriggersBeforeMessageOnly =
      statusBeforeMessageOnlyCapacity.payload?.metrics?.capacity_trigger_count;
    const capacityRetriesBeforeMessageOnly =
      statusBeforeMessageOnlyCapacity.payload?.metrics?.capacity_retry_count;
    const aRequestsBeforeMessageOnly = providerA.requests.length;
    const bRequestsBeforeMessageOnly = providerB.requests.length;
    const messageOnlyCapacity = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        metadata: { switch_failure: "capacity_message_only" },
      }),
    });
    assert(
      messageOnlyCapacity.response.status === 400,
      `message-only Capacity 应保留旧 policy 的 A 响应，不得切 B: ${messageOnlyCapacity.text}`,
    );
    assert(
      messageOnlyCapacity.response.headers.get("set-cookie") === null,
      "Pool policy pass-through 不得向客户端转发 Set-Cookie",
    );
    assert(providerA.requests.length === aRequestsBeforeMessageOnly + 1, "message-only Capacity 应只请求 A");
    assert(providerB.requests.length === bRequestsBeforeMessageOnly, "message-only Capacity 不得快速切换到 B");
    const messageOnlyDetail = await readLatestRequestLinkDetail(origin);
    assert(messageOnlyDetail?.attempts?.length === 1, "message-only Capacity 只能形成一个真实 attempt");
    assert(
      messageOnlyDetail.attempts[0].health_after?.outcome === "no_change",
      `message-only Capacity 不得污染 pool health: ${JSON.stringify(messageOnlyDetail.attempts[0])}`,
    );
    const statusAfterMessageOnlyCapacity = await request(`${origin}${statusPath}`);
    assert(
      statusAfterMessageOnlyCapacity.payload?.metrics?.capacity_trigger_count ===
        capacityTriggersBeforeMessageOnly + 1,
      "message-only Capacity 仍应保留旧 dedicated Capacity policy 分类",
    );
    assert(
      statusAfterMessageOnlyCapacity.payload?.metrics?.capacity_retry_count ===
        capacityRetriesBeforeMessageOnly,
      "关闭的 Capacity policy 不得为 message-only 错误增加 retry 次数",
    );
    assert(
      !(statusAfterMessageOnlyCapacity.payload?.provider_pool_health?.cooldowns || []).some(
        (entry) => entry.scope?.kind === "route" && entry.scope?.provider_id === "provider-a",
      ),
      "message-only Capacity 不得建立 provider A route cooldown",
    );

    const endpointsBeforePoolBypass = statusAfterMessageOnlyCapacity.payload.config.endpoints;
    const enablePoolBypass = await request(`${origin}${configPathname}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: statusAfterMessageOnlyCapacity.payload.config.config_revision,
        endpoints: ["/chat/completions"],
      }),
    });
    assert(enablePoolBypass.response.status === 200, enablePoolBypass.text);
    const aRequestsBeforePoolBypass = providerA.requests.length;
    const poolBypass = await request(`${origin}/responses`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: "pool-bypass-client-session=must-not-reach-provider",
      },
      body: JSON.stringify({
        ...originalBody,
        metadata: { cookie_boundary: "pool_bypass" },
      }),
    });
    assert(poolBypass.response.status === 200, poolBypass.text);
    assert(providerA.requests.length === aRequestsBeforePoolBypass + 1, "Pool bypass 应请求 A");
    assert(providerA.requests.at(-1).cookie === null, "Pool bypass 不得向 A 转发客户端 Cookie");
    assert(
      poolBypass.response.headers.get("set-cookie") === null,
      "Pool bypass 不得向客户端转发 Set-Cookie",
    );
    const restoreInspectedEndpoints = await request(`${origin}${configPathname}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: enablePoolBypass.payload.config.config_revision,
        endpoints: endpointsBeforePoolBypass,
      }),
    });
    assert(restoreInspectedEndpoints.response.status === 200, restoreInspectedEndpoints.text);

    const bRequestsBeforeCommittedTermination = providerB.requests.length;
    const committedTermination = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        stream: true,
        metadata: { switch_failure: "sse_terminated_after_progress" },
      }),
    });
    assert(committedTermination.response.status === 200, "已输出 progress 的断流应保留当前客户端响应");
    assert(
      providerB.requests.length === bRequestsBeforeCommittedTermination,
      "delivery committed 后不得切换或重放到 B",
    );
    const committedTerminationDetail = await readLatestRequestLinkDetail(origin);
    assert(committedTerminationDetail?.attempts?.length === 1, "delivery committed 后只能保留一个 attempt");
    assert(
      committedTerminationDetail.attempts[0].delivery_committed === true &&
        committedTerminationDetail.attempts[0].health_after?.outcome === "transport_failure",
      `已输出断流仍必须记入未来 transport health: ${JSON.stringify(committedTerminationDetail.attempts[0])}`,
    );

    const credentialEchoNonStream = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        previous_response_id: undefined,
        metadata: { switch_failure: "credential_echo_non_stream" },
      }),
    });
    assert(credentialEchoNonStream.response.status === 200, credentialEchoNonStream.text);
    assert(
      credentialEchoNonStream.response.headers.get("set-cookie") === null,
      "Pool 非流式响应不得向客户端转发 Set-Cookie",
    );
    assert(!credentialEchoNonStream.text.includes(providerASecret), "非流式客户端正文不得回显 provider key");
    assert(
      credentialEchoNonStream.text.includes(providerCredentialRedaction),
      "非流式 provider key 必须替换为不包含原 key 的脱敏标记",
    );
    assert(
      !credentialEchoNonStream.response.statusText.includes(providerASecret),
      "Pool statusText 不得包含原 key",
    );
    const credentialEchoHeader = credentialEchoNonStream.response.headers.get("x-provider-debug") || "";
    assert(!credentialEchoHeader.includes(providerASecret), "Pool 响应头不得回显 provider key");
    assert(credentialEchoHeader.includes(providerCredentialRedaction), "Pool 响应头应使用安全脱敏标记");
    for (const headerName of invalidatedRepresentationHeaders) {
      assert(
        credentialEchoNonStream.response.headers.get(headerName) === null,
        `正文可能改写后不得转发陈旧 ${headerName} 响应头`,
      );
    }
    const credentialEchoNonStreamDetail = await readLatestRequestLinkDetail(origin);
    assert(
      !JSON.stringify(credentialEchoNonStreamDetail).includes(providerASecret),
      "非流式 request-link 不得保存 provider key",
    );

    const providerSecretByteLength = Buffer.byteLength(providerASecret, "utf8");
    let credentialEchoSse = null;
    for (let splitAt = 1; splitAt < providerSecretByteLength; splitAt += 1) {
      credentialEchoSse = await request(`${origin}/responses`, {
        method: "POST",
        headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
        body: JSON.stringify({
          ...originalBody,
          previous_response_id: undefined,
          stream: true,
          metadata: {
            switch_failure: "credential_echo_sse_split",
            credential_split_at: splitAt,
          },
        }),
      });
      assert(credentialEchoSse.response.status === 200, credentialEchoSse.text);
      assert(!credentialEchoSse.text.includes(providerASecret), `SSE split=${splitAt} 不得回显 provider key`);
      assert(
        credentialEchoSse.text.split(providerCredentialRedaction).length - 1 === 1,
        `SSE split=${splitAt} 的单个 provider key 必须精确替换一次`,
      );
    }
    credentialEchoSse = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        previous_response_id: undefined,
        stream: true,
        metadata: {
          switch_failure: "credential_echo_sse_split",
          credential_split_at: 1,
          credential_one_byte_chunks: true,
        },
      }),
    });
    assert(credentialEchoSse.response.status === 200, credentialEchoSse.text);
    assert(
      credentialEchoSse.response.headers.get("set-cookie") === null,
      "Pool SSE 响应不得向客户端转发 Set-Cookie",
    );
    assert(!credentialEchoSse.text.includes(providerASecret), "逐字节 SSE 不得回显 provider key");
    assert(
      credentialEchoSse.text.split(providerCredentialRedaction).length - 1 === 1,
      "逐字节 SSE 的单个 provider key 必须精确替换一次",
    );
    const credentialEchoSseDetail = await readLatestRequestLinkDetail(origin);
    assert(
      !JSON.stringify(credentialEchoSseDetail).includes(providerASecret),
      "SSE request-link 不得保存 provider key",
    );

    const repeatedCredentialEcho = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        previous_response_id: undefined,
        stream: true,
        metadata: { switch_failure: "credential_echo_sse_repeated" },
      }),
    });
    assert(repeatedCredentialEcho.response.status === 200, repeatedCredentialEcho.text);
    assert(!repeatedCredentialEcho.text.includes(providerASecret), "重复 provider key 不得残留完整字面量");
    assert(
      repeatedCredentialEcho.text.split(providerCredentialRedaction).length - 1 === 2,
      "两个非重叠 provider key 必须分别替换一次",
    );

    for (let prefixLength = 1; prefixLength < providerSecretByteLength; prefixLength += 1) {
      const prefixText = Buffer.from(providerASecret, "utf8").subarray(0, prefixLength).toString("utf8");
      const cleanPrefix = await request(`${origin}/responses`, {
        method: "POST",
        headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
        body: JSON.stringify({
          ...originalBody,
          previous_response_id: undefined,
          stream: true,
          metadata: {
            switch_failure: "credential_prefix_clean_eof",
            credential_prefix_length: prefixLength,
          },
        }),
      });
      assert(cleanPrefix.response.status === 200, cleanPrefix.text);
      assert(!cleanPrefix.text.includes(prefixText), `clean EOF 不得放出 key 的 ${prefixLength} 字节前缀`);
      assert(cleanPrefix.text.includes(providerCredentialRedaction), "clean EOF 的可疑尾前缀必须替换");

      const errorPrefix = await request(`${origin}/responses`, {
        method: "POST",
        headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
        body: JSON.stringify({
          ...originalBody,
          previous_response_id: undefined,
          stream: true,
          metadata: {
            switch_failure: "credential_prefix_error_eof",
            credential_prefix_length: prefixLength,
          },
        }),
      });
      assert(errorPrefix.response.status === 200, errorPrefix.text);
      assert(!errorPrefix.text.includes(prefixText), `异常 EOF 不得放出 key 的 ${prefixLength} 字节前缀`);
      assert(errorPrefix.text.includes(providerCredentialRedaction), "异常 EOF 的可疑尾前缀必须替换");
    }

    const nullBodyResponse = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        previous_response_id: undefined,
        metadata: { switch_failure: "credential_null_body" },
      }),
    });
    assert(nullBodyResponse.response.status === 204, nullBodyResponse.text);
    assert(nullBodyResponse.text === "", "204/null body 必须保持空响应且不得调用流 reader");
    assert(nullBodyResponse.response.headers.get("set-cookie") === null, "204 Pool 响应仍不得转发 Set-Cookie");

    const beforeCredentialPolicy = await request(`${origin}${statusPath}`);
    const enableCredentialPolicyBlock = await request(`${origin}${configPathname}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        expected_revision: beforeCredentialPolicy.payload.config.config_revision,
        capacity_error_action: "return_502",
      }),
    });
    assert(enableCredentialPolicyBlock.response.status === 200, enableCredentialPolicyBlock.text);
    const credentialEchoPolicy = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        previous_response_id: undefined,
        metadata: { switch_failure: "credential_echo_policy" },
      }),
    });
    assert(credentialEchoPolicy.response.status === 502, credentialEchoPolicy.text);
    assert(
      credentialEchoPolicy.response.headers.get("set-cookie") === null,
      "Pool policy block 不得向客户端转发 Set-Cookie",
    );
    assert(!credentialEchoPolicy.text.includes(providerASecret), "策略错误客户端响应不得包含 provider key");
    const credentialEchoPolicyDetail = await readLatestRequestLinkDetail(origin);
    assert(
      !JSON.stringify(credentialEchoPolicyDetail).includes(providerASecret),
      "策略错误 request-link/failure summary 不得保存 provider key",
    );
    const interceptErrors = await request(`${origin}${interceptErrorsPath}`);
    assert(interceptErrors.response.status === 200, interceptErrors.text);
    const interceptErrorsText = JSON.stringify(interceptErrors.payload);
    assert(!interceptErrorsText.includes(providerASecret), "拦截错误 API 不得保存 provider key");
    assert(
      interceptErrorsText.includes(providerCredentialRedaction),
      "拦截错误 upstream preview 应保存脱敏后的诊断内容",
    );
    const reasoningBehavior = await request(`${origin}${reasoningBehaviorPath}`);
    assert(reasoningBehavior.response.status === 200, reasoningBehavior.text);
    assert(
      !JSON.stringify(reasoningBehavior.payload).includes(providerASecret),
      "analytics API 不得包含 provider key",
    );
    const statusAfterCredentialEcho = await request(`${origin}${statusPath}`);
    assert(statusAfterCredentialEcho.response.status === 200, statusAfterCredentialEcho.text);
    assert(
      !JSON.stringify(statusAfterCredentialEcho.payload).includes(providerASecret),
      "status 内嵌 runtime sample 不得包含 provider key",
    );
    const logsApi = await request(`${origin}${logsPath}`);
    assert(logsApi.response.status === 200, logsApi.text);
    assert(!JSON.stringify(logsApi.payload).includes(providerASecret), "logs API 不得包含 provider key");
    assert(!JSON.stringify(providerA.requests).includes(clientSecret), "A 记录不得含客户端 credential");
    assert(!JSON.stringify(providerB.requests).includes(clientSecret), "B 记录不得含客户端 credential");
    assert(!child.output().includes(providerASecret), "gateway 标准输出不得包含 provider key");
    const gatewayLog = await readFile(logPath, "utf8");
    assert(!gatewayLog.includes(providerASecret), "gateway log 不得包含 provider key");

    await replaceProviderASecret(providerBoundarySecret);
    const markerBoundary = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        previous_response_id: undefined,
        metadata: { switch_failure: "credential_marker_boundary" },
      }),
    });
    assert(markerBoundary.response.status === 200, markerBoundary.text);
    assert(!markerBoundary.text.includes(providerBoundarySecret), "正文与 marker 边界不得重新拼出 provider key");
    assert(
      !(markerBoundary.response.headers.get("x-provider-debug") || "").includes(providerBoundarySecret),
      "响应头与 marker 边界不得重新拼出 provider key",
    );
    assert(
      !markerBoundary.response.statusText.includes(providerBoundarySecret),
      "statusText 与 marker 边界不得重新拼出 provider key",
    );

    await replaceProviderASecret(providerSelfOverlapSecret);
    const selfOverlap = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        previous_response_id: undefined,
        metadata: { switch_failure: "credential_self_overlap" },
      }),
    });
    assert(selfOverlap.response.status === 200, selfOverlap.text);
    assert(!selfOverlap.text.includes(providerSelfOverlapSecret), "自重叠 provider key 不得残留完整字面量");

    await replaceProviderASecret(providerASecret);
    const bRequestsBeforePartialContent = providerB.requests.length;
    const partialContent = await request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${clientSecret}` },
      body: JSON.stringify({
        ...originalBody,
        previous_response_id: undefined,
        metadata: { switch_failure: "credential_partial_content" },
      }),
    });
    assert(partialContent.response.status === 502, `Pool 206 必须 fail closed: ${partialContent.text}`);
    assert(
      partialContent.payload?.error?.code === "provider_pool_partial_content_unsupported",
      `Pool 206 必须返回稳定错误码: ${partialContent.text}`,
    );
    assert(providerB.requests.length === bRequestsBeforePartialContent, "Pool 206 本地安全拒绝不得隐式切换候选");

    const rawConfig = await readFile(configPath, "utf8");
    assert(rawConfig.includes(providerASecret) && rawConfig.includes(providerBSecret), "受保护 config 应保留供应商 credential");

    console.log(`PASS provider pool model routing on isolated port ${gatewayPort}`);
  } finally {
    await stopChild(child).catch(() => {});
    await closeServer(providerA.server).catch(() => {});
    await closeServer(providerB.server).catch(() => {});
    await rm(tempRoot, { recursive: true, force: true });
  }
}

run().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
