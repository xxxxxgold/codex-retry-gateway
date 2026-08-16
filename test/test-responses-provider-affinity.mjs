#!/usr/bin/env node

import assert from "node:assert/strict";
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
const configPathname = "/__codex_retry_gateway/api/config";
const requestLinksPath = "/__codex_retry_gateway/api/request-links";

const clientSecret = "client-affinity-secret-must-not-leave-gateway";
const providerASecret1 = "provider-a-affinity-secret-primary";
const providerASecret2 = "provider-a-affinity-secret-secondary";
const providerAReplacementSecret = "provider-a-affinity-secret-replaced";
const providerAWaitingReplacementSecret = "provider-a-affinity-secret-waiting-replaced";
const providerBSecret = "provider-b-affinity-secret";
const providerCSecret = "provider-c-affinity-secret";
const configuredNotFoundCode = "previous_response_not_found";

const rootResponseId = "resp-affinity-root-from-a";
const discoveredOldId = "resp-affinity-unknown-old-id";
const discoveredNewId = "resp-affinity-discovered-from-b";
const atomicConflictOldId = "resp-affinity-atomic-conflict-old";
const atomicConflictNewId = "resp-affinity-atomic-conflict-new";
const initialRoutedModelA = "gpt-5.6-terra-a-v1";
const hotRoutedModelA = "gpt-5.6-terra-a-v2";
const routedModelB = "gpt-5.6-terra-b-v1";
const sseCompletedEofId = "resp-affinity-sse-completed-eof";
const sseCompletedDoneId = "resp-affinity-sse-completed-done";
const sseHeaderOnlyId = "resp-affinity-sse-header-only";
const sseFailedId = "resp-affinity-sse-failed";
const sseIncompleteId = "resp-affinity-sse-incomplete";
const sseTruncatedId = "resp-affinity-sse-truncated";
const sseClientAbortId = "resp-affinity-sse-client-abort";
const sseDiscoveredOldId = "resp-affinity-sse-discovery-old";
const sseDiscoveredNewId = "resp-affinity-sse-discovery-new";
const sseLargeDiscoveryOldId = "resp-affinity-sse-large-discovery-old";
const sseBypassLargeDiscoveryOldId = "resp-affinity-sse-bypass-large-discovery-old";
const staleInflightRootId = "resp-affinity-stale-inflight-root";
const staleInflightLateId = "resp-affinity-stale-inflight-late";
const sseContinuationDiscardedId = "resp-affinity-sse-continuation-discarded";
const sseContinuationFinalId = "resp-affinity-sse-continuation-final";
const nonStreamFailedId = "resp-affinity-non-stream-failed";
const nonStreamIncompleteBypassId = "resp-affinity-non-stream-incomplete-bypass";
const hotReloadHolderStreamId = "resp-affinity-hot-reload-holder-stream";
const fallbackPreferredMultiScopeOldId = "resp-AFFINITY-preferred-old/%2F+==";
const fallbackPreferredMultiScopeNewId = "resp-affinity-preferred-from-a2";
const sameRuntimeFallbackWaiterOldId = "resp-\u9752\u4e91-fallback-waiter-old/%2F+==";
const sameRuntimeSharedScopeWaiterOldId = "resp-\u9752\u4e91-shared-scope-waiter-old/%2F+==";
const sseInspectionLimitBytes = 1024 * 1024;

async function listenDynamic(server) {
  while (true) {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const port = server.address()?.port;
    assert.ok(Number.isSafeInteger(port) && port > 0, "动态端口分配失败");
    if (port !== 4610) return port;
    await closeServer(server);
  }
}

async function freePort() {
  const probe = net.createServer();
  try {
    return await listenDynamic(probe);
  } finally {
    await closeServer(probe).catch(() => {});
  }
}

async function closeServer(server) {
  if (!server?.listening) return;
  const closed = new Promise((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
  });
  server.closeAllConnections?.();
  await closed;
}

async function waitForChildExit(child, timeoutMs) {
  if (!child || child.exitCode !== null) return true;
  return await new Promise((resolve) => {
    const onExit = () => {
      clearTimeout(timer);
      resolve(true);
    };
    const timer = setTimeout(() => {
      child.off("exit", onExit);
      resolve(false);
    }, timeoutMs);
    timer.unref?.();
    child.once("exit", onExit);
  });
}

async function stopChild(child) {
  if (!child || child.exitCode !== null) return;
  child.kill("SIGTERM");
  if (await waitForChildExit(child, 8_000)) return;
  child.kill("SIGKILL");
  assert.equal(await waitForChildExit(child, 4_000), true, "隔离 gateway 未能退出");
}

function startGateway(configPath, logPath) {
  const child = spawn(
    process.execPath,
    [gatewayEntry, "--config", configPath, "--log", logPath],
    {
      cwd: root,
      env: { ...process.env },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  let output = "";
  child.stdout.on("data", (chunk) => { output += chunk.toString(); });
  child.stderr.on("data", (chunk) => { output += chunk.toString(); });
  child.output = () => output;
  return child;
}

/** 只识别探针释放端口后子进程重新绑定的 Windows 瞬时竞争。 */
function isRetryableDynamicListenFailure(child) {
  return /listen (?:EACCES|EADDRINUSE):/.test(child?.output?.() || "");
}

async function request(url, options = {}) {
  const response = await fetch(url, options);
  const text = await response.text();
  let payload = null;
  try {
    payload = text ? JSON.parse(text) : null;
  } catch {
    // 原始文本仍通过 text 返回。
  }
  return { response, text, payload };
}

async function readLatestRequestLinkDetail(origin) {
  const list = await request(`${origin}${requestLinksPath}`);
  assert.equal(list.response.status, 200, `读取 request-links 失败: ${list.text}`);
  const latest = list.payload?.entries?.at(-1);
  assert.ok(Number.isInteger(latest?.seq), "request-links 缺少最新请求 seq");
  const detail = await request(`${origin}${requestLinksPath}/${latest.seq}`);
  assert.equal(detail.response.status, 200, `读取 request-link 详情失败: ${detail.text}`);
  return detail.payload?.entry;
}

async function waitForHealth(origin, child) {
  const deadline = Date.now() + 8_000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`gateway 提前退出: ${child.output()}`);
    }
    try {
      const result = await request(`${origin}${healthPath}`);
      if (result.response.ok && result.payload?.process_id === child.pid) return;
    } catch {
      // 启动竞争窗口内继续探测隔离实例。
    }
    await new Promise((resolve) => setTimeout(resolve, 40));
  }
  throw new Error(`gateway health 超时: ${child.output()}`);
}

function successResponse(alias, record) {
  const scenario = record.payload?.metadata?.scenario || "default";
  const responseId = scenario === "bind-root"
    ? rootResponseId
    : scenario === "bind-atomic-conflict-new" || scenario === "atomic-conflict-discovery"
      ? atomicConflictNewId
    : scenario === "bind-stale-inflight"
      ? staleInflightRootId
    : scenario === "discover-success" && alias === "provider-b"
      ? discoveredNewId
    : scenario === "fallback-preferred-multi-scope"
      ? fallbackPreferredMultiScopeNewId
      : `resp-${alias}-${scenario}-${record.providerRequestIndex}`;
  const model = record.payload?.model || "unknown";

  if (record.path.endsWith("/chat/completions")) {
    return {
      status: 200,
      body: {
        id: responseId,
        object: "chat.completion",
        model,
        choices: [{ index: 0, message: { role: "assistant", content: alias }, finish_reason: "stop" }],
        usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 },
      },
    };
  }

  return {
    status: 200,
    body: {
      id: responseId,
      object: "response",
      status: "completed",
      model,
      output: [{ type: "message", content: [{ type: "output_text", text: alias }] }],
      usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
    },
  };
}

function sseBlock(payload, eventType = null) {
  const eventLine = eventType ? `event: ${eventType}\n` : "";
  return `${eventLine}data: ${JSON.stringify(payload)}\n\n`;
}

function completedSsePayload(
  responseId,
  model,
  { includeType = true, reasoningTokens = null } = {},
) {
  return {
    ...(includeType ? { type: "response.completed" } : {}),
    response: {
      id: responseId,
      object: "response",
      status: "completed",
      model,
      output: [{ type: "message", content: [{ type: "output_text", text: responseId }] }],
      usage: {
        input_tokens: 1,
        output_tokens: 1,
        total_tokens: 2,
        ...(Number.isInteger(reasoningTokens)
          ? { output_tokens_details: { reasoning_tokens: reasoningTokens } }
          : {}),
      },
    },
  };
}

function stateNotFoundSsePayload(options = {}) {
  return {
    type: "response.failed",
    response: {
      status: "failed",
      error: stateNotFoundResponse(options).body.error,
    },
  };
}

function buildLargeSsePrefix() {
  const event = sseBlock({
    type: "response.output_text.delta",
    delta: "x".repeat(896),
  });
  const count = Math.ceil((sseInspectionLimitBytes + 4096) / Buffer.byteLength(event));
  return event.repeat(count);
}

function streamingResponse(chunks, { status = 200, holdOpen = false } = {}) {
  return { status, streamChunks: chunks, holdOpen };
}

function stateNotFoundResponse({ code = configuredNotFoundCode, param = "previous_response_id" } = {}) {
  return {
    status: 404,
    body: {
      error: {
        message: "The previous response was not found in this state scope.",
        type: "invalid_request_error",
        code,
        param,
      },
    },
  };
}

function resolveUpstreamResponse(alias, record) {
  const scenario = record.payload?.metadata?.scenario;
  const model = record.payload?.model || "unknown";
  if (scenario === "sse-completed-clean-eof") {
    return streamingResponse([
      sseBlock(completedSsePayload(sseCompletedEofId, model)),
    ]);
  }
  if (scenario === "sse-completed-done") {
    return streamingResponse([
      sseBlock(completedSsePayload(sseCompletedDoneId, model)),
      "data: [DONE]\n\n",
    ]);
  }
  if (scenario === "sse-header-only-completed") {
    return streamingResponse([
      sseBlock(
        completedSsePayload(sseHeaderOnlyId, model, { includeType: false }),
        "response.completed",
      ),
      "data: [DONE]\n\n",
    ]);
  }
  if (scenario === "sse-failed-after-completed") {
    return streamingResponse([
      sseBlock(completedSsePayload(sseFailedId, model)),
      "data: [DONE]\n\n",
      sseBlock({
        type: "response.failed",
        response: {
          id: sseFailedId,
          status: "failed",
          error: { type: "server_error", code: "upstream_failed", message: "fixture failure" },
        },
      }),
    ]);
  }
  if (scenario === "sse-response-incomplete") {
    return streamingResponse([
      sseBlock({
        type: "response.incomplete",
        response: {
          id: sseIncompleteId,
          status: "incomplete",
          incomplete_details: { reason: "max_output_tokens" },
        },
      }),
      "data: [DONE]\n\n",
    ]);
  }
  if (scenario === "sse-response-failed-bypass") {
    return streamingResponse([
      sseBlock({
        type: "response.failed",
        response: {
          id: "resp-affinity-sse-failed-bypass",
          status: "failed",
          model,
          error: { type: "server_error", code: "fixture_failed_without_message" },
        },
      }),
      "data: [DONE]\n\n",
    ]);
  }
  if (scenario === "sse-truncated-after-done") {
    return streamingResponse([
      sseBlock(completedSsePayload(sseTruncatedId, model)),
      "data: [DONE]\n\n",
      "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\"",
    ]);
  }
  if (scenario === "sse-client-abort") {
    return streamingResponse([
      sseBlock(completedSsePayload(sseClientAbortId, model)),
      "data: [DONE]\n\n",
    ], { holdOpen: true });
  }
  if (scenario === "non-stream-response-failed") {
    return {
      status: 200,
      body: {
        type: "response.failed",
        response: {
          id: nonStreamFailedId,
          status: "failed",
          error: { type: "server_error", code: "fixture_failed" },
        },
      },
    };
  }
  if (scenario === "non-stream-response-incomplete-bypass") {
    return {
      status: 200,
      body: {
        type: "response.incomplete",
        response: {
          id: nonStreamIncompleteBypassId,
          status: "incomplete",
          incomplete_details: { reason: "max_output_tokens" },
        },
      },
    };
  }
  if (scenario === "stale-inflight-hit" && alias === "provider-a") {
    return {
      ...streamingResponse([
        sseBlock(completedSsePayload(staleInflightLateId, model)),
        "data: [DONE]\n\n",
      ]),
      holdUntilReleased: true,
    };
  }
  if (scenario === "hot-reload-discovery-holder" && alias === "provider-a") {
    return {
      ...streamingResponse([
        sseBlock(completedSsePayload(hotReloadHolderStreamId, model)),
        "data: [DONE]\n\n",
      ]),
      holdUntilReleased: true,
    };
  }
  const sameRuntimeHolderAlias = {
    "same-runtime-fallback-holder-a": "provider-a",
    "same-runtime-fallback-holder-b": "provider-b",
    "same-runtime-shared-holder-a1": "provider-a",
    "same-runtime-shared-holder-a2": "provider-a",
  }[scenario];
  if (sameRuntimeHolderAlias === alias) {
    return {
      ...streamingResponse([
        sseBlock(completedSsePayload(`resp-${scenario}`, model)),
        "data: [DONE]\n\n",
      ]),
      holdUntilReleased: true,
    };
  }
  if (scenario === "sse-continuation-affinity") {
    const isContinuationAttempt =
      Array.isArray(record.payload?.input) &&
      record.payload.input.some(
        (item) =>
          item?.type === "message" &&
          item?.role === "assistant" &&
          item?.phase === "commentary",
      );
    if (!isContinuationAttempt) {
      return streamingResponse([
        sseBlock(
          completedSsePayload(sseContinuationDiscardedId, model, {
            reasoningTokens: 516,
          }),
        ),
      ]);
    }
    return streamingResponse([
      sseBlock(completedSsePayload(sseContinuationFinalId, model)),
      "data: [DONE]\n\n",
    ]);
  }
  if (scenario === "sse-continuation-affinity-hit-guard-retry") {
    return streamingResponse([
      sseBlock(
        completedSsePayload("resp-affinity-hit-guard-retry-blocked", model, {
          reasoningTokens: 516,
        }),
      ),
    ]);
  }
  if (scenario === "sse-discover-success") {
    if (alias === "provider-a") {
      return streamingResponse([sseBlock(stateNotFoundSsePayload())]);
    }
    if (alias === "provider-b") {
      return streamingResponse([
        sseBlock(completedSsePayload(sseDiscoveredNewId, model)),
        "data: [DONE]\n\n",
      ]);
    }
  }
  if (scenario === "sse-overlap-state-not-found" && alias === "provider-a") {
    return streamingResponse([
      sseBlock(stateNotFoundSsePayload({ code: "model_not_found" })),
    ]);
  }
  if (
    scenario === "sse-discovery-after-large-prefix" ||
    scenario === "sse-bypass-discovery-after-large-prefix"
  ) {
    if (alias === "provider-a") {
      return streamingResponse([
        buildLargeSsePrefix(),
        sseBlock(stateNotFoundSsePayload()),
      ]);
    }
    return streamingResponse([
      sseBlock(completedSsePayload(`resp-${scenario}-${alias}`, model)),
      "data: [DONE]\n\n",
    ]);
  }
  if (scenario === "discover-success" && alias === "provider-a") {
    return stateNotFoundResponse();
  }
  if (
    scenario === "fallback-preferred-multi-scope" &&
    alias === "provider-a" &&
    record.authorization === `Bearer ${providerASecret1}`
  ) {
    return stateNotFoundResponse();
  }
  if (scenario === "dispatch-waiting-hot-credential-discovery" && alias === "provider-a") {
    return stateNotFoundResponse();
  }
  if (
    ["overlap-state-not-found-inspect", "overlap-state-not-found-bypass"].includes(scenario) &&
    alias === "provider-a"
  ) {
    return stateNotFoundResponse({ code: "model_not_found" });
  }
  if (scenario === "negative-wrong-param" && alias === "provider-a") {
    return stateNotFoundResponse({ param: "model" });
  }
  if (scenario === "negative-message-only" && alias === "provider-a") {
    return {
      status: 404,
      body: {
        error: {
          message: "previous_response_id was not found",
          type: "invalid_request_error",
          param: "previous_response_id",
        },
      },
    };
  }
  if (scenario === "negative-bare-404" && alias === "provider-a") {
    return { status: 404, body: null };
  }
  if (scenario === "negative-unconfigured-code" && alias === "provider-a") {
    return stateNotFoundResponse({ code: "response_missing_but_not_configured" });
  }
  if (scenario === "all-scopes-not-found") {
    return stateNotFoundResponse();
  }
  return successResponse(alias, record);
}

function createUpstream(alias, acceptedSecrets, attemptLog, protocolViolations) {
  const requests = [];
  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = Buffer.concat(chunks).toString("utf8");
    let payload = null;
    try {
      payload = body ? JSON.parse(body) : null;
    } catch {
      // 非 JSON 会由记录和后续断言暴露。
    }

    const record = {
      alias,
      path: req.url || "",
      authorization: req.headers.authorization || null,
      body,
      payload,
      providerRequestIndex: requests.length + 1,
      responseClosed: false,
    };
    res.once("close", () => {
      record.responseClosed = true;
    });
    requests.push(record);
    attemptLog.push(record);

    if (!acceptedSecrets.has(record.authorization)) {
      protocolViolations.push(`${alias} 收到错误 credential: ${record.authorization}`);
    }
    if (record.authorization === `Bearer ${clientSecret}` || body.includes(clientSecret)) {
      protocolViolations.push(`${alias} 收到客户端 credential`);
    }

    const decision = resolveUpstreamResponse(alias, record);
    if (Array.isArray(decision.streamChunks)) {
      res.writeHead(decision.status, {
        "content-type": "text/event-stream; charset=utf-8",
        "cache-control": "no-cache",
      });
      for (const chunk of decision.streamChunks) {
        if (!res.write(chunk)) {
          await once(res, "drain");
        }
        await new Promise((resolve) => setImmediate(resolve));
      }
      if (decision.holdOpen) {
        await new Promise((resolve) => res.once("close", resolve));
      } else if (decision.holdUntilReleased) {
        await new Promise((resolve) => {
          let settled = false;
          const release = () => {
            if (settled) return;
            settled = true;
            resolve();
          };
          record.releaseStream = release;
          res.once("close", release);
        });
        if (!res.destroyed && !res.writableEnded) res.end();
      } else {
        res.end();
      }
      return;
    }
    if (decision.body === null) {
      res.writeHead(decision.status);
      res.end();
      return;
    }
    res.writeHead(decision.status, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify(decision.body));
  });
  return { server, requests };
}

function createAccount(id, name, stateScopeId, apiKey) {
  return {
    id,
    name,
    enabled: true,
    max_concurrency: 4,
    state_scope_id: stateScopeId,
    credential: { type: "bearer", api_key: apiKey },
  };
}

function createProvider({
  id,
  name,
  port,
  priority,
  stateNamespace,
  routedModel,
  accounts,
}) {
  return {
    id,
    name,
    enabled: true,
    base_url: `http://127.0.0.1:${port}/v1`,
    priority,
    weight: 1,
    max_concurrency: 8,
    state_namespace: stateNamespace,
    cooldown_mode: "inherit",
    circuit_breaker_mode: "inherit",
    responses_state_not_found_codes: [configuredNotFoundCode],
    model_routing: {
      unmapped_policy: "passthrough",
      routes: [{
        id: `${id}-sol-route`,
        requested_model: "gpt-5.6-sol",
        routed_model: routedModel,
      }],
    },
    accounts,
  };
}

function createProviderPool(aPort, bPort, cPort) {
  return {
    enabled: true,
    max_queued_requests: 100,
    upstream_fetch_concurrency: { enabled: true, limit: 8 },
    selection: {
      mode: "priority_overflow",
      max_provider_switches_per_round: 2,
      max_provider_switches_per_request: 8,
    },
    model_routing: { enabled: true, provider_rules: [] },
    cooldown: { enabled: false },
    circuit_breaker: { enabled: false },
    stateful_affinity: {
      enabled: true,
      max_entries: 50_000,
      idle_ttl_ms: 86_400_000,
      cleanup_interval_ms: 60_000,
      miss_policy: "discover_and_bind",
      preserve_previous_response_id: true,
    },
    providers: [
      createProvider({
        id: "provider-a",
        name: "Provider A",
        port: aPort,
        priority: 1,
        stateNamespace: "namespace-a",
        routedModel: initialRoutedModelA,
        accounts: [
          createAccount("account-a-primary", "Account A Primary", "scope-a-shared", providerASecret1),
          createAccount("account-a-secondary", "Account A Secondary", "scope-a-shared", providerASecret2),
        ],
      }),
      createProvider({
        id: "provider-b",
        name: "Provider B",
        port: bPort,
        priority: 2,
        stateNamespace: "namespace-b",
        routedModel: routedModelB,
        accounts: [createAccount("account-b", "Account B", "scope-b", providerBSecret)],
      }),
      createProvider({
        id: "provider-c",
        name: "Provider C",
        port: cPort,
        priority: 3,
        stateNamespace: "namespace-c",
        routedModel: "gpt-5.6-terra-c-v1",
        accounts: [createAccount("account-c", "Account C", "scope-c", providerCSecret)],
      }),
    ],
  };
}

function recordsFor(upstream, scenario) {
  return upstream.requests.filter((record) => record.payload?.metadata?.scenario === scenario);
}

function attemptsFor(attemptLog, scenario) {
  return attemptLog.filter((record) => record.payload?.metadata?.scenario === scenario);
}

function providerById(pool, providerId) {
  const provider = pool.providers.find((candidate) => candidate.id === providerId);
  assert.ok(provider, `缺少 ${providerId}`);
  return provider;
}

function buildCredentialKeepOps(pool) {
  return pool.providers.flatMap((provider) => provider.accounts.map((account) => ({
    provider_id: provider.id,
    account_id: account.id,
    op: "keep",
  })));
}

async function updateProviderPool(origin, mutate) {
  const status = await request(`${origin}${statusPath}`);
  assert.equal(status.response.status, 200, `读取配置状态失败: ${status.text}`);
  const providerPool = structuredClone(status.payload.config.provider_pool);
  mutate(providerPool);
  const updated = await request(`${origin}${configPathname}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      expected_revision: status.payload.config.config_revision,
      provider_pool: providerPool,
      credential_ops: buildCredentialKeepOps(providerPool),
    }),
  });
  assert.equal(updated.response.status, 200, `热更新 provider pool 失败: ${updated.text}`);
  return updated.payload.config.provider_pool;
}

async function replaceAccountCredential(origin, providerId, accountId, value, mutatePool = null) {
  const status = await request(`${origin}${statusPath}`);
  assert.equal(status.response.status, 200, `读取配置状态失败: ${status.text}`);
  const providerPool = structuredClone(status.payload.config.provider_pool);
  if (typeof mutatePool === "function") mutatePool(providerPool);
  const replacementAccountIds = new Set(Array.isArray(accountId) ? accountId : [accountId]);
  const credentialOps = providerPool.providers.flatMap((provider) =>
    provider.accounts.map((account) => ({
      provider_id: provider.id,
      account_id: account.id,
      op: provider.id === providerId && replacementAccountIds.has(account.id) ? "replace" : "keep",
      ...(provider.id === providerId && replacementAccountIds.has(account.id) ? { value } : {}),
    })),
  );
  const updated = await request(`${origin}${configPathname}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      expected_revision: status.payload.config.config_revision,
      provider_pool: providerPool,
      credential_ops: credentialOps,
    }),
  });
  assert.equal(updated.response.status, 200, `替换 provider credential 失败: ${updated.text}`);
}

async function updateGatewayConfig(origin, patch) {
  const status = await request(`${origin}${statusPath}`);
  assert.equal(status.response.status, 200, `读取配置状态失败: ${status.text}`);
  const updated = await request(`${origin}${configPathname}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      expected_revision: status.payload.config.config_revision,
      ...patch,
    }),
  });
  assert.equal(updated.response.status, 200, `热更新 gateway 配置失败: ${updated.text}`);
  return updated.payload.config;
}

async function postJson(origin, pathname, body, { authorization } = {}) {
  const headers = { "content-type": "application/json" };
  if (authorization !== undefined) headers.authorization = authorization;
  return await request(`${origin}${pathname}`, {
    method: "POST",
    headers,
    body: JSON.stringify(body),
  });
}

function requestBody(scenario, previousResponseId, overrides = {}) {
  const body = {
    model: "gpt-5.6-sol",
    input: [{ role: "user", content: [{ type: "input_text", text: `input-${scenario}` }] }],
    instructions: `instructions-${scenario}`,
    tools: [{ type: "function", name: "lookup", description: "fixture tool" }],
    metadata: { scenario, retained: "metadata-must-survive" },
    ...overrides,
  };
  if (previousResponseId !== undefined) body.previous_response_id = previousResponseId;
  return body;
}

async function abortStreamingRequest(origin, scenario) {
  const controller = new AbortController();
  let responseTimeout = null;
  let response;
  try {
    response = await Promise.race([
      fetch(`${origin}/responses`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(requestBody(scenario, undefined, { stream: true })),
        signal: controller.signal,
      }),
      new Promise((_, reject) => {
        responseTimeout = setTimeout(
          () => reject(new Error(`${scenario} 等待 SSE 响应头超时`)),
          2_000,
        );
        responseTimeout.unref?.();
      }),
    ]);
  } catch (error) {
    controller.abort();
    throw error;
  } finally {
    if (responseTimeout) clearTimeout(responseTimeout);
  }
  assert.equal(response.status, 200, `${scenario} 应先返回流式响应头`);
  const reader = response.body.getReader();
  let timeout = null;
  let firstChunk;
  try {
    firstChunk = await Promise.race([
      reader.read(),
      new Promise((_, reject) => {
        timeout = setTimeout(
          () => reject(new Error(`${scenario} 等待首个 SSE chunk 超时`)),
          2_000,
        );
        timeout.unref?.();
      }),
    ]);
  } catch (error) {
    controller.abort();
    await reader.cancel().catch(() => {});
    throw error;
  } finally {
    if (timeout) clearTimeout(timeout);
  }
  assert.equal(firstChunk.done, false, `${scenario} 应在中断前收到首个 SSE chunk`);
  controller.abort();
  await reader.cancel().catch(() => {});
}

async function waitForAffinityIdle(origin) {
  const deadline = Date.now() + 3_000;
  while (Date.now() < deadline) {
    const current = await readAffinitySnapshot(origin);
    if (current.snapshot.activeReferences === 0) return current;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error("等待 affinity binding lease 释放超时");
}

async function waitForCondition(predicate, message) {
  const deadline = Date.now() + 3_000;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(message);
}

async function waitForHeldStreamRecord(upstream, scenario, message) {
  let record = null;
  await waitForCondition(() => {
    record = recordsFor(upstream, scenario)[0] || null;
    return typeof record?.releaseStream === "function";
  }, message);
  return record;
}

async function waitForPromise(promise, timeoutMs, message) {
  let timer = null;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(message)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

function trackPromise(promise) {
  promise.catch(() => {});
  return promise;
}

async function waitForProviderPoolDispatchWaiting(origin) {
  let latestRuntime = null;
  await waitForCondition(async () => {
    const status = await request(`${origin}${statusPath}`);
    assert.equal(status.response.status, 200, `读取 provider pool runtime 失败: ${status.text}`);
    latestRuntime = status.payload?.provider_pool_runtime || null;
    return latestRuntime?.dispatchWaiting === 1;
  }, "等待 affinity discovery 进入 dispatch_waiting 超时");
  return latestRuntime;
}

function assertPreviousId(upstream, scenario, expectedId) {
  const records = recordsFor(upstream, scenario);
  assert.ok(records.length > 0, `${upstream.requests[0]?.alias || "upstream"} 缺少 ${scenario} attempt`);
  for (const record of records) {
    assert.equal(
      record.payload?.previous_response_id,
      expectedId,
      `${scenario} 必须逐 attempt 原样携带 previous_response_id`,
    );
  }
}

function affinityCounters(snapshot) {
  const result = {};
  for (const field of ["hits", "misses", "binds", "existingBindings", "conflicts"]) {
    assert.ok(Number.isSafeInteger(snapshot[field]) && snapshot[field] >= 0, `affinity.${field} 必须是聚合计数`);
    result[field] = snapshot[field];
  }
  return result;
}

async function readAffinitySnapshot(origin) {
  const status = await request(`${origin}${statusPath}`);
  assert.equal(status.response.status, 200, `读取 affinity status 失败: ${status.text}`);
  const snapshot = status.payload?.provider_pool_affinity;
  assert.ok(
    snapshot && typeof snapshot === "object" && !Array.isArray(snapshot),
    "status 必须公开不含 ID/secret 的 provider_pool_affinity 聚合快照",
  );
  return { status: status.payload, snapshot };
}

function assertAggregateSafe(snapshot, responseIds) {
  const text = JSON.stringify(snapshot);
  assert.equal(Object.hasOwn(snapshot, "entries"), false, "affinity status 不得公开 entries/Map");
  for (const responseId of responseIds) {
    assert.equal(text.includes(responseId), false, `affinity status 不得泄露 response ID ${responseId}`);
  }
  for (const secret of [
    clientSecret,
    providerASecret1,
    providerASecret2,
    providerAReplacementSecret,
    providerBSecret,
    providerCSecret,
  ]) {
    assert.equal(text.includes(secret), false, "affinity status 不得泄露 credential");
  }
}

async function runSameRuntimeAffinityDiscoveryWaiterCases() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-affinity-same-runtime-waiter-"));
  const configPath = path.join(tempRoot, "config.json");
  const logPath = path.join(tempRoot, "gateway.log");
  const attemptLog = [];
  const protocolViolations = [];
  const providerA = createUpstream(
    "provider-a",
    new Set([`Bearer ${providerASecret1}`, `Bearer ${providerASecret2}`]),
    attemptLog,
    protocolViolations,
  );
  const providerB = createUpstream(
    "provider-b",
    new Set([`Bearer ${providerBSecret}`]),
    attemptLog,
    protocolViolations,
  );
  let child = null;
  let fallbackHolderARecord = null;
  let fallbackHolderBRecord = null;
  let sharedHolderA1Record = null;
  let sharedHolderA2Record = null;
  let fallbackHolderAPromise = null;
  let fallbackHolderBPromise = null;
  let fallbackDiscoveryPromise = null;
  let sharedHolderA1Promise = null;
  let sharedHolderA2Promise = null;
  let sharedDiscoveryPromise = null;

  try {
    const aPort = await listenDynamic(providerA.server);
    const bPort = await listenDynamic(providerB.server);
    for (const port of [aPort, bPort]) {
      assert.notEqual(port, 4610, "测试不得访问或占用真实 gateway 端口 4610");
    }

    const providerPool = createProviderPool(aPort, bPort, bPort);
    providerPool.providers = providerPool.providers.slice(0, 2);
    providerPool.upstream_fetch_concurrency.limit = 2;
    const preferredProvider = providerById(providerPool, "provider-a");
    preferredProvider.priority = 20;
    preferredProvider.max_concurrency = 1;
    for (const account of preferredProvider.accounts) account.max_concurrency = 1;
    const fallbackProvider = providerById(providerPool, "provider-b");
    fallbackProvider.priority = 1;
    fallbackProvider.max_concurrency = 1;
    fallbackProvider.accounts[0].max_concurrency = 1;
    providerPool.model_routing.provider_rules = [{
      id: "same-runtime-fallback-a",
      requested_model: "gpt-5.6-sol",
      mode: "fallback",
      provider_ids: ["provider-a"],
    }];

    let gatewayPort = null;
    let origin = null;
    for (let startupAttempt = 1; startupAttempt <= 5; startupAttempt += 1) {
      gatewayPort = await freePort();
      assert.notEqual(gatewayPort, 4610, "测试不得访问或占用真实 gateway 端口 4610");
      origin = `http://127.0.0.1:${gatewayPort}`;
      await writeFile(configPath, `${JSON.stringify({
        listen_host: "127.0.0.1",
        listen_port: gatewayPort,
        upstream_base_url: `http://127.0.0.1:${aPort}/v1`,
        intercept_rule_mode: "none",
        guard_retry_attempts: 0,
        capacity_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        http_429_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        upstream_unavailable_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        http_4xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        http_5xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        error_message_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        provider_pool: providerPool,
      }, null, 2)}\n`, "utf8");

      child = startGateway(configPath, logPath);
      try {
        await waitForHealth(origin, child);
        break;
      } catch (error) {
        const retryable = isRetryableDynamicListenFailure(child);
        await stopChild(child).catch(() => {});
        child = null;
        if (!retryable || startupAttempt === 5) throw error;
      }
    }
    assert.ok(child && origin && gatewayPort, "同 runtime waiter 隔离 gateway 未能启动");

    const initialStatus = await request(`${origin}${statusPath}`);
    assert.equal(initialStatus.response.status, 200, initialStatus.text);
    assert.equal(
      path.resolve(initialStatus.payload?.paths?.config_path || ""),
      path.resolve(configPath),
      "隔离 E2E 必须读取临时 raw config",
    );
    assert.equal(
      path.resolve(initialStatus.payload?.paths?.state_root || ""),
      path.resolve(tempRoot),
      "隔离 E2E 必须把 state 留在临时目录",
    );

    const startHeldRequest = (scenario) => request(`${origin}/responses`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${clientSecret}`,
        "content-type": "application/json",
      },
      body: JSON.stringify(requestBody(scenario, undefined, { stream: true })),
    });

    fallbackHolderAPromise = trackPromise(startHeldRequest("same-runtime-fallback-holder-a"));
    fallbackHolderARecord = await waitForHeldStreamRecord(
      providerA,
      "same-runtime-fallback-holder-a",
      "等待 preferred A composite lease holder 超时",
    );
    fallbackHolderBPromise = trackPromise(startHeldRequest("same-runtime-fallback-holder-b"));
    fallbackHolderBRecord = await waitForHeldStreamRecord(
      providerB,
      "same-runtime-fallback-holder-b",
      "等待 fallback B composite lease holder 超时",
    );

    const saturatedStatus = await request(`${origin}${statusPath}`);
    assert.equal(saturatedStatus.response.status, 200, saturatedStatus.text);
    const saturatedRuntime = saturatedStatus.payload?.provider_pool_runtime;
    assert.equal(saturatedRuntime?.global?.inflight, 2, "A/B holder 必须真实占满 global composite cap");
    assert.equal(
      saturatedRuntime?.providers?.find((provider) => provider.providerId === "provider-a")?.inflight,
      1,
      "preferred A 必须真实占满 provider cap",
    );
    assert.equal(
      saturatedRuntime?.providers?.find((provider) => provider.providerId === "provider-b")?.inflight,
      1,
      "fallback B 必须真实占满 provider cap",
    );
    const fallbackRuntimeRevision = saturatedRuntime?.configRevision;

    fallbackDiscoveryPromise = trackPromise(postJson(
      origin,
      "/responses",
      requestBody("same-runtime-fallback-waiter", sameRuntimeFallbackWaiterOldId),
      { authorization: `Bearer ${clientSecret}` },
    ));
    await waitForProviderPoolDispatchWaiting(origin);
    assert.equal(
      attemptsFor(attemptLog, "same-runtime-fallback-waiter").length,
      0,
      "容量等待不能制造上游 attempt",
    );

    fallbackHolderARecord.releaseStream();
    const fallbackDiscovery = await waitForPromise(
      fallbackDiscoveryPromise,
      3_000,
      "只恢复 preferred A 后, discovery waiter 仍被首次冻结的 fallback B constraint 卡住",
    );
    const fallbackHolderA = await fallbackHolderAPromise;
    assert.equal(fallbackHolderA.response.status, 200, fallbackHolderA.text);
    assert.equal(fallbackDiscovery.response.status, 200, fallbackDiscovery.text);
    const fallbackWaiterAttempts = attemptsFor(attemptLog, "same-runtime-fallback-waiter");
    assert.deepEqual(
      fallbackWaiterAttempts.map((record) => record.alias),
      ["provider-a"],
      "同 runtime 唤醒必须从 B 动态重选已恢复的 preferred A",
    );
    assert.equal(
      recordsFor(providerB, "same-runtime-fallback-waiter").length,
      0,
      "fallback B 必须保持零新 attempt",
    );
    const fallbackPreviousIdBytes = Buffer.from(sameRuntimeFallbackWaiterOldId, "utf8");
    assert.deepEqual(
      Buffer.from(fallbackWaiterAttempts[0]?.payload?.previous_response_id || "", "utf8"),
      fallbackPreviousIdBytes,
      "动态重选 A 不得改变 previous_response_id 的 UTF-8 字节",
    );

    const fallbackDetail = await readLatestRequestLinkDetail(origin);
    assert.equal(fallbackDetail?.attempts?.length, 1, "容量等待后只能形成一个真实 A attempt");
    assert.equal(fallbackDetail.attempts[0].provider_id, "provider-a");
    assert.equal(fallbackDetail.attempts[0].provider_rule_id, "same-runtime-fallback-a");
    assert.equal(fallbackDetail.attempts[0].provider_rule_mode, "fallback");
    assert.equal(fallbackDetail.attempts[0].provider_rule_tier, "preferred");
    const fallbackStatus = await request(`${origin}${statusPath}`);
    assert.equal(fallbackStatus.response.status, 200, fallbackStatus.text);
    assert.equal(
      fallbackStatus.payload?.provider_pool_runtime?.configRevision,
      fallbackRuntimeRevision,
      "waiter 入队到唤醒期间不得替换 provider pool runtime",
    );
    const fallbackSample = (fallbackStatus.payload?.reasoning_behavior?.recent_samples || [])
      .find((sample) => sample.gateway_request_id === fallbackDetail.gateway_request_id);
    assert.equal(fallbackSample?.provider_id, "provider-a");
    assert.equal(fallbackSample?.provider_rule_id, "same-runtime-fallback-a");
    assert.equal(fallbackSample?.provider_rule_tier, "preferred");
    assert.equal(
      fallbackStatus.payload?.provider_pool_runtime?.providers
        ?.find((provider) => provider.providerId === "provider-b")?.inflight,
      1,
      "B holder 未释放时必须仍只占原有一个 lease, 不能新增 B lease",
    );

    fallbackHolderBRecord.releaseStream();
    const fallbackHolderB = await fallbackHolderBPromise;
    assert.equal(fallbackHolderB.response.status, 200, fallbackHolderB.text);

    await updateProviderPool(origin, (pool) => {
      pool.upstream_fetch_concurrency.limit = 2;
      const provider = providerById(pool, "provider-a");
      provider.priority = 1;
      provider.max_concurrency = 2;
      for (const account of provider.accounts) {
        account.max_concurrency = 1;
        account.state_scope_id = "same-runtime-shared-scope";
      }
      providerById(pool, "provider-b").enabled = false;
      pool.model_routing.provider_rules = [{
        id: "same-runtime-exclusive-a",
        requested_model: "gpt-5.6-sol",
        mode: "exclusive",
        provider_ids: ["provider-a"],
      }];
    });

    sharedHolderA1Promise = trackPromise(startHeldRequest("same-runtime-shared-holder-a1"));
    sharedHolderA1Record = await waitForHeldStreamRecord(
      providerA,
      "same-runtime-shared-holder-a1",
      "等待共享状态域 A1 holder 超时",
    );
    assert.equal(sharedHolderA1Record.authorization, `Bearer ${providerASecret1}`);
    sharedHolderA2Promise = trackPromise(startHeldRequest("same-runtime-shared-holder-a2"));
    sharedHolderA2Record = await waitForHeldStreamRecord(
      providerA,
      "same-runtime-shared-holder-a2",
      "等待共享状态域 A2 holder 超时",
    );
    assert.equal(sharedHolderA2Record.authorization, `Bearer ${providerASecret2}`);

    const sharedSaturatedStatus = await request(`${origin}${statusPath}`);
    assert.equal(sharedSaturatedStatus.response.status, 200, sharedSaturatedStatus.text);
    const sharedRuntime = sharedSaturatedStatus.payload?.provider_pool_runtime;
    assert.equal(sharedRuntime?.global?.inflight, 2, "A1/A2 必须真实占满 composite cap");
    const sharedProviderSnapshot = sharedRuntime?.providers
      ?.find((provider) => provider.providerId === "provider-a");
    assert.deepEqual(
      sharedProviderSnapshot?.accounts?.map((account) => [account.accountId, account.inflight]),
      [["account-a-primary", 1], ["account-a-secondary", 1]],
      "A1/A2 必须分别持有一个真实 account lease",
    );
    const sharedRuntimeRevision = sharedRuntime?.configRevision;

    sharedDiscoveryPromise = trackPromise(postJson(
      origin,
      "/responses",
      requestBody("same-runtime-shared-scope-waiter", sameRuntimeSharedScopeWaiterOldId),
      { authorization: `Bearer ${clientSecret}` },
    ));
    await waitForProviderPoolDispatchWaiting(origin);
    assert.equal(
      attemptsFor(attemptLog, "same-runtime-shared-scope-waiter").length,
      0,
      "共享状态域容量等待不能制造上游探测",
    );

    sharedHolderA2Record.releaseStream();
    const sharedDiscovery = await waitForPromise(
      sharedDiscoveryPromise,
      3_000,
      "只恢复共享 state scope 的 A2 后, waiter 仍被 A1 accountRuntimeIdentity 卡住",
    );
    const sharedHolderA2 = await sharedHolderA2Promise;
    assert.equal(sharedHolderA2.response.status, 200, sharedHolderA2.text);
    assert.equal(sharedDiscovery.response.status, 200, sharedDiscovery.text);
    const sharedWaiterAttempts = attemptsFor(attemptLog, "same-runtime-shared-scope-waiter");
    assert.equal(sharedWaiterAttempts.length, 1, "同一 state scope 只能发一次真实上游探测");
    assert.equal(sharedWaiterAttempts[0].alias, "provider-a");
    assert.equal(
      sharedWaiterAttempts[0].authorization,
      `Bearer ${providerASecret2}`,
      "A1 仍占满时必须在同一 state scope 动态改用已恢复的 A2",
    );
    assert.deepEqual(
      Buffer.from(sharedWaiterAttempts[0].payload?.previous_response_id || "", "utf8"),
      Buffer.from(sameRuntimeSharedScopeWaiterOldId, "utf8"),
      "A1 -> A2 动态重选不得改变 previous_response_id 的 UTF-8 字节",
    );
    assert.equal(recordsFor(providerB, "same-runtime-shared-scope-waiter").length, 0);

    const sharedDetail = await readLatestRequestLinkDetail(origin);
    assert.equal(sharedDetail?.attempts?.length, 1, "共享 scope discovery 只应记录一个 attempt");
    assert.equal(sharedDetail.attempts[0].provider_id, "provider-a");
    assert.equal(sharedDetail.attempts[0].account_id, "account-a-secondary");
    assert.equal(sharedDetail.attempts[0].provider_rule_id, "same-runtime-exclusive-a");
    assert.equal(sharedDetail.attempts[0].provider_rule_tier, "exclusive");
    const sharedStatus = await request(`${origin}${statusPath}`);
    assert.equal(sharedStatus.response.status, 200, sharedStatus.text);
    assert.equal(
      sharedStatus.payload?.provider_pool_runtime?.configRevision,
      sharedRuntimeRevision,
      "A1/A2 waiter 入队到唤醒期间不得替换 runtime",
    );
    const sharedSample = (sharedStatus.payload?.reasoning_behavior?.recent_samples || [])
      .find((sample) => sample.gateway_request_id === sharedDetail.gateway_request_id);
    assert.equal(sharedSample?.provider_id, "provider-a");
    assert.equal(sharedSample?.account_id, "account-a-secondary");
    assert.equal(sharedSample?.provider_rule_tier, "exclusive");

    sharedHolderA1Record.releaseStream();
    const sharedHolderA1 = await sharedHolderA1Promise;
    assert.equal(sharedHolderA1.response.status, 200, sharedHolderA1.text);
    assert.deepEqual(protocolViolations, [], protocolViolations.join("\n"));

    console.log(`PASS same-runtime affinity waiter reselection on isolated port ${gatewayPort}`);
  } finally {
    fallbackHolderARecord?.releaseStream?.();
    fallbackHolderBRecord?.releaseStream?.();
    sharedHolderA1Record?.releaseStream?.();
    sharedHolderA2Record?.releaseStream?.();
    await stopChild(child).catch(() => {});
    await Promise.allSettled([
      fallbackHolderAPromise,
      fallbackHolderBPromise,
      fallbackDiscoveryPromise,
      sharedHolderA1Promise,
      sharedHolderA2Promise,
      sharedDiscoveryPromise,
    ].filter(Boolean));
    await closeServer(providerA.server).catch(() => {});
    await closeServer(providerB.server).catch(() => {});
    await rm(tempRoot, { recursive: true, force: true });
  }
}

async function runFallbackPreferredMultiScopeDiscoveryCase() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-affinity-tier-order-"));
  const configPath = path.join(tempRoot, "config.json");
  const logPath = path.join(tempRoot, "gateway.log");
  const attemptLog = [];
  const protocolViolations = [];
  const providerA = createUpstream(
    "provider-a",
    new Set([`Bearer ${providerASecret1}`, `Bearer ${providerASecret2}`]),
    attemptLog,
    protocolViolations,
  );
  const providerB = createUpstream(
    "provider-b",
    new Set([`Bearer ${providerBSecret}`]),
    attemptLog,
    protocolViolations,
  );
  let child = null;

  try {
    const aPort = await listenDynamic(providerA.server);
    const bPort = await listenDynamic(providerB.server);
    for (const port of [aPort, bPort]) {
      assert.notEqual(port, 4610, "测试不得访问或占用真实 gateway 端口 4610");
    }

    const providerPool = createProviderPool(aPort, bPort, bPort);
    providerPool.providers = providerPool.providers.slice(0, 2);
    const preferredProvider = providerById(providerPool, "provider-a");
    preferredProvider.priority = 20;
    preferredProvider.accounts[0].state_scope_id = "preferred-scope-a1";
    preferredProvider.accounts[1].state_scope_id = "preferred-scope-a2";
    providerById(providerPool, "provider-b").priority = 1;
    providerPool.model_routing.provider_rules = [{
      id: "fallback-preferred-multi-scope",
      requested_model: "gpt-5.6-sol",
      mode: "fallback",
      provider_ids: ["provider-a"],
    }];

    let gatewayPort = null;
    let origin = null;
    for (let startupAttempt = 1; startupAttempt <= 5; startupAttempt += 1) {
      gatewayPort = await freePort();
      assert.notEqual(gatewayPort, 4610, "测试不得访问或占用真实 gateway 端口 4610");
      origin = `http://127.0.0.1:${gatewayPort}`;
      await writeFile(configPath, `${JSON.stringify({
        listen_host: "127.0.0.1",
        listen_port: gatewayPort,
        upstream_base_url: `http://127.0.0.1:${aPort}/v1`,
        intercept_rule_mode: "none",
        guard_retry_attempts: 0,
        capacity_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        http_429_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        upstream_unavailable_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        http_4xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        http_5xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        error_message_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        provider_pool: providerPool,
      }, null, 2)}\n`, "utf8");

      child = startGateway(configPath, logPath);
      try {
        await waitForHealth(origin, child);
        break;
      } catch (error) {
        const retryable = isRetryableDynamicListenFailure(child);
        await stopChild(child).catch(() => {});
        child = null;
        if (!retryable || startupAttempt === 5) throw error;
      }
    }
    assert.ok(child && origin && gatewayPort, "多状态域隔离 gateway 未能在动态端口启动");

    const discovery = await postJson(
      origin,
      "/responses",
      requestBody("fallback-preferred-multi-scope", fallbackPreferredMultiScopeOldId),
      { authorization: `Bearer ${clientSecret}` },
    );
    assert.equal(discovery.response.status, 200, discovery.text);
    assert.equal(discovery.payload?.id, fallbackPreferredMultiScopeNewId);
    const preferredAttempts = recordsFor(providerA, "fallback-preferred-multi-scope");
    assert.equal(preferredAttempts.length, 2, "A1 state-not-found 后必须继续尝试 preferred A2");
    assert.deepEqual(
      preferredAttempts.map((record) => record.authorization),
      [`Bearer ${providerASecret1}`, `Bearer ${providerASecret2}`],
      "preferred discovery 必须按 A1 -> A2 顺序尝试两个 state scopes",
    );
    assert.equal(
      recordsFor(providerB, "fallback-preferred-multi-scope").length,
      0,
      "仍有可调度 preferred A2 时 fallback B 必须保持零请求",
    );
    const expectedPreviousIdBytes = Buffer.from(fallbackPreferredMultiScopeOldId, "utf8");
    for (const record of preferredAttempts) {
      assert.deepEqual(
        Buffer.from(record.payload?.previous_response_id || "", "utf8"),
        expectedPreviousIdBytes,
        "A1/A2 必须逐字节保留客户端 previous_response_id",
      );
    }

    const discoveryDetail = await readLatestRequestLinkDetail(origin);
    assert.equal(discoveryDetail?.attempts?.length, 2, "多状态域 discovery 必须形成两个真实 attempts");
    assert.deepEqual(
      discoveryDetail.attempts.map((attempt) => [
        attempt.provider_rule_id,
        attempt.provider_rule_mode,
        attempt.provider_rule_tier,
      ]),
      [
        ["fallback-preferred-multi-scope", "fallback", "preferred"],
        ["fallback-preferred-multi-scope", "fallback", "preferred"],
      ],
      "A1/A2 request-link telemetry 必须都记录 preferred tier",
    );
    const status = await request(`${origin}${statusPath}`);
    assert.equal(status.response.status, 200, status.text);
    const preferredSamples = (status.payload?.reasoning_behavior?.recent_samples || [])
      .filter((sample) => sample.provider_rule_id === "fallback-preferred-multi-scope");
    assert.equal(preferredSamples.length, 2, "status 必须保留 A1/A2 两个规则 attempt 样本");
    assert.equal(
      preferredSamples.every((sample) =>
        sample.provider_id === "provider-a" && sample.provider_rule_tier === "preferred"),
      true,
      "status telemetry 必须与两个 preferred A attempts 一致",
    );

    const hit = await postJson(
      origin,
      "/responses",
      requestBody("fallback-preferred-multi-scope-hit", fallbackPreferredMultiScopeOldId),
    );
    assert.equal(hit.response.status, 200, hit.text);
    const hitAttempts = recordsFor(providerA, "fallback-preferred-multi-scope-hit");
    assert.equal(hitAttempts.length, 1, "discovery success 后旧 ID 必须形成一个 affinity hit");
    assert.equal(
      hitAttempts[0].authorization,
      `Bearer ${providerASecret2}`,
      "discovery binding 必须指向成功的 A2 account",
    );
    assert.deepEqual(
      Buffer.from(hitAttempts[0].payload?.previous_response_id || "", "utf8"),
      expectedPreviousIdBytes,
      "binding hit 也必须逐字节保留 previous_response_id",
    );
    assert.equal(recordsFor(providerB, "fallback-preferred-multi-scope-hit").length, 0);
    const hitDetail = await readLatestRequestLinkDetail(origin);
    assert.equal(hitDetail?.attempts?.length, 1);
    assert.equal(hitDetail.attempts[0].provider_rule_tier, "affinity");
    assert.deepEqual(protocolViolations, [], protocolViolations.join("\n"));

    console.log(`PASS fallback preferred multi-scope affinity on isolated port ${gatewayPort}`);
  } finally {
    await stopChild(child).catch(() => {});
    await closeServer(providerA.server).catch(() => {});
    await closeServer(providerB.server).catch(() => {});
    await rm(tempRoot, { recursive: true, force: true });
  }
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-responses-affinity-"));
  const configPath = path.join(tempRoot, "config.json");
  const logPath = path.join(tempRoot, "gateway.log");
  const attemptLog = [];
  const protocolViolations = [];
  const providerA = createUpstream(
    "provider-a",
    new Set([
      `Bearer ${providerASecret1}`,
      `Bearer ${providerASecret2}`,
      `Bearer ${providerAReplacementSecret}`,
      `Bearer ${providerAWaitingReplacementSecret}`,
    ]),
    attemptLog,
    protocolViolations,
  );
  const providerB = createUpstream(
    "provider-b",
    new Set([`Bearer ${providerBSecret}`]),
    attemptLog,
    protocolViolations,
  );
  const providerC = createUpstream(
    "provider-c",
    new Set([`Bearer ${providerCSecret}`]),
    attemptLog,
    protocolViolations,
  );
  let child = null;
  let heldStaleStreamRecord = null;
  let heldHotReloadStreamRecord = null;

  try {
    const aPort = await listenDynamic(providerA.server);
    const bPort = await listenDynamic(providerB.server);
    const cPort = await listenDynamic(providerC.server);
    for (const port of [aPort, bPort, cPort]) {
      assert.notEqual(port, 4610, "测试不得访问或占用真实 gateway 端口 4610");
    }

    const providerPool = createProviderPool(aPort, bPort, cPort);
    let gatewayPort = null;
    let origin = null;
    for (let startupAttempt = 1; startupAttempt <= 5; startupAttempt += 1) {
      gatewayPort = await freePort();
      assert.notEqual(gatewayPort, 4610, "测试不得访问或占用真实 gateway 端口 4610");
      origin = `http://127.0.0.1:${gatewayPort}`;
      await writeFile(configPath, `${JSON.stringify({
        listen_host: "127.0.0.1",
        listen_port: gatewayPort,
        upstream_base_url: `http://127.0.0.1:${aPort}/v1`,
        intercept_rule_mode: "none",
        guard_retry_attempts: 0,
        capacity_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        http_429_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        upstream_unavailable_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        http_4xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        http_5xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        error_message_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
        provider_pool: providerPool,
      }, null, 2)}\n`, "utf8");

      child = startGateway(configPath, logPath);
      try {
        await waitForHealth(origin, child);
        break;
      } catch (error) {
        const retryable = isRetryableDynamicListenFailure(child);
        await stopChild(child).catch(() => {});
        child = null;
        if (!retryable || startupAttempt === 5) throw error;
      }
    }
    assert.ok(child && origin && gatewayPort, "隔离 gateway 未能在动态端口启动");

    const established = await postJson(
      origin,
      "/responses",
      requestBody("bind-root"),
      { authorization: `Bearer ${clientSecret}` },
    );
    assert.equal(established.response.status, 200, `建立 affinity binding 失败: ${established.text}`);
    assert.equal(established.payload?.id, rootResponseId, "新 Responses ID 必须保留上游原值");
    assert.equal(recordsFor(providerA, "bind-root").length, 1, "无 previous ID 的首个请求应由 A 建立 binding");
    const rootRecord = recordsFor(providerA, "bind-root")[0];
    const boundAuthorization = rootRecord.authorization;
    assert.equal(rootRecord.payload.model, initialRoutedModelA, "首个 binding 必须记录原 routed model");
    assert.equal(recordsFor(providerB, "bind-root").length, 0);
    assert.equal(recordsFor(providerC, "bind-root").length, 0);

    const afterEstablish = await readAffinitySnapshot(origin);
    assert.equal(afterEstablish.snapshot.size, 1, "clean Responses success 应建立一个 new ID binding");
    assert.ok(afterEstablish.snapshot.binds >= 1, "clean Responses success 应增加 bind 计数");
    assertAggregateSafe(afterEstablish.snapshot, [rootResponseId]);

    const atomicConflictSeed = await postJson(
      origin,
      "/responses",
      requestBody("bind-atomic-conflict-new"),
    );
    assert.equal(atomicConflictSeed.response.status, 200, atomicConflictSeed.text);
    assert.equal(atomicConflictSeed.payload?.id, atomicConflictNewId);
    assert.equal(recordsFor(providerA, "bind-atomic-conflict-new").length, 1);

    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").priority = 1;
      providerById(pool, "provider-b").priority = 20;
      providerById(pool, "provider-c").priority = 10;
      providerById(pool, "provider-a").model_routing.routes[0].routed_model = hotRoutedModelA;
      pool.model_routing.provider_rules = [{
        id: "affinity-prefer-b",
        requested_model: "gpt-5.6-sol",
        mode: "fallback",
        provider_ids: ["provider-b"],
      }];
    });

    const hit = await postJson(origin, "/responses", requestBody("hit-root-after-hot-route", rootResponseId));
    assert.equal(hit.response.status, 200, `affinity hit 失败: ${hit.text}`);
    assert.equal(recordsFor(providerA, "hit-root-after-hot-route").length, 1, "热变后 hit 必须固定原 provider A");
    assert.equal(recordsFor(providerB, "hit-root-after-hot-route").length, 0, "更高优先级 B 不得抢走 affinity hit");
    assert.equal(recordsFor(providerC, "hit-root-after-hot-route").length, 0);
    const hitRecord = recordsFor(providerA, "hit-root-after-hot-route")[0];
    assert.equal(hitRecord.authorization, boundAuthorization, "affinity hit 必须固定原 account credential");
    assert.equal(hitRecord.payload.model, initialRoutedModelA, "affinity hit 必须固定 binding 中的 routed model");
    assert.equal(hitRecord.payload.previous_response_id, rootResponseId, "affinity hit 必须原样保留 previous_response_id");
    const hitDetail = await readLatestRequestLinkDetail(origin);
    assert.equal(hitDetail?.attempts?.length, 1, "affinity hit 只应产生一个 physical attempt");
    assert.equal(hitDetail.attempts[0].provider_rule_id, null, "有效 affinity hit 的 rule id 必须为 null");
    assert.equal(hitDetail.attempts[0].provider_rule_mode, null, "有效 affinity hit 的 rule mode 必须为 null");
    assert.equal(hitDetail.attempts[0].provider_rule_tier, "affinity", "有效 binding hit 必须记录 affinity tier");

    const beforeAtomicConflict = await readAffinitySnapshot(origin);
    const atomicConflictDiscovery = await postJson(
      origin,
      "/responses",
      requestBody("atomic-conflict-discovery", atomicConflictOldId),
    );
    assert.equal(atomicConflictDiscovery.response.status, 200, atomicConflictDiscovery.text);
    assert.equal(atomicConflictDiscovery.payload?.id, atomicConflictNewId);
    assert.equal(recordsFor(providerB, "atomic-conflict-discovery").length, 1);
    const atomicConflictDetail = await readLatestRequestLinkDetail(origin);
    assert.equal(atomicConflictDetail?.attempts?.length, 1, "preferred B discovery 只应产生一个 attempt");
    assert.equal(atomicConflictDetail.attempts[0].provider_rule_id, "affinity-prefer-b");
    assert.equal(atomicConflictDetail.attempts[0].provider_rule_mode, "fallback");
    assert.equal(atomicConflictDetail.attempts[0].provider_rule_tier, "preferred");
    const afterAtomicConflict = await readAffinitySnapshot(origin);
    assert.equal(
      afterAtomicConflict.snapshot.size,
      beforeAtomicConflict.snapshot.size,
      "new ID identity conflict 时 old/new discovery binding 必须全都不提交",
    );
    assert.equal(
      afterAtomicConflict.snapshot.conflicts,
      beforeAtomicConflict.snapshot.conflicts + 1,
      "原子 discovery 预检应记录 new ID identity conflict",
    );
    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").priority = 1;
      providerById(pool, "provider-b").priority = 20;
      pool.model_routing.provider_rules = [];
    });
    const atomicConflictFollowup = await postJson(
      origin,
      "/responses",
      requestBody("atomic-conflict-old-followup", atomicConflictOldId),
    );
    assert.equal(atomicConflictFollowup.response.status, 200, atomicConflictFollowup.text);
    assert.equal(
      recordsFor(providerA, "atomic-conflict-old-followup").length,
      1,
      "冲突后的 old ID 必须保持 missing，并按当前优先级重新 discovery",
    );
    assert.equal(
      recordsFor(providerB, "atomic-conflict-old-followup").length,
      0,
      "冲突不得留下指向 provider B 的 old ID 半提交 binding",
    );
    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").priority = 20;
      providerById(pool, "provider-b").priority = 1;
    });

    const boundAccountId = boundAuthorization === `Bearer ${providerASecret1}`
      ? "account-a-primary"
      : "account-a-secondary";
    await replaceAccountCredential(
      origin,
      "provider-a",
      boundAccountId,
      providerAReplacementSecret,
    );
    const staleCredentialRebind = await postJson(
      origin,
      "/responses",
      requestBody("stale-credential-rebind", rootResponseId),
    );
    assert.equal(staleCredentialRebind.response.status, 200, staleCredentialRebind.text);
    assert.equal(recordsFor(providerA, "stale-credential-rebind").length, 0);
    assert.equal(recordsFor(providerB, "stale-credential-rebind").length, 1);

    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").priority = 1;
      providerById(pool, "provider-b").priority = 20;
      providerById(pool, "provider-c").priority = 10;
    });
    const staleCredentialFollowup = await postJson(
      origin,
      "/responses",
      requestBody("stale-credential-followup", rootResponseId),
    );
    assert.equal(staleCredentialFollowup.response.status, 200, staleCredentialFollowup.text);
    assert.equal(
      recordsFor(providerA, "stale-credential-followup").length,
      0,
      "stale discovery success 后 old ID 必须原子重绑, 不得再次落回 A discovery",
    );
    assert.equal(recordsFor(providerB, "stale-credential-followup").length, 1);

    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").priority = 1;
      providerById(pool, "provider-b").priority = 2;
      providerById(pool, "provider-c").priority = 3;
    });

    const staleInflightEstablished = await postJson(
      origin,
      "/responses",
      requestBody("bind-stale-inflight"),
    );
    assert.equal(staleInflightEstablished.response.status, 200, staleInflightEstablished.text);
    assert.equal(staleInflightEstablished.payload?.id, staleInflightRootId);
    assert.equal(recordsFor(providerA, "bind-stale-inflight").length, 1);

    const staleInflightHitPromise = request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(requestBody("stale-inflight-hit", staleInflightRootId, { stream: true })),
    });
    await waitForCondition(
      () => {
        heldStaleStreamRecord = recordsFor(providerA, "stale-inflight-hit")[0] || null;
        return typeof heldStaleStreamRecord?.releaseStream === "function";
      },
      "等待旧 affinity hit SSE 停在 EOF 前超时",
    );

    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").state_namespace = "namespace-a-stale-transition";
      providerById(pool, "provider-a").priority = 20;
      providerById(pool, "provider-b").priority = 1;
    });
    const staleInflightRebind = await postJson(
      origin,
      "/responses",
      requestBody("stale-inflight-rebind", staleInflightRootId),
    );
    assert.equal(staleInflightRebind.response.status, 200, staleInflightRebind.text);
    assert.equal(recordsFor(providerA, "stale-inflight-rebind").length, 0);
    assert.equal(recordsFor(providerB, "stale-inflight-rebind").length, 1);

    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").state_namespace = "namespace-a";
      providerById(pool, "provider-a").priority = 20;
      providerById(pool, "provider-b").priority = 1;
    });
    const beforeLateEof = await readAffinitySnapshot(origin);
    heldStaleStreamRecord.releaseStream();
    const staleInflightHit = await staleInflightHitPromise;
    assert.equal(staleInflightHit.response.status, 200, staleInflightHit.text);
    assert.ok(staleInflightHit.text.includes(staleInflightLateId));
    await waitForAffinityIdle(origin);
    const afterLateEof = await readAffinitySnapshot(origin);
    assert.equal(
      afterLateEof.snapshot.binds,
      beforeLateEof.snapshot.binds,
      "stale rebind 后旧在途 hit 的 EOF 不得生成旧 identity successor binding",
    );

    const staleInflightLateFollowup = await postJson(
      origin,
      "/responses",
      requestBody("stale-inflight-late-followup", staleInflightLateId),
    );
    assert.equal(staleInflightLateFollowup.response.status, 200, staleInflightLateFollowup.text);
    assert.equal(
      recordsFor(providerA, "stale-inflight-late-followup").length,
      0,
      "旧在途 hit 不得把 late response ID 重新绑定到 A",
    );
    assert.equal(recordsFor(providerB, "stale-inflight-late-followup").length, 1);

    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").priority = 1;
      providerById(pool, "provider-b").priority = 2;
      providerById(pool, "provider-c").priority = 3;
    });
    const lifecycleEstablished = await postJson(
      origin,
      "/responses",
      requestBody("bind-provider-lifecycle"),
    );
    assert.equal(lifecycleEstablished.response.status, 200, lifecycleEstablished.text);
    const lifecycleResponseId = lifecycleEstablished.payload?.id;
    assert.equal(typeof lifecycleResponseId, "string");
    assert.equal(recordsFor(providerA, "bind-provider-lifecycle").length, 1);
    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").enabled = false;
    });
    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").enabled = true;
      providerById(pool, "provider-a").priority = 20;
      providerById(pool, "provider-b").priority = 1;
      providerById(pool, "provider-c").priority = 10;
    });
    const lifecycleStale = await postJson(
      origin,
      "/responses",
      requestBody("provider-lifecycle-stale", lifecycleResponseId),
    );
    assert.equal(lifecycleStale.response.status, 200, lifecycleStale.text);
    assert.equal(
      recordsFor(providerA, "provider-lifecycle-stale").length,
      0,
      "disable/re-enable 同配置不得复活旧 provider/account affinity identity",
    );
    assert.equal(recordsFor(providerB, "provider-lifecycle-stale").length, 1);
    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").priority = 1;
      providerById(pool, "provider-b").priority = 2;
      providerById(pool, "provider-c").priority = 3;
    });

    const discovered = await postJson(
      origin,
      "/responses",
      requestBody("discover-success", discoveredOldId),
    );
    assert.equal(discovered.response.status, 200, `discover_and_bind 失败: ${discovered.text}`);
    assert.equal(discovered.payload?.id, discoveredNewId, "discovery success 必须保留 B 的新 response ID");
    assert.deepEqual(
      attemptsFor(attemptLog, "discover-success").map((record) => record.alias),
      ["provider-a", "provider-b"],
      "只有 A 的 configured code + exact param 才能推进到下一 distinct scope B",
    );
    assertPreviousId(providerA, "discover-success", discoveredOldId);
    assertPreviousId(providerB, "discover-success", discoveredOldId);
    assert.equal(recordsFor(providerC, "discover-success").length, 0);
    assert.equal(recordsFor(providerA, "discover-success")[0].payload.model, hotRoutedModelA);
    assert.equal(recordsFor(providerB, "discover-success")[0].payload.model, routedModelB);
    const discoveredAuthorization = recordsFor(providerB, "discover-success")[0].authorization;

    for (const [scenario, previousResponseId] of [
      ["discover-old-followup", discoveredOldId],
      ["discover-new-followup", discoveredNewId],
    ]) {
      const followup = await postJson(origin, "/responses", requestBody(scenario, previousResponseId));
      assert.equal(followup.response.status, 200, `${scenario} binding hit 失败: ${followup.text}`);
      assert.equal(recordsFor(providerA, scenario).length, 0, `${scenario} 不得回到更高优先级 A`);
      assert.equal(recordsFor(providerB, scenario).length, 1, `${scenario} 必须命中 discovery provider B`);
      assert.equal(recordsFor(providerC, scenario).length, 0);
      const record = recordsFor(providerB, scenario)[0];
      assert.equal(record.authorization, discoveredAuthorization, `${scenario} 必须固定 discovery account`);
      assert.equal(record.payload.model, routedModelB, `${scenario} 必须固定 discovery routed model`);
      assert.equal(record.payload.previous_response_id, previousResponseId, `${scenario} 必须保留 opaque ID`);
    }

    const negativeCases = [
      ["negative-wrong-param", "resp-affinity-negative-wrong-param"],
      ["negative-message-only", "resp-affinity-negative-message-only"],
      ["negative-bare-404", "resp-affinity-negative-bare-404"],
      ["negative-unconfigured-code", "resp-affinity-negative-unconfigured-code"],
    ];
    for (const [scenario, previousResponseId] of negativeCases) {
      const result = await postJson(origin, "/responses", requestBody(scenario, previousResponseId));
      assert.equal(result.response.status, 404, `${scenario} 必须保留 A 的原始 404, 不得进入 B: ${result.text}`);
      assert.equal(recordsFor(providerA, scenario).length, 1, `${scenario} 应只尝试 A`);
      assert.equal(recordsFor(providerB, scenario).length, 0, `${scenario} 不得误判 ID absent 并进入 B`);
      assert.equal(recordsFor(providerC, scenario).length, 0, `${scenario} 不得进入 C`);
      assertPreviousId(providerA, scenario, previousResponseId);
    }

    await updateProviderPool(origin, (pool) => {
      pool.cooldown.enabled = true;
      providerById(pool, "provider-a").responses_state_not_found_codes = ["model_not_found"];
    });
    const cooldownsBeforeOverlappingStateCode =
      (await request(`${origin}${statusPath}`)).payload?.provider_pool_health?.cooldowns || [];
    for (const scenario of [
      "overlap-state-not-found-inspect",
      "sse-overlap-state-not-found",
    ]) {
      const overlappingStateNotFound = await postJson(
        origin,
        "/responses",
        requestBody(
          scenario,
          `resp-affinity-${scenario}-old`,
          scenario.startsWith("sse-") ? { stream: true } : {},
        ),
      );
      assert.equal(
        overlappingStateNotFound.response.status,
        200,
        `${scenario} 应把 configured state-not-found 推进到 B: ${overlappingStateNotFound.text}`,
      );
      assert.deepEqual(
        attemptsFor(attemptLog, scenario).map((record) => record.alias),
        ["provider-a", "provider-b"],
        `${scenario} 应逐 state scope discovery`,
      );
    }
    const endpointsBeforeOverlapBypass =
      (await request(`${origin}${statusPath}`)).payload.config.endpoints;
    await updateGatewayConfig(origin, { endpoints: ["/chat/completions"] });
    const overlapBypass = await postJson(
      origin,
      "/responses",
      requestBody(
        "overlap-state-not-found-bypass",
        "resp-affinity-overlap-state-not-found-bypass-old",
      ),
    );
    assert.equal(overlapBypass.response.status, 200, overlapBypass.text);
    assert.deepEqual(
      attemptsFor(attemptLog, "overlap-state-not-found-bypass").map((record) => record.alias),
      ["provider-a", "provider-b"],
      "bypass state-not-found 也应推进到下一 state scope",
    );
    await updateGatewayConfig(origin, { endpoints: endpointsBeforeOverlapBypass });
    const cooldownsAfterOverlappingStateCode =
      (await request(`${origin}${statusPath}`)).payload?.provider_pool_health?.cooldowns || [];
    assert.deepEqual(
      cooldownsAfterOverlappingStateCode,
      cooldownsBeforeOverlappingStateCode,
      "configured state-not-found 即使 code=model_not_found 也不得建立 route cooldown",
    );
    await updateProviderPool(origin, (pool) => {
      pool.cooldown.enabled = false;
      providerById(pool, "provider-a").responses_state_not_found_codes = [configuredNotFoundCode];
    });

    const unresolvedId = "resp-affinity-all-scopes-unknown";
    const unresolved = await postJson(
      origin,
      "/responses",
      requestBody("all-scopes-not-found", unresolvedId),
    );
    assert.equal(unresolved.response.status, 409, `全部 state scope 不识别时必须返回 409: ${unresolved.text}`);
    assert.equal(unresolved.payload?.error?.code, "response_affinity_unresolved");
    assert.deepEqual(
      attemptsFor(attemptLog, "all-scopes-not-found").map((record) => record.alias),
      ["provider-a", "provider-b", "provider-c"],
      "每个 distinct state scope 最多尝试一次, A 的共享 scope 双账号不得重复探测",
    );
    assertPreviousId(providerA, "all-scopes-not-found", unresolvedId);
    assertPreviousId(providerB, "all-scopes-not-found", unresolvedId);
    assertPreviousId(providerC, "all-scopes-not-found", unresolvedId);

    const originalContinuationConfig =
      (await request(`${origin}${statusPath}`)).payload.config;
    await updateGatewayConfig(origin, {
      intercept_rule_mode: "reasoning_tokens",
      reasoning_match_mode: "manual",
      reasoning_equals: [516],
      stream_action: "continuation_recovery",
      intercept_streaming: true,
      intercept_non_streaming: false,
      guard_retry_attempts: 1,
    });
    const beforeContinuationAffinity = await readAffinitySnapshot(origin);
    const recoveredContinuation = await postJson(
      origin,
      "/responses",
      requestBody("sse-continuation-affinity", undefined, { stream: true }),
    );
    assert.equal(recoveredContinuation.response.status, 200, recoveredContinuation.text);
    assert.equal(
      recoveredContinuation.text.includes(sseContinuationDiscardedId),
      false,
      "被续写恢复丢弃的中间轮不得透传给客户端",
    );
    assert.equal(
      recoveredContinuation.text.includes(sseContinuationFinalId),
      true,
      "最终干净成功轮必须透传真实 response ID",
    );
    const continuationAttempts = attemptsFor(attemptLog, "sse-continuation-affinity");
    assert.deepEqual(
      continuationAttempts.map((record) => record.alias),
      ["provider-a", "provider-a"],
      "continuation recovery 的两轮真实 fetch 应保持同一 provider",
    );
    assert.equal(continuationAttempts[0].payload?.previous_response_id, undefined);
    assert.equal(continuationAttempts[1].payload?.previous_response_id, undefined);
    assert.equal(
      continuationAttempts[1].payload?.input?.some(
        (item) => item?.role === "assistant" && item?.phase === "commentary",
      ),
      true,
      "第二轮必须是 continuation recovery 构造的内部请求副本",
    );
    const afterContinuationAffinity = await readAffinitySnapshot(origin);
    assert.equal(
      afterContinuationAffinity.snapshot.size,
      beforeContinuationAffinity.snapshot.size + 1,
      "中间丢弃轮不得绑定, 只有最终 response ID 可进入 affinity",
    );
    assert.equal(
      afterContinuationAffinity.snapshot.binds,
      beforeContinuationAffinity.snapshot.binds + 1,
      "continuation recovery 只允许最终成功轮提交一次 affinity",
    );

    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").priority = 20;
      providerById(pool, "provider-b").priority = 1;
      providerById(pool, "provider-c").priority = 10;
    });
    const finalContinuationHit = await postJson(
      origin,
      "/responses",
      requestBody("sse-continuation-final-hit", sseContinuationFinalId),
    );
    assert.equal(finalContinuationHit.response.status, 200, finalContinuationHit.text);
    assert.equal(recordsFor(providerA, "sse-continuation-final-hit").length, 1);
    assert.equal(recordsFor(providerB, "sse-continuation-final-hit").length, 0);

    const guardedAffinityHit = await postJson(
      origin,
      "/responses",
      requestBody(
        "sse-continuation-affinity-hit-guard-retry",
        sseContinuationFinalId,
        { stream: true },
      ),
    );
    assert.equal(guardedAffinityHit.response.status, 502, guardedAffinityHit.text);
    const guardedAffinityAttempts = attemptsFor(
      attemptLog,
      "sse-continuation-affinity-hit-guard-retry",
    );
    assert.deepEqual(
      guardedAffinityAttempts.map((record) => record.alias),
      ["provider-a", "provider-a"],
      "Affinity hit 的普通 guard retry 必须保持同一绑定 Provider",
    );
    assert.equal(guardedAffinityAttempts.length, 2);
    for (const record of guardedAffinityAttempts) {
      assert.equal(
        record.payload?.previous_response_id,
        sseContinuationFinalId,
        "Affinity hit 的每个真实 attempt 都必须原样携带客户端 previous_response_id",
      );
    }
    assert.equal(
      guardedAffinityAttempts[1].payload?.input?.some(
        (item) => item?.role === "assistant" && item?.phase === "commentary",
      ),
      false,
      "Affinity hit 不得复用 continuation recovery 的内部请求副本",
    );

    const discardedContinuationFollowup = await postJson(
      origin,
      "/responses",
      requestBody(
        "sse-continuation-discarded-followup",
        sseContinuationDiscardedId,
      ),
    );
    assert.equal(
      discardedContinuationFollowup.response.status,
      200,
      discardedContinuationFollowup.text,
    );
    assert.equal(
      recordsFor(providerA, "sse-continuation-discarded-followup").length,
      0,
      "被丢弃轮的 response ID 不得形成 provider A affinity hit",
    );
    assert.equal(
      recordsFor(providerB, "sse-continuation-discarded-followup").length,
      1,
      "未绑定的 discarded ID 应按新 discovery 进入当前最高优先级 provider B",
    );
    await updateProviderPool(origin, (pool) => {
      providerById(pool, "provider-a").priority = 1;
      providerById(pool, "provider-b").priority = 2;
      providerById(pool, "provider-c").priority = 3;
    });
    await updateGatewayConfig(origin, {
      intercept_rule_mode: originalContinuationConfig.intercept_rule_mode,
      reasoning_match_mode: originalContinuationConfig.reasoning_match_mode,
      reasoning_equals: originalContinuationConfig.reasoning_equals,
      stream_action: originalContinuationConfig.stream_action,
      intercept_streaming: originalContinuationConfig.intercept_streaming,
      intercept_non_streaming: originalContinuationConfig.intercept_non_streaming,
      guard_retry_attempts: originalContinuationConfig.guard_retry_attempts,
    });

    const beforeNonStreamSemanticFailures = await readAffinitySnapshot(origin);
    const failedNonStream = await postJson(
      origin,
      "/responses",
      requestBody("non-stream-response-failed"),
    );
    assert.equal(failedNonStream.response.status, 200, failedNonStream.text);
    assert.equal(failedNonStream.payload?.response?.id, nonStreamFailedId);
    const afterInspectedNonStreamFailure = await readAffinitySnapshot(origin);
    assert.equal(
      afterInspectedNonStreamFailure.snapshot.size,
      beforeNonStreamSemanticFailures.snapshot.size,
      "inspect 路径的 HTTP 200 response.failed 不得建立 affinity binding",
    );

    const configBeforeBypassSemanticFailure = await updateGatewayConfig(origin, {
      endpoints: ["/chat/completions"],
    });
    const incompleteBypass = await postJson(
      origin,
      "/responses",
      requestBody("non-stream-response-incomplete-bypass"),
    );
    assert.equal(incompleteBypass.response.status, 200, incompleteBypass.text);
    assert.equal(incompleteBypass.payload?.response?.id, nonStreamIncompleteBypassId);
    const afterBypassNonStreamFailure = await readAffinitySnapshot(origin);
    assert.equal(
      afterBypassNonStreamFailure.snapshot.size,
      beforeNonStreamSemanticFailures.snapshot.size,
      "bypass 路径的 HTTP 200 response.incomplete 不得建立 affinity binding",
    );
    await updateGatewayConfig(origin, {
      endpoints: originalContinuationConfig.endpoints,
    });

    const beforeSseSuccess = await readAffinitySnapshot(origin);
    const sseSuccessCases = [
      ["sse-completed-clean-eof", sseCompletedEofId],
      ["sse-completed-done", sseCompletedDoneId],
      ["sse-header-only-completed", sseHeaderOnlyId],
    ];
    for (const [scenario, responseId] of sseSuccessCases) {
      const result = await postJson(
        origin,
        "/responses",
        requestBody(scenario, undefined, { stream: true }),
      );
      assert.equal(result.response.status, 200, `${scenario} SSE 请求失败: ${result.text}`);
      assert.equal(result.text.includes(responseId), true, `${scenario} 必须透传上游 response ID`);
      assert.equal(recordsFor(providerA, scenario).length, 1, `${scenario} 应只使用 provider A`);
      assert.equal(recordsFor(providerB, scenario).length, 0);
      assert.equal(recordsFor(providerC, scenario).length, 0);
    }
    const afterSseSuccess = await readAffinitySnapshot(origin);
    assert.equal(
      afterSseSuccess.snapshot.size,
      beforeSseSuccess.snapshot.size + sseSuccessCases.length,
      "response.completed + clean EOF 应建立 binding, [DONE] 只能作为可选 framing",
    );

    const beforeSseFailures = await readAffinitySnapshot(origin);
    for (const scenario of [
      "sse-failed-after-completed",
      "sse-response-incomplete",
      "sse-truncated-after-done",
    ]) {
      const result = await postJson(
        origin,
        "/responses",
        requestBody(scenario, undefined, { stream: true }),
      );
      assert.equal(result.response.status, 200, `${scenario} fixture 应保留上游状态`);
      assert.equal(recordsFor(providerA, scenario).length, 1);
      const detail = await readLatestRequestLinkDetail(origin);
      assert.equal(detail?.attempts?.length, 1, `${scenario} 只能形成一个真实 attempt`);
      assert.equal(
        detail.attempts[0].health_after?.outcome,
        "no_change",
        `${scenario} 不得被 HTTP 200 SSE 终态误记为健康成功`,
      );
    }
    const afterSseFailures = await readAffinitySnapshot(origin);
    assert.equal(
      afterSseFailures.snapshot.size,
      beforeSseFailures.snapshot.size,
      "response.failed/incomplete/截断 EOF 均不得建立 affinity binding",
    );

    await updateGatewayConfig(origin, { endpoints: ["/chat/completions"] });
    for (const scenario of [
      "sse-response-incomplete",
      "sse-response-failed-bypass",
    ]) {
      const result = await postJson(
        origin,
        "/responses",
        requestBody(scenario, undefined, { stream: true }),
      );
      assert.equal(result.response.status, 200, `${scenario} bypass 应保留上游状态`);
      const detail = await readLatestRequestLinkDetail(origin);
      assert.equal(detail?.attempts?.length, 1, `${scenario} bypass 只能形成一个真实 attempt`);
      assert.equal(
        detail.attempts[0].health_after?.outcome,
        "no_change",
        `${scenario} bypass 不得被 HTTP 200 SSE 终态误记为健康成功`,
      );
    }
    await updateGatewayConfig(origin, {
      endpoints: originalContinuationConfig.endpoints,
    });

    const beforeSseAbort = await readAffinitySnapshot(origin);
    await abortStreamingRequest(origin, "sse-client-abort");
    await waitForCondition(
      () => recordsFor(providerA, "sse-client-abort")[0]?.responseClosed === true,
      "客户端中断后假上游连接未及时关闭",
    );
    const afterSseAbort = await waitForAffinityIdle(origin);
    assert.equal(
      afterSseAbort.snapshot.size,
      beforeSseAbort.snapshot.size,
      "客户端中断的 SSE 不得建立 affinity binding",
    );

    const beforeSseDiscovery = await readAffinitySnapshot(origin);
    const sseDiscovered = await postJson(
      origin,
      "/responses",
      requestBody("sse-discover-success", sseDiscoveredOldId, { stream: true }),
    );
    assert.equal(sseDiscovered.response.status, 200, `SSE discovery 失败: ${sseDiscovered.text}`);
    assert.equal(sseDiscovered.text.includes(sseDiscoveredNewId), true);
    assert.deepEqual(
      attemptsFor(attemptLog, "sse-discover-success").map((record) => record.alias),
      ["provider-a", "provider-b"],
      "SSE state-not-found 只能在零客户端输出时推进下一 distinct scope",
    );
    assertPreviousId(providerA, "sse-discover-success", sseDiscoveredOldId);
    assertPreviousId(providerB, "sse-discover-success", sseDiscoveredOldId);
    const afterSseDiscovery = await readAffinitySnapshot(origin);
    assert.equal(
      afterSseDiscovery.snapshot.size,
      beforeSseDiscovery.snapshot.size + 2,
      "SSE discovery success 应同步绑定 old/new response ID",
    );

    const originalConfig = (await request(`${origin}${statusPath}`)).payload.config;
    await updateGatewayConfig(origin, { intercept_rule_mode: "manual" });
    const strictLargeDiscovery = await postJson(
      origin,
      "/responses",
      requestBody(
        "sse-discovery-after-large-prefix",
        sseLargeDiscoveryOldId,
        { stream: true },
      ),
    );
    assert.equal(strictLargeDiscovery.response.status, 200);
    assert.equal(
      recordsFor(providerB, "sse-discovery-after-large-prefix").length,
      0,
      "strict 模式累计预转发缓冲超过 1 MiB 后必须永久关闭 discovery-next",
    );
    assert.equal(strictLargeDiscovery.text.includes(configuredNotFoundCode), true);

    await updateGatewayConfig(origin, {
      intercept_rule_mode: originalConfig.intercept_rule_mode,
      endpoints: ["/chat/completions"],
    });
    const bypassLargeDiscovery = await postJson(
      origin,
      "/responses",
      requestBody(
        "sse-bypass-discovery-after-large-prefix",
        sseBypassLargeDiscoveryOldId,
        { stream: true },
      ),
    );
    assert.equal(bypassLargeDiscovery.response.status, 200);
    assert.equal(
      recordsFor(providerB, "sse-bypass-discovery-after-large-prefix").length,
      0,
      "bypass SSE 累计预转发缓冲超过 1 MiB 后不得无界读取再 discovery-next",
    );
    assert.equal(bypassLargeDiscovery.text.includes(configuredNotFoundCode), true);
    await updateGatewayConfig(origin, { endpoints: originalConfig.endpoints });

    await updateProviderPool(origin, (pool) => {
      pool.upstream_fetch_concurrency.limit = 1;
      providerById(pool, "provider-a").priority = 1;
      providerById(pool, "provider-b").priority = 2;
      providerById(pool, "provider-c").priority = 3;
      pool.model_routing.provider_rules = [{
        id: "hot-wait-exclusive-a",
        requested_model: "gpt-5.6-sol",
        mode: "exclusive",
        provider_ids: ["provider-a"],
      }];
    });
    const hotReloadHolderBinding = await postJson(
      origin,
      "/responses",
      requestBody("bind-hot-reload-discovery-holder"),
    );
    assert.equal(hotReloadHolderBinding.response.status, 200, hotReloadHolderBinding.text);
    const hotReloadHolderResponseId = hotReloadHolderBinding.payload?.id;
    assert.equal(typeof hotReloadHolderResponseId, "string");
    const hotReloadHolderPromise = request(`${origin}/responses`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(requestBody(
        "hot-reload-discovery-holder",
        hotReloadHolderResponseId,
        { stream: true },
      )),
    });
    await waitForCondition(
      () => {
        heldHotReloadStreamRecord = recordsFor(providerA, "hot-reload-discovery-holder")[0] || null;
        return typeof heldHotReloadStreamRecord?.releaseStream === "function";
      },
      "等待 affinity 热更新 holder SSE 停在 EOF 前超时",
    );

    const hotReloadDiscoveryOldId = "resp-affinity-dispatch-waiting-hot-reload-old";
    const hotReloadDiscoveryPromise = postJson(
      origin,
      "/responses",
      requestBody("dispatch-waiting-hot-credential-discovery", hotReloadDiscoveryOldId),
    );
    await waitForProviderPoolDispatchWaiting(origin);
    await replaceAccountCredential(
      origin,
      "provider-a",
      ["account-a-primary", "account-a-secondary"],
      providerAWaitingReplacementSecret,
      (pool) => {
        pool.model_routing.provider_rules = [{
          id: "hot-wait-fallback-a",
          requested_model: "gpt-5.6-sol",
          mode: "fallback",
          provider_ids: ["provider-a"],
        }];
      },
    );
    heldHotReloadStreamRecord.releaseStream();
    const [hotReloadHolder, hotReloadDiscovery] = await Promise.all([
      hotReloadHolderPromise,
      hotReloadDiscoveryPromise,
    ]);
    assert.equal(hotReloadHolder.response.status, 200, hotReloadHolder.text);
    assert.equal(hotReloadHolder.text.includes(hotReloadHolderStreamId), true);
    assert.equal(
      hotReloadDiscovery.response.status,
      200,
      `runtime_replaced 后 discovery 必须使用新 snapshot: ${hotReloadDiscovery.text}`,
    );
    assert.deepEqual(
      attemptsFor(attemptLog, "dispatch-waiting-hot-credential-discovery").map((record) => record.alias),
      ["provider-a", "provider-b"],
      "等待中的 discovery 必须按新 runtime 重新冻结候选并逐 distinct state scope 探测",
    );
    assertPreviousId(
      providerA,
      "dispatch-waiting-hot-credential-discovery",
      hotReloadDiscoveryOldId,
    );
    assertPreviousId(
      providerB,
      "dispatch-waiting-hot-credential-discovery",
      hotReloadDiscoveryOldId,
    );
    assert.equal(
      recordsFor(providerA, "dispatch-waiting-hot-credential-discovery")[0]?.authorization,
      `Bearer ${providerAWaitingReplacementSecret}`,
      "runtime_replaced 后 provider A attempt 必须使用新 credential",
    );
    assert.equal(recordsFor(providerC, "dispatch-waiting-hot-credential-discovery").length, 0);
    const hotReloadStatus = await request(`${origin}${statusPath}`);
    const hotRuleSamples = (hotReloadStatus.payload?.reasoning_behavior?.recent_samples || [])
      .filter((sample) => sample.provider_rule_id === "hot-wait-fallback-a");
    assert.equal(
      hotRuleSamples.some((sample) =>
        sample.provider_id === "provider-a" && sample.provider_rule_tier === "preferred"),
      true,
      "runtime replacement 后 discovery 的 A attempt 必须使用新 preferred tier",
    );
    assert.equal(
      hotRuleSamples.some((sample) =>
        sample.provider_id === "provider-b" && sample.provider_rule_tier === "fallback"),
      true,
      "A state-not-found 后 B attempt 必须使用新 fallback tier",
    );
    await updateProviderPool(origin, (pool) => {
      pool.upstream_fetch_concurrency.limit = 8;
      pool.model_routing.provider_rules = [];
    });

    const beforeChat = await readAffinitySnapshot(origin);
    const beforeChatCounters = affinityCounters(beforeChat.snapshot);
    const chatOldId = "resp-affinity-chat-ignored";
    const chat = await postJson(origin, "/chat/completions", {
      model: "gpt-5.6-sol",
      messages: [{ role: "user", content: "chat must not access affinity" }],
      previous_response_id: chatOldId,
      metadata: { scenario: "chat-affinity-ignored" },
    });
    assert.equal(chat.response.status, 200, `Chat fixture 失败: ${chat.text}`);
    assertPreviousId(providerA, "chat-affinity-ignored", chatOldId);
    const afterChat = await readAffinitySnapshot(origin);
    assert.deepEqual(
      affinityCounters(afterChat.snapshot),
      beforeChatCounters,
      "Chat Completions 必须零 affinity lookup/bind",
    );

    await updateProviderPool(origin, (pool) => {
      pool.stateful_affinity.enabled = false;
    });
    const beforeDisabled = await readAffinitySnapshot(origin);
    const beforeDisabledCounters = affinityCounters(beforeDisabled.snapshot);
    const disabledOldId = "resp-affinity-disabled-pass-through";
    const disabled = await postJson(
      origin,
      "/responses",
      requestBody("affinity-disabled", disabledOldId),
    );
    assert.equal(disabled.response.status, 200, `affinity disabled passthrough 失败: ${disabled.text}`);
    assertPreviousId(providerA, "affinity-disabled", disabledOldId);
    assert.equal(recordsFor(providerB, "affinity-disabled").length, 0);
    assert.equal(recordsFor(providerC, "affinity-disabled").length, 0);
    const finalAffinity = await readAffinitySnapshot(origin);
    assert.deepEqual(
      affinityCounters(finalAffinity.snapshot),
      beforeDisabledCounters,
      "affinity disabled 必须零 lookup/bind",
    );
    assertAggregateSafe(finalAffinity.snapshot, [
      rootResponseId,
      discoveredOldId,
      discoveredNewId,
      unresolvedId,
      chatOldId,
      disabledOldId,
      sseCompletedEofId,
      sseCompletedDoneId,
      sseHeaderOnlyId,
      sseFailedId,
      sseIncompleteId,
      sseTruncatedId,
      sseClientAbortId,
      sseDiscoveredOldId,
      sseDiscoveredNewId,
      sseLargeDiscoveryOldId,
      sseBypassLargeDiscoveryOldId,
      sseContinuationDiscardedId,
      sseContinuationFinalId,
      nonStreamFailedId,
      nonStreamIncompleteBypassId,
      lifecycleResponseId,
    ]);

    assert.deepEqual(protocolViolations, [], protocolViolations.join("\n"));
    const finalStatusText = JSON.stringify(finalAffinity.status);
    for (const secret of [
      providerASecret1,
      providerASecret2,
      providerAReplacementSecret,
      providerAWaitingReplacementSecret,
      providerBSecret,
      providerCSecret,
      clientSecret,
    ]) {
      assert.equal(finalStatusText.includes(secret), false, "完整 status 不得泄露 provider/client secret");
    }

    console.log(`PASS Responses provider affinity on isolated port ${gatewayPort}`);
  } finally {
    heldStaleStreamRecord?.releaseStream?.();
    heldHotReloadStreamRecord?.releaseStream?.();
    await stopChild(child).catch(() => {});
    await closeServer(providerA.server).catch(() => {});
    await closeServer(providerB.server).catch(() => {});
    await closeServer(providerC.server).catch(() => {});
    await rm(tempRoot, { recursive: true, force: true });
  }
}

async function main() {
  await runSameRuntimeAffinityDiscoveryWaiterCases();
  await runFallbackPreferredMultiScopeDiscoveryCase();
  await run();
}

main().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
