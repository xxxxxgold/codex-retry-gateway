#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { stopGateway as stopManagedGateway } from "../scripts/admin-lib.mjs";

const gatewayRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const gatewayEntry = path.join(gatewayRoot, "gateway.mjs");
const stopGatewayPowerShellPath = path.join(gatewayRoot, "scripts", "stop-gateway.ps1");
const API_PATH = "/__codex_retry_gateway/api/intercept-errors";
const HEALTH_PATH = "/__codex_retry_gateway/health";
const REQUEST_LINKS_PATH = "/__codex_retry_gateway/api/request-links";
const REASONING_BEHAVIOR_PATH = "/__codex_retry_gateway/api/analytics/reasoning";
const SENTINELS = [
  "PROMPT_PRIVATE_SENTINEL",
  "ANSWER_PRIVATE_SENTINEL",
  "AUTHORIZATION_PRIVATE_SENTINEL",
  "COOKIE_PRIVATE_SENTINEL",
  "TURN_METADATA_PRIVATE_SENTINEL",
  "BODY_METADATA_PRIVATE_SENTINEL",
  "UPSTREAM_MESSAGE_PRIVATE_SENTINEL",
  "RESPONSE_BODY_PRIVATE_SENTINEL",
];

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
  if (!port || port === 4610) {
    throw new Error("测试不得使用真实 4610，且必须获得动态端口");
  }
  return port;
}

function startGateway(configPath, logPath, extraEnv = {}) {
  const child = spawn(
    process.execPath,
    [gatewayEntry, "--config", configPath, "--log", logPath],
    {
      cwd: gatewayRoot,
      env: { ...process.env, ...extraEnv },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  let output = "";
  const collect = (chunk) => {
    output = `${output}${chunk}`.slice(-20000);
  };
  child.stdout.on("data", collect);
  child.stderr.on("data", collect);
  child.getOutput = () => output;
  return child;
}

function runProcess(command, args, timeoutMs = 10000) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      cwd: gatewayRoot,
      env: { ...process.env },
      windowsHide: true,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let output = "";
    child.stdout.on("data", (chunk) => {
      output += chunk.toString("utf8");
    });
    child.stderr.on("data", (chunk) => {
      output += chunk.toString("utf8");
    });
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error(`子进程执行超时: ${command}`));
    }, timeoutMs);
    child.once("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.once("exit", (code, signal) => {
      clearTimeout(timer);
      if (code !== 0) {
        reject(new Error(`子进程执行失败: code=${code} signal=${signal}\n${output}`));
        return;
      }
      resolve({ code, signal, output });
    });
  });
}

async function waitForChildExit(child, timeoutMs = 8000) {
  if (!child) {
    return [null, null];
  }
  if (child.exitCode !== null || child.signalCode !== null) {
    return [child.exitCode, child.signalCode];
  }
  let timer = null;
  try {
    return await Promise.race([
      once(child, "exit"),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error("隔离 gateway 未能及时退出")), timeoutMs);
      }),
    ]);
  } finally {
    if (timer) {
      clearTimeout(timer);
    }
  }
}

async function stopGateway(child) {
  if (!child || child.exitCode !== null || child.signalCode !== null) {
    return [child?.exitCode ?? null, child?.signalCode ?? null];
  }
  child.kill();
  try {
    return await waitForChildExit(child);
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

async function fetchJson(url, options = {}, timeoutMs = 8000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url, { ...options, signal: controller.signal });
    const text = await response.text();
    let payload = null;
    try {
      payload = text ? JSON.parse(text) : null;
    } catch {
      payload = null;
    }
    return { response, text, payload };
  } finally {
    clearTimeout(timer);
  }
}

async function waitForHealth(origin, child, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`隔离 gateway 提前退出:\n${child.getOutput()}`);
    }
    try {
      const result = await fetchJson(`${origin}${HEALTH_PATH}`, {}, 1000);
      if (result.response.ok && result.payload?.ok === true) {
        assert(result.payload.process_id === child.pid, "health 命中了错误的测试进程");
        return;
      }
    } catch {
      // 监听尚未就绪时继续轮询。
    }
    await new Promise((resolve) => setTimeout(resolve, 40));
  }
  throw new Error(`等待隔离 gateway health 超时:\n${child.getOutput()}`);
}

async function waitForInterceptSnapshot(origin, predicate, message, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await fetchJson(
      `${origin}${API_PATH}?group_limit=200&per_group_limit=100`,
      {},
      Math.min(1500, Math.max(1, deadline - Date.now())),
    );
    if (result.response.ok && result.payload?.ok === true && predicate(result.payload)) {
      return result.payload;
    }
    await new Promise((resolve) => setTimeout(resolve, 40));
  }
  throw new Error(message);
}

function baseConfig(port, upstreamOrigin) {
  return {
    listen_host: "127.0.0.1",
    listen_port: port,
    upstream_base_url: `${upstreamOrigin}/upstream`,
    endpoints: ["/responses"],
    intercept_rule_mode: "reasoning_tokens",
    reasoning_match_mode: "manual",
    reasoning_equals: [516],
    intercept_streaming: true,
    intercept_non_streaming: true,
    non_stream_status_code: 502,
    guard_retry_attempts: 1,
    capacity_error_action: "retry_then_pass_through",
    http_429_action: "retry_then_pass_through",
    capacity_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    http_429_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    http_4xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    http_5xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    error_message_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    request_body_limit_bytes: 1024 * 1024,
    health_path: HEALTH_PATH,
    log_match: true,
    observability: {
      persistence_mode: "audit",
    },
  };
}

async function writeGatewayFiles(root, port, upstreamOrigin, overrides = {}) {
  const configPath = path.join(root, "config.json");
  const logPath = path.join(root, "gateway.log");
  const config = { ...baseConfig(port, upstreamOrigin), ...overrides };
  await writeFile(configPath, `${JSON.stringify(config, null, 2)}\n`, "utf8");
  return { configPath, logPath, config };
}

function successPayload(reasoningTokens = 0) {
  return {
    id: "response_persistence_fixture",
    model: "gpt-persistence-upstream",
    output: [
      {
        type: "message",
        content: [{ type: "output_text", text: "RESPONSE_BODY_PRIVATE_SENTINEL" }],
      },
    ],
    usage: {
      input_tokens: 12,
      input_tokens_details: { cached_tokens: 2 },
      output_tokens: 5,
      output_tokens_details: { reasoning_tokens: reasoningTokens },
      total_tokens: 17,
    },
  };
}

function policyPayload(kind) {
  if (kind === "capacity") {
    return { error: { code: "server_is_overloaded", message: "Selected model is at capacity. UPSTREAM_MESSAGE_PRIVATE_SENTINEL" } };
  }
  if (kind === "error-message") {
    return { error: { message: "structured error UPSTREAM_MESSAGE_PRIVATE_SENTINEL" } };
  }
  return { error: { message: `${kind} UPSTREAM_MESSAGE_PRIVATE_SENTINEL` } };
}

function largeStreamingCapacityPayload() {
  const message = `STREAM_UPSTREAM_ERROR_PRIVATE_SENTINEL ${'x'.repeat(70 * 1024)}`;
  return [
    'event: response.failed',
    `data: ${JSON.stringify({
      type: 'response.failed',
      response: {
        id: 'stream_persistence_fixture',
        status: 'failed',
        error: { code: 'server_is_overloaded', message },
      },
    })}`,
    '',
    'data: [DONE]',
    '',
  ].join('\n');
}

function mixedStreamingCapacityPayload() {
  return [
    'event: response.output_text.delta',
    `data: ${JSON.stringify({
      type: 'response.output_text.delta',
      delta: 'STREAM_NORMAL_OUTPUT_PRIVATE_SENTINEL',
    })}`,
    '',
    'event: response.failed',
    `data: ${JSON.stringify({
      type: 'response.failed',
      response: {
        id: 'stream_mixed_persistence_fixture',
        status: 'failed',
        error: {
          code: 'server_is_overloaded',
          message: 'STREAM_MIXED_UPSTREAM_ERROR_PRIVATE_SENTINEL',
        },
      },
    })}`,
    '',
    'data: [DONE]',
    '',
  ].join('\n');
}

function createFakeUpstream() {
  const attempts = new Map();
  const server = http.createServer(async (req, res) => {
    const requestUrl = new URL(req.url || "/", "http://fixture");
    const caseName = requestUrl.searchParams.get("case") || "success";
    let body = "";
    for await (const chunk of req) {
      body += chunk.toString("utf8");
    }
    const attemptNumber = (attempts.get(caseName) || 0) + 1;
    attempts.set(caseName, attemptNumber);
    const shouldFailFirst = [
      "recover",
      "body-fallback",
      "capacity",
      "error-message",
      "http503",
      "http418",
      "http500",
    ].includes(caseName) && attemptNumber === 1;
    if (caseName === 'stream-capacity' && attemptNumber === 1) {
      res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' });
      res.end(largeStreamingCapacityPayload());
      return;
    }
    if (caseName === 'stream-mixed-capacity' && attemptNumber === 1) {
      res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' });
      res.end(mixedStreamingCapacityPayload());
      return;
    }
    if (shouldFailFirst) {
      const status =
        caseName === "recover" || caseName === "body-fallback"
          ? 429
          : caseName === "error-message"
            ? 200
          : caseName === "capacity" || caseName === "http503"
            ? 503
            : caseName === "http418"
              ? 418
              : 500;
      res.writeHead(status, { "content-type": "application/json; charset=utf-8" });
      res.end(JSON.stringify(policyPayload(caseName === "http503" ? "upstream_unavailable" : caseName)));
      return;
    }
    if (caseName === "reasoning" || caseName === "unknown-a" || caseName === "unknown-b") {
      res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
      res.end(JSON.stringify(successPayload(516)));
      return;
    }
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify(successPayload(0)));
    void body;
  });
  return { server, attempts };
}

async function sendProxyRequest(origin, options = {}) {
  const caseName = options.caseName || "success";
  const metadata = {
    ...(options.bodyMetadata || {}),
    private_marker: "BODY_METADATA_PRIVATE_SENTINEL",
  };
  const body = JSON.stringify({
    model: "gpt-persistence-client",
    stream: options.stream === true,
    input: "PROMPT_PRIVATE_SENTINEL",
    answer: "ANSWER_PRIVATE_SENTINEL",
    metadata,
  });
  const metadataHeader = options.headerValue === undefined
    ? JSON.stringify({
        session_id: options.sessionId,
        turn_id: options.turnId,
        private_marker: "TURN_METADATA_PRIVATE_SENTINEL",
      })
    : options.headerValue;
  const headers = {
    "content-type": "application/json",
    authorization: "Bearer AUTHORIZATION_PRIVATE_SENTINEL",
    cookie: "COOKIE_PRIVATE_SENTINEL=1",
  };
  if (metadataHeader !== null) {
    headers["x-codex-turn-metadata"] = metadataHeader;
  }
  const requestPath = options.pathname || "/responses";
  const result = await fetchJson(
    `${origin}${requestPath}?case=${encodeURIComponent(caseName)}`,
    { method: "POST", headers, body },
    12000,
  );
  return { ...result, body };
}

async function writeInterceptErrorSnapshot(root, records, updatedAt = new Date().toISOString()) {
  await writeFile(
    path.join(root, "intercept-errors.json"),
    `${JSON.stringify({
      schema_version: 1,
      updated_at: updatedAt,
      retention_days: 7,
      max_records: 2000,
      records,
    }, null, 2)}\n`,
    "utf8",
  );
}

function buildFixtureRecord(index, occurredAt) {
  const id = `fixture-attempt-${String(index).padStart(4, "0")}`;
  return {
    record_id: id,
    occurred_at: occurredAt,
    session_id: `fixture-session-${index}`,
    turn_id: `fixture-turn-${index}`,
    gateway_request_id: `fixture-gateway-${index}`,
    attempt_id: id,
    attempt_number: 1,
    request_link_seq: index,
    model: "gpt-fixture",
    request_kind: "normal",
    classification: "gateway_intercept",
    matched_current_rule: true,
    policy_trigger: null,
    policy_action: null,
    retry_trigger: null,
    retry_delay_ms: null,
    timeout_phase: null,
    upstream_http_status: 502,
    client_http_status: 502,
    attempt_final_action: "blocked",
    reasoning_tokens: 516,
    failure_summary: { type: "codex_retry_gateway", code: "reasoning_guard_triggered" },
    request_outcome: "failed",
    request_completed_at: occurredAt,
    request_final_action: "blocked",
    request_client_http_status: 502,
  };
}

async function writeFixture(root) {
  const now = Date.now();
  const records = [
    buildFixtureRecord(0, new Date(now - 8 * 24 * 60 * 60 * 1000).toISOString()),
  ];
  for (let index = 1; index <= 2001; index += 1) {
    records.push(buildFixtureRecord(index, new Date(now - 3 * 24 * 60 * 60 * 1000 + index * 1000).toISOString()));
  }
  await writeInterceptErrorSnapshot(root, records, new Date(now).toISOString());
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-intercept-errors-"));
  const { server: upstream, attempts } = createFakeUpstream();
  let gateway = null;
  let passed = false;
  try {
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const upstreamAddress = upstream.address();
    const upstreamPort = upstreamAddress && typeof upstreamAddress === "object" ? upstreamAddress.port : null;
    assert(upstreamPort, "假上游未获得动态端口");
    const upstreamOrigin = `http://127.0.0.1:${upstreamPort}`;

    const mainRoot = path.join(tempRoot, "main");
    await mkdir(mainRoot, { recursive: true });
    let mainPort = await getFreePort();
    let files = await writeGatewayFiles(mainRoot, mainPort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    let origin = `http://127.0.0.1:${mainPort}`;
    await waitForHealth(origin, gateway);

    const methodError = await fetchJson(`${origin}${API_PATH}`, { method: "POST", body: "{}" });
    assert(methodError.response.status === 405, "拦截报错 API 非 GET 应返回 405");
    assert(methodError.response.headers.get("allow") === "GET", "拦截报错 API 405 应声明 Allow: GET");

    const defaultLimits = await fetchJson(
      `${origin}${API_PATH}?group_limit=invalid&per_group_limit=invalid`,
    );
    assert(defaultLimits.response.status === 200 && defaultLimits.payload?.ok === true, "非法查询上限应回退默认值");
    assert(
      defaultLimits.payload.group_limit === 100 && defaultLimits.payload.per_group_limit === 50,
      "非法查询上限应分别回退到 100 组和每组 50 条",
    );
    assert(
      defaultLimits.response.headers.get("cache-control")?.includes("no-store"),
      "拦截报错 API 应禁止缓存运行态快照，实际为 " +
        String(defaultLimits.response.headers.get("cache-control")),
    );
    const clampedLimits = await fetchJson(
      `${origin}${API_PATH}?group_limit=999&per_group_limit=999`,
    );
    assert(
      clampedLimits.payload?.group_limit === 200 && clampedLimits.payload?.per_group_limit === 100,
      "查询上限应分别 clamp 到 200 组和每组 100 条",
    );

    const sharedSession = "session-shared-persistence";
    const sharedTurn = (number) => `turn-shared-${number}`;
    for (const [caseName, turn] of [
      ["recover", sharedTurn(1)],
      ["reasoning", sharedTurn(2)],
      ["http503", sharedTurn(3)],
    ]) {
      const result = await sendProxyRequest(origin, {
        caseName,
        sessionId: sharedSession,
        turnId: turn,
      });
      const expectedStatus = caseName === "reasoning" ? 502 : 200;
      assert(result.response.status === expectedStatus, `${caseName} 请求状态不符合预期`);
    }
    for (const caseName of ["capacity", "http418", "http500", "error-message"]) {
      const result = await sendProxyRequest(origin, {
        caseName,
        sessionId: "session-other-persistence",
        turnId: `turn-other-${caseName}`,
      });
      assert(result.response.status === 200, `${caseName} 恢复请求应返回 200`);
    }
    const streamingCapacity = await sendProxyRequest(origin, {
      caseName: 'stream-capacity',
      sessionId: 'session-stream-persistence',
      turnId: 'turn-stream-persistence',
      stream: true,
    });
    assert(streamingCapacity.response.status === 200, '流式 Capacity 错误重试后应恢复成功');
    const mixedStreamingCapacity = await sendProxyRequest(origin, {
      caseName: 'stream-mixed-capacity',
      sessionId: 'session-stream-mixed-persistence',
      turnId: 'turn-stream-mixed-persistence',
      stream: true,
    });
    assert(mixedStreamingCapacity.response.status === 200, '混合流式 Capacity 错误重试后应恢复成功');

    const bodyFallback = await sendProxyRequest(origin, {
      caseName: "body-fallback",
      sessionId: "header-session-too-long",
      turnId: "header-turn-body-fallback",
      headerValue: JSON.stringify({
        session_id: "x".repeat(257),
        turn_id: "header-turn-body-fallback",
      }),
      bodyMetadata: {
        session_id: "session-body-fallback",
        turn_id: "turn-body-fallback",
      },
    });
    assert(bodyFallback.response.status === 200, "body metadata fallback 请求应恢复成功");

    for (const caseName of ["unknown-a", "unknown-b"]) {
      const result = await sendProxyRequest(origin, {
        caseName,
        headerValue: "{invalid-json",
        bodyMetadata: {
          session_id: "bad-control-\u0001-session",
          turn_id: `unknown-turn-${caseName}`,
        },
      });
      assert(result.response.status === 502, `${caseName} 未知 session 请求应最终 502`);
    }
    const bypass = await sendProxyRequest(origin, {
      caseName: "bypass",
      sessionId: "session-bypass",
      turnId: "turn-bypass",
      pathname: "/outside-endpoint",
    });
    assert(bypass.response.status === 200, "endpoint 外旁路请求应保持成功");

    const snapshot = await waitForInterceptSnapshot(
      origin,
      (payload) => payload.total_records === 15 && payload.persistence_status === "ready" && payload.pending_write === false,
      "拦截报错未在限定时间内完成持久化",
    );
    assert(snapshot.retention_days === 7 && snapshot.max_records === 2000, "API 应返回保留期和全局上限");
    assert(snapshot.total_groups === 7, "同 session 应聚合为七个会话组");
    assert(snapshot.returned_groups === 7 && snapshot.omitted_groups === 0, "有界查询应返回所有小规模组");
    const groups = snapshot.groups;
    for (let index = 1; index < groups.length; index += 1) {
      assert(
        `${groups[index - 1].latest_at}` >= `${groups[index].latest_at}`,
        "会话组应按最近错误时间倒序",
      );
    }
    const boundedSnapshot = await fetchJson(
      `${origin}${API_PATH}?group_limit=2&per_group_limit=1`,
    );
    assert(
      boundedSnapshot.payload?.total_groups === 7 &&
        boundedSnapshot.payload?.returned_groups === 2 &&
        boundedSnapshot.payload?.omitted_groups === 5,
      "有界查询应保留总组数并报告未返回组数",
    );
    assert(
      boundedSnapshot.payload.groups.every(
        (group) => group.returned_errors === 1 && group.omitted_errors === group.total_errors - 1,
      ),
      "每组上限应保留总错误数并报告未返回记录数",
    );
    const sharedGroup = groups.find((group) => group.session_id === sharedSession);
    const otherGroup = groups.find((group) => group.session_id === "session-other-persistence");
    const fallbackGroup = groups.find((group) => group.session_id === "session-body-fallback");
    const streamGroup = groups.find((group) => group.session_id === 'session-stream-persistence');
    const mixedStreamGroup = groups.find((group) => group.session_id === 'session-stream-mixed-persistence');
    assert(sharedGroup?.total_errors === 4, "同 session 的 429、reasoning 和 503 错误应合并");
    assert(otherGroup?.total_errors === 4, "不同 session 的策略错误应在另一组");
    assert(fallbackGroup?.total_errors === 1, "非法/超长 header 应回退到 body session");
    const streamingErrorContent = streamGroup?.records?.[0]?.upstream_error_content;
    assert(
      streamGroup?.total_errors === 1 && streamGroup.records?.[0]?.request_outcome === 'recovered',
      '流式策略错误在重试成功后仍应保存为已恢复记录',
    );
    assert(
      streamingErrorContent?.text?.includes('STREAM_UPSTREAM_ERROR_PRIVATE_SENTINEL') &&
        streamingErrorContent.captured_bytes <= 64 * 1024 &&
        streamingErrorContent.byte_length <= 80 * 1024 &&
        streamingErrorContent.truncated === true &&
        streamingErrorContent.complete === true,
      '流式上游错误内容应仅保存触发策略的事件',
    );
    const mixedStreamingErrorContent = mixedStreamGroup?.records?.[0]?.upstream_error_content;
    assert(
      mixedStreamGroup?.total_errors === 1 &&
        mixedStreamingErrorContent?.text?.includes('STREAM_MIXED_UPSTREAM_ERROR_PRIVATE_SENTINEL') &&
        !mixedStreamingErrorContent?.text?.includes('STREAM_NORMAL_OUTPUT_PRIVATE_SENTINEL'),
      '混合流式错误预览不得保存前面的正常输出内容',
    );
    assert(
      groups.filter((group) => String(group.group_key || "").startsWith("gateway_request:")).length === 2,
      "缺失 session 的不同外层请求不得互相合并",
    );
    const unknownGroups = groups.filter((group) => String(group.group_key || "").startsWith("gateway_request:"));
    assert(unknownGroups.every((group) => group.total_errors === 2), "同一未知外层请求的两个 blocked attempt 应同组");
    const classifications = new Set(groups.flatMap((group) => group.records.map((record) => record.classification)));
    for (const expected of ["http_429", "reasoning_tokens", "upstream_unavailable", "capacity", "http_4xx", "http_5xx", "error_message"]) {
      assert(classifications.has(expected), `错误分类 ${expected} 应保留在结构化记录中`);
    }
    assert(
      sharedGroup.records.some((record) => record.request_outcome === "recovered") &&
        sharedGroup.records.filter((record) => record.request_outcome === "failed").length === 2,
      "中间 blocked attempt 应在最终成功/失败后分别标记 recovered 或 failed",
    );
    for (const group of groups) {
      for (let index = 1; index < group.records.length; index += 1) {
        assert(
          `${group.records[index - 1].occurred_at}` >= `${group.records[index].occurred_at}`,
          "组内错误应按时间倒序",
        );
      }
    }
    const recordKeys = new Set([
      "record_id", "occurred_at", "session_id", "turn_id", "gateway_request_id", "attempt_id",
      "attempt_number", "request_link_seq", "model", "request_kind", "classification",
      "matched_current_rule", "policy_trigger", "policy_action", "retry_trigger", "retry_delay_ms",
      "timeout_phase", "upstream_http_status", "client_http_status", "attempt_final_action",
      "reasoning_tokens", "failure_summary", "upstream_error_content", "request_outcome", "request_completed_at",
      "request_final_action", "request_client_http_status",
    ]);
    for (const group of groups) {
      for (const record of group.records) {
        assert(Object.keys(record).every((key) => recordKeys.has(key)), "持久化记录只能包含白名单字段");
        assert(!("message" in (record.failure_summary || {})), "failure_summary 不得包含上游 message");
      }
    }
    const upstreamErrorRecords = groups
      .flatMap((group) => group.records)
      .filter((record) => record?.upstream_error_content?.text);
    assert(upstreamErrorRecords.length >= 1, "真实上游拦截错误应保留受限返回内容预览");
    assert(
      upstreamErrorRecords.some((record) =>
        record.upstream_error_content?.text?.includes("UPSTREAM_MESSAGE_PRIVATE_SENTINEL"),
      ),
      "错误详情应可查看对应上游返回内容",
    );
    for (const record of upstreamErrorRecords) {
      assert(
        /application\/json|text\/event-stream/.test(
          record.upstream_error_content?.content_type || "",
        ) &&
          record.upstream_error_content?.complete === true &&
          record.upstream_error_content?.redacted === false,
        "上游错误内容预览应保留类型、完整性和未脱敏边界",
      );
    }

    const requestLinks = await fetchJson(`${origin}${REQUEST_LINKS_PATH}?limit=100`);
    const fallbackLink = requestLinks.payload?.entries?.find((entry) => entry.session_id === "session-body-fallback");
    assert(fallbackLink?.turn_id === "header-turn-body-fallback", "request-link 摘要应按字段保留 header 优先的 turn");
    const reasoningBehavior = await fetchJson(`${origin}${REASONING_BEHAVIOR_PATH}`);
    assert(
      reasoningBehavior.response.ok &&
        Array.isArray(reasoningBehavior.payload?.recent_samples) &&
        reasoningBehavior.payload.recent_samples.every((sample) => !sample?.upstream_error_content),
      "analytics API recent_samples 不得返回上游错误正文预览字段",
    );
    const persistenceFile = path.join(mainRoot, "intercept-errors.json");
    const persistedText = await readFile(persistenceFile, "utf8");
    const allMainText = `${JSON.stringify(snapshot)}\n${persistedText}`;
    for (const sentinel of SENTINELS.filter((value) => value !== "UPSTREAM_MESSAGE_PRIVATE_SENTINEL")) {
      assert(!allMainText.includes(sentinel), `持久化 API/文件不得泄露 sentinel: ${sentinel}`);
    }
    const analyticsRoot = path.join(mainRoot, "analytics");
    const analyticsFiles = await readdir(analyticsRoot).catch(() => []);
    const analyticsSnapshots = await Promise.all(
      analyticsFiles
        .filter((fileName) => /^reasoning-behavior-.*\.json$/.test(fileName))
        .map(async (fileName) => JSON.parse(await readFile(path.join(analyticsRoot, fileName), "utf8"))),
    );
    assert(
      analyticsSnapshots.every((snapshot) =>
        (Array.isArray(snapshot?.samples) ? snapshot.samples : []).every(
          (sample) => !sample?.upstream_error_content,
        ),
      ),
      "analytics 样本不得保存上游错误正文预览字段",
    );

    await stopGateway(gateway);
    gateway = null;
    mainPort = await getFreePort();
    files = await writeGatewayFiles(mainRoot, mainPort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    origin = `http://127.0.0.1:${mainPort}`;
    await waitForHealth(origin, gateway);
    const afterRestart = await waitForInterceptSnapshot(
      origin,
      (payload) => payload.total_records === 15 && payload.pending_write === false,
      "gateway 重启后未能读取拦截错误快照",
    );
    assert(afterRestart.total_groups === 7, "重启后 session 聚合组数应保持不变");
    await stopGateway(gateway);
    gateway = null;

    const retentionRoot = path.join(tempRoot, "retention");
    await mkdir(retentionRoot, { recursive: true });
    await writeFixture(retentionRoot);
    const retentionPort = await getFreePort();
    files = await writeGatewayFiles(retentionRoot, retentionPort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    origin = `http://127.0.0.1:${retentionPort}`;
    await waitForHealth(origin, gateway);
    const retentionStartup = await waitForInterceptSnapshot(
      origin,
      (payload) => payload.total_records === 2000 && payload.pending_write === false,
      "启动时未按 7 天/2000 条清理错误快照",
    );
    assert(retentionStartup.pruned_records >= 2, "启动载入应报告过期和超限裁剪数量");
    const retentionRequest = await sendProxyRequest(origin, {
      caseName: "reasoning",
      sessionId: "retention-new-session",
      turnId: "retention-new-turn",
    });
    assert(retentionRequest.response.status === 502, "新增 retention 错误请求应保持原始 502 语义");
    const retentionAfterWrite = await waitForInterceptSnapshot(
      origin,
      (payload) => payload.total_records === 2000 && payload.pending_write === false && payload.returned_groups <= 200,
      "新增错误后未按全局上限清理并发布快照",
    );
    assert(retentionAfterWrite.pruned_records >= 4, "新增记录时也应执行过期/超限清理");
    const retentionFile = JSON.parse(await readFile(path.join(retentionRoot, "intercept-errors.json"), "utf8"));
    assert(retentionFile.records.length === 2000, "持久化文件不得超过 2000 条");
    assert(!retentionFile.records.some((record) => record.record_id === "fixture-attempt-0000"), "过期记录应从文件中删除");
    await stopGateway(gateway);
    gateway = null;

    const rollingRetentionRoot = path.join(tempRoot, "rolling-retention");
    await mkdir(rollingRetentionRoot, { recursive: true });
    const rollingExpiresAt = Date.now() + 5000;
    const rollingOccurredAt = new Date(
      rollingExpiresAt - 7 * 24 * 60 * 60 * 1000,
    ).toISOString();
    await writeInterceptErrorSnapshot(
      rollingRetentionRoot,
      [buildFixtureRecord(8000, rollingOccurredAt)],
    );
    const rollingRetentionPort = await getFreePort();
    files = await writeGatewayFiles(rollingRetentionRoot, rollingRetentionPort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    origin = `http://127.0.0.1:${rollingRetentionPort}`;
    await waitForHealth(origin, gateway);
    const rollingBeforeExpiry = await fetchJson(`${origin}${API_PATH}`);
    assert(rollingBeforeExpiry.payload?.total_records === 1, "跨期记录在 7 天边界前应仍可读取");
    await new Promise((resolve) => {
      setTimeout(resolve, Math.max(1, rollingExpiresAt - Date.now() + 250));
    });
    const rollingAfterExpiry = await fetchJson(`${origin}${API_PATH}`);
    assert(
      rollingAfterExpiry.payload?.total_records === 0,
      "无新增错误时，API 查询也必须删除刚跨过 7 天边界的记录",
    );
    await waitForInterceptSnapshot(
      origin,
      (payload) => payload.total_records === 0 && payload.pending_write === false,
      "滚动过期记录未能从持久化快照清理",
    );
    const rollingFile = JSON.parse(
      await readFile(path.join(rollingRetentionRoot, "intercept-errors.json"), "utf8"),
    );
    assert(rollingFile.records.length === 0, "滚动过期记录不得继续保留在文件中");
    await stopGateway(gateway);
    gateway = null;

    const futureRoot = path.join(tempRoot, "future-records");
    await mkdir(futureRoot, { recursive: true });
    const futureNow = Date.now();
    const futureBase = futureNow + 30 * 24 * 60 * 60 * 1000;
    const futureRecords = Array.from({ length: 2000 }, (_, index) =>
      buildFixtureRecord(10000 + index, new Date(futureBase + index * 1000).toISOString()),
    );
    const currentRecord = buildFixtureRecord(9000, new Date(futureNow).toISOString());
    const toleratedFutureRecord = buildFixtureRecord(
      9001,
      new Date(futureNow + 4 * 60 * 1000).toISOString(),
    );
    const excessiveFutureRecord = buildFixtureRecord(
      9002,
      new Date(futureNow + 6 * 60 * 1000).toISOString(),
    );
    await writeInterceptErrorSnapshot(futureRoot, [
      ...futureRecords,
      currentRecord,
      toleratedFutureRecord,
      excessiveFutureRecord,
    ]);
    const futurePort = await getFreePort();
    files = await writeGatewayFiles(futureRoot, futurePort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    origin = `http://127.0.0.1:${futurePort}`;
    await waitForHealth(origin, gateway);
    const futureSnapshot = await waitForInterceptSnapshot(
      origin,
      (payload) => payload.total_records === 2 && payload.pending_write === false,
      "未来时间记录应被清理且不得挤掉当前真实错误",
    );
    const retainedFutureRecordIds = new Set(
      futureSnapshot.groups.flatMap((group) => group.records).map((record) => record.record_id),
    );
    assert(
      retainedFutureRecordIds.has(currentRecord.record_id) &&
        retainedFutureRecordIds.has(toleratedFutureRecord.record_id) &&
        !retainedFutureRecordIds.has(excessiveFutureRecord.record_id),
      "未来 5 分钟容差内记录应保留，超出容差的记录应清理",
    );
    await stopGateway(gateway);
    gateway = null;

    const excessiveRecordsRoot = path.join(tempRoot, "excessive-records");
    await mkdir(excessiveRecordsRoot, { recursive: true });
    await writeInterceptErrorSnapshot(
      excessiveRecordsRoot,
      Array.from({ length: 4001 }, () => ({})),
    );
    const excessiveRecordsPort = await getFreePort();
    files = await writeGatewayFiles(excessiveRecordsRoot, excessiveRecordsPort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    origin = `http://127.0.0.1:${excessiveRecordsPort}`;
    await waitForHealth(origin, gateway);
    const excessiveRecordsSnapshot = await fetchJson(`${origin}${API_PATH}`);
    assert(
      excessiveRecordsSnapshot.payload?.total_records === 0 &&
        excessiveRecordsSnapshot.payload?.persistence_status === "degraded",
      "原始记录数超出载入上限时应以空 degraded store 启动",
    );
    assert(
      gateway.getOutput().includes("phase=schema code=record_limit_exceeded"),
      "原始记录数超限应写入不含正文的稳定告警",
    );
    await stopGateway(gateway);
    gateway = null;

    const oversizedRoot = path.join(tempRoot, "oversized-file");
    await mkdir(oversizedRoot, { recursive: true });
    const oversizedSnapshotPrefix = JSON.stringify({
      schema_version: 1,
      updated_at: new Date().toISOString(),
      retention_days: 7,
      max_records: 2000,
      records: [],
    });
    const oversizedSnapshotBytes = 16 * 1024 * 1024 + 1;
    await writeFile(
      path.join(oversizedRoot, "intercept-errors.json"),
      `${oversizedSnapshotPrefix}${" ".repeat(
        oversizedSnapshotBytes - Buffer.byteLength(oversizedSnapshotPrefix),
      )}`,
      "utf8",
    );
    const oversizedPort = await getFreePort();
    files = await writeGatewayFiles(oversizedRoot, oversizedPort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    origin = `http://127.0.0.1:${oversizedPort}`;
    await waitForHealth(origin, gateway);
    const oversizedSnapshot = await fetchJson(`${origin}${API_PATH}`);
    assert(
      oversizedSnapshot.payload?.total_records === 0 &&
        oversizedSnapshot.payload?.persistence_status === "degraded",
      "超大快照应在完整读取和解析前降级为空 store",
    );
    assert(
      gateway.getOutput().includes("phase=read code=file_too_large"),
      "超大快照应写入不含路径和正文的稳定告警",
    );
    await stopGateway(gateway);
    gateway = null;

    const managedStopRoot = path.join(tempRoot, "managed-stop");
    const managedConfigRoot = path.join(managedStopRoot, "config");
    await mkdir(managedConfigRoot, { recursive: true });
    const managedStopPort = await getFreePort();
    files = await writeGatewayFiles(managedConfigRoot, managedStopPort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath, {
      CODEX_RETRY_GATEWAY_TEST_INTERCEPT_WRITE_DELAY_MS: "1000",
    });
    origin = `http://127.0.0.1:${managedStopPort}`;
    await waitForHealth(origin, gateway);
    await writeFile(path.join(managedStopRoot, "gateway.pid"), `${gateway.pid}\n`, "utf8");
    const managedStopRequest = await sendProxyRequest(origin, {
      caseName: "reasoning",
      sessionId: "managed-stop-session",
      turnId: "managed-stop-turn",
    });
    assert(managedStopRequest.response.status === 502, "正常停止夹具应先产生真实拦截记录");
    const managedStopStartedAt = Date.now();
    await stopManagedGateway({
      stateRoot: managedStopRoot,
      quiet: true,
      gatewayConfig: files.config,
    });
    const managedStopElapsedMs = Date.now() - managedStopStartedAt;
    await waitForChildExit(gateway);
    gateway = null;
    assert(
      managedStopElapsedMs >= 800,
      "正常停止应在终止进程前等待拦截错误 pending_write 清空",
    );
    const managedStopFile = JSON.parse(
      await readFile(path.join(managedStopRoot, "intercept-errors.json"), "utf8"),
    );
    assert(
      managedStopFile.records.some((record) => record.session_id === "managed-stop-session"),
      "正常停止后最后一轮拦截记录必须已写入正式快照",
    );

    if (process.platform === "win32") {
      const powershellStopRoot = path.join(tempRoot, "powershell-stop");
      const powershellConfigRoot = path.join(powershellStopRoot, "config");
      await mkdir(powershellConfigRoot, { recursive: true });
      const powershellStopPort = await getFreePort();
      files = await writeGatewayFiles(powershellConfigRoot, powershellStopPort, upstreamOrigin);
      gateway = startGateway(files.configPath, files.logPath, {
        CODEX_RETRY_GATEWAY_TEST_INTERCEPT_WRITE_DELAY_MS: "1000",
      });
      origin = `http://127.0.0.1:${powershellStopPort}`;
      await waitForHealth(origin, gateway);
      await writeFile(path.join(powershellStopRoot, "gateway.pid"), `${gateway.pid}\n`, "utf8");
      const powershellStopRequest = await sendProxyRequest(origin, {
        caseName: "reasoning",
        sessionId: "powershell-stop-session",
        turnId: "powershell-stop-turn",
      });
      assert(
        powershellStopRequest.response.status === 502,
        "PowerShell 正常停止夹具应先产生真实拦截记录",
      );
      const powershellStopStartedAt = Date.now();
      const powershellExe = path.join(
        process.env.SystemRoot || "C:\\Windows",
        "System32",
        "WindowsPowerShell",
        "v1.0",
        "powershell.exe",
      );
      await runProcess(
        powershellExe,
        [
          "-NoLogo",
          "-NoProfile",
          "-ExecutionPolicy",
          "Bypass",
          "-File",
          stopGatewayPowerShellPath,
          "-StateRoot",
          powershellStopRoot,
          "-Quiet",
        ],
        10000,
      );
      const powershellStopElapsedMs = Date.now() - powershellStopStartedAt;
      await waitForChildExit(gateway);
      gateway = null;
      assert(
        powershellStopElapsedMs >= 800,
        "PowerShell 正常停止应在强制终止前等待 pending_write 清空",
      );
      const powershellStopFile = JSON.parse(
        await readFile(path.join(powershellStopRoot, "intercept-errors.json"), "utf8"),
      );
      assert(
        powershellStopFile.records.some(
          (record) => record.session_id === "powershell-stop-session",
        ),
        "PowerShell 正常停止后最后一轮拦截记录必须已写入正式快照",
      );
    }

    const degradedRoot = path.join(tempRoot, "degraded");
    await mkdir(degradedRoot, { recursive: true });
    await writeFile(path.join(degradedRoot, "intercept-errors.json"), JSON.stringify({ schema_version: 99, records: [] }), "utf8");
    let degradedPort = await getFreePort();
    files = await writeGatewayFiles(degradedRoot, degradedPort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    origin = `http://127.0.0.1:${degradedPort}`;
    await waitForHealth(origin, gateway);
    const unknownSchema = await waitForInterceptSnapshot(
      origin,
      (payload) => payload.total_records === 0 && payload.persistence_status === "degraded",
      "不支持的 schema 应降级为空 store 且保持 health",
    );
    assert(unknownSchema.pending_write === false, "未新增记录时 degraded store 不应伪造 pending 写入");
    await stopGateway(gateway);
    gateway = null;
    await writeFile(path.join(degradedRoot, "intercept-errors.json"), "{broken", "utf8");
    degradedPort = await getFreePort();
    files = await writeGatewayFiles(degradedRoot, degradedPort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    origin = `http://127.0.0.1:${degradedPort}`;
    await waitForHealth(origin, gateway);
    const corrupt = await waitForInterceptSnapshot(
      origin,
      (payload) => payload.total_records === 0 && payload.persistence_status === "degraded",
      "损坏的 JSON 快照应降级为空 store 且保持 health",
    );
    assert(corrupt.total_groups === 0, "损坏快照不得伪造聚合组");
    await stopGateway(gateway);
    gateway = null;

    const ioFailureRoot = path.join(tempRoot, "io-failure");
    await mkdir(ioFailureRoot, { recursive: true });
    const ioFailurePath = path.join(ioFailureRoot, "intercept-errors.json");
    await mkdir(ioFailurePath);
    const ioFailurePort = await getFreePort();
    files = await writeGatewayFiles(ioFailureRoot, ioFailurePort, upstreamOrigin);
    gateway = startGateway(files.configPath, files.logPath);
    origin = `http://127.0.0.1:${ioFailurePort}`;
    await waitForHealth(origin, gateway);
    const ioRequest = await sendProxyRequest(origin, {
      caseName: "reasoning",
      sessionId: "io-failure-session",
      turnId: "io-failure-turn",
    });
    assert(ioRequest.response.status === 502, "持久化 I/O 故障不得改变原请求 HTTP 语义");
    const ioSnapshot = await waitForInterceptSnapshot(
      origin,
      (payload) => payload.total_records === 2 && payload.persistence_status === "degraded" && payload.pending_write === true,
      "持久化 I/O 故障应进入 degraded 并保留内存记录",
    );
    assert(ioSnapshot.groups[0]?.session_id === "io-failure-session", "I/O 故障时 API 仍应提供内存聚合");
    const ioStatus = await fetchJson(`${origin}${HEALTH_PATH}`);
    assert(ioStatus.response.ok && ioStatus.payload?.ok === true, "持久化 I/O 故障不得终止 gateway");
    let ioLogText = "";
    const ioLogDeadline = Date.now() + 3000;
    while (Date.now() < ioLogDeadline) {
      ioLogText = await readFile(files.logPath, "utf8").catch(() => "");
      if (ioLogText.includes("[intercept-error-store]")) {
        break;
      }
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert(ioLogText.includes("[intercept-error-store]"), "持久化故障应产生可识别内部警告");
    for (const sentinel of SENTINELS) {
      assert(!ioLogText.includes(sentinel), `持久化警告不得泄露 sentinel: ${sentinel}`);
    }
    await stopGateway(gateway);
    gateway = null;
    passed = true;
  } catch (error) {
    if (gateway) {
      error.message = `${error.message}\n隔离 gateway 输出:\n${gateway.getOutput()}`;
    }
    throw error;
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
  if (passed) {
    process.stdout.write("PASS request error persistence on isolated dynamic ports\n");
  }
}

run().catch((error) => {
  process.stderr.write(`${error?.stack || error}\n`);
  process.exitCode = 1;
});
