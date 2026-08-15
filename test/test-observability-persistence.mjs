#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, mkdir, readdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const gatewayEntry = path.join(root, "gateway.mjs");
const healthPath = "/__codex_retry_gateway/health";
const statusPath = "/__codex_retry_gateway/api/status";
const configApiPath = "/__codex_retry_gateway/api/config";
const analyticsPath = "/__codex_retry_gateway/api/analytics/reasoning";
const interceptPath = "/__codex_retry_gateway/api/intercept-errors";
const requestLinksPath = "/__codex_retry_gateway/api/request-links";

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

async function freePort() {
  const server = net.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  const port = address?.port;
  server.close();
  await once(server, "close");
  assert(port && port !== 4610, "测试不得使用 4610");
  return port;
}

async function requestJson(url, options = {}) {
  const response = await fetch(url, options);
  const text = await response.text();
  let payload = null;
  try { payload = text ? JSON.parse(text) : null; } catch { /* keep raw text */ }
  return { response, text, payload };
}

async function waitHealth(origin, child) {
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) throw new Error(`gateway 提前退出: ${child.output()}`);
    try {
      const result = await requestJson(`${origin}${healthPath}`);
      if (result.response.ok && result.payload?.process_id === child.pid) return;
    } catch { /* startup race */ }
    await new Promise((resolve) => setTimeout(resolve, 40));
  }
  throw new Error(`gateway health 超时: ${child.output()}`);
}

async function stopChild(child, signal = "SIGTERM") {
  if (!child || child.exitCode !== null) return;
  child.kill(signal);
  await Promise.race([
    once(child, "exit"),
    new Promise((_, reject) => setTimeout(() => reject(new Error("gateway 未退出")), 8000)),
  ]);
}

async function waitChildExit(child, timeoutMs = 8000) {
  if (!child || child.exitCode !== null) return;
  await Promise.race([
    once(child, "exit"),
    new Promise((_, reject) => setTimeout(() => reject(new Error("gateway 未按预期退出")), timeoutMs)),
  ]);
}

async function fileSizeOrZero(filePath) {
  try {
    return (await stat(filePath)).size;
  } catch (error) {
    if (error?.code === "ENOENT") return 0;
    throw error;
  }
}

function isAnalyticsSnapshotFile(name) {
  return /^reasoning-behavior-\d{4}-\d{2}-\d{2}\.json$/.test(name);
}

async function waitForAnalyticsFile(analyticsRoot, timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const names = await readdir(analyticsRoot);
      const fileName = names.find(isAnalyticsSnapshotFile);
      if (fileName) {
        return path.join(analyticsRoot, fileName);
      }
    } catch (error) {
      if (error?.code !== "ENOENT") {
        throw error;
      }
    }
    await wait(25);
  }
  throw new Error("等待 analytics 日文件超时");
}

async function waitForInterceptErrorSessions(snapshotPath, sessionIds, timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const payload = JSON.parse(await readFile(snapshotPath, "utf8"));
      const foundSessionIds = new Set(
        Array.isArray(payload?.records) ? payload.records.map((record) => record.session_id) : [],
      );
      if (sessionIds.every((sessionId) => foundSessionIds.has(sessionId))) {
        return payload;
      }
    } catch (error) {
      if (error?.code !== "ENOENT" && !(error instanceof SyntaxError)) {
        throw error;
      }
    }
    await wait(25);
  }
  throw new Error(`切换 audit 后未保留全部拦截错误记录: ${sessionIds.join(",")}`);
}

function wait(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function waitForRequestLink(origin, predicate, message, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await requestJson(`${origin}${requestLinksPath}?limit=100`);
    const entry = result.response.ok && result.payload?.ok === true
      ? result.payload.entries?.find(predicate)
      : null;
    if (entry) {
      return entry;
    }
    await wait(25);
  }
  throw new Error(message);
}

async function waitForShutdownDrain(origin, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const result = await requestJson(`${origin}${healthPath}`);
      if (
        result.response.status === 503 &&
        result.payload?.error?.code === "gateway_shutting_down"
      ) {
        return;
      }
    } catch {
      // Restore 的异步关闭尚未开始时仍会正常返回 health。
    }
    await wait(25);
  }
  throw new Error("恢复后未观察到 gateway_shutting_down drain 状态");
}

function startGateway(configPath, logPath, extraEnv = {}) {
  const child = spawn(process.execPath, [gatewayEntry, "--config", configPath, "--log", logPath], {
    cwd: root,
    env: { ...process.env, ...extraEnv },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout.on("data", (chunk) => { output += chunk.toString(); });
  child.stderr.on("data", (chunk) => { output += chunk.toString(); });
  child.output = () => output;
  return child;
}

function createUpstream() {
  return http.createServer(async (req, res) => {
    for await (const _chunk of req) { /* consume body */ }
    const url = new URL(req.url || "/", "http://fixture");
    if (url.searchParams.get("kind") === "large-capacity") {
      res.writeHead(503, { "content-type": "application/json; charset=utf-8" });
      res.end(JSON.stringify({
        error: {
          code: "server_is_overloaded",
          message: `large capacity fixture ${"x".repeat(64 * 1024)}`,
        },
      }));
      return;
    }
    if (url.searchParams.get("kind") === "error") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: "fixture" } }));
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    const reasoningTokens = url.searchParams.get("kind") === "reasoning" ? 516 : 1;
    res.end(JSON.stringify({
      id: "fixture",
      model: "fixture-model",
      output: [{ type: "message", content: [{ type: "output_text", text: "ok" }] }],
      usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2, output_tokens_details: { reasoning_tokens: reasoningTokens } },
    }));
  });
}

function createDelayedUpstream() {
  let releaseResponse;
  const responseReleased = new Promise((resolve) => {
    releaseResponse = resolve;
  });
  let requestStarted;
  const requestStartedPromise = new Promise((resolve) => {
    requestStarted = resolve;
  });
  const server = http.createServer(async (req, res) => {
    for await (const _chunk of req) { /* consume body */ }
    requestStarted();
    await responseReleased;
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({
      id: "shutdown-inflight-fixture",
      model: "fixture-model",
      output: [{ type: "message", content: [{ type: "output_text", text: "ok" }] }],
      usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2, output_tokens_details: { reasoning_tokens: 1 } },
    }));
  });
  return { server, requestStartedPromise, releaseResponse };
}

function createBodyEchoUpstream() {
  const server = http.createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk.toString();
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({
      id: "body-gated-fixture",
      model: "fixture-model",
      body_length: body.length,
      output: [{ type: "message", content: [{ type: "output_text", text: "ok" }] }],
      usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2, output_tokens_details: { reasoning_tokens: 1 } },
    }));
  });
  return { server };
}

function postBodyInParts(origin, body) {
  const target = new URL(`${origin}/responses`);
  const request = http.request({
    hostname: target.hostname,
    port: target.port,
    path: target.pathname,
    method: "POST",
    agent: false,
    headers: {
      "content-type": "application/json",
      "content-length": Buffer.byteLength(body),
      connection: "close",
    },
  });
  const response = new Promise((resolve, reject) => {
    request.once("error", reject);
    request.once("response", async (res) => {
      const chunks = [];
      for await (const chunk of res) chunks.push(chunk);
      resolve({ response: res, text: Buffer.concat(chunks).toString("utf8") });
    });
  });
  const splitAt = Math.max(1, Math.floor(body.length / 2));
  request.write(body.slice(0, splitAt));
  return {
    response,
    finish() {
      request.end(body.slice(splitAt));
    },
    abort() {
      request.destroy();
    },
  };
}

function config(port, upstreamPort, observability) {
  return {
    listen_host: "127.0.0.1",
    listen_port: port,
    upstream_base_url: `http://127.0.0.1:${upstreamPort}`,
    endpoints: ["/responses"],
    reasoning_match_mode: "manual",
    reasoning_equals: [516],
    intercept_rule_mode: "reasoning_tokens",
    intercept_streaming: false,
    intercept_non_streaming: true,
    guard_retry_attempts: 0,
    capacity_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
    http_429_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
    upstream_unavailable_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
    http_4xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
    http_5xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
    error_message_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
    observability,
  };
}

async function post(origin, kind = "success", payload = { model: "fixture-client", stream: false }) {
  return requestJson(`${origin}/responses?kind=${kind}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(payload),
  });
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-observability-"));
  const upstream = createUpstream();
  let child = null;
  let delayedUpstream = null;
  let bodyUpstream = null;
  try {
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const upstreamPort = upstream.address().port;

    const lightweightRoot = path.join(tempRoot, "lightweight");
    await mkdir(lightweightRoot, { recursive: true });
    const lightweightCodexConfigPath = path.join(lightweightRoot, "codex-config.toml");
    const lightweightStatePath = path.join(lightweightRoot, "state.json");
    await writeFile(
      lightweightCodexConfigPath,
      [
        "model = \"fixture-model\"",
        "",
        "[model_providers.fixture]",
        "base_url = \"https://fixture.example/v1\"",
        "requires_openai_auth = true",
      ].join("\n"),
      "utf8",
    );
    const lightweightState = {
      provider_name: "fixture",
      codex_config_path: lightweightCodexConfigPath,
      original_base_url: "https://origin-one.example/v1",
    };
    await writeFile(lightweightStatePath, JSON.stringify(lightweightState), "utf8");
    await writeFile(path.join(lightweightRoot, "config.json"), JSON.stringify(config(0, upstreamPort, {
      persistence_mode: "lightweight",
      logs: {
        max_file_bytes: 512 * 1024 * 1024,
        retention_max_bytes: 128 * 1024,
        queue_max_bytes: 80 * 1024,
        flush_byte_threshold: 1024 * 1024,
        flush_max_delay_ms: 600,
      },
    }), null, 2));
    const lightweightConfig = JSON.parse(await readFile(path.join(lightweightRoot, "config.json"), "utf8"));
    lightweightConfig.listen_port = await freePort();
    await writeFile(path.join(lightweightRoot, "config.json"), JSON.stringify(lightweightConfig));
    const lightweightLog = path.join(lightweightRoot, "gateway.log");
    child = startGateway(path.join(lightweightRoot, "config.json"), lightweightLog);
    const lightweightOrigin = `http://127.0.0.1:${lightweightConfig.listen_port}`;
    await waitHealth(lightweightOrigin, child);
    const lightweightStatus = await requestJson(`${lightweightOrigin}${statusPath}`);
    assert(lightweightStatus.response.ok, "轻量模式状态接口失败");
    assert(
      lightweightStatus.payload?.config?.observability?.logs?.max_file_bytes === 128 * 1024,
      "日志单文件上限应收敛到总保留上限",
    );
    assert(
      lightweightStatus.payload?.config?.observability?.logs?.queue_max_bytes === 80 * 1024,
      "日志慢盘待写队列上限应使用 config.json 配置",
    );
    assert(
      lightweightStatus.payload?.config?.observability?.logs?.flush_byte_threshold === 80 * 1024,
      "日志批量阈值不得超过有效待写队列上限",
    );
    assert(
      lightweightStatus.payload?.state?.codex_current_base_url === "https://fixture.example/v1",
      "位于 TOML 文件末尾的 provider 应能读取 base_url",
    );
    assert(
      lightweightStatus.payload?.state?.requires_openai_auth === true,
      "位于 TOML 文件末尾的 provider 应能读取认证设置",
    );
    await writeFile(lightweightStatePath, JSON.stringify({
      ...lightweightState,
      original_base_url: "https://origin-two.example/v1",
    }), "utf8");
    const cachedLightweightStatus = await requestJson(`${lightweightOrigin}${statusPath}`);
    assert(
      cachedLightweightStatus.payload?.state?.original_base_url === "https://origin-one.example/v1",
      "state.json 缓存窗口内不应重复读盘",
    );
    await wait(3200);
    const refreshedLightweightStatus = await requestJson(`${lightweightOrigin}${statusPath}`);
    assert(
      refreshedLightweightStatus.payload?.state?.original_base_url === "https://origin-two.example/v1",
      "state.json 缓存过期后应读取最新状态",
    );
    assert((await post(lightweightOrigin)).response.ok, "轻量模式正常请求失败");
    // 等启动日志刷完后，验证命中日志先进入内存 batch，而不是每条请求立即落盘。
    await wait(750);
    const logBeforeMatchedRequest = await readFile(lightweightLog, "utf8");
    const lightweightIntercept = await post(lightweightOrigin, "reasoning");
    assert(lightweightIntercept.response.status >= 400, "轻量模式应记录拦截错误请求");
    await wait(100);
    assert(
      (await readFile(lightweightLog, "utf8")) === logBeforeMatchedRequest,
      "日志未达到批量阈值且最长等待未到时不应立即写盘",
    );
    await wait(650);
    assert(
      (await readFile(lightweightLog, "utf8")).includes("[match] non-stream"),
      "日志达到最长等待后应合并写入文件",
    );
    const memoryAnalytics = await requestJson(`${lightweightOrigin}${analyticsPath}`);
    const memoryErrors = await requestJson(`${lightweightOrigin}${interceptPath}`);
    assert(memoryAnalytics.payload?.summary?.total_samples >= 2, "轻量模式 API 应能看到内存 analytics");
    assert(memoryErrors.payload?.total_records >= 1, "轻量模式 API 应能看到内存拦截错误");
    for (const candidate of [path.join(lightweightRoot, "analytics"), path.join(lightweightRoot, "intercept-errors.json")]) {
      try { await stat(candidate); throw new Error(`轻量模式不应创建观测快照: ${candidate}`); } catch (error) {
        if (error.code !== "ENOENT") throw error;
      }
    }

    const managementUiResponse = await fetch(`${lightweightOrigin}/__codex_retry_gateway/ui`);
    const managementUiHtml = await managementUiResponse.text();
    assert(managementUiResponse.ok, "管理页应能加载观测存储配置控件");
    for (const id of [
      "observabilityPersistenceModeSelect",
      "analyticsFlushSampleThresholdInput",
      "analyticsFlushMegabytesInput",
      "analyticsFlushSecondsInput",
      "interceptErrorsFlushRecordThresholdInput",
      "interceptErrorsFlushMegabytesInput",
      "interceptErrorsFlushSecondsInput",
      "logFlushKilobytesInput",
      "logFlushSecondsInput",
    ]) {
      assert(managementUiHtml.includes(`id=\"${id}\"`), `管理页缺少观测存储配置控件: ${id}`);
    }
    const inlineScriptMatch = managementUiHtml.match(/<script>([\s\S]*)<\/script>/);
    assert(inlineScriptMatch, "管理页应包含可执行的内嵌脚本");
    new Function(inlineScriptMatch[1]);
    assert(
      inlineScriptMatch[1].includes("function collectObservabilityPayloadFromForm()") &&
        inlineScriptMatch[1].includes("observability: collectObservabilityPayloadFromForm()"),
      "管理页保存配置时应提交 observability 配置对象",
    );

    const auditObservability = {
      persistence_mode: "audit",
      analytics: {
        flush_sample_threshold: 1,
        flush_byte_threshold: 2 * 1024 * 1024,
        flush_max_delay_ms: 1000,
        memory_limit_bytes: 8 * 1024 * 1024,
      },
      intercept_errors: {
        flush_record_threshold: 1,
        flush_byte_threshold: 512 * 1024,
        flush_max_delay_ms: 1000,
        memory_limit_bytes: 4 * 1024 * 1024,
      },
      logs: {
        max_file_bytes: 2 * 1024 * 1024,
        retention_max_bytes: 8 * 1024 * 1024,
        queue_max_bytes: 512 * 1024,
        flush_byte_threshold: 32 * 1024,
        flush_max_delay_ms: 250,
      },
    };
    const enableAuditResponse = await requestJson(`${lightweightOrigin}${configApiPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ observability: auditObservability }),
    });
    assert(enableAuditResponse.response.ok, "管理 API 应接受观测存储配置更新");
    assert(
      JSON.stringify(enableAuditResponse.payload?.config?.observability) === JSON.stringify(auditObservability),
      "管理 API 应返回规范化后的观测存储配置",
    );
    const savedLightweightConfig = JSON.parse(await readFile(path.join(lightweightRoot, "config.json"), "utf8"));
    assert(
      JSON.stringify(savedLightweightConfig.observability) === JSON.stringify(auditObservability),
      "管理 API 应把观测存储配置写回 config.json",
    );
    const switchedAnalyticsFile = await waitForAnalyticsFile(path.join(lightweightRoot, "analytics"));
    assert((await stat(switchedAnalyticsFile)).isFile(), "切换 audit 后应把已有内存 analytics 批量落盘");
    assert(
      (await stat(path.join(lightweightRoot, "intercept-errors.json"))).isFile(),
      "切换 audit 后应把已有内存拦截错误批量落盘",
    );

    const invalidObservabilityResponse = await requestJson(`${lightweightOrigin}${configApiPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        observability: {
          analytics: { flush_max_delay_ms: 99 },
        },
      }),
    });
    assert(invalidObservabilityResponse.response.status === 400, "非法观测阈值应返回 400");
    assert(
      invalidObservabilityResponse.payload?.error?.code === "invalid_config",
      "非法观测阈值应返回稳定 invalid_config 错误码",
    );
    const statusAfterInvalidObservability = await requestJson(`${lightweightOrigin}${statusPath}`);
    assert(
      JSON.stringify(statusAfterInvalidObservability.payload?.config?.observability) === JSON.stringify(auditObservability),
      "非法观测配置不得替换当前 runtime 配置",
    );
    await stopChild(child);
    child = null;

    const lightweightMemoryLimitRoot = path.join(tempRoot, "lightweight-memory-limit");
    await mkdir(lightweightMemoryLimitRoot, { recursive: true });
    const lightweightMemoryLimitPort = await freePort();
    const lightweightMemoryLimitConfig = config(lightweightMemoryLimitPort, upstreamPort, {
      persistence_mode: "lightweight",
      analytics: {
        flush_sample_threshold: 10000,
        flush_byte_threshold: 32 * 1024 * 1024,
        flush_max_delay_ms: 60 * 1000,
        memory_limit_bytes: 4 * 1024 * 1024,
      },
      intercept_errors: {
        flush_record_threshold: 1000,
        flush_byte_threshold: 32 * 1024 * 1024,
        flush_max_delay_ms: 60 * 1000,
        memory_limit_bytes: 2 * 1024 * 1024,
      },
      logs: { max_file_bytes: 1024 * 1024, retention_max_bytes: 4 * 1024 * 1024 },
    });
    lightweightMemoryLimitConfig.capacity_error_action = "return_502";
    await writeFile(
      path.join(lightweightMemoryLimitRoot, "config.json"),
      JSON.stringify(lightweightMemoryLimitConfig, null, 2),
    );
    child = startGateway(
      path.join(lightweightMemoryLimitRoot, "config.json"),
      path.join(lightweightMemoryLimitRoot, "gateway.log"),
    );
    const lightweightMemoryLimitOrigin = `http://127.0.0.1:${lightweightMemoryLimitPort}`;
    await waitHealth(lightweightMemoryLimitOrigin, child);
    for (let index = 0; index < 200; index += 1) {
      assert(
        (await post(lightweightMemoryLimitOrigin, "success", {
          model: `fixture-${index}`,
          stream: false,
          padding: "m".repeat(64 * 1024),
        })).response.ok,
        "轻量模式内存上限夹具的 analytics 样本应正常生成",
      );
    }
    for (let index = 0; index < 5; index += 1) {
      assert(
        (await post(lightweightMemoryLimitOrigin, "large-capacity", {
          model: `capacity-${index}`,
          stream: false,
        })).response.status === 502,
        "大错误预览夹具应被 Capacity 策略接管",
      );
    }
    const memoryBeforeShrink = await requestJson(`${lightweightMemoryLimitOrigin}${analyticsPath}`);
    const errorsBeforeShrink = await requestJson(`${lightweightMemoryLimitOrigin}${interceptPath}`);
    assert(
      memoryBeforeShrink.payload?.analytics_buffered_bytes > 1024 * 1024,
      "下调前应已有超过新 analytics 上限的内存样本",
    );
    assert(
      errorsBeforeShrink.payload?.total_records === 5,
      "下调前应已有五条带受限预览的拦截错误",
    );
    const shrinkMemoryLimits = await requestJson(`${lightweightMemoryLimitOrigin}${configApiPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        observability: {
          analytics: { memory_limit_bytes: 1024 * 1024 },
          intercept_errors: { memory_limit_bytes: 256 * 1024 },
        },
      }),
    });
    assert(shrinkMemoryLimits.response.ok, "轻量模式下调内存上限应接受配置保存");
    const memoryAfterShrink = await requestJson(`${lightweightMemoryLimitOrigin}${analyticsPath}`);
    const errorsAfterShrink = await requestJson(`${lightweightMemoryLimitOrigin}${interceptPath}`);
    assert(
      memoryAfterShrink.payload?.analytics_buffered_bytes <= 1024 * 1024 &&
        memoryAfterShrink.payload?.analytics_dropped_samples >= 1,
      "轻量模式下调 analytics 内存上限后应立即裁剪已有 buffer",
    );
    assert(
      errorsAfterShrink.payload?.total_records < 5 &&
        errorsAfterShrink.payload?.persistence_status === "disabled",
      "轻量模式下调拦截错误内存上限后应立即裁剪已有记录",
    );
    for (const candidate of [
      path.join(lightweightMemoryLimitRoot, "analytics"),
      path.join(lightweightMemoryLimitRoot, "intercept-errors.json"),
    ]) {
      try {
        await stat(candidate);
        throw new Error(`轻量模式裁剪不应创建观测快照: ${candidate}`);
      } catch (error) {
        if (error?.code !== "ENOENT") throw error;
      }
    }
    await stopChild(child);
    child = null;

    const concurrentConfigRoot = path.join(tempRoot, "concurrent-config-save");
    await mkdir(concurrentConfigRoot, { recursive: true });
    const concurrentConfigPort = await freePort();
    await writeFile(
      path.join(concurrentConfigRoot, "config.json"),
      JSON.stringify(config(concurrentConfigPort, upstreamPort, {
        persistence_mode: "lightweight",
        logs: {
          max_file_bytes: 1024 * 1024,
          retention_max_bytes: 4 * 1024 * 1024,
          flush_max_delay_ms: 250,
        },
      }), null, 2),
    );
    child = startGateway(
      path.join(concurrentConfigRoot, "config.json"),
      path.join(concurrentConfigRoot, "gateway.log"),
      { CODEX_RETRY_GATEWAY_TEST_CONFIG_WRITE_DELAY_MS: "150" },
    );
    const concurrentConfigOrigin = `http://127.0.0.1:${concurrentConfigPort}`;
    await waitHealth(concurrentConfigOrigin, child);
    const [modeUpdate, logUpdate] = await Promise.all([
      requestJson(`${concurrentConfigOrigin}${configApiPath}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ observability: { persistence_mode: "audit" } }),
      }),
      requestJson(`${concurrentConfigOrigin}${configApiPath}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ observability: { logs: { flush_max_delay_ms: 750 } } }),
      }),
    ]);
    assert(modeUpdate.response.ok && logUpdate.response.ok, "并发配置保存都应成功");
    const concurrentConfigStatus = await requestJson(`${concurrentConfigOrigin}${statusPath}`);
    const persistedConcurrentConfig = JSON.parse(await readFile(
      path.join(concurrentConfigRoot, "config.json"),
      "utf8",
    ));
    for (const savedConfig of [concurrentConfigStatus.payload?.config, persistedConcurrentConfig]) {
      assert(
        savedConfig?.observability?.persistence_mode === "audit" &&
          savedConfig?.observability?.logs?.flush_max_delay_ms === 750,
        "并发局部配置保存必须合并到同一最新配置，不能互相覆盖",
      );
    }
    await rm(path.join(concurrentConfigRoot, "config.json"), { force: true });
    await mkdir(path.join(concurrentConfigRoot, "config.json"));
    const failedConfigWrite = await requestJson(`${concurrentConfigOrigin}${configApiPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ observability: { logs: { flush_max_delay_ms: 1000 } } }),
    });
    assert(
      failedConfigWrite.response.status === 500 &&
        failedConfigWrite.payload?.error?.code === "config_write_failed" &&
        !failedConfigWrite.text.includes(concurrentConfigRoot),
      "配置文件写入失败应返回稳定本地错误，且不得泄露临时目录",
    );
    const statusAfterFailedConfigWrite = await requestJson(`${concurrentConfigOrigin}${statusPath}`);
    assert(
      statusAfterFailedConfigWrite.payload?.config?.observability?.persistence_mode === "audit" &&
        statusAfterFailedConfigWrite.payload?.config?.observability?.logs?.flush_max_delay_ms === 750,
      "配置文件写入失败不得替换当前 runtime 配置",
    );
    const failedConfigTarget = await stat(path.join(concurrentConfigRoot, "config.json"));
    assert(
      failedConfigTarget.isDirectory(),
      "原子替换失败后不得覆盖原有配置目标",
    );
    const staleConfigTempNames = (await readdir(concurrentConfigRoot)).filter(
      (name) => name.startsWith("config.json.") && name.endsWith(".tmp"),
    );
    assert(
      staleConfigTempNames.length === 0,
      "配置写入失败后必须清理同目录临时文件",
    );

    // 恢复隔离目标后，失败的队列任务不得阻塞后续合法保存。
    await rm(path.join(concurrentConfigRoot, "config.json"), { recursive: true, force: true });
    await writeFile(
      path.join(concurrentConfigRoot, "config.json"),
      JSON.stringify(persistedConcurrentConfig, null, 2),
      "utf8",
    );
    const recoveredConfigWrite = await requestJson(`${concurrentConfigOrigin}${configApiPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ observability: { logs: { flush_max_delay_ms: 1000 } } }),
    });
    assert(recoveredConfigWrite.response.ok, "配置 I/O 失败后后续合法保存应继续执行");
    const statusAfterRecoveredConfigWrite = await requestJson(`${concurrentConfigOrigin}${statusPath}`);
    const persistedConfigAfterRecovery = JSON.parse(await readFile(
      path.join(concurrentConfigRoot, "config.json"),
      "utf8",
    ));
    for (const savedConfig of [
      statusAfterRecoveredConfigWrite.payload?.config,
      persistedConfigAfterRecovery,
    ]) {
      assert(
        savedConfig?.observability?.persistence_mode === "audit" &&
          savedConfig?.observability?.logs?.flush_max_delay_ms === 1000,
        "I/O 恢复后的 runtime 与磁盘配置必须一致",
      );
    }
    await stopChild(child);
    child = null;

    const invalidLogQueueRoot = path.join(tempRoot, "invalid-log-queue");
    await mkdir(invalidLogQueueRoot, { recursive: true });
    const invalidLogQueuePort = await freePort();
    await writeFile(path.join(invalidLogQueueRoot, "config.json"), JSON.stringify(config(invalidLogQueuePort, upstreamPort, {
      persistence_mode: "lightweight",
      logs: {
        queue_max_bytes: 64 * 1024 * 1024 + 1,
      },
    }), null, 2));
    child = startGateway(
      path.join(invalidLogQueueRoot, "config.json"),
      path.join(invalidLogQueueRoot, "gateway.log"),
    );
    const invalidLogQueueOrigin = `http://127.0.0.1:${invalidLogQueuePort}`;
    await waitHealth(invalidLogQueueOrigin, child);
    const invalidLogQueueStatus = await requestJson(`${invalidLogQueueOrigin}${statusPath}`);
    assert(
      invalidLogQueueStatus.payload?.config?.observability?.logs?.queue_max_bytes === 4 * 1024 * 1024,
      "日志慢盘待写队列超出允许范围时应回退默认 4MB",
    );
    await stopChild(child);
    child = null;

    const switchRaceRoot = path.join(tempRoot, "audit-switch-race");
    await mkdir(switchRaceRoot, { recursive: true });
    const switchRacePort = await freePort();
    const persistedSessionId = "persisted-before-audit-switch";
    const beforeSwitchSessionId = "memory-before-audit-switch";
    const duringSwitchSessionId = "memory-during-audit-switch";
    await writeFile(
      path.join(switchRaceRoot, "intercept-errors.json"),
      JSON.stringify({
        schema_version: 1,
        updated_at: new Date().toISOString(),
        records: [{
          record_id: "persisted-before-audit-switch",
          attempt_id: "persisted-before-audit-switch",
          gateway_request_id: "persisted-request-before-audit-switch",
          occurred_at: new Date().toISOString(),
          session_id: persistedSessionId,
        }],
      }),
      "utf8",
    );
    await writeFile(path.join(switchRaceRoot, "config.json"), JSON.stringify(config(switchRacePort, upstreamPort, {
      persistence_mode: "lightweight",
      intercept_errors: {
        flush_record_threshold: 1000,
        flush_byte_threshold: 32 * 1024 * 1024,
        flush_max_delay_ms: 60 * 1000,
        memory_limit_bytes: 4 * 1024 * 1024,
      },
    }), null, 2));
    child = startGateway(
      path.join(switchRaceRoot, "config.json"),
      path.join(switchRaceRoot, "gateway.log"),
      { CODEX_RETRY_GATEWAY_TEST_INTERCEPT_READ_DELAY_MS: "1000" },
    );
    const switchRaceOrigin = `http://127.0.0.1:${switchRacePort}`;
    await waitHealth(switchRaceOrigin, child);
    assert(
      (await post(switchRaceOrigin, "reasoning", {
        model: "fixture-before-audit-switch",
        stream: false,
        metadata: { session_id: beforeSwitchSessionId },
      })).response.status >= 400,
      "切换 audit 前的轻量模式拦截请求应被记录在内存",
    );
    const enableAuditDuringRequest = requestJson(`${switchRaceOrigin}${configApiPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ observability: { persistence_mode: "audit" } }),
    });
    const switchDeadline = Date.now() + 5000;
    let switchStarted = false;
    while (Date.now() < switchDeadline) {
      const status = await requestJson(`${switchRaceOrigin}${statusPath}`);
      if (status.payload?.config?.observability?.persistence_mode === "audit") {
        switchStarted = true;
        break;
      }
      await wait(25);
    }
    assert(switchStarted, "audit 切换未进入读盘合并阶段");
    assert(
      (await post(switchRaceOrigin, "reasoning", {
        model: "fixture-during-audit-switch",
        stream: false,
        metadata: { session_id: duringSwitchSessionId },
      })).response.status >= 400,
      "audit 切换读盘期间的拦截请求应正常完成",
    );
    const switchResponse = await enableAuditDuringRequest;
    assert(switchResponse.response.ok, "audit 切换请求应成功返回");
    await waitForInterceptErrorSessions(
      path.join(switchRaceRoot, "intercept-errors.json"),
      [persistedSessionId, beforeSwitchSessionId, duringSwitchSessionId],
    );
    await stopChild(child);
    child = null;

    const auditRoot = path.join(tempRoot, "audit");
    await mkdir(auditRoot, { recursive: true });
    const auditPort = await freePort();
    await writeFile(path.join(auditRoot, "config.json"), JSON.stringify(config(auditPort, upstreamPort, {
      persistence_mode: "audit",
      analytics: { flush_sample_threshold: 2, flush_byte_threshold: 1024 * 1024, flush_max_delay_ms: 5000, memory_limit_bytes: 4 * 1024 * 1024 },
      intercept_errors: { flush_record_threshold: 2, flush_byte_threshold: 1024 * 1024, flush_max_delay_ms: 5000, memory_limit_bytes: 2 * 1024 * 1024 },
      logs: { max_file_bytes: 1024 * 1024, retention_max_bytes: 4 * 1024 * 1024 },
    }), null, 2));
    child = startGateway(path.join(auditRoot, "config.json"), path.join(auditRoot, "gateway.log"));
    const auditOrigin = `http://127.0.0.1:${auditPort}`;
    await waitHealth(auditOrigin, child);
    await post(auditOrigin, "reasoning");
    await post(auditOrigin, "reasoning");
    const deadline = Date.now() + 8000;
    while (Date.now() < deadline) {
      try {
        const analyticsFiles = await readdir(path.join(auditRoot, "analytics"));
        if (analyticsFiles.some(isAnalyticsSnapshotFile)) break;
      } catch { /* threshold not reached yet */ }
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    const analyticsFiles = await readdir(path.join(auditRoot, "analytics"));
    assert(analyticsFiles.some(isAnalyticsSnapshotFile), "审计模式达到数量阈值后应写 analytics");
    assert((await stat(path.join(auditRoot, "intercept-errors.json"))).isFile(), "审计模式达到数量阈值后应写拦截错误快照");
    await stopChild(child);
    child = null;

    const memoryFlushRoot = path.join(tempRoot, "audit-memory-flush");
    await mkdir(memoryFlushRoot, { recursive: true });
    const memoryFlushPort = await freePort();
    await writeFile(path.join(memoryFlushRoot, "config.json"), JSON.stringify(config(memoryFlushPort, upstreamPort, {
      persistence_mode: "audit",
      analytics: {
        flush_sample_threshold: 10000,
        flush_byte_threshold: 128 * 1024 * 1024,
        flush_max_delay_ms: 200,
        memory_limit_bytes: 1024 * 1024,
      },
      intercept_errors: { flush_record_threshold: 20, flush_byte_threshold: 1024 * 1024, flush_max_delay_ms: 5000, memory_limit_bytes: 2 * 1024 * 1024 },
      logs: { max_file_bytes: 1024 * 1024, retention_max_bytes: 4 * 1024 * 1024 },
    }), null, 2));
    child = startGateway(
      path.join(memoryFlushRoot, "config.json"),
      path.join(memoryFlushRoot, "gateway.log"),
    );
    const memoryFlushOrigin = `http://127.0.0.1:${memoryFlushPort}`;
    await waitHealth(memoryFlushOrigin, child);
    const oversizedModel = `fixture-${"x".repeat(1024 * 1024)}`;
    assert(
      (await post(memoryFlushOrigin, "success", { model: oversizedModel, stream: false })).response.ok,
      "超过 audit 内存阈值的样本仍应正常代理",
    );
    const memoryFlushAnalyticsPath = await waitForAnalyticsFile(
      path.join(memoryFlushRoot, "analytics"),
    );
    const memoryFlushAnalytics = JSON.parse(await readFile(memoryFlushAnalyticsPath, "utf8"));
    assert(
      memoryFlushAnalytics.samples.some((sample) => sample.request_model === oversizedModel),
      "audit 内存阈值触发时不能在磁盘可写的情况下丢弃待刷样本",
    );
    const firstFlushMtimeMs = (await stat(memoryFlushAnalyticsPath)).mtimeMs;
    await wait(600);
    assert(
      (await stat(memoryFlushAnalyticsPath)).mtimeMs === firstFlushMtimeMs,
      "已被强制刷出的 batch 不应被遗留定时器再次整文件重写",
    );
    await stopChild(child);
    child = null;

    const analyticsFailureRoot = path.join(tempRoot, "analytics-failure");
    await mkdir(analyticsFailureRoot, { recursive: true });
    // 用普通文件占住 analytics 目录，稳定模拟 mkdir/write 无法落盘，不依赖系统权限。
    await writeFile(path.join(analyticsFailureRoot, "analytics"), "not-a-directory", "utf8");
    const analyticsFailurePort = await freePort();
    await writeFile(path.join(analyticsFailureRoot, "config.json"), JSON.stringify(config(analyticsFailurePort, upstreamPort, {
      persistence_mode: "audit",
      analytics: {
        flush_sample_threshold: 10000,
        flush_byte_threshold: 128 * 1024 * 1024,
        flush_max_delay_ms: 60 * 1000,
        memory_limit_bytes: 1024 * 1024,
      },
      intercept_errors: { flush_record_threshold: 20, flush_byte_threshold: 1024 * 1024, flush_max_delay_ms: 5000, memory_limit_bytes: 2 * 1024 * 1024 },
      logs: { max_file_bytes: 1024 * 1024, retention_max_bytes: 4 * 1024 * 1024 },
    }), null, 2));
    child = startGateway(
      path.join(analyticsFailureRoot, "config.json"),
      path.join(analyticsFailureRoot, "gateway.log"),
    );
    const analyticsFailureOrigin = `http://127.0.0.1:${analyticsFailurePort}`;
    await waitHealth(analyticsFailureOrigin, child);
    const unwritableAnalyticsModel = `fixture-${"y".repeat(1024 * 1024)}`;
    assert(
      (await post(analyticsFailureOrigin, "success", { model: unwritableAnalyticsModel, stream: false })).response.ok,
      "analytics 落盘失败时普通代理仍应成功",
    );
    const analyticsFailureDeadline = Date.now() + 5000;
    let analyticsFailureSnapshot = null;
    while (Date.now() < analyticsFailureDeadline) {
      const result = await requestJson(`${analyticsFailureOrigin}${analyticsPath}`);
      if (
        result.response.ok &&
        result.payload?.analytics_last_flush_error &&
        result.payload?.analytics_dropped_samples >= 1
      ) {
        analyticsFailureSnapshot = result.payload;
        break;
      }
      await wait(25);
    }
    assert(analyticsFailureSnapshot, "analytics 落盘失败应报告错误并裁剪有界内存");
    assert(
      analyticsFailureSnapshot.analytics_buffered_bytes <= 1024 * 1024,
      "analytics 落盘持续失败时待写内存不得超过配置上限",
    );
    assert(child.exitCode === null, "analytics 落盘失败不应导致 gateway 退出");
    assert(!/uncaught|unhandled/i.test(child.output()), "analytics 落盘失败不应产生未处理异常");
    await stopChild(child);
    child = null;

    const shutdownRoot = path.join(tempRoot, "shutdown-flush");
    await mkdir(shutdownRoot, { recursive: true });
    const shutdownPort = await freePort();
    await writeFile(path.join(shutdownRoot, "config.json"), JSON.stringify(config(shutdownPort, upstreamPort, {
      persistence_mode: "audit",
      analytics: { flush_sample_threshold: 100, flush_byte_threshold: 32 * 1024 * 1024, flush_max_delay_ms: 60 * 1000, memory_limit_bytes: 4 * 1024 * 1024 },
      intercept_errors: { flush_record_threshold: 20, flush_byte_threshold: 1024 * 1024, flush_max_delay_ms: 60 * 1000, memory_limit_bytes: 2 * 1024 * 1024 },
      logs: { max_file_bytes: 1024 * 1024, retention_max_bytes: 4 * 1024 * 1024 },
    }), null, 2));
    const restoreBackupPath = path.join(shutdownRoot, "restore-backup.toml");
    const restoreCodexConfigPath = path.join(shutdownRoot, "codex-config.toml");
    await writeFile(restoreBackupPath, "model_provider = \\\"fixture\\\"\\n", "utf8");
    await writeFile(restoreCodexConfigPath, "model_provider = \\\"gateway\\\"\\n", "utf8");
    await writeFile(path.join(shutdownRoot, "state.json"), JSON.stringify({
      latest_backup_path: restoreBackupPath,
      codex_config_path: restoreCodexConfigPath,
    }), "utf8");
    child = startGateway(path.join(shutdownRoot, "config.json"), path.join(shutdownRoot, "gateway.log"));
    const shutdownOrigin = `http://127.0.0.1:${shutdownPort}`;
    await waitHealth(shutdownOrigin, child);
    await post(shutdownOrigin, "success");
    const shutdownIntercept = await post(shutdownOrigin, "reasoning");
    assert(shutdownIntercept.response.status >= 400, "退出刷盘夹具应产生拦截错误");
    const shutdownMemoryAnalytics = await requestJson(`${shutdownOrigin}${analyticsPath}`);
    assert(shutdownMemoryAnalytics.payload?.summary?.total_samples >= 2, "退出前内存中应存在待刷 analytics 样本");
    const restoreResult = await requestJson(`${shutdownOrigin}/__codex_retry_gateway/api/restore`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{}",
    });
    assert(restoreResult.response.status === 202, `恢复入口应接受优雅退出请求: status=${restoreResult.response.status} body=${restoreResult.text}`);
    await waitChildExit(child);
    child = null;
    const shutdownAnalyticsFiles = await readdir(path.join(shutdownRoot, "analytics"));
    const shutdownAnalyticsFile = shutdownAnalyticsFiles.find(isAnalyticsSnapshotFile);
    assert(shutdownAnalyticsFile, "低于 analytics 阈值时正常退出也应刷盘");
    const shutdownAnalytics = JSON.parse(await readFile(path.join(shutdownRoot, "analytics", shutdownAnalyticsFile), "utf8"));
    assert(shutdownAnalytics.samples.length >= 2, "退出刷盘不应丢失阈值以下的 analytics 样本");
    const shutdownErrors = JSON.parse(await readFile(path.join(shutdownRoot, "intercept-errors.json"), "utf8"));
    assert(shutdownErrors.records.length >= 1, "低于拦截错误阈值时正常退出也应刷盘");

    const inflightRoot = path.join(tempRoot, "shutdown-inflight");
    await mkdir(inflightRoot, { recursive: true });
    delayedUpstream = createDelayedUpstream();
    delayedUpstream.server.listen(0, "127.0.0.1");
    await once(delayedUpstream.server, "listening");
    const delayedUpstreamPort = delayedUpstream.server.address().port;
    const inflightPort = await freePort();
    await writeFile(path.join(inflightRoot, "config.json"), JSON.stringify(config(inflightPort, delayedUpstreamPort, {
      persistence_mode: "audit",
      analytics: { flush_sample_threshold: 100, flush_byte_threshold: 32 * 1024 * 1024, flush_max_delay_ms: 60 * 1000, memory_limit_bytes: 4 * 1024 * 1024 },
      intercept_errors: { flush_record_threshold: 20, flush_byte_threshold: 1024 * 1024, flush_max_delay_ms: 60 * 1000, memory_limit_bytes: 2 * 1024 * 1024 },
      logs: { max_file_bytes: 1024 * 1024, retention_max_bytes: 4 * 1024 * 1024 },
    }), null, 2));
    const inflightBackupPath = path.join(inflightRoot, "restore-backup.toml");
    const inflightCodexConfigPath = path.join(inflightRoot, "codex-config.toml");
    await writeFile(inflightBackupPath, "model_provider = \\\"fixture\\\"\\n", "utf8");
    await writeFile(inflightCodexConfigPath, "model_provider = \\\"gateway\\\"\\n", "utf8");
    await writeFile(path.join(inflightRoot, "state.json"), JSON.stringify({
      latest_backup_path: inflightBackupPath,
      codex_config_path: inflightCodexConfigPath,
    }), "utf8");
    child = startGateway(path.join(inflightRoot, "config.json"), path.join(inflightRoot, "gateway.log"));
    const inflightOrigin = `http://127.0.0.1:${inflightPort}`;
    await waitHealth(inflightOrigin, child);
    const inflightRequest = post(inflightOrigin, "success");
    await delayedUpstream.requestStartedPromise;
    const inflightRestore = await requestJson(`${inflightOrigin}/__codex_retry_gateway/api/restore`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{}",
    });
    assert(inflightRestore.response.status === 202, "在途请求期间恢复入口应接受关闭请求");
    await new Promise((resolve) => setTimeout(resolve, 180));
    delayedUpstream.releaseResponse();
    assert((await inflightRequest).response.ok, "在途请求应在关闭前完成");
    await waitChildExit(child);
    child = null;
    const inflightAnalyticsFiles = await readdir(path.join(inflightRoot, "analytics")).catch((error) => {
      throw new Error(`在途退出未生成 analytics: ${error?.code} output=${child?.output?.() || ""}`);
    });
    const inflightAnalyticsFile = inflightAnalyticsFiles.find(isAnalyticsSnapshotFile);
    assert(inflightAnalyticsFile, "在途请求收口后的最后样本也应在退出前刷盘");
    const inflightAnalytics = JSON.parse(await readFile(path.join(inflightRoot, "analytics", inflightAnalyticsFile), "utf8"));
    assert(inflightAnalytics.samples.length >= 1, "在途请求退出后 analytics 不应丢失");
    await new Promise((resolve) => delayedUpstream.server.close(resolve));
    delayedUpstream = null;

    const bodyInflightRoot = path.join(tempRoot, "shutdown-body-inflight");
    await mkdir(bodyInflightRoot, { recursive: true });
    bodyUpstream = createBodyEchoUpstream();
    bodyUpstream.server.listen(0, "127.0.0.1");
    await once(bodyUpstream.server, "listening");
    const bodyUpstreamPort = bodyUpstream.server.address().port;
    const bodyInflightPort = await freePort();
    await writeFile(path.join(bodyInflightRoot, "config.json"), JSON.stringify(config(bodyInflightPort, bodyUpstreamPort, {
      persistence_mode: "audit",
      analytics: { flush_sample_threshold: 100, flush_byte_threshold: 32 * 1024 * 1024, flush_max_delay_ms: 60 * 1000, memory_limit_bytes: 4 * 1024 * 1024 },
      intercept_errors: { flush_record_threshold: 20, flush_byte_threshold: 1024 * 1024, flush_max_delay_ms: 60 * 1000, memory_limit_bytes: 2 * 1024 * 1024 },
      logs: { max_file_bytes: 1024 * 1024, retention_max_bytes: 4 * 1024 * 1024 },
    }), null, 2));
    const bodyInflightBackupPath = path.join(bodyInflightRoot, "restore-backup.toml");
    const bodyInflightCodexConfigPath = path.join(bodyInflightRoot, "codex-config.toml");
    await writeFile(bodyInflightBackupPath, "model_provider = \"fixture\"\n", "utf8");
    await writeFile(bodyInflightCodexConfigPath, "model_provider = \"gateway\"\n", "utf8");
    await writeFile(path.join(bodyInflightRoot, "state.json"), JSON.stringify({
      latest_backup_path: bodyInflightBackupPath,
      codex_config_path: bodyInflightCodexConfigPath,
    }), "utf8");
    child = startGateway(path.join(bodyInflightRoot, "config.json"), path.join(bodyInflightRoot, "gateway.log"));
    const bodyInflightOrigin = `http://127.0.0.1:${bodyInflightPort}`;
    await waitHealth(bodyInflightOrigin, child);
    const requestLinksBeforePartialUpload = await requestJson(`${bodyInflightOrigin}${requestLinksPath}?limit=100`);
    assert(
      requestLinksBeforePartialUpload.response.ok &&
      Number.isInteger(requestLinksBeforePartialUpload.payload?.latest_seq),
      "半上传前应能读取请求链接基线",
    );
    const latestRequestLinkBeforePartialUpload = requestLinksBeforePartialUpload.payload.latest_seq;
    const partialBody = postBodyInParts(bodyInflightOrigin, JSON.stringify({ model: "fixture-client", stream: false, padding: "x".repeat(8192) }));
    const preparingEntry = await waitForRequestLink(
      bodyInflightOrigin,
      (entry) =>
        entry?.seq === latestRequestLinkBeforePartialUpload + 1 &&
        entry?.method === "POST" &&
        entry?.path === "/responses" &&
        entry?.status === "preparing" &&
        entry?.attempt_count === 0,
      "半上传请求未进入可追踪的 preparing 状态",
    );
    assert(preparingEntry.body_bytes === null, "半上传请求不应提前完成正文读取");
    const bodyInflightRestore = await requestJson(`${bodyInflightOrigin}/__codex_retry_gateway/api/restore`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{}",
    });
    assert(bodyInflightRestore.response.status === 202, "读取请求体期间恢复入口应接受关闭请求");
    await waitForShutdownDrain(bodyInflightOrigin);
    partialBody.finish();
    const bodyInflightResponse = await partialBody.response;
    assert(
      bodyInflightResponse.response.statusCode === 200,
      `读取请求体期间不应提前终止代理请求: status=${bodyInflightResponse.response.statusCode} body=${bodyInflightResponse.text}`,
    );
    await waitChildExit(child);
    child = null;
    const bodyInflightAnalyticsFiles = await readdir(path.join(bodyInflightRoot, "analytics"));
    const bodyInflightAnalyticsFile = bodyInflightAnalyticsFiles.find(isAnalyticsSnapshotFile);
    assert(bodyInflightAnalyticsFile, "读取请求体结束后的样本应在退出前刷盘");
    const bodyInflightAnalytics = JSON.parse(await readFile(
      path.join(bodyInflightRoot, "analytics", bodyInflightAnalyticsFile),
      "utf8",
    ));
    assert(bodyInflightAnalytics.samples.length >= 1, "读取请求体期间的样本不应丢失");
    await new Promise((resolve) => bodyUpstream.server.close(resolve));
    bodyUpstream = null;

    const logRotationRoot = path.join(tempRoot, "log-rotation");
    await mkdir(logRotationRoot, { recursive: true });
    const logRotationPath = path.join(logRotationRoot, "gateway.log");
    const logMaxBytes = 64 * 1024;
    const logRetentionBytes = 128 * 1024;
    await writeFile(logRotationPath, "a".repeat(logMaxBytes - 32), "utf8");
    const userLogBackupPath = `${logRotationPath}.user-backup`;
    await writeFile(userLogBackupPath, "user backup must not be deleted", "utf8");
    for (const index of [1, 2, 3]) {
      await writeFile(
        `${logRotationPath}.2026-01-01T00-00-0${index}-000Z.123.00000000-0000-4000-8000-00000000000${index}`,
        "b".repeat(logMaxBytes),
        "utf8",
      );
    }
    const logRotationPort = await freePort();
    await writeFile(path.join(logRotationRoot, "config.json"), JSON.stringify(config(logRotationPort, upstreamPort, {
      persistence_mode: "lightweight",
      logs: { max_file_bytes: logMaxBytes, retention_max_bytes: logRetentionBytes },
    }), null, 2));
    child = startGateway(path.join(logRotationRoot, "config.json"), logRotationPath);
    const logRotationOrigin = `http://127.0.0.1:${logRotationPort}`;
    await waitHealth(logRotationOrigin, child);
    assert((await post(logRotationOrigin)).response.ok, "日志轮转夹具的代理请求失败");
    await new Promise((resolve) => setTimeout(resolve, 100));
    const rotatedLogNames = await readdir(logRotationRoot);
    const rotatedArchives = rotatedLogNames.filter((name) =>
      /^gateway\.log\.\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-\d{3}Z\.\d+\.[0-9a-f-]{36}$/.test(name),
    );
    assert(rotatedArchives.length >= 1, "日志超过单文件上限后应生成归档文件");
    assert(
      (await readFile(userLogBackupPath, "utf8")) === "user backup must not be deleted",
      "日志轮转不得删除同前缀的用户备份文件",
    );
    const retainedLogBytes = await Promise.all(
      ["gateway.log", ...rotatedArchives].map((name) => fileSizeOrZero(path.join(logRotationRoot, name))),
    );
    assert(
      retainedLogBytes.reduce((total, value) => total + value, 0) <= logRetentionBytes,
      "当前日志和归档日志总量不应超过保留上限",
    );
    await stopChild(child);
    child = null;

    const logFailureRoot = path.join(tempRoot, "log-failure");
    await mkdir(logFailureRoot, { recursive: true });
    const logFailurePath = path.join(logFailureRoot, "log-directory");
    await mkdir(logFailurePath, { recursive: true });
    const logFailurePort = await freePort();
    await writeFile(path.join(logFailureRoot, "config.json"), JSON.stringify(config(logFailurePort, upstreamPort, {
      persistence_mode: "lightweight",
    }), null, 2));
    child = startGateway(path.join(logFailureRoot, "config.json"), logFailurePath);
    const logFailureOrigin = `http://127.0.0.1:${logFailurePort}`;
    await waitHealth(logFailureOrigin, child);
    assert((await post(logFailureOrigin)).response.ok, "日志流故障时普通代理请求仍应成功");
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert(child.exitCode === null, "日志流故障不应导致 gateway 进程退出");
    assert(!/uncaught|unhandled|ERR_STREAM|EISDIR/i.test(child.output()), "日志流故障不应产生未处理异常");
    await stopChild(child);
    child = null;

    process.stdout.write("PASS observability persistence isolation and batching\n");
  } finally {
    delayedUpstream?.releaseResponse?.();
    await stopChild(child).catch(() => {});
    if (delayedUpstream?.server?.listening) {
      await new Promise((resolve) => delayedUpstream.server.close(resolve));
    }
    if (bodyUpstream?.server?.listening) {
      await new Promise((resolve) => bodyUpstream.server.close(resolve));
    }
    await new Promise((resolve) => upstream.close(resolve));
    await rm(tempRoot, { recursive: true, force: true });
  }
}

run().catch((error) => {
  process.stderr.write(`${error?.stack || error}\n`);
  process.exitCode = 1;
});
