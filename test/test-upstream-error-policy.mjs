#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import vm from "node:vm";

const gatewayRoot = path.resolve(import.meta.dirname, "..");
const gatewayEntry = path.join(gatewayRoot, "gateway.mjs");
const managementConfigPath = "/__codex_retry_gateway/api/config";

function assert(condition, message) {
  if (!condition) {
    throw new Error(message);
  }
}

class FakeClassList {
  constructor() {
    this.values = new Set();
  }

  add(...values) {
    values.forEach((value) => this.values.add(value));
  }

  remove(...values) {
    values.forEach((value) => this.values.delete(value));
  }

  contains(value) {
    return this.values.has(value);
  }

  toggle(value, force) {
    const enabled = force === undefined ? !this.values.has(value) : Boolean(force);
    if (enabled) {
      this.values.add(value);
    } else {
      this.values.delete(value);
    }
    return enabled;
  }
}

class FakeElement {
  constructor(id = "", tagName = "div") {
    this.id = id;
    this.tagName = tagName.toUpperCase();
    this.value = "";
    this.checked = false;
    this.disabled = false;
    this.hidden = false;
    this.textContent = "";
    this.innerHTML = "";
    this.className = "";
    this.classList = new FakeClassList();
    this.dataset = {};
    this.style = {};
    this.attributes = new Map();
    this.listeners = new Map();
    this.children = [];
    this.open = false;
    this.scrollTop = 0;
    this.scrollLeft = 0;
  }

  addEventListener(type, listener) {
    const listeners = this.listeners.get(type) || [];
    listeners.push(listener);
    this.listeners.set(type, listeners);
  }

  append(...children) {
    this.children.push(...children);
  }

  appendChild(child) {
    this.children.push(child);
    return child;
  }

  replaceChildren(...children) {
    this.children = [...children];
  }

  contains() {
    return true;
  }

  querySelector() {
    return null;
  }

  querySelectorAll() {
    return [];
  }

  closest() {
    return null;
  }

  setAttribute(name, value) {
    this.attributes.set(name, String(value));
  }

  getAttribute(name) {
    return this.attributes.get(name) ?? null;
  }

  removeAttribute(name) {
    this.attributes.delete(name);
  }

  showModal() {
    this.open = true;
  }

  close() {
    this.open = false;
  }
}

function buildRetryPolicyUiHarness(html, origin) {
  const scriptMatch = html.match(/<script>([\s\S]*?)<\/script>/i);
  assert(scriptMatch, "管理页缺少可执行脚本");
  const setupBoundary = "refs.form.addEventListener('submit', saveConfig);";
  const setupBoundaryIndex = scriptMatch[1].indexOf(setupBoundary);
  assert(setupBoundaryIndex > 0, "管理页脚本缺少预期的事件注册边界");

  const elements = new Map();
  const getElement = (id, tagName = "div") => {
    if (!elements.has(id)) {
      elements.set(id, new FakeElement(id, tagName));
    }
    return elements.get(id);
  };
  const document = {
    documentElement: getElement("documentElement", "html"),
    body: getElement("body", "body"),
    getElementById: (id) => getElement(id),
    createElement: (tagName) => new FakeElement("", tagName),
    querySelector: () => null,
    querySelectorAll: () => [],
  };
  const storage = new Map();
  const window = {
    document,
    localStorage: {
      getItem: (key) => storage.get(key) ?? null,
      setItem: (key, value) => storage.set(key, String(value)),
    },
    matchMedia: () => ({ matches: false }),
    setTimeout,
    clearTimeout,
    setInterval: () => 1,
    clearInterval: () => {},
    confirm: () => false,
    location: { origin, reload: () => {} },
  };
  window.window = window;
  const requests = [];
  const realFetch = globalThis.fetch.bind(globalThis);
  const sandbox = {
    AbortController,
    Date,
    Intl,
    JSON,
    Math,
    Number,
    Promise,
    Set,
    String,
    URL,
    URLSearchParams,
    console,
    document,
    fetch: async (url, options = {}) => {
      requests.push({ url, options });
      return realFetch(new URL(url, origin), options);
    },
    globalThis: null,
    window,
  };
  sandbox.globalThis = sandbox;
  const exposedSource = `${scriptMatch[1].slice(0, setupBoundaryIndex)}\n` +
    "globalThis.__retryPolicyUi = { refs, fillForm, fillMetrics, saveConfig, " +
    "syncErrorRetryControlsFromForm, syncPolicySummaryFromForm };";
  vm.runInNewContext(exposedSource, sandbox, { filename: "management-ui-test.js" });
  return { api: sandbox.__retryPolicyUi, requests };
}

async function verifyRetryPolicyUiBehavior(html, origin) {
  for (const label of [
    "降智拦截总数",
    "降智拦截占比",
    "流式降智拦截",
    "非流式降智拦截",
    "流式重试拦截",
    "非流式重试拦截",
  ]) {
    assert(html.includes(`<label>${label}</label>`), `管理页缺少独立拦截统计卡片: ${label}`);
  }
  assert(!html.includes("<label>实际拦截"), "管理页不应继续展示混合口径的实际拦截卡片");

  const errorRetrySwitchIds = [
    "capacityRetryEnabledInput",
    "http429RetryEnabledInput",
    "upstreamUnavailableRetryEnabledInput",
    "http4xxRetryEnabledInput",
    "http5xxRetryEnabledInput",
    "errorMessageRetryEnabledInput",
  ];
  const errorRetrySwitchCount = errorRetrySwitchIds.filter((id) => new RegExp(
    `<input\\s+id="${id}"[^>]*\\srole="switch"`,
  ).test(html)).length;
  assert(
    errorRetrySwitchCount === errorRetrySwitchIds.length,
    `管理页应正好显示六个错误策略开关，实际为 ${errorRetrySwitchCount}`,
  );
  const retryPolicyGridRules = [...html.matchAll(/\.retry-policy-row\s*\{([^}]*)\}/g)]
    .map((match) => match[1]);
  const twoColumnRetryPolicyRule =
    /grid-template-columns:\s*repeat\(2,\s*minmax\(0,\s*1fr\)\)\s*;/;
  const singleColumnRetryPolicyRule = /grid-template-columns:\s*1fr\s*;/;
  assert(
    retryPolicyGridRules.some((rule) => twoColumnRetryPolicyRule.test(rule)),
    "错误重试策略的两个数值框必须使用可收缩等宽列",
  );
  assert(
    retryPolicyGridRules.some((rule) => singleColumnRetryPolicyRule.test(rule)) &&
      retryPolicyGridRules.every(
        (rule) => twoColumnRetryPolicyRule.test(rule) || singleColumnRetryPolicyRule.test(rule),
      ),
    "错误重试策略在 720px 以下必须回到单列，且不得出现其它固定最小列",
  );
  assert(
    /\.retry-policy-row\s*>\s*\.field\s*\{[^}]*min-width:\s*0\s*;[^}]*\}/.test(html) &&
      /\.retry-policy-row\s*>\s*\.field:first-child\s*\{[^}]*grid-column:\s*1\s*\/\s*-1\s*;[^}]*\}/.test(
        html,
      ),
    "错误重试策略开关必须独占首行，所有字段必须允许收缩",
  );
  assert(
    /\.retry-policy-switch\s+input\[type="checkbox"\]\s*\{[^}]*min-height:\s*22px\s*;[^}]*\}/.test(
      html,
    ),
    "错误重试策略开关必须保持 22px 高度，避免被数字输入的最小高度撑成圆形",
  );
  assert(
    /#rulesSection\s+\.card-inner,\s*#configForm\s*\{[^}]*min-width:\s*0\s*;[^}]*\}/.test(
      html,
    ) &&
      /\.policy-summary strong\s*\{[^}]*overflow-wrap:\s*anywhere\s*;[^}]*\}/.test(html),
    "拦截规则卡片与表单必须允许收缩，避免子项扩大内容宽度",
  );
  assert(
    /<div hidden aria-hidden="true">[\s\S]*id="capacityErrorActionSelect"[\s\S]*id="http429ActionSelect"[\s\S]*<\/div>/.test(html),
    "旧 Capacity/429 动作控件应保留在隐藏兼容容器中",
  );

  const { api, requests } = buildRetryPolicyUiHarness(html, origin);
  api.fillMetrics({
    started_at: "2026-08-11T00:00:00.000Z",
    total_proxy_request_count: 10,
    inspected_response_count: 10,
    blocked_response_count: 9,
    blocked_streaming_count: 9,
    blocked_non_streaming_count: 0,
    reasoning_blocked_response_count: 3,
    reasoning_blocked_streaming_count: 3,
    reasoning_blocked_non_streaming_count: 0,
    error_retry_blocked_response_count: 6,
    error_retry_blocked_streaming_count: 6,
    error_retry_blocked_non_streaming_count: 0,
  });
  assert(api.refs.blockedCountValue.textContent === "3", "降智拦截总数不得使用混合拦截总数");
  assert(api.refs.blockedRatioValue.textContent === "30.00%", "降智拦截占比应使用降智拦截分子");
  assert(api.refs.blockedStreamingCountValue.textContent === "3", "流式降智拦截口径不正确");
  assert(api.refs.blockedNonStreamingCountValue.textContent === "0", "非流式降智拦截口径不正确");
  assert(api.refs.retryBlockedStreamingCountValue.textContent === "6", "流式错误重试拦截应独立展示");
  assert(api.refs.retryBlockedNonStreamingCountValue.textContent === "0", "非流式错误重试拦截应独立展示");

  const expectedDefaultRetryPolicies = {
    capacity_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
    http_429_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
    upstream_unavailable_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
    http_4xx_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
    http_5xx_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
    error_message_retry: { enabled: true, max_retries: 10, interval_ms: 30000 },
  };
  api.fillForm({});
  for (const [fieldName, expectedPolicy] of Object.entries(expectedDefaultRetryPolicies)) {
    const prefix = fieldName
      .replace(/_retry$/, "")
      .replace(/_([a-z0-9])/g, (_, character) => character.toUpperCase());
    assert(api.refs[`${prefix}RetryEnabledInput`].checked === expectedPolicy.enabled, `${fieldName} 默认开关不正确`);
    assert(
      api.refs[`${prefix}RetryMaxRetriesInput`].value === String(expectedPolicy.max_retries),
      `${fieldName} 默认重试次数不正确`,
    );
    assert(
      api.refs[`${prefix}RetryIntervalMsInput`].value === String(expectedPolicy.interval_ms),
      `${fieldName} 默认重试间隔不正确`,
    );
  }
  const config = {
    reasoning_equals: [516, 1034],
    reasoning_match_mode: "formula_518n_minus_2",
    intercept_rule_mode: "none",
    stream_action: "continuation_recovery",
    intercept_streaming: true,
    intercept_non_streaming: true,
    endpoints: ["/responses"],
    non_stream_status_code: 502,
    guard_retry_attempts: 5,
    capacity_error_action: "retry_then_pass_through",
    http_429_action: "pass_through",
    capacity_retry: { enabled: true, max_retries: 2, interval_ms: 11 },
    http_429_retry: { enabled: false, max_retries: 3, interval_ms: 22 },
    upstream_unavailable_retry: { enabled: true, max_retries: 4, interval_ms: 33 },
    http_4xx_retry: { enabled: false, max_retries: 5, interval_ms: 44 },
    http_5xx_retry: { enabled: true, max_retries: 6, interval_ms: 55 },
    error_message_retry: { enabled: false, max_retries: 7, interval_ms: 66 },
    latency_guard: {
      enabled: false,
      first_progress_timeout_ms: 0,
      first_progress_action: "return_502",
      total_timeout_ms: 0,
    },
    log_match: true,
    active_probe: {
      enabled: false,
      interval_ms: 900000,
      target_families: [],
    },
  };
  api.fillForm(config);

  assert(api.refs.capacityRetryEnabledInput.checked, "Capacity 开关应回填为开启");
  assert(!api.refs.capacityRetryMaxRetriesInput.disabled, "开启策略的重试次数应可编辑");
  assert(api.refs.http429RetryMaxRetriesInput.disabled, "关闭策略的重试次数应禁用");
  assert(api.refs.http429RetryIntervalMsInput.disabled, "关闭策略的重试间隔应禁用");
  api.refs.http429RetryEnabledInput.checked = true;
  api.syncErrorRetryControlsFromForm();
  assert(!api.refs.http429RetryMaxRetriesInput.disabled, "开启 HTTP 429 后应恢复数字输入");
  api.syncPolicySummaryFromForm();
  assert(
    api.refs.policySummaryValue.textContent.includes("HTTP 429: 开启 / 3 次 / 22 ms"),
    "策略摘要应使用当前六组表单值",
  );

  await api.saveConfig({ preventDefault() {} });
  const configRequests = requests.filter((entry) => entry.url === "/__codex_retry_gateway/api/config");
  assert(configRequests.length === 1, "保存配置应只发出一次配置请求");
  const savedPayload = JSON.parse(configRequests[0].options.body);
  for (const fieldName of [
    "capacity_retry",
    "http_429_retry",
    "upstream_unavailable_retry",
    "http_4xx_retry",
    "http_5xx_retry",
    "error_message_retry",
  ]) {
    assert(savedPayload[fieldName], `保存 payload 缺少 ${fieldName}`);
  }
  assert(
    savedPayload.capacity_error_action === undefined && savedPayload.http_429_action === undefined,
    "新管理页不得继续提交旧动作字段",
  );
  assert(
    JSON.stringify(savedPayload.http_429_retry) ===
      JSON.stringify({ enabled: true, max_retries: 3, interval_ms: 22 }),
    "保存 payload 应保留 HTTP 429 的开关、次数和间隔",
  );
  assert(
    api.refs.messageBox.textContent.includes("配置已保存") &&
      api.refs.http429RetryEnabledInput.checked &&
      api.refs.http429RetryMaxRetriesInput.value === "3",
    `配置 API 成功后应使用服务端返回值回填表单并显示成功消息: ${JSON.stringify({
      message: api.refs.messageBox.textContent,
      checked: api.refs.http429RetryEnabledInput.checked,
      maxRetries: api.refs.http429RetryMaxRetriesInput.value,
      requestUrls: requests.map((entry) => entry.url),
      origin,
    })}`,
  );

  api.fillForm({
    ...config,
    capacity_retry: { enabled: false, max_retries: 9, interval_ms: 99 },
  });
  assert(!api.refs.capacityRetryEnabledInput.checked, "服务端返回值应重新回填 Capacity 开关");
  assert(api.refs.capacityRetryMaxRetriesInput.value === "9", "服务端规范化次数应重新回填");
  assert(api.refs.capacityRetryIntervalMsInput.value === "99", "服务端规范化间隔应重新回填");
  assert(api.refs.capacityRetryMaxRetriesInput.disabled, "服务端关闭策略后数字输入应禁用");
  assert(
    api.refs.policySummaryValue.textContent.includes("Capacity: 关闭 / 9 次 / 99 ms"),
    "服务端回填后应同步更新策略摘要",
  );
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

function startGateway(configPath, logPath) {
  const child = spawn(
    process.execPath,
    [gatewayEntry, "--config", configPath, "--log", logPath],
    {
      cwd: gatewayRoot,
      env: { ...process.env },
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

async function waitForHealth(url, child, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`隔离 gateway 提前退出:\n${child.getOutput()}`);
    }
    try {
      const response = await fetch(url, { cache: "no-store" });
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

function successResponse() {
  return {
    status: 200,
    headers: { "content-type": "application/json; charset=utf-8" },
    body: JSON.stringify({
      id: "policy-success",
      model: "gpt-test-upstream",
      output: [{ type: "message", content: [{ type: "output_text", text: "policy success" }] }],
      usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
    }),
  };
}

function reasoningBlockedResponse(reasoningTokens = 516) {
  return {
    status: 200,
    headers: { "content-type": "application/json; charset=utf-8" },
    body: JSON.stringify({
      id: "reasoning-blocked",
      model: "gpt-test-upstream",
      output: [{ type: "message", content: [{ type: "output_text", text: "blocked output" }] }],
      usage: {
        input_tokens: 1,
        output_tokens: reasoningTokens + 1,
        total_tokens: reasoningTokens + 2,
        output_tokens_details: { reasoning_tokens: reasoningTokens },
      },
    }),
  };
}

function errorResponse(status, type, message) {
  return {
    status,
    headers: { "content-type": "application/json; charset=utf-8" },
    body: JSON.stringify({ error: { message, type } }),
  };
}

function transportError(message = "fetch failed") {
  return {
    transportError: true,
    message,
  };
}

function jsonErrorResponse(message, options = {}) {
  const payload = options.nested
    ? {
        type: "response.failed",
        response: {
          error: {
            type: options.type || "temporary_error",
            message,
          },
        },
      }
    : {
        error: {
          type: options.type || "temporary_error",
          message,
        },
      };
  return {
    status: options.status ?? 200,
    headers: { "content-type": "application/json; charset=utf-8" },
    body: JSON.stringify(payload),
  };
}

function capacityResponse(status = 503) {
  return errorResponse(
    status,
    "api_error",
    "Selected model is at capacity. Please try a different model.",
  );
}

function capacityCodeResponse(code, status = 503) {
  return {
    status,
    headers: { "content-type": "application/json; charset=utf-8" },
    body: JSON.stringify({
      error: {
        type: "server_error",
        code,
        message: "temporary model overload",
      },
    }),
  };
}

function capacitySseResponse(code) {
  return {
    status: 200,
    headers: { "content-type": "text/event-stream; charset=utf-8" },
    body: [
      "event: response.failed",
      `data: ${JSON.stringify({
        type: "response.failed",
        sequence_number: 1,
        response: {
          id: "resp_capacity_test",
          status: "failed",
          error: {
            code,
            message: "temporary model overload",
          },
        },
      })}`,
      "",
      "data: [DONE]",
      "",
    ].join("\n"),
  };
}

function errorMessageSseResponse(message, options = {}) {
  const eventType = options.eventType === "error" ? "error" : "response.failed";
  const errorPayload = eventType === "error"
    ? {
        type: "error",
        error: { type: "temporary_error", message },
      }
    : {
        type: "response.failed",
        response: {
          id: "resp_error_message_test",
          status: "failed",
          error: { type: "temporary_error", message },
        },
      };
  const events = [];
  if (options.includeProgress) {
    events.push(
      "event: response.output_text.delta",
      `data: ${JSON.stringify({ type: "response.output_text.delta", delta: "visible-before-error" })}`,
      "",
    );
  }
  events.push(
    `event: ${eventType}`,
    `data: ${JSON.stringify(errorPayload)}`,
    "",
    "data: [DONE]",
    "",
  );
  return {
    status: 200,
    headers: { "content-type": "text/event-stream; charset=utf-8" },
    body: events.join("\n"),
  };
}

async function updateConfig(origin, patch) {
  const response = await fetch(`${origin}${managementConfigPath}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(patch),
  });
  const payload = await response.json();
  assert(response.status === 200 && payload?.ok === true, `配置保存失败: ${JSON.stringify(payload)}`);
  return payload.config;
}

async function callProxy(origin, caseName, options = {}) {
  const startedAt = Date.now();
  const pathname = options.path || "/responses";
  const response = await fetch(`${origin}${pathname}?case=${encodeURIComponent(caseName)}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    signal: options.signal,
    body: JSON.stringify({
      model: "gpt-test",
      stream: Boolean(options.stream),
      input: caseName,
    }),
  });
  return {
    status: response.status,
    body: await response.text(),
    elapsedMs: Date.now() - startedAt,
  };
}

async function readStatus(origin) {
  const response = await fetch(`${origin}/__codex_retry_gateway/api/status`, { cache: "no-store" });
  const payload = await response.json();
  assert(response.status === 200 && payload?.ok === true, "状态 API 应可读取");
  return payload;
}

function assertAttemptInvariant(metrics, context) {
  assert(
    metrics.total_proxy_request_count ===
      metrics.inspected_response_count +
        metrics.bypassed_proxy_request_count +
        metrics.failed_proxy_request_count +
        metrics.active_proxy_request_count,
    `${context} 必须保持 total = inspected + bypassed + failed + active: ${JSON.stringify(metrics)}`,
  );
}

async function readRequestLinks(origin) {
  const response = await fetch(
    `${origin}/__codex_retry_gateway/api/request-links?limit=100`,
    { cache: "no-store" },
  );
  const payload = await response.json();
  assert(response.status === 200 && payload?.ok === true, "请求链接 API 应可读取");
  return payload;
}

async function readRequestLinkDetail(origin, seq) {
  const response = await fetch(
    `${origin}/__codex_retry_gateway/api/request-links/${seq}`,
    { cache: "no-store" },
  );
  const payload = await response.json();
  assert(response.status === 200 && payload?.ok === true, `请求 ${seq} 详情应可读取`);
  return payload.entry;
}

function findRequestLinkByCase(payload, caseName) {
  return (payload.entries || []).find((entry) => {
    try {
      return new URL(entry.url).searchParams.get("case") === caseName;
    } catch {
      return false;
    }
  });
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-upstream-policy-"));
  let gateway = null;
  let upstream = null;
  const scenarios = new Map();
  const counts = new Map();

  try {
    upstream = http.createServer((req, res) => {
      const requestUrl = new URL(req.url || "/", "http://127.0.0.1");
      const caseName = requestUrl.searchParams.get("case") || "default";
      counts.set(caseName, (counts.get(caseName) || 0) + 1);
      const queue = scenarios.get(caseName) || [];
      const result = queue.length > 0 ? queue.shift() : successResponse();
      if (result?.transportError) {
        req.socket.destroy();
        return;
      }
      res.writeHead(result.status, result.headers);
      if (Number.isFinite(result.delayBodyMs) && result.delayBodyMs > 0) {
        setTimeout(() => res.end(result.body), result.delayBodyMs);
      } else {
        res.end(result.body);
      }
    });
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const upstreamAddress = upstream.address();
    const upstreamPort = upstreamAddress && typeof upstreamAddress === "object"
      ? upstreamAddress.port
      : null;
    assert(upstreamPort, "假上游未获得动态端口");

    const sparseGatewayPort = await getFreePort();
    assert(sparseGatewayPort !== 4610, "稀疏配置测试不得使用正在运行的 4610 端口");
    const sparseConfigPath = path.join(tempRoot, "sparse-config.json");
    const sparseLogPath = path.join(tempRoot, "sparse-gateway.log");
    await writeFile(sparseConfigPath, `${JSON.stringify({
      listen_host: "127.0.0.1",
      listen_port: sparseGatewayPort,
      upstream_base_url: `http://127.0.0.1:${upstreamPort}`,
      endpoints: ["/responses"],
      intercept_rule_mode: "none",
    }, null, 2)}\n`, "utf8");
    const sparseGateway = startGateway(sparseConfigPath, sparseLogPath);
    try {
      const sparseOrigin = `http://127.0.0.1:${sparseGatewayPort}`;
      await waitForHealth(`${sparseOrigin}/__codex_retry_gateway/health`, sparseGateway);
      const sparseStatus = await readStatus(sparseOrigin);
      assert(
        sparseStatus.config?.http_429_action === "retry_then_pass_through",
        "未提供新旧 HTTP 429 字段时兼容动作不得覆盖默认重试策略",
      );
      const expectedDefaultRetryPolicies = {
        capacity_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
        http_429_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
        upstream_unavailable_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
        http_4xx_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
        http_5xx_retry: { enabled: true, max_retries: 36000, interval_ms: 30000 },
        error_message_retry: { enabled: true, max_retries: 10, interval_ms: 30000 },
      };
      for (const [fieldName, expectedPolicy] of Object.entries(expectedDefaultRetryPolicies)) {
        assert(
          JSON.stringify(sparseStatus.config?.[fieldName]) === JSON.stringify(expectedPolicy),
          `未提供 ${fieldName} 时应使用新的声明默认策略`,
        );
      }
    } finally {
      await stopGateway(sparseGateway);
    }

    const gatewayPort = await getFreePort();
    assert(gatewayPort !== 4610, "隔离测试不得使用正在运行的 4610 端口");
    const configPath = path.join(tempRoot, "config.json");
    const logPath = path.join(tempRoot, "gateway.log");
    await writeFile(configPath, `${JSON.stringify({
      listen_host: "127.0.0.1",
      listen_port: gatewayPort,
      upstream_base_url: `http://127.0.0.1:${upstreamPort}`,
      endpoints: ["/responses"],
      intercept_rule_mode: "none",
      guard_retry_attempts: 1,
      http_429_action: "pass_through",
      log_match: true,
    }, null, 2)}\n`, "utf8");

    gateway = startGateway(configPath, logPath);
    const origin = `http://127.0.0.1:${gatewayPort}`;
    await waitForHealth(`${origin}/__codex_retry_gateway/health`, gateway);

    const initialUiHtml = await fetch(
      `${origin}/__codex_retry_gateway/ui`,
      { cache: "no-store" },
    ).then((response) => response.text());
    for (const label of [
      "降智拦截总数",
      "降智拦截占比",
      "流式降智拦截",
      "非流式降智拦截",
      "流式重试拦截",
      "非流式重试拦截",
    ]) {
      assert(initialUiHtml.includes(`<label>${label}</label>`), `管理页缺少独立拦截统计卡片: ${label}`);
    }

    const basePolicyConfig = {
      upstream_unavailable_retry: { enabled: false, max_retries: 3, interval_ms: 0 },
      http_4xx_retry: { enabled: false, max_retries: 3, interval_ms: 0 },
      http_5xx_retry: { enabled: false, max_retries: 3, interval_ms: 0 },
      error_message_retry: { enabled: false, max_retries: 3, interval_ms: 0 },
      latency_guard: {
        enabled: false,
        first_progress_timeout_ms: 0,
        first_progress_action: "return_502",
        total_timeout_ms: 0,
      },
    };

    scenarios.set("unavailable", [errorResponse(503, "api_error", "Service temporarily unavailable"), successResponse()]);
    counts.delete("unavailable");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 40 },
    });
    const separatedMetricsBeforeRetry = (await readStatus(origin)).metrics;
    const unavailable = await callProxy(origin, "unavailable");
    assert(unavailable.status === 200, "启用上游不可用重试后应拿到第二次成功响应");
    assert(counts.get("unavailable") === 2, "上游不可用策略应进行一次额外请求");
    assert(unavailable.elapsedMs >= 25, "上游不可用策略应等待配置的重试间隔");
    const separatedMetricsAfterRetry = (await readStatus(origin)).metrics;
    assert(
      separatedMetricsAfterRetry.reasoning_blocked_response_count ===
        separatedMetricsBeforeRetry.reasoning_blocked_response_count,
      "错误重试策略不得计入降智拦截总数",
    );
    assert(
      separatedMetricsAfterRetry.error_retry_blocked_non_streaming_count ===
        separatedMetricsBeforeRetry.error_retry_blocked_non_streaming_count + 1,
      "非流式错误重试响应应计入独立重试拦截统计",
    );

    scenarios.set("reasoning-blocked", [reasoningBlockedResponse()]);
    counts.delete("reasoning-blocked");
    await updateConfig(origin, {
      ...basePolicyConfig,
      intercept_rule_mode: "reasoning_tokens",
      reasoning_match_mode: "manual",
      reasoning_equals: [516],
      intercept_non_streaming: true,
      guard_retry_attempts: 0,
    });
    const separatedMetricsBeforeReasoning = (await readStatus(origin)).metrics;
    const reasoningBlocked = await callProxy(origin, "reasoning-blocked");
    assert(reasoningBlocked.status === 502, "命中 reasoning 规则后应按非流式策略拦截");
    const separatedMetricsAfterReasoning = (await readStatus(origin)).metrics;
    assert(
      separatedMetricsAfterReasoning.reasoning_blocked_non_streaming_count ===
        separatedMetricsBeforeReasoning.reasoning_blocked_non_streaming_count + 1,
      "非流式 reasoning 规则拦截应计入独立降智拦截统计",
    );
    assert(
      separatedMetricsAfterReasoning.error_retry_blocked_response_count ===
        separatedMetricsBeforeReasoning.error_retry_blocked_response_count,
      "reasoning 规则拦截不得计入错误重试拦截总数",
    );
    await updateConfig(origin, {
      ...basePolicyConfig,
      intercept_rule_mode: "none",
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 40 },
    });

    scenarios.set("unavailable-502", [
      errorResponse(502, "upstream_error", "Upstream service temporarily unavailable"),
      successResponse(),
    ]);
    counts.delete("unavailable-502");
    const unavailable502 = await callProxy(origin, "unavailable-502");
    assert(unavailable502.status === 200, "502 上游不可用响应也应使用同一重试策略");
    assert(counts.get("unavailable-502") === 2, "502 上游不可用响应应进行一次额外请求");

    scenarios.set("unavailable-503-near-miss", [
      errorResponse(503, "API_ERROR", " SERVICE TEMPORARILY UNAVAILABLE "),
      successResponse(),
    ]);
    counts.delete("unavailable-503-near-miss");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    });
    const unavailable503NearMiss = await callProxy(origin, "unavailable-503-near-miss");
    assert(
      unavailable503NearMiss.status === 200 && counts.get("unavailable-503-near-miss") === 2,
      "所有非 Capacity 的 HTTP 503 都应归入 502/503 上游不可用策略",
    );

    scenarios.set("unavailable-502-near-miss", [
      errorResponse(502, "UPSTREAM_ERROR", " Upstream service temporarily unavailable "),
      successResponse(),
    ]);
    counts.delete("unavailable-502-near-miss");
    const unavailable502NearMiss = await callProxy(origin, "unavailable-502-near-miss");
    assert(
      unavailable502NearMiss.status === 200 && counts.get("unavailable-502-near-miss") === 2,
      "所有非 Capacity 的 HTTP 502 都应归入 502/503 上游不可用策略",
    );

    scenarios.set("unavailable-priority", [
      errorResponse(502, "upstream_error", "priority check"),
      successResponse(),
    ]);
    counts.delete("unavailable-priority");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
      http_5xx_retry: { enabled: true, max_retries: 3, interval_ms: 0 },
    });
    const unavailablePriority = await callProxy(origin, "unavailable-priority");
    assert(
      unavailablePriority.status === 200 && counts.get("unavailable-priority") === 2,
      "HTTP 502/503 应优先使用上游不可用预算而不是其它 5xx 预算",
    );

    scenarios.set("fourxx", [errorResponse(418, "client_error", "teapot"), successResponse()]);
    counts.delete("fourxx");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      http_4xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    });
    const fourxx = await callProxy(origin, "fourxx");
    assert(fourxx.status === 200 && counts.get("fourxx") === 2, "4xx 策略应按配置重试");

    scenarios.set("fivexx", [errorResponse(500, "server_error", "temporary failure"), successResponse()]);
    counts.delete("fivexx");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      http_5xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    });
    const fivexx = await callProxy(origin, "fivexx");
    assert(fivexx.status === 200 && counts.get("fivexx") === 2, "5xx 策略应按配置重试");

    scenarios.set("error-message-fallback", [
      jsonErrorResponse("temporary fallback message"),
      successResponse(),
    ]);
    counts.delete("error-message-fallback");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      error_message_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    });
    const errorMessageFallback = await callProxy(origin, "error-message-fallback");
    assert(
      errorMessageFallback.status === 200 && counts.get("error-message-fallback") === 2,
      "开启 error.message 兜底后应重试无状态 JSON 错误",
    );
    assert(
      !errorMessageFallback.body.includes("temporary fallback message") &&
        errorMessageFallback.body.includes("policy success"),
      "error.message 兜底成功后不得泄漏第一次错误正文",
    );

    scenarios.set("error-message-nested", [
      jsonErrorResponse("nested fallback message", { nested: true }),
      successResponse(),
    ]);
    counts.delete("error-message-nested");
    const nestedFallback = await callProxy(origin, "error-message-nested");
    assert(
      nestedFallback.status === 200 && counts.get("error-message-nested") === 2,
      "error.message 兜底应识别 response.error.message",
    );

    for (const [caseName, payload] of [
      ["error-message-top-level-negative", { message: "top-level message must pass through" }],
      ["error-message-arbitrary-nested-negative", {
        metadata: { error: { message: "arbitrary nested message must pass through" } },
      }],
    ]) {
      scenarios.set(caseName, [{
        status: 200,
        headers: { "content-type": "application/json; charset=utf-8" },
        body: JSON.stringify(payload),
      }, successResponse()]);
      counts.delete(caseName);
      const unsupportedErrorShape = await callProxy(origin, caseName);
      assert(
        unsupportedErrorShape.status === 200 && counts.get(caseName) === 1,
        "error.message 兜底不得匹配顶层 message 或任意嵌套路径",
      );
      assert(
        unsupportedErrorShape.body.includes("must pass through"),
        "不支持的错误结构应原样透传而不是重放",
      );
    }

    scenarios.set("error-message-exhausted", [
      jsonErrorResponse("final fallback message"),
      jsonErrorResponse("final fallback message"),
    ]);
    counts.delete("error-message-exhausted");
    const exhaustedFallback = await callProxy(origin, "error-message-exhausted");
    assert(
      exhaustedFallback.status === 200 &&
        exhaustedFallback.body.includes("final fallback message") &&
        counts.get("error-message-exhausted") === 2,
      "error.message 兜底耗尽后应透传最后一次 JSON 错误",
    );

    for (const eventType of ["response.failed", "error"]) {
      const caseName = `error-message-sse-${eventType.replace(".", "-")}`;
      scenarios.set(caseName, [
        errorMessageSseResponse(`temporary ${eventType} message`, { eventType }),
        successResponse(),
      ]);
      counts.delete(caseName);
      const result = await callProxy(origin, caseName, { stream: true });
      assert(
        result.status === 200 && counts.get(caseName) === 2,
        `SSE ${eventType} 中的 error.message 应触发内部重试`,
      );
      assert(
        result.body.includes("policy success") && !result.body.includes(`temporary ${eventType} message`),
        `SSE ${eventType} 重试成功后不得泄漏第一次错误事件`,
      );
    }

    scenarios.set("error-message-after-progress", [
      errorMessageSseResponse("must not replay after output", {
        eventType: "response.failed",
        includeProgress: true,
      }),
      successResponse(),
    ]);
    counts.delete("error-message-after-progress");
    const errorMessageAfterProgress = await callProxy(origin, "error-message-after-progress", { stream: true });
    assert(
      errorMessageAfterProgress.status === 200 && counts.get("error-message-after-progress") === 1,
      "已经向客户端写出有效内容后不得重放 error.message 响应",
    );
    assert(
      errorMessageAfterProgress.body.includes("visible-before-error") &&
        errorMessageAfterProgress.body.includes("must not replay after output"),
      "禁止重放时应原样保留第一次流式响应",
    );

    scenarios.set("capacity-dedicated-budget", [capacityResponse(), successResponse()]);
    counts.delete("capacity-dedicated-budget");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      capacity_error_action: "pass_through",
      capacity_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    });
    const capacityDedicatedBudget = await callProxy(origin, "capacity-dedicated-budget");
    assert(
      capacityDedicatedBudget.status === 200 && counts.get("capacity-dedicated-budget") === 2,
      "Capacity 应使用独立配置预算，不受 guard_retry_attempts=0 影响",
    );

    scenarios.set("429-dedicated-budget", [errorResponse(429, "rate_limit_error", "try later"), successResponse()]);
    counts.delete("429-dedicated-budget");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      http_429_action: "pass_through",
      http_429_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    });
    const rateLimitDedicatedBudget = await callProxy(origin, "429-dedicated-budget");
    assert(
      rateLimitDedicatedBudget.status === 200 && counts.get("429-dedicated-budget") === 2,
      "HTTP 429 应使用独立配置预算，不受 guard_retry_attempts=0 影响",
    );

    scenarios.set("fivexx-count", [
      errorResponse(500, "server_error", "temporary failure one"),
      errorResponse(500, "server_error", "temporary failure two"),
      successResponse(),
    ]);
    counts.delete("fivexx-count");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      http_5xx_retry: { enabled: true, max_retries: 2, interval_ms: 0 },
    });
    const fivexxCount = await callProxy(origin, "fivexx-count");
    assert(fivexxCount.status === 200 && counts.get("fivexx-count") === 3, "5xx 策略应采用配置的重试次数");

    const exhaustedFirst = errorResponse(500, "server_error", "temporary failure before exhaustion");
    const exhaustedLast = errorResponse(501, "server_error", "final upstream body after exhaustion");
    scenarios.set("fivexx-exhausted", [exhaustedFirst, exhaustedLast]);
    counts.delete("fivexx-exhausted");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      http_5xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    });
    const fivexxExhausted = await callProxy(origin, "fivexx-exhausted");
    assert(
      fivexxExhausted.status === 501 &&
        fivexxExhausted.body === exhaustedLast.body &&
        counts.get("fivexx-exhausted") === 2,
      "5xx 预算耗尽后应原样透传最后一次上游状态和正文",
    );

    scenarios.set("mixed-policy-budgets", [
      errorResponse(500, "server_error", "temporary failure"),
      errorResponse(418, "client_error", "teapot"),
      successResponse(),
    ]);
    counts.delete("mixed-policy-budgets");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      http_4xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
      http_5xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    });
    const mixedPolicyBudgets = await callProxy(origin, "mixed-policy-budgets");
    assert(
      mixedPolicyBudgets.status === 200 && counts.get("mixed-policy-budgets") === 3,
      "4xx 与 5xx 策略应分别使用独立重试预算",
    );
    const mixedAnalyticsResponse = await fetch(
      `${origin}/__codex_retry_gateway/api/analytics/reasoning`,
      { cache: "no-store" },
    );
    const mixedAnalytics = await mixedAnalyticsResponse.json();
    const mixedSamples = (mixedAnalytics.recent_samples || []).filter((sample) =>
      `${sample.request_payload_excerpt || ""}`.includes("mixed-policy-budgets"),
    );
    const mixed4xxSample = mixedSamples.find((sample) => sample.policy_trigger === "http_4xx");
    assert(mixed4xxSample?.retry_budget_used === 0, "4xx 样本应从自己的独立预算 0 开始计数");
    assert(mixed4xxSample?.retry_budget_remaining === 1, "4xx 样本应记录自己的独立剩余额度");

    scenarios.set("dedicated-then-timeout", [
      errorResponse(500, "server_error", "retry before first progress timeout"),
      { ...successResponse(), delayBodyMs: 180 },
    ]);
    counts.delete("dedicated-then-timeout");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 1,
      http_5xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
      latency_guard: {
        enabled: true,
        first_progress_timeout_ms: 50,
        first_progress_action: "return_502",
        total_timeout_ms: 0,
      },
    });
    const dedicatedThenTimeout = await callProxy(origin, "dedicated-then-timeout");
    assert(
      dedicatedThenTimeout.status === 502 && counts.get("dedicated-then-timeout") === 2,
      "独立 5xx 重试后的首 progress 超时应返回 502",
    );
    const timeoutAnalytics = await fetch(
      `${origin}/__codex_retry_gateway/api/analytics/reasoning`,
      { cache: "no-store" },
    ).then((response) => response.json());
    const timeoutSample = (timeoutAnalytics.recent_samples || []).find((sample) =>
      `${sample.request_payload_excerpt || ""}`.includes("dedicated-then-timeout") &&
      sample.policy_trigger === "first_progress_timeout",
    );
    assert(timeoutSample?.retry_budget_used === 0, "超时样本应记录尚未使用的 guard 预算");
    assert(timeoutSample?.retry_budget_remaining === 1, "超时样本应记录完整剩余 guard 预算");

    scenarios.set("disabled", [errorResponse(500, "server_error", "pass through")]);
    counts.delete("disabled");
    await updateConfig(origin, basePolicyConfig);
    const disabled = await callProxy(origin, "disabled");
    assert(disabled.status === 500 && counts.get("disabled") === 1, "关闭 5xx 策略后应原样透传且不重试");

    const transportDisabledMetricsBefore = (await readStatus(origin)).metrics;
    scenarios.set("transport-disabled", [transportError(), successResponse()]);
    counts.delete("transport-disabled");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: false, max_retries: 3, interval_ms: 0 },
    });
    const transportDisabled = await callProxy(origin, "transport-disabled");
    const transportDisabledMetricsAfter = (await readStatus(origin)).metrics;
    assert(
      transportDisabled.status === 502 &&
        transportDisabled.body.includes('"code":"upstream_fetch_failed"') &&
        counts.get("transport-disabled") === 1,
      "关闭上游不可用策略后 transport 失败不得隐藏重试，应稳定返回 502",
    );
    assert(
      transportDisabledMetricsAfter.total_proxy_request_count ===
        transportDisabledMetricsBefore.total_proxy_request_count + 1 &&
        transportDisabledMetricsAfter.failed_proxy_request_count ===
          transportDisabledMetricsBefore.failed_proxy_request_count + 1 &&
        transportDisabledMetricsAfter.inspected_response_count ===
          transportDisabledMetricsBefore.inspected_response_count,
      "关闭策略的 transport attempt 必须计入 failed 而不是 inspected",
    );

    scenarios.set("transport-configured-retry", [transportError(), successResponse()]);
    counts.delete("transport-configured-retry");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 40 },
    });
    const transportConfiguredRetry = await callProxy(origin, "transport-configured-retry");
    assert(
      transportConfiguredRetry.status === 200 &&
        counts.get("transport-configured-retry") === 2 &&
        transportConfiguredRetry.elapsedMs >= 25,
      "开启上游不可用策略后 transport 失败应按配置间隔重试一次",
    );
    const transportConfiguredLinks = await readRequestLinks(origin);
    const transportConfiguredEntry = findRequestLinkByCase(
      transportConfiguredLinks,
      "transport-configured-retry",
    );
    assert(
      transportConfiguredEntry?.attempt_count === 2 &&
        transportConfiguredEntry?.retry_count === 1 &&
        transportConfiguredEntry?.status === "completed",
      "transport 策略重试成功应记录两个真实 attempt 和一次 retry",
    );
    const transportConfiguredDetail = await readRequestLinkDetail(
      origin,
      transportConfiguredEntry.seq,
    );
    assert(
      transportConfiguredDetail.attempts?.[0]?.final_action ===
        "upstream_unavailable_internal_retry" &&
        transportConfiguredDetail.attempts?.[0]?.client_http_status === null,
      "transport 失败 attempt 应记录上游不可用内部重试且不伪造 HTTP 状态",
    );

    scenarios.set("transport-configured-budget", [
      transportError(),
      transportError(),
      successResponse(),
    ]);
    counts.delete("transport-configured-budget");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 2, interval_ms: 0 },
    });
    const transportConfiguredBudget = await callProxy(origin, "transport-configured-budget");
    assert(
      transportConfiguredBudget.status === 200 &&
        counts.get("transport-configured-budget") === 3,
      "transport 失败应严格采用上游不可用策略配置的重试次数",
    );
    const transportBudgetLinks = await readRequestLinks(origin);
    const transportBudgetEntry = findRequestLinkByCase(
      transportBudgetLinks,
      "transport-configured-budget",
    );
    assert(
      transportBudgetEntry?.attempt_count === 3 && transportBudgetEntry?.retry_count === 2,
      "max_retries=2 应记录三个真实 attempt 和两次 retry",
    );

    const transportExhaustedMetricsBefore = (await readStatus(origin)).metrics;
    scenarios.set("transport-exhausted", [transportError(), transportError(), successResponse()]);
    counts.delete("transport-exhausted");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
    });
    const transportExhausted = await callProxy(origin, "transport-exhausted");
    const transportExhaustedMetricsAfter = (await readStatus(origin)).metrics;
    assert(
      transportExhausted.status === 502 &&
        transportExhausted.body.includes('"code":"upstream_fetch_failed"') &&
        counts.get("transport-exhausted") === 2,
      "transport 重试耗尽后应返回 502 且不得继续隐藏第三次请求",
    );
    assert(
      transportExhaustedMetricsAfter.total_proxy_request_count ===
        transportExhaustedMetricsBefore.total_proxy_request_count + 2 &&
        transportExhaustedMetricsAfter.failed_proxy_request_count ===
          transportExhaustedMetricsBefore.failed_proxy_request_count + 2 &&
        transportExhaustedMetricsAfter.inspected_response_count ===
          transportExhaustedMetricsBefore.inspected_response_count &&
        transportExhaustedMetricsAfter.upstream_unavailable_retry_count ===
          transportExhaustedMetricsBefore.upstream_unavailable_retry_count + 1,
      "transport 重试耗尽应按真实 attempt 维护 failed/inspected/retry 计数",
    );

    scenarios.set("transport-outside-endpoints", [transportError(), successResponse()]);
    counts.delete("transport-outside-endpoints");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 2, interval_ms: 0 },
    });
    const transportOutsideEndpoints = await callProxy(origin, "transport-outside-endpoints", {
      path: "/v1/models",
    });
    assert(
      transportOutsideEndpoints.status === 502 &&
        counts.get("transport-outside-endpoints") === 1,
      "endpoints 列表外的 transport 失败不得套用上游不可用重试策略",
    );

    const transportDisconnectMetricsBefore = (await readStatus(origin)).metrics;
    scenarios.set("transport-retry-wait-disconnect", [transportError(), successResponse()]);
    counts.delete("transport-retry-wait-disconnect");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 300 },
    });
    const transportDisconnectController = new AbortController();
    const transportDisconnectRequest = fetch(
      `${origin}/responses?case=transport-retry-wait-disconnect`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          model: "gpt-test",
          stream: false,
          input: "transport-retry-wait-disconnect",
        }),
        signal: transportDisconnectController.signal,
      },
    ).then(
      () => null,
      (error) => error,
    );
    const transportDisconnectTriggerDeadline = Date.now() + 3000;
    let transportDisconnectTriggerObserved = false;
    while (
      !transportDisconnectTriggerObserved &&
      Date.now() < transportDisconnectTriggerDeadline
    ) {
      const currentMetrics = (await readStatus(origin)).metrics;
      transportDisconnectTriggerObserved =
        currentMetrics.upstream_unavailable_trigger_count ===
        transportDisconnectMetricsBefore.upstream_unavailable_trigger_count + 1;
      if (!transportDisconnectTriggerObserved) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    }
    assert(
      transportDisconnectTriggerObserved,
      "transport 断连夹具应先进入上游不可用重试等待",
    );
    transportDisconnectController.abort();
    const transportDisconnectError = await transportDisconnectRequest;
    assert(transportDisconnectError?.name === "AbortError", "transport 等待中取消应收到 AbortError");
    await new Promise((resolve) => setTimeout(resolve, 350));
    const transportDisconnectMetricsAfter = (await readStatus(origin)).metrics;
    assert(
      counts.get("transport-retry-wait-disconnect") === 1 &&
        transportDisconnectMetricsAfter.total_proxy_request_count ===
          transportDisconnectMetricsBefore.total_proxy_request_count + 1 &&
        transportDisconnectMetricsAfter.failed_proxy_request_count ===
          transportDisconnectMetricsBefore.failed_proxy_request_count + 1 &&
        transportDisconnectMetricsAfter.inspected_response_count ===
          transportDisconnectMetricsBefore.inspected_response_count &&
        transportDisconnectMetricsAfter.upstream_unavailable_retry_count ===
          transportDisconnectMetricsBefore.upstream_unavailable_retry_count,
      "transport 重试等待中断连不得派发新 attempt 或误增 inspected/retry",
    );
    const transportDisconnectLinks = await readRequestLinks(origin);
    const transportDisconnectEntry = findRequestLinkByCase(
      transportDisconnectLinks,
      "transport-retry-wait-disconnect",
    );
    assert(
      transportDisconnectEntry?.attempt_count === 1 &&
        transportDisconnectEntry?.retry_count === 0 &&
        transportDisconnectEntry?.final_action === "client_disconnected",
      "transport 重试等待中断连应以单个失败 attempt 收口",
    );

    const transportDeadlineMetricsBefore = (await readStatus(origin)).metrics;
    scenarios.set("transport-retry-total-deadline", [transportError(), successResponse()]);
    counts.delete("transport-retry-total-deadline");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 300 },
      latency_guard: {
        enabled: true,
        first_progress_timeout_ms: 0,
        first_progress_action: "return_502",
        total_timeout_ms: 80,
      },
    });
    const transportDeadline = await callProxy(origin, "transport-retry-total-deadline");
    const transportDeadlineMetricsAfter = (await readStatus(origin)).metrics;
    assert(
      transportDeadline.status === 502 &&
        transportDeadline.body.includes("upstream_fetch_failed") &&
        counts.get("transport-retry-total-deadline") === 1,
      "transport 重试间隔超出剩余总 deadline 时应停止派发并返回稳定 502",
    );
    assert(
      transportDeadlineMetricsAfter.total_proxy_request_count ===
        transportDeadlineMetricsBefore.total_proxy_request_count + 1 &&
        transportDeadlineMetricsAfter.failed_proxy_request_count ===
          transportDeadlineMetricsBefore.failed_proxy_request_count + 1 &&
        transportDeadlineMetricsAfter.inspected_response_count ===
          transportDeadlineMetricsBefore.inspected_response_count &&
        transportDeadlineMetricsAfter.upstream_unavailable_retry_count ===
          transportDeadlineMetricsBefore.upstream_unavailable_retry_count,
      "transport 重试无法落在总 deadline 内时不得伪造 inspected、retry 或第二个 attempt",
    );

    const transportFirstProgressMetricsBefore = (await readStatus(origin)).metrics;
    scenarios.set("transport-retry-first-progress-window", [transportError(), successResponse()]);
    counts.delete("transport-retry-first-progress-window");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 1,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 300 },
      latency_guard: {
        enabled: true,
        first_progress_timeout_ms: 50,
        first_progress_action: "retry_then_502",
        total_timeout_ms: 0,
      },
    });
    const transportFirstProgressController = new AbortController();
    const transportFirstProgressTimeout = setTimeout(
      () => transportFirstProgressController.abort(),
      1500,
    );
    let transportFirstProgress;
    try {
      transportFirstProgress = await callProxy(origin, "transport-retry-first-progress-window", {
        signal: transportFirstProgressController.signal,
      });
    } finally {
      clearTimeout(transportFirstProgressTimeout);
    }
    const transportFirstProgressMetricsAfter = (await readStatus(origin)).metrics;
    assert(
      transportFirstProgress.status === 200 &&
        transportFirstProgress.elapsedMs >= 250 &&
        counts.get("transport-retry-first-progress-window") === 2,
      "transport attempt 结束后首 progress 计时不得中断配置化重试等待",
    );
    assert(
      transportFirstProgressMetricsAfter.failed_proxy_request_count ===
        transportFirstProgressMetricsBefore.failed_proxy_request_count + 1 &&
        transportFirstProgressMetricsAfter.inspected_response_count ===
          transportFirstProgressMetricsBefore.inspected_response_count + 1 &&
        transportFirstProgressMetricsAfter.upstream_unavailable_retry_count ===
          transportFirstProgressMetricsBefore.upstream_unavailable_retry_count + 1 &&
        transportFirstProgressMetricsAfter.timeout_retry_count ===
          transportFirstProgressMetricsBefore.timeout_retry_count,
      "transport 策略等待不得误消耗首 progress timeout retry",
    );

    const disconnectMetricsBefore = (await readStatus(origin)).metrics;
    scenarios.set("unavailable-retry-wait-disconnect", [
      errorResponse(503, "api_error", "Service temporarily unavailable"),
      successResponse(),
    ]);
    counts.delete("unavailable-retry-wait-disconnect");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 300 },
    });
    const disconnectController = new AbortController();
    const disconnectRequest = fetch(
      `${origin}/responses?case=unavailable-retry-wait-disconnect`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          model: "gpt-test",
          stream: false,
          input: "unavailable-retry-wait-disconnect",
        }),
        signal: disconnectController.signal,
      },
    ).then(
      () => null,
      (error) => error,
    );
    const disconnectTriggerDeadline = Date.now() + 3000;
    let disconnectTriggerObserved = false;
    while (!disconnectTriggerObserved && Date.now() < disconnectTriggerDeadline) {
      const currentMetrics = (await readStatus(origin)).metrics;
      disconnectTriggerObserved =
        currentMetrics.upstream_unavailable_trigger_count ===
        disconnectMetricsBefore.upstream_unavailable_trigger_count + 1;
      if (!disconnectTriggerObserved) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    }
    assert(disconnectTriggerObserved, "断连夹具应先进入上游不可用重试等待");
    disconnectController.abort();
    const disconnectError = await disconnectRequest;
    assert(disconnectError?.name === "AbortError", "客户端主动取消应收到 AbortError");
    await new Promise((resolve) => setTimeout(resolve, 350));

    const disconnectAnalytics = await fetch(
      `${origin}/__codex_retry_gateway/api/analytics/reasoning`,
      { cache: "no-store" },
    ).then((response) => response.json());
    const disconnectSample = (disconnectAnalytics.recent_samples || []).find((sample) =>
      `${sample.request_payload_excerpt || ""}`.includes("unavailable-retry-wait-disconnect"),
    );
    const disconnectMetricsAfter = (await readStatus(origin)).metrics;
    assert(
      disconnectSample?.final_action === "client_disconnected" &&
        disconnectSample?.policy_trigger === "upstream_unavailable",
      "重试等待中断连应按原策略命中和 client_disconnected 收口",
    );
    assert(counts.get("unavailable-retry-wait-disconnect") === 1, "断连后不得派发第二次上游请求");
    assert(
      disconnectMetricsAfter.total_proxy_request_count ===
        disconnectMetricsBefore.total_proxy_request_count + 1 &&
        disconnectMetricsAfter.inspected_response_count ===
          disconnectMetricsBefore.inspected_response_count + 1 &&
        disconnectMetricsAfter.failed_proxy_request_count ===
          disconnectMetricsBefore.failed_proxy_request_count &&
        disconnectMetricsAfter.upstream_unavailable_retry_count ===
          disconnectMetricsBefore.upstream_unavailable_retry_count &&
        disconnectMetricsAfter.active_proxy_request_count ===
          disconnectMetricsBefore.active_proxy_request_count,
      "重试等待中断连不得增加 retry、failed、额外 attempt 或 active 计数",
    );

    scenarios.set("rate-limit", [errorResponse(429, "rate_limit", "too many requests"), successResponse()]);
    counts.delete("rate-limit");
    await updateConfig(origin, {
      ...basePolicyConfig,
      http_4xx_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
      http_429_action: "pass_through",
    });
    const rateLimit = await callProxy(origin, "rate-limit");
    assert(rateLimit.status === 429 && counts.get("rate-limit") === 1, "HTTP 429 应优先使用现有限流策略");

    scenarios.set("capacity", [capacityResponse(), successResponse()]);
    counts.delete("capacity");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 1,
      capacity_error_action: "retry_then_pass_through",
    });
    const capacity = await callProxy(origin, "capacity");
    assert(capacity.status === 200 && counts.get("capacity") === 2, "Capacity 默认应直接进行内部重新请求");

    const structuredCapacityMetricsBefore = (await readStatus(origin)).metrics;
    for (const code of ["server_is_overloaded", "slow_down"]) {
      const caseName = `capacity-http-code-${code}`;
      scenarios.set(caseName, [capacityCodeResponse(code), successResponse()]);
      counts.delete(caseName);
      const result = await callProxy(origin, caseName);
      assert(
        result.status === 200 && counts.get(caseName) === 2,
        `HTTP 503 ${code} 应按 Capacity 策略内部重试`,
      );
      assert(!result.body.includes("temporary model overload"), `${code} 重试成功后不得泄漏首次错误正文`);
    }

    for (const code of ["server_is_overloaded", "slow_down"]) {
      const caseName = `capacity-sse-code-${code}`;
      scenarios.set(caseName, [capacitySseResponse(code), successResponse()]);
      counts.delete(caseName);
      const result = await callProxy(origin, caseName, { stream: true });
      assert(
        result.status === 200 && counts.get(caseName) === 2,
        `HTTP 200 SSE response.failed ${code} 应按 Capacity 策略内部重试`,
      );
      assert(!result.body.includes("response.failed"), `${code} 重试成功后不得向客户端泄漏失败事件`);
      assert(result.body.includes("policy success"), `${code} 重试成功后应返回第二次响应`);
    }

    const structuredCapacityMetricsAfter = (await readStatus(origin)).metrics;
    assert(
      structuredCapacityMetricsAfter.capacity_trigger_count ===
        structuredCapacityMetricsBefore.capacity_trigger_count + 4,
      "四个结构化 Capacity 场景都应计入触发次数",
    );
    assert(
      structuredCapacityMetricsAfter.capacity_retry_count ===
        structuredCapacityMetricsBefore.capacity_retry_count + 4,
      "四个结构化 Capacity 场景都应计入内部重试次数",
    );
    const structuredCapacityAnalytics = await fetch(
      `${origin}/__codex_retry_gateway/api/analytics/reasoning`,
      { cache: "no-store" },
    ).then((response) => response.json());
    for (const code of ["server_is_overloaded", "slow_down"]) {
      const caseName = `capacity-sse-code-${code}`;
      const retrySample = (structuredCapacityAnalytics.recent_samples || []).find((sample) =>
        `${sample.request_payload_excerpt || ""}`.includes(caseName) &&
        sample.final_action === "capacity_internal_retry",
      );
      assert(retrySample?.policy_trigger === "capacity", `${code} SSE 样本应记录 Capacity 分类`);
      assert(retrySample?.failure_summary?.code === code, `${code} SSE 样本应保留结构化错误码`);
    }
    const structuredCapacityLogs = await fetch(
      `${origin}/__codex_retry_gateway/api/logs`,
      { cache: "no-store" },
    ).then((response) => response.json());
    assert(
      (structuredCapacityLogs.entries || []).some((entry) =>
        `${entry.message || ""}`.includes(
          "[upstream-capacity] stream path=/responses status=200 action=internal_retry",
        ),
      ),
      "SSE Capacity 内部重试应写入 stream 分类日志",
    );

    scenarios.set("capacity-http-code-near-miss", [
      capacityCodeResponse("SERVER_IS_OVERLOADED"),
      successResponse(),
    ]);
    counts.delete("capacity-http-code-near-miss");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 1,
      capacity_error_action: "retry_then_pass_through",
    });
    const capacityCodeNearMiss = await callProxy(origin, "capacity-http-code-near-miss");
    assert(
      capacityCodeNearMiss.status === 503 && counts.get("capacity-http-code-near-miss") === 1,
      "非精确结构化错误码不得误触发 Capacity 重试",
    );

    scenarios.set("capacity-sse-exhausted", [capacitySseResponse("server_is_overloaded")]);
    counts.delete("capacity-sse-exhausted");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 0,
      capacity_error_action: "retry_then_pass_through",
    });
    const capacitySseExhausted = await callProxy(origin, "capacity-sse-exhausted", { stream: true });
    assert(
      capacitySseExhausted.status === 200 && counts.get("capacity-sse-exhausted") === 1,
      "SSE Capacity 预算耗尽后不得重复派发",
    );
    assert(
      capacitySseExhausted.body.includes("response.failed") &&
        capacitySseExhausted.body.includes("server_is_overloaded"),
      "SSE Capacity 预算耗尽后应原样透传失败事件",
    );

    scenarios.set("capacity-sse-return-502", [capacitySseResponse("slow_down")]);
    counts.delete("capacity-sse-return-502");
    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 1,
      capacity_error_action: "return_502",
    });
    const capacitySseReturn502 = await callProxy(origin, "capacity-sse-return-502", { stream: true });
    assert(
      capacitySseReturn502.status === 502 && counts.get("capacity-sse-return-502") === 1,
      "SSE Capacity 的 return_502 动作应直接返回 gateway 502",
    );
    assert(
      capacitySseReturn502.body.includes("upstream_capacity_policy_triggered") &&
        !capacitySseReturn502.body.includes("response.failed"),
      "SSE Capacity 转换 502 时应返回稳定错误码且不泄漏失败事件",
    );

    await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 1,
      capacity_error_action: "retry_then_pass_through",
    });

    scenarios.set("capacity-structured-task-complete", [
      {
        status: 503,
        headers: { "content-type": "application/json; charset=utf-8" },
        body: JSON.stringify({
          type: "task_complete",
          error: {
            message: "Selected model is at capacity. Please try a different model.",
            codex_error_info: "server_overloaded",
          },
        }),
      },
      successResponse(),
    ]);
    counts.delete("capacity-structured-task-complete");
    const structuredCapacity = await callProxy(origin, "capacity-structured-task-complete");
    assert(
      structuredCapacity.status === 200 && counts.get("capacity-structured-task-complete") === 2,
      "结构化 task_complete Capacity 正文应沿用默认内部重试",
    );

    scenarios.set("capacity-priority", [capacityResponse(), successResponse()]);
    counts.delete("capacity-priority");
    await updateConfig(origin, {
      ...basePolicyConfig,
      upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
      capacity_error_action: "return_502",
    });
    const capacityPriority = await callProxy(origin, "capacity-priority");
    assert(capacityPriority.status === 502, "Capacity 应优先于上游不可用策略");
    assert(counts.get("capacity-priority") === 1, "Capacity 优先时不应再触发上游不可用重试");
    assert(capacityPriority.body.includes("upstream_capacity_policy_triggered"), "Capacity 502 应保留稳定错误码");

    const requestLinks = await readRequestLinks(origin);
    for (const [caseName, trigger] of [
      ["unavailable", "upstream_unavailable"],
      ["unavailable-priority", "upstream_unavailable"],
      ["fourxx", "http_4xx"],
      ["fivexx", "http_5xx"],
      ["error-message-fallback", "error_message"],
      ["capacity-dedicated-budget", "capacity"],
      ["429-dedicated-budget", "http_429"],
    ]) {
      const entry = findRequestLinkByCase(requestLinks, caseName);
      assert(entry?.status === "completed", `${trigger} 重试成功后请求链接应标记 completed`);
      assert(entry?.attempt_count === 2 && entry?.retry_count === 1, `${trigger} 应记录两次 attempt 和一次 retry`);
      const detail = await readRequestLinkDetail(origin, entry.seq);
      assert(
        detail.attempts?.[0]?.final_action === `${trigger}_internal_retry`,
        `${trigger} 首次 attempt 应记录内部重试动作`,
      );
      assert(detail.attempts?.[1]?.client_http_status === 200, `${trigger} 最终 attempt 应记录客户端 200`);
      if (caseName === "unavailable") {
        const firstFinishedAtMs = Date.parse(detail.attempts?.[0]?.finished_at || "");
        const secondStartedAtMs = Date.parse(detail.attempts?.[1]?.started_at || "");
        assert(
          Number.isFinite(firstFinishedAtMs) &&
            Number.isFinite(secondStartedAtMs) &&
            secondStartedAtMs - firstFinishedAtMs >= 25,
          "固定重试间隔应位于两次 attempt 之间，不能计入第一次 attempt 时长",
        );
      }
    }

    const exhaustedEntry = findRequestLinkByCase(requestLinks, "fivexx-exhausted");
    assert(exhaustedEntry?.status === "failed", "5xx 耗尽透传后请求链接应标记 failed");
    assert(exhaustedEntry?.attempt_count === 2 && exhaustedEntry?.retry_count === 1, "5xx 耗尽应记录一次 retry");
    assert(exhaustedEntry?.final_action === "http_5xx_passed_through", "5xx 耗尽应保留透传终态动作");
    const exhaustedDetail = await readRequestLinkDetail(origin, exhaustedEntry.seq);
    assert(
      exhaustedDetail.attempts?.[0]?.final_action === "http_5xx_internal_retry" &&
        exhaustedDetail.attempts?.[1]?.final_action === "http_5xx_passed_through",
      "5xx 耗尽详情应区分内部重试与最终透传 attempt",
    );

    const errorMessageExhaustedEntry = findRequestLinkByCase(requestLinks, "error-message-exhausted");
    assert(errorMessageExhaustedEntry?.status === "failed", "error.message 兜底耗尽后请求链接应标记 failed");
    assert(
      errorMessageExhaustedEntry?.final_action === "error_message_passed_through",
      "error.message 兜底耗尽应保留透传终态动作",
    );

    const disconnectEntry = findRequestLinkByCase(requestLinks, "unavailable-retry-wait-disconnect");
    assert(disconnectEntry?.status === "failed", "重试等待中断连的请求链接应标记 failed");
    assert(
      disconnectEntry?.attempt_count === 1 &&
        disconnectEntry?.retry_count === 0 &&
        disconnectEntry?.final_action === "client_disconnected",
      "重试等待中断连不得伪造第二个 attempt 或 retry",
    );

    const capacitySseExhaustedEntry = findRequestLinkByCase(requestLinks, "capacity-sse-exhausted");
    assert(
      capacitySseExhaustedEntry?.status === "failed" &&
        capacitySseExhaustedEntry?.final_action === "capacity_passed_through",
      "HTTP 200 response.failed 透传后，请求链接仍应按失败终态收口",
    );

    const statusResponse = await fetch(`${origin}/__codex_retry_gateway/api/status`, { cache: "no-store" });
    const statusPayload = await statusResponse.json();
    assert(statusResponse.status === 200, "状态 API 应可读取新策略");
    assertAttemptInvariant(statusPayload.metrics, "全部错误策略与 transport 场景结束后");
    assert(statusPayload.config?.capacity_retry, "状态 API 应返回 Capacity 独立策略");
    assert(statusPayload.config?.http_429_retry, "状态 API 应返回 HTTP 429 独立策略");
    assert(statusPayload.config?.upstream_unavailable_retry?.max_retries === 1, "状态 API 应返回上游不可用策略");
    assert(statusPayload.config?.http_4xx_retry && statusPayload.config?.http_5xx_retry, "状态 API 应返回 4xx/5xx 策略");
    assert(statusPayload.config?.error_message_retry, "状态 API 应返回 error.message 兜底策略");

    const partialConfig = await updateConfig(origin, {
      http_5xx_retry: { enabled: true, max_retries: 2, interval_ms: 15 },
    });
    const partialConfigDisabled = await updateConfig(origin, {
      http_5xx_retry: { enabled: false },
    });
    assert(partialConfig.http_5xx_retry?.max_retries === 2, "配置 API 应保存 5xx 重试次数");
    assert(partialConfigDisabled.http_5xx_retry?.enabled === false, "配置 API 应支持单独关闭 5xx 重试");
    assert(partialConfigDisabled.http_5xx_retry?.max_retries === 2, "部分更新不应清空已有重试次数");
    assert(partialConfigDisabled.http_5xx_retry?.interval_ms === 15, "部分更新不应清空已有重试间隔");

    const partialErrorMessageConfig = await updateConfig(origin, {
      error_message_retry: { enabled: true, max_retries: 2, interval_ms: 25 },
    });
    const partialErrorMessageDisabled = await updateConfig(origin, {
      error_message_retry: { enabled: false },
    });
    assert(partialErrorMessageConfig.error_message_retry?.max_retries === 2, "配置 API 应保存兜底重试次数");
    assert(partialErrorMessageDisabled.error_message_retry?.enabled === false, "配置 API 应支持单独关闭兜底重试");
    assert(partialErrorMessageDisabled.error_message_retry?.interval_ms === 25, "兜底策略部分更新不应清空间隔");

    const invalidConfigResponse = await fetch(`${origin}${managementConfigPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ http_4xx_retry: { max_retries: -1 } }),
    });
    const invalidConfigPayload = await invalidConfigResponse.json();
    assert(invalidConfigResponse.status === 400, "负数重试次数应返回配置错误");
    assert(invalidConfigPayload?.error?.code === "invalid_config", "非法策略应返回稳定 invalid_config 错误码");

    const invalidEnabledResponse = await fetch(`${origin}${managementConfigPath}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ http_5xx_retry: { enabled: "false" } }),
    });
    const invalidEnabledPayload = await invalidEnabledResponse.json();
    assert(invalidEnabledResponse.status === 400, "字符串 enabled 不应被误判为启用策略");
    assert(invalidEnabledPayload?.error?.code === "invalid_config", "非法 enabled 应返回稳定 invalid_config 错误码");

    const legacyActionConfig = await updateConfig(origin, {
      ...basePolicyConfig,
      guard_retry_attempts: 1,
      capacity_error_action: "return_502",
      http_429_action: "retry_then_502",
    });
    assert(
      legacyActionConfig.capacity_error_action === "return_502" &&
        legacyActionConfig.http_429_action === "retry_then_502",
      "旧动作 API 保存后应立即保留 502 语义",
    );
    await stopGateway(gateway);
    gateway = startGateway(configPath, logPath);
    await waitForHealth(`${origin}/__codex_retry_gateway/health`, gateway);
    const restartedLegacyStatus = await readStatus(origin);
    assert(
      restartedLegacyStatus.config?.capacity_error_action === "return_502",
      "旧 Capacity return_502 动作在重启后不得退化为透传",
    );
    assert(
      restartedLegacyStatus.config?.http_429_action === "retry_then_502",
      "旧 HTTP 429 retry_then_502 动作在重启后不得退化为耗尽透传",
    );

    scenarios.set("capacity-return-502-after-restart", [capacityResponse()]);
    counts.delete("capacity-return-502-after-restart");
    const capacityReturn502AfterRestart = await callProxy(origin, "capacity-return-502-after-restart");
    assert(
      capacityReturn502AfterRestart.status === 502 &&
        counts.get("capacity-return-502-after-restart") === 1,
      "旧 Capacity return_502 动作重启后仍应直接返回 gateway 502",
    );

    scenarios.set("429-retry-then-502-after-restart", [
      errorResponse(429, "rate_limit_error", "rate limited once"),
      errorResponse(429, "rate_limit_error", "rate limited twice"),
    ]);
    counts.delete("429-retry-then-502-after-restart");
    const http429RetryThen502AfterRestart = await callProxy(origin, "429-retry-then-502-after-restart");
    assert(
      http429RetryThen502AfterRestart.status === 502 &&
        counts.get("429-retry-then-502-after-restart") === 2,
      "旧 HTTP 429 retry_then_502 动作重启后仍应重试并在耗尽后返回 gateway 502",
    );

    const uiResponse = await fetch(`${origin}/__codex_retry_gateway/ui`, { cache: "no-store" });
    const html = await uiResponse.text();
    assert(uiResponse.status === 200, "管理页应可读取");
    for (const marker of [
      'id="capacityRetryEnabledInput"',
      'id="capacityRetryMaxRetriesInput"',
      'id="capacityRetryIntervalMsInput"',
      'id="http429RetryEnabledInput"',
      'id="http429RetryMaxRetriesInput"',
      'id="http429RetryIntervalMsInput"',
      'id="upstreamUnavailableRetryEnabledInput"',
      'id="upstreamUnavailableRetryMaxRetriesInput"',
      'id="upstreamUnavailableRetryIntervalMsInput"',
      'id="http4xxRetryEnabledInput"',
      'id="http4xxRetryMaxRetriesInput"',
      'id="http4xxRetryIntervalMsInput"',
      'id="http5xxRetryEnabledInput"',
      'id="http5xxRetryMaxRetriesInput"',
      'id="http5xxRetryIntervalMsInput"',
      'id="errorMessageRetryEnabledInput"',
      'id="errorMessageRetryMaxRetriesInput"',
      'id="errorMessageRetryIntervalMsInput"',
    ]) {
      assert(html.includes(marker), `管理页缺少统一错误重试控件: ${marker}`);
    }
    await verifyRetryPolicyUiBehavior(html, origin);

    process.stdout.write(`PASS upstream error policies on isolated port ${gatewayPort}\n`);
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
