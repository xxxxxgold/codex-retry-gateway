#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const gatewayRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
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

async function getGatewayTestPort() {
  const requestedPort = `${process.env.REQUEST_LINKS_TEST_PORT || ""}`.trim();
  if (!requestedPort) {
    return getFreePort();
  }
  if (!/^\d+$/.test(requestedPort)) {
    throw new Error("REQUEST_LINKS_TEST_PORT 必须是有效端口号");
  }
  const port = Number.parseInt(requestedPort, 10);
  if (port < 1 || port > 65535 || port === 4610) {
    throw new Error("REQUEST_LINKS_TEST_PORT 必须位于 1-65535 且不能使用 4610");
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

async function fetchWithTimeout(url, options = {}, timeoutMs = 5000) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timeoutId);
  }
}

function withTimeout(promise, timeoutMs, message) {
  let timeoutId = null;
  const guardedPromise = Promise.resolve(promise);
  // 超时后原始请求仍可能在清理阶段收口，提前挂接拒绝处理器避免二次未处理 rejection。
  void guardedPromise.catch(() => {});
  return Promise.race([
    guardedPromise,
    new Promise((_, reject) => {
      timeoutId = setTimeout(() => reject(new Error(message)), timeoutMs);
    }),
  ]).finally(() => {
    if (timeoutId !== null) {
      clearTimeout(timeoutId);
    }
  });
}

async function waitForHealth(url, child, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`隔离 gateway 提前退出:\n${child.getOutput()}`);
    }
    try {
      const response = await fetchWithTimeout(
        url,
        { cache: "no-store" },
        Math.min(1000, Math.max(1, deadline - Date.now())),
      );
      const payload = await withTimeout(
        response.json(),
        Math.min(1000, Math.max(1, deadline - Date.now())),
        "隔离 gateway 健康检查正文读取超时",
      );
      if (response.ok && payload?.ok === true) {
        assert(
          payload.process_id === child.pid,
          `健康检查命中了其他进程: expected=${child.pid} actual=${payload.process_id}`,
        );
        return;
      }
    } catch {
      // gateway 尚未完成监听时继续轮询。
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`等待隔离 gateway 健康检查超时:\n${child.getOutput()}`);
}

async function waitForChildExit(child, timeoutMs) {
  let timeoutId = null;
  try {
    await Promise.race([
      once(child, "exit"),
      new Promise((_, reject) => {
        timeoutId = setTimeout(
          () => reject(new Error("隔离 gateway 未能及时退出")),
          timeoutMs,
        );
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
    await waitForChildExit(child, 5000);
  } catch (error) {
    child.kill("SIGKILL");
    await waitForChildExit(child, 5000);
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

function buildRequestQuery(index) {
  return new URLSearchParams({
    api_key: `secret-api-key-${index}`,
    access_token: `secret-access-token-${index}`,
    authorization: `secret-authorization-${index}`,
    password: `secret-password-${index}`,
    secret: `secret-secret-${index}`,
    signature: `secret-signature-${index}`,
    sig: `secret-sig-${index}`,
    clientSecret: `secret-client-secret-${index}`,
    authToken: `secret-auth-token-${index}`,
    jwtToken: `secret-jwt-token-${index}`,
    view: "compact",
  });
}

function startPausedProxyRequest(origin, pathname, body, headers = {}) {
  let request = null;
  const responsePromise = new Promise((resolve, reject) => {
    let settled = false;
    const resolveOnce = (value) => {
      if (settled) {
        return;
      }
      settled = true;
      resolve(value);
    };
    const rejectOnce = (error) => {
      if (settled) {
        return;
      }
      settled = true;
      reject(error);
    };
    request = http.request(
      new URL(pathname, origin),
      {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "content-length": Buffer.byteLength(body),
          ...headers,
        },
      },
      (response) => {
        const chunks = [];
        let responseEnded = false;
        response.on("data", (chunk) => chunks.push(chunk));
        response.once("aborted", () => {
          rejectOnce(new Error("代理测试响应被上游中止"));
        });
        response.once("error", (error) => {
          rejectOnce(new Error(`代理测试响应失败: ${error?.code || error?.message || error}`));
        });
        response.once("close", () => {
          if (!responseEnded) {
            rejectOnce(new Error("代理测试响应在结束前关闭"));
          }
        });
        response.once("end", () => {
          responseEnded = true;
          resolveOnce({
            status: response.statusCode,
            body: Buffer.concat(chunks),
          });
        });
      },
    );
    request.once("error", (error) => {
      rejectOnce(new Error(`代理测试请求失败: ${error?.code || error?.message || error}`));
    });
  });
  // RED 阶段可能在请求仍暂停时提前失败，先挂接处理器避免清理连接触发未处理拒绝。
  void responsePromise.catch(() => {});
  return { request, responsePromise };
}

async function readRequestLinks(origin, limit = 100, timeoutMs = 5000) {
  const response = await fetchWithTimeout(
    `${origin}/__codex_retry_gateway/api/request-links?limit=${limit}`,
    { cache: "no-store" },
    timeoutMs,
  );
  const payload = await withTimeout(
    response.json(),
    timeoutMs,
    "请求链接 API 正文读取超时",
  );
  assert(response.status === 200 && payload?.ok === true, "请求链接 API 应可读取");
  return payload;
}

async function waitForRequestLink(origin, predicate, message, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const payload = await readRequestLinks(
      origin,
      100,
      Math.min(1000, Math.max(1, deadline - Date.now())),
    );
    const entry = payload.entries.find(predicate);
    if (entry) {
      return entry;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(message);
}

async function readRequestLinkDetail(origin, seq) {
  const response = await fetchWithTimeout(
    `${origin}/__codex_retry_gateway/api/request-links/${seq}`,
    { cache: "no-store" },
  );
  const payload = await withTimeout(
    response.json(),
    5000,
    `请求 ${seq} 详情 API 正文读取超时`,
  );
  assert(response.status === 200 && payload?.ok === true, `请求 ${seq} 详情 API 应返回 200`);
  return payload.entry;
}

async function run() {
  const holdMode = process.env.REQUEST_LINKS_TEST_HOLD === "1";
  const earlyStopMode = process.env.REQUEST_LINKS_TEST_STOP_BEFORE_READY === "1";
  assert(!earlyStopMode || holdMode, "提前 stop 回归模式必须同时启用 HOLD 模式");
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-request-links-"));
  let gateway = null;
  let passedGatewayPort = null;
  let releaseBrowserFixture = null;
  let releaseRunningFixture = null;
  let releaseHoldActiveFixture = null;
  let releaseRecoveredFixture = null;
  let markRunningFixtureStarted = null;
  let markRecoveredFixtureStarted = null;
  let fixtureStopRequested = false;
  let holdResponseReleased = false;
  let browserFixtureReleased = false;
  const maybeReleaseHoldFixture = () => {
    if (!fixtureStopRequested) {
      return;
    }
    if (!holdResponseReleased && releaseHoldActiveFixture) {
      const release = releaseHoldActiveFixture;
      releaseHoldActiveFixture = null;
      holdResponseReleased = true;
      release();
    }
    if (!browserFixtureReleased && releaseBrowserFixture) {
      const release = releaseBrowserFixture;
      releaseBrowserFixture = null;
      browserFixtureReleased = true;
      release();
    }
  };
  const runningFixtureStarted = new Promise((resolve) => {
    markRunningFixtureStarted = resolve;
  });
  const recoveredFixtureStarted = new Promise((resolve) => {
    markRecoveredFixtureStarted = resolve;
  });
  let retryFixtureAttemptCount = 0;
  let retryFailureFixtureAttemptCount = 0;
  let retryPassThroughFixtureAttemptCount = 0;
  const upstream = http.createServer((req, res) => {
    const requestPath = `${req.url || ""}`;
    const respondSuccess = (reasoningTokens = 4, options = {}) => {
      const usage = options.chat
        ? {
            prompt_tokens: 20,
            prompt_tokens_details: {
              cached_tokens: 12,
              cache_creation_input_tokens: 3,
            },
            completion_tokens: 10,
            completion_tokens_details: { reasoning_tokens: reasoningTokens },
            total_tokens: 30,
          }
        : {
            input_tokens: 20,
            input_tokens_details: {
              cached_tokens: 12,
              cache_creation_input_tokens: 3,
            },
            output_tokens: 10,
            total_tokens: 30,
            output_tokens_details: { reasoning_tokens: reasoningTokens },
          };
      if (options.omitTotal) {
        delete usage.total_tokens;
      }
      if (!res.headersSent) {
        res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
      }
      res.end(JSON.stringify({
        id: "response_fixture",
        model: "gpt-test-upstream",
        output: [
          {
            type: "message",
            content: [
              { type: "output_text", text: "RESPONSE_VISIBLE_SENTINEL" },
            ],
          },
        ],
        sensitive_echo: {
          access_token: "RESPONSE_ACCESS_TOKEN_SECRET",
          encrypted_content: "RESPONSE_ENCRYPTED_CONTENT_SECRET",
        },
        usage,
      }));
    };
    if (requestPath.includes("/upstream/request-099")) {
      res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8" });
      res.write("event: response.created\n");
      res.write(`data: ${JSON.stringify({
        type: "response.created",
        response: {
          id: "stream_response_fixture",
          usage: {
            input_tokens: 20,
            input_tokens_details: {
              cached_tokens: 12,
              cache_creation_input_tokens: 3,
            },
            output_tokens: 10,
            total_tokens: 30,
            output_tokens_details: { reasoning_tokens: 4 },
          },
        },
      })}\n\n`);
      res.write(`data: ${JSON.stringify({
        type: "response.output_text.delta",
        delta: "STREAM_RESPONSE_VISIBLE_SENTINEL",
      })}\n\n`);
      res.end("data: [DONE]\n\n");
      return;
    }
    if (requestPath.includes("/upstream/request-100")) {
      res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
      res.end(JSON.stringify({
        content: `LARGE_RESPONSE_VISIBLE_SENTINEL${"x".repeat(64000)}`,
        access_token: `TRUNCATED_RESPONSE_TOKEN_SECRET${"y".repeat(10000)}`,
        usage: {
          input_tokens: 20,
          output_tokens: 10,
          total_tokens: 30,
          output_tokens_details: { reasoning_tokens: 4 },
        },
      }));
      return;
    }
    if (requestPath.includes("/upstream/request-002")) {
      markRunningFixtureStarted?.();
      releaseRunningFixture = respondSuccess;
      if (requestPath.includes("retention=active")) {
        res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
        res.flushHeaders();
        releaseHoldActiveFixture = respondSuccess;
      }
      return;
    }
    if (requestPath.includes("/upstream/request-102")) {
      retryFailureFixtureAttemptCount += 1;
      if (retryFailureFixtureAttemptCount === 1) {
        res.writeHead(429, { "content-type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({
          error: { message: "retry failed PROMPT_SECRET AUTH_SECRET" },
        }));
        return;
      }
      req.socket.destroy();
      return;
    }
    if (requestPath.includes("/upstream/request-106")) {
      retryPassThroughFixtureAttemptCount += 1;
      res.writeHead(429, { "content-type": "application/json; charset=utf-8" });
      res.end(JSON.stringify({
        error: { message: "retry pass-through fixture" },
      }));
      return;
    }
    if (requestPath.includes("/upstream/request-103")) {
      respondSuccess(516, { omitTotal: true });
      return;
    }
    if (`${req.url || ""}`.includes("/upstream/request-104")) {
      retryFixtureAttemptCount += 1;
      if (retryFixtureAttemptCount === 1) {
        res.writeHead(429, { "content-type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({
          error: { message: "retry fixture PROMPT_SECRET AUTH_SECRET" },
        }));
        return;
      }
      markRecoveredFixtureStarted?.();
      releaseRecoveredFixture = respondSuccess;
      return;
    }
    if (requestPath.includes("/__fixture_stop")) {
      fixtureStopRequested = true;
      respondSuccess();
      setTimeout(() => {
        maybeReleaseHoldFixture();
      }, 100);
      maybeReleaseHoldFixture();
      return;
    }
    if (requestPath.includes("/upstream/request-001")) {
      const usageShape = new URL(`http://fixture${requestPath}`).searchParams.get("usage");
      setTimeout(() => respondSuccess(4, { chat: usageShape === "chat" }), 30);
      return;
    }
    respondSuccess();
  });

  try {
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const upstreamAddress = upstream.address();
    const upstreamPort =
      upstreamAddress && typeof upstreamAddress === "object"
        ? upstreamAddress.port
        : null;
    assert(upstreamPort, "假上游未获得动态端口");
    const upstreamOrigin = `http://127.0.0.1:${upstreamPort}`;
    const fixtureStopUrl = `${upstreamOrigin}/__fixture_stop`;

    const gatewayPort = await getGatewayTestPort();
    assert(gatewayPort !== 4610, "隔离测试不得使用正在运行的 4610 端口");
    const configPath = path.join(tempRoot, "config.json");
    const logPath = path.join(tempRoot, "gateway.log");
    await writeFile(
      configPath,
      `${JSON.stringify(
        {
          listen_host: "127.0.0.1",
          listen_port: gatewayPort,
          upstream_base_url: `${upstreamOrigin}/upstream`,
          intercept_rule_mode: "reasoning_tokens",
          reasoning_match_mode: "manual",
          reasoning_equals: [516],
          endpoints: [
            "/request-099",
            "/request-102",
            "/request-103",
            "/request-104",
            "/request-106",
          ],
          intercept_non_streaming: true,
          non_stream_status_code: 502,
          guard_retry_attempts: 1,
          http_429_action: "retry_then_pass_through",
          capacity_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
          http_429_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
          upstream_unavailable_retry: { enabled: true, max_retries: 1, interval_ms: 0 },
          http_4xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
          http_5xx_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
          error_message_retry: { enabled: false, max_retries: 0, interval_ms: 0 },
          request_body_limit_bytes: 131072,
          health_path: "/__codex_retry_gateway/health",
        },
        null,
        2,
      )}\n`,
      "utf8",
    );

    gateway = startGateway(configPath, logPath);
    const gatewayOrigin = `http://127.0.0.1:${gatewayPort}`;
    await waitForHealth(
      `${gatewayOrigin}/__codex_retry_gateway/health`,
      gateway,
    );
    if (earlyStopMode) {
      const earlyStopResponse = await fetchWithTimeout(fixtureStopUrl, {
        cache: "no-store",
      });
      assert(earlyStopResponse.status === 200, "提前 stop 应先返回 200");
      await withTimeout(
        earlyStopResponse.arrayBuffer(),
        5000,
        "提前 stop 响应正文读取超时",
      );
    }

    for (const managementPath of [
      "/__codex_retry_gateway/api/status",
      "/__codex_retry_gateway/api/logs",
      "/__codex_retry_gateway/ui",
    ]) {
      const response = await fetchWithTimeout(`${gatewayOrigin}${managementPath}`, {
        cache: "no-store",
      });
      assert(response.status === 200, `管理请求 ${managementPath} 应返回 200`);
      if (managementPath.endsWith("/api/status")) {
        const payload = await withTimeout(
          response.json(),
          5000,
          "管理 status API 正文读取超时",
        );
        assert(payload?.ok === true, "管理 status API 不应被假上游兜底");
        assert(
          Number.isInteger(payload?.metrics?.active_proxy_request_count),
          "管理 status API 应返回 active_proxy_request_count",
        );
      } else if (managementPath.endsWith("/api/logs")) {
        const payload = await withTimeout(
          response.json(),
          5000,
          "管理 logs API 正文读取超时",
        );
        assert(payload?.ok === true, "管理 logs API 不应被假上游兜底");
        assert(Array.isArray(payload?.entries), "管理 logs API 应返回 entries 数组");
      } else {
        const html = await withTimeout(
          response.text(),
          5000,
          "管理 UI 正文读取超时",
        );
        assert(html.includes("实时请求链接"), "管理 UI 应返回请求链接页面");
      }
    }

    const requestOneBody = JSON.stringify({
      model: "gpt-test",
      stream: false,
      input: "REQUEST_VISIBLE_SENTINEL",
      metadata: {
        session_id: "body-session-should-not-win",
        turn_id: "body-turn-should-not-win",
        api_key: "REQUEST_API_KEY_SECRET",
        password: "REQUEST_PASSWORD_SECRET",
        encrypted_content: "REQUEST_ENCRYPTED_CONTENT_SECRET",
      },
    });
    const requestOneQuery = buildRequestQuery(1);
    requestOneQuery.set("usage", "chat");
    const requestOne = startPausedProxyRequest(
      gatewayOrigin,
      `/request-001?${requestOneQuery.toString()}`,
      requestOneBody,
      {
        "x-codex-turn-metadata": JSON.stringify({
          session_id: "session-header-001",
          turn_id: "turn-header-001",
          private_marker: "TURN_METADATA_PRIVATE_SENTINEL",
        }),
      },
    );
    requestOne.request.write(requestOneBody.slice(0, 1));
    const preparingEntry = await waitForRequestLink(
      gatewayOrigin,
      (entry) => entry.seq === 1 && entry.status === "preparing",
      "请求体上传未结束时应显示准备请求",
    );
    assert(preparingEntry.attempt_count === 0, "准备请求不应提前计入上游 attempt");
    assert(
      preparingEntry.session_id === "session-header-001" &&
        preparingEntry.turn_id === "turn-header-001",
      "读取正文前应已从 header 关联 session/turn",
    );
    assert(preparingEntry.intercept_status === "pending", "准备请求的拦截结果应为待定");
    requestOne.request.end(requestOneBody.slice(1));
    const requestOneResponse = await requestOne.responsePromise;
    assert(requestOneResponse.status === 200, "第 1 个代理请求应返回 200");

    const requestOneDetail = await readRequestLinkDetail(gatewayOrigin, 1);
    assert(requestOneDetail.status === "completed", "成功请求应进入已完成状态");
    assert(requestOneDetail.gateway_request_id, "请求详情应包含 gateway request id");
    assert(
      requestOneDetail.session_id === "session-header-001" &&
        requestOneDetail.turn_id === "turn-header-001",
      "合法 header session/turn 应优先于 body metadata",
    );
    assert(requestOneDetail.model === "gpt-test", "请求详情应显示请求模型");
    assert(requestOneDetail.is_streaming === false, "请求详情应显示非流式请求");
    assert(requestOneDetail.attempt_count === 1, "成功请求应记录一次上游 attempt");
    assert(requestOneDetail.retry_count === 0, "首次成功不应计为重试");
    assert(requestOneDetail.intercepted === false, "普通成功请求不应标记为已拦截");
    assert(requestOneDetail.intercept_status === "not_intercepted", "普通成功请求应显示未拦截");
    assert(requestOneDetail.token_details?.input_tokens === 20, "详情应显示 input token");
    assert(requestOneDetail.token_details?.cached_input_tokens === 12, "详情应单独显示缓存 input token");
    assert(
      requestOneDetail.token_details?.cache_creation_input_tokens === 3,
      "详情应显示上游提供的缓存创建 input token",
    );
    assert(
      requestOneDetail.token_details.input_tokens >=
        requestOneDetail.token_details.cached_input_tokens,
      "输入 token 应保持上游总输入口径，缓存输入只是其中子集",
    );
    assert(requestOneDetail.token_details?.reasoning_tokens === 4, "详情应显示 reasoning token");
    assert(requestOneDetail.token_details?.output_tokens === 10, "详情应显示 output token");
    assert(requestOneDetail.token_details?.total_tokens === 30, "详情应显示 total token");
    assert(requestOneDetail.output_tps > 0, "详情应显示大于 0 的 token 输出速率");
    assert(Array.isArray(requestOneDetail.attempts) && requestOneDetail.attempts.length === 1, "详情应包含一次 attempt 明细");
    assert(
      requestOneDetail.attempts[0]?.cached_input_tokens === 12,
      "attempt 明细应保留缓存 input token",
    );
    assert(
      requestOneDetail.attempts[0]?.cache_creation_input_tokens === 3,
      "attempt 明细应保留缓存创建 input token",
    );
    assert(!("request_payload_excerpt" in requestOneDetail), "详情不得暴露旧版未充分脱敏的请求正文摘录");
    assert(
      requestOneDetail.request_content?.text?.includes("REQUEST_VISIBLE_SENTINEL"),
      "详情应包含客户端原始请求内容",
    );
    assert(
      requestOneDetail.response_content?.text?.includes("RESPONSE_VISIBLE_SENTINEL"),
      "详情应包含客户端最终收到的返回内容",
    );
    assert(requestOneDetail.request_content?.complete === true, "完整请求内容应标记为已完成");
    assert(requestOneDetail.response_content?.complete === true, "完整返回内容应标记为已完成");
    assert(
      requestOneDetail.request_content?.content_type?.includes("application/json"),
      "请求内容应保留安全的内容类型",
    );
    assert(
      requestOneDetail.response_content?.content_type?.includes("application/json"),
      "返回内容应保留 writeHead 中的内容类型",
    );
    assert(requestOneDetail.request_content?.truncated === false, "小型请求内容不应被截断");
    assert(requestOneDetail.response_content?.truncated === false, "小型返回内容不应被截断");
    const requestOneDetailText = JSON.stringify(requestOneDetail);
    for (const originalValue of [
      "REQUEST_API_KEY_SECRET",
      "REQUEST_PASSWORD_SECRET",
      "REQUEST_ENCRYPTED_CONTENT_SECRET",
      "RESPONSE_ACCESS_TOKEN_SECRET",
      "RESPONSE_ENCRYPTED_CONTENT_SECRET",
    ]) {
      assert(
        requestOneDetailText.includes(originalValue),
        `详情正文应保留未脱敏原值 ${originalValue}`,
      );
    }
    assert(requestOneDetail.request_content?.redacted === false, "请求正文应标记为未脱敏");
    assert(requestOneDetail.response_content?.redacted === false, "返回正文应标记为未脱敏");

    const requestTwoQuery = buildRequestQuery(2);
    const requestTwoPromise = fetchWithTimeout(
      `${gatewayOrigin}/request-002?${requestTwoQuery.toString()}`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
      },
    );
    void requestTwoPromise.catch(() => {});
    await withTimeout(
      runningFixtureStarted,
      10000,
      "请求 2 未能在限定时间内到达假上游",
    );
    const runningEntry = await waitForRequestLink(
      gatewayOrigin,
      (entry) => entry.seq === 2 && entry.status === "running",
      "已派发到上游且尚未结束的请求应显示运行中",
    );
    assert(runningEntry.attempt_count === 1, "运行中请求应显示已开始一次 attempt");
    assert(runningEntry.intercept_status === "pending", "运行中请求的拦截结果应为待定");
    releaseRunningFixture?.();
    const requestTwoResponse = await withTimeout(
      requestTwoPromise,
      10000,
      "请求 2 释放后未能在限定时间内完成",
    );
    assert(requestTwoResponse.status === 200, "第 2 个代理请求应返回 200");
    await withTimeout(requestTwoResponse.arrayBuffer(), 5000, "请求 2 响应正文读取超时");

    for (let index = 3; index <= 105; index += 1) {
      const query = buildRequestQuery(index);
      const requestBody =
        index === 105
          ? JSON.stringify({ payload: "x".repeat(140000) })
          : index === 101
            ? JSON.stringify({
                input: `LARGE_REQUEST_VISIBLE_SENTINEL${"x".repeat(64000)}`,
                api_key: `TRUNCATED_REQUEST_TOKEN_SECRET${"y".repeat(10000)}`,
              })
            : index === 98
              ? JSON.stringify({
                  model: "gpt-test",
                  reasoning: { effort: "max" },
                  metadata: {
                    session_id: "body-session-098",
                    turn_id: "body-turn-098",
                  },
                })
            : index === 99
              ? JSON.stringify({
                  stream: true,
                  metadata: {
                    session_id: "body-session-099",
                    turn_id: "body-turn-099",
                  },
                })
              : index === 100
                ? JSON.stringify({
                    metadata: {
                      session_id: "invalid-control-\u0001-session",
                      turn_id: "body-turn-100",
                    },
                  })
              : "{}";
      const requestUrl =
        `${gatewayOrigin}/request-${String(index).padStart(3, "0")}` +
        `?${query.toString()}`;
      const requestOptions = {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...(index === 98
            ? {
                "x-codex-turn-metadata": JSON.stringify({
                  session_id: "x".repeat(257),
                  turn_id: "header-turn-098",
                }),
              }
            : index === 99
              ? { "x-codex-turn-metadata": "{invalid-json" }
              : {}),
        },
        body: requestBody,
      };
      let response;
      if (index === 104) {
        const responsePromise = fetchWithTimeout(requestUrl, requestOptions);
        void responsePromise.catch(() => {});
        await withTimeout(
          recoveredFixtureStarted,
          10000,
          "请求 104 的恢复轮未能在限定时间内到达假上游",
        );
        const retryingEntry = await waitForRequestLink(
          gatewayOrigin,
          (entry) =>
            entry.seq === 104 &&
            entry.status === "running" &&
            entry.intercepted === true &&
            entry.final_intercepted === null,
          "内部重试运行中不得提前判定最终 attempt 的拦截结果",
        );
        assert(retryingEntry.attempt_count === 2, "内部重试运行中应显示第二次 attempt 已开始");
        assert(retryingEntry.intercept_status === "intercepted", "内部重试运行中应显示曾被拦截");
        releaseRecoveredFixture?.();
        response = await withTimeout(
          responsePromise,
          10000,
          "请求 104 恢复后未能在限定时间内完成",
        );
      } else {
        response = await fetchWithTimeout(requestUrl, requestOptions);
      }
      const expectedStatus = index === 105
        ? 413
        : index === 102 || index === 103
          ? 502
          : 200;
      assert(
        response.status === expectedStatus,
        `第 ${index} 个代理请求应返回 ${expectedStatus}`,
      );
      await withTimeout(response.arrayBuffer(), 5000, `第 ${index} 个代理请求正文读取超时`);
    }
    assert(retryFixtureAttemptCount === 2, "单个外层请求应实际触发一次 HTTP 429 内部重试");
    assert(
      retryFailureFixtureAttemptCount === 3,
      "HTTP 429 与 transport 策略各重试一次后应产生三个真实 attempt",
    );

    const listResponse = await fetchWithTimeout(
      `${gatewayOrigin}/__codex_retry_gateway/api/request-links`,
      { cache: "no-store" },
    );
    const listPayload = await withTimeout(
      listResponse.json(),
      5000,
      "请求链接列表正文读取超时",
    );
    assert(listResponse.status === 200 && listPayload?.ok === true, "请求链接 API 应返回 200 JSON");
    assert(listPayload.max_limit === 100, "请求链接服务端保留上限应为 100");
    assert(listPayload.limit === 100, "请求链接默认显示条数应为 100");
    assert(listPayload.total_entries === 100, "服务端应仅保留最近 100 条请求链接");
    assert(listPayload.latest_seq === 105, "管理页、health 和链接 API 不应计入代理请求链接序号");
    assert(Array.isArray(listPayload.entries) && listPayload.entries.length === 100, "默认应返回最近 100 条请求链接");
    assert(listPayload.entries[0]?.seq === 6, "滚动列表应淘汰最早的 5 条请求链接");
    assert(listPayload.entries.at(-1)?.seq === 105, "滚动列表末项应是最新请求链接");
    assert(
      listPayload.entries.every((entry) => entry.method === "POST"),
      "每条请求链接应保留 HTTP 方法",
    );
    assert(
      listPayload.entries.every((entry) => !entry.url.includes("secret-")),
      "敏感查询参数值不得进入请求链接列表",
    );
    for (const sensitiveName of [
      "api_key",
      "access_token",
      "authorization",
      "password",
      "secret",
      "signature",
      "sig",
      "clientSecret",
      "authToken",
      "jwtToken",
    ]) {
      assert(
        listPayload.entries.every(
          (entry) => new URL(entry.url).searchParams.get(sensitiveName) === "REDACTED",
        ),
        `敏感查询参数 ${sensitiveName} 应统一脱敏`,
      );
    }
    assert(
      listPayload.entries.every((entry) => entry.url.includes("view=compact")),
      "非敏感查询参数应保留以便定位真实请求链接",
    );
    assert(
      listPayload.entries.filter((entry) => entry.url.includes("/request-104?")).length === 1,
      "内部重试不得重复记录同一个外层请求链接",
    );
    assert(
      listPayload.entries.every((entry) => ["completed", "failed"].includes(entry.status)),
      "批量请求结束后列表状态应全部收口",
    );
    assert(
      listPayload.entries.every(
        (entry) => !("request_content" in entry) && !("response_content" in entry),
      ),
      "列表摘要不得携带请求或返回正文",
    );
    const bodyFallbackSummary = listPayload.entries.find((entry) => entry.seq === 98);
    assert(
      bodyFallbackSummary?.session_id === "body-session-098" &&
        bodyFallbackSummary?.turn_id === "header-turn-098",
      "列表摘要应携带规范化后的 session/turn 标识",
    );
    assert(
      bodyFallbackSummary?.model === "gpt-test" &&
        bodyFallbackSummary?.reasoning_effort === "max",
      "列表摘要应保留请求模型和英文思考强度，供三张请求表直接展示",
    );

    const streamDetail = await readRequestLinkDetail(gatewayOrigin, 99);
    assert(
      streamDetail.response_content?.text?.includes("STREAM_RESPONSE_VISIBLE_SENTINEL"),
      "流式请求详情应包含客户端收到的 SSE 返回内容",
    );
    assert(streamDetail.response_content?.complete === true, "正常结束的流式返回应标记为已完成");
    assert(
      streamDetail.response_content?.content_type?.includes("text/event-stream"),
      "流式返回详情应保留 SSE 内容类型",
    );
    assert(
      streamDetail.token_details?.total_tokens === 30,
      "推理 token 是输出 token 的子集，SSE 后续无 usage 事件不得把总计重复增加到 34",
    );

    const maxEffortDetail = await readRequestLinkDetail(gatewayOrigin, 98);
    assert(maxEffortDetail.reasoning_effort === "max", "详情 API 应保留英文 max 推理强度");
    assert(
      maxEffortDetail.session_id === "body-session-098" &&
        maxEffortDetail.turn_id === "header-turn-098",
      "header 中单个非法 ID 应只对该字段回退 body metadata",
    );

    const invalidHeaderDetail = await readRequestLinkDetail(gatewayOrigin, 99);
    assert(
      invalidHeaderDetail.session_id === "body-session-099" &&
        invalidHeaderDetail.turn_id === "body-turn-099",
      "非法 metadata header 不应影响请求，并应回退 body metadata",
    );

    const invalidControlDetail = await readRequestLinkDetail(gatewayOrigin, 100);
    assert(
      invalidControlDetail.session_id === null &&
        invalidControlDetail.turn_id === "body-turn-100",
      "含控制字符的 session ID 应整体拒绝且不影响同对象内合法 turn ID",
    );

    const largeResponseDetail = await readRequestLinkDetail(gatewayOrigin, 100);
    const expectedLargeResponseBytes = Buffer.byteLength(JSON.stringify({
      content: `LARGE_RESPONSE_VISIBLE_SENTINEL${"x".repeat(64000)}`,
      access_token: `TRUNCATED_RESPONSE_TOKEN_SECRET${"y".repeat(10000)}`,
      usage: {
        input_tokens: 20,
        output_tokens: 10,
        total_tokens: 30,
        output_tokens_details: { reasoning_tokens: 4 },
      },
    }));
    assert(
      largeResponseDetail.response_content?.text?.includes("LARGE_RESPONSE_VISIBLE_SENTINEL"),
      "超长返回应保留可见前缀",
    );
    assert(largeResponseDetail.response_content?.truncated === true, "超长返回内容应标记为已截断");
    assert(
      largeResponseDetail.response_content?.byte_length === expectedLargeResponseBytes &&
        largeResponseDetail.response_content?.captured_bytes === 64 * 1024 &&
        largeResponseDetail.response_content?.complete === true,
      "超长返回应准确记录原始字节数、完整捕获 64 KiB 前缀并标记传输结束",
    );
    assert(
      JSON.stringify(largeResponseDetail).includes("TRUNCATED_RESPONSE_TOKEN_SECRET"),
      "截断前已捕获的返回正文原值应保持未脱敏",
    );

    const largeRequestDetail = await readRequestLinkDetail(gatewayOrigin, 101);
    const expectedLargeRequestBytes = Buffer.byteLength(JSON.stringify({
      input: `LARGE_REQUEST_VISIBLE_SENTINEL${"x".repeat(64000)}`,
      api_key: `TRUNCATED_REQUEST_TOKEN_SECRET${"y".repeat(10000)}`,
    }));
    assert(
      largeRequestDetail.request_content?.text?.includes("LARGE_REQUEST_VISIBLE_SENTINEL"),
      "超长请求应保留可见前缀",
    );
    assert(largeRequestDetail.request_content?.truncated === true, "超长请求内容应标记为已截断");
    assert(
      largeRequestDetail.request_content?.byte_length === expectedLargeRequestBytes &&
        largeRequestDetail.request_content?.captured_bytes === 64 * 1024 &&
        largeRequestDetail.request_content?.complete === true,
      "超长请求应准确记录原始字节数、完整捕获 64 KiB 前缀并标记传输结束",
    );
    assert(
      JSON.stringify(largeRequestDetail).includes("TRUNCATED_REQUEST_TOKEN_SECRET"),
      "截断前已捕获的请求正文原值应保持未脱敏",
    );

    const retryFailedEntry = listPayload.entries.find((entry) => entry.seq === 102);
    assert(retryFailedEntry?.status === "failed", "内部重试后 transport 失败应标记请求失败");
    assert(retryFailedEntry?.attempt_count === 3, "两类策略重试后应记录三个真实 attempt");
    assert(retryFailedEntry?.intercepted === true, "transport 失败请求应保留曾被网关接管的事实");
    assert(retryFailedEntry?.final_intercepted === false, "最终 transport attempt 本身未被网关拦截");
    assert(retryFailedEntry?.intercept_status === "intercepted", "最终失败不得误显示为已恢复");
    assert(retryFailedEntry?.final_action === "upstream_fetch_failed", "transport 失败应保留最终动作");
    const retryFailedDetail = await readRequestLinkDetail(gatewayOrigin, 102);
    assert(
      retryFailedDetail.attempts?.[0]?.final_action === "http_429_internal_retry" &&
        retryFailedDetail.attempts?.[1]?.final_action ===
          "upstream_unavailable_internal_retry" &&
        retryFailedDetail.attempts?.[2]?.final_action === "upstream_fetch_failed",
      "请求详情应区分 HTTP 429、transport 策略重试与最终 transport 失败",
    );
    assert(
      retryFailedDetail.response_content?.text?.includes("upstream_fetch_failed"),
      "上游连接失败详情应包含客户端实际收到的错误正文",
    );

    const blockedEntry = listPayload.entries.find((entry) => entry.seq === 103);
    assert(blockedEntry?.status === "failed", "reasoning 最终阻断并返回 502 应标记请求失败");
    assert(blockedEntry?.client_http_status === 502, "reasoning 最终阻断应显示客户端 502");
    assert(blockedEntry?.final_action === "blocked", "reasoning 最终阻断应显示 blocked 动作");
    assert(blockedEntry?.intercepted === true, "reasoning 最终阻断应显示已拦截");
    assert(blockedEntry?.final_intercepted === true, "reasoning 最终阻断的最终 attempt 应被拦截");
    assert(blockedEntry?.intercept_status === "intercepted", "reasoning 最终阻断不得显示已恢复");
    const blockedDetail = await readRequestLinkDetail(gatewayOrigin, 103);
    assert(
      blockedDetail.token_details?.total_tokens === 60,
      "上游缺少 total 时，两次 attempt 应按 input + output 累计且不得重复加 reasoning",
    );
    assert(
      blockedDetail.response_content?.text?.includes("reasoning_guard_triggered"),
      "reasoning 阻断详情应包含客户端实际收到的 502 正文",
    );

    const recoveredEntry = listPayload.entries.find((entry) => entry.seq === 104);
    assert(recoveredEntry?.status === "completed", "429 重试后成功的请求应标记已完成");
    assert(recoveredEntry?.attempt_count === 2, "429 重试请求应显示两次 attempt");
    assert(recoveredEntry?.retry_count === 1, "429 重试请求应显示一次 retry");
    assert(recoveredEntry?.intercepted === true, "429 重试请求应显示曾被网关拦截");
    assert(recoveredEntry?.final_intercepted === false, "恢复成功的最终 attempt 不应仍标记拦截");
    assert(recoveredEntry?.intercept_status === "recovered", "429 重试成功应显示已恢复");
    assert(
      recoveredEntry?.token_details?.cached_input_tokens === 12,
      "请求摘要应累计已完成 attempt 的缓存 input token",
    );
    assert(
      recoveredEntry?.token_details?.cache_creation_input_tokens === 3,
      "请求摘要应累计已完成 attempt 的缓存创建 input token",
    );
    const recoveredDetail = await readRequestLinkDetail(gatewayOrigin, 104);
    assert(recoveredDetail.attempts.length === 2, "429 重试详情应包含两次 attempt");
    assert(recoveredDetail.attempts[0]?.blocked_by_gateway === true, "首次 429 attempt 应显示由网关接管");
    assert(recoveredDetail.attempts[1]?.client_http_status === 200, "最终 attempt 应显示客户端 200");
    assert(
      recoveredDetail.attempts[1]?.cached_input_tokens === 12,
      "恢复成功的 attempt 应显示缓存 input token",
    );
    assert(
      recoveredDetail.attempts[1]?.cache_creation_input_tokens === 3,
      "恢复成功的 attempt 应显示缓存创建 input token",
    );
    const recoveredDetailText = JSON.stringify(recoveredDetail);
    assert(!recoveredDetailText.includes("PROMPT_SECRET"), "详情不得返回上游回显的 prompt sentinel");
    assert(!recoveredDetailText.includes("AUTH_SECRET"), "详情不得返回上游回显的 auth sentinel");
    assert(
      recoveredDetail.attempts.every(
        (attempt) => !attempt?.failure_summary || !("message" in attempt.failure_summary),
      ),
      "attempt 失败摘要不得返回不受控的上游 message",
    );

    const rejectedEntry = listPayload.entries.find((entry) => entry.seq === 105);
    assert(rejectedEntry?.status === "failed", "请求体超限应显示请求失败");
    assert(rejectedEntry?.attempt_count === 0, "上游未派发的拒绝请求不应计入 attempt");
    assert(rejectedEntry?.final_action === "request_rejected", "请求体超限应显示 request_rejected");
    const rejectedDetail = await readRequestLinkDetail(gatewayOrigin, 105);
    assert(rejectedDetail.attempts.length === 0, "本地拒绝请求不应伪造上游 attempt");
    assert(rejectedDetail.failure_summary?.code === "request_body_limit_exceeded", "拒绝详情应显示失败代码");
    assert(
      rejectedDetail.response_content?.text?.includes("request_body_limit_exceeded"),
      "请求体超限详情应包含客户端实际收到的 413 正文",
    );

    for (const missingDetailPath of [
      "/__codex_retry_gateway/api/request-links/1",
      "/__codex_retry_gateway/api/request-links/not-a-seq",
    ]) {
      const response = await fetchWithTimeout(`${gatewayOrigin}${missingDetailPath}`, {
        cache: "no-store",
      });
      const payload = await withTimeout(
        response.json(),
        5000,
        `缺失详情 ${missingDetailPath} 正文读取超时`,
      );
      assert(response.status === 404, `未知或已淘汰详情 ${missingDetailPath} 应返回 404`);
      assert(payload?.error?.code === "request_link_not_found", "详情 404 应返回稳定错误 code");
    }

    for (const methodPath of [
      "/__codex_retry_gateway/api/request-links",
      "/__codex_retry_gateway/api/request-links/105",
    ]) {
      const response = await fetchWithTimeout(`${gatewayOrigin}${methodPath}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
      });
      assert(response.status === 405, `请求链接管理路径 ${methodPath} 的 POST 应返回 405`);
      assert(response.headers.get("allow") === "GET", "请求链接 405 应声明 Allow: GET");
      await withTimeout(
        response.arrayBuffer(),
        5000,
        `错误方法 ${methodPath} 响应正文读取超时`,
      );
    }
    const listAfterManagementErrors = await readRequestLinks(gatewayOrigin);
    assert(listAfterManagementErrors.latest_seq === 105, "request-links 管理错误不得误记为代理请求");

    const limitedResponse = await fetchWithTimeout(
      `${gatewayOrigin}/__codex_retry_gateway/api/request-links?limit=7`,
      { cache: "no-store" },
    );
    const limitedPayload = await withTimeout(
      limitedResponse.json(),
      5000,
      "limit=7 请求链接正文读取超时",
    );
    assert(limitedResponse.status === 200 && limitedPayload?.ok === true, "自定义条数请求应成功");
    assert(limitedPayload.limit === 7, "API 应采用 1-100 范围内的自定义条数");
    assert(limitedPayload.entries.length === 7, "自定义条数应只返回最近 7 条");
    assert(limitedPayload.entries[0]?.seq === 99, "自定义列表应从最近第 7 条开始");
    assert(limitedPayload.entries.at(-1)?.seq === 105, "自定义列表应包含最新请求");

    for (const [rawLimit, expectedLimit, expectedLength] of [
      ["0", 1, 1],
      ["101", 100, 100],
      ["invalid", 100, 100],
      ["7junk", 100, 100],
      ["1.5", 100, 100],
    ]) {
      const response = await fetchWithTimeout(
        `${gatewayOrigin}/__codex_retry_gateway/api/request-links?limit=${encodeURIComponent(rawLimit)}`,
        { cache: "no-store" },
      );
      const payload = await withTimeout(
        response.json(),
        5000,
        `limit=${rawLimit} 请求链接正文读取超时`,
      );
      assert(response.status === 200 && payload?.ok === true, `limit=${rawLimit} 应返回 200`);
      assert(payload.limit === expectedLimit, `limit=${rawLimit} 应规范化为 ${expectedLimit}`);
      assert(payload.entries.length === expectedLength, `limit=${rawLimit} 返回条数不正确`);
    }

    const passThroughResponse = await fetchWithTimeout(
      `${gatewayOrigin}/request-106?${buildRequestQuery(106).toString()}`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
      },
    );
    assert(passThroughResponse.status === 429, "重试耗尽后透传请求应返回上游 429");
    await withTimeout(
      passThroughResponse.arrayBuffer(),
      5000,
      "429 透传响应正文读取超时",
    );
    assert(retryPassThroughFixtureAttemptCount === 2, "透传 429 应先执行一次内部重试");
    const passThroughEntry = (await readRequestLinks(gatewayOrigin)).entries.find(
      (entry) => entry.seq === 106,
    );
    assert(passThroughEntry?.status === "failed", "最终客户端 429 应在详情状态中标记请求失败");
    assert(
      passThroughEntry?.final_action === "http_429_passed_through",
      "最终客户端 429 应保留透传动作",
    );

    const uiResponse = await fetchWithTimeout(
      `${gatewayOrigin}/__codex_retry_gateway/ui`,
      { cache: "no-store" },
    );
    const html = await withTimeout(uiResponse.text(), 5000, "管理 UI 正文读取超时");
    assert(uiResponse.status === 200, "隔离管理页应返回 200");
    const inlineScriptStart = html.lastIndexOf("<script>");
    const inlineScriptEnd = html.indexOf("</script>", inlineScriptStart);
    assert(inlineScriptStart >= 0 && inlineScriptEnd > inlineScriptStart, "管理页应包含内嵌脚本");
    const inlineScript = html.slice(inlineScriptStart + "<script>".length, inlineScriptEnd);
    new Function(inlineScript);
    const requestLinkGroupFunctionMatch = inlineScript.match(
      /function getRequestLinkGroup\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    assert(requestLinkGroupFunctionMatch, "管理页应提供可验证的请求状态分组函数");
    const getRequestLinkGroup = new Function(
      `${requestLinkGroupFunctionMatch[0]}\nreturn getRequestLinkGroup;`,
    )();
    for (const [entry, expectedGroup] of [
      [{ status: "preparing" }, "active"],
      [{ status: "running" }, "active"],
      [{ status: "completed", client_http_status: 200 }, "success"],
      [{ status: "completed", client_http_status: 503 }, "failure"],
      [{ status: "completed", client_http_status: 429 }, "failure"],
      [{ status: "failed", client_http_status: 502 }, "failure"],
      [{ status: "unknown" }, "failure"],
    ]) {
      assert(
        getRequestLinkGroup(entry) === expectedGroup,
        `请求条目 ${JSON.stringify(entry)} 应归入 ${expectedGroup} 分组`,
      );
    }
    const tokenValueFunctionMatch = inlineScript.match(
      /function formatRequestLinkTokenValue\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const displayedInputTokenFunctionMatch = inlineScript.match(
      /function getRequestLinkDisplayedInputTokens\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const tokenChineseFunctionMatch = inlineScript.match(
      /function formatRequestLinkTokensChinese\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const tokenItemsFunctionMatch = inlineScript.match(
      /function getRequestLinkTokenItems\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const tpsChineseFunctionMatch = inlineScript.match(
      /function formatRequestLinkTpsChinese\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const contentFormatterFunctionMatch = inlineScript.match(
      /function formatRequestLinkContentText\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const truncatedJsonFormatterFunctionMatch = inlineScript.match(
      /function formatTruncatedRequestLinkJsonText\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const reasoningEffortLabelFunctionMatch = inlineScript.match(
      /function getRequestLinkReasoningEffortLabel\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const httpChineseFunctionMatch = inlineScript.match(
      /function formatRequestLinkHttpChinese\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const httpToneFunctionMatch = inlineScript.match(
      /function getRequestLinkHttpTone\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const genericCellFunctionMatch = inlineScript.match(
      /function createRequestLinkCell\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const modelCellFunctionMatch = inlineScript.match(
      /function createRequestLinkModelCell\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const badgeFunctionMatch = inlineScript.match(
      /function createRequestLinkBadge\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const tokenBadgesFunctionMatch = inlineScript.match(
      /function createRequestLinkTokenBadges\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const tokenCellFunctionMatch = inlineScript.match(
      /function createRequestLinkTokenCell\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const httpBadgesFunctionMatch = inlineScript.match(
      /function createRequestLinkHttpBadges\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const httpCellFunctionMatch = inlineScript.match(
      /function createRequestLinkHttpCell\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const listItemFunctionMatch = inlineScript.match(
      /function createRequestLinkItem\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const queuedItemFunctionMatch = inlineScript.match(
      /function createQueuedRequestLinkItem\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const renderQueuedRequestLinksFunctionMatch = inlineScript.match(
      /function renderQueuedRequestLinks\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const renderRequestLinksFunctionMatch = inlineScript.match(
      /function renderRequestLinks\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const loadRequestLinksFunctionMatch = inlineScript.match(
      /async function loadRequestLinks\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const detailRendererFunctionMatch = inlineScript.match(
      /function renderRequestLinkDetail\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const contentSectionFunctionMatch = inlineScript.match(
      /function createRequestLinkContentSection\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const detailPairFunctionMatch = inlineScript.match(
      /function appendRequestLinkDetailPair\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const attemptTableFunctionMatch = inlineScript.match(
      /function buildRequestLinkAttemptTable\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const captureDetailScrollFunctionMatch = inlineScript.match(
      /function captureRequestLinkDetailScrollState\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const restoreDetailScrollFunctionMatch = inlineScript.match(
      /function restoreRequestLinkDetailScrollState\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const interceptErrorGroupFunctionMatch = inlineScript.match(
      /function createInterceptErrorGroup\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const renderInterceptErrorsFunctionMatch = inlineScript.match(
      /function renderInterceptErrors\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const loadInterceptErrorsFunctionMatch = inlineScript.match(
      /async function loadInterceptErrors\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const fetchWithTimeoutFunctionMatch = inlineScript.match(
      /async function fetchWithTimeout\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const interceptErrorContentSectionFunctionMatch = inlineScript.match(
      /function createInterceptErrorContentSection\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    const openInterceptErrorContentFunctionMatch = inlineScript.match(
      /function openInterceptErrorContent\([^)]*\) \{[\s\S]*?\n      \}/,
    );
    assert(
      tokenValueFunctionMatch &&
        displayedInputTokenFunctionMatch &&
        tokenItemsFunctionMatch &&
        tokenChineseFunctionMatch &&
        tpsChineseFunctionMatch,
      "管理页应提供扣除缓存后的中文 Token 格式化函数",
    );
    assert(
      contentFormatterFunctionMatch && truncatedJsonFormatterFunctionMatch,
      "管理页应提供完整 JSON 与截断 JSON 的有界格式化函数",
    );
    assert(reasoningEffortLabelFunctionMatch, "管理页应提供英文推理强度格式化函数");
    assert(
      fetchWithTimeoutFunctionMatch &&
        fetchWithTimeoutFunctionMatch[0].includes("AbortController") &&
        fetchWithTimeoutFunctionMatch[0].includes("window.setTimeout") &&
        fetchWithTimeoutFunctionMatch[0].includes("window.clearTimeout"),
      "管理页实时轮询应使用有界超时，避免单个请求永久挂起",
    );
    assert(httpChineseFunctionMatch && httpToneFunctionMatch, "管理页应提供中文状态码格式化和语义色函数");
    assert(genericCellFunctionMatch, "管理页应提供请求列表通用单元格函数");
    assert(modelCellFunctionMatch, "管理页应提供请求模型和思考强度单元格函数");
    assert(
      badgeFunctionMatch && tokenBadgesFunctionMatch && tokenCellFunctionMatch,
      "管理页应提供通用圆角标签和逐项 Token 标签构造函数",
    );
    assert(httpBadgesFunctionMatch, "管理页应提供可复用的客户端和上游状态码标签容器");
    assert(httpCellFunctionMatch, "管理页应提供客户端和上游两个状态码标签");
    assert(listItemFunctionMatch, "管理页应提供请求列表行构造函数");
    assert(
      queuedItemFunctionMatch &&
        renderQueuedRequestLinksFunctionMatch &&
        renderRequestLinksFunctionMatch &&
        loadRequestLinksFunctionMatch,
      "管理页应提供排队请求的安全渲染、分页和加载函数",
    );
    assert(
      detailRendererFunctionMatch && contentSectionFunctionMatch,
      "管理页应提供请求详情和正文元信息渲染函数",
    );
    assert(detailPairFunctionMatch && attemptTableFunctionMatch, "请求详情和尝试明细应支持圆角标签");
    assert(
      captureDetailScrollFunctionMatch && restoreDetailScrollFunctionMatch,
      "请求详情轮询重绘前后应保存并恢复滚动位置",
    );
    assert(
      interceptErrorGroupFunctionMatch &&
        renderInterceptErrorsFunctionMatch &&
        loadInterceptErrorsFunctionMatch &&
        interceptErrorGroupFunctionMatch[0].includes("textContent") &&
        renderInterceptErrorsFunctionMatch[0].includes("textContent") &&
        !interceptErrorGroupFunctionMatch[0].includes("innerHTML") &&
        !renderInterceptErrorsFunctionMatch[0].includes("innerHTML"),
      "拦截报错表应使用有界 DOM 文本节点渲染并独立处理加载",
    );
    assert(
      loadInterceptErrorsFunctionMatch[0].includes("url.searchParams.set('group_limit', '100')") &&
        loadInterceptErrorsFunctionMatch[0].includes("url.searchParams.set('per_group_limit', '50')") &&
        loadInterceptErrorsFunctionMatch[0].includes("fetchWithTimeout(url.toString()") &&
        inlineScript.includes("refs.interceptErrorsList.addEventListener('toggle'") &&
        inlineScript.includes("openInterceptErrorGroupKeys.add(groupKey)") &&
        inlineScript.includes("openInterceptErrorGroupKeys.delete(groupKey)"),
      "拦截报错轮询应限制组和明细数量，并在重绘后恢复展开状态",
    );
    assert(
      interceptErrorContentSectionFunctionMatch &&
        openInterceptErrorContentFunctionMatch &&
        interceptErrorGroupFunctionMatch[0].includes('records.entries()') &&
        interceptErrorGroupFunctionMatch[0].includes('row.dataset.interceptErrorGroupKey = groupKey') &&
        interceptErrorGroupFunctionMatch[0].includes('row.dataset.interceptErrorRecordIndex = String(recordIndex)') &&
        interceptErrorGroupFunctionMatch[0].includes("trigger.dataset.interceptErrorContent = 'true'") &&
        interceptErrorGroupFunctionMatch[0].includes("trigger.textContent = '查看返回'") &&
        renderInterceptErrorsFunctionMatch[0].includes('latestInterceptErrorGroups.clear()') &&
        renderInterceptErrorsFunctionMatch[0].includes('latestInterceptErrorGroups.set(groupKey, group)') &&
        inlineScript.includes('const latestInterceptErrorGroups = new Map();') &&
        inlineScript.includes("refs.interceptErrorsList.addEventListener('click'") &&
        inlineScript.includes("/^\\d+$/.test(rawRecordIndex || '')") &&
        inlineScript.includes('latestInterceptErrorGroups.get(groupKey)') &&
        inlineScript.includes('if (record?.upstream_error_content)') &&
        openInterceptErrorContentFunctionMatch[0].includes("'拦截报错返回内容'") &&
        openInterceptErrorContentFunctionMatch[0].includes('createInterceptErrorContentSection(record?.upstream_error_content)') &&
        interceptErrorContentSectionFunctionMatch[0].includes("'未脱敏内容'") &&
        !openInterceptErrorContentFunctionMatch[0].includes('innerHTML'),
      "拦截报错应能从当前快照精确定位记录，并在详情弹窗显示受限返回内容",
    );
    const formatRequestLinkTokensChinese = new Function(
      `${tokenValueFunctionMatch[0]}\n${displayedInputTokenFunctionMatch[0]}\n${tokenItemsFunctionMatch[0]}\n${tokenChineseFunctionMatch[0]}\nreturn formatRequestLinkTokensChinese;`,
    )();
    const getRequestLinkTokenItems = new Function(
      `${displayedInputTokenFunctionMatch[0]}\n${tokenItemsFunctionMatch[0]}\nreturn getRequestLinkTokenItems;`,
    )();
    const formatRequestLinkTpsChinese = new Function(
      `${tpsChineseFunctionMatch[0]}\nreturn formatRequestLinkTpsChinese;`,
    )();
    const formatRequestLinkHttpChinese = new Function(
      `${httpChineseFunctionMatch[0]}\nreturn formatRequestLinkHttpChinese;`,
    )();
    const formatRequestLinkContentText = new Function(
      `${truncatedJsonFormatterFunctionMatch[0]}\n${contentFormatterFunctionMatch[0]}\nreturn formatRequestLinkContentText;`,
    )();
    const getRequestLinkReasoningEffortLabel = new Function(
      `${reasoningEffortLabelFunctionMatch[0]}\nreturn getRequestLinkReasoningEffortLabel;`,
    )();
    const captureRequestLinkDetailScrollState = new Function(
      `${captureDetailScrollFunctionMatch[0]}\nreturn captureRequestLinkDetailScrollState;`,
    )();
    const restoreRequestLinkDetailScrollState = new Function(
      `${restoreDetailScrollFunctionMatch[0]}\nreturn restoreRequestLinkDetailScrollState;`,
    )();
    assert(
      formatRequestLinkTokensChinese({
        input_tokens: 20,
        cached_input_tokens: 12,
        cache_creation_input_tokens: 3,
        reasoning_tokens: 4,
        output_tokens: 10,
        total_tokens: 30,
      }) === "输入 8 / 缓存输入 12 / 缓存创建 3 / 推理Token 4 / 输出 10 / 总计 30",
      "请求列表输入 Token 应扣除缓存输入，并分开显示其余已知 Token 字段",
    );
    assert(
      formatRequestLinkTokensChinese({
        input_tokens: 20,
        cached_input_tokens: 12,
        output_tokens: 10,
      }) === "输入 8 / 缓存输入 12 / 输出 10",
      "请求列表 Token 明细不应为缺失字段显示占位符",
    );
    assert(
      formatRequestLinkTokensChinese({}) === "",
      "请求列表完全没有 Token 数据时应返回空文本",
    );
    assert(
      formatRequestLinkTokensChinese({ input_tokens: 20 }) === "输入 20",
      "缓存输入缺失时应把已知输入全部显示为非缓存输入",
    );
    assert(
      formatRequestLinkTokensChinese({ cached_input_tokens: 12 }) === "缓存输入 12",
      "总输入缺失时不应伪造输入值，但应保留已知缓存输入",
    );
    assert(
      formatRequestLinkTokensChinese({
        input_tokens: 0,
        cached_input_tokens: 0,
        cache_creation_input_tokens: 0,
        reasoning_tokens: 0,
        output_tokens: 0,
        total_tokens: 0,
      }) === "输入 0 / 缓存输入 0 / 缓存创建 0 / 推理Token 0 / 输出 0 / 总计 0",
      "合法的零 Token 数据不应被当作缺失值",
    );
    assert(
      formatRequestLinkTokensChinese({ input_tokens: 5, cached_input_tokens: 12 }) ===
        "输入 0 / 缓存输入 12",
      "缓存输入大于总输入时，界面输入应收敛到 0",
    );
    assert(
      formatRequestLinkTokensChinese({ input_tokens: -1, cached_input_tokens: 5 }) ===
        "缓存输入 5" &&
        formatRequestLinkTokensChinese({ input_tokens: 5, cached_input_tokens: -1 }) ===
          "输入 5",
      "非法负 Token 不应参与展示或扣减",
    );
    assert(
      getRequestLinkTokenItems({
        input_tokens: 20,
        cached_input_tokens: 12,
        cache_creation_input_tokens: 3,
        reasoning_tokens: 4,
        output_tokens: 10,
        total_tokens: 30,
      }).map((item) => `${item.label}:${item.value}`).join("|") ===
        "输入:8|缓存输入:12|缓存创建:3|推理Token:4|输出:10|总计:30",
      "Token 标签应保留每一个字段的结构化数据",
    );
    assert(
      getRequestLinkTokenItems({ reasoning_tokens: 0 })[0]?.label === "推理Token" &&
        getRequestLinkTokenItems({ reasoning_tokens: 0 })[0]?.value === 0 &&
        getRequestLinkTokenItems({}).every((item) => item.kind !== "reasoning"),
      "推理Token 缺失时不显示，合法 0 必须显示",
    );
    assert(
      formatRequestLinkTpsChinese(15.09) === "15.09 t/s",
      "输出速率应使用紧凑的 t/s 单位",
    );
    assert(
      formatRequestLinkHttpChinese({ client_http_status: 200, upstream_http_status: 200 }) ===
        "客户端 200 / 上游 200",
      "请求列表状态码应使用中文客户端和上游标签",
    );
    assert(
      getRequestLinkReasoningEffortLabel("max") === "max",
      "详情中的最大推理强度应显示英文 max",
    );
    const formattedJson = formatRequestLinkContentText({
      content_type: "application/json; charset=utf-8",
      text: '{"outer":{"value":1},"items":[true,false]}',
    });
    assert(
      formattedJson === '{\n  "outer": {\n    "value": 1\n  },\n  "items": [\n    true,\n    false\n  ]\n}',
      "JSON 请求/返回正文应使用缩进格式",
    );
    const formattedSse = formatRequestLinkContentText({
      content_type: "text/event-stream; charset=utf-8",
      text: 'event: response.created\ndata: {"response":{"id":"resp_1","usage":{"input_tokens":2}}}\n\ndata: [DONE]\n\n',
    });
    assert(
      formattedSse.includes('event: response.created') &&
        formattedSse.includes('data: {\n') &&
        formattedSse.includes('data:   "response": {') &&
        formattedSse.includes('data: [DONE]'),
      "SSE 返回正文中的 data JSON 应保留事件并格式化",
    );
    const formattedMultilineSse = formatRequestLinkContentText({
      content_type: "text/event-stream; charset=utf-8",
      text: 'event: response.created\ndata: {"response":\ndata: {"id":"resp_2","usage":{"input_tokens":2}}}\n\ndata: [DONE]\n\n',
    });
    assert(
      formattedMultilineSse.includes('data:   "response": {') &&
        formattedMultilineSse.includes('data:     "id": "resp_2"') &&
        formattedMultilineSse.includes('data: [DONE]'),
      "同一 SSE 事件由多条 data 行组成时也应合并后格式化 JSON",
    );
    const formattedSseWithoutContentType = formatRequestLinkContentText({
      content_type: "text/plain; charset=utf-8",
      text: 'event: response.created\ndata: {"response":{"id":"resp_3","usage":{"input_tokens":2}}}\n\n',
    });
    assert(
      formattedSseWithoutContentType.includes('data: {\n') &&
        formattedSseWithoutContentType.includes('data:   "response": {'),
      "缺失标准 event-stream 内容类型时，也应识别并格式化 SSE data JSON",
    );
    const truncatedJsonText =
      '{"outer":{"text":"literal { } [ ] , : \\\\ \\" quote","items":[1,{"deep":true}],"tail":"unfinished';
    const formattedTruncatedJson = formatRequestLinkContentText({
      content_type: "application/json; charset=utf-8",
      text: truncatedJsonText,
      truncated: true,
    });
    assert(
      formattedTruncatedJson.includes('\n  "outer": {') &&
        formattedTruncatedJson.includes('\n    "items": [') &&
        formattedTruncatedJson.includes('"literal { } [ ] , : \\\\ \\" quote"') &&
        formattedTruncatedJson.endsWith('"unfinished'),
      "截断 JSON 应按结构换行，同时保持字符串内标点、反斜杠与转义引号原义",
    );
    const truncatedEscapeText = '{"text":"ends with ' + '\\';
    const formattedTruncatedEscape = formatRequestLinkContentText({
      content_type: "application/json",
      text: truncatedEscapeText,
      truncated: true,
    });
    assert(
      formattedTruncatedEscape.includes('\n  "text": "ends with ') &&
        formattedTruncatedEscape.endsWith('\\'),
      "截断点位于字符串转义符后时不得抛错或补造字符",
    );
    const truncatedSse = formatRequestLinkContentText({
      content_type: "text/event-stream; charset=utf-8",
      text: 'event: response.failed\ndata: {"outer":{"text":"a,b:{[ ]}","items":[1,2',
      truncated: true,
    });
    assert(
      truncatedSse.includes('data:   "outer": {') &&
        truncatedSse.includes('data:     "text": "a,b:{[ ]}"') &&
        truncatedSse.includes('data:     "items": ['),
      "整体被截断的 SSE data JSON 应复用有界词法格式化并恢复 data 前缀",
    );
    const invalidUntruncatedJson = '{"items":[1,2';
    assert(
      formatRequestLinkContentText({
        content_type: "application/json",
        text: invalidUntruncatedJson,
        truncated: false,
      }) === invalidUntruncatedJson &&
        formatRequestLinkContentText({
          content_type: "text/plain",
          text: "plain: { text, unchanged }",
          truncated: true,
        }) === "plain: { text, unchanged }" &&
        formatRequestLinkContentText({
          content_type: "application/octet-stream",
          text: "BINARY_PREVIEW",
          truncated: true,
          binary: true,
        }) === "BINARY_PREVIEW",
      "未截断非法 JSON、普通文本和二进制预览应保持原文",
    );
    const depthLimitedJson = "[".repeat(65) + "0";
    assert(
      formatRequestLinkContentText({
        content_type: "application/json",
        text: depthLimitedJson,
        truncated: true,
      }) === depthLimitedJson,
      "截断 JSON 超过最大嵌套深度时应安全回退原文",
    );
    const outputLimitedJson = "[".repeat(64) + Array.from({ length: 300 }, () => "0").join(",");
    assert(
      formatRequestLinkContentText({
        content_type: "application/json",
        text: outputLimitedJson,
        truncated: true,
      }) === outputLimitedJson,
      "截断 JSON 格式化输出超过有界上限时应安全回退原文",
    );
    assert(
      listItemFunctionMatch[0].includes("createRequestLinkTokenCell(entry?.token_details)"),
      "请求列表行应使用逐字段中文 Token 标签",
    );
    assert(
      listItemFunctionMatch[0].includes("createRequestLinkHttpCell(entry)"),
      "请求列表行应使用客户端和上游两个状态码标签",
    );
    assert(
      httpBadgesFunctionMatch[0].includes("request-link-http-badge") &&
        badgeFunctionMatch[0].includes("badge.textContent") &&
        !httpBadgesFunctionMatch[0].includes("innerHTML") &&
        !badgeFunctionMatch[0].includes("innerHTML"),
      "状态码标签应通过安全 DOM 文本节点创建",
    );
    const createFakeElement = (tagName) => {
      const element = {
        tagName: String(tagName).toUpperCase(),
        className: "",
        textContent: "",
        dataset: {},
        attributes: {},
        children: [],
        setAttribute(name, value) {
          this.attributes[name] = String(value);
        },
        append(...nodes) {
          this.children.push(...nodes);
        },
        appendChild(node) {
          this.children.push(node);
        },
      };
      element.classList = {
        add(...names) {
          element.className = [element.className, ...names].filter(Boolean).join(" ");
        },
      };
      return element;
    };
    const fakeDocument = { createElement: createFakeElement };
    const createRequestLinkTokenBadges = new Function(
      "document",
      `${displayedInputTokenFunctionMatch[0]}\n${tokenItemsFunctionMatch[0]}\n${badgeFunctionMatch[0]}\n${tokenBadgesFunctionMatch[0]}\nreturn createRequestLinkTokenBadges;`,
    )(fakeDocument);
    const tokenBadges = createRequestLinkTokenBadges({
      input_tokens: 20,
      cached_input_tokens: 12,
      reasoning_tokens: 4,
      output_tokens: 10,
      total_tokens: 30,
    });
    assert(
      tokenBadges.children.length === 5 &&
        tokenBadges.children.every((badge) => badge.className.includes("request-link-token-badge")) &&
        tokenBadges.children.map((badge) => badge.textContent).join("|") ===
          "输入 8|缓存输入 12|推理Token 4|输出 10|总计 30",
      "Token 明细应把每个已有字段渲染为独立圆角标签",
    );
    const createRequestLinkCell = new Function(
      "document",
      `${genericCellFunctionMatch[0]}\nreturn createRequestLinkCell;`,
    )(fakeDocument);
    const createRequestLinkModelCell = new Function(
      "document",
      `${reasoningEffortLabelFunctionMatch[0]}\n${badgeFunctionMatch[0]}\n${modelCellFunctionMatch[0]}\nreturn createRequestLinkModelCell;`,
    )(fakeDocument);
    const emptyTokenCell = createRequestLinkCell(
      "request-link-token-cell",
      "Token 明细",
      "",
    );
    assert(
      emptyTokenCell.attributes["aria-hidden"] === "true" &&
        emptyTokenCell.children.length === 0 &&
        emptyTokenCell.textContent === "",
      "完全没有 Token 数据时，列表单元格不应创建标签或可见文本",
    );
    const modelCell = createRequestLinkModelCell({
      model: "gpt-5.6-sol",
      reasoning_effort: "max",
    });
    assert(
      modelCell.children[0]?.textContent === "模型 / 思考强度" &&
        modelCell.children[1]?.textContent === "gpt-5.6-sol" &&
        modelCell.children[2]?.textContent === "max" &&
        modelCell.children[2]?.className.includes("request-link-reasoning-effort-badge") &&
        modelCell.children[2]?.dataset.tone === "warning",
      "请求模型应显示为文本，思考强度应使用圆角警示标签",
    );
    const modelOnlyCell = createRequestLinkModelCell({ model: "gpt-5.6-terra" });
    assert(
      modelOnlyCell.children.length === 2 &&
        modelOnlyCell.children[1]?.textContent === "gpt-5.6-terra",
      "缺失思考强度时不应渲染占位标签",
    );
    const createRequestLinkHttpCell = new Function(
      "document",
      `${httpToneFunctionMatch[0]}\n${badgeFunctionMatch[0]}\n${httpBadgesFunctionMatch[0]}\n${httpCellFunctionMatch[0]}\nreturn createRequestLinkHttpCell;`,
    )(fakeDocument);
    const httpCell = createRequestLinkHttpCell({
      client_http_status: 200,
      upstream_http_status: 429,
    });
    assert(
      httpCell.children[1]?.children?.length === 2 &&
        httpCell.children[1].children[0].textContent === "客户端 200" &&
        httpCell.children[1].children[1].textContent === "上游 429",
      "状态码单元格应真实创建客户端和上游两个独立标签",
    );
    assert(
      httpCell.children[1].children[0].dataset.tone === "success" &&
        httpCell.children[1].children[1].dataset.tone === "danger",
      "客户端成功与上游错误状态码应分别使用绿色和红色语义标签",
    );
    const failedHttpCell = createRequestLinkHttpCell({
      client_http_status: 502,
      upstream_http_status: 429,
    });
    assert(
      failedHttpCell.children[1].children.every((badge) => badge.dataset.tone === "danger"),
      "客户端和上游错误状态码应使用红色错误标签",
    );
    const createRequestLinkContentSection = new Function(
      "document",
      `${truncatedJsonFormatterFunctionMatch[0]}\n${contentFormatterFunctionMatch[0]}\n${contentSectionFunctionMatch[0]}\nreturn createRequestLinkContentSection;`,
    )(fakeDocument);
    const truncatedContentSection = createRequestLinkContentSection(
      "请求内容",
      {
        content_type: "application/json",
        text: '{"model":"gpt-5.6-terra"',
        byte_length: 237717,
        captured_bytes: 65536,
        complete: true,
        truncated: true,
        redacted: false,
        binary: false,
      },
      "暂无请求内容",
      "request",
    );
    const truncatedContentMeta = truncatedContentSection.children[1];
    assert(
      truncatedContentMeta.children.some(
        (item) => item.textContent === "已保留 65536 / 原始 237717 字节",
      ) &&
        truncatedContentMeta.children.some((item) => item.textContent === "传输已结束") &&
        truncatedContentMeta.children.some((item) => item.textContent === "内容已截断"),
      "截断正文应同时显示保留量、原始总字节数、传输结束和内容截断状态",
    );
    const requestViewer = {
      dataset: { requestLinkScrollKey: "request" },
      scrollTop: 83,
      scrollLeft: 11,
    };
    const responseViewer = {
      dataset: { requestLinkScrollKey: "response" },
      scrollTop: 211,
      scrollLeft: 17,
    };
    const attemptsScroller = {
      dataset: { requestLinkScrollKey: "attempts" },
      scrollTop: 9,
      scrollLeft: 73,
    };
    const detailScrollContainer = {
      scrollTop: 137,
      scrollLeft: 5,
      querySelectorAll() {
        return [requestViewer, responseViewer, attemptsScroller];
      },
    };
    const detailScrollState = captureRequestLinkDetailScrollState(detailScrollContainer);
    const rerenderedRequestViewer = {
      dataset: { requestLinkScrollKey: "request" },
      scrollTop: 0,
      scrollLeft: 0,
    };
    const rerenderedResponseViewer = {
      dataset: { requestLinkScrollKey: "response" },
      scrollTop: 0,
      scrollLeft: 0,
    };
    const rerenderedAttemptsScroller = {
      dataset: { requestLinkScrollKey: "attempts" },
      scrollTop: 0,
      scrollLeft: 0,
    };
    detailScrollContainer.querySelectorAll = () => [
      rerenderedRequestViewer,
      rerenderedResponseViewer,
      rerenderedAttemptsScroller,
    ];
    detailScrollContainer.scrollTop = 0;
    detailScrollContainer.scrollLeft = 0;
    restoreRequestLinkDetailScrollState(detailScrollContainer, detailScrollState);
    assert(
      detailScrollContainer.scrollTop === 137 &&
        detailScrollContainer.scrollLeft === 5 &&
        rerenderedRequestViewer.scrollTop === 83 &&
        rerenderedRequestViewer.scrollLeft === 11 &&
        rerenderedResponseViewer.scrollTop === 211 &&
        rerenderedResponseViewer.scrollLeft === 17 &&
        rerenderedAttemptsScroller.scrollTop === 9 &&
        rerenderedAttemptsScroller.scrollLeft === 73,
      "详情轮询重绘后应按稳定角色恢复外层、正文和尝试表滚动位置",
    );
    assert(
      listItemFunctionMatch[0].includes("requestMain.append(url)") &&
        listItemFunctionMatch[0].includes("requestMain.appendChild(session)") &&
        listItemFunctionMatch[0].includes("requestMain.appendChild(requestMainHead)") &&
        listItemFunctionMatch[0].indexOf("requestMain.append(url)") <
          listItemFunctionMatch[0].indexOf("requestMain.appendChild(requestMainHead)") &&
        listItemFunctionMatch[0].includes(
          "button.append(\n          requestMain,\n          createRequestLinkModelCell(entry),\n          statusCell,",
        ),
      "三张表的请求列后应显示模型和思考强度，且 URL/session 位于 POST 和时间上方",
    );
    assert(
      listItemFunctionMatch[0].includes("request-link-session") &&
        listItemFunctionMatch[0].includes("entry?.session_id") &&
        listItemFunctionMatch[0].includes("session.textContent") &&
        !listItemFunctionMatch[0].includes("innerHTML"),
      "三张请求表应通过共享行构造函数安全显示有界 session 标识",
    );
    assert(
      detailRendererFunctionMatch[0].includes(
        "formatRequestLinkTokenValue(getRequestLinkDisplayedInputTokens(entry?.token_details))",
      ) &&
        detailRendererFunctionMatch[0].includes("Codex Session ID") &&
        detailRendererFunctionMatch[0].includes("Codex Turn ID"),
      "请求详情应复用非缓存输入计算，并显示完整 session/turn 标识",
    );
    assert(
      detailRendererFunctionMatch[0].includes("captureRequestLinkDetailScrollState") &&
        detailRendererFunctionMatch[0].includes("restoreRequestLinkDetailScrollState") &&
        inlineScript.includes("viewer.dataset.requestLinkScrollKey = scrollKey"),
      "详情轮询渲染应使用请求/返回稳定键恢复滚动位置",
    );
    const captureScrollIndex = detailRendererFunctionMatch[0].indexOf(
      "captureRequestLinkDetailScrollState",
    );
    const clearDetailIndex = detailRendererFunctionMatch[0].indexOf(
      "refs.requestLinkDetailBody.textContent = '';",
    );
    const restoreScrollIndex = detailRendererFunctionMatch[0].lastIndexOf(
      "restoreRequestLinkDetailScrollState",
    );
    assert(
      captureScrollIndex >= 0 &&
        captureScrollIndex < clearDetailIndex &&
        restoreScrollIndex > clearDetailIndex,
      "详情滚动位置必须在清空 DOM 前捕获，并在全部新节点建立后恢复",
    );
    assert(
      detailPairFunctionMatch[0].includes("createRequestLinkBadge") &&
        detailPairFunctionMatch[0].includes("createRequestLinkHttpBadges") &&
        attemptTableFunctionMatch[0].includes("createRequestLinkTokenBadges") &&
        attemptTableFunctionMatch[0].includes("createRequestLinkHttpBadges"),
      "详情字段和尝试明细应复用结构化圆角标签构造器",
    );
    assert(!listItemFunctionMatch[0].includes("formatRequestLinkTokens(entry?.token_details)"), "请求列表行不应继续使用英文令牌缩写");
    assert(!listItemFunctionMatch[0].includes("formatRequestLinkHttp(entry)"), "请求列表行不应继续使用 C/U 状态码缩写");
    const requestLinksTableHeads = [...html.matchAll(
      /<div class="request-links-table-head" aria-hidden="true">([\s\S]*?)<\/div>/g,
    )].map((match) => match[1]);
    assert(requestLinksTableHeads.length === 3, "管理页应保留三张请求链接表头");
    for (const tableHead of requestLinksTableHeads) {
      const labels = [...tableHead.matchAll(/<span>([^<]+)<\/span>/g)].map((match) => match[1]);
      assert(
        labels.join("|") === "请求|模型 / 思考强度|状态|拦截|状态码|尝试|Token 明细|输出速率|耗时",
        "三张表应统一显示模型和思考强度列，并保持其余列顺序",
      );
    }
    const queuedRequestLinksTableHead = html.match(
      /<div class="queued-request-link-table-head" aria-hidden="true">([\s\S]*?)<\/div>/,
    )?.[1];
    const queuedRequestLinksTableHeadLabels = queuedRequestLinksTableHead
      ? [...queuedRequestLinksTableHead.matchAll(/<span>([^<]+)<\/span>/g)].map((match) => match[1])
      : [];
    assert(
      queuedRequestLinksTableHeadLabels.join("|") === "请求|状态|位置|已等待|进入队列时间",
      "排队列表应单独展示请求、状态、位置、等待时长和入队时间",
    );
    assert(
      queuedItemFunctionMatch[0].includes("textContent") &&
        !queuedItemFunctionMatch[0].includes("innerHTML") &&
        queuedItemFunctionMatch[0].includes("queue_position") &&
        queuedItemFunctionMatch[0].includes("queue_wait_ms") &&
        !queuedItemFunctionMatch[0].includes("createRequestLinkModelCell") &&
        !queuedItemFunctionMatch[0].includes("createRequestLinkTokenCell"),
      "排队行应安全地只显示排队阶段已知字段，不能伪造模型或 Token 信息",
    );
    assert(
      renderQueuedRequestLinksFunctionMatch[0].includes("queued_entries") &&
        renderQueuedRequestLinksFunctionMatch[0].includes("queue_omitted_before") &&
        renderQueuedRequestLinksFunctionMatch[0].includes("queue_omitted_after") &&
        renderQueuedRequestLinksFunctionMatch[0].includes("requestLinksQueuePreviousButton.disabled") &&
        renderQueuedRequestLinksFunctionMatch[0].includes("requestLinksQueueNextButton.disabled"),
      "排队列表应按后端分页元数据更新范围与翻页禁用状态",
    );
    assert(
      loadRequestLinksFunctionMatch[0].includes("url.searchParams.set('queue_offset'") &&
        loadRequestLinksFunctionMatch[0].includes("url.searchParams.set('queue_limit'"),
      "请求链接轮询应保留当前排队页 offset 和 limit",
    );
    assert(
      renderRequestLinksFunctionMatch[0].includes("const activeCount = Number.isInteger(payload?.active_count)") &&
        renderRequestLinksFunctionMatch[0].includes(
          "group === requestLinkGroups.active ? activeCount : group.entries.length",
        ) &&
        renderRequestLinksFunctionMatch[0].includes("String(activeCount) +"),
      "正在请求标题和摘要都应使用同一快照的 active_count，不能在分页后退化为当前页条数",
    );
    const requestLinksTableHeadStyle = html.match(
      /\.request-links-table-head \{([^}]*)\}/,
    )?.[1];
    assert(
      requestLinksTableHeadStyle?.includes("justify-items: center;") &&
        requestLinksTableHeadStyle.includes("text-align: center;"),
      "请求链接表头应在各自网格列内居中",
    );
    const requestLinkButtonStyles = [...html.matchAll(
      /\.request-link-button \{([^}]*)\}/g,
    )].map((match) => match[1]);
    const requestLinkDesktopGridStyle = html.match(
      /\.request-links-table-head,\s*\.request-link-button \{([^}]*)\}/,
    )?.[1];
    const requestLinkMainHeadStyle = html.match(
      /\.request-link-main-head \{([^}]*)\}/,
    )?.[1];
    assert(
      requestLinkButtonStyles.some((style) => style.includes("text-align: center;")) &&
        requestLinkMainHeadStyle?.includes("justify-content: center;"),
      "三张请求列表的数据单元格和 POST/时间应统一居中",
    );
    assert(
      requestLinkDesktopGridStyle?.includes("minmax(96px, 0.95fr)") &&
        html.includes(
          ".request-link-model-cell {\n          grid-column: 1 / -1;\n          grid-row: 2;",
        ) &&
        html.includes(
          ".request-link-status-cell {\n          grid-column: 1;\n          grid-row: 3;",
        ),
      "模型和思考强度列应在桌面保留稳定宽度，并在 620px 下独占第二行",
    );
    const requestLinkHttpBadgesStyle = html.match(
      /\.request-link-http-badges \{([^}]*)\}/,
    )?.[1];
    assert(
      requestLinkHttpBadgesStyle?.includes("flex-direction: column;") &&
        requestLinkHttpBadgesStyle.includes("flex-wrap: nowrap;"),
      "客户端和上游状态码标签应各自独占一行",
    );
    const requestLinkTokenBadgesStyle = html.match(
      /\.request-link-token-badges \{([^}]*)\}/,
    )?.[1];
    assert(
      requestLinkTokenBadgesStyle?.includes("flex-wrap: wrap;") &&
        requestLinkTokenBadgesStyle.includes("justify-content: center;"),
      "逐字段 Token 标签应居中换行且不撑宽列表",
    );
    const requestLinkNotInterceptedStyle = html.match(
      /\.request-link-intercept\[data-state="not_intercepted"\] \{([^}]*)\}/,
    )?.[1];
    assert(
      requestLinkNotInterceptedStyle?.includes("color: #17614f;") &&
        requestLinkNotInterceptedStyle.includes("background: rgba(31, 111, 95, 0.12);"),
      "未拦截应使用绿色成功语义",
    );
    const attemptCellStyle = html.match(
      /\.request-link-attempt-table th,\s*\.request-link-attempt-table td \{([^}]*)\}/,
    )?.[1];
    assert(
      attemptCellStyle?.includes("text-align: center;") &&
        attemptCellStyle.includes("vertical-align: middle;"),
      "尝试明细表头和数据应居中对齐",
    );
    const requestLinkHttpBadgeStyle = html.match(
      /\.request-link-http-badge \{([^}]*)\}/,
    )?.[1];
    assert(
      requestLinkHttpBadgeStyle?.includes("border-radius: 6px;"),
      "客户端和上游状态码标签应保持圆角样式",
    );
    const requestLinkBadgeStyle = html.match(
      /\.request-link-badge,\s*\.request-link-http-badge \{([^}]*)\}/,
    )?.[1];
    assert(
      requestLinkBadgeStyle?.includes("border-radius: 6px;") &&
        requestLinkBadgeStyle.includes("max-width: 100%;"),
      "详情和尝试明细的通用标签应保持圆角并允许受控换行",
    );
    for (const marker of [
      "requestLinksPath",
      "interceptErrorsPath",
      'id="requestLinksMeta"',
      'id="requestLinksTables"',
      'id="requestLinksActiveList"',
      'id="requestLinksSuccessList"',
      'id="requestLinksFailureList"',
      'id="requestLinksActiveCount"',
      'id="requestLinksSuccessCount"',
      'id="requestLinksFailureCount"',
      'id="requestLinksActiveProxyCount"',
      'id="requestLinksQueuedCount"',
      'id="requestLinksQueuedList"',
      'id="requestLinksQueuePageMeta"',
      'id="requestLinksQueuePreviousButton"',
      'id="requestLinksQueueNextButton"',
      'id="maxConcurrentRequestsEnabledInput"',
      'id="maxConcurrentRequestsInput"',
      'id="interceptErrorsMeta"',
      'id="interceptErrorsList"',
      'id="requestLinkDetailDialog"',
      'id="requestLinkDetailBody"',
      'data-request-link-seq',
      "request-link-status",
      "准备请求",
      "运行中",
      "已请求完毕",
      "请求失败",
      "renderRequestLinks",
      "loadRequestLinks",
      "openRequestLinkDetail",
      "renderRequestLinkDetail",
      "createRequestLinkContentSection",
      "getRequestLinkFinalActionLabel",
      "网关请求编号",
      "Codex Session ID",
      "Codex Turn ID",
      "推理强度",
      "请求体大小（字节）",
      "脱敏请求地址",
      "上游尝试次数",
      "内部重试次数",
      "客户端 / 上游状态码",
      "最终尝试被拦截",
      "Token 与输出速率",
      "Token 明细",
      "输入 Token（不含缓存）",
      "缓存输入 Token",
      "缓存创建 Token",
      "推理 Token（上游 usage）",
      "输出 Token",
      "总 Token",
      "每秒输出 Token 数",
      "尝试明细",
      "请求内容",
      "返回内容",
      "内容已截断",
      "未脱敏内容",
      "拦截报错",
      "正在读取拦截报错...",
      "最近 7 天没有拦截报错",
      "持久化暂时异常，当前数据可能仅存在内存",
      "最多 2000 条",
      "openInterceptErrorGroupKeys",
      "latestInterceptErrorGroups",
      "loadInterceptErrors",
      "renderInterceptErrors",
      "createInterceptErrorContentSection",
      "openInterceptErrorContent",
      "data-intercept-error-content",
      "data-intercept-error-group-key",
      "data-intercept-error-record-index",
      "查看返回",
      "getRequestLinkGroup(entry)",
      "syncConcurrencyLimitControlsFromForm",
      "createQueuedRequestLinkItem",
      "renderQueuedRequestLinks",
      "queued_entries",
      "queue_offset",
      "queue_limit",
      "data-request-links-queue-page",
      "refs.requestLinksTables.addEventListener('click'",
      "grid-template-columns: minmax(0, 1fr);",
      "grid-template-columns: minmax(0, 1.1fr) minmax(0, 0.9fr);",
      "request-link-http-badge",
      "request-link-model-cell",
      "request-link-model-name",
      "request-link-reasoning-effort-badge",
      "@media (max-width: 1100px)",
    ]) {
      assert(html.includes(marker), `管理页缺少请求链接功能标记: ${marker}`);
    }
    for (const removedMarker of [
      'id="requestLinksLimitInput"',
      "codexRetryGatewayRequestLinksLimit",
      "scheduleRequestLinksLimitApply",
      "url.searchParams.set('limit'",
    ]) {
      assert(!html.includes(removedMarker), `管理页不应继续包含 ${removedMarker}`);
    }
    assert(
      !html.includes(
        "refs.requestLinksActiveProxyCount.textContent = String(activeProxyRequestCount);",
      ),
      "status attempt 指标不应覆盖请求链接快照计算出的外层并发数",
    );
    for (const forbiddenDetailLabel of [
      "Gateway Request ID",
      "Reasoning Effort",
      "Attempt 明细",
      "Input Token",
      "Reasoning Token",
      "Output Token",
      "Total Token",
      "Output TPS",
      "Visible Output TPS",
      "Reasoning Adjusted TPS",
      "输入令牌",
      "缓存输入令牌",
      "推理令牌",
      "输出令牌",
      "总令牌",
      "令牌与输出速率",
      "令牌明细",
      "输入 Token（含缓存）",
      "缓存输入 Token（输入子集）",
    ]) {
      assert(
        !html.includes(forbiddenDetailLabel),
        `详情字段仍存在英文文案: ${forbiddenDetailLabel}`,
      );
    }

    const snapshotBeforeRetained = await readRequestLinks(gatewayOrigin);
    const retainedActiveSeq = snapshotBeforeRetained.latest_seq + 1;

    const retainedActiveRequest = startPausedProxyRequest(
      gatewayOrigin,
      "/request-002?retention=active",
      "{}",
    );
    retainedActiveRequest.request.end("{}");
    const retainedActiveRequestPromise = retainedActiveRequest.responsePromise;
    await waitForRequestLink(
      gatewayOrigin,
      (entry) => entry.seq === retainedActiveSeq && entry.status === "running",
      "长请求应先进入正在请求状态",
    );
    maybeReleaseHoldFixture();
    if (!holdMode) {
      for (let index = 108; index <= 207; index += 1) {
        const response = await fetchWithTimeout(`${gatewayOrigin}/retention-${index}`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: "{}",
        });
        assert(response.status === 200, `保留测试请求 ${index} 应返回 200`);
        await withTimeout(
          response.arrayBuffer(),
          5000,
          `保留测试请求 ${index} 正文读取超时`,
        );
      }
      const retainedActiveSnapshot = await readRequestLinks(gatewayOrigin);
      assert(retainedActiveSnapshot.total_entries === 100, "请求链接保留总量仍应限制为 100");
      assert(
        retainedActiveSnapshot.entries.some(
          (entry) => entry.seq === retainedActiveSeq && entry.status === "running",
        ),
        "滚动上限应优先保留正在请求的长请求",
      );
      const limitedActiveSnapshot = await readRequestLinks(gatewayOrigin, 7);
      assert(limitedActiveSnapshot.entries.length === 7, "limit=7 仍应返回 7 条请求链接");
      assert(
        limitedActiveSnapshot.entries.some(
          (entry) => entry.seq === retainedActiveSeq && entry.status === "running",
        ),
        "较小显示条数也应优先包含正在请求的条目",
      );
      releaseRunningFixture?.();
      const retainedActiveResponse = await withTimeout(
        retainedActiveRequestPromise,
        10000,
        "滚动保留测试长请求释放后未能在限定时间内完成",
      );
      assert(retainedActiveResponse.status === 200, "长请求释放后应正常完成");
    }

    if (holdMode) {
      process.stdout.write(
        `READY ${gatewayOrigin}/__codex_retry_gateway/ui stop=${fixtureStopUrl}\n`,
      );
      await withTimeout(
        new Promise((resolve) => {
          releaseBrowserFixture = resolve;
          maybeReleaseHoldFixture();
        }),
        120000,
        "HOLD 未在限定时间内收到 stop",
      );
      const retainedActiveResponse = await withTimeout(
        retainedActiveRequestPromise,
        10000,
        "HOLD 长请求在收到 stop 后未能在限定时间内完成",
      );
      assert(retainedActiveResponse.status === 200, "HOLD 长请求释放后应正常完成");
    }
    passedGatewayPort = gatewayPort;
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
  process.stdout.write(`PASS request links on isolated port ${passedGatewayPort}\n`);
}

run().catch((error) => {
  process.stderr.write(`${error?.stack || error}\n`);
  process.exitCode = 1;
});
