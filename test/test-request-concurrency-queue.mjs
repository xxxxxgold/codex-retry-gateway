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

function createDeferred() {
  let resolve = null;
  const promise = new Promise((nextResolve) => {
    resolve = nextResolve;
  });
  return { promise, resolve, settled: false };
}

function settleDeferred(deferred) {
  if (!deferred || deferred.settled) {
    return;
  }
  deferred.settled = true;
  deferred.resolve();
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
  const child = spawn(process.execPath, [gatewayEntry, "--config", configPath, "--log", logPath], {
    cwd: gatewayRoot,
    env: { ...process.env },
    stdio: ["ignore", "pipe", "pipe"],
  });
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

async function waitForHealth(origin, child, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`隔离 gateway 提前退出:\n${child.getOutput()}`);
    }
    try {
      const response = await fetchWithTimeout(
        `${origin}/__codex_retry_gateway/health`,
        { cache: "no-store" },
        Math.min(1000, Math.max(1, deadline - Date.now())),
      );
      const payload = await response.json();
      if (response.ok && payload?.ok === true && payload?.process_id === child.pid) {
        return;
      }
    } catch {
      // gateway 尚未完成监听时继续轮询。
    }
    await new Promise((resolve) => setTimeout(resolve, 30));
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

async function waitFor(predicate, message, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  let lastError = null;
  while (Date.now() < deadline) {
    try {
      const result = await predicate();
      if (result) {
        return result;
      }
    } catch (error) {
      lastError = error;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(lastError ? `${message}: ${lastError.message}` : message);
}

function startJsonRequest(
  origin,
  id,
  body = { model: "gpt-test", input: "queue-test" },
  pathname = "/responses",
) {
  const requestBody = JSON.stringify(body);
  const requestUrl = new URL(pathname, origin);
  requestUrl.searchParams.set("queue_id", id);
  let request = null;
  const responsePromise = new Promise((resolve, reject) => {
    let settled = false;
    const settle = (callback, value) => {
      if (settled) {
        return;
      }
      settled = true;
      callback(value);
    };
    request = http.request(
      requestUrl,
      {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "content-length": Buffer.byteLength(requestBody),
        },
      },
      (response) => {
        const chunks = [];
        response.on("data", (chunk) => chunks.push(chunk));
        response.once("error", (error) => settle(reject, error));
        response.once("end", () => {
          settle(resolve, {
            status: response.statusCode,
            body: Buffer.concat(chunks).toString("utf8"),
          });
        });
      },
    );
    request.once("error", (error) => settle(reject, error));
    request.end(requestBody);
  });
  // 失败清理时连接可能先于断言关闭，避免未处理 rejection 遮蔽主失败。
  void responsePromise.catch(() => {});
  return { request, responsePromise };
}

async function readJsonResponse(url, options = {}, timeoutMs = 5000) {
  const response = await fetchWithTimeout(url, options, timeoutMs);
  const payload = await response.json();
  return { response, payload };
}

async function readRequestLinks(origin, queueOffset = 0, queueLimit = 100) {
  const url = new URL("/__codex_retry_gateway/api/request-links", origin);
  url.searchParams.set("queue_offset", String(queueOffset));
  url.searchParams.set("queue_limit", String(queueLimit));
  const { response, payload } = await readJsonResponse(url, { cache: "no-store" });
  assert(response.status === 200 && payload?.ok === true, "请求链接 API 应可读取");
  return payload;
}

function getQueueRequestId(entry) {
  try {
    return new URL(entry?.url).searchParams.get("queue_id");
  } catch {
    return null;
  }
}

function findRequestLinkByQueueId(snapshot, id) {
  return [...(snapshot?.entries || []), ...(snapshot?.queued_entries || [])].find(
    (entry) => getQueueRequestId(entry) === id,
  );
}

async function postConfig(origin, payload) {
  const { response, payload: responsePayload } = await readJsonResponse(
    `${origin}/__codex_retry_gateway/api/config`,
    {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload),
    },
  );
  return { response, payload: responsePayload };
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-request-concurrency-queue-"));
  let gateway = null;
  let upstream = null;
  const upstreamOrder = [];
  const upstreamAttemptCounts = new Map();
  const responseGates = new Map();
  let releaseAllResponses = false;

  const getResponseGate = (id) => {
    let gate = responseGates.get(id);
    if (!gate) {
      gate = createDeferred();
      responseGates.set(id, gate);
    }
    if (releaseAllResponses) {
      settleDeferred(gate);
    }
    return gate;
  };

  try {
    const upstreamPort = await getFreePort();
    upstream = http.createServer((req, res) => {
      const requestUrl = new URL(req.url || "/", `http://127.0.0.1:${upstreamPort}`);
      const id = requestUrl.searchParams.get("queue_id") || "unknown";
      req.resume();
      req.once("end", async () => {
        upstreamOrder.push(id);
        const attemptCount = (upstreamAttemptCounts.get(id) || 0) + 1;
        upstreamAttemptCounts.set(id, attemptCount);
        if (id === "retry-holder" && attemptCount === 1) {
          res.writeHead(503, { "content-type": "application/json; charset=utf-8" });
          res.end(JSON.stringify({ error: { message: "retry fixture upstream failure" } }));
          return;
        }
        await getResponseGate(id).promise;
        res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ ok: true, id }));
      });
    });
    upstream.listen(upstreamPort, "127.0.0.1");
    await once(upstream, "listening");

    const gatewayPort = await getFreePort();
    assert(gatewayPort !== 4610, "隔离测试不得使用正在运行的 4610 端口");
    const configPath = path.join(tempRoot, "config.json");
    const logPath = path.join(tempRoot, "gateway.log");
    const originalCodexConfigPath = path.join(tempRoot, "codex-config.toml");
    const restoreBackupPath = path.join(tempRoot, "codex-config.backup.toml");
    const runtimeStatePath = path.join(tempRoot, "state.json");
    await writeFile(originalCodexConfigPath, '[model_providers.test]\nbase_url = "http://gateway.invalid"\n', "utf8");
    await writeFile(restoreBackupPath, '[model_providers.test]\nbase_url = "http://original.invalid"\n', "utf8");
    await writeFile(
      runtimeStatePath,
      `${JSON.stringify({
        provider_name: "test",
        codex_config_path: originalCodexConfigPath,
        latest_backup_path: restoreBackupPath,
      }, null, 2)}\n`,
      "utf8",
    );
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

    gateway = startGateway(configPath, logPath);
    const origin = `http://127.0.0.1:${gatewayPort}`;
    await waitForHealth(origin, gateway);

    const { response: initialStatusResponse, payload: initialStatus } = await readJsonResponse(
      `${origin}/__codex_retry_gateway/api/status`,
      { cache: "no-store" },
    );
    assert(initialStatusResponse.status === 200 && initialStatus?.ok === true, "status 应可读取");
    assert(
      initialStatus.config?.max_concurrent_requests_enabled === true &&
        initialStatus.config?.max_concurrent_requests === 15,
      "稀疏旧配置应在运行时补齐默认开启的 15 个并发槽位",
    );

    const enableTwo = await postConfig(origin, { max_concurrent_requests: 2 });
    assert(enableTwo.response.status === 200 && enableTwo.payload?.ok === true, "上限 2 应可保存");
    assert(
      enableTwo.payload.config?.max_concurrent_requests_enabled === true &&
        enableTwo.payload.config?.max_concurrent_requests === 2,
      "保存上限后应保留开启状态并立即返回生效配置",
    );

    const firstWave = ["first-1", "first-2", "first-3", "first-4", "first-5"].map((id) =>
      startJsonRequest(origin, id),
    );
    const queuedSnapshot = await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      return snapshot.active_count === 2 && snapshot.queued_count === 3 ? snapshot : null;
    }, "上限 2 时应在同一快照中看到 2 个执行和 3 个排队请求");
    await waitFor(
      () => upstreamOrder.length >= 2,
      "获得逻辑执行槽的队首两个请求应继续完成 body 读取并到达上游",
    );
    assert(
      upstreamOrder.join(",") === "first-1,first-2",
      `上游开始顺序应只含队首两个请求，实际为 ${upstreamOrder.join(",")}`,
    );
    assert(
      queuedSnapshot.concurrency_limit_enabled === true && queuedSnapshot.concurrency_limit === 2,
      "排队快照应包含当前启用的并发上限",
    );
    assert(
      queuedSnapshot.queued_entries?.map((entry) => entry.queue_position).join(",") === "1,2,3",
      "排队位置必须从 1 开始并保持 FIFO",
    );
    assert(
      queuedSnapshot.queued_entries?.map((entry) => new URL(entry.url).searchParams.get("queue_id")).join(",") ===
        "first-3,first-4,first-5",
      "已有 waiter 时新请求不得插队",
    );
    assert(
      queuedSnapshot.queued_entries.every(
        (entry) =>
          entry.phase === "admission_queued" &&
          entry.attempt_count === 0 &&
          entry.body_bytes === null &&
          entry.model === null,
      ),
      "admission queue 必须单独标记，且不得预读正文、创建 upstream attempt 或推断模型",
    );

    const raiseToFour = await postConfig(origin, { max_concurrent_requests: 4 });
    assert(
      raiseToFour.response.status === 200 &&
        raiseToFour.payload?.config?.max_concurrent_requests === 4,
      "运行中将上限从 2 调高到 4 应立即生效",
    );
    const raisedSnapshot = await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      return snapshot.active_count === 4 && snapshot.queued_count === 1 ? snapshot : null;
    }, "调高上限后应按 FIFO 立即再放行两个 waiter");
    await waitFor(
      () => upstreamOrder.includes("first-3") && upstreamOrder.includes("first-4"),
      "调高上限后已获槽的两个 waiter 应抵达假上游",
    );
    assert(
      !upstreamOrder.includes("first-5"),
      "调高上限只能放行原队首两个 waiter，不能越过 first-5",
    );
    assert(
      raisedSnapshot.queued_entries?.length === 1 &&
        getQueueRequestId(raisedSnapshot.queued_entries[0]) === "first-5" &&
        raisedSnapshot.queued_entries[0].queue_position === 1,
      "调高上限后剩余 waiter 应保留原 FIFO 位置",
    );

    const lowerToOne = await postConfig(origin, { max_concurrent_requests: 1 });
    assert(
      lowerToOne.response.status === 200 &&
        lowerToOne.payload?.config?.max_concurrent_requests === 1,
      "运行中将上限从 4 调低到 1 应立即生效",
    );
    const loweredSnapshot = await readRequestLinks(origin);
    assert(
      loweredSnapshot.active_count === 4 && loweredSnapshot.queued_count === 1,
      "调低上限不得抢占已获槽的四个请求",
    );
    for (const index of [0, 1, 2]) {
      const id = `first-${index + 1}`;
      settleDeferred(responseGates.get(id));
      await firstWave[index].responsePromise;
      const snapshot = await waitFor(async () => {
        const nextSnapshot = await readRequestLinks(origin);
        return nextSnapshot.active_count === 3 - index && nextSnapshot.queued_count === 1
          ? nextSnapshot
          : null;
      }, "调低上限后应等待已获槽请求逐个结束");
      assert(
        !upstreamOrder.includes("first-5") &&
          getQueueRequestId(snapshot.queued_entries?.[0]) === "first-5",
        "active 尚未降为 0 时不得放行调低上限前的 waiter",
      );
    }
    settleDeferred(responseGates.get("first-4"));
    await firstWave[3].responsePromise;
    await waitFor(
      () => upstreamOrder.includes("first-5"),
      "active 降为 0 后应放行原 FIFO 队首",
    );
    assert(
      ["first-1", "first-2", "first-3", "first-4"].every(
        (id) => upstreamOrder.indexOf(id) < upstreamOrder.indexOf("first-5"),
      ),
      "调低上限后的最终放行必须等待所有已获槽请求结束",
    );

    const unlimitedWaiter = startJsonRequest(origin, "unlimited-waiter");
    await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      return snapshot.active_count === 1 && snapshot.queued_count === 1 ? snapshot : null;
    }, "关闭上限前应形成一个待排空 waiter");
    const disableLimit = await postConfig(origin, { max_concurrent_requests_enabled: false });
    assert(disableLimit.response.status === 200 && disableLimit.payload?.ok === true, "关闭上限应可保存");
    assert(
      disableLimit.payload.config?.max_concurrent_requests_enabled === false &&
        disableLimit.payload.config?.max_concurrent_requests === 1,
      "关闭开关时应保留当前上限数值",
    );
    await waitFor(
      () => upstreamOrder.includes("unlimited-waiter"),
      "关闭上限后应立即 FIFO 排空已有 waiter",
    );
    const unlimitedNew = startJsonRequest(origin, "unlimited-new");
    const unlimitedSnapshot = await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      return snapshot.active_count === 3 && snapshot.queued_count === 0 ? snapshot : null;
    }, "关闭上限后新请求应直通且不再排队");
    assert(
      unlimitedSnapshot.concurrency_limit_enabled === false && unlimitedSnapshot.queued_count === 0,
      "关闭上限后快照应显示不限且没有保留 waiter",
    );
    assert(
      upstreamOrder.indexOf("first-5") < upstreamOrder.indexOf("unlimited-waiter") &&
        upstreamOrder.indexOf("unlimited-waiter") < upstreamOrder.indexOf("unlimited-new"),
      "关闭上限时既有 waiter 必须先于之后的新请求获准执行",
    );
    releaseAllResponses = true;
    for (const gate of responseGates.values()) {
      settleDeferred(gate);
    }
    const firstWaveResponses = await Promise.all([
      ...firstWave.map(({ responsePromise }) => responsePromise),
      unlimitedWaiter.responsePromise,
      unlimitedNew.responsePromise,
    ]);
    assert(firstWaveResponses.every((response) => response.status === 200), "动态上限请求应全部成功收口");

    const invalidBoolean = await postConfig(origin, { max_concurrent_requests_enabled: "false" });
    assert(
      invalidBoolean.response.status === 400 && invalidBoolean.payload?.error?.code === "invalid_config",
      "并发开关只能接受 JSON boolean",
    );
    const invalidLimit = await postConfig(origin, { max_concurrent_requests: 65 });
    assert(
      invalidLimit.response.status === 400 && invalidLimit.payload?.error?.code === "invalid_config",
      "并发上限必须拒绝 1..64 以外的值",
    );
    const invalidZero = await postConfig(origin, { max_concurrent_requests: 0 });
    assert(
      invalidZero.response.status === 400 && invalidZero.payload?.error?.code === "invalid_config",
      "并发上限必须拒绝 0",
    );

    releaseAllResponses = false;
    const enableOne = await postConfig(origin, {
      max_concurrent_requests_enabled: true,
      max_concurrent_requests: 1,
    });
    assert(enableOne.response.status === 200 && enableOne.payload?.ok === true, "重新开启上限 1 应可保存");

    const abortActive = startJsonRequest(origin, "abort-active");
    await waitFor(() => upstreamOrder.includes("abort-active"), "断开测试的首个请求应获得唯一执行槽位");
    const abortStatusBefore = await readJsonResponse(
      `${origin}/__codex_retry_gateway/api/status`,
      { cache: "no-store" },
    );
    assert(abortStatusBefore.response.status === 200, "断开前 status 应可读取");
    const abortWaiter = startJsonRequest(origin, "abort-waiter");
    const abortFollower = startJsonRequest(origin, "abort-follower");
    await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      return snapshot.active_count === 1 && snapshot.queued_count === 2 ? snapshot : null;
    }, "断开测试应先形成两个 FIFO waiter");
    abortWaiter.request.destroy();
    const abortSnapshot = await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      const abortedEntry = findRequestLinkByQueueId(snapshot, "abort-waiter");
      const followerEntry = findRequestLinkByQueueId(snapshot, "abort-follower");
      return abortedEntry?.status === "failed" &&
        abortedEntry.final_action === "client_disconnected" &&
        followerEntry?.status === "queued" &&
        followerEntry.queue_position === 1
        ? { snapshot, abortedEntry }
        : null;
    }, "排队客户端断开后应以 client_disconnected 收口并让后继 waiter 前移");
    assert(
      abortSnapshot.abortedEntry.attempt_count === 0 && abortSnapshot.abortedEntry.body_bytes === null,
      "排队客户端断开前不得读取正文或创建 upstream attempt",
    );
    assert(!upstreamOrder.includes("abort-waiter"), "已断开的排队请求不得访问假上游");
    const abortStatusAfter = await readJsonResponse(
      `${origin}/__codex_retry_gateway/api/status`,
      { cache: "no-store" },
    );
    assert(
      abortStatusAfter.payload?.metrics?.total_proxy_request_count ===
        abortStatusBefore.payload?.metrics?.total_proxy_request_count &&
        abortStatusAfter.payload?.metrics?.active_proxy_request_count ===
          abortStatusBefore.payload?.metrics?.active_proxy_request_count,
      "排队断开不能改变 attempt 级代理总数或当前活动 attempt 数",
    );
    settleDeferred(responseGates.get("abort-active"));
    await abortActive.responsePromise;
    await waitFor(
      () => upstreamOrder.includes("abort-follower"),
      "断开后队首后的 waiter 应在释放槽位后继续前移执行",
    );
    settleDeferred(responseGates.get("abort-follower"));
    await abortFollower.responsePromise;

    const bulkActive = startJsonRequest(origin, "bulk-active");
    await waitFor(() => upstreamOrder.includes("bulk-active"), "第一条批量请求应获得唯一执行槽位");
    const bulkWaiters = Array.from({ length: 100 }, (_, index) =>
      startJsonRequest(origin, `bulk-${index + 1}`),
    );
    const bulkSnapshot = await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      return snapshot.active_count === 1 && snapshot.queued_count === 100 ? snapshot : null;
    }, "上限 1 时应接纳 100 条轻量 waiter", 15000);
    assert(
      bulkSnapshot.queued_entries?.length === 100 &&
        bulkSnapshot.queue_omitted_before === 0 &&
        bulkSnapshot.queue_omitted_after === 0,
      "队列达到 hard cap 时 API 应准确返回全部 100 条 waiter",
    );
    assert(
      bulkSnapshot.queued_entries?.[0]?.queue_position === 1 &&
        bulkSnapshot.queued_entries?.at(-1)?.queue_position === 100,
      "排队首页位置应连续覆盖第 1 至 100 条",
    );
    assert(
      bulkSnapshot.queued_entries.every((entry) => entry.attempt_count === 0 && entry.body_bytes === null),
      "已接纳 waiter 不得读取正文或创建 attempt",
    );
    const overflowWaiter = startJsonRequest(origin, "bulk-101");
    const overflowResponse = await Promise.race([
      overflowWaiter.responsePromise,
      new Promise((_, reject) => setTimeout(
        () => reject(new Error("第 101 个 waiter 未及时返回 gateway_queue_full")),
        5000,
      )),
    ]);
    const overflowPayload = JSON.parse(overflowResponse.body);
    assert(
      overflowResponse.status === 503 &&
        overflowPayload?.error?.type === "codex_retry_gateway_error" &&
        overflowPayload?.error?.code === "gateway_queue_full",
      "第 101 个 waiter 应立即返回稳定 503 gateway_queue_full",
    );
    assert(
      !upstreamOrder.includes("bulk-101") &&
        !upstreamAttemptCounts.has("bulk-101"),
      "queue full 拒绝不得创建 attempt 或访问上游",
    );
    const lastQueuePage = await readRequestLinks(origin, 100, 100);
    assert(
      lastQueuePage.queued_count === 100 &&
        lastQueuePage.queue_omitted_before === 100 &&
        lastQueuePage.queue_omitted_after === 0 &&
        lastQueuePage.queued_entries?.length === 0,
      "队列 hard cap 后的末页范围应准确且没有第 101 条 waiter",
    );

    const disableBulkLimit = await postConfig(origin, { max_concurrent_requests_enabled: false });
    assert(disableBulkLimit.response.status === 200 && disableBulkLimit.payload?.ok === true, "批量排队时关闭上限应可保存");
    releaseAllResponses = true;
    for (const gate of responseGates.values()) {
      settleDeferred(gate);
    }
    const bulkResponses = await Promise.all([
      bulkActive.responsePromise,
      ...bulkWaiters.map(({ responsePromise }) => responsePromise),
    ]);
    assert(
      bulkResponses.every((response) => response.status === 200),
      "前 100 个已接纳 waiter 应全部成功收口",
    );

    releaseAllResponses = false;
    const enableLimitedPaths = await postConfig(origin, {
      max_concurrent_requests_enabled: true,
      max_concurrent_requests: 1,
      upstream_unavailable_retry: {
        enabled: true,
        max_retries: 1,
        interval_ms: 400,
      },
    });
    assert(enableLimitedPaths.response.status === 200, "路径与重试验证前应能重新启用上限 1");

    const bypassActive = startJsonRequest(origin, "bypass-active");
    await waitFor(() => upstreamOrder.includes("bypass-active"), "普通请求应获得唯一执行槽位");
    const bypassWaiter = startJsonRequest(
      origin,
      "bypass-waiter",
      undefined,
      "/unlisted-proxy-path",
    );
    const bypassQueueSnapshot = await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      return snapshot.active_count === 1 && snapshot.queued_count === 1 ? snapshot : null;
    }, "endpoints 外的普通 bypass 请求也应进入同一队列");
    assert(
      getQueueRequestId(bypassQueueSnapshot.queued_entries?.[0]) === "bypass-waiter" &&
        !upstreamOrder.includes("bypass-waiter"),
      "bypass 请求在没有槽位时不得绕过 FIFO 调度器",
    );
    const healthDuringQueue = await readJsonResponse(
      `${origin}/__codex_retry_gateway/health`,
      { cache: "no-store" },
    );
    const statusDuringQueue = await readJsonResponse(
      `${origin}/__codex_retry_gateway/api/status`,
      { cache: "no-store" },
    );
    const configDuringQueue = await postConfig(origin, { max_concurrent_requests: 1 });
    assert(
      healthDuringQueue.response.status === 200 && healthDuringQueue.payload?.ok === true &&
        statusDuringQueue.response.status === 200 && statusDuringQueue.payload?.ok === true &&
        configDuringQueue.response.status === 200 && configDuringQueue.payload?.ok === true,
      "队列饱和时 health、status 和 config 管理面仍必须可访问",
    );
    settleDeferred(responseGates.get("bypass-active"));
    await bypassActive.responsePromise;
    await waitFor(
      () => upstreamOrder.includes("bypass-waiter"),
      "普通请求释放槽位后 bypass waiter 应继续按 FIFO 执行",
    );
    settleDeferred(responseGates.get("bypass-waiter"));
    await bypassWaiter.responsePromise;

    const retryHolder = startJsonRequest(origin, "retry-holder");
    await waitFor(
      () => upstreamAttemptCounts.get("retry-holder") === 1,
      "重试 holder 的首个上游 attempt 应已返回可重试失败",
    );
    const retryFollower = startJsonRequest(origin, "retry-follower");
    const retryWaitSnapshot = await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      const holderEntry = findRequestLinkByQueueId(snapshot, "retry-holder");
      return snapshot.active_count === 1 &&
        snapshot.queued_count === 1 &&
        holderEntry?.attempt_count === 1 &&
        holderEntry?.phase === "retry_waiting" &&
        !upstreamOrder.includes("retry-follower")
        ? snapshot
        : null;
    }, "内部 retry wait 期间 holder 必须继续占用外层执行槽位");
    assert(
      getQueueRequestId(retryWaitSnapshot.queued_entries?.[0]) === "retry-follower",
      "内部 retry wait 期间后续普通请求必须保持 queued",
    );
    await waitFor(
      () => upstreamAttemptCounts.get("retry-holder") === 2,
      "HTTP 5xx 策略重试应创建第二个真实 upstream attempt",
    );
    assert(
      !upstreamOrder.includes("retry-follower"),
      "重试 holder 尚未终态前，follower 不得获得执行槽位",
    );
    settleDeferred(responseGates.get("retry-holder"));
    const retryHolderResponse = await retryHolder.responsePromise;
    assert(retryHolderResponse.status === 200, "重试 holder 的第二次 attempt 应成功收口");
    await waitFor(
      () => upstreamOrder.includes("retry-follower"),
      "重试 holder 终态后才可放行 follower",
    );
    settleDeferred(responseGates.get("retry-follower"));
    const retryFollowerResponse = await retryFollower.responsePromise;
    assert(retryFollowerResponse.status === 200, "重试后放行的 follower 应正常成功收口");

    const enableShutdownLimit = await postConfig(origin, {
      max_concurrent_requests_enabled: true,
      max_concurrent_requests: 1,
    });
    assert(enableShutdownLimit.response.status === 200, "关闭验证前应保持上限 1");
    const shutdownActive = startJsonRequest(origin, "shutdown-active");
    await waitFor(() => upstreamOrder.includes("shutdown-active"), "关闭测试的首个请求应获得唯一执行槽位");
    const shutdownDisconnected = startJsonRequest(origin, "shutdown-disconnected");
    const shutdownQueued = startJsonRequest(origin, "shutdown-queued");
    await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      return snapshot.active_count === 1 && snapshot.queued_count === 2 ? snapshot : null;
    }, "关闭测试应形成两个排队请求");
    shutdownDisconnected.request.destroy();
    await waitFor(async () => {
      const snapshot = await readRequestLinks(origin);
      const entry = findRequestLinkByQueueId(snapshot, "shutdown-disconnected");
      return entry?.status === "failed" && entry.final_action === "client_disconnected" ? entry : null;
    }, "先断开的排队客户端应在关闭前保持 client_disconnected 终态");
    const restoreResult = await readJsonResponse(
      `${origin}/__codex_retry_gateway/api/restore`,
      { method: "POST", headers: { "content-type": "application/json" }, body: "{}" },
    );
    assert(
      restoreResult.response.status === 202 && restoreResult.payload?.ok === true,
      "隔离 restore 应触发既有 graceful shutdown 路径",
    );
    const shutdownQueuedResponse = await shutdownQueued.responsePromise;
    const shutdownQueuedPayload = JSON.parse(shutdownQueuedResponse.body);
    assert(
      shutdownQueuedResponse.status === 503 &&
        shutdownQueuedPayload?.error?.type === "codex_retry_gateway_error" &&
        shutdownQueuedPayload?.error?.code === "gateway_shutting_down",
      "关闭时仍在排队的请求应收到稳定 gateway_shutting_down 503",
    );
    assert(!upstreamOrder.includes("shutdown-queued"), "关闭收口的排队请求不得在 shutdown 后访问假上游");
    settleDeferred(responseGates.get("shutdown-active"));
    const shutdownActiveResponse = await shutdownActive.responsePromise;
    assert(shutdownActiveResponse.status === 200, "已获准执行的请求应在 shutdown drain 内正常收口");
    await waitForChildExit(gateway, 5000);

    process.stdout.write(`PASS request concurrency queue on isolated port ${gatewayPort}\n`);
  } finally {
    releaseAllResponses = true;
    for (const gate of responseGates.values()) {
      settleDeferred(gate);
    }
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
