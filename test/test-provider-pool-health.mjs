#!/usr/bin/env node

import assert from "node:assert/strict";

import {
  createProviderPoolHealthRuntime,
  getProviderPoolHealthDecision,
  getProviderPoolHealthSnapshot,
  manualReleaseProviderPoolHealth,
  recordProviderPoolHealthFailure,
  recordProviderPoolHealthSuccess,
  refreshProviderPoolHealth,
  releaseProviderPoolHealthProbe,
  releaseProviderPoolHealthRequest,
  retireProviderPoolHealthIdentity,
  tryAcquireProviderPoolHealthProbe,
  updateProviderPoolHealthConfig,
} from "../provider-pool-health.mjs";

function createClock(startMs = 1_000_000) {
  let currentMs = startMs;
  return {
    now: () => currentMs,
    advance: (deltaMs) => { currentMs += deltaMs; },
  };
}

function providerPool(overrides = {}) {
  return {
    cooldown: {
      enabled: true,
      default_429_ms: 60_000,
      all_accounts_429_window_ms: 60_000,
      capacity_ms: 30_000,
      model_error_ms: 300_000,
      retry_after_min_ms: 1_000,
      retry_after_max_ms: 900_000,
      ...overrides.cooldown,
    },
    circuit_breaker: {
      enabled: true,
      transport_failure_threshold: 2,
      transport_window_ms: 30_000,
      http_5xx_failure_threshold: 3,
      http_5xx_window_ms: 60_000,
      open_base_ms: 30_000,
      open_max_ms: 300_000,
      half_open_max_probes: 1,
      recovery_successes_per_step: 3,
      recovery_weight_steps_bps: [2500, 5000, 7500, 10000],
      ...overrides.circuit_breaker,
    },
    providers: overrides.providers || [
      {
        id: "provider-a",
        cooldown_mode: "inherit",
        circuit_breaker_mode: "inherit",
        accounts: [
          { id: "account-a", enabled: true },
          { id: "account-b", enabled: true },
        ],
        model_routing: {
          routes: [
            { id: "route-a" },
            { id: "route-b" },
          ],
        },
      },
    ],
  };
}

function accountTarget(accountId = "account-a") {
  return { providerId: "provider-a", accountId };
}

function providerTarget() {
  return { providerId: "provider-a" };
}

function routeTarget(routeId = "route-a") {
  return { providerId: "provider-a", routeId };
}

function failure(runtime, gatewayRequestId, family, extra = {}) {
  return recordProviderPoolHealthFailure(runtime, {
    gatewayRequestId,
    providerId: "provider-a",
    family,
    ...extra,
  });
}

function cleanSuccess(runtime, target = accountTarget()) {
  const acquisition = tryAcquireProviderPoolHealthProbe(runtime, target);
  assert.equal(acquisition.allowed, true);
  assert(acquisition.healthContext, "每个获准 attempt 必须取得 health context");
  assert(Object.isFrozen(acquisition.healthContext), "health context 必须不可变");
  assert(Object.isFrozen(acquisition.healthContext.recoveryClaims));
  assert(acquisition.healthContext.recoveryClaims.every(Object.isFrozen));
  return recordProviderPoolHealthSuccess(runtime, {
    ...target,
    healthContext: acquisition.healthContext,
  });
}

function testScopedCooldownAndManualHalfOpen() {
  const clock = createClock();
  let wakes = 0;
  const runtime = createProviderPoolHealthRuntime(providerPool(), {
    now: clock.now,
    onWake: () => { wakes += 1; },
  });

  failure(runtime, "request-auth", "auth", { accountId: "account-a" });
  assert.equal(getProviderPoolHealthDecision(runtime, accountTarget()).allowed, false);
  assert.equal(
    getProviderPoolHealthDecision(runtime, accountTarget()).reason,
    "account_cooldown",
  );
  assert.equal(
    getProviderPoolHealthDecision(runtime, accountTarget("account-b")).allowed,
    true,
    "401/auth 只能冷却命中的账号",
  );
  clock.advance(2_000_000);
  refreshProviderPoolHealth(runtime);
  assert.equal(
    getProviderPoolHealthDecision(runtime, accountTarget()).reason,
    "account_cooldown",
    "认证冷却没有自动截止时间",
  );
  failure(runtime, "request-rate-after-auth", "http_429", {
    accountId: "account-a",
    retryAfterMs: 1_000,
  });
  assert.equal(
    getProviderPoolHealthSnapshot(runtime).cooldowns[0].deadlineMs,
    null,
    "有限 429 不得缩短既有的无限期认证冷却",
  );

  const released = manualReleaseProviderPoolHealth(runtime, {
    feature: "cooldown",
    scope: { kind: "account", providerId: "provider-a", accountId: "account-a" },
  });
  assert.equal(released.changed, true);
  assert.equal(released.state, "HALF_OPEN");
  assert.equal(
    manualReleaseProviderPoolHealth(runtime, {
      feature: "cooldown",
      scope: { kind: "account", providerId: "provider-a", accountId: "account-a" },
    }).changed,
    false,
    "同一精确 target 的重复人工解除必须幂等",
  );

  const decisionBeforeProbe = getProviderPoolHealthDecision(runtime, accountTarget());
  assert.equal(decisionBeforeProbe.allowed, true);
  assert.equal(decisionBeforeProbe.requiresProbe, true);
  const firstProbe = tryAcquireProviderPoolHealthProbe(runtime, accountTarget());
  assert.equal(firstProbe.allowed, true);
  assert.equal(firstProbe.halfOpenProbe, true);
  assert(firstProbe.probeToken, "manual release 后必须发放探针 token");
  const concurrentProbe = tryAcquireProviderPoolHealthProbe(runtime, accountTarget());
  assert.equal(concurrentProbe.allowed, false);
  assert.equal(
    concurrentProbe.reason,
    "half_open_probe_occupied",
    "decision 后若其它 waiter 先占 probe，后续 reservation 必须允许 scheduler 重算候选",
  );

  const success = recordProviderPoolHealthSuccess(runtime, {
    providerId: "provider-a",
    probeToken: firstProbe.probeToken,
  });
  assert.equal(success.appliedProbeClaims, 1);
  assert.equal(getProviderPoolHealthDecision(runtime, accountTarget()).allowed, true);
  assert(wakes >= 3, "冷却、人工释放和探针成功都应唤醒调度器");
}

function testRateLimitAggregationAndRouteIsolation() {
  const clock = createClock();
  const wakeSnapshots = [];
  let runtime;
  runtime = createProviderPoolHealthRuntime(providerPool(), {
    now: clock.now,
    onWake: () => { wakeSnapshots.push(getProviderPoolHealthSnapshot(runtime)); },
  });
  failure(runtime, "request-429-a", "http_429", {
    accountId: "account-a",
    retryAfterMs: 10_000,
    enabledAccountIds: ["account-a"],
  });
  assert.equal(getProviderPoolHealthDecision(runtime, accountTarget()).allowed, false);
  assert.equal(getProviderPoolHealthDecision(runtime, providerTarget()).allowed, true);

  clock.advance(500);
  failure(runtime, "request-429-b", "http_429", {
    accountId: "account-b",
    retryAfterMs: 20_000,
  });
  assert.equal(
    getProviderPoolHealthDecision(runtime, providerTarget()).reason,
    "provider_cooldown",
    "窗口内所有 enabled 账号 429 后应建立 provider cooldown",
  );

  failure(runtime, "request-model", "model_error", { routeId: "route-a" });
  assert.equal(getProviderPoolHealthDecision(runtime, routeTarget("route-a")).allowed, false);
  const multiBlocked = getProviderPoolHealthDecision(runtime, routeTarget("route-a"));
  assert.deepEqual(
    multiBlocked.blockers.map((blocker) => blocker.reason),
    ["provider_cooldown", "route_cooldown"],
    "多重阻塞必须保留稳定 blockers，而不是只暴露首个原因",
  );
  assert.equal(multiBlocked.partialTarget, true);
  assert.equal(
    getProviderPoolHealthDecision(runtime, routeTarget("route-b")).reason,
    "provider_cooldown",
    "provider cooldown 仍应覆盖其它 route",
  );

  manualReleaseProviderPoolHealth(runtime, {
    feature: "cooldown",
    scope: { kind: "provider", providerId: "provider-a" },
  });
  assert.equal(
    getProviderPoolHealthDecision(runtime, {
      providerId: "provider-a",
      accountId: "account-a",
      routeId: "route-b",
    }).reason,
    "account_cooldown",
    "只解除 provider scope 不得越过仍在冷却的 account",
  );
  manualReleaseProviderPoolHealth(runtime, {
    feature: "cooldown",
    scope: { kind: "account", providerId: "provider-a", accountId: "account-a" },
  });
  const combinedProbe = tryAcquireProviderPoolHealthProbe(runtime, {
    providerId: "provider-a",
    accountId: "account-a",
    routeId: "route-b",
  });
  assert.equal(combinedProbe.allowed, true);
  assert.equal(combinedProbe.partialTarget, false);
  assert.equal(combinedProbe.halfOpenProbe, true);
  assert.equal(
    tryAcquireProviderPoolHealthProbe(runtime, accountTarget()).reason,
    "half_open_probe_occupied",
    "同一个 opaque probe token 应原子占用 provider 与 account claims",
  );
  wakeSnapshots.length = 0;
  const combinedSuccess = recordProviderPoolHealthSuccess(runtime, {
    providerId: "provider-a",
    probeToken: combinedProbe.probeToken,
  });
  assert.equal(combinedSuccess.appliedProbeClaims, 2);
  assert.equal(wakeSnapshots.length, 1, "多 claim 提交只能在完整状态提交后 wake 一次");
  const committedWake = wakeSnapshots[0];
  assert.equal(
    committedWake.cooldowns.find((entry) => entry.scope.kind === "provider")?.state,
    "RECOVERING",
  );
  assert.equal(
    committedWake.cooldowns.find((entry) => entry.scope.kind === "account")?.state,
    "ACTIVE",
  );
  assert.equal(
    getProviderPoolHealthDecision(runtime, accountTarget(), { configuredConcurrency: 8 })
      .effectiveConcurrency,
    2,
    "provider cooldown 探针成功后应从 25% 并发渐进恢复",
  );
  assert.equal(
    getProviderPoolHealthDecision(runtime, {
      providerId: "provider-a",
      accountId: "account-a",
      routeId: "route-a",
    }).reason,
    "route_cooldown",
    "model error 只能继续阻塞对应 route",
  );
}

function testProviderRateLimitProbeFailureReentersCooldown() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  failure(runtime, "request-provider-429-a", "http_429", {
    accountId: "account-a",
    retryAfterMs: 10_000,
  });
  failure(runtime, "request-provider-429-b", "http_429", {
    accountId: "account-b",
    retryAfterMs: 20_000,
  });
  assert.equal(
    getProviderPoolHealthDecision(runtime, providerTarget()).reason,
    "provider_cooldown",
    "fixture 必须先建立 provider 级 429 cooldown",
  );

  clock.advance(61_000);
  refreshProviderPoolHealth(runtime);
  const probe = tryAcquireProviderPoolHealthProbe(runtime, accountTarget());
  assert.equal(probe.allowed, true);
  assert.equal(probe.halfOpenProbe, true);
  assert(probe.probeToken, "provider HALF_OPEN 必须签发 opaque probe token");

  failure(runtime, "request-provider-probe-429", "http_429", {
    accountId: "account-a",
    retryAfterMs: 5_000,
    probeToken: probe.probeToken,
  });
  const providerCooldown = getProviderPoolHealthSnapshot(runtime).cooldowns.find(
    (entry) => entry.scope.kind === "provider",
  );
  assert.equal(
    providerCooldown?.state,
    "COOLING",
    "provider 级 429 half-open probe 失败必须立即重新进入 cooldown",
  );
  assert.equal(
    getProviderPoolHealthDecision(runtime, accountTarget("account-b")).reason,
    "provider_cooldown",
    "失败探针重新冷却后不得放行同 provider 的其它账号",
  );
}

function testRateLimitAggregationUsesConfiguredMembership() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool({
    providers: [{
      id: "provider-a",
      cooldown_mode: "inherit",
      circuit_breaker_mode: "inherit",
      accounts: [
        { id: "account-a", enabled: true },
        { id: "account-b", enabled: false },
      ],
    }],
  }), { now: clock.now });
  failure(runtime, "request-disabled-account", "http_429", {
    accountId: "account-b",
    enabledAccountIds: ["account-b"],
  });
  assert.equal(getProviderPoolHealthDecision(runtime, providerTarget()).allowed, true);

  failure(runtime, "request-enabled-account", "http_429", {
    accountId: "account-a",
    enabledAccountIds: ["account-a", "account-b"],
  });
  assert.equal(
    getProviderPoolHealthDecision(runtime, providerTarget()).reason,
    "provider_cooldown",
    "聚合成员必须来自配置中的当前 enabled accounts，不能由 outcome 声明",
  );
}

function testBreakerThresholdBackoffAndRecovery() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });

  failure(runtime, "request-transport-1", "transport");
  failure(runtime, "request-transport-1", "transport");
  assert.equal(
    getProviderPoolHealthDecision(runtime, providerTarget()).allowed,
    true,
    "同一逻辑请求的 transport retry 不得重复计入阈值",
  );
  failure(runtime, "request-transport-2", "transport");
  let decision = getProviderPoolHealthDecision(runtime, providerTarget());
  assert.equal(decision.allowed, false);
  assert.equal(decision.reason, "circuit_open");

  clock.advance(29_999);
  assert.equal(getProviderPoolHealthDecision(runtime, providerTarget()).reason, "circuit_open");
  clock.advance(1);
  refreshProviderPoolHealth(runtime);
  assert.equal(
    tryAcquireProviderPoolHealthProbe(runtime, providerTarget()).reason,
    "incomplete_health_target",
    "真实探针 reservation 必须带 provider/account 完整候选",
  );
  const firstProbe = tryAcquireProviderPoolHealthProbe(runtime, accountTarget());
  assert.equal(firstProbe.allowed, true);
  assert.equal(firstProbe.halfOpenProbe, true);
  assert.equal(
    tryAcquireProviderPoolHealthProbe(runtime, accountTarget()).reason,
    "half_open_probe_occupied",
  );

  failure(runtime, "request-probe-failed", "transport", {
    probeToken: firstProbe.probeToken,
  });
  const afterProbeFailure = getProviderPoolHealthSnapshot(runtime).breakers[0];
  assert.equal(afterProbeFailure.state, "OPEN");
  assert.equal(afterProbeFailure.remainingMs, 60_000, "连续 reopen 应使用 2 倍退避");

  const manual = manualReleaseProviderPoolHealth(runtime, {
    feature: "circuit_breaker",
    scope: { kind: "provider", providerId: "provider-a" },
  });
  assert.equal(manual.state, "HALF_OPEN");
  const recoveryProbe = tryAcquireProviderPoolHealthProbe(runtime, accountTarget());
  recordProviderPoolHealthSuccess(runtime, {
    providerId: "provider-a",
    probeToken: recoveryProbe.probeToken,
  });
  decision = getProviderPoolHealthDecision(runtime, providerTarget(), {
    configuredConcurrency: 3,
  });
  assert.equal(decision.recoveryFactorBps, 2500);
  assert.equal(decision.effectiveConcurrency, 1);

  assert.deepEqual(
    recordProviderPoolHealthSuccess(runtime, { providerId: "provider-a" }),
    { appliedProbeClaims: 0, recoveryAdvanced: 0 },
    "裸 providerId success 不得推进 recovery",
  );

  for (let index = 0; index < 3; index += 1) {
    cleanSuccess(runtime);
  }
  assert.equal(
    getProviderPoolHealthDecision(runtime, providerTarget()).recoveryFactorBps,
    5000,
  );
  for (let index = 0; index < 6; index += 1) {
    cleanSuccess(runtime);
  }
  decision = getProviderPoolHealthDecision(runtime, providerTarget());
  assert.equal(decision.recoveryFactorBps, 10_000);
  assert.equal(
    getProviderPoolHealthSnapshot(runtime).breakers[0].state,
    "CLOSED",
    "9 个 clean success 后应完成 25/50/75/100 渐进恢复",
  );
}

function testFiveXxThresholdUsesDistinctRequests() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  failure(runtime, "request-5xx-1", "http_5xx");
  failure(runtime, "request-5xx-1", "http_5xx");
  failure(runtime, "request-5xx-2", "http_5xx");
  assert.equal(getProviderPoolHealthDecision(runtime, providerTarget()).allowed, true);
  failure(runtime, "request-5xx-3", "http_5xx");
  assert.equal(getProviderPoolHealthDecision(runtime, providerTarget()).reason, "circuit_open");
}

function testBreakerWindowsAndOpenDeadline() {
  const clock = createClock();
  let wakes = 0;
  const runtime = createProviderPoolHealthRuntime(providerPool(), {
    now: clock.now,
    onWake: () => { wakes += 1; },
  });
  const ignored = failure(runtime, "request-generic", "generic_4xx");
  assert.equal(ignored.ignored, true);
  assert.equal(getProviderPoolHealthSnapshot(runtime).breakers.length, 0);

  failure(runtime, "request-window-1", "transport");
  clock.advance(30_001);
  failure(runtime, "request-window-2", "transport");
  assert.equal(
    getProviderPoolHealthDecision(runtime, providerTarget()).allowed,
    true,
    "30 秒窗口外的旧 transport failure 必须被裁剪",
  );
  failure(runtime, "request-window-3", "transport");
  let breaker = getProviderPoolHealthSnapshot(runtime).breakers[0];
  const originalDeadlineMs = breaker.deadlineMs;
  assert.equal(breaker.state, "OPEN");

  clock.advance(1_000);
  failure(runtime, "request-open-late", "transport");
  breaker = getProviderPoolHealthSnapshot(runtime).breakers[0];
  assert.equal(
    breaker.deadlineMs,
    originalDeadlineMs,
    "OPEN 期间迟到失败不得延长 open deadline",
  );
  const wakesBeforeExpiry = wakes;
  clock.advance(breaker.remainingMs);
  assert.equal(refreshProviderPoolHealth(runtime), 1);
  assert(wakes > wakesBeforeExpiry, "deadline 到期进入 HALF_OPEN 时必须唤醒 scheduler");

  const exactBoundaryClock = createClock();
  const exactBoundaryRuntime = createProviderPoolHealthRuntime(providerPool(), {
    now: exactBoundaryClock.now,
  });
  failure(exactBoundaryRuntime, "request-exact-1", "transport");
  exactBoundaryClock.advance(30_000);
  failure(exactBoundaryRuntime, "request-exact-2", "transport");
  assert.equal(
    getProviderPoolHealthDecision(exactBoundaryRuntime, providerTarget()).reason,
    "circuit_open",
    "窗口边界恰好 30 秒时仍属于阈值窗口",
  );
}

function testRetryAfterBounds() {
  const cases = [
    { retryAfterMs: undefined, expectedMs: 60_000, label: "缺失值使用默认" },
    { retryAfterMs: -1, expectedMs: 60_000, label: "非法负值使用默认" },
    { retryAfterMs: 0, expectedMs: 1_000, label: "合法零值按下限收敛" },
    { retryAfterMs: 10_000, expectedMs: 10_000, label: "合法值原样使用" },
    { retryAfterMs: 2_000_000, expectedMs: 900_000, label: "超界值按上限收敛" },
  ];
  for (const testCase of cases) {
    const clock = createClock();
    const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
    failure(runtime, `request-retry-after-${testCase.expectedMs}`, "http_429", {
      accountId: "account-a",
      retryAfterMs: testCase.retryAfterMs,
    });
    const entry = getProviderPoolHealthSnapshot(runtime).cooldowns[0];
    assert.equal(entry.remainingMs, testCase.expectedMs, testCase.label);
  }
}

function testHalfOpenFailureUsesCurrentSignalDuration() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  failure(runtime, "request-auth", "auth", { accountId: "account-a" });
  manualReleaseProviderPoolHealth(runtime, {
    feature: "cooldown",
    scope: { kind: "account", providerId: "provider-a", accountId: "account-a" },
  });
  const accountProbe = tryAcquireProviderPoolHealthProbe(runtime, accountTarget()).probeToken;
  failure(runtime, "request-rate-probe", "http_429", {
    accountId: "account-a",
    retryAfterMs: 10_000,
    probeToken: accountProbe,
  });
  const accountCooldown = getProviderPoolHealthSnapshot(runtime).cooldowns.find(
    (entry) => entry.scope.kind === "account",
  );
  assert.equal(
    accountCooldown.remainingMs,
    10_000,
    "auth half-open 的 429 失败必须采用本次 Retry-After，不能沿用旧无限期时长",
  );

  failure(runtime, "request-capacity", "capacity", { routeId: "route-a" });
  manualReleaseProviderPoolHealth(runtime, {
    feature: "cooldown",
    scope: { kind: "route", providerId: "provider-a", routeId: "route-a" },
  });
  const routeProbe = tryAcquireProviderPoolHealthProbe(runtime, {
    providerId: "provider-a",
    accountId: "account-b",
    routeId: "route-a",
  }).probeToken;
  failure(runtime, "request-model-probe", "model_error", {
    accountId: "account-b",
    routeId: "route-a",
    probeToken: routeProbe,
  });
  const routeCooldown = getProviderPoolHealthSnapshot(runtime).cooldowns.find(
    (entry) => entry.scope.kind === "route",
  );
  assert.equal(
    routeCooldown.remainingMs,
    300_000,
    "capacity half-open 的 model error 必须切换为 model cooldown 时长",
  );
}

function testSnakeCaseProbeTokenIsReleasedForIgnoredFailure() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  const target = {
    providerId: "provider-a",
    accountId: "account-a",
    routeId: "route-a",
  };
  failure(runtime, "request-capacity", "capacity", { routeId: "route-a" });
  clock.advance(30_000);
  const token = tryAcquireProviderPoolHealthProbe(runtime, target).probeToken;
  const ignored = recordProviderPoolHealthFailure(runtime, {
    gateway_request_id: "request-generic",
    provider_id: "provider-a",
    account_id: "account-a",
    route_id: "route-a",
    family: "generic_4xx",
    probe_token: token,
  });
  assert.equal(ignored.ignored, true);
  const afterIgnored = getProviderPoolHealthDecision(runtime, target);
  assert.equal(afterIgnored.allowed, true);
  assert.equal(afterIgnored.requiresProbe, true);
  assert.equal(afterIgnored.halfOpenOccupied, false);
  const nextProbe = tryAcquireProviderPoolHealthProbe(runtime, target);
  assert(nextProbe.probeToken, "ignored failure 释放 snake_case token 后必须允许下一探针");
  assert.equal(releaseProviderPoolHealthProbe(runtime, nextProbe.probeToken), true);
}

function testDisabledCooldownDoesNotAccumulateRateLimits() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool({
    cooldown: { enabled: false },
  }), { now: clock.now });
  failure(runtime, "request-disabled-a", "http_429", {
    accountId: "account-a",
  });
  failure(runtime, "request-disabled-b", "http_429", {
    accountId: "account-b",
  });
  assert.equal(getProviderPoolHealthSnapshot(runtime).cooldowns.length, 0);

  updateProviderPoolHealthConfig(runtime, providerPool());
  failure(runtime, "request-enabled-a", "http_429", {
    accountId: "account-a",
  });
  assert.equal(
    getProviderPoolHealthDecision(runtime, providerTarget()).allowed,
    true,
    "关闭期间的 429 不得在重新开启后参与 all-accounts 聚合",
  );
  assert.equal(getProviderPoolHealthDecision(runtime, accountTarget()).reason, "account_cooldown");
}

function testDuplicateRateLimitDoesNotRefreshAggregationWindow() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  failure(runtime, "request-a-original", "http_429", {
    accountId: "account-a",
  });
  clock.advance(60_001);
  failure(runtime, "request-b", "http_429", {
    accountId: "account-b",
  });
  assert.equal(getProviderPoolHealthDecision(runtime, providerTarget()).allowed, true);

  const duplicate = failure(runtime, "request-a-original", "http_429", {
    accountId: "account-a",
  });
  assert.equal(duplicate.duplicate, true);
  assert.equal(
    getProviderPoolHealthDecision(runtime, providerTarget()).allowed,
    true,
    "同一 request/account/family 的重放不得刷新 all-accounts 429 窗口",
  );
}

function testRequestScopedFailureDedupeLifecycle() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  const account = { accountId: "account-a" };
  failure(runtime, "request-original", "auth", account);
  assert.equal(failure(runtime, "request-original", "auth", account).duplicate, true);

  for (let index = 0; index < 50_001; index += 1) {
    failure(runtime, `request-cardinality-${index}`, "auth", account);
  }
  assert.equal(
    failure(runtime, "request-original", "auth", account).duplicate,
    true,
    "高基数活跃请求不得挤掉仍在 retry 的逻辑请求去重记录",
  );
  assert.equal(releaseProviderPoolHealthRequest(runtime, "request-original"), true);
  assert.equal(
    failure(runtime, "request-original", "auth", account).duplicate,
    false,
    "逻辑请求终态释放后，同名新生命周期可重新计数",
  );
  assert.equal(releaseProviderPoolHealthRequest(runtime, "request-original"), true);
  assert.equal(releaseProviderPoolHealthRequest(runtime, "request-original"), false);
}

function testRequestIdsAreNotRetainedInHealthState() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  const requestId = "request-id-retention-sentinel";
  failure(runtime, requestId, "transport");
  assert.equal(releaseProviderPoolHealthRequest(runtime, requestId), true);
  const breaker = [...runtime.breakers.values()][0];
  assert.deepEqual(breaker.events.transport, [{ atMs: clock.now() }]);
  assert.equal(
    JSON.stringify(getProviderPoolHealthSnapshot(runtime)).includes(requestId),
    false,
    "public snapshot 不得暴露 gateway request ID",
  );
}

function testStaleCleanSuccessContextCannotAdvanceNewRecovery() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  failure(runtime, "request-open-1", "transport");
  failure(runtime, "request-open-2", "transport");
  manualReleaseProviderPoolHealth(runtime, {
    feature: "circuit_breaker",
    scope: { kind: "provider", providerId: "provider-a" },
  });
  const firstProbe = tryAcquireProviderPoolHealthProbe(runtime, accountTarget());
  recordProviderPoolHealthSuccess(runtime, {
    providerId: "provider-a",
    probeToken: firstProbe.probeToken,
    healthContext: firstProbe.healthContext,
  });
  const oldContext = tryAcquireProviderPoolHealthProbe(runtime, accountTarget()).healthContext;

  failure(runtime, "request-reopen", "transport");
  manualReleaseProviderPoolHealth(runtime, {
    feature: "circuit_breaker",
    scope: { kind: "provider", providerId: "provider-a" },
  });
  const secondProbe = tryAcquireProviderPoolHealthProbe(runtime, accountTarget());
  recordProviderPoolHealthSuccess(runtime, {
    providerId: "provider-a",
    probeToken: secondProbe.probeToken,
    healthContext: secondProbe.healthContext,
  });
  const before = getProviderPoolHealthSnapshot(runtime).breakers[0];
  const stale = recordProviderPoolHealthSuccess(runtime, {
    providerId: "provider-a",
    healthContext: oldContext,
  });
  const afterStale = getProviderPoolHealthSnapshot(runtime).breakers[0];
  assert.equal(stale.recoveryAdvanced, 0);
  assert.equal(afterStale.counters.cleanSuccesses, before.counters.cleanSuccesses);
  assert.equal(afterStale.recoveryFactorBps, 2500);

  cleanSuccess(runtime);
  const afterCurrent = getProviderPoolHealthSnapshot(runtime).breakers[0];
  assert.equal(afterCurrent.counters.cleanSuccesses, before.counters.cleanSuccesses + 1);
}

function testHealthContextIsSingleUseAndRuntimeBound() {
  function recoveringRuntime() {
    const runtime = createProviderPoolHealthRuntime(providerPool(), { now: () => 1_000_000 });
    failure(runtime, "request-open-1", "transport");
    failure(runtime, "request-open-2", "transport");
    manualReleaseProviderPoolHealth(runtime, {
      feature: "circuit_breaker",
      scope: { kind: "provider", providerId: "provider-a" },
    });
    const probe = tryAcquireProviderPoolHealthProbe(runtime, accountTarget());
    recordProviderPoolHealthSuccess(runtime, {
      providerId: "provider-a",
      probeToken: probe.probeToken,
      healthContext: probe.healthContext,
    });
    return runtime;
  }

  const runtimeA = recoveringRuntime();
  const contextA = tryAcquireProviderPoolHealthProbe(runtimeA, accountTarget()).healthContext;
  const cloneA = {
    ...contextA,
    recoveryClaims: contextA.recoveryClaims.map((claim) => ({ ...claim })),
  };
  assert.equal(
    recordProviderPoolHealthSuccess(runtimeA, {
      providerId: "provider-a",
      healthContext: contextA,
    }).recoveryAdvanced,
    0,
  );
  recordProviderPoolHealthSuccess(runtimeA, {
    providerId: "provider-a",
    healthContext: cloneA,
  });
  assert.equal(
    getProviderPoolHealthSnapshot(runtimeA).breakers[0].counters.cleanSuccesses,
    1,
    "同一个 attempt context 的 spread clone 不得重复计入 recovery",
  );

  const runtimeB = recoveringRuntime();
  const contextB = tryAcquireProviderPoolHealthProbe(runtimeB, accountTarget()).healthContext;
  const crossRuntimeClone = {
    ...contextA,
    providerRuntimeIdentity: contextB.providerRuntimeIdentity,
    recoveryClaims: contextB.recoveryClaims.map((claim) => ({ ...claim })),
  };
  recordProviderPoolHealthSuccess(runtimeB, {
    providerId: "provider-a",
    healthContext: crossRuntimeClone,
  });
  assert.equal(
    getProviderPoolHealthSnapshot(runtimeB).breakers[0].counters.cleanSuccesses,
    0,
    "另一 runtime 的伪造 context 不得推进 recovery",
  );
}

function testRuntimeIdentitySeparatesHotReloadTombstones() {
  const clock = createClock();
  const oldPool = providerPool({
    providers: [{
      id: "provider-a",
      runtime_identity: "provider-a@v1",
      cooldown_mode: "inherit",
      circuit_breaker_mode: "inherit",
      credential: "old-secret-must-not-leak",
      accounts: [{
        id: "account-a",
        enabled: true,
        runtime_identity: "account-a@key1",
        credential: "old-account-secret-must-not-leak",
      }],
      model_routing: {
        routes: [{ id: "route-a", runtime_identity: "route-a@generation1" }],
      },
    }],
  });
  const runtime = createProviderPoolHealthRuntime(oldPool, { now: clock.now });
  const oldTarget = {
    providerId: "provider-a",
    providerRuntimeIdentity: "provider-a@v1",
    accountId: "account-a",
    accountRuntimeIdentity: "account-a@key1",
    routeId: "route-a",
    routeRuntimeIdentity: "route-a@generation1",
  };
  failure(runtime, "request-old-auth", "auth", oldTarget);
  failure(runtime, "request-old-route", "capacity", oldTarget);

  const newPool = providerPool({
    providers: [{
      id: "provider-a",
      runtime_identity: "provider-a@v2",
      cooldown_mode: "inherit",
      circuit_breaker_mode: "inherit",
      credential: "new-secret-must-not-leak",
      accounts: [{
        id: "account-a",
        enabled: true,
        runtime_identity: "account-a@key2",
        credential: "new-account-secret-must-not-leak",
      }],
      model_routing: {
        routes: [{ id: "route-a", runtime_identity: "route-a@generation2" }],
      },
    }],
  });
  updateProviderPoolHealthConfig(runtime, newPool);
  const newTarget = {
    providerId: "provider-a",
    providerRuntimeIdentity: "provider-a@v2",
    accountId: "account-a",
    accountRuntimeIdentity: "account-a@key2",
    routeId: "route-a",
    routeRuntimeIdentity: "route-a@generation2",
  };
  assert.equal(getProviderPoolHealthDecision(runtime, newTarget).allowed, true);

  failure(runtime, "request-old-late-429", "http_429", {
    ...oldTarget,
    retryAfterMs: 10_000,
  });
  failure(runtime, "request-old-late-transport-1", "transport", oldTarget);
  failure(runtime, "request-old-late-transport-2", "transport", oldTarget);
  assert.equal(
    getProviderPoolHealthDecision(runtime, {
      providerId: "provider-a",
      providerRuntimeIdentity: "provider-a@v1",
    }).reason,
    "provider_cooldown",
    "迟到 outcome 只能更新旧 identity tombstone",
  );
  assert.equal(getProviderPoolHealthDecision(runtime, newTarget).allowed, true);

  const snapshotText = JSON.stringify(getProviderPoolHealthSnapshot(runtime));
  assert(snapshotText.includes("provider-a@v1"));
  assert.equal(snapshotText.includes("provider-a@v2"), false, "无状态的新 identity 不应伪造健康 entry");
  assert.equal(snapshotText.includes("secret-must-not-leak"), false);

  const retired = retireProviderPoolHealthIdentity(runtime, {
    kind: "provider",
    providerId: "provider-a",
    providerRuntimeIdentity: "provider-a@v1",
  });
  assert.equal(retired.changed, true);
  assert(retired.removedEntries >= 1);
  assert.equal(
    failure(runtime, "request-retired-provider", "transport", oldTarget).unknownTarget,
    true,
    "drain complete 后旧 provider identity outcome 必须安全忽略",
  );
  const afterRetire = getProviderPoolHealthSnapshot(runtime);
  assert.equal(
    [...afterRetire.cooldowns, ...afterRetire.breakers].some(
      (entry) => entry.scope.providerRuntimeIdentity === "provider-a@v1",
    ),
    false,
    "drain complete 后动态 health entry 必须回收",
  );
}

function testUnknownRuntimeIdentityCannotCreatePhantomState() {
  const runtime = createProviderPoolHealthRuntime(providerPool({
    providers: [{
      id: "provider-a",
      runtime_identity: "provider-a@live",
      accounts: [{
        id: "account-a",
        enabled: true,
        runtime_identity: "account-a@live",
      }],
      model_routing: {
        routes: [{ id: "route-a", runtime_identity: "route-a@live" }],
      },
    }],
  }), { now: () => 1_000_000 });
  const phantomTarget = {
    providerId: "provider-a",
    providerRuntimeIdentity: "provider-a@phantom",
    accountId: "account-a",
    accountRuntimeIdentity: "account-a@phantom",
    routeId: "route-a",
    routeRuntimeIdentity: "route-a@phantom",
  };
  assert.equal(failure(runtime, "request-phantom-auth", "auth", phantomTarget).unknownTarget, true);
  assert.equal(
    failure(runtime, "request-phantom-transport", "transport", phantomTarget).unknownTarget,
    true,
  );
  assert.equal(
    failure(runtime, "request-phantom-route", "capacity", phantomTarget).unknownTarget,
    true,
  );
  assert.equal(
    failure(runtime, "request-phantom-account", "auth", {
      ...phantomTarget,
      providerRuntimeIdentity: "provider-a@live",
    }).unknownTarget,
    true,
  );
  assert.equal(
    failure(runtime, "request-phantom-route-known-provider", "capacity", {
      ...phantomTarget,
      providerRuntimeIdentity: "provider-a@live",
      accountRuntimeIdentity: "account-a@live",
    }).unknownTarget,
    true,
  );
  const snapshot = getProviderPoolHealthSnapshot(runtime);
  assert.equal(snapshot.cooldowns.length, 0);
  assert.equal(snapshot.breakers.length, 0);
  assert.equal(getProviderPoolHealthDecision(runtime, phantomTarget).reason, "unknown_health_target");
}

function testAccountAndRouteIdentityRetirement() {
  const runtime = createProviderPoolHealthRuntime(providerPool({
    providers: [{
      id: "provider-a",
      runtime_identity: "provider-a@stable",
      accounts: [{
        id: "account-a",
        enabled: true,
        runtime_identity: "account-a@key1",
      }],
      model_routing: {
        routes: [{ id: "route-a", runtime_identity: "route-a@generation1" }],
      },
    }],
  }), { now: () => 1_000_000 });
  const oldTarget = {
    providerId: "provider-a",
    providerRuntimeIdentity: "provider-a@stable",
    accountId: "account-a",
    accountRuntimeIdentity: "account-a@key1",
    routeId: "route-a",
    routeRuntimeIdentity: "route-a@generation1",
  };
  failure(runtime, "request-old-account", "auth", oldTarget);
  failure(runtime, "request-old-route", "capacity", oldTarget);

  updateProviderPoolHealthConfig(runtime, providerPool({
    providers: [{
      id: "provider-a",
      runtime_identity: "provider-a@stable",
      accounts: [{
        id: "account-a",
        enabled: true,
        runtime_identity: "account-a@key2",
      }],
      model_routing: {
        routes: [{ id: "route-a", runtime_identity: "route-a@generation2" }],
      },
    }],
  }));
  assert.equal(
    retireProviderPoolHealthIdentity(runtime, {
      kind: "provider",
      providerId: "provider-a",
      providerRuntimeIdentity: "provider-a@stable",
    }).reason,
    "identity_current",
  );
  assert.equal(
    retireProviderPoolHealthIdentity(runtime, { kind: "account", ...oldTarget }).changed,
    true,
  );
  assert.equal(
    retireProviderPoolHealthIdentity(runtime, { kind: "route", ...oldTarget }).changed,
    true,
  );
  assert.equal(getProviderPoolHealthDecision(runtime, oldTarget).reason, "unknown_health_target");
  assert.equal(
    failure(runtime, "request-retired-account", "auth", oldTarget).unknownTarget,
    true,
  );
  assert.equal(
    failure(runtime, "request-retired-route", "capacity", oldTarget).unknownTarget,
    true,
  );
}

function testReleasedAndStaleProbeTokens() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  failure(runtime, "request-capacity", "capacity", { routeId: "route-a" });
  clock.advance(30_000);

  const completeRouteTarget = {
    providerId: "provider-a",
    accountId: "account-a",
    routeId: "route-a",
  };
  const firstProbe = tryAcquireProviderPoolHealthProbe(runtime, completeRouteTarget);
  assert.equal(releaseProviderPoolHealthProbe(runtime, firstProbe.probeToken), true);
  assert.equal(releaseProviderPoolHealthProbe(runtime, firstProbe.probeToken), false);
  const secondProbe = tryAcquireProviderPoolHealthProbe(runtime, completeRouteTarget);
  assert(secondProbe.probeToken, "释放未使用 token 后应允许下一探针");

  failure(runtime, "request-new-capacity", "capacity", { routeId: "route-a" });
  const staleSuccess = recordProviderPoolHealthSuccess(runtime, {
    providerId: "provider-a",
    probeToken: secondProbe.probeToken,
  });
  assert.equal(staleSuccess.appliedProbeClaims, 0, "旧 epoch token 的迟到成功不得关闭新 cooldown");
  assert.equal(getProviderPoolHealthDecision(runtime, routeTarget()).reason, "route_cooldown");
}

function testHotDisableResetsDynamicStateButPreservesCounters() {
  const clock = createClock();
  const runtime = createProviderPoolHealthRuntime(providerPool(), { now: clock.now });
  failure(runtime, "request-auth", "auth", { accountId: "account-a" });
  failure(runtime, "request-transport-1", "transport");
  failure(runtime, "request-transport-2", "transport");
  const before = getProviderPoolHealthSnapshot(runtime);
  assert.equal(before.cooldowns[0].counters.failures, 1);
  assert.equal(before.breakers[0].counters.failures, 2);

  updateProviderPoolHealthConfig(runtime, providerPool({
    cooldown: { enabled: false },
    circuit_breaker: { enabled: false },
  }));
  assert.equal(getProviderPoolHealthDecision(runtime, accountTarget()).allowed, true);
  const disabled = getProviderPoolHealthSnapshot(runtime);
  assert.equal(disabled.cooldowns[0].state, "ACTIVE");
  assert.equal(disabled.breakers[0].state, "CLOSED");
  assert.equal(disabled.cooldowns[0].counters.failures, 1);
  assert.equal(disabled.breakers[0].counters.failures, 2);

  updateProviderPoolHealthConfig(runtime, providerPool());
  assert.equal(
    getProviderPoolHealthDecision(runtime, accountTarget()).allowed,
    true,
    "重新开启必须从干净状态开始",
  );

  failure(runtime, "request-auth-stale-token", "auth", { accountId: "account-a" });
  manualReleaseProviderPoolHealth(runtime, {
    feature: "cooldown",
    scope: { kind: "account", providerId: "provider-a", accountId: "account-a" },
  });
  const staleToken = tryAcquireProviderPoolHealthProbe(runtime, accountTarget()).probeToken;
  updateProviderPoolHealthConfig(runtime, providerPool({
    providers: [{
      id: "provider-a",
      cooldown_mode: "disabled",
      circuit_breaker_mode: "inherit",
    }],
  }));
  updateProviderPoolHealthConfig(runtime, providerPool());
  assert.equal(
    recordProviderPoolHealthSuccess(runtime, {
      providerId: "provider-a",
      probeToken: staleToken,
    }).appliedProbeClaims,
    0,
    "provider mode disable/re-enable 后旧 token 不得污染新 epoch",
  );
  assert.equal(
    getProviderPoolHealthDecision(runtime, accountTarget()).allowed,
    true,
    "provider cooldown_mode=disabled 应清理该 provider 的 cooldown",
  );

  failure(runtime, "request-auth-override", "auth", { accountId: "account-a" });
  updateProviderPoolHealthConfig(runtime, providerPool({
    providers: [{
      id: "provider-a",
      cooldown_mode: "disabled",
      circuit_breaker_mode: "inherit",
    }],
  }));
  assert.equal(getProviderPoolHealthDecision(runtime, accountTarget()).allowed, true);
}

function run() {
  testScopedCooldownAndManualHalfOpen();
  testRateLimitAggregationAndRouteIsolation();
  testProviderRateLimitProbeFailureReentersCooldown();
  testRateLimitAggregationUsesConfiguredMembership();
  testBreakerThresholdBackoffAndRecovery();
  testFiveXxThresholdUsesDistinctRequests();
  testBreakerWindowsAndOpenDeadline();
  testRetryAfterBounds();
  testHalfOpenFailureUsesCurrentSignalDuration();
  testSnakeCaseProbeTokenIsReleasedForIgnoredFailure();
  testDisabledCooldownDoesNotAccumulateRateLimits();
  testDuplicateRateLimitDoesNotRefreshAggregationWindow();
  testRequestScopedFailureDedupeLifecycle();
  testRequestIdsAreNotRetainedInHealthState();
  testStaleCleanSuccessContextCannotAdvanceNewRecovery();
  testHealthContextIsSingleUseAndRuntimeBound();
  testRuntimeIdentitySeparatesHotReloadTombstones();
  testUnknownRuntimeIdentityCannotCreatePhantomState();
  testAccountAndRouteIdentityRetirement();
  testReleasedAndStaleProbeTokens();
  testHotDisableResetsDynamicStateButPreservesCounters();
  console.log("PASS provider pool health");
}

try {
  run();
} catch (error) {
  console.error(error.stack || error);
  process.exitCode = 1;
}
