#!/usr/bin/env node

import {
  createProviderPoolRuntime,
  createProviderPoolSharedState,
  drainProviderPoolTickets,
  enqueueProviderPoolTicket,
  getProviderRuntime,
  listProviderPoolAffinityCandidates,
  releaseCompositeLease,
  setProviderAvailability,
  tryAcquireCompositeLease,
} from "../provider-pool-runtime.mjs";

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

function account(id, maxConcurrency = 1) {
  return {
    id,
    name: id,
    enabled: true,
    max_concurrency: maxConcurrency,
    state_scope_id: `${id}-scope`,
    credential: { type: "bearer", api_key: `${id}-secret` },
  };
}

function provider(
  id,
  {
    priority = 10,
    weight = 1,
    maxConcurrency = 1,
    accounts = [account(`${id}-account`, maxConcurrency)],
    unmappedPolicy = "passthrough",
    routes = [],
  } = {},
) {
  return {
    id,
    name: id,
    enabled: true,
    base_url: `https://${id}.example/v1`,
    priority,
    weight,
    max_concurrency: maxConcurrency,
    state_namespace: `${id}-scope`,
    cooldown_mode: "inherit",
    circuit_breaker_mode: "inherit",
    responses_state_not_found_codes: [],
    model_routing: { unmapped_policy: unmappedPolicy, routes },
    accounts,
  };
}

function pool(providers, { mode = "priority_overflow", globalLimit = 16, routing = true } = {}) {
  return {
    enabled: true,
    upstream_fetch_concurrency: { enabled: true, limit: globalLimit },
    selection: {
      mode,
      max_provider_switches_per_round: 2,
      max_provider_switches_per_request: 8,
    },
    model_routing: { enabled: routing },
    providers,
  };
}

function task(model = "gpt-test", extra = {}) {
  return {
    requestId: extra.requestId || `request-${Math.random()}`,
    endpointKind: "responses",
    requestedModel: model,
    ...extra,
  };
}

function acquire(runtime, requestTask, message) {
  const result = tryAcquireCompositeLease(runtime, requestTask);
  assert(result.lease, `${message}: ${result.reason || "无 lease"}`);
  return result.lease;
}

function testPriorityOverflow() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1 }),
    provider("provider-b", { priority: 2 }),
  ], { globalLimit: 2 }));
  const first = acquire(runtime, task(), "首个请求应获得高优先级 provider");
  const second = acquire(runtime, task(), "高优先级满载后应溢出到下一 provider");
  assert(first.providerId === "provider-a", "priority 数值越小应越优先");
  assert(second.providerId === "provider-b", "A 满载时应选择 B");
  releaseCompositeLease(runtime, first);
  releaseCompositeLease(runtime, second);
}

function countWeightedSelections(runtime, iterations) {
  const counts = new Map();
  for (let index = 0; index < iterations; index += 1) {
    const lease = acquire(runtime, task(), "weighted_share 应持续可调度");
    counts.set(lease.providerId, (counts.get(lease.providerId) || 0) + 1);
    releaseCompositeLease(runtime, lease);
  }
  return counts;
}

function testWeightedShareAndElasticRemoval() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { weight: 1 }),
    provider("provider-b", { weight: 2 }),
    provider("provider-c", { weight: 3 }),
  ], { mode: "weighted_share", globalLimit: 1 }));
  const fullCounts = countWeightedSelections(runtime, 60);
  assert(fullCounts.get("provider-a") === 10, "A 在 1:2:3 中应得到 10/60");
  assert(fullCounts.get("provider-b") === 20, "B 在 1:2:3 中应得到 20/60");
  assert(fullCounts.get("provider-c") === 30, "C 在 1:2:3 中应得到 30/60");

  setProviderAvailability(runtime, "provider-b", false);
  const cooledCounts = countWeightedSelections(runtime, 40);
  assert((cooledCounts.get("provider-b") || 0) === 0, "B 冷却时不得被选择");
  assert(cooledCounts.get("provider-a") === 10, "B 冷却后 A/C 应按 1:3 重归一");
  assert(cooledCounts.get("provider-c") === 30, "B 冷却后 C 应得到 3/4 份额");

  setProviderAvailability(runtime, "provider-b", true);
  const recoveredCounts = countWeightedSelections(runtime, 60);
  assert(recoveredCounts.get("provider-a") === 10, "B 恢复后 A 份额应正常");
  assert(recoveredCounts.get("provider-b") === 20, "B 恢复后不得补发离线 credit");
  assert(recoveredCounts.get("provider-c") === 30, "B 恢复后 C 份额应正常");
}

function testWeightedShareUsesFixedPointRecoveryWeight() {
  const healthHooks = {
    getDecision(target, { configuredConcurrency }) {
      return {
        allowed: true,
        reason: null,
        recoveryFactorBps: target.providerId === "provider-a" ? 2500 : 10_000,
        effectiveConcurrency: target.providerId === "provider-a" ? 1 : configuredConcurrency,
      };
    },
  };
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, weight: 1, maxConcurrency: 4 }),
    provider("provider-b", { priority: 1, weight: 1, maxConcurrency: 4 }),
  ], { mode: "weighted_share", globalLimit: 1 }), { healthHooks });

  const counts = countWeightedSelections(runtime, 20);
  assert(counts.get("provider-a") === 4, "25% recovery weight 应得到 4/20 份额");
  assert(counts.get("provider-b") === 16, "健康 provider 应得到剩余 16/20 份额");
}

function testWeightedShareRejectedReservationDoesNotConsumeCredit() {
  let reserveCalls = 0;
  const healthHooks = {
    getDecision(_target, { configuredConcurrency }) {
      return {
        allowed: true,
        reason: null,
        recoveryFactorBps: 10_000,
        effectiveConcurrency: configuredConcurrency,
      };
    },
    reserve(_target, { configuredConcurrency }) {
      reserveCalls += 1;
      return {
        allowed: reserveCalls !== 1,
        reason: reserveCalls === 1 ? "probe_busy" : null,
        recoveryFactorBps: 10_000,
        effectiveConcurrency: configuredConcurrency,
      };
    },
  };
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, weight: 1 }),
    provider("provider-b", { priority: 1, weight: 1 }),
  ], { mode: "weighted_share", globalLimit: 1 }), { healthHooks });

  const rejected = tryAcquireCompositeLease(runtime, task());
  assert(!rejected.lease && rejected.reason === "temporarily_unavailable", "首个 health reservation 应拒绝");
  assert(
    [...runtime.weightedCredits.values()].every((credit) => credit === 0),
    "失败 composite reservation 不得消耗任何 SWRR credit",
  );

  const first = acquire(runtime, task(), "失败 reservation 后应从原公平状态重新选择");
  assert(first.providerId === "provider-a", "失败 reservation 后首个成功 grant 仍应稳定选择 A");
  releaseCompositeLease(runtime, first);
  const second = acquire(runtime, task(), "下一次 grant 应继续正常轮转");
  assert(second.providerId === "provider-b", "成功 grant 后才应把下一份额轮转给 B");
  releaseCompositeLease(runtime, second);
}

function testPriorityOverflowBalancesSameTierProviders() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, maxConcurrency: 4 }),
    provider("provider-b", { priority: 1, maxConcurrency: 4 }),
  ], { globalLimit: 4 }));
  const leases = [
    acquire(runtime, task(), "同 tier grant 1"),
    acquire(runtime, task(), "同 tier grant 2"),
    acquire(runtime, task(), "同 tier grant 3"),
    acquire(runtime, task(), "同 tier grant 4"),
  ];
  assert(
    leases.map((lease) => lease.providerId).join(",") ===
      "provider-a,provider-b,provider-a,provider-b",
    "同 priority provider 必须按 normalized load 与稳定轮转均衡 grant",
  );
  for (const lease of leases) releaseCompositeLease(runtime, lease);
}

function testNormalizedAccountSelection() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", {
      maxConcurrency: 4,
      accounts: [account("account-a", 2), account("account-b", 2)],
    }),
  ], { globalLimit: 4 }));
  const leases = [
    acquire(runtime, task(), "账号 1"),
    acquire(runtime, task(), "账号 2"),
    acquire(runtime, task(), "账号 3"),
    acquire(runtime, task(), "账号 4"),
  ];
  const counts = leases.reduce((result, lease) => {
    result[lease.accountId] = (result[lease.accountId] || 0) + 1;
    return result;
  }, {});
  assert(counts["account-a"] === 2 && counts["account-b"] === 2, "账号应按 normalized load 均衡");
  for (const lease of leases) releaseCompositeLease(runtime, lease);
}

function testRouteEligibilityAndAffinityPin() {
  const route = {
    id: "sol-to-terra",
    requested_model: "gpt-sol",
    routed_model: "gpt-terra",
  };
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, unmappedPolicy: "strict", routes: [route] }),
    provider("provider-b", { priority: 2 }),
  ], { globalLimit: 2, routing: true }));
  const mapped = acquire(runtime, task("gpt-sol"), "精确 route 应可用");
  assert(mapped.providerId === "provider-a", "精确 route 应保留高优先级 A");
  assert(mapped.routedModel === "gpt-terra" && mapped.routeId === "sol-to-terra", "应返回 routed model 与 route id");
  releaseCompositeLease(runtime, mapped);

  const passthrough = acquire(runtime, task("gpt-unmapped"), "strict A 不支持时 B 应 passthrough");
  assert(passthrough.providerId === "provider-b", "未映射模型应绕过 strict A");
  assert(passthrough.routedModel === "gpt-unmapped", "passthrough 不得改写模型");
  releaseCompositeLease(runtime, passthrough);

  const affinityRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", {
      maxConcurrency: 2,
      accounts: [account("account-a"), account("account-b")],
      routes: [route],
    }),
  ], { globalLimit: 2, routing: false }));
  const pinned = acquire(affinityRuntime, task("gpt-new", {
    affinity: {
      providerId: "provider-a",
      accountId: "account-b",
      routedModel: "gpt-bound",
      routeId: "bound-route",
    },
  }), "affinity 应固定 provider/account/model");
  assert(pinned.providerId === "provider-a" && pinned.accountId === "account-b", "affinity account pin 失效");
  assert(pinned.routedModel === "gpt-bound" && pinned.routeId === "bound-route", "affinity routed model 应优先于当前开关");
  releaseCompositeLease(affinityRuntime, pinned);
}

function testReadyQueueBypass() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1 }),
    provider("provider-c", { priority: 1 }),
  ], { globalLimit: 2 }));
  const holder = acquire(runtime, task("gpt-test", {
    affinity: { providerId: "provider-a", accountId: "provider-a-account", routedModel: "gpt-test" },
  }), "A holder");
  const earlier = enqueueProviderPoolTicket(runtime, task("gpt-test", {
    requestId: "earlier-a-only",
    affinity: { providerId: "provider-a", accountId: "provider-a-account", routedModel: "gpt-test" },
  }));
  const later = enqueueProviderPoolTicket(runtime, task("gpt-test", {
    requestId: "later-c-only",
    affinity: { providerId: "provider-c", accountId: "provider-c-account", routedModel: "gpt-test" },
  }));

  const firstDrain = drainProviderPoolTickets(runtime);
  assert(firstDrain.length === 1 && firstDrain[0].ticket === later, "A-only 队首阻塞时 C-only 后项应绕过");
  assert(runtime.readyTickets.includes(earlier), "被绕过的早票据必须保留");
  releaseCompositeLease(runtime, firstDrain[0].lease);
  releaseCompositeLease(runtime, holder);

  const secondDrain = drainProviderPoolTickets(runtime);
  assert(secondDrain.length === 1 && secondDrain[0].ticket === earlier, "A 恢复后较早票据应优先获资源");
  releaseCompositeLease(runtime, secondDrain[0].lease);
}

function testCompositeReservationAndRelease() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a"),
  ], { globalLimit: 1 }));
  const holder = acquire(runtime, task(), "holder");
  const providerRuntime = getProviderRuntime(runtime, "provider-a");
  const before = {
    global: runtime.globalInflight,
    provider: providerRuntime.inflight,
    account: providerRuntime.accounts[0].inflight,
  };
  const rejected = tryAcquireCompositeLease(runtime, task());
  assert(!rejected.lease, "满载时 reservation 应失败");
  assert(
    runtime.globalInflight === before.global &&
      providerRuntime.inflight === before.provider &&
      providerRuntime.accounts[0].inflight === before.account,
    "失败 reservation 不得改变任何计数",
  );
  assert(releaseCompositeLease(runtime, holder) === true, "首次 release 应成功");
  assert(releaseCompositeLease(runtime, holder) === false, "重复 release 应幂等返回 false");
  assert(
    runtime.globalInflight === 0 &&
      providerRuntime.inflight === 0 &&
      providerRuntime.accounts[0].inflight === 0,
    "release 后三层计数必须归零且不为负",
  );
}

function testHealthHooksGateRecoveryAndProbeLifecycle() {
  const releasedProbeTokens = [];
  const healthHooks = {
    getDecision(target, options) {
      if (target.providerId === "provider-b") {
        return {
          allowed: false,
          reason: "provider_cooldown",
          recoveryFactorBps: 10_000,
          effectiveConcurrency: options.configuredConcurrency,
        };
      }
      return {
        allowed: true,
        reason: null,
        recoveryFactorBps: 2500,
        effectiveConcurrency: 1,
      };
    },
    reserve(target) {
      return {
        allowed: true,
        reason: null,
        recoveryFactorBps: 2500,
        effectiveConcurrency: 1,
        probeToken: { id: `probe-${target.providerId}` },
        healthContext: Object.freeze({ providerId: target.providerId }),
        halfOpenProbe: true,
      };
    },
    releaseProbe(token) {
      releasedProbeTokens.push(token.id);
      return true;
    },
  };
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, weight: 4, maxConcurrency: 4 }),
    provider("provider-b", { priority: 1, weight: 4, maxConcurrency: 4 }),
  ], { mode: "weighted_share", globalLimit: 8 }), { healthHooks });

  const lease = acquire(runtime, task(), "健康 gate 后应选择仍可用的 A");
  assert(lease.providerId === "provider-a", "冷却中的 B 不得进入候选");
  assert(lease.healthProbeToken?.id === "probe-provider-a", "probe token 必须跟随 physical lease");
  assert(lease.healthContext?.providerId === "provider-a", "health context 必须跟随 physical lease");
  assert(lease.healthRecoveryFactorBps === 2500, "lease 必须记录选择时的恢复因子");
  assert(
    tryAcquireCompositeLease(runtime, task()).reason === "temporarily_unavailable",
    "25% recovery 下 provider 有效并发必须从 4 收敛到 1",
  );
  releaseCompositeLease(runtime, lease);
  assert(
    releasedProbeTokens.length === 1 && releasedProbeTokens[0] === "probe-provider-a",
    "physical lease release 必须归还尚未结算的 half-open probe",
  );
}

function testAffinityDiscoveryCandidatesAndExactRuntimePin() {
  const sharedScopeAccounts = [
    { ...account("account-a-1", 2), state_scope_id: "shared-a-state" },
    { ...account("account-a-2", 2), state_scope_id: "shared-a-state" },
  ];
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", {
      priority: 1,
      maxConcurrency: 4,
      accounts: sharedScopeAccounts,
      routes: [{
        id: "sol-to-terra",
        requested_model: "gpt-sol",
        routed_model: "gpt-terra",
      }],
    }),
    provider("provider-b", { priority: 2, maxConcurrency: 2 }),
  ]));

  const candidates = listProviderPoolAffinityCandidates(runtime, task("gpt-sol"));
  assert(candidates.length === 2, "共享同一 state scope 的 A accounts 只能形成一个 discovery 候选");
  assert(candidates[0].providerId === "provider-a", "discovery 必须先使用较小 priority");
  assert(candidates[0].routedModel === "gpt-terra", "discovery 候选必须固定该 provider 的 routed model");
  assert(candidates[0].accountStateScopeId === "shared-a-state", "discovery 必须公开稳定 state scope");
  assert(candidates[1].providerId === "provider-b", "下一 distinct state scope 应按 priority 排序");
  assert(
    !JSON.stringify(candidates).includes("account-a-1-secret"),
    "discovery 候选不得包含 credential",
  );

  const exact = candidates[0];
  const exactLease = acquire(runtime, task("gpt-new", { affinity: exact }), "exact runtime pin 应可调度");
  releaseCompositeLease(runtime, exactLease);
  const stale = tryAcquireCompositeLease(runtime, task("gpt-new", {
    affinity: {
      ...exact,
      accountRuntimeIdentity: exact.accountRuntimeIdentity + "-stale",
    },
  }));
  assert(stale.reason === "no_static_candidate", "同名账号 runtime identity 改变后旧 binding 必须失效");
}

function testAffinityDiscoveryUsesWeightedProviderOrder() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, weight: 1 }),
    provider("provider-b", { priority: 1, weight: 3 }),
  ], { mode: "weighted_share" }));

  const candidates = listProviderPoolAffinityCandidates(runtime, task());
  assert(candidates.length === 2, "两个 distinct state scope 都应进入 discovery snapshot");
  assert(
    candidates.map((candidate) => candidate.providerId).join(",") ===
      "provider-b,provider-a",
    "affinity discovery 必须沿用普通 weighted provider 次序",
  );
}

function testAffinityDiscoveryUsesRecoveryWeightAndPreservesCredit() {
  const healthHooks = {
    getDecision(target, { configuredConcurrency }) {
      return {
        allowed: true,
        reason: null,
        recoveryFactorBps: target.providerId === "provider-a" ? 2500 : 10_000,
        effectiveConcurrency: configuredConcurrency,
      };
    },
  };
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, weight: 1 }),
    provider("provider-b", { priority: 1, weight: 1 }),
  ], { mode: "weighted_share" }), { healthHooks });
  const creditsBefore = [...runtime.weightedCredits];
  const activeIdsBefore = [...runtime.weightedActiveIds];

  const candidates = listProviderPoolAffinityCandidates(runtime, task());
  assert(candidates.length === 2, "恢复期 provider 仍应保留在 discovery snapshot");
  assert(
    candidates[0].providerId === "provider-b",
    "discovery 首候选必须使用 weight * recovery_factor_bps 的真实 effective weight",
  );
  assert(
    JSON.stringify([...runtime.weightedCredits]) === JSON.stringify(creditsBefore) &&
      JSON.stringify([...runtime.weightedActiveIds]) === JSON.stringify(activeIdsBefore),
    "discovery 模拟不得消耗或改写 runtime fairness credit",
  );

  const nextLease = acquire(runtime, task(), "discovery 后普通 grant 应保持可调度");
  assert(
    nextLease.providerId === candidates[0].providerId,
    "discovery 首候选必须与下一次普通 weighted grant 一致",
  );
  releaseCompositeLease(runtime, nextLease);
}

function testAffinityHotRouteHealthDoesNotTargetCurrentReplacementRoute() {
  const sharedState = createProviderPoolSharedState();
  const initialRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", {
      routes: [{
        id: "sol-to-terra",
        requested_model: "gpt-sol",
        routed_model: "gpt-terra-v1",
      }],
    }),
  ]), { configRevision: 1, sharedState });
  const binding = listProviderPoolAffinityCandidates(
    initialRuntime,
    task("gpt-sol"),
  )[0];
  assert(binding?.routedModel === "gpt-terra-v1", "fixture 必须先冻结 v1 routed model");

  let evaluatedHealthTarget = null;
  const healthHooks = {
    getDecision(target, { configuredConcurrency }) {
      evaluatedHealthTarget = target;
      return {
        allowed: true,
        recoveryFactorBps: 10_000,
        effectiveConcurrency: configuredConcurrency,
      };
    },
  };
  const changedRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", {
      routes: [{
        id: "sol-to-terra",
        requested_model: "gpt-sol",
        routed_model: "gpt-terra-v2",
      }],
    }),
  ]), { configRevision: 2, sharedState, healthHooks });
  const lease = acquire(
    changedRuntime,
    task("gpt-sol", { affinity: binding }),
    "route 热更新后的 affinity hit 仍应可调度",
  );
  assert(lease.routedModel === "gpt-terra-v1", "affinity attempt 必须继续发送 binding 的 v1 model");
  assert(
    lease.routeRuntimeIdentity.includes("gpt-terra-v1"),
    "attempt route identity 必须描述实际发送的 v1 model",
  );
  assert(lease.healthRouteKnown === false, "已被替换的旧 route 应标记为非当前健康 scope");
  assert(
    evaluatedHealthTarget?.routeId === null &&
      evaluatedHealthTarget?.routeRuntimeIdentity === null,
    "旧 route 不得把健康 gate 或失败归因到当前 v2 route",
  );
  releaseCompositeLease(changedRuntime, lease);
}

function run() {
  testPriorityOverflow();
  testWeightedShareAndElasticRemoval();
  testWeightedShareUsesFixedPointRecoveryWeight();
  testWeightedShareRejectedReservationDoesNotConsumeCredit();
  testPriorityOverflowBalancesSameTierProviders();
  testNormalizedAccountSelection();
  testRouteEligibilityAndAffinityPin();
  testReadyQueueBypass();
  testCompositeReservationAndRelease();
  testHealthHooksGateRecoveryAndProbeLifecycle();
  testAffinityDiscoveryCandidatesAndExactRuntimePin();
  testAffinityDiscoveryUsesWeightedProviderOrder();
  testAffinityDiscoveryUsesRecoveryWeightAndPreservesCredit();
  testAffinityHotRouteHealthDoesNotTargetCurrentReplacementRoute();
  console.log("PASS provider pool scheduler");
}

try {
  run();
} catch (error) {
  console.error(error.stack || error);
  process.exitCode = 1;
}
