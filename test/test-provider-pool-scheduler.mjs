#!/usr/bin/env node

import {
  acquireCompositeLease,
  createProviderPoolRuntime,
  createProviderPoolSharedState,
  drainProviderPoolTickets,
  enqueueProviderPoolTicket,
  getProviderRuntime,
  listProviderPoolAffinityCandidates,
  releaseCompositeLease,
  setAccountAvailability,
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

function pool(
  providers,
  {
    mode = "priority_overflow",
    globalLimit = 16,
    routing = true,
    providerRules = [],
  } = {},
) {
  return {
    enabled: true,
    upstream_fetch_concurrency: { enabled: true, limit: globalLimit },
    selection: {
      mode,
      max_provider_switches_per_round: 2,
      max_provider_switches_per_request: 8,
    },
    model_routing: { enabled: routing, provider_rules: providerRules },
    providers,
  };
}

function providerRule(id, requestedModel, mode, providerIds) {
  return {
    id,
    requested_model: requestedModel,
    mode,
    provider_ids: providerIds,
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

function affinityStateScopeKey(candidate) {
  return JSON.stringify([
    candidate.stateNamespace,
    candidate.providerEndpointIdentity,
    candidate.accountStateScopeId,
    candidate.routedModel,
  ]);
}

function createAffinityDiscoveryRequestTaskRefresher(baseRequestTask, context) {
  const preservedRejectedStateScopeKeys = context.rejectedStateScopeKeys;
  return (currentRequestTask, currentRuntime) => {
    assert(
      context.rejectedStateScopeKeys === preservedRejectedStateScopeKeys,
      "discovery refresh 必须保留 rejectedStateScopeKeys Set",
    );
    const candidates = listProviderPoolAffinityCandidates(currentRuntime, baseRequestTask)
      .filter((candidate) =>
        !context.rejectedStateScopeKeys.has(affinityStateScopeKey(candidate))
      );
    context.refreshCount += 1;
    context.candidateHistory.push(candidates);
    return candidates[0]
      ? {
          ...currentRequestTask,
          affinity: candidates[0],
          affinityOrigin: "discovery_constraint",
        }
      : currentRequestTask;
  };
}

function serializeWeightedFairnessState(runtime) {
  return JSON.stringify({
    weightedActiveIds: [...runtime.weightedActiveIds],
    weightedCredits: [...runtime.weightedCredits],
  });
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

function countWeightedSelections(runtime, iterations, model = "gpt-test") {
  const counts = new Map();
  for (let index = 0; index < iterations; index += 1) {
    const lease = acquire(runtime, task(model), "weighted_share 应持续可调度");
    counts.set(lease.providerId, (counts.get(lease.providerId) || 0) + 1);
    releaseCompositeLease(runtime, lease);
  }
  return counts;
}

function testProviderRulesUseExactCaseSensitiveMatching() {
  const rules = [
    providerRule("exact-a", "gpt-exact", "exclusive", ["provider-a"]),
    providerRule("case-b", "GPT-exact", "exclusive", ["provider-b"]),
  ];
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 20 }),
    provider("provider-b", { priority: 1 }),
  ], { providerRules: rules }));

  const exact = acquire(runtime, task("gpt-exact"), "exact 规则应命中 A");
  assert(exact.providerId === "provider-a", "exact 规则必须先于未列 provider 的 priority");
  assert(
    exact.providerRuleId === "exact-a" &&
      exact.providerRuleMode === "exclusive" &&
      exact.providerRuleTier === "exclusive",
    "exclusive lease 必须携带稳定 rule metadata",
  );
  releaseCompositeLease(runtime, exact);

  const caseSensitive = acquire(runtime, task("GPT-exact"), "大小写不同的精确规则应独立命中");
  assert(caseSensitive.providerId === "provider-b", "大小写不同的模型必须命中自己的规则");
  assert(caseSensitive.providerRuleId === "case-b", "大小写规则不得折叠为同一 requested model");
  releaseCompositeLease(runtime, caseSensitive);

  const unmatched = acquire(runtime, task("Gpt-exact"), "大小写不匹配应回到默认全池");
  assert(unmatched.providerId === "provider-b", "未命中规则应继续使用全池 priority");
  assert(
    unmatched.providerRuleId === null &&
      unmatched.providerRuleMode === null &&
      unmatched.providerRuleTier === "default",
    "未命中规则的 lease tier 必须稳定为 default",
  );
  releaseCompositeLease(runtime, unmatched);

  const disabledRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 20 }),
    provider("provider-b", { priority: 1 }),
  ], { routing: false, providerRules: rules }));
  const disabled = acquire(disabledRuntime, task("gpt-exact"), "关闭 model routing 后规则应被忽略");
  assert(disabled.providerId === "provider-b", "关闭开关后必须恢复默认全池 priority");
  assert(disabled.providerRuleTier === "default", "关闭开关后的 tier 必须是 default");
  releaseCompositeLease(disabledRuntime, disabled);
}

function testExclusiveRulesUseSelectorInsteadOfProviderIdOrder() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 20 }),
    provider("provider-b", { priority: 5 }),
    provider("provider-c", { priority: 1 }),
  ], {
    providerRules: [
      providerRule(
        "exclusive-targets",
        "gpt-exclusive",
        "exclusive",
        ["provider-a", "provider-b"],
      ),
    ],
  }));
  const lease = acquire(runtime, task("gpt-exclusive"), "exclusive 多 target 应可调度");
  assert(lease.providerId === "provider-b", "provider_ids 数组顺序不得覆盖 target 内 priority");
  assert(lease.providerId !== "provider-c", "未列 provider 即使 priority 更高也不得越界");
  releaseCompositeLease(runtime, lease);

  const staticMissRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", { unmappedPolicy: "strict", routes: [] }),
    provider("provider-b", { priority: 1 }),
  ], {
    providerRules: [
      providerRule("exclusive-static-miss", "gpt-exclusive", "exclusive", ["provider-a"]),
    ],
  }));
  const staticMiss = tryAcquireCompositeLease(staticMissRuntime, task("gpt-exclusive"));
  assert(
    !staticMiss.lease && staticMiss.reason === "no_static_candidate",
    "exclusive target 无静态 route 候选时必须立即失败，不能越界或等待",
  );
}

async function testExclusiveRuleWaitsForDynamicTargetRecovery() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 20 }),
    provider("provider-b", { priority: 1 }),
  ], {
    globalLimit: 2,
    providerRules: [
      providerRule("exclusive-wait", "gpt-exclusive", "exclusive", ["provider-a"]),
    ],
  }));
  const holder = acquire(runtime, task("gpt-exclusive"), "exclusive holder 应取得 A");
  let waiterSettled = false;
  const waiter = acquireCompositeLease(runtime, task("gpt-exclusive"))
    .finally(() => { waiterSettled = true; });
  assert(runtime.dispatchWaiters.length === 1, "exclusive target 满载时必须进入 waiter");
  assert(!waiterSettled, "exclusive waiter 不得越界使用当前空闲的未列 provider");
  assert(getProviderRuntime(runtime, "provider-b").inflight === 0, "未列 provider 不得被预留");

  releaseCompositeLease(runtime, holder);
  const recovered = await waiter;
  assert(recovered.lease?.providerId === "provider-a", "target 释放后 waiter 必须继续使用 exclusive provider");
  assert(recovered.lease?.providerRuleTier === "exclusive", "恢复后的 lease 必须保留 exclusive tier");
  releaseCompositeLease(runtime, recovered.lease);
}

function testFallbackRulesDowngradeOnDynamicAndExcludedCandidates() {
  const rule = providerRule("preferred-a", "gpt-fallback", "fallback", ["provider-a"]);
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", {
      priority: 20,
      routes: [{
        id: "fallback-to-a-model",
        requested_model: "gpt-fallback",
        routed_model: "gpt-a-routed",
      }],
    }),
    provider("provider-b", {
      priority: 1,
      routes: [{
        id: "fallback-to-b-model",
        requested_model: "gpt-fallback",
        routed_model: "gpt-b-routed",
      }],
    }),
  ], { globalLimit: 2, providerRules: [rule] }));

  const preferred = acquire(runtime, task("gpt-fallback"), "preferred tier 应先取得 A");
  assert(preferred.providerId === "provider-a", "preferred tier 必须先于 fallback provider priority");
  assert(
    preferred.providerRuleId === "preferred-a" &&
      preferred.providerRuleMode === "fallback" &&
      preferred.providerRuleTier === "preferred",
    "首选 lease 必须携带 preferred rule metadata",
  );
  assert(preferred.routedModel === "gpt-a-routed", "preferred 必须从原始模型解析 A 的本地 route");

  const capacityFallback = acquire(runtime, task("gpt-fallback"), "首选满载应动态降级");
  assert(capacityFallback.providerId === "provider-b", "首选满载时必须使用未列 fallback provider");
  assert(capacityFallback.providerRuleTier === "fallback", "动态降级 lease tier 必须是 fallback");
  assert(
    capacityFallback.routedModel === "gpt-b-routed",
    "fallback switch 必须从原始 requested model 解析 B route，不能链式使用 A routed model",
  );
  releaseCompositeLease(runtime, capacityFallback);
  releaseCompositeLease(runtime, preferred);

  const excludedFallback = tryAcquireCompositeLease(runtime, task("gpt-fallback"), {
    excludedCandidateIds: new Set([preferred.candidateId]),
  });
  assert(
    excludedFallback.lease?.providerId === "provider-b" &&
      excludedFallback.lease?.providerRuleTier === "fallback" &&
      excludedFallback.lease?.routedModel === "gpt-b-routed",
    "本轮排除 preferred candidate 后必须允许进入 fallback tier",
  );
  releaseCompositeLease(runtime, excludedFallback.lease);

  const healthRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 20 }),
    provider("provider-b", { priority: 1 }),
  ], { providerRules: [rule] }), {
    healthHooks: {
      getDecision(target, { configuredConcurrency }) {
        return {
          allowed: target.providerId !== "provider-a",
          reason: target.providerId === "provider-a" ? "provider_cooldown" : null,
          recoveryFactorBps: 10_000,
          effectiveConcurrency: configuredConcurrency,
        };
      },
    },
  });
  const healthFallback = acquire(healthRuntime, task("gpt-fallback"), "首选健康 gate 应触发 fallback");
  assert(healthFallback.providerId === "provider-b", "首选 cooldown 时必须动态降级");
  assert(healthFallback.providerRuleTier === "fallback", "健康降级必须记录 fallback tier");
  releaseCompositeLease(healthRuntime, healthFallback);

  const staticFallbackRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", { unmappedPolicy: "strict", routes: [] }),
    provider("provider-b", { priority: 1 }),
  ], { providerRules: [rule] }));
  const staticFallback = acquire(
    staticFallbackRuntime,
    task("gpt-fallback"),
    "首选静态无效时全池 fallback 仍应可用",
  );
  assert(staticFallback.providerId === "provider-b", "首选静态无效不得阻止 fallback tier");
  assert(staticFallback.providerRuleTier === "fallback", "静态降级必须记录 fallback tier");
  releaseCompositeLease(staticFallbackRuntime, staticFallback);

  const allStaticMissRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", { unmappedPolicy: "strict", routes: [] }),
    provider("provider-b", { unmappedPolicy: "strict", routes: [] }),
  ], { providerRules: [rule] }));
  const allStaticMiss = tryAcquireCompositeLease(allStaticMissRuntime, task("gpt-fallback"));
  assert(
    !allStaticMiss.lease && allStaticMiss.reason === "no_static_candidate",
    "fallback 全池无静态候选时必须立即失败",
  );
}

function testFallbackTierPreservesPriorityAndWeightedSelectors() {
  const priorityRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 20 }),
    provider("provider-b", { priority: 1 }),
    provider("provider-c", { priority: 5 }),
  ], {
    providerRules: [
      providerRule(
        "preferred-priority",
        "gpt-priority",
        "fallback",
        ["provider-a", "provider-c"],
      ),
    ],
  }));
  const priorityLease = acquire(priorityRuntime, task("gpt-priority"), "preferred 内应复用 priority");
  assert(priorityLease.providerId === "provider-c", "tier 收敛后必须在 preferred 内按 priority 选择");
  releaseCompositeLease(priorityRuntime, priorityLease);

  const weightedRule = providerRule(
    "preferred-weighted",
    "gpt-weighted",
    "fallback",
    ["provider-a", "provider-c"],
  );
  const weightedRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, weight: 1 }),
    provider("provider-b", { priority: 1, weight: 100 }),
    provider("provider-c", { priority: 1, weight: 3 }),
  ], { mode: "weighted_share", globalLimit: 1, providerRules: [weightedRule] }));
  const preferredCounts = countWeightedSelections(weightedRuntime, 40, "gpt-weighted");
  assert(preferredCounts.get("provider-a") === 10, "preferred 内 A 应保持 1/4 weighted share");
  assert(preferredCounts.get("provider-c") === 30, "preferred 内 C 应保持 3/4 weighted share");
  assert((preferredCounts.get("provider-b") || 0) === 0, "fallback 的高 weight 不得压过可用 preferred tier");

  setProviderAvailability(weightedRuntime, "provider-a", false, "cooldown");
  setProviderAvailability(weightedRuntime, "provider-c", false, "cooldown");
  const fallbackCounts = countWeightedSelections(weightedRuntime, 12, "gpt-weighted");
  assert(fallbackCounts.get("provider-b") === 12, "preferred 全部离开 active set 后应使用 fallback");

  setProviderAvailability(weightedRuntime, "provider-a", true);
  setProviderAvailability(weightedRuntime, "provider-c", true);
  const recoveredCounts = countWeightedSelections(weightedRuntime, 40, "gpt-weighted");
  assert(recoveredCounts.get("provider-a") === 10, "preferred 恢复后不得补发历史 credit");
  assert(recoveredCounts.get("provider-c") === 30, "preferred 恢复后应从零重建 1:3 credit");
  assert((recoveredCounts.get("provider-b") || 0) === 0, "preferred 恢复后 fallback 必须退出 active set");
}

function testWeightedRuleHealthExitClearsHistoricalCredit() {
  let healthAllowed = true;
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, weight: 1 }),
    provider("provider-b", { priority: 1, weight: 3 }),
  ], {
    mode: "weighted_share",
    providerRules: [
      providerRule(
        "exclusive-health-credit",
        "gpt-health-credit",
        "exclusive",
        ["provider-a", "provider-b"],
      ),
    ],
  }), {
    healthHooks: {
      getDecision(_target, { configuredConcurrency }) {
        return {
          allowed: healthAllowed,
          reason: healthAllowed ? null : "provider_cooldown",
          recoveryFactorBps: 10_000,
          effectiveConcurrency: configuredConcurrency,
        };
      },
    },
  });

  const initial = acquire(runtime, task("gpt-health-credit"), "初始 weighted grant 应可用");
  releaseCompositeLease(runtime, initial);
  assert(runtime.weightedActiveIds.size === 2, "fixture 必须先形成双 provider active set");
  assert(
    [...runtime.weightedCredits.values()].some((credit) => credit !== 0),
    "fixture 必须先形成可观察的历史 credit",
  );

  healthAllowed = false;
  const unavailable = tryAcquireCompositeLease(runtime, task("gpt-health-credit"));
  assert(
    !unavailable.lease && unavailable.reason === "temporarily_unavailable",
    "exclusive health gate 全关闭时必须保持临时不可用",
  );
  assert(
    runtime.weightedActiveIds.size === 0 && runtime.weightedCredits.size === 0,
    "全部候选离开 weighted active set 时必须立即清除历史 credit",
  );

  healthAllowed = true;
  const recovered = acquire(runtime, task("gpt-health-credit"), "health 恢复后应重新 grant");
  assert(recovered.providerId === "provider-b", "恢复后的首份额必须从零按 1:3 权重选择");
  releaseCompositeLease(runtime, recovered);
}

function testAffinityHitBypassesRulesAndDiscoveryKeepsRuleTier() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 20 }),
    provider("provider-b", { priority: 1 }),
  ], {
    providerRules: [
      providerRule("exclusive-affinity", "gpt-affinity", "exclusive", ["provider-a"]),
    ],
  }));

  const hit = acquire(runtime, task("gpt-affinity", {
    affinityOrigin: "binding_hit",
    affinity: {
      providerId: "provider-b",
      accountId: "provider-b-account",
      routedModel: "gpt-bound",
      routeId: "bound-route",
      providerRuleId: "stale-discovery-metadata",
      providerRuleMode: "exclusive",
      providerRuleTier: "exclusive",
    },
  }), "已有 affinity hit 必须绕过新规则");
  assert(hit.providerId === "provider-b", "affinity hit 不得被 exclusive 规则迁移");
  assert(
    hit.providerRuleId === null &&
      hit.providerRuleMode === null &&
      hit.providerRuleTier === "affinity",
    "已有 affinity hit 必须记录 null/null/affinity",
  );
  releaseCompositeLease(runtime, hit);

  const discovery = listProviderPoolAffinityCandidates(runtime, task("gpt-affinity"));
  assert(discovery.length === 1, "affinity miss discovery 必须遵守 exclusive provider 集合");
  assert(discovery[0].providerId === "provider-a", "discovery 不得包含未列 provider");
  assert(
    discovery[0].providerRuleId === "exclusive-affinity" &&
      discovery[0].providerRuleMode === "exclusive" &&
      discovery[0].providerRuleTier === "exclusive",
    "discovery constraint 必须冻结当前规则 tier",
  );
  const discoveryLease = acquire(
    runtime,
    task("gpt-affinity", {
      affinity: discovery[0],
      affinityOrigin: "discovery_constraint",
    }),
    "discovery exact constraint 应取得规则候选",
  );
  assert(discoveryLease.providerRuleTier === "exclusive", "discovery attempt 不得误标为已有 affinity hit");
  releaseCompositeLease(runtime, discoveryLease);
}

function testFallbackAffinityDiscoveryPreservesWeightedCredit() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, weight: 20 }),
    provider("provider-b", { priority: 1, weight: 1 }),
    provider("provider-c", { priority: 1, weight: 3 }),
  ], {
    mode: "weighted_share",
    providerRules: [
      providerRule("fallback-discovery", "gpt-discovery", "fallback", ["provider-a"]),
    ],
  }));
  setProviderAvailability(runtime, "provider-a", false, "cooldown");
  const creditsBefore = [...runtime.weightedCredits];
  const activeIdsBefore = [...runtime.weightedActiveIds];

  const candidates = listProviderPoolAffinityCandidates(runtime, task("gpt-discovery"));
  assert(candidates.length === 3, "fallback discovery 应保留全部 distinct 静态状态域");
  assert(
    candidates[0].providerId === "provider-c" &&
      candidates[0].providerRuleTier === "fallback",
    "preferred 暂不可 dispatch 时 discovery 必须先列 weighted fallback 首候选",
  );
  assert(
    JSON.stringify([...runtime.weightedCredits]) === JSON.stringify(creditsBefore) &&
      JSON.stringify([...runtime.weightedActiveIds]) === JSON.stringify(activeIdsBefore),
    "规则化 affinity discovery 不得污染 runtime weighted credit",
  );

  const nextLease = acquire(runtime, task("gpt-discovery"), "discovery 后普通 fallback grant 应可调度");
  assert(nextLease.providerId === candidates[0].providerId, "discovery 首候选必须等于下一普通 fallback grant");
  assert(nextLease.providerRuleTier === "fallback", "普通 grant 必须保留 fallback tier");
  releaseCompositeLease(runtime, nextLease);
}

function testDiscoveryConstraintNeverMutatesWeightedFairness() {
  const failures = [];
  const createSeededRuntime = (healthHooks = null) => {
    const runtime = createProviderPoolRuntime(pool([
      provider("provider-a", { priority: 1, weight: 1 }),
      provider("provider-b", { priority: 1, weight: 1 }),
    ], { mode: "weighted_share", globalLimit: 1 }), { healthHooks });
    const seed = acquire(runtime, task(), "fixture 必须先建立双 Provider SWRR 状态");
    assert(seed.providerId === "provider-a", "fixture 首次普通 grant 必须稳定选择 A");
    releaseCompositeLease(runtime, seed);
    return runtime;
  };
  const findProviderAConstraint = (runtime) => {
    const candidate = listProviderPoolAffinityCandidates(runtime, task())
      .find((entry) => entry.providerId === "provider-a");
    assert(candidate, "fixture 必须生成 A 的 discovery constraint");
    return candidate;
  };

  const successRuntime = createSeededRuntime();
  const successConstraint = findProviderAConstraint(successRuntime);
  const successStateBefore = serializeWeightedFairnessState(successRuntime);
  const success = tryAcquireCompositeLease(successRuntime, task("gpt-bound", {
    affinity: successConstraint,
    affinityOrigin: "discovery_constraint",
  }));
  if (!success.lease) {
    failures.push(`成功路径未取得 lease: ${success.reason || "unknown"}`);
  } else {
    releaseCompositeLease(successRuntime, success.lease);
  }
  if (serializeWeightedFairnessState(successRuntime) !== successStateBefore) {
    failures.push("成功路径改写了 weightedActiveIds/weightedCredits");
  }
  const nextOrdinary = tryAcquireCompositeLease(successRuntime, task());
  if (nextOrdinary.lease?.providerId !== "provider-b") {
    failures.push(`constraint 后普通 grant 未保持原 SWRR 次序: ${nextOrdinary.lease?.providerId || nextOrdinary.reason}`);
  }
  if (nextOrdinary.lease) releaseCompositeLease(successRuntime, nextOrdinary.lease);

  const unavailableRuntime = createSeededRuntime();
  const unavailableConstraint = findProviderAConstraint(unavailableRuntime);
  const unavailableStateBefore = serializeWeightedFairnessState(unavailableRuntime);
  setAccountAvailability(
    unavailableRuntime,
    unavailableConstraint.providerId,
    unavailableConstraint.accountId,
    false,
    "cooldown",
  );
  const unavailable = tryAcquireCompositeLease(unavailableRuntime, task("gpt-bound", {
    affinity: unavailableConstraint,
    affinityOrigin: "discovery_constraint",
  }));
  if (unavailable.lease || unavailable.reason !== "temporarily_unavailable") {
    failures.push(`暂不可用路径返回异常: ${unavailable.lease?.providerId || unavailable.reason}`);
  }
  if (serializeWeightedFairnessState(unavailableRuntime) !== unavailableStateBefore) {
    failures.push("暂不可用路径清空了 weightedActiveIds/weightedCredits");
  }

  let rejectReservation = false;
  const releasedProbeTokens = [];
  const reserveRuntime = createSeededRuntime({
    getDecision(_target, { configuredConcurrency }) {
      return {
        allowed: true,
        recoveryFactorBps: 10_000,
        effectiveConcurrency: configuredConcurrency,
      };
    },
    reserve(target, { configuredConcurrency }) {
      if (rejectReservation && target.providerId === "provider-a") {
        return {
          allowed: false,
          reason: "probe_busy",
          recoveryFactorBps: 10_000,
          effectiveConcurrency: configuredConcurrency,
          probeToken: { id: "rejected-discovery-probe" },
        };
      }
      return {
        allowed: true,
        recoveryFactorBps: 10_000,
        effectiveConcurrency: configuredConcurrency,
      };
    },
    releaseProbe(token) {
      releasedProbeTokens.push(token.id);
    },
  });
  const reserveConstraint = findProviderAConstraint(reserveRuntime);
  const reserveStateBefore = serializeWeightedFairnessState(reserveRuntime);
  rejectReservation = true;
  const rejected = tryAcquireCompositeLease(reserveRuntime, task("gpt-bound", {
    affinity: reserveConstraint,
    affinityOrigin: "discovery_constraint",
  }));
  if (rejected.lease || rejected.reason !== "temporarily_unavailable") {
    failures.push(`reserve 拒绝路径返回异常: ${rejected.lease?.providerId || rejected.reason}`);
  }
  if (serializeWeightedFairnessState(reserveRuntime) !== reserveStateBefore) {
    failures.push("reserve 拒绝路径改写了 weightedActiveIds/weightedCredits");
  }
  if (releasedProbeTokens.join(",") !== "rejected-discovery-probe") {
    failures.push("reserve 拒绝路径未释放 probe token");
  }

  if (failures.length > 0) {
    throw new Error(`discovery constraint 污染真实 SWRR: ${failures.join(" | ")}`);
  }
}

function testFallbackAffinityDiscoveryExhaustsPreferredStateScopes() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", {
      priority: 20,
      weight: 3,
      maxConcurrency: 8,
      accounts: [
        { ...account("account-a-1", 4), state_scope_id: "preferred-scope-1" },
        { ...account("account-a-1-shared", 4), state_scope_id: "preferred-scope-1" },
        { ...account("account-a-2", 4), state_scope_id: "preferred-scope-2" },
      ],
    }),
    provider("provider-b", {
      priority: 1,
      weight: 1,
      maxConcurrency: 4,
      accounts: [{ ...account("account-b-1", 4), state_scope_id: "fallback-scope" }],
    }),
  ], {
    mode: "weighted_share",
    globalLimit: 16,
    providerRules: [
      providerRule(
        "fallback-multi-scope",
        "gpt-multi-scope",
        "fallback",
        ["provider-a"],
      ),
    ],
  }));
  const holder = acquire(runtime, task("gpt-seed"), "fixture 必须先建立非零 inflight 与 lease ID");
  runtime.priorityLastGrantIndexes.set(1, holder.providerRuntime.index);
  const stateBefore = JSON.stringify({
    weightedCredits: [...runtime.weightedCredits],
    weightedActiveIds: [...runtime.weightedActiveIds],
    priorityLastGrantIndexes: [...runtime.priorityLastGrantIndexes],
    globalInflight: runtime.globalInflight,
    providerInflight: runtime.providers.map((providerRuntime) => ({
      providerId: providerRuntime.id,
      inflight: providerRuntime.inflight,
      accountCursor: providerRuntime.accountCursor,
      accountInflight: providerRuntime.accounts.map((accountRuntime) => ({
        accountId: accountRuntime.id,
        inflight: accountRuntime.inflight,
      })),
    })),
    nextLeaseId: runtime.nextLeaseId,
  });

  const candidates = listProviderPoolAffinityCandidates(runtime, task("gpt-multi-scope"));
  const stateAfter = JSON.stringify({
    weightedCredits: [...runtime.weightedCredits],
    weightedActiveIds: [...runtime.weightedActiveIds],
    priorityLastGrantIndexes: [...runtime.priorityLastGrantIndexes],
    globalInflight: runtime.globalInflight,
    providerInflight: runtime.providers.map((providerRuntime) => ({
      providerId: providerRuntime.id,
      inflight: providerRuntime.inflight,
      accountCursor: providerRuntime.accountCursor,
      accountInflight: providerRuntime.accounts.map((accountRuntime) => ({
        accountId: accountRuntime.id,
        inflight: accountRuntime.inflight,
      })),
    })),
    nextLeaseId: runtime.nextLeaseId,
  });
  const scopeOrder = candidates.map((candidate) => candidate.accountStateScopeId).join(",");
  releaseCompositeLease(runtime, holder);

  assert(candidates.length === 3, "相同 state scope 必须去重且保留三个 distinct discovery scopes");
  assert(stateAfter === stateBefore, "affinity discovery 不得修改 fairness、cursor、inflight 或 lease ID");
  assert(
    scopeOrder === "preferred-scope-1,preferred-scope-2,fallback-scope",
    `fallback discovery 必须先穷尽全部可调度 preferred scopes，实际为 ${scopeOrder}`,
  );
  assert(
    candidates.slice(0, 2).every((candidate) => candidate.providerRuleTier === "preferred") &&
      candidates[2].providerRuleTier === "fallback",
    "fallback discovery 的 rule tier 不得出现 preferred -> fallback -> preferred 交错",
  );
}

function testAffinityDiscoveryComplexityIsLinearAtConfiguredLimits() {
  const providerCount = 128;
  const accountsPerProvider = 256;
  const candidateCount = providerCount * accountsPerProvider;
  let stateScopeReads = 0;
  let healthDecisionCalls = 0;
  const providers = Array.from({ length: providerCount }, (_, providerIndex) => {
    const providerId = `provider-${providerIndex}`;
    const accounts = Array.from({ length: accountsPerProvider }, (_, accountIndex) => {
      const config = account(`${providerId}-account-${accountIndex}`, 1);
      const stateScopeId = `${providerId}-scope-${accountIndex}`;
      Object.defineProperty(config, "state_scope_id", {
        configurable: true,
        enumerable: true,
        get() {
          stateScopeReads += 1;
          if (stateScopeReads > candidateCount * 2) {
            throw new Error(
              `affinity discovery 重复读取 state scope: ${stateScopeReads}/${candidateCount}`,
            );
          }
          return stateScopeId;
        },
      });
      return config;
    });
    return provider(providerId, {
      priority: 1,
      maxConcurrency: accountsPerProvider,
      accounts,
    });
  });
  const runtime = createProviderPoolRuntime(pool(providers), {
    healthHooks: {
      getDecision(_target, { configuredConcurrency }) {
        healthDecisionCalls += 1;
        return {
          allowed: true,
          recoveryFactorBps: 10_000,
          effectiveConcurrency: configuredConcurrency,
        };
      },
    },
  });
  stateScopeReads = 0;

  const candidates = listProviderPoolAffinityCandidates(runtime, task("gpt-complexity"));
  assert(candidates.length === candidateCount, "合法上限 fixture 必须返回全部 distinct state scopes");
  assert(
    stateScopeReads === candidateCount,
    `每个 candidate 的 state scope 每次 discovery 只能读取一次，实际 ${stateScopeReads}/${candidateCount}`,
  );
  assert(
    healthDecisionCalls === candidateCount,
    `每个 candidate 的动态健康决策每次 discovery 只能计算一次，实际 ${healthDecisionCalls}/${candidateCount}`,
  );
}

async function testFallbackAffinityDiscoveryWaiterRefreshesPreferredTier() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 20 }),
    provider("provider-b", {
      priority: 1,
      maxConcurrency: 2,
      accounts: [
        account("account-b-rejected", 1),
        account("account-b-frozen", 1),
      ],
    }),
  ], {
    globalLimit: 4,
    providerRules: [
      providerRule(
        "fallback-waiter-refresh",
        "gpt-waiter-refresh",
        "fallback",
        ["provider-a"],
      ),
    ],
  }));
  setProviderAvailability(runtime, "provider-a", false, "cooldown");
  setProviderAvailability(runtime, "provider-b", false, "cooldown");

  const baseRequestTask = task("gpt-waiter-refresh", {
    requestId: "fallback-affinity-discovery-waiter",
  });
  const sourceCandidates = listProviderPoolAffinityCandidates(runtime, baseRequestTask);
  const rejectedCandidate = sourceCandidates.find(
    (candidate) => candidate.accountId === "account-b-rejected",
  );
  assert(rejectedCandidate, "fixture 必须包含已拒绝的 B 状态域");
  const rejectedStateScopeKeys = new Set([affinityStateScopeKey(rejectedCandidate)]);
  const initialCandidates = sourceCandidates.filter(
    (candidate) => !rejectedStateScopeKeys.has(affinityStateScopeKey(candidate)),
  );
  assert(
    initialCandidates[0]?.providerId === "provider-b" &&
      initialCandidates[0]?.providerRuleTier === "fallback",
    "A/B 均不可调度时 fixture 必须先冻结高优先级 fallback B",
  );
  const discoveryContext = {
    rejectedStateScopeKeys,
    refreshCount: 0,
    candidateHistory: [],
  };
  const refreshRequestTask = createAffinityDiscoveryRequestTaskRefresher(
    baseRequestTask,
    discoveryContext,
  );
  const nextLeaseIdBeforeWait = runtime.nextLeaseId;
  const waiter = acquireCompositeLease(
    runtime,
    {
      ...baseRequestTask,
      affinity: initialCandidates[0],
      affinityOrigin: "discovery_constraint",
    },
    { refreshRequestTask },
  );
  assert(runtime.dispatchWaiters.length === 1, "冻结 B 的 discovery 请求必须进入 waiter");
  assert(
    runtime.dispatchWaiters[0].task.affinity.providerId === "provider-b",
    "waiter 首次 concrete affinity 必须冻结 B",
  );
  assert(runtime.nextLeaseId === nextLeaseIdBeforeWait, "等待重试不得提前消耗 lease ID");

  setProviderAvailability(runtime, "provider-a", true);
  assert(
    runtime.dispatchWaiters.length === 0,
    "同 runtime 恢复 preferred A 后必须刷新 discovery task 并立即授予 waiter",
  );
  const recovered = await waiter;
  assert(
    recovered.lease?.providerId === "provider-a" &&
      recovered.lease?.providerRuleTier === "preferred",
    "动态刷新后的 waiter 必须取得 A/preferred",
  );
  assert(recovered.lease.id === `pool-lease-${nextLeaseIdBeforeWait}`, "刷新不得跳过 lease ID");
  const providerB = getProviderRuntime(runtime, "provider-b");
  assert(
    providerB.inflight === 0 && providerB.accounts.every((accountRuntime) => accountRuntime.inflight === 0),
    "动态刷新期间 fallback B 必须保持零 lease",
  );
  assert(
    discoveryContext.rejectedStateScopeKeys === rejectedStateScopeKeys &&
      discoveryContext.rejectedStateScopeKeys.has(affinityStateScopeKey(rejectedCandidate)),
    "动态刷新不得替换或清空 rejectedStateScopeKeys",
  );
  assert(
    discoveryContext.candidateHistory.every((candidates) =>
      candidates.every((candidate) =>
        !rejectedStateScopeKeys.has(affinityStateScopeKey(candidate))
      )
    ),
    "动态刷新不得重新引入已明确拒绝的状态域",
  );
  releaseCompositeLease(runtime, recovered.lease);
}

async function testExclusiveAffinityDiscoveryWaiterRefreshesSharedScopeAccount() {
  const sharedStateScopeId = "shared-exclusive-scope";
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", {
      priority: 1,
      maxConcurrency: 2,
      accounts: [
        { ...account("account-a-1", 1), state_scope_id: sharedStateScopeId },
        { ...account("account-a-2", 1), state_scope_id: sharedStateScopeId },
      ],
    }),
  ], {
    globalLimit: 3,
    providerRules: [
      providerRule(
        "exclusive-shared-scope",
        "gpt-shared-scope",
        "exclusive",
        ["provider-a"],
      ),
    ],
  }));
  setAccountAvailability(runtime, "provider-a", "account-a-2", false, "cooldown");
  const holder = acquire(runtime, task("gpt-shared-scope"), "fixture holder 必须占满 A1");
  assert(holder.accountId === "account-a-1", "fixture holder 必须固定占用 A1");

  const baseRequestTask = task("gpt-shared-scope", {
    requestId: "exclusive-affinity-shared-scope-waiter",
  });
  const initialCandidates = listProviderPoolAffinityCandidates(runtime, baseRequestTask);
  assert(
    initialCandidates.length === 1 &&
      initialCandidates[0].accountId === "account-a-1" &&
      initialCandidates[0].accountStateScopeId === sharedStateScopeId,
    "A1 满载且 A2 不可用时 shared scope 必须首次冻结 A1",
  );
  const discoveryContext = {
    rejectedStateScopeKeys: new Set(),
    refreshCount: 0,
    candidateHistory: [],
  };
  const nextLeaseIdBeforeWait = runtime.nextLeaseId;
  const waiter = acquireCompositeLease(
    runtime,
    {
      ...baseRequestTask,
      affinity: initialCandidates[0],
      affinityOrigin: "discovery_constraint",
    },
    {
      refreshRequestTask: createAffinityDiscoveryRequestTaskRefresher(
        baseRequestTask,
        discoveryContext,
      ),
    },
  );
  assert(runtime.dispatchWaiters.length === 1, "冻结 A1 的 shared-scope discovery 必须进入 waiter");
  assert(runtime.nextLeaseId === nextLeaseIdBeforeWait, "shared-scope 等待不得提前消耗 lease ID");

  setAccountAvailability(runtime, "provider-a", "account-a-1", false, "cooldown");
  assert(runtime.dispatchWaiters.length === 1, "A1 不可用且 A2 尚未恢复时 waiter 必须保留");
  setAccountAvailability(runtime, "provider-a", "account-a-2", true);
  assert(
    runtime.dispatchWaiters.length === 0,
    "同 runtime 的 A2 恢复后必须刷新 shared-scope concrete account",
  );
  const recovered = await waiter;
  assert(
    recovered.lease?.providerId === "provider-a" &&
      recovered.lease?.accountId === "account-a-2" &&
      recovered.lease?.providerRuleTier === "exclusive",
    "shared state scope waiter 必须改取 A2/exclusive",
  );
  assert(
    recovered.lease.id === `pool-lease-${nextLeaseIdBeforeWait}` &&
      runtime.nextLeaseId === nextLeaseIdBeforeWait + 1,
    "shared-scope 刷新只允许成功 grant 消耗一个连续 lease ID",
  );
  releaseCompositeLease(runtime, recovered.lease);
  releaseCompositeLease(runtime, holder);
}

async function testEffectiveAffinityHitWaiterIgnoresDiscoveryRefreshHook() {
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1 }),
    provider("provider-b", { priority: 2 }),
  ], { globalLimit: 1 }));
  const holder = acquire(runtime, task(), "fixture holder 必须占满 affinity provider A");
  assert(holder.providerId === "provider-a", "fixture holder 必须固定占用 A");
  const replacementConstraint = listProviderPoolAffinityCandidates(runtime, task())
    .find((candidate) => candidate.providerId === "provider-b");
  assert(replacementConstraint, "fixture 必须提供可调度的 B discovery constraint");
  let refreshCalls = 0;
  const waiter = acquireCompositeLease(
    runtime,
    task("gpt-bound", {
      affinityOrigin: "binding_hit",
      affinity: {
        providerId: "provider-a",
        accountId: "provider-a-account",
        routedModel: "gpt-bound",
        routeId: "bound-route",
        providerRuleId: "stale-discovery-metadata",
        providerRuleMode: "exclusive",
        providerRuleTier: "exclusive",
      },
    }),
    {
      refreshRequestTask(currentRequestTask) {
        refreshCalls += 1;
        return {
          ...currentRequestTask,
          affinity: replacementConstraint,
          affinityOrigin: "discovery_constraint",
        };
      },
    },
  );
  assert(runtime.dispatchWaiters.length === 1, "有效 affinity hit 满载时必须等待原精确 pin");
  assert(refreshCalls === 0, "有效 affinity hit 不得调用 discovery refresh hook");
  assert(getProviderRuntime(runtime, "provider-b").inflight === 0, "有效 hit 等待时 B 必须保持零 lease");

  releaseCompositeLease(runtime, holder);
  const recovered = await waiter;
  assert(
    recovered.lease?.providerId === "provider-a" &&
      recovered.lease?.accountId === "provider-a-account" &&
      recovered.lease?.providerRuleTier === "affinity",
    "有效 binding hit 恢复后必须保持 A/account 精确 affinity pin",
  );
  assert(refreshCalls === 0, "有效 binding hit 整个 waiter 生命周期不得动态刷新");
  assert(getProviderRuntime(runtime, "provider-b").inflight === 0, "有效 binding hit 不得向 B 发放 lease");
  releaseCompositeLease(runtime, recovered.lease);

  const normalHolder = acquire(runtime, task(), "fixture holder 必须占满普通 waiter 的 global cap");
  let normalRefreshCalls = 0;
  const normalWaiter = acquireCompositeLease(runtime, task("gpt-normal"), {
    refreshRequestTask(currentRequestTask) {
      normalRefreshCalls += 1;
      return { ...currentRequestTask, affinity: replacementConstraint };
    },
  });
  assert(runtime.dispatchWaiters.length === 1, "普通请求满载时必须沿用既有 waiter 行为");
  assert(normalRefreshCalls === 0, "普通 waiter 不得调用 affinity discovery refresh hook");
  releaseCompositeLease(runtime, normalHolder);
  const normalRecovered = await normalWaiter;
  assert(
    normalRecovered.lease?.providerId === "provider-a" &&
      normalRecovered.lease?.providerRuleTier === "default",
    "普通 waiter 恢复后必须保持默认调度语义",
  );
  assert(normalRefreshCalls === 0, "普通 waiter 整个生命周期不得动态刷新 affinity constraint");
  releaseCompositeLease(runtime, normalRecovered.lease);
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
        allowed: reserveCalls > 2,
        reason: reserveCalls <= 2 ? "probe_busy" : null,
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
  assert(!rejected.lease && rejected.reason === "temporarily_unavailable", "首轮全部 health reservation 应拒绝");
  assert(reserveCalls === 2, "首轮必须穷尽 A/B 两个可调度候选");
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

function testReservationLoopUsesProviderLocalCandidateIndex() {
  const providerCount = 32;
  const accountsPerProvider = 8;
  const candidateCount = providerCount * accountsPerProvider;
  let reserveCalls = 0;
  const runtime = createProviderPoolRuntime(pool(
    Array.from({ length: providerCount }, (_, providerIndex) => provider(
      `provider-${providerIndex}`,
      {
        priority: 1,
        maxConcurrency: accountsPerProvider,
        accounts: Array.from(
          { length: accountsPerProvider },
          (_, accountIndex) => account(`provider-${providerIndex}-account-${accountIndex}`, 1),
        ),
      },
    )),
    { globalLimit: 1 },
  ), {
    healthHooks: {
      getDecision(_target, { configuredConcurrency }) {
        return {
          allowed: true,
          recoveryFactorBps: 10_000,
          effectiveConcurrency: configuredConcurrency,
        };
      },
      reserve(_target, { configuredConcurrency }) {
        reserveCalls += 1;
        return {
          allowed: reserveCalls > providerCount,
          reason: reserveCalls <= providerCount ? "probe_busy" : null,
          recoveryFactorBps: 10_000,
          effectiveConcurrency: configuredConcurrency,
        };
      },
    },
  });

  const originalFilter = Array.prototype.filter;
  let globalCandidateScanVisits = 0;
  Array.prototype.filter = function instrumentProviderCandidateFilter(callback, thisArg) {
    const isGlobalCandidateTable =
      this.length >= candidateCount / 2 &&
      typeof this[0]?.identity === "string" &&
      this[0]?.provider &&
      this[0]?.account;
    if (!isGlobalCandidateTable) {
      return originalFilter.call(this, callback, thisArg);
    }
    return originalFilter.call(this, (value, index, values) => {
      globalCandidateScanVisits += 1;
      return callback.call(thisArg, value, index, values);
    });
  };
  let result = null;
  try {
    result = tryAcquireCompositeLease(runtime, task("gpt-provider-index"));
  } finally {
    Array.prototype.filter = originalFilter;
  }

  assert(result.lease, `连续 reserve 拒绝后仍应取得 lease: ${result.reason || "unknown"}`);
  assert(reserveCalls === providerCount + 1, "fixture 必须稳定形成 32 次拒绝和第 33 次成功");
  assert(
    globalCandidateScanVisits === 0,
    `reservation loop 不得重复扫描候选总表，实际 callback visits=${globalCandidateScanVisits}`,
  );
  releaseCompositeLease(runtime, result.lease);
}

function testReserveReentrancyRecomputesFairnessSelection() {
  const failures = [];
  const runNestedGrant = (mode) => {
    let runtime = null;
    let nestedResult = null;
    let nestedTriggered = false;
    let probeSequence = 0;
    const releasedProbeTokens = [];
    const healthHooks = {
      getDecision(_target, { configuredConcurrency }) {
        return {
          allowed: true,
          recoveryFactorBps: 10_000,
          effectiveConcurrency: configuredConcurrency,
        };
      },
      reserve(target, { configuredConcurrency }) {
        const probeToken = { id: `${mode}-probe-${++probeSequence}-${target.providerId}` };
        if (!nestedTriggered) {
          nestedTriggered = true;
          nestedResult = tryAcquireCompositeLease(runtime, task(`${mode}-nested`));
        }
        return {
          allowed: true,
          recoveryFactorBps: 10_000,
          effectiveConcurrency: configuredConcurrency,
          probeToken,
        };
      },
      releaseProbe(token) {
        releasedProbeTokens.push(token.id);
      },
    };
    runtime = createProviderPoolRuntime(pool([
      provider("provider-a", { priority: 1, weight: 1, maxConcurrency: 4 }),
      provider("provider-b", { priority: 1, weight: 1, maxConcurrency: 4 }),
    ], { mode, globalLimit: 8 }), { healthHooks });

    const outer = tryAcquireCompositeLease(runtime, task(`${mode}-outer`));
    const third = tryAcquireCompositeLease(runtime, task(`${mode}-third`));
    const sequence = [
      nestedResult?.lease?.providerId,
      outer.lease?.providerId,
      third.lease?.providerId,
    ].join(",");
    if (sequence !== "provider-a,provider-b,provider-a") {
      failures.push(`${mode} nested grant 实际为 ${sequence}`);
    }
    if (!releasedProbeTokens.includes(`${mode}-probe-1-provider-a`)) {
      failures.push(`${mode} 未释放 stale outer proposal 的 probe token`);
    }
    for (const lease of [nestedResult?.lease, outer.lease, third.lease]) {
      if (lease) releaseCompositeLease(runtime, lease);
    }
  };

  runNestedGrant("weighted_share");
  runNestedGrant("priority_overflow");

  let activeSetRuntime = null;
  let armed = false;
  let activeSetChanged = false;
  let probeSequence = 0;
  let leaseIdsDuringMutation = null;
  const reserveTargets = [];
  const releasedProbeTokens = [];
  const healthHooks = {
    getDecision(_target, { configuredConcurrency }) {
      return {
        allowed: true,
        recoveryFactorBps: 10_000,
        effectiveConcurrency: configuredConcurrency,
      };
    },
    reserve(target, { configuredConcurrency }) {
      reserveTargets.push(target.providerId);
      const probeToken = { id: `active-set-probe-${++probeSequence}-${target.providerId}` };
      if (armed && !activeSetChanged) {
        activeSetChanged = true;
        const before = activeSetRuntime.nextLeaseId;
        setProviderAvailability(activeSetRuntime, "provider-b", false, "nested-health-wake");
        leaseIdsDuringMutation = [before, activeSetRuntime.nextLeaseId];
      }
      return {
        allowed: true,
        recoveryFactorBps: 10_000,
        effectiveConcurrency: configuredConcurrency,
        probeToken,
      };
    },
    releaseProbe(token) {
      releasedProbeTokens.push(token.id);
    },
  };
  activeSetRuntime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 1, weight: 1, maxConcurrency: 4 }),
    provider("provider-b", { priority: 1, weight: 1, maxConcurrency: 4 }),
  ], { mode: "weighted_share", globalLimit: 8 }), { healthHooks });
  const seed = acquire(activeSetRuntime, task("active-set-seed"), "fixture 必须建立双 Provider active set");
  releaseCompositeLease(activeSetRuntime, seed);
  reserveTargets.length = 0;
  releasedProbeTokens.length = 0;
  armed = true;

  const outer = tryAcquireCompositeLease(activeSetRuntime, task("active-set-outer"));
  if (leaseIdsDuringMutation?.[0] !== leaseIdsDuringMutation?.[1]) {
    failures.push(`active-set mutation 意外改变 nextLeaseId: ${leaseIdsDuringMutation?.join("->")}`);
  }
  if (outer.lease?.providerId !== "provider-a") {
    failures.push(`无 inner grant 的 active-set 变化后仍选择 ${outer.lease?.providerId || outer.reason}`);
  }
  if (reserveTargets.join(",") !== "provider-b,provider-a") {
    failures.push(`active-set 变化后未重新 reserve，实际为 ${reserveTargets.join(",")}`);
  }
  if (!releasedProbeTokens.includes("active-set-probe-2-provider-b")) {
    failures.push("active-set 变化后未释放 stale B probe token");
  }
  if (outer.lease) releaseCompositeLease(activeSetRuntime, outer.lease);

  if (failures.length > 0) {
    throw new Error(`health reserve 同步重入污染选择: ${failures.join(" | ")}`);
  }
}

function testFallbackReevaluatesTierAfterPreferredHealthReservationRejection() {
  const reserveCalls = [];
  const healthHooks = {
    getDecision(_target, { configuredConcurrency }) {
      return {
        allowed: true,
        reason: null,
        recoveryFactorBps: 10_000,
        effectiveConcurrency: configuredConcurrency,
      };
    },
    reserve(target, { configuredConcurrency }) {
      reserveCalls.push(target.providerId);
      return {
        allowed: target.providerId === "provider-b",
        reason: target.providerId === "provider-a" ? "half_open_probe_occupied" : null,
        recoveryFactorBps: 10_000,
        effectiveConcurrency: configuredConcurrency,
      };
    },
  };
  const runtime = createProviderPoolRuntime(pool([
    provider("provider-a", { priority: 20, maxConcurrency: 2 }),
    provider("provider-b", { priority: 1, maxConcurrency: 2 }),
  ], {
    globalLimit: 2,
    providerRules: [
      providerRule("fallback-reserve-race", "gpt-reserve-race", "fallback", ["provider-a"]),
    ],
  }), { healthHooks });

  const result = tryAcquireCompositeLease(runtime, task("gpt-reserve-race"));
  assert(result.lease, `preferred reserve 被拒后必须重算 fallback: ${result.reason || "无 lease"}`);
  assert(result.lease.providerId === "provider-b", "preferred reserve 被拒后必须选择可用 fallback B");
  assert(result.lease.providerRuleTier === "fallback", "重算后的 lease 必须记录 fallback tier");
  assert(
    reserveCalls.join(",") === "provider-a,provider-b",
    `健康 reservation 必须先尝试 preferred A 再重算 fallback B，实际为 ${reserveCalls.join(",")}`,
  );
  assert(getProviderRuntime(runtime, "provider-a").accountCursor === 0, "失败 reservation 不得推进 A 账号游标");
  releaseCompositeLease(runtime, result.lease);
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
    affinityOrigin: "binding_hit",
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
    affinityOrigin: "binding_hit",
    affinity: { providerId: "provider-a", accountId: "provider-a-account", routedModel: "gpt-test" },
  }), "A holder");
  const earlier = enqueueProviderPoolTicket(runtime, task("gpt-test", {
    requestId: "earlier-a-only",
    affinityOrigin: "binding_hit",
    affinity: { providerId: "provider-a", accountId: "provider-a-account", routedModel: "gpt-test" },
  }));
  const later = enqueueProviderPoolTicket(runtime, task("gpt-test", {
    requestId: "later-c-only",
    affinityOrigin: "binding_hit",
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
  const exactLease = acquire(runtime, task("gpt-new", {
    affinity: exact,
    affinityOrigin: "discovery_constraint",
  }), "exact runtime pin 应可调度");
  releaseCompositeLease(runtime, exactLease);
  const stale = tryAcquireCompositeLease(runtime, task("gpt-new", {
    affinityOrigin: "discovery_constraint",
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
    task("gpt-sol", { affinity: binding, affinityOrigin: "binding_hit" }),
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

async function run() {
  testPriorityOverflow();
  testWeightedShareAndElasticRemoval();
  testWeightedShareUsesFixedPointRecoveryWeight();
  testWeightedShareRejectedReservationDoesNotConsumeCredit();
  testReservationLoopUsesProviderLocalCandidateIndex();
  testReserveReentrancyRecomputesFairnessSelection();
  testFallbackReevaluatesTierAfterPreferredHealthReservationRejection();
  testPriorityOverflowBalancesSameTierProviders();
  testNormalizedAccountSelection();
  testRouteEligibilityAndAffinityPin();
  testProviderRulesUseExactCaseSensitiveMatching();
  testExclusiveRulesUseSelectorInsteadOfProviderIdOrder();
  await testExclusiveRuleWaitsForDynamicTargetRecovery();
  testFallbackRulesDowngradeOnDynamicAndExcludedCandidates();
  testFallbackTierPreservesPriorityAndWeightedSelectors();
  testWeightedRuleHealthExitClearsHistoricalCredit();
  testDiscoveryConstraintNeverMutatesWeightedFairness();
  testAffinityHitBypassesRulesAndDiscoveryKeepsRuleTier();
  testFallbackAffinityDiscoveryPreservesWeightedCredit();
  testFallbackAffinityDiscoveryExhaustsPreferredStateScopes();
  testAffinityDiscoveryComplexityIsLinearAtConfiguredLimits();
  await testFallbackAffinityDiscoveryWaiterRefreshesPreferredTier();
  await testExclusiveAffinityDiscoveryWaiterRefreshesSharedScopeAccount();
  await testEffectiveAffinityHitWaiterIgnoresDiscoveryRefreshHook();
  testReadyQueueBypass();
  testCompositeReservationAndRelease();
  testHealthHooksGateRecoveryAndProbeLifecycle();
  testAffinityDiscoveryCandidatesAndExactRuntimePin();
  testAffinityDiscoveryUsesWeightedProviderOrder();
  testAffinityDiscoveryUsesRecoveryWeightAndPreservesCredit();
  testAffinityHotRouteHealthDoesNotTargetCurrentReplacementRoute();
  console.log("PASS provider pool scheduler");
}

run().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
