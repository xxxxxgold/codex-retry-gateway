const DEFAULT_GLOBAL_FETCH_LIMIT = 15;
const SHARED_STATE_MARKER = Symbol("provider-pool-shared-state");

function positiveInteger(value, fallback = 1) {
  return Number.isSafeInteger(value) && value > 0 ? value : fallback;
}

function hasConfiguredCredential(account) {
  return typeof account?.credential?.api_key === "string" && account.credential.api_key.length > 0;
}

/** 创建跨配置 revision 共享的 physical 计数和 runtime identity 注册表。 */
export function createProviderPoolSharedState() {
  return {
    marker: SHARED_STATE_MARKER,
    globalInflight: 0,
    providerCounters: new Map(),
    accountCounters: new Map(),
    credentialVersions: new Map(),
    nextCredentialVersion: 1,
    providerLifecycleEpochs: new Map(),
    accountLifecycleEpochs: new Map(),
    nextLifecycleEpoch: 1,
    identities: new Map(),
    activeRuntime: null,
  };
}

function normalizeSharedState(value) {
  return value?.marker === SHARED_STATE_MARKER
    ? value
    : createProviderPoolSharedState();
}

function getSharedCounter(map, key) {
  let counter = map.get(key);
  if (!counter) {
    counter = { inflight: 0 };
    map.set(key, counter);
  }
  return counter;
}

function exposeInflightCounter(target, counter) {
  Object.defineProperty(target, "inflight", {
    configurable: false,
    enumerable: true,
    get: () => counter.inflight,
    set: (value) => { counter.inflight = value; },
  });
  return target;
}

function exposeGlobalInflightCounter(runtime, sharedState) {
  Object.defineProperty(runtime, "globalInflight", {
    configurable: false,
    enumerable: true,
    get: () => sharedState.globalInflight,
    set: (value) => { sharedState.globalInflight = value; },
  });
  return runtime;
}

function readCredentialVersion(sharedState, providerId, account) {
  const key = `${providerId}\u0000${account.id}`;
  const credentialValue = typeof account?.credential?.api_key === "string"
    ? account.credential.api_key
    : null;
  const existing = sharedState.credentialVersions.get(key);
  if (existing && existing.credentialValue === credentialValue) return existing.version;
  const version = sharedState.nextCredentialVersion++;
  sharedState.credentialVersions.set(key, { credentialValue, version });
  return version;
}

function allocateLifecycleEpoch(sharedState) {
  if (
    !Number.isSafeInteger(sharedState.nextLifecycleEpoch) ||
    sharedState.nextLifecycleEpoch <= 0
  ) {
    throw new RangeError("provider pool lifecycle epoch 已耗尽");
  }
  const epoch = sharedState.nextLifecycleEpoch;
  sharedState.nextLifecycleEpoch += 1;
  return epoch;
}

function reconcileLifecycleEpochMap(sharedState, epochMap, desiredStates) {
  for (const [key, entry] of epochMap) {
    const desiredActive = desiredStates.get(key) === true;
    if (entry.active === desiredActive) continue;
    entry.active = desiredActive;
    entry.epoch = allocateLifecycleEpoch(sharedState);
  }
  for (const [key, desiredActive] of desiredStates) {
    if (epochMap.has(key)) continue;
    epochMap.set(key, {
      active: desiredActive === true,
      epoch: allocateLifecycleEpoch(sharedState),
    });
  }
}

function reconcileRuntimeLifecycleEpochs(sharedState, providerPool) {
  const providerStates = new Map();
  const accountStates = new Map();
  for (const provider of providerPool?.providers || []) {
    const providerActive = provider.enabled !== false;
    providerStates.set(provider.id, providerActive);
    for (const account of provider.accounts || []) {
      accountStates.set(
        `${provider.id}\u0000${account.id}`,
        providerActive && account.enabled !== false,
      );
    }
  }
  reconcileLifecycleEpochMap(
    sharedState,
    sharedState.providerLifecycleEpochs,
    providerStates,
  );
  reconcileLifecycleEpochMap(
    sharedState,
    sharedState.accountLifecycleEpochs,
    accountStates,
  );
}

function readLifecycleEpoch(epochMap, key) {
  const epoch = epochMap.get(key)?.epoch;
  if (!Number.isSafeInteger(epoch) || epoch <= 0) {
    throw new Error(`缺少 provider pool lifecycle epoch: ${key}`);
  }
  return epoch;
}

function buildProviderRuntimeIdentity(provider, lifecycleEpoch) {
  return JSON.stringify([
    "provider",
    provider.id,
    provider.base_url || "",
    provider.state_namespace || provider.id,
    lifecycleEpoch,
  ]);
}

function buildAccountRuntimeIdentity(
  providerRuntimeIdentity,
  account,
  credentialVersion,
  lifecycleEpoch,
) {
  return JSON.stringify([
    "account",
    providerRuntimeIdentity,
    account.id,
    account.state_scope_id || "",
    credentialVersion,
    lifecycleEpoch,
  ]);
}

function getRuntimeIdentityEntry(sharedState, identity, details) {
  let entry = sharedState.identities.get(identity);
  if (!entry) {
    entry = {
      identity,
      kind: details.kind,
      providerId: details.providerId,
      accountId: details.accountId || null,
      providerRuntimeIdentity: details.providerRuntimeIdentity || identity,
      configRevision: details.configRevision,
      inflight: 0,
      current: false,
    };
    sharedState.identities.set(identity, entry);
  }
  return entry;
}

function cleanupDrainedRuntimeIdentities(sharedState) {
  for (const [identity, entry] of sharedState.identities) {
    if (!entry.current && entry.inflight === 0) {
      sharedState.activeRuntime?.healthHooks?.retireIdentity?.({
        kind: entry.kind,
        providerId: entry.providerId,
        accountId: entry.accountId,
        providerRuntimeIdentity: entry.providerRuntimeIdentity,
        accountRuntimeIdentity: entry.kind === "account" ? entry.identity : null,
      });
      sharedState.identities.delete(identity);
    }
  }
}

function reconcileCurrentRuntimeIdentities(sharedState) {
  for (const entry of sharedState.identities.values()) entry.current = false;
  const activeRuntime = sharedState.activeRuntime;
  if (!activeRuntime) return;
  for (const provider of activeRuntime.providers) {
    provider.identityEntry.current = true;
    provider.identityEntry.configRevision = activeRuntime.configRevision;
    for (const account of provider.accounts) {
      account.identityEntry.current = true;
      account.identityEntry.configRevision = activeRuntime.configRevision;
    }
  }
}

function buildProviderRuntime(provider, index, sharedState, configRevision) {
  const providerRuntimeIdentity = buildProviderRuntimeIdentity(
    provider,
    readLifecycleEpoch(sharedState.providerLifecycleEpochs, provider.id),
  );
  const providerCounter = getSharedCounter(sharedState.providerCounters, provider.id);
  const providerIdentityEntry = getRuntimeIdentityEntry(sharedState, providerRuntimeIdentity, {
    kind: "provider",
    providerId: provider.id,
    configRevision,
  });
  const accounts = (provider.accounts || []).map((account, accountIndex) => {
    const credentialVersion = readCredentialVersion(sharedState, provider.id, account);
    const accountRuntimeIdentity = buildAccountRuntimeIdentity(
      providerRuntimeIdentity,
      account,
      credentialVersion,
      readLifecycleEpoch(
        sharedState.accountLifecycleEpochs,
        `${provider.id}\u0000${account.id}`,
      ),
    );
    const accountCounterKey = `${provider.id}\u0000${account.id}`;
    const accountCounter = getSharedCounter(sharedState.accountCounters, accountCounterKey);
    const accountIdentityEntry = getRuntimeIdentityEntry(sharedState, accountRuntimeIdentity, {
      kind: "account",
      providerId: provider.id,
      accountId: account.id,
      providerRuntimeIdentity,
      configRevision,
    });
    return exposeInflightCounter({
      id: account.id,
      index: accountIndex,
      config: account,
      available: true,
      availabilityReason: null,
      runtimeIdentity: accountRuntimeIdentity,
      identityEntry: accountIdentityEntry,
      credentialVersion,
    }, accountCounter);
  });
  return exposeInflightCounter({
    id: provider.id,
    index,
    config: provider,
    available: true,
    availabilityReason: null,
    accounts,
    accountById: new Map(accounts.map((account) => [account.id, account])),
    accountCursor: 0,
    runtimeIdentity: providerRuntimeIdentity,
    identityEntry: providerIdentityEntry,
  }, providerCounter);
}

/**
 * 从已经过配置校验的 provider_pool 创建无副作用的运行时计数与公平状态。
 */
export function createProviderPoolRuntime(
  providerPool,
  { configRevision = 1, sharedState: sharedStateInput = null, healthHooks = null } = {},
) {
  const sharedState = normalizeSharedState(sharedStateInput);
  reconcileRuntimeLifecycleEpochs(sharedState, providerPool);
  const providers = (providerPool?.providers || []).map(
    (provider, index) => buildProviderRuntime(provider, index, sharedState, configRevision),
  );
  const runtime = {
    config: providerPool || {},
    configRevision,
    sharedState,
    healthHooks,
    globalLimitEnabled: providerPool?.upstream_fetch_concurrency?.enabled !== false,
    globalLimit: positiveInteger(
      providerPool?.upstream_fetch_concurrency?.limit,
      DEFAULT_GLOBAL_FETCH_LIMIT,
    ),
    providers,
    providerById: new Map(providers.map((provider) => [provider.id, provider])),
    weightedCredits: new Map(),
    weightedActiveIds: new Set(),
    priorityLastGrantIndexes: new Map(),
    readyTickets: [],
    dispatchWaiters: [],
    acceptingDispatch: true,
    retirementReason: null,
    nextReadySequence: 1,
    nextLeaseId: 1,
  };
  exposeGlobalInflightCounter(runtime, sharedState);
  sharedState.activeRuntime = runtime;
  reconcileCurrentRuntimeIdentities(sharedState);
  cleanupDrainedRuntimeIdentities(sharedState);
  return runtime;
}

/** 发布健康适配器后再清理 tombstone，确保 health config 已切到同一 revision。 */
export function setProviderPoolRuntimeHealthHooks(runtime, healthHooks) {
  if (!runtime) return false;
  runtime.healthHooks = healthHooks || null;
  cleanupDrainedRuntimeIdentities(runtime.sharedState);
  return true;
}

/** 返回指定供应商的可变运行时对象，供健康状态与测试读取。 */
export function getProviderRuntime(runtime, providerId) {
  return runtime?.providerById?.get(providerId) || null;
}

/** 设置供应商的动态可用性；离开候选集时立即清除历史权重 credit。 */
export function setProviderAvailability(runtime, providerId, available, reason = null) {
  const provider = getProviderRuntime(runtime, providerId);
  if (!provider) return false;
  provider.available = Boolean(available);
  provider.availabilityReason = provider.available ? null : reason || "unavailable";
  if (!provider.available) {
    runtime.weightedCredits.delete(providerId);
    runtime.weightedActiveIds.delete(providerId);
  }
  drainProviderPoolDispatchWaiters(runtime);
  return true;
}

/** 设置账号动态可用性，不修改其在途计数。 */
export function setAccountAvailability(runtime, providerId, accountId, available, reason = null) {
  const account = getProviderRuntime(runtime, providerId)?.accountById.get(accountId);
  if (!account) return false;
  account.available = Boolean(available);
  account.availabilityReason = account.available ? null : reason || "unavailable";
  drainProviderPoolDispatchWaiters(runtime);
  return true;
}

/**
 * 根据 immutable requested model 解析单个供应商的精确路由。
 */
export function resolveProviderRoute(providerConfig, requestedModel, modelRoutingEnabled) {
  if (!modelRoutingEnabled) {
    return {
      eligible: true,
      routeId: null,
      routedModel: requestedModel,
    };
  }
  const routes = providerConfig?.model_routing?.routes || [];
  const matched = routes.find((route) => route.requested_model === requestedModel) || null;
  if (matched) {
    return {
      eligible: true,
      routeId: matched.id,
      routedModel: matched.routed_model,
    };
  }
  if (providerConfig?.model_routing?.unmapped_policy === "strict") {
    return {
      eligible: false,
      routeId: null,
      routedModel: null,
    };
  }
  return {
    eligible: true,
    routeId: null,
    routedModel: requestedModel,
  };
}

function normalizedAccountScore(candidate) {
  return (
    (candidate.account.inflight + 1) /
    positiveInteger(candidate.account.config.max_concurrency, 1)
  );
}

function chooseAccountCandidate(provider, candidates) {
  if (candidates.length === 0) return null;
  const minimumScore = Math.min(...candidates.map(normalizedAccountScore));
  const tied = candidates.filter(
    (candidate) => normalizedAccountScore(candidate) === minimumScore,
  );
  const selected = tied[provider.accountCursor % tied.length];
  return selected || null;
}

function candidateIdentity(candidate) {
  return [
    candidate.provider.runtimeIdentity,
    candidate.account.runtimeIdentity,
    candidate.routeRuntimeIdentity,
    candidate.routedModel ?? "",
  ].join("\u0000");
}

function buildRouteRuntimeIdentity(provider, routeId, routedModel) {
  return JSON.stringify([
    "route",
    provider.runtimeIdentity,
    routeId || "passthrough",
    routeId ? routedModel || "" : "",
  ]);
}

function buildCandidateHealthTarget(candidate) {
  return {
    providerId: candidate.provider.id,
    accountId: candidate.account.id,
    // passthrough 也要有稳定 route scope，避免 model/capacity 错误扩大到整个 provider。
    routeId: candidate.healthRouteKnown === false
      ? null
      : candidate.healthRouteId || "passthrough",
    providerRuntimeIdentity: candidate.provider.runtimeIdentity,
    accountRuntimeIdentity: candidate.account.runtimeIdentity,
    routeRuntimeIdentity: candidate.healthRouteRuntimeIdentity,
  };
}

function buildLeaseHealthTarget(lease) {
  return {
    providerId: lease.providerId,
    accountId: lease.accountId,
    routeId: lease.healthRouteKnown === false
      ? null
      : lease.healthRouteId || "passthrough",
    providerRuntimeIdentity: lease.providerRuntimeIdentity,
    accountRuntimeIdentity: lease.accountRuntimeIdentity,
    routeRuntimeIdentity: lease.healthRouteRuntimeIdentity,
  };
}

function normalizeHealthDecision(decision, configuredConcurrency) {
  const recoveryFactorBps = Number.isSafeInteger(decision?.recoveryFactorBps) &&
    decision.recoveryFactorBps > 0 &&
    decision.recoveryFactorBps <= 10_000
    ? decision.recoveryFactorBps
    : 10_000;
  const effectiveConcurrency = Number.isSafeInteger(decision?.effectiveConcurrency) &&
    decision.effectiveConcurrency > 0
    ? Math.min(configuredConcurrency, decision.effectiveConcurrency)
    : Math.max(1, Math.floor((configuredConcurrency * recoveryFactorBps) / 10_000));
  return {
    ...(decision || {}),
    allowed: decision?.allowed !== false,
    reason: decision?.reason || null,
    recoveryFactorBps,
    effectiveConcurrency,
  };
}

function getCandidateHealthDecision(runtime, candidate) {
  const configuredConcurrency = positiveInteger(candidate.provider.config.max_concurrency, 1);
  const target = buildCandidateHealthTarget(candidate);
  const decision = runtime.healthHooks?.getDecision
    ? runtime.healthHooks.getDecision(target, { configuredConcurrency })
    : null;
  return {
    target,
    decision: normalizeHealthDecision(decision, configuredConcurrency),
  };
}

function normalizeExcludedCandidateIds(excludedCandidateIds) {
  return excludedCandidateIds instanceof Set
    ? excludedCandidateIds
    : new Set(excludedCandidateIds || []);
}

function buildStaticDispatchCandidates(runtime, requestTask, excludedCandidateIds) {
  if (
    requestTask?.endpointKind &&
    requestTask.endpointKind !== "responses" &&
    requestTask.endpointKind !== "chat_completions"
  ) {
    return [];
  }
  const rawAffinity = requestTask?.affinity || null;
  const affinity = rawAffinity?.providerId || rawAffinity?.accountId ? rawAffinity : null;
  const modelRoutingEnabled = runtime.config?.model_routing?.enabled === true;
  const excluded = normalizeExcludedCandidateIds(excludedCandidateIds);
  const candidates = [];
  for (const provider of runtime.providers) {
    if (
      provider.config.enabled === false ||
      (affinity?.providerId && provider.id !== affinity.providerId) ||
      (
        affinity?.providerRuntimeIdentity &&
        provider.runtimeIdentity !== affinity.providerRuntimeIdentity
      )
    ) {
      continue;
    }
    const route = affinity
      ? {
          eligible: true,
          routeId: affinity.routeId || null,
          routedModel: affinity.routedModel ?? requestTask.requestedModel,
        }
      : resolveProviderRoute(
          provider.config,
          requestTask?.requestedModel ?? null,
          modelRoutingEnabled,
        );
    if (!route.eligible) continue;
    for (const account of provider.accounts) {
      if (
        account.config.enabled === false ||
        !hasConfiguredCredential(account.config) ||
        (affinity?.accountId && account.id !== affinity.accountId) ||
        (
          affinity?.accountRuntimeIdentity &&
          account.runtimeIdentity !== affinity.accountRuntimeIdentity
        )
      ) {
        continue;
      }
      const candidate = {
        provider,
        account,
        priority: Number.isSafeInteger(provider.config.priority) ? provider.config.priority : 100,
        weight: positiveInteger(provider.config.weight, 1),
        routeId: route.routeId,
        routedModel: route.routedModel,
      };
      const currentHealthRoute = affinity?.routeId
        ? (provider.config.model_routing?.routes || []).find(
            (configuredRoute) => configuredRoute.id === affinity.routeId,
          ) || null
        : null;
      candidate.routeRuntimeIdentity = buildRouteRuntimeIdentity(
        provider,
        candidate.routeId,
        candidate.routedModel,
      );
      candidate.healthRouteKnown = Boolean(
        !affinity ||
        !candidate.routeId ||
        (
          currentHealthRoute?.id === candidate.routeId &&
          currentHealthRoute?.routed_model === candidate.routedModel
        ),
      );
      candidate.healthRouteId = candidate.healthRouteKnown
        ? candidate.routeId
        : null;
      candidate.healthRouteRuntimeIdentity = candidate.healthRouteKnown
        ? candidate.routeRuntimeIdentity
        : null;
      candidate.identity = candidateIdentity(candidate);
      if (!excluded.has(candidate.identity)) candidates.push(candidate);
    }
  }
  return candidates;
}

/**
 * 冻结 Responses affinity discovery 的静态候选，并按状态域去重。
 */
export function listProviderPoolAffinityCandidates(runtime, requestTask) {
  if (!runtime?.config?.enabled || runtime.acceptingDispatch === false) {
    return Object.freeze([]);
  }
  const staticCandidates = buildStaticDispatchCandidates(
    runtime,
    { ...requestTask, affinity: null },
    new Set(),
  )
    .slice()
    .sort((left, right) =>
      left.priority - right.priority ||
      left.provider.index - right.provider.index ||
      left.account.index - right.account.index,
    );
  const candidates = [];
  if (runtime.config?.selection?.mode === "weighted_share") {
    const dispatchCandidates = buildDispatchCandidates(runtime, staticCandidates);
    const simulation = {
      weightedCredits: new Map(runtime.weightedCredits),
      weightedActiveIds: new Set(runtime.weightedActiveIds),
    };
    let remaining = dispatchCandidates.slice();
    const selectedProviders = new Set();
    while (remaining.length > 0) {
      const selection = chooseWeightedCandidate(simulation, remaining);
      commitWeightedCandidate(simulation, selection);
      const selectedCandidate = selection.candidate;
      selectedProviders.add(selectedCandidate.provider);
      candidates.push(
        selectedCandidate,
        ...staticCandidates.filter((candidate) =>
          candidate.provider === selectedCandidate.provider &&
          candidate.identity !== selectedCandidate.identity
        ),
      );
      remaining = remaining.filter(
        (candidate) => candidate.provider !== selectedCandidate.provider,
      );
    }
    // 暂不可 dispatch 的静态状态域仍参与 discovery，但不得排在真实下一 grant 之前。
    candidates.push(...staticCandidates.filter(
      (candidate) => !selectedProviders.has(candidate.provider),
    ));
  } else {
    candidates.push(...staticCandidates);
  }
  const seenScopes = new Set();
  const result = [];
  for (const candidate of candidates) {
    const stateNamespace =
      candidate.provider.config.state_namespace || candidate.provider.id;
    const providerEndpointIdentity = candidate.provider.config.base_url;
    const accountStateScopeId =
      candidate.account.config.state_scope_id || candidate.account.id;
    const scopeKey = JSON.stringify([
      stateNamespace,
      providerEndpointIdentity,
      accountStateScopeId,
      candidate.routedModel,
    ]);
    if (seenScopes.has(scopeKey)) continue;
    seenScopes.add(scopeKey);
    result.push(Object.freeze({
      providerId: candidate.provider.id,
      providerEndpointIdentity,
      providerRuntimeIdentity: candidate.provider.runtimeIdentity,
      accountId: candidate.account.id,
      accountStateScopeId,
      accountRuntimeIdentity: candidate.account.runtimeIdentity,
      routedModel: candidate.routedModel,
      routeId: candidate.routeId || null,
      stateNamespace,
      configIdentity: candidate.account.runtimeIdentity,
    }));
  }
  return Object.freeze(result);
}

function buildDispatchCandidates(runtime, staticCandidates) {
  const candidates = [];
  for (const provider of runtime.providers) {
    if (
      !provider.available ||
      provider.inflight >= positiveInteger(provider.config.max_concurrency, 1)
    ) {
      continue;
    }
    const accountCandidates = staticCandidates
      .filter((candidate) =>
        candidate.provider === provider &&
        candidate.account.available &&
        candidate.account.inflight < positiveInteger(candidate.account.config.max_concurrency, 1),
      )
      .map((candidate) => {
        const health = getCandidateHealthDecision(runtime, candidate);
        if (
          !health.decision.allowed ||
          provider.inflight >= health.decision.effectiveConcurrency
        ) {
          return null;
        }
        candidate.healthTarget = health.target;
        candidate.healthDecision = health.decision;
        candidate.effectiveProviderConcurrency = health.decision.effectiveConcurrency;
        candidate.weight =
          positiveInteger(provider.config.weight, 1) *
          health.decision.recoveryFactorBps;
        return candidate;
      })
      .filter(Boolean);
    const selected = chooseAccountCandidate(provider, accountCandidates);
    if (selected) candidates.push(selected);
  }
  return candidates;
}

/**
 * 只判断 endpoint/model/affinity/credential 等静态合同，不把容量和健康状态误判为永久无候选。
 */
export function hasStaticProviderPoolCandidate(runtime, requestTask, options = {}) {
  if (!runtime?.config?.enabled || runtime.acceptingDispatch === false) return false;
  return buildStaticDispatchCandidates(
    runtime,
    requestTask,
    options.excludedCandidateIds,
  ).length > 0;
}

function syncWeightedCandidateSet(runtime, candidates) {
  const activeIds = new Set(candidates.map((candidate) => candidate.provider.id));
  for (const providerId of runtime.weightedActiveIds) {
    if (!activeIds.has(providerId)) {
      runtime.weightedCredits.delete(providerId);
    }
  }
  for (const providerId of activeIds) {
    if (!runtime.weightedActiveIds.has(providerId)) {
      runtime.weightedCredits.set(providerId, 0);
    }
  }
  runtime.weightedActiveIds = activeIds;
}

function chooseWeightedCandidate(runtime, candidates) {
  const minimumPriority = Math.min(...candidates.map((candidate) => candidate.priority));
  const tier = candidates.filter((candidate) => candidate.priority === minimumPriority);
  syncWeightedCandidateSet(runtime, tier);
  const nextCredits = new Map();
  let selected = null;
  for (const candidate of tier) {
    const nextCredit = (runtime.weightedCredits.get(candidate.provider.id) || 0) + candidate.weight;
    nextCredits.set(candidate.provider.id, nextCredit);
    if (
      !selected ||
      nextCredit > selected.credit ||
      (nextCredit === selected.credit && candidate.provider.index < selected.candidate.provider.index)
    ) {
      selected = { candidate, credit: nextCredit };
    }
  }
  const totalWeight = tier.reduce((sum, candidate) => sum + candidate.weight, 0);
  nextCredits.set(
    selected.candidate.provider.id,
    selected.credit - totalWeight,
  );
  return { candidate: selected.candidate, nextCredits };
}

function commitWeightedCandidate(runtime, selection) {
  for (const [providerId, credit] of selection.nextCredits) {
    runtime.weightedCredits.set(providerId, credit);
  }
}

function choosePriorityCandidate(runtime, candidates) {
  syncWeightedCandidateSet(runtime, []);
  const minimumPriority = Math.min(...candidates.map((candidate) => candidate.priority));
  const tier = candidates.filter((candidate) => candidate.priority === minimumPriority);
  const normalizedScore = (candidate) =>
    (candidate.provider.inflight + 1) /
    positiveInteger(candidate.effectiveProviderConcurrency, 1);
  const minimumScore = Math.min(...tier.map(normalizedScore));
  const tied = tier
    .filter((candidate) => normalizedScore(candidate) === minimumScore)
    .sort((left, right) => left.provider.index - right.provider.index);
  const lastGrantIndex = runtime.priorityLastGrantIndexes.get(minimumPriority);
  if (Number.isSafeInteger(lastGrantIndex)) {
    return tied.find((candidate) => candidate.provider.index > lastGrantIndex) || tied[0];
  }
  return tied[0];
}

function hasGlobalCapacity(runtime) {
  return !runtime.globalLimitEnabled || runtime.globalInflight < runtime.globalLimit;
}

/**
 * 同步选择候选并原子增加 global/provider/account 三层真实 fetch 计数。
 */
export function tryAcquireCompositeLease(runtime, requestTask, options = {}) {
  if (!runtime?.config?.enabled) {
    return { lease: null, reason: "provider_pool_disabled" };
  }
  if (runtime.acceptingDispatch === false) {
    return { lease: null, reason: runtime.retirementReason || "runtime_retired" };
  }
  const excludedCandidateIds = normalizeExcludedCandidateIds(options.excludedCandidateIds);
  const staticCandidates = buildStaticDispatchCandidates(
    runtime,
    requestTask,
    excludedCandidateIds,
  );
  if (staticCandidates.length === 0) {
    return { lease: null, reason: "no_static_candidate" };
  }
  if (!hasGlobalCapacity(runtime)) {
    return { lease: null, reason: "global_capacity" };
  }
  const candidates = buildDispatchCandidates(runtime, staticCandidates);
  if (candidates.length === 0) {
    return { lease: null, reason: "temporarily_unavailable" };
  }
  const weightedSelection = runtime.config?.selection?.mode === "weighted_share"
    ? chooseWeightedCandidate(runtime, candidates)
    : null;
  const selected = weightedSelection
    ? weightedSelection.candidate
    : choosePriorityCandidate(runtime, candidates);

  // 上方到计数递增之间没有 await；任何边界失效都必须零修改返回。
  if (
    !hasGlobalCapacity(runtime) ||
    !selected.provider.available ||
    !selected.account.available ||
    selected.provider.inflight >= selected.effectiveProviderConcurrency ||
    selected.account.inflight >= positiveInteger(selected.account.config.max_concurrency, 1)
  ) {
    return { lease: null, reason: "reservation_lost" };
  }
  const configuredProviderConcurrency = positiveInteger(
    selected.provider.config.max_concurrency,
    1,
  );
  const healthReservation = normalizeHealthDecision(
    runtime.healthHooks?.reserve
      ? runtime.healthHooks.reserve(selected.healthTarget, {
          configuredConcurrency: configuredProviderConcurrency,
        })
      : selected.healthDecision,
    configuredProviderConcurrency,
  );
  if (!healthReservation.allowed) {
    return { lease: null, reason: "temporarily_unavailable" };
  }
  if (
    !hasGlobalCapacity(runtime) ||
    selected.provider.inflight >= healthReservation.effectiveConcurrency ||
    selected.account.inflight >= positiveInteger(selected.account.config.max_concurrency, 1)
  ) {
    if (healthReservation.probeToken && runtime.healthHooks?.releaseProbe) {
      runtime.healthHooks.releaseProbe(healthReservation.probeToken);
    }
    return { lease: null, reason: "reservation_lost" };
  }
  if (weightedSelection) commitWeightedCandidate(runtime, weightedSelection);
  else runtime.priorityLastGrantIndexes.set(selected.priority, selected.provider.index);
  runtime.globalInflight += 1;
  selected.provider.inflight += 1;
  selected.account.inflight += 1;
  selected.provider.identityEntry.inflight += 1;
  selected.account.identityEntry.inflight += 1;
  selected.provider.accountCursor += 1;
  const acquiredAtMs = Date.now();
  const lease = {
    id: `pool-lease-${runtime.nextLeaseId++}`,
    released: false,
    acquiredAtMs,
    releasedAtMs: null,
    providerId: selected.provider.id,
    accountId: selected.account.id,
    candidateId: selected.identity,
    routeId: selected.routeId,
    healthRouteId: selected.healthRouteId || null,
    healthRouteKnown: selected.healthRouteKnown !== false,
    routedModel: selected.routedModel,
    configRevision: runtime.configRevision,
    selectionMode: runtime.config?.selection?.mode === "weighted_share"
      ? "weighted_share"
      : "priority_overflow",
    providerConfig: selected.provider.config,
    accountConfig: selected.account.config,
    providerRuntime: selected.provider,
    accountRuntime: selected.account,
    providerRuntimeIdentity: selected.provider.runtimeIdentity,
    accountRuntimeIdentity: selected.account.runtimeIdentity,
    credentialVersion: selected.account.credentialVersion,
    providerIdentityEntry: selected.provider.identityEntry,
    accountIdentityEntry: selected.account.identityEntry,
    routeRuntimeIdentity: selected.routeRuntimeIdentity,
    healthRouteRuntimeIdentity: selected.healthRouteRuntimeIdentity,
    healthProbeToken: healthReservation.probeToken || null,
    healthContext: healthReservation.healthContext || null,
    healthHalfOpenProbe: healthReservation.halfOpenProbe === true,
    healthRecoveryFactorBps: healthReservation.recoveryFactorBps,
    healthEffectiveConcurrency: healthReservation.effectiveConcurrency,
    healthReasonBefore: healthReservation.reason,
  };
  return { lease, reason: null };
}

/** 幂等释放复合租约；重复调用返回 false，计数异常则直接抛错。 */
export function releaseCompositeLease(runtime, lease) {
  if (!lease || lease.released) return false;
  if (
    runtime.globalInflight <= 0 ||
    lease.providerRuntime?.inflight <= 0 ||
    lease.accountRuntime?.inflight <= 0 ||
    lease.providerIdentityEntry?.inflight <= 0 ||
    lease.accountIdentityEntry?.inflight <= 0
  ) {
    throw new Error(`复合租约 ${lease.id || "unknown"} 计数下溢`);
  }
  lease.released = true;
  lease.releasedAtMs = Date.now();
  runtime.globalInflight -= 1;
  lease.providerRuntime.inflight -= 1;
  lease.accountRuntime.inflight -= 1;
  lease.providerIdentityEntry.inflight -= 1;
  lease.accountIdentityEntry.inflight -= 1;
  if (lease.healthProbeToken && runtime.healthHooks?.releaseProbe) {
    runtime.healthHooks.releaseProbe(lease.healthProbeToken);
  }
  runtime.healthHooks?.retireIdentity?.({
    kind: "route",
    ...buildLeaseHealthTarget(lease),
  });
  cleanupDrainedRuntimeIdentities(runtime.sharedState);
  const activeRuntime = runtime.sharedState.activeRuntime;
  if (activeRuntime?.acceptingDispatch) {
    drainProviderPoolDispatchWaiters(activeRuntime);
  }
  return true;
}

function isTemporaryDispatchReason(reason) {
  return reason === "global_capacity" ||
    reason === "temporarily_unavailable" ||
    reason === "reservation_lost";
}

function settleDispatchWaiter(ticket, result) {
  if (!ticket || ticket.settled) return false;
  ticket.settled = true;
  ticket.signal?.removeEventListener("abort", ticket.onAbort);
  ticket.resolve(result);
  return true;
}

/**
 * 获取复合租约；只有动态容量/健康门暂不可用时才进入可取消 waiter。
 */
export function acquireCompositeLease(runtime, requestTask, options = {}) {
  const signal = options.signal || null;
  if (signal?.aborted) {
    return Promise.resolve({ lease: null, reason: "client_aborted" });
  }
  if (!runtime?.config?.enabled) {
    return Promise.resolve({ lease: null, reason: "provider_pool_disabled" });
  }
  if (runtime.acceptingDispatch === false) {
    return Promise.resolve({
      lease: null,
      reason: runtime.retirementReason || "runtime_retired",
    });
  }
  const excludedCandidateIds = new Set(options.excludedCandidateIds || []);
  if (
    buildStaticDispatchCandidates(runtime, requestTask, excludedCandidateIds).length === 0
  ) {
    return Promise.resolve({ lease: null, reason: "no_static_candidate" });
  }
  if (runtime.dispatchWaiters.length === 0) {
    const immediate = tryAcquireCompositeLease(runtime, requestTask, { excludedCandidateIds });
    if (immediate.lease || !isTemporaryDispatchReason(immediate.reason)) {
      return Promise.resolve(immediate);
    }
  }

  return new Promise((resolve) => {
    const ticket = {
      readySequence: runtime.nextReadySequence++,
      task: requestTask,
      excludedCandidateIds,
      signal,
      onAbort: null,
      resolve,
      settled: false,
    };
    ticket.onAbort = () => {
      const index = runtime.dispatchWaiters.indexOf(ticket);
      if (index >= 0) runtime.dispatchWaiters.splice(index, 1);
      settleDispatchWaiter(ticket, { lease: null, reason: "client_aborted" });
      drainProviderPoolDispatchWaiters(runtime);
    };
    signal?.addEventListener("abort", ticket.onAbort, { once: true });
    runtime.dispatchWaiters.push(ticket);
    drainProviderPoolDispatchWaiters(runtime);
  });
}

/** 从最早 waiter 扫描，允许当前不可调度的票据被后方可调度票据绕过。 */
export function drainProviderPoolDispatchWaiters(runtime) {
  const grants = [];
  if (!runtime?.acceptingDispatch) return grants;
  while (true) {
    let settledIndex = -1;
    let settledResult = null;
    for (let index = 0; index < runtime.dispatchWaiters.length; index += 1) {
      const ticket = runtime.dispatchWaiters[index];
      const result = tryAcquireCompositeLease(runtime, ticket.task, {
        excludedCandidateIds: ticket.excludedCandidateIds,
      });
      if (result.lease || !isTemporaryDispatchReason(result.reason)) {
        settledIndex = index;
        settledResult = result;
        break;
      }
    }
    if (settledIndex < 0) break;
    const [ticket] = runtime.dispatchWaiters.splice(settledIndex, 1);
    settleDispatchWaiter(ticket, settledResult);
    if (settledResult.lease) grants.push({ ticket, lease: settledResult.lease });
  }
  return grants;
}

/** 停止旧 snapshot 接受新 dispatch，并用稳定原因解开所有尚未获租约的 waiter。 */
export function retireProviderPoolRuntime(runtime, reason = "runtime_retired") {
  if (!runtime || runtime.acceptingDispatch === false) return 0;
  runtime.acceptingDispatch = false;
  runtime.retirementReason = reason;
  const waiters = runtime.dispatchWaiters.splice(0);
  for (const ticket of waiters) {
    settleDispatchWaiter(ticket, { lease: null, reason });
  }
  if (runtime.sharedState.activeRuntime === runtime) {
    runtime.sharedState.activeRuntime = null;
  }
  reconcileCurrentRuntimeIdentities(runtime.sharedState);
  cleanupDrainedRuntimeIdentities(runtime.sharedState);
  return waiters.length;
}

/**
 * 返回不含 credential、runtime identity 原文和 waiter 请求内容的公开运行时快照。
 */
export function getProviderPoolRuntimeSnapshot(runtime) {
  if (!runtime) {
    return {
      enabled: false,
      configRevision: null,
      acceptingDispatch: false,
      global: { enabled: false, limit: null, inflight: 0 },
      dispatchWaiting: 0,
      providers: [],
      draining: [],
    };
  }
  const draining = [...runtime.sharedState.identities.values()]
    .filter((entry) => !entry.current && entry.inflight > 0)
    .map((entry) => ({
      kind: entry.kind,
      providerId: entry.providerId,
      accountId: entry.accountId,
      configRevision: entry.configRevision,
      inflight: entry.inflight,
    }))
    .sort((left, right) =>
      left.configRevision - right.configRevision ||
      left.providerId.localeCompare(right.providerId) ||
      `${left.accountId || ""}`.localeCompare(`${right.accountId || ""}`),
    );
  return {
    enabled: runtime.config?.enabled === true,
    configRevision: runtime.configRevision,
    acceptingDispatch: runtime.acceptingDispatch,
    global: {
      enabled: runtime.globalLimitEnabled,
      limit: runtime.globalLimit,
      inflight: runtime.globalInflight,
    },
    dispatchWaiting: runtime.dispatchWaiters.length,
    providers: runtime.providers.map((provider) => ({
      providerId: provider.id,
      enabled: provider.config.enabled !== false,
      available: provider.available,
      availabilityReason: provider.availabilityReason,
      maxConcurrency: positiveInteger(provider.config.max_concurrency, 1),
      inflight: provider.inflight,
      accounts: provider.accounts.map((account) => ({
        accountId: account.id,
        enabled: account.config.enabled !== false,
        available: account.available,
        availabilityReason: account.availabilityReason,
        maxConcurrency: positiveInteger(account.config.max_concurrency, 1),
        inflight: account.inflight,
      })),
    })),
    draining,
  };
}

/** 将 attempt ticket 按 ready sequence 放入纯内存调度队列。 */
export function enqueueProviderPoolTicket(runtime, requestTask) {
  const ticket = {
    readySequence: runtime.nextReadySequence++,
    task: requestTask,
  };
  runtime.readyTickets.push(ticket);
  return ticket;
}

/**
 * 从最早票据扫描；仅在早票据当前不可 dispatch 时允许后项绕过。
 */
export function drainProviderPoolTickets(runtime) {
  const grants = [];
  while (hasGlobalCapacity(runtime)) {
    let grantedIndex = -1;
    let grantedLease = null;
    for (let index = 0; index < runtime.readyTickets.length; index += 1) {
      const result = tryAcquireCompositeLease(runtime, runtime.readyTickets[index].task);
      if (result.lease) {
        grantedIndex = index;
        grantedLease = result.lease;
        break;
      }
    }
    if (grantedIndex < 0) break;
    const [ticket] = runtime.readyTickets.splice(grantedIndex, 1);
    grants.push({ ticket, lease: grantedLease });
  }
  return grants;
}
