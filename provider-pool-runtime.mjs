import { isDeepStrictEqual } from "node:util";

const DEFAULT_GLOBAL_FETCH_LIMIT = 15;
const SHARED_STATE_MARKER = Symbol("provider-pool-shared-state");
const SELECTION_REVISION_MARKER = Symbol("provider-pool-selection-revision");

function positiveInteger(value, fallback = 1) {
  return Number.isSafeInteger(value) && value > 0 ? value : fallback;
}

function hasConfiguredCredential(account) {
  return typeof account?.credential?.api_key === "string" && account.credential.api_key.length > 0;
}

function readSelectionRevision(runtime) {
  return Number.isSafeInteger(runtime?.[SELECTION_REVISION_MARKER])
    ? runtime[SELECTION_REVISION_MARKER]
    : 0;
}

/** simulation 对象没有 marker，只有真实 runtime selection mutation 才递增。 */
function advanceSelectionRevision(runtime) {
  if (!Object.prototype.hasOwnProperty.call(runtime || {}, SELECTION_REVISION_MARKER)) {
    return false;
  }
  const current = readSelectionRevision(runtime);
  if (current >= Number.MAX_SAFE_INTEGER) {
    throw new RangeError("provider pool selection revision 已耗尽");
  }
  runtime[SELECTION_REVISION_MARKER] = current + 1;
  return true;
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
  {
    configRevision = 1,
    sharedState: sharedStateInput = null,
    healthHooks = null,
    previousRuntime = null,
  } = {},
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
    [SELECTION_REVISION_MARKER]: 0,
  };
  inheritRuleOnlyReloadFairnessState(runtime, previousRuntime);
  exposeGlobalInflightCounter(runtime, sharedState);
  sharedState.activeRuntime = runtime;
  reconcileCurrentRuntimeIdentities(sharedState);
  cleanupDrainedRuntimeIdentities(sharedState);
  return runtime;
}

/** 根级规则 metadata 是唯一允许在公平状态继承时变化的 Provider Pool 配置。 */
function providerPoolConfigWithoutRootModelRouting(providerPool) {
  if (!providerPool || typeof providerPool !== "object" || Array.isArray(providerPool)) {
    return providerPool;
  }
  const { model_routing: _modelRouting, ...fairnessConfig } = providerPool;
  return fairnessConfig;
}

/** 仅 rule-only replacement 继承 SWRR、priority 与账号轮转游标。 */
function inheritRuleOnlyReloadFairnessState(runtime, previousRuntime) {
  if (
    !previousRuntime ||
    !isDeepStrictEqual(
      providerPoolConfigWithoutRootModelRouting(runtime.config),
      providerPoolConfigWithoutRootModelRouting(previousRuntime.config),
    )
  ) {
    return false;
  }
  runtime.weightedCredits = new Map(previousRuntime.weightedCredits || []);
  runtime.weightedActiveIds = new Set(previousRuntime.weightedActiveIds || []);
  runtime.priorityLastGrantIndexes = new Map(
    previousRuntime.priorityLastGrantIndexes || [],
  );
  for (const provider of runtime.providers) {
    const previousProvider = previousRuntime.providerById?.get(provider.id);
    if (Number.isSafeInteger(previousProvider?.accountCursor) && previousProvider.accountCursor >= 0) {
      provider.accountCursor = previousProvider.accountCursor;
    }
  }
  return true;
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
  const nextAvailable = Boolean(available);
  let selectionChanged = provider.available !== nextAvailable;
  provider.available = nextAvailable;
  provider.availabilityReason = provider.available ? null : reason || "unavailable";
  if (!provider.available) {
    selectionChanged = runtime.weightedCredits.delete(providerId) || selectionChanged;
    selectionChanged = runtime.weightedActiveIds.delete(providerId) || selectionChanged;
  }
  if (selectionChanged) advanceSelectionRevision(runtime);
  drainProviderPoolDispatchWaiters(runtime);
  return true;
}

/** 设置账号动态可用性，不修改其在途计数。 */
export function setAccountAvailability(runtime, providerId, accountId, available, reason = null) {
  const account = getProviderRuntime(runtime, providerId)?.accountById.get(accountId);
  if (!account) return false;
  const nextAvailable = Boolean(available);
  const selectionChanged = account.available !== nextAvailable;
  account.available = nextAvailable;
  account.availabilityReason = account.available ? null : reason || "unavailable";
  if (selectionChanged) advanceSelectionRevision(runtime);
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

/**
 * 仅在全局模型路由开启时按大小写敏感的 requested_model 精确解析供应商规则。
 */
export function resolveProviderSelectionRule(modelRouting, requestedModel) {
  if (modelRouting?.enabled !== true || !Array.isArray(modelRouting.provider_rules)) {
    return null;
  }
  const matched = modelRouting.provider_rules.find(
    (rule) => rule.requested_model === requestedModel,
  );
  if (!matched) return null;
  return {
    id: matched.id,
    requestedModel: matched.requested_model,
    mode: matched.mode,
    providerIds: new Set(matched.provider_ids),
  };
}

function normalizedAccountScore(candidate) {
  return (
    (candidate.account.inflight + 1) /
    positiveInteger(candidate.account.config.max_concurrency, 1)
  );
}

function chooseAccountCandidate(provider, candidates, accountCursor = provider.accountCursor) {
  if (candidates.length === 0) return null;
  let minimumScore = Number.POSITIVE_INFINITY;
  let tiedCount = 0;
  for (const candidate of candidates) {
    const score = normalizedAccountScore(candidate);
    if (score < minimumScore) {
      minimumScore = score;
      tiedCount = 1;
    } else if (score === minimumScore) {
      tiedCount += 1;
    }
  }
  let tiedIndex = accountCursor % tiedCount;
  for (const candidate of candidates) {
    if (normalizedAccountScore(candidate) !== minimumScore) continue;
    if (tiedIndex === 0) return candidate;
    tiedIndex -= 1;
  }
  return null;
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

/** discovery constraint 保留规则事实；已存在的 binding hit 固定标记为 affinity。 */
function resolveAffinityProviderRuleMetadata(affinity, affinityOrigin) {
  if (affinityOrigin !== "discovery_constraint") {
    return {
      providerRuleId: null,
      providerRuleMode: null,
      providerRuleTier: "affinity",
    };
  }
  if (
    affinity?.providerRuleTier === "exclusive" &&
    affinity.providerRuleMode === "exclusive" &&
    typeof affinity.providerRuleId === "string"
  ) {
    return {
      providerRuleId: affinity.providerRuleId,
      providerRuleMode: "exclusive",
      providerRuleTier: "exclusive",
    };
  }
  if (
    (affinity?.providerRuleTier === "preferred" || affinity?.providerRuleTier === "fallback") &&
    affinity.providerRuleMode === "fallback" &&
    typeof affinity.providerRuleId === "string"
  ) {
    return {
      providerRuleId: affinity.providerRuleId,
      providerRuleMode: "fallback",
      providerRuleTier: affinity.providerRuleTier,
    };
  }
  if (
    affinity?.providerRuleTier === "default" &&
    affinity.providerRuleId == null &&
    affinity.providerRuleMode == null
  ) {
    return {
      providerRuleId: null,
      providerRuleMode: null,
      providerRuleTier: "default",
    };
  }
  return {
    providerRuleId: null,
    providerRuleMode: null,
    providerRuleTier: "affinity",
  };
}

/** 将单条命中规则投影成候选的稳定五值 tier metadata。 */
function buildProviderRuleMetadata(selectionRule, providerId) {
  if (!selectionRule) {
    return {
      providerRuleId: null,
      providerRuleMode: null,
      providerRuleTier: "default",
    };
  }
  return {
    providerRuleId: selectionRule.id,
    providerRuleMode: selectionRule.mode,
    providerRuleTier: selectionRule.mode === "exclusive"
      ? "exclusive"
      : selectionRule.providerIds.has(providerId)
        ? "preferred"
        : "fallback",
  };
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
  const selectionRule = affinity
    ? null
    : resolveProviderSelectionRule(
        runtime.config?.model_routing,
        requestTask?.requestedModel ?? null,
      );
  const excluded = normalizeExcludedCandidateIds(excludedCandidateIds);
  const candidates = [];
  for (const provider of runtime.providers) {
    if (
      provider.config.enabled === false ||
      (
        selectionRule?.mode === "exclusive" &&
        !selectionRule.providerIds.has(provider.id)
      ) ||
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
        ...(affinity
          ? resolveAffinityProviderRuleMetadata(affinity, requestTask?.affinityOrigin)
          : buildProviderRuleMetadata(selectionRule, provider.id)),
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
    { ...requestTask, affinity: null, affinityOrigin: null },
    new Set(),
  )
    .slice()
    .sort((left, right) =>
      left.priority - right.priority ||
      left.provider.index - right.provider.index ||
      left.account.index - right.account.index,
    );
  const affinityIndex = buildAffinityCandidateIndex(staticCandidates);
  const candidates = [];
  const dispatchCandidates = buildAffinityDispatchCandidates(
    runtime,
    affinityIndex.candidatesByProvider,
  );
  const simulation = {
    weightedCredits: new Map(runtime.weightedCredits),
    weightedActiveIds: new Set(runtime.weightedActiveIds),
    priorityLastGrantIndexes: new Map(runtime.priorityLastGrantIndexes),
    accountCursors: new Map(
      runtime.providers.map((provider) => [provider.id, provider.accountCursor]),
    ),
  };
  const selectedIdentities = new Set(
    dispatchCandidates.map((candidate) => candidate.identity),
  );
  const preferred = dispatchCandidates.filter(
    (candidate) => candidate.providerRuleTier === "preferred",
  );
  const fallback = dispatchCandidates.filter(
    (candidate) => candidate.providerRuleTier === "fallback",
  );
  const dispatchBuckets = preferred.length > 0 || fallback.length > 0
    ? [preferred, fallback]
    : [dispatchCandidates];
  const selectedScopeKeys = new Set();
  for (const bucket of dispatchBuckets) {
    const remainingScopes = bucket.filter(
      (candidate) => !selectedScopeKeys.has(
        affinityIndex.metadataByCandidate.get(candidate).scopeKey,
      ),
    );
    for (const candidate of orderAffinityDispatchCandidates(
      runtime,
      simulation,
      remainingScopes,
      affinityIndex.metadataByCandidate,
    )) {
      selectedScopeKeys.add(affinityIndex.metadataByCandidate.get(candidate).scopeKey);
      candidates.push(candidate);
    }
  }
  // 暂不可 dispatch 的静态状态域仍参与 discovery，但排在全部当前可派发 tier 之后。
  candidates.push(...staticCandidates.filter(
    (candidate) => !selectedIdentities.has(candidate.identity),
  ));
  const seenScopes = new Set();
  const result = [];
  for (const candidate of candidates) {
    const {
      stateNamespace,
      providerEndpointIdentity,
      accountStateScopeId,
      scopeKey,
    } = affinityIndex.metadataByCandidate.get(candidate);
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
      providerRuleId: candidate.providerRuleId,
      providerRuleMode: candidate.providerRuleMode,
      providerRuleTier: candidate.providerRuleTier,
      stateNamespace,
      configIdentity: candidate.account.runtimeIdentity,
    }));
  }
  return Object.freeze(result);
}

function buildAffinityCandidateIndex(candidates) {
  const metadataByCandidate = new Map();
  const candidatesByProvider = new Map();
  for (const candidate of candidates) {
    const stateNamespace = candidate.provider.config.state_namespace || candidate.provider.id;
    const providerEndpointIdentity = candidate.provider.config.base_url;
    const accountStateScopeId = candidate.account.config.state_scope_id || candidate.account.id;
    metadataByCandidate.set(candidate, {
      stateNamespace,
      providerEndpointIdentity,
      accountStateScopeId,
      scopeKey: JSON.stringify([
        stateNamespace,
        providerEndpointIdentity,
        accountStateScopeId,
        candidate.routedModel,
      ]),
    });
    const providerCandidates = candidatesByProvider.get(candidate.provider) || [];
    providerCandidates.push(candidate);
    candidatesByProvider.set(candidate.provider, providerCandidates);
  }
  return { metadataByCandidate, candidatesByProvider };
}

function normalizedProviderScore(candidate) {
  return (candidate.provider.inflight + 1) /
    positiveInteger(candidate.effectiveProviderConcurrency, 1);
}

function createAffinityAccountSelector(candidates, metadataByCandidate) {
  const groupsByScore = new Map();
  const entriesByScopeKey = new Map();
  for (const candidate of candidates) {
    const score = normalizedAccountScore(candidate);
    let group = groupsByScore.get(score);
    if (!group) {
      group = {
        score,
        candidates: [],
        active: [],
        fenwick: null,
        activeCount: 0,
      };
      groupsByScore.set(score, group);
    }
    const index = group.candidates.length;
    group.candidates.push(candidate);
    group.active.push(true);
    group.activeCount += 1;
    const scopeKey = metadataByCandidate.get(candidate).scopeKey;
    const entries = entriesByScopeKey.get(scopeKey) || [];
    entries.push({ group, index });
    entriesByScopeKey.set(scopeKey, entries);
  }
  const groups = [...groupsByScore.values()].sort((left, right) => left.score - right.score);
  for (const group of groups) {
    group.fenwick = new Array(group.candidates.length + 1).fill(0);
    for (let index = 0; index < group.candidates.length; index += 1) {
      for (
        let treeIndex = index + 1;
        treeIndex < group.fenwick.length;
        treeIndex += treeIndex & -treeIndex
      ) {
        group.fenwick[treeIndex] += 1;
      }
    }
  }
  let minimumGroupIndex = 0;
  const removeEntry = (entry) => {
    if (!entry.group.active[entry.index]) return;
    entry.group.active[entry.index] = false;
    entry.group.activeCount -= 1;
    for (
      let treeIndex = entry.index + 1;
      treeIndex < entry.group.fenwick.length;
      treeIndex += treeIndex & -treeIndex
    ) {
      entry.group.fenwick[treeIndex] -= 1;
    }
  };
  const selectActiveIndex = (group, rank) => {
    let index = 0;
    let step = 1;
    while ((step << 1) < group.fenwick.length) step <<= 1;
    for (; step > 0; step >>= 1) {
      const next = index + step;
      if (next < group.fenwick.length && group.fenwick[next] <= rank) {
        index = next;
        rank -= group.fenwick[next];
      }
    }
    return index;
  };
  return {
    removeScope(scopeKey) {
      for (const entry of entriesByScopeKey.get(scopeKey) || []) removeEntry(entry);
      entriesByScopeKey.delete(scopeKey);
      while (
        minimumGroupIndex < groups.length &&
        groups[minimumGroupIndex].activeCount === 0
      ) {
        minimumGroupIndex += 1;
      }
    },
    choose(accountCursor) {
      const group = groups[minimumGroupIndex] || null;
      if (!group || group.activeCount === 0) return null;
      const rank = accountCursor % group.activeCount;
      return group.candidates[selectActiveIndex(group, rank)] || null;
    },
  };
}

function createAffinityPrioritySelector(providerStates) {
  const groupsByPriority = new Map();
  const orderedGroups = [];
  const compareGroups = (left, right) =>
    left.priority - right.priority || left.score - right.score;
  const insertOrdered = (items, value, compare) => {
    let low = 0;
    let high = items.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (compare(items[middle], value) < 0) low = middle + 1;
      else high = middle;
    }
    items.splice(low, 0, value);
  };
  const getGroup = (proposal) => {
    let groupsByScore = groupsByPriority.get(proposal.priority);
    if (!groupsByScore) {
      groupsByScore = new Map();
      groupsByPriority.set(proposal.priority, groupsByScore);
    }
    const score = normalizedProviderScore(proposal);
    let group = groupsByScore.get(score);
    if (!group) {
      group = { priority: proposal.priority, score, providerStates: [] };
      groupsByScore.set(score, group);
      insertOrdered(orderedGroups, group, compareGroups);
    }
    return group;
  };
  const removeFromGroup = (providerState) => {
    const group = providerState.priorityGroup;
    if (!group) return;
    const index = group.providerStates.indexOf(providerState);
    if (index >= 0) group.providerStates.splice(index, 1);
    providerState.priorityGroup = null;
    if (group.providerStates.length > 0) return;
    const groupsByScore = groupsByPriority.get(group.priority);
    groupsByScore?.delete(group.score);
    if (groupsByScore?.size === 0) groupsByPriority.delete(group.priority);
    const groupIndex = orderedGroups.indexOf(group);
    if (groupIndex >= 0) orderedGroups.splice(groupIndex, 1);
  };
  const addToGroup = (providerState, group) => {
    insertOrdered(
      group.providerStates,
      providerState,
      (left, right) => left.provider.index - right.provider.index,
    );
    providerState.priorityGroup = group;
  };
  const update = (providerState, proposal) => {
    const nextGroup = proposal ? getGroup(proposal) : null;
    if (providerState.priorityGroup !== nextGroup) {
      removeFromGroup(providerState);
      if (nextGroup) addToGroup(providerState, nextGroup);
    }
    providerState.proposal = proposal;
  };
  for (const providerState of providerStates.values()) {
    update(providerState, providerState.proposal);
  }
  return {
    update,
    choose(lastGrantIndexes) {
      const minimumGroup = orderedGroups[0] || null;
      const providerGroup = minimumGroup?.providerStates || [];
      if (providerGroup.length === 0) return null;
      const lastGrantIndex = lastGrantIndexes.get(minimumGroup.priority);
      if (!Number.isSafeInteger(lastGrantIndex)) return providerGroup[0].proposal;
      let low = 0;
      let high = providerGroup.length;
      while (low < high) {
        const middle = (low + high) >>> 1;
        if (providerGroup[middle].provider.index <= lastGrantIndex) low = middle + 1;
        else high = middle;
      }
      return (providerGroup[low] || providerGroup[0]).proposal;
    },
  };
}

function orderAffinityDispatchCandidates(
  runtime,
  simulation,
  dispatchCandidates,
  metadataByCandidate,
) {
  const ordered = [];
  const providerStates = new Map();
  const providerStatesByScopeKey = new Map();
  let prioritySelector = null;
  for (const candidate of dispatchCandidates) {
    let providerState = providerStates.get(candidate.provider);
    if (!providerState) {
      providerState = { provider: candidate.provider, candidates: [], proposal: null };
      providerStates.set(candidate.provider, providerState);
    }
    providerState.candidates.push(candidate);
    const scopeKey = metadataByCandidate.get(candidate).scopeKey;
    const affectedStates = providerStatesByScopeKey.get(scopeKey) || new Set();
    affectedStates.add(providerState);
    providerStatesByScopeKey.set(scopeKey, affectedStates);
  }
  for (const providerState of providerStates.values()) {
    providerState.accountSelector = createAffinityAccountSelector(
      providerState.candidates,
      metadataByCandidate,
    );
    providerState.candidates = null;
  }
  const refreshProviderProposal = (providerState) => {
    const proposal = providerState.accountSelector.choose(
      simulation.accountCursors.get(providerState.provider.id),
    );
    if (prioritySelector) prioritySelector.update(providerState, proposal);
    else providerState.proposal = proposal;
  };
  for (const providerState of providerStates.values()) {
    refreshProviderProposal(providerState);
  }
  if (runtime.config?.selection?.mode !== "weighted_share") {
    prioritySelector = createAffinityPrioritySelector(providerStates);
  }

  while (providerStatesByScopeKey.size > 0) {
    let selectedProviderCandidate = null;
    if (runtime.config?.selection?.mode === "weighted_share") {
      const providerCandidates = runtime.providers
        .map((provider) => providerStates.get(provider)?.proposal || null)
        .filter(Boolean);
      const selection = chooseWeightedCandidate(simulation, providerCandidates);
      commitWeightedCandidate(simulation, selection);
      selectedProviderCandidate = selection.candidate;
    } else {
      selectedProviderCandidate = prioritySelector.choose(
        simulation.priorityLastGrantIndexes,
      );
      simulation.priorityLastGrantIndexes.set(
        selectedProviderCandidate.priority,
        selectedProviderCandidate.provider.index,
      );
    }

    ordered.push(selectedProviderCandidate);
    simulation.accountCursors.set(
      selectedProviderCandidate.provider.id,
      (simulation.accountCursors.get(selectedProviderCandidate.provider.id) || 0) + 1,
    );
    const selectedScopeKey = metadataByCandidate.get(selectedProviderCandidate).scopeKey;
    const affectedStates = providerStatesByScopeKey.get(selectedScopeKey) || new Set();
    providerStatesByScopeKey.delete(selectedScopeKey);
    for (const providerState of affectedStates) {
      providerState.accountSelector.removeScope(selectedScopeKey);
      refreshProviderProposal(providerState);
    }
  }
  return ordered;
}

/** 按 Provider 建立静态候选局部索引，reservation 重试不再扫描候选总表。 */
function buildStaticCandidatesByProvider(staticCandidates) {
  const candidatesByProvider = new Map();
  for (const candidate of staticCandidates) {
    const providerCandidates = candidatesByProvider.get(candidate.provider) || [];
    providerCandidates.push(candidate);
    candidatesByProvider.set(candidate.provider, providerCandidates);
  }
  return candidatesByProvider;
}

function buildProviderDispatchCandidates(
  runtime,
  provider,
  staticCandidates,
  reservationRejectedCandidateIds = null,
) {
  if (
    !provider.available ||
    provider.inflight >= positiveInteger(provider.config.max_concurrency, 1)
  ) {
    return [];
  }
  return staticCandidates
    .filter((candidate) =>
      !reservationRejectedCandidateIds?.has(candidate.identity) &&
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
}

function buildAffinityDispatchCandidates(runtime, candidatesByProvider) {
  return runtime.providers.flatMap((provider) => buildProviderDispatchCandidates(
    runtime,
    provider,
    candidatesByProvider.get(provider) || [],
  ));
}

function buildDispatchCandidates(
  runtime,
  staticCandidatesByProvider,
  reservationRejectedCandidateIds,
) {
  const candidates = [];
  for (const provider of runtime.providers) {
    const accountCandidates = buildProviderDispatchCandidates(
      runtime,
      provider,
      staticCandidatesByProvider.get(provider) || [],
      reservationRejectedCandidateIds,
    );
    const selected = chooseAccountCandidate(provider, accountCandidates);
    if (selected) candidates.push(selected);
  }
  return candidates;
}

/** fallback 规则只在没有任何可派发 preferred 候选时进入 fallback tier。 */
function selectProviderRuleDispatchTier(candidates) {
  const preferred = candidates.filter(
    (candidate) => candidate.providerRuleTier === "preferred",
  );
  if (preferred.length > 0) return preferred;
  const fallback = candidates.filter(
    (candidate) => candidate.providerRuleTier === "fallback",
  );
  return fallback.length > 0 ? fallback : candidates;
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
  if (candidates.length === 0 && runtime.weightedActiveIds.size === 0) return;
  const activeIds = new Set(candidates.map((candidate) => candidate.provider.id));
  let changed = activeIds.size !== runtime.weightedActiveIds.size;
  for (const providerId of runtime.weightedActiveIds) {
    if (!activeIds.has(providerId)) {
      changed = runtime.weightedCredits.delete(providerId) || changed;
    }
  }
  for (const providerId of activeIds) {
    if (!runtime.weightedActiveIds.has(providerId)) {
      runtime.weightedCredits.set(providerId, 0);
      changed = true;
    }
  }
  runtime.weightedActiveIds = activeIds;
  if (changed) advanceSelectionRevision(runtime);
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
  let changed = false;
  for (const [providerId, credit] of selection.nextCredits) {
    if (!runtime.weightedCredits.has(providerId) || runtime.weightedCredits.get(providerId) !== credit) {
      changed = true;
    }
    runtime.weightedCredits.set(providerId, credit);
  }
  if (changed) advanceSelectionRevision(runtime);
}

function choosePriorityCandidate(runtime, candidates) {
  syncWeightedCandidateSet(runtime, []);
  let minimumPriority = Number.POSITIVE_INFINITY;
  let minimumScore = Number.POSITIVE_INFINITY;
  for (const candidate of candidates) {
    if (candidate.priority > minimumPriority) continue;
    const score = (candidate.provider.inflight + 1) /
      positiveInteger(candidate.effectiveProviderConcurrency, 1);
    if (candidate.priority < minimumPriority) {
      minimumPriority = candidate.priority;
      minimumScore = score;
    } else if (score < minimumScore) {
      minimumScore = score;
    }
  }
  const lastGrantIndex = runtime.priorityLastGrantIndexes.get(minimumPriority);
  let first = null;
  let afterLastGrant = null;
  for (const candidate of candidates) {
    const score = (candidate.provider.inflight + 1) /
      positiveInteger(candidate.effectiveProviderConcurrency, 1);
    if (candidate.priority !== minimumPriority || score !== minimumScore) continue;
    if (!first || candidate.provider.index < first.provider.index) first = candidate;
    if (
      Number.isSafeInteger(lastGrantIndex) &&
      candidate.provider.index > lastGrantIndex &&
      (!afterLastGrant || candidate.provider.index < afterLastGrant.provider.index)
    ) {
      afterLastGrant = candidate;
    }
  }
  return afterLastGrant || first;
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
  const staticCandidatesByProvider = buildStaticCandidatesByProvider(staticCandidates);
  const reservationRejectedCandidateIds = new Set();
  const weightedFairnessRuntime = isAffinityDiscoveryRequestTask(requestTask)
    ? {
        weightedCredits: new Map(runtime.weightedCredits),
        weightedActiveIds: new Set(runtime.weightedActiveIds),
      }
    : runtime;
  while (true) {
    const candidates = selectProviderRuleDispatchTier(
      buildDispatchCandidates(
        runtime,
        staticCandidatesByProvider,
        reservationRejectedCandidateIds,
      ),
    );
    if (candidates.length === 0) {
      if (runtime.config?.selection?.mode === "weighted_share") {
        syncWeightedCandidateSet(weightedFairnessRuntime, []);
      }
      return { lease: null, reason: "temporarily_unavailable" };
    }
    const weightedSelection = runtime.config?.selection?.mode === "weighted_share"
      ? chooseWeightedCandidate(weightedFairnessRuntime, candidates)
      : null;
    const selected = weightedSelection
      ? weightedSelection.candidate
      : choosePriorityCandidate(runtime, candidates);

    // health refresh 可同步唤醒其它 waiter；候选边界失效时在本次调用内重算 tier。
    if (!hasGlobalCapacity(runtime)) {
      return { lease: null, reason: "reservation_lost" };
    }
    if (
      !selected.provider.available ||
      !selected.account.available ||
      selected.provider.inflight >= selected.effectiveProviderConcurrency ||
      selected.account.inflight >= positiveInteger(selected.account.config.max_concurrency, 1)
    ) {
      reservationRejectedCandidateIds.add(selected.identity);
      continue;
    }
    const configuredProviderConcurrency = positiveInteger(
      selected.provider.config.max_concurrency,
      1,
    );
    const selectionRevisionBeforeReserve = readSelectionRevision(runtime);
    const healthReservation = normalizeHealthDecision(
      runtime.healthHooks?.reserve
        ? runtime.healthHooks.reserve(selected.healthTarget, {
            configuredConcurrency: configuredProviderConcurrency,
          })
        : selected.healthDecision,
      configuredProviderConcurrency,
    );
    if (readSelectionRevision(runtime) !== selectionRevisionBeforeReserve) {
      if (healthReservation.probeToken && runtime.healthHooks?.releaseProbe) {
        runtime.healthHooks.releaseProbe(healthReservation.probeToken);
      }
      continue;
    }
    if (!healthReservation.allowed) {
      if (healthReservation.probeToken && runtime.healthHooks?.releaseProbe) {
        runtime.healthHooks.releaseProbe(healthReservation.probeToken);
      }
      reservationRejectedCandidateIds.add(selected.identity);
      continue;
    }
    if (
      !hasGlobalCapacity(runtime) ||
      selected.provider.inflight >= healthReservation.effectiveConcurrency ||
      selected.account.inflight >= positiveInteger(selected.account.config.max_concurrency, 1)
    ) {
      if (healthReservation.probeToken && runtime.healthHooks?.releaseProbe) {
        runtime.healthHooks.releaseProbe(healthReservation.probeToken);
      }
      if (!hasGlobalCapacity(runtime)) {
        return { lease: null, reason: "reservation_lost" };
      }
      reservationRejectedCandidateIds.add(selected.identity);
      continue;
    }
    if (weightedSelection) {
      commitWeightedCandidate(weightedFairnessRuntime, weightedSelection);
    } else {
      runtime.priorityLastGrantIndexes.set(selected.priority, selected.provider.index);
    }
    runtime.globalInflight += 1;
    selected.provider.inflight += 1;
    selected.account.inflight += 1;
    selected.provider.identityEntry.inflight += 1;
    selected.account.identityEntry.inflight += 1;
    selected.provider.accountCursor += 1;
    advanceSelectionRevision(runtime);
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
      providerRuleId: selected.providerRuleId,
      providerRuleMode: selected.providerRuleMode,
      providerRuleTier: selected.providerRuleTier,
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
  advanceSelectionRevision(runtime);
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

/** 只有 discovery 生成的 concrete affinity constraint 才允许在 waiter 重试前刷新。 */
function isAffinityDiscoveryRequestTask(requestTask) {
  return Boolean(
    requestTask?.affinity && requestTask.affinityOrigin === "discovery_constraint",
  );
}

function refreshDispatchWaiterRequestTask(runtime, ticket) {
  if (
    typeof ticket?.refreshRequestTask !== "function" ||
    !isAffinityDiscoveryRequestTask(ticket.task)
  ) {
    return ticket.task;
  }
  const refreshedTask = ticket.refreshRequestTask(ticket.task, runtime);
  if (
    refreshedTask &&
    typeof refreshedTask === "object" &&
    !Array.isArray(refreshedTask)
  ) {
    ticket.task = refreshedTask;
  }
  return ticket.task;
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
 * discovery waiter 可通过同步 refreshRequestTask(currentTask, runtime) 刷新 concrete constraint。
 */
export function acquireCompositeLease(runtime, requestTask, options = {}) {
  const signal = options.signal || null;
  const refreshRequestTask = typeof options.refreshRequestTask === "function"
    ? options.refreshRequestTask
    : null;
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
      refreshRequestTask,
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
      const requestTask = refreshDispatchWaiterRequestTask(runtime, ticket);
      const result = tryAcquireCompositeLease(runtime, requestTask, {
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
