const COOLDOWN_DEFAULTS = Object.freeze({
  enabled: true,
  default429Ms: 60_000,
  allAccounts429WindowMs: 60_000,
  capacityMs: 30_000,
  modelErrorMs: 300_000,
  retryAfterMinMs: 1_000,
  retryAfterMaxMs: 900_000,
});

const BREAKER_DEFAULTS = Object.freeze({
  enabled: true,
  transportFailureThreshold: 2,
  transportWindowMs: 30_000,
  http5xxFailureThreshold: 3,
  http5xxWindowMs: 60_000,
  openBaseMs: 30_000,
  openMaxMs: 300_000,
  recoverySuccessesPerStep: 3,
  recoveryWeightStepsBps: Object.freeze([2500, 5000, 7500, 10_000]),
});

const DEFAULT_HISTORY_LIMIT = 256;

export const PROVIDER_POOL_HEALTH_FAILURE_FAMILIES = Object.freeze({
  AUTH: "auth",
  HTTP_429: "http_429",
  MODEL_ERROR: "model_error",
  CAPACITY: "capacity",
  TRANSPORT: "transport",
  HTTP_5XX: "http_5xx",
});

function positiveInteger(value, fallback) {
  return Number.isSafeInteger(value) && value > 0 ? value : fallback;
}

function normalizeRecoverySteps(value) {
  if (
    !Array.isArray(value) ||
    value.length === 0 ||
    value.some((step) => !Number.isSafeInteger(step) || step <= 0 || step > 10_000)
  ) {
    return [...BREAKER_DEFAULTS.recoveryWeightStepsBps];
  }
  const steps = [...value];
  for (let index = 1; index < steps.length; index += 1) {
    if (steps[index] <= steps[index - 1]) {
      return [...BREAKER_DEFAULTS.recoveryWeightStepsBps];
    }
  }
  if (steps.at(-1) !== 10_000) {
    return [...BREAKER_DEFAULTS.recoveryWeightStepsBps];
  }
  return steps;
}

function unwrapProviderPool(config) {
  return config?.provider_pool && typeof config.provider_pool === "object"
    ? config.provider_pool
    : config || {};
}

function normalizeHealthConfig(config) {
  const pool = unwrapProviderPool(config);
  const cooldown = pool.cooldown || {};
  const breaker = pool.circuit_breaker || {};
  const retryAfterMinMs = positiveInteger(
    cooldown.retry_after_min_ms,
    COOLDOWN_DEFAULTS.retryAfterMinMs,
  );
  const retryAfterMaxMs = Math.max(
    retryAfterMinMs,
    positiveInteger(cooldown.retry_after_max_ms, COOLDOWN_DEFAULTS.retryAfterMaxMs),
  );
  const providerModes = new Map();
  const providerMembership = new Map();
  for (const provider of pool.providers || []) {
    if (typeof provider?.id !== "string" || provider.id.length === 0) continue;
    // opaque runtime identity 由编译快照提供；健康层不读取、保存或哈希 credential。
    const providerRuntimeIdentity = provider.runtime_identity ??
      provider.runtimeIdentity ??
      provider.id;
    if (typeof providerRuntimeIdentity !== "string" || providerRuntimeIdentity.length === 0) continue;
    providerModes.set(provider.id, {
      cooldown: provider.cooldown_mode === "disabled" ? "disabled" : "inherit",
      circuitBreaker: provider.circuit_breaker_mode === "disabled" ? "disabled" : "inherit",
    });
    const enabledAccountIdentities = new Set();
    const accountIdentities = new Map();
    for (const account of provider.accounts || []) {
      if (typeof account?.id !== "string" || account.id.length === 0) {
        continue;
      }
      const accountRuntimeIdentity = account.runtime_identity ??
        account.runtimeIdentity ??
        account.id;
      if (typeof accountRuntimeIdentity === "string" && accountRuntimeIdentity.length > 0) {
        accountIdentities.set(accountRuntimeIdentity, account.id);
        if (account.enabled !== false) enabledAccountIdentities.add(accountRuntimeIdentity);
      }
    }
    const routeIdentities = new Map();
    for (const route of provider.model_routing?.routes || []) {
      if (typeof route?.id !== "string" || route.id.length === 0) continue;
      const routeRuntimeIdentity = route.runtime_identity ?? route.runtimeIdentity ?? route.id;
      if (typeof routeRuntimeIdentity === "string" && routeRuntimeIdentity.length > 0) {
        routeIdentities.set(routeRuntimeIdentity, route.id);
      }
    }
    providerMembership.set(providerRuntimeIdentity, {
      providerId: provider.id,
      enabledAccountIdentities,
      accountIdentities,
      routeIdentities,
    });
  }
  const openBaseMs = positiveInteger(breaker.open_base_ms, BREAKER_DEFAULTS.openBaseMs);
  return {
    cooldown: {
      enabled: cooldown.enabled !== false,
      default429Ms: positiveInteger(cooldown.default_429_ms, COOLDOWN_DEFAULTS.default429Ms),
      allAccounts429WindowMs: positiveInteger(
        cooldown.all_accounts_429_window_ms,
        COOLDOWN_DEFAULTS.allAccounts429WindowMs,
      ),
      capacityMs: positiveInteger(cooldown.capacity_ms, COOLDOWN_DEFAULTS.capacityMs),
      modelErrorMs: positiveInteger(cooldown.model_error_ms, COOLDOWN_DEFAULTS.modelErrorMs),
      retryAfterMinMs,
      retryAfterMaxMs,
    },
    circuitBreaker: {
      enabled: breaker.enabled !== false,
      transportFailureThreshold: positiveInteger(
        breaker.transport_failure_threshold,
        BREAKER_DEFAULTS.transportFailureThreshold,
      ),
      transportWindowMs: positiveInteger(
        breaker.transport_window_ms,
        BREAKER_DEFAULTS.transportWindowMs,
      ),
      http5xxFailureThreshold: positiveInteger(
        breaker.http_5xx_failure_threshold,
        BREAKER_DEFAULTS.http5xxFailureThreshold,
      ),
      http5xxWindowMs: positiveInteger(
        breaker.http_5xx_window_ms,
        BREAKER_DEFAULTS.http5xxWindowMs,
      ),
      openBaseMs,
      openMaxMs: Math.max(
        openBaseMs,
        positiveInteger(breaker.open_max_ms, BREAKER_DEFAULTS.openMaxMs),
      ),
      recoverySuccessesPerStep: positiveInteger(
        breaker.recovery_successes_per_step,
        BREAKER_DEFAULTS.recoverySuccessesPerStep,
      ),
      recoveryWeightStepsBps: normalizeRecoverySteps(breaker.recovery_weight_steps_bps),
    },
    providerModes,
    providerMembership,
  };
}

function requireIdentifier(value, label) {
  if (typeof value !== "string" || value.length === 0) {
    throw new TypeError(`${label} 必须是非空字符串`);
  }
  return value;
}

function normalizeTarget(target) {
  const providerId = requireIdentifier(
    target?.providerId ?? target?.provider_id,
    "providerId",
  );
  const accountId = target?.accountId ?? target?.account_id ?? null;
  const routeId = target?.routeId ?? target?.route_id ?? null;
  const providerRuntimeIdentity = target?.providerRuntimeIdentity ??
    target?.provider_runtime_identity ??
    providerId;
  const accountRuntimeIdentity = accountId === null
    ? null
    : target?.accountRuntimeIdentity ?? target?.account_runtime_identity ?? accountId;
  const routeRuntimeIdentity = routeId === null
    ? null
    : target?.routeRuntimeIdentity ?? target?.route_runtime_identity ?? routeId;
  if (accountId !== null) requireIdentifier(accountId, "accountId");
  if (routeId !== null) requireIdentifier(routeId, "routeId");
  requireIdentifier(providerRuntimeIdentity, "providerRuntimeIdentity");
  if (accountRuntimeIdentity !== null) {
    requireIdentifier(accountRuntimeIdentity, "accountRuntimeIdentity");
  }
  if (routeRuntimeIdentity !== null) {
    requireIdentifier(routeRuntimeIdentity, "routeRuntimeIdentity");
  }
  return {
    providerId,
    accountId,
    routeId,
    providerRuntimeIdentity,
    accountRuntimeIdentity,
    routeRuntimeIdentity,
  };
}

function normalizeScope(scope) {
  const kind = scope?.kind;
  const target = normalizeTarget(scope);
  if (kind === "provider") {
    return {
      kind,
      providerId: target.providerId,
      accountId: null,
      routeId: null,
      providerRuntimeIdentity: target.providerRuntimeIdentity,
      accountRuntimeIdentity: null,
      routeRuntimeIdentity: null,
    };
  }
  if (kind === "account") {
    requireIdentifier(target.accountId, "accountId");
    return {
      kind,
      providerId: target.providerId,
      accountId: target.accountId,
      routeId: null,
      providerRuntimeIdentity: target.providerRuntimeIdentity,
      accountRuntimeIdentity: target.accountRuntimeIdentity,
      routeRuntimeIdentity: null,
    };
  }
  if (kind === "route") {
    requireIdentifier(target.routeId, "routeId");
    return {
      kind,
      providerId: target.providerId,
      accountId: null,
      routeId: target.routeId,
      providerRuntimeIdentity: target.providerRuntimeIdentity,
      accountRuntimeIdentity: null,
      routeRuntimeIdentity: target.routeRuntimeIdentity,
    };
  }
  throw new TypeError("scope.kind 必须是 provider、account 或 route");
}

function scopeKey(scope) {
  return JSON.stringify([
    scope.kind,
    scope.providerRuntimeIdentity,
    scope.accountRuntimeIdentity,
    scope.routeRuntimeIdentity,
  ]);
}

function providerScope(target) {
  return normalizeScope({ ...target, kind: "provider" });
}

function accountScope(target) {
  return normalizeScope({ ...target, kind: "account" });
}

function routeScope(target) {
  return normalizeScope({ ...target, kind: "route" });
}

function isKnownHealthTarget(runtime, target, options = {}) {
  const membership = runtime.providerMembership.get(target.providerRuntimeIdentity);
  if (!membership || membership.providerId !== target.providerId) return false;
  if (options.requireAccount) {
    const accountId = membership.accountIdentities?.get(target.accountRuntimeIdentity);
    if (accountId !== target.accountId) return false;
  }
  if (options.requireRoute) {
    const routeId = membership.routeIdentities?.get(target.routeRuntimeIdentity);
    if (routeId !== target.routeId) return false;
  }
  return true;
}

function createCounters() {
  return {
    failures: 0,
    duplicateFailures: 0,
    transitions: 0,
    manualReleases: 0,
    probesStarted: 0,
    probeSuccesses: 0,
    probeFailures: 0,
    cleanSuccesses: 0,
  };
}

function createCooldownEntry(scope) {
  return {
    feature: "cooldown",
    key: scopeKey(scope),
    scope,
    state: "ACTIVE",
    epoch: 0,
    deadlineMs: null,
    failureDurationMs: null,
    failureFamily: null,
    probeTokenId: null,
    recoveryStepIndex: null,
    recoverySuccessCount: 0,
    lastFailureAtMs: null,
    counters: createCounters(),
  };
}

function createBreakerEntry(target) {
  const scope = providerScope(target);
  return {
    feature: "circuit_breaker",
    key: scopeKey(scope),
    scope,
    state: "CLOSED",
    epoch: 0,
    deadlineMs: null,
    probeTokenId: null,
    openLevel: 0,
    recoveryStepIndex: null,
    recoverySuccessCount: 0,
    lastFailureAtMs: null,
    events: {
      transport: [],
      http_5xx: [],
    },
    counters: createCounters(),
  };
}

function readNow(runtime) {
  const value = runtime.now();
  if (!Number.isFinite(value) || value < 0) {
    throw new TypeError("注入时钟必须返回非负有限毫秒值");
  }
  return Math.trunc(value);
}

function notifyWake(runtime) {
  if (runtime.mutationDepth > 0) {
    runtime.pendingWake = true;
    return;
  }
  try {
    runtime.onWake?.();
  } catch {
    // 健康状态已经提交，观察性回调失败不得回滚状态。
  }
}

function runHealthMutation(runtime, operation) {
  runtime.mutationDepth += 1;
  try {
    return operation();
  } finally {
    runtime.mutationDepth -= 1;
    if (runtime.mutationDepth === 0 && runtime.pendingWake) {
      runtime.pendingWake = false;
      notifyWake(runtime);
    }
  }
}

function appendHistory(runtime, feature, entry, from, to, reason, atMs) {
  entry.counters.transitions += 1;
  runtime.history.push({
    atMs,
    feature,
    scope: { ...entry.scope },
    from,
    to,
    reason,
    epoch: entry.epoch,
  });
  if (runtime.history.length > runtime.historyLimit) {
    runtime.history.splice(0, runtime.history.length - runtime.historyLimit);
  }
}

function transitionEntry(runtime, feature, entry, nextState, reason, atMs) {
  const previousState = entry.state;
  entry.epoch += 1;
  entry.state = nextState;
  entry.probeTokenId = null;
  appendHistory(runtime, feature, entry, previousState, nextState, reason, atMs);
  notifyWake(runtime);
}

function cooldownEnabled(runtime, providerId) {
  return runtime.config.cooldown.enabled &&
    runtime.config.providerModes.get(providerId)?.cooldown !== "disabled";
}

function breakerEnabled(runtime, providerId) {
  return runtime.config.circuitBreaker.enabled &&
    runtime.config.providerModes.get(providerId)?.circuitBreaker !== "disabled";
}

function getCooldownEntry(runtime, scope, create = false) {
  const key = scopeKey(scope);
  let entry = runtime.cooldowns.get(key) || null;
  if (!entry && create) {
    entry = createCooldownEntry(scope);
    runtime.cooldowns.set(key, entry);
  }
  return entry;
}

function getBreakerEntry(runtime, target, create = false) {
  const key = target.providerRuntimeIdentity;
  let entry = runtime.breakers.get(key) || null;
  if (!entry && create) {
    entry = createBreakerEntry(target);
    runtime.breakers.set(key, entry);
  }
  return entry;
}

function resetCooldownEntry(runtime, entry, reason, atMs) {
  const needsReset = entry.state !== "ACTIVE" || entry.deadlineMs !== null ||
    entry.probeTokenId !== null || entry.recoveryStepIndex !== null;
  entry.deadlineMs = null;
  entry.failureDurationMs = null;
  entry.failureFamily = null;
  entry.recoveryStepIndex = null;
  entry.recoverySuccessCount = 0;
  if (needsReset) transitionEntry(runtime, "cooldown", entry, "ACTIVE", reason, atMs);
}

function resetBreakerEntry(runtime, entry, reason, atMs) {
  const needsReset = entry.state !== "CLOSED" || entry.deadlineMs !== null ||
    entry.probeTokenId !== null || entry.recoveryStepIndex !== null ||
    entry.events.transport.length > 0 || entry.events.http_5xx.length > 0;
  entry.deadlineMs = null;
  entry.openLevel = 0;
  entry.recoveryStepIndex = null;
  entry.recoverySuccessCount = 0;
  entry.events.transport = [];
  entry.events.http_5xx = [];
  if (needsReset) transitionEntry(runtime, "circuit_breaker", entry, "CLOSED", reason, atMs);
}

function markFailureOnce(runtime, feature, key, family, requestId) {
  let requestEvents = runtime.failureDedupe.get(requestId);
  if (!requestEvents) {
    requestEvents = new Set();
    runtime.failureDedupe.set(requestId, requestEvents);
  }
  const eventKey = JSON.stringify([feature, key, family]);
  if (requestEvents.has(eventKey)) return false;
  requestEvents.add(eventKey);
  return true;
}

function createHealthContext(runtime, target, entries) {
  const recoveryClaims = entries
    .filter((entry) => entry.state === "RECOVERING")
    .map((entry) => Object.freeze({
      feature: entry.feature,
      key: entry.key,
      epoch: entry.epoch,
      providerRuntimeIdentity: entry.scope.providerRuntimeIdentity,
    }));
  const context = Object.freeze({
    providerRuntimeIdentity: target.providerRuntimeIdentity,
    recoveryClaims: Object.freeze(recoveryClaims),
  });
  runtime.issuedHealthContexts.set(context, {
    providerRuntimeIdentity: target.providerRuntimeIdentity,
    recoveryClaims,
    settled: false,
  });
  return context;
}

function advanceRecoveryFromContext(runtime, target, context, atMs) {
  const issued = context ? runtime.issuedHealthContexts.get(context) : null;
  if (
    !issued ||
    issued.settled ||
    issued.providerRuntimeIdentity !== target.providerRuntimeIdentity
  ) {
    return 0;
  }
  issued.settled = true;
  const visited = new Set();
  let recoveryAdvanced = 0;
  for (const claim of issued.recoveryClaims) {
    if (
      !claim ||
      (claim.feature !== "cooldown" && claim.feature !== "circuit_breaker") ||
      claim.providerRuntimeIdentity !== target.providerRuntimeIdentity
    ) {
      continue;
    }
    const claimIdentity = `${claim.feature}:${claim.key}`;
    if (visited.has(claimIdentity)) continue;
    visited.add(claimIdentity);
    const entry = claim.feature === "cooldown"
      ? runtime.cooldowns.get(claim.key)
      : runtime.breakers.get(claim.providerRuntimeIdentity);
    if (
      !entry ||
      entry.key !== claim.key ||
      entry.epoch !== claim.epoch ||
      entry.state !== "RECOVERING"
    ) {
      continue;
    }
    if (advanceRecoveryEntry(runtime, claim.feature, entry, atMs)) {
      recoveryAdvanced += 1;
    }
  }
  return recoveryAdvanced;
}

function recoveryFactorForEntry(runtime, entry) {
  if (entry.state !== "RECOVERING" || entry.recoveryStepIndex === null) return 10_000;
  return runtime.config.circuitBreaker.recoveryWeightStepsBps[entry.recoveryStepIndex] || 10_000;
}

function enterRecovering(runtime, feature, entry, reason, atMs) {
  entry.deadlineMs = null;
  entry.recoveryStepIndex = 0;
  entry.recoverySuccessCount = 0;
  transitionEntry(runtime, feature, entry, "RECOVERING", reason, atMs);
}

function advanceRecoveryEntry(runtime, feature, entry, atMs) {
  if (entry.state !== "RECOVERING" || entry.recoveryStepIndex === null) return false;
  entry.counters.cleanSuccesses += 1;
  entry.recoverySuccessCount += 1;
  if (entry.recoverySuccessCount < runtime.config.circuitBreaker.recoverySuccessesPerStep) {
    return false;
  }
  entry.recoverySuccessCount = 0;
  const finalIndex = runtime.config.circuitBreaker.recoveryWeightStepsBps.length - 1;
  if (entry.recoveryStepIndex < finalIndex) {
    entry.recoveryStepIndex += 1;
  }
  if (entry.recoveryStepIndex >= finalIndex) {
    entry.recoveryStepIndex = null;
    if (feature === "cooldown") {
      transitionEntry(runtime, feature, entry, "ACTIVE", "recovery_complete", atMs);
    } else {
      entry.openLevel = 0;
      entry.events.transport = [];
      entry.events.http_5xx = [];
      transitionEntry(runtime, feature, entry, "CLOSED", "recovery_complete", atMs);
    }
  } else {
    appendHistory(runtime, feature, entry, "RECOVERING", "RECOVERING", "recovery_step", atMs);
    notifyWake(runtime);
  }
  return true;
}

function enterCooldown(runtime, entry, options) {
  const { family, atMs, durationMs = null, deadlineMs = null, reason, skipTransition = false } = options;
  const nextDeadline = deadlineMs ?? (durationMs === null ? null : atMs + durationMs);
  const preservesIndefiniteCooldown = entry.state === "COOLING" &&
    entry.deadlineMs === null && nextDeadline !== null;
  if (!preservesIndefiniteCooldown) {
    entry.failureFamily = family;
    entry.failureDurationMs = durationMs;
  }
  entry.lastFailureAtMs = atMs;
  if (entry.state !== "COOLING") {
    entry.deadlineMs = nextDeadline;
  } else if (entry.deadlineMs === null || nextDeadline === null) {
    entry.deadlineMs = null;
  } else {
    entry.deadlineMs = Math.max(entry.deadlineMs, nextDeadline);
  }
  entry.recoveryStepIndex = null;
  entry.recoverySuccessCount = 0;
  if (!skipTransition) {
    transitionEntry(runtime, "cooldown", entry, "COOLING", reason, atMs);
  }
}

function breakerOpenDuration(runtime, openLevel) {
  const multiplier = 2 ** Math.min(openLevel, 30);
  return Math.min(
    runtime.config.circuitBreaker.openMaxMs,
    runtime.config.circuitBreaker.openBaseMs * multiplier,
  );
}

function openBreaker(runtime, entry, atMs, reason, reopen) {
  if (reopen) entry.openLevel += 1;
  entry.deadlineMs = atMs + breakerOpenDuration(runtime, entry.openLevel);
  entry.recoveryStepIndex = null;
  entry.recoverySuccessCount = 0;
  entry.events.transport = [];
  entry.events.http_5xx = [];
  transitionEntry(runtime, "circuit_breaker", entry, "OPEN", reason, atMs);
}

function normalizeFailureFamily(value) {
  if (["auth", "http_401", "invalid_key", "account_auth"].includes(value)) return "auth";
  if (["http_429", "rate_limit"].includes(value)) return "http_429";
  if (["model_error", "model_not_found", "model_unsupported"].includes(value)) return "model_error";
  if (["capacity", "overloaded"].includes(value)) return "capacity";
  if (["transport", "transport_failure"].includes(value)) return "transport";
  if (["http_5xx", "5xx"].includes(value)) return "http_5xx";
  return null;
}

function resolveCooldownDuration(runtime, family, outcome) {
  if (family === "auth") return null;
  if (family === "http_429") {
    const configured = runtime.config.cooldown;
    const suppliedRetryAfterMs = outcome?.retryAfterMs ?? outcome?.retry_after_ms;
    return Number.isFinite(suppliedRetryAfterMs) && suppliedRetryAfterMs >= 0
      ? Math.min(
          configured.retryAfterMaxMs,
          Math.max(configured.retryAfterMinMs, Math.trunc(suppliedRetryAfterMs)),
        )
      : configured.default429Ms;
  }
  if (family === "model_error") return runtime.config.cooldown.modelErrorMs;
  if (family === "capacity") return runtime.config.cooldown.capacityMs;
  return null;
}

function cooldownFailureScope(family, target) {
  if (family === "auth" || family === "http_429") {
    return target.accountId ? accountScope(target) : null;
  }
  if (family === "model_error" || family === "capacity") {
    return target.routeId ? routeScope(target) : null;
  }
  return null;
}

function claimMatchesFailure(claim, family, target) {
  if (claim.feature === "circuit_breaker") {
    return (family === "transport" || family === "http_5xx") &&
      claim.scope.providerRuntimeIdentity === target.providerRuntimeIdentity;
  }
  if (claim.scope.kind === "provider" && family === "http_429") {
    return claim.scope.providerRuntimeIdentity === target.providerRuntimeIdentity;
  }
  const expectedScope = cooldownFailureScope(family, target);
  return Boolean(expectedScope && claim.key === scopeKey(expectedScope));
}

function settleProbeFailure(runtime, token, family, target, atMs, cooldownDurationMs) {
  const matchedKeys = new Set();
  if (!token || token.runtimeTokenNamespace !== runtime.tokenNamespace || token.released || token.settled) {
    return matchedKeys;
  }
  token.settled = true;
  for (const claim of token.claims) {
    const entry = claim.feature === "cooldown"
      ? runtime.cooldowns.get(claim.key)
      : runtime.breakers.get(claim.scope.providerRuntimeIdentity);
    if (!entry || entry.epoch !== claim.epoch || entry.probeTokenId !== token.id) continue;
    entry.probeTokenId = null;
    if (!claimMatchesFailure(claim, family, target)) continue;
    matchedKeys.add(`${claim.feature}:${claim.key}`);
    entry.counters.probeFailures += 1;
    if (claim.feature === "cooldown") {
      enterCooldown(runtime, entry, {
        family,
        atMs,
        durationMs: cooldownDurationMs,
        reason: "half_open_probe_failed",
      });
    } else {
      openBreaker(runtime, entry, atMs, "half_open_probe_failed", true);
    }
  }
  notifyWake(runtime);
  return matchedKeys;
}

function recordCooldownFailure(runtime, scope, family, requestId, options = {}) {
  if (!cooldownEnabled(runtime, scope.providerId)) {
    return { ignored: true, duplicate: false };
  }
  const atMs = options.atMs;
  const entry = getCooldownEntry(runtime, scope, true);
  const unique = markFailureOnce(runtime, "cooldown", entry.key, family, requestId);
  if (!unique) {
    entry.counters.duplicateFailures += 1;
    return { ignored: false, duplicate: true, entry };
  }
  entry.counters.failures += 1;
  const skipTransition = options.skipTransitionKeys?.has(`cooldown:${entry.key}`) === true;
  enterCooldown(runtime, entry, {
    family,
    atMs,
    durationMs: options.durationMs ?? null,
    deadlineMs: options.deadlineMs ?? null,
    reason: options.reason || family,
    skipTransition,
  });
  return { ignored: false, duplicate: false, entry };
}

function recordBreakerFailure(runtime, target, family, requestId, atMs, skipTransitionKeys) {
  if (!breakerEnabled(runtime, target.providerId)) {
    return { ignored: true, duplicate: false };
  }
  const entry = getBreakerEntry(runtime, target, true);
  const unique = markFailureOnce(runtime, "circuit_breaker", entry.key, family, requestId);
  if (!unique) {
    entry.counters.duplicateFailures += 1;
    return { ignored: false, duplicate: true, entry };
  }
  entry.counters.failures += 1;
  entry.lastFailureAtMs = atMs;
  if (skipTransitionKeys?.has(`circuit_breaker:${entry.key}`)) {
    return { ignored: false, duplicate: false, entry };
  }
  if (entry.state === "OPEN" || entry.state === "HALF_OPEN") {
    return { ignored: false, duplicate: false, entry };
  }
  if (entry.state === "RECOVERING") {
    openBreaker(runtime, entry, atMs, `${family}_during_recovery`, true);
    return { ignored: false, duplicate: false, entry };
  }

  const windowMs = family === "transport"
    ? runtime.config.circuitBreaker.transportWindowMs
    : runtime.config.circuitBreaker.http5xxWindowMs;
  const threshold = family === "transport"
    ? runtime.config.circuitBreaker.transportFailureThreshold
    : runtime.config.circuitBreaker.http5xxFailureThreshold;
  const minimumAtMs = atMs - windowMs;
  entry.events[family] = entry.events[family].filter((event) => event.atMs >= minimumAtMs);
  entry.events[family].push({ atMs });
  if (entry.events[family].length >= threshold) {
    openBreaker(runtime, entry, atMs, `${family}_threshold`, false);
  }
  return { ignored: false, duplicate: false, entry };
}

function recordRateLimitAggregation(runtime, target, requestId, deadlineMs, atMs, skipTransitionKeys) {
  if (!cooldownEnabled(runtime, target.providerId)) return null;
  const membership = runtime.providerMembership.get(target.providerRuntimeIdentity);
  const enabledAccountIdentities = membership?.enabledAccountIdentities;
  if (
    !enabledAccountIdentities ||
    enabledAccountIdentities.size === 0 ||
    !target.accountRuntimeIdentity ||
    !enabledAccountIdentities.has(target.accountRuntimeIdentity)
  ) return null;
  let providerEvents = runtime.rateLimitEvents.get(target.providerRuntimeIdentity);
  if (!providerEvents) {
    providerEvents = new Map();
    runtime.rateLimitEvents.set(target.providerRuntimeIdentity, providerEvents);
  }
  providerEvents.set(target.accountRuntimeIdentity, { atMs, deadlineMs });
  const minimumAtMs = atMs - runtime.config.cooldown.allAccounts429WindowMs;
  const events = [...enabledAccountIdentities].map(
    (accountIdentity) => providerEvents.get(accountIdentity),
  );
  if (events.some((event) => !event || event.atMs < minimumAtMs)) return null;
  const providerDeadlineMs = Math.max(...events.map((event) => event.deadlineMs));
  return recordCooldownFailure(
    runtime,
    providerScope(target),
    "all_accounts_429",
    requestId,
    {
      atMs,
      deadlineMs: providerDeadlineMs,
      durationMs: Math.max(0, providerDeadlineMs - atMs),
      reason: "all_accounts_429",
      skipTransitionKeys,
    },
  );
}

function applicableCooldownEntries(runtime, target) {
  const scopes = [providerScope(target)];
  if (target.accountId) scopes.push(accountScope(target));
  if (target.routeId) scopes.push(routeScope(target));
  return scopes
    .map((scope) => getCooldownEntry(runtime, scope, false))
    .filter(Boolean);
}

function decisionWithoutRefresh(runtime, target, configuredConcurrency = null) {
  if (!isKnownHealthTarget(runtime, target, {
    requireAccount: target.accountId !== null,
    requireRoute: target.routeId !== null,
  })) {
    const normalizedConcurrency = Number.isSafeInteger(configuredConcurrency) && configuredConcurrency > 0
      ? configuredConcurrency
      : null;
    return {
      allowed: false,
      reason: "unknown_health_target",
      blockers: [{
        feature: "health",
        scope: { ...target },
        state: "UNKNOWN",
        reason: "unknown_health_target",
      }],
      evaluatedTarget: { ...target },
      partialTarget: target.accountId === null,
      requiresProbe: false,
      halfOpenOccupied: false,
      recoveryFactorBps: 10_000,
      effectiveConcurrency: normalizedConcurrency === null
        ? null
        : Math.max(1, normalizedConcurrency),
    };
  }
  const cooldownEntries = cooldownEnabled(runtime, target.providerId)
    ? applicableCooldownEntries(runtime, target)
    : [];
  const breaker = breakerEnabled(runtime, target.providerId)
    ? getBreakerEntry(runtime, target, false)
    : null;
  const entries = [...cooldownEntries, ...(breaker ? [breaker] : [])];
  return buildDecision(runtime, target, entries, configuredConcurrency);
}

function buildDecision(runtime, target, entries, configuredConcurrency) {
  const blockers = [];
  for (const entry of entries) {
    let reason = null;
    if (entry.feature === "cooldown" && entry.state === "COOLING") {
      reason = `${entry.scope.kind}_cooldown`;
    } else if (entry.feature === "circuit_breaker" && entry.state === "OPEN") {
      reason = "circuit_open";
    } else if (entry.state === "HALF_OPEN" && entry.probeTokenId !== null) {
      reason = "half_open_probe_occupied";
    }
    if (reason) {
      blockers.push({
        feature: entry.feature,
        scope: { ...entry.scope },
        state: entry.state,
        reason,
      });
    }
  }
  const allowed = blockers.length === 0;
  const reason = blockers[0]?.reason || null;
  const recoveryFactorBps = entries.reduce(
    (factor, entry) => Math.min(factor, recoveryFactorForEntry(runtime, entry)),
    10_000,
  );
  const normalizedConcurrency = Number.isSafeInteger(configuredConcurrency) && configuredConcurrency > 0
    ? configuredConcurrency
    : null;
  return {
    allowed,
    reason,
    blockers,
    evaluatedTarget: { ...target },
    partialTarget: target.accountId === null,
    requiresProbe: allowed && entries.some((entry) => entry.state === "HALF_OPEN"),
    halfOpenOccupied: blockers.some((blocker) => blocker.reason === "half_open_probe_occupied"),
    recoveryFactorBps,
    effectiveConcurrency: normalizedConcurrency === null
      ? null
      : Math.max(1, Math.floor((normalizedConcurrency * recoveryFactorBps) / 10_000)),
  };
}

/**
 * 创建纯内存健康运行时。时钟和 scheduler wake 均可注入，模块本身不创建 timer。
 */
export function createProviderPoolHealthRuntime(providerPool, options = {}) {
  if (options.now !== undefined && typeof options.now !== "function") {
    throw new TypeError("options.now 必须是函数");
  }
  if (options.onWake !== undefined && typeof options.onWake !== "function") {
    throw new TypeError("options.onWake 必须是函数");
  }
  const config = normalizeHealthConfig(providerPool);
  return {
    config,
    now: options.now || Date.now,
    onWake: options.onWake || null,
    historyLimit: positiveInteger(options.historyLimit, DEFAULT_HISTORY_LIMIT),
    cooldowns: new Map(),
    breakers: new Map(),
    rateLimitEvents: new Map(),
    providerMembership: new Map(config.providerMembership),
    failureDedupe: new Map(),
    issuedHealthContexts: new WeakMap(),
    history: [],
    tokenNamespace: Symbol("provider-pool-health-runtime"),
    nextProbeTokenId: 1,
    mutationDepth: 0,
    pendingWake: false,
  };
}

/** 到期的 COOLING/OPEN 状态只进入 HALF_OPEN，不会被定时器直接判定为健康。 */
function refreshProviderPoolHealthInternal(runtime) {
  const atMs = readNow(runtime);
  let changed = 0;
  for (const entry of runtime.cooldowns.values()) {
    if (
      cooldownEnabled(runtime, entry.scope.providerId) &&
      entry.state === "COOLING" &&
      entry.deadlineMs !== null &&
      atMs >= entry.deadlineMs
    ) {
      entry.deadlineMs = null;
      transitionEntry(runtime, "cooldown", entry, "HALF_OPEN", "cooldown_elapsed", atMs);
      changed += 1;
    }
  }
  for (const entry of runtime.breakers.values()) {
    if (
      breakerEnabled(runtime, entry.scope.providerId) &&
      entry.state === "OPEN" &&
      entry.deadlineMs !== null &&
      atMs >= entry.deadlineMs
    ) {
      entry.deadlineMs = null;
      transitionEntry(runtime, "circuit_breaker", entry, "HALF_OPEN", "open_elapsed", atMs);
      changed += 1;
    }
  }
  return changed;
}

/** 热更新开关或 provider override；动态状态清零，但 lifetime counters/history 保留。 */
function updateProviderPoolHealthConfigInternal(runtime, providerPool) {
  const atMs = readNow(runtime);
  const nextConfig = normalizeHealthConfig(providerPool);
  runtime.config = nextConfig;
  for (const [identity, membership] of nextConfig.providerMembership) {
    const previous = runtime.providerMembership.get(identity);
    if (!previous) {
      runtime.providerMembership.set(identity, membership);
      continue;
    }
    const accountIdentities = new Map(previous.accountIdentities || []);
    for (const [accountIdentity, accountId] of membership.accountIdentities || []) {
      accountIdentities.set(accountIdentity, accountId);
    }
    const routeIdentities = new Map(previous.routeIdentities || []);
    for (const [routeIdentity, routeId] of membership.routeIdentities || []) {
      routeIdentities.set(routeIdentity, routeId);
    }
    runtime.providerMembership.set(identity, {
      ...membership,
      accountIdentities,
      routeIdentities,
    });
  }
  for (const entry of runtime.cooldowns.values()) {
    if (!cooldownEnabled(runtime, entry.scope.providerId)) {
      resetCooldownEntry(runtime, entry, "cooldown_disabled", atMs);
      runtime.rateLimitEvents.delete(entry.scope.providerRuntimeIdentity);
    }
  }
  for (const entry of runtime.breakers.values()) {
    if (!breakerEnabled(runtime, entry.scope.providerId)) {
      resetBreakerEntry(runtime, entry, "circuit_breaker_disabled", atMs);
    }
  }
  return getProviderPoolHealthSnapshotInternal(runtime);
}

/**
 * 记录已经分类的上游失败。local/client abort/generic 失败不应调用本函数，未知 family 会安全忽略。
 */
function recordProviderPoolHealthFailureInternal(runtime, outcome) {
  const target = normalizeTarget(outcome);
  const family = normalizeFailureFamily(outcome?.family);
  const probeToken = outcome?.probeToken ?? outcome?.probe_token ?? null;
  const requestId = requireIdentifier(
    outcome?.gatewayRequestId ?? outcome?.gateway_request_id,
    "gatewayRequestId",
  );
  const atMs = readNow(runtime);
  refreshProviderPoolHealthInternal(runtime);
  if (!family) {
    if (probeToken) releaseProviderPoolHealthProbeInternal(runtime, probeToken);
    return { ignored: true, duplicate: false, family: null };
  }

  const requiresAccount = family === "auth" || family === "http_429";
  const requiresRoute = family === "model_error" || family === "capacity";
  if (requiresAccount && !target.accountId) {
    throw new TypeError(`${family} failure 必须包含 accountId`);
  }
  if (requiresRoute && !target.routeId) {
    throw new TypeError(`${family} failure 必须包含 routeId`);
  }
  if (!isKnownHealthTarget(runtime, target, {
    requireAccount: requiresAccount,
    requireRoute: requiresRoute,
  })) {
    if (probeToken) releaseProviderPoolHealthProbeInternal(runtime, probeToken);
    return {
      ignored: true,
      duplicate: false,
      family,
      unknownTarget: true,
      providerCooldownActivated: false,
    };
  }

  const cooldownDurationMs = resolveCooldownDuration(runtime, family, outcome);

  const skipTransitionKeys = settleProbeFailure(
    runtime,
    probeToken,
    family,
    target,
    atMs,
    cooldownDurationMs,
  );
  let result;
  let providerCooldown = null;
  if (family === "auth") {
    if (!target.accountId) throw new TypeError("auth failure 必须包含 accountId");
    result = recordCooldownFailure(runtime, accountScope(target), family, requestId, {
      atMs,
      durationMs: cooldownDurationMs,
      reason: family,
      skipTransitionKeys,
    });
  } else if (family === "http_429") {
    if (!target.accountId) throw new TypeError("http_429 failure 必须包含 accountId");
    const durationMs = cooldownDurationMs;
    const deadlineMs = atMs + durationMs;
    result = recordCooldownFailure(runtime, accountScope(target), family, requestId, {
      atMs,
      durationMs,
      reason: family,
      skipTransitionKeys,
    });
    if (!result.ignored && !result.duplicate) {
      providerCooldown = recordRateLimitAggregation(
        runtime,
        target,
        requestId,
        deadlineMs,
        atMs,
        skipTransitionKeys,
      );
    }
  } else if (family === "model_error" || family === "capacity") {
    if (!target.routeId) throw new TypeError(`${family} failure 必须包含 routeId`);
    result = recordCooldownFailure(runtime, routeScope(target), family, requestId, {
      atMs,
      durationMs: cooldownDurationMs,
      reason: family,
      skipTransitionKeys,
    });
  } else {
    result = recordBreakerFailure(runtime, target, family, requestId, atMs, skipTransitionKeys);
  }
  return {
    ignored: result?.ignored === true,
    duplicate: result?.duplicate === true,
    family,
    providerCooldownActivated: Boolean(providerCooldown && !providerCooldown.ignored),
  };
}

/** 探针成功只提交 token 当前 epoch 的 claims；普通 clean success 必须携带 attempt health context。 */
function recordProviderPoolHealthSuccessInternal(runtime, outcome) {
  const target = normalizeTarget(outcome);
  const atMs = readNow(runtime);
  refreshProviderPoolHealthInternal(runtime);
  const token = outcome?.probeToken ?? outcome?.probe_token ?? null;
  const healthContext = outcome?.healthContext ?? outcome?.health_context ?? null;
  let appliedProbeClaims = 0;
  if (token) {
    if (
      token.runtimeTokenNamespace === runtime.tokenNamespace &&
      !token.released &&
      !token.settled
    ) {
      const matchingClaims = token.claims.filter(
        (claim) => claim.scope.providerRuntimeIdentity === target.providerRuntimeIdentity,
      );
      if (matchingClaims.length === 0) return { appliedProbeClaims, recoveryAdvanced: 0 };
      token.settled = true;
      for (const claim of matchingClaims) {
        const entry = claim.feature === "cooldown"
          ? runtime.cooldowns.get(claim.key)
          : runtime.breakers.get(claim.scope.providerRuntimeIdentity);
        if (!entry || entry.epoch !== claim.epoch || entry.probeTokenId !== token.id) continue;
        entry.probeTokenId = null;
        entry.counters.probeSuccesses += 1;
        if (claim.feature === "cooldown" && claim.scope.kind !== "provider") {
          entry.deadlineMs = null;
          entry.failureDurationMs = null;
          entry.failureFamily = null;
          entry.recoveryStepIndex = null;
          entry.recoverySuccessCount = 0;
          transitionEntry(runtime, "cooldown", entry, "ACTIVE", "half_open_probe_succeeded", atMs);
        } else {
          enterRecovering(runtime, claim.feature, entry, "half_open_probe_succeeded", atMs);
        }
        appliedProbeClaims += 1;
      }
    } else {
      return { appliedProbeClaims, recoveryAdvanced: 0 };
    }
  }
  const recoveryAdvanced = advanceRecoveryFromContext(runtime, target, healthContext, atMs);
  return { appliedProbeClaims, recoveryAdvanced };
}

/** 原子检查所有适用 scope，并签发 HALF_OPEN probe token 与当前 recovery epoch context。 */
function tryAcquireProviderPoolHealthProbeInternal(runtime, targetInput) {
  const target = normalizeTarget(targetInput);
  refreshProviderPoolHealthInternal(runtime);
  const decision = decisionWithoutRefresh(runtime, target, null);
  if (target.accountId === null) {
    return {
      ...decision,
      allowed: false,
      reason: "incomplete_health_target",
      probeToken: null,
      healthContext: null,
      halfOpenProbe: false,
    };
  }
  if (!decision.allowed) {
    return { ...decision, probeToken: null, healthContext: null, halfOpenProbe: false };
  }
  const entries = [
    ...(cooldownEnabled(runtime, target.providerId) ? applicableCooldownEntries(runtime, target) : []),
    ...(breakerEnabled(runtime, target.providerId) && runtime.breakers.has(target.providerRuntimeIdentity)
      ? [runtime.breakers.get(target.providerRuntimeIdentity)]
      : []),
  ];
  const healthContext = createHealthContext(runtime, target, entries);
  const halfOpenEntries = entries.filter((entry) => entry.state === "HALF_OPEN");
  if (halfOpenEntries.length === 0) {
    return { ...decision, probeToken: null, healthContext, halfOpenProbe: false };
  }
  if (halfOpenEntries.some((entry) => entry.probeTokenId !== null)) {
    return {
      ...decision,
      allowed: false,
      reason: "half_open_probe_occupied",
      halfOpenOccupied: true,
      probeToken: null,
      healthContext: null,
      halfOpenProbe: false,
    };
  }
  const tokenId = `health-probe-${runtime.nextProbeTokenId++}`;
  const claims = halfOpenEntries.map((entry) => ({
    feature: entry.feature,
    key: entry.key,
    scope: { ...entry.scope },
    epoch: entry.epoch,
  }));
  for (const entry of halfOpenEntries) {
    entry.probeTokenId = tokenId;
    entry.counters.probesStarted += 1;
  }
  const probeToken = {
    id: tokenId,
    runtimeTokenNamespace: runtime.tokenNamespace,
    claims,
    released: false,
    settled: false,
  };
  return { ...decision, probeToken, healthContext, halfOpenProbe: true };
}

/** 逻辑请求终态释放失败去重记录，后续同名新请求可重新计数。 */
function releaseProviderPoolHealthRequestInternal(runtime, gatewayRequestId) {
  const requestId = requireIdentifier(gatewayRequestId, "gatewayRequestId");
  return runtime.failureDedupe.delete(requestId);
}

/** draining runtime identity 引用归零后，精确回收其动态健康状态。 */
function retireProviderPoolHealthIdentityInternal(runtime, identityInput) {
  const kind = identityInput?.kind;
  if (kind !== "provider" && kind !== "account" && kind !== "route") {
    throw new TypeError("identity.kind 必须是 provider、account 或 route");
  }
  const target = normalizeTarget(identityInput);
  const membership = runtime.providerMembership.get(target.providerRuntimeIdentity);
  if (!membership || membership.providerId !== target.providerId) {
    return { changed: false, removedEntries: 0, reason: "unknown_identity" };
  }
  const currentMembership = runtime.config.providerMembership.get(target.providerRuntimeIdentity);
  let removedEntries = 0;
  if (kind === "provider") {
    if (currentMembership) {
      return { changed: false, removedEntries, reason: "identity_current" };
    }
    runtime.providerMembership.delete(target.providerRuntimeIdentity);
    runtime.rateLimitEvents.delete(target.providerRuntimeIdentity);
    if (runtime.breakers.delete(target.providerRuntimeIdentity)) removedEntries += 1;
    for (const [key, entry] of runtime.cooldowns) {
      if (entry.scope.providerRuntimeIdentity !== target.providerRuntimeIdentity) continue;
      runtime.cooldowns.delete(key);
      removedEntries += 1;
    }
  } else if (kind === "account") {
    requireIdentifier(target.accountId, "accountId");
    if (membership.accountIdentities?.get(target.accountRuntimeIdentity) !== target.accountId) {
      return { changed: false, removedEntries, reason: "unknown_identity" };
    }
    if (currentMembership?.accountIdentities?.has(target.accountRuntimeIdentity)) {
      return { changed: false, removedEntries, reason: "identity_current" };
    }
    membership.accountIdentities.delete(target.accountRuntimeIdentity);
    membership.enabledAccountIdentities.delete(target.accountRuntimeIdentity);
    const providerEvents = runtime.rateLimitEvents.get(target.providerRuntimeIdentity);
    providerEvents?.delete(target.accountRuntimeIdentity);
    if (providerEvents?.size === 0) {
      runtime.rateLimitEvents.delete(target.providerRuntimeIdentity);
    }
    for (const [key, entry] of runtime.cooldowns) {
      if (
        entry.scope.kind !== "account" ||
        entry.scope.providerRuntimeIdentity !== target.providerRuntimeIdentity ||
        entry.scope.accountRuntimeIdentity !== target.accountRuntimeIdentity
      ) {
        continue;
      }
      runtime.cooldowns.delete(key);
      removedEntries += 1;
    }
  } else if (kind === "route") {
    requireIdentifier(target.routeId, "routeId");
    if (membership.routeIdentities?.get(target.routeRuntimeIdentity) !== target.routeId) {
      return { changed: false, removedEntries, reason: "unknown_identity" };
    }
    if (currentMembership?.routeIdentities?.has(target.routeRuntimeIdentity)) {
      return { changed: false, removedEntries, reason: "identity_current" };
    }
    membership.routeIdentities.delete(target.routeRuntimeIdentity);
    for (const [key, entry] of runtime.cooldowns) {
      if (
        entry.scope.kind !== "route" ||
        entry.scope.providerRuntimeIdentity !== target.providerRuntimeIdentity ||
        entry.scope.routeRuntimeIdentity !== target.routeRuntimeIdentity
      ) {
        continue;
      }
      runtime.cooldowns.delete(key);
      removedEntries += 1;
    }
  }
  if (removedEntries > 0) notifyWake(runtime);
  return { changed: true, removedEntries, reason: "identity_retired" };
}

/** composite lease 未获取时归还探针占用，不改变 HALF_OPEN epoch。 */
function releaseProviderPoolHealthProbeInternal(runtime, token) {
  if (
    !token ||
    token.runtimeTokenNamespace !== runtime.tokenNamespace ||
    token.released ||
    token.settled
  ) {
    return false;
  }
  token.released = true;
  let released = false;
  for (const claim of token.claims) {
    const entry = claim.feature === "cooldown"
      ? runtime.cooldowns.get(claim.key)
      : runtime.breakers.get(claim.scope.providerRuntimeIdentity);
    if (!entry || entry.epoch !== claim.epoch || entry.probeTokenId !== token.id) continue;
    entry.probeTokenId = null;
    released = true;
  }
  if (released) notifyWake(runtime);
  return released;
}

/** 人工解除只能指定一个 feature 和一个精确 scope；blocked 状态幂等进入 HALF_OPEN。 */
function manualReleaseProviderPoolHealthInternal(runtime, input) {
  const feature = input?.feature;
  const scope = normalizeScope(input?.scope);
  const atMs = readNow(runtime);
  refreshProviderPoolHealthInternal(runtime);
  let entry;
  if (feature === "cooldown") {
    entry = getCooldownEntry(runtime, scope, false);
    if (!entry || entry.state !== "COOLING") {
      return { changed: false, state: entry?.state || "ACTIVE" };
    }
  } else if (feature === "circuit_breaker") {
    if (scope.kind !== "provider") {
      throw new TypeError("circuit_breaker 只支持 provider scope");
    }
    entry = getBreakerEntry(runtime, scope, false);
    if (!entry || entry.state !== "OPEN") {
      return { changed: false, state: entry?.state || "CLOSED" };
    }
  } else {
    throw new TypeError("feature 必须是 cooldown 或 circuit_breaker");
  }
  entry.deadlineMs = null;
  entry.counters.manualReleases += 1;
  transitionEntry(runtime, feature, entry, "HALF_OPEN", "manual_release", atMs);
  return { changed: true, state: "HALF_OPEN", epoch: entry.epoch };
}

/**
 * 返回调用方所给 provider/account/route scope 的 gate 结论；省略 scope 时仅用于局部诊断。
 */
function getProviderPoolHealthDecisionInternal(runtime, targetInput, options = {}) {
  const target = normalizeTarget(targetInput);
  refreshProviderPoolHealthInternal(runtime);
  return decisionWithoutRefresh(runtime, target, options.configuredConcurrency ?? null);
}

function snapshotEntry(runtime, entry, atMs) {
  return {
    scope: { ...entry.scope },
    state: entry.state,
    epoch: entry.epoch,
    deadlineMs: entry.deadlineMs,
    remainingMs: entry.deadlineMs === null ? null : Math.max(0, entry.deadlineMs - atMs),
    halfOpenOccupied: entry.state === "HALF_OPEN" && entry.probeTokenId !== null,
    recoveryFactorBps: recoveryFactorForEntry(runtime, entry),
    lastFailureAtMs: entry.lastFailureAtMs,
    counters: { ...entry.counters },
  };
}

/** 返回不含 request ID、credential 或 token 的确定性管理快照。 */
function getProviderPoolHealthSnapshotInternal(runtime) {
  refreshProviderPoolHealthInternal(runtime);
  const atMs = readNow(runtime);
  const cooldowns = [...runtime.cooldowns.values()]
    .sort((left, right) => left.key.localeCompare(right.key))
    .map((entry) => snapshotEntry(runtime, entry, atMs));
  const breakers = [...runtime.breakers.values()]
    .sort((left, right) => (
      left.scope.providerId.localeCompare(right.scope.providerId) ||
      left.scope.providerRuntimeIdentity.localeCompare(right.scope.providerRuntimeIdentity)
    ))
    .map((entry) => snapshotEntry(runtime, entry, atMs));
  const deadlines = [...cooldowns, ...breakers]
    .map((entry) => entry.deadlineMs)
    .filter((deadlineMs) => deadlineMs !== null);
  return {
    nowMs: atMs,
    cooldownEnabled: runtime.config.cooldown.enabled,
    circuitBreakerEnabled: runtime.config.circuitBreaker.enabled,
    nextDeadlineMs: deadlines.length > 0 ? Math.min(...deadlines) : null,
    cooldowns,
    breakers,
    history: runtime.history.map((entry) => ({
      ...entry,
      scope: { ...entry.scope },
    })),
  };
}

export function refreshProviderPoolHealth(runtime) {
  return runHealthMutation(runtime, () => refreshProviderPoolHealthInternal(runtime));
}

export function updateProviderPoolHealthConfig(runtime, providerPool) {
  return runHealthMutation(
    runtime,
    () => updateProviderPoolHealthConfigInternal(runtime, providerPool),
  );
}

export function recordProviderPoolHealthFailure(runtime, outcome) {
  return runHealthMutation(
    runtime,
    () => recordProviderPoolHealthFailureInternal(runtime, outcome),
  );
}

export function recordProviderPoolHealthSuccess(runtime, outcome) {
  return runHealthMutation(
    runtime,
    () => recordProviderPoolHealthSuccessInternal(runtime, outcome),
  );
}

export function tryAcquireProviderPoolHealthProbe(runtime, targetInput) {
  return runHealthMutation(
    runtime,
    () => tryAcquireProviderPoolHealthProbeInternal(runtime, targetInput),
  );
}

export function releaseProviderPoolHealthProbe(runtime, token) {
  return runHealthMutation(
    runtime,
    () => releaseProviderPoolHealthProbeInternal(runtime, token),
  );
}

/** 在逻辑请求唯一终态清理其失败去重记录；所有终态路径均应幂等调用。 */
export function releaseProviderPoolHealthRequest(runtime, gatewayRequestId) {
  return runHealthMutation(
    runtime,
    () => releaseProviderPoolHealthRequestInternal(runtime, gatewayRequestId),
  );
}

export function retireProviderPoolHealthIdentity(runtime, identityInput) {
  return runHealthMutation(
    runtime,
    () => retireProviderPoolHealthIdentityInternal(runtime, identityInput),
  );
}

export function manualReleaseProviderPoolHealth(runtime, input) {
  return runHealthMutation(
    runtime,
    () => manualReleaseProviderPoolHealthInternal(runtime, input),
  );
}

export function getProviderPoolHealthDecision(runtime, targetInput, options = {}) {
  return runHealthMutation(
    runtime,
    () => getProviderPoolHealthDecisionInternal(runtime, targetInput, options),
  );
}

export function getProviderPoolHealthSnapshot(runtime) {
  return runHealthMutation(runtime, () => getProviderPoolHealthSnapshotInternal(runtime));
}
