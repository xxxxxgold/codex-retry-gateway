export const DEFAULT_AFFINITY_MAX_ENTRIES = 50_000;
export const DEFAULT_AFFINITY_IDLE_TTL_MS = 24 * 60 * 60 * 1_000;
export const DEFAULT_AFFINITY_CLEANUP_INTERVAL_MS = 60_000;
export const DEFAULT_AFFINITY_MAX_RESPONSE_ID_LENGTH = 4_096;

const LEASE_STATES = new WeakMap();
const REQUIRED_BINDING_FIELDS = [
  "providerId",
  "providerEndpointIdentity",
  "accountId",
  "accountStateScopeId",
  "routedModel",
  "configIdentity",
];

function readPositiveSafeInteger(config, camelName, snakeName, fallback) {
  const value = Object.hasOwn(config, camelName)
    ? config[camelName]
    : Object.hasOwn(config, snakeName)
      ? config[snakeName]
      : fallback;
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError(`${camelName} \u5fc5\u987b\u662f\u6b63\u5b89\u5168\u6574\u6570`);
  }
  return value;
}

function requireBindingString(binding, fieldName) {
  const value = binding[fieldName];
  if (typeof value !== "string" || value.length === 0) {
    throw new TypeError(`binding.${fieldName} \u5fc5\u987b\u662f\u975e\u7a7a\u5b57\u7b26\u4e32`);
  }
  return value;
}

function optionalBindingString(binding, fieldName) {
  const value = binding[fieldName];
  if (value === undefined || value === null) return null;
  if (typeof value !== "string") {
    throw new TypeError(`binding.${fieldName} \u5fc5\u987b\u662f\u5b57\u7b26\u4e32\u6216 null`);
  }
  return value;
}

function normalizeBindingIdentity(binding) {
  if (!binding || typeof binding !== "object" || Array.isArray(binding)) {
    throw new TypeError("binding \u5fc5\u987b\u662f\u5bf9\u8c61");
  }
  for (const fieldName of REQUIRED_BINDING_FIELDS) {
    requireBindingString(binding, fieldName);
  }
  const identity = Object.freeze({
    providerId: binding.providerId,
    providerEndpointIdentity: binding.providerEndpointIdentity,
    accountId: binding.accountId,
    accountStateScopeId: binding.accountStateScopeId,
    routedModel: binding.routedModel,
    routeId: optionalBindingString(binding, "routeId"),
    stateNamespace: optionalBindingString(binding, "stateNamespace"),
    configIdentity: binding.configIdentity,
  });
  return {
    identity,
    identityKey: JSON.stringify([
      identity.providerId,
      identity.providerEndpointIdentity,
      identity.accountId,
      identity.accountStateScopeId,
      identity.routedModel,
      identity.routeId,
      identity.stateNamespace,
      identity.configIdentity,
    ]),
  };
}

function requireBindingGeneration(value, fieldName) {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new TypeError(`${fieldName} 必须是正安全整数`);
  }
  return value;
}

function normalizeExpectedBindingMatch(options) {
  if (!options || typeof options !== "object" || Array.isArray(options)) {
    throw new TypeError("expected match 必须是对象");
  }
  const hasExpectedBinding = Object.hasOwn(options, "expectedBinding");
  const hasExpectedGeneration = Object.hasOwn(options, "expectedGeneration");
  if (!hasExpectedBinding && !hasExpectedGeneration) {
    throw new TypeError("expectedBinding 或 expectedGeneration 至少需要一个");
  }

  let identityKey = null;
  let generation = null;
  if (hasExpectedBinding) {
    const normalizedBinding = normalizeBindingIdentity(options.expectedBinding);
    identityKey = normalizedBinding.identityKey;
    if (Object.hasOwn(options.expectedBinding, "generation")) {
      generation = requireBindingGeneration(
        options.expectedBinding.generation,
        "expectedBinding.generation",
      );
    }
  }
  if (hasExpectedGeneration) {
    const explicitGeneration = requireBindingGeneration(
      options.expectedGeneration,
      "expectedGeneration",
    );
    if (generation !== null && generation !== explicitGeneration) {
      throw new TypeError("expectedBinding.generation 与 expectedGeneration 必须一致");
    }
    generation = explicitGeneration;
  }
  return { identityKey, generation };
}

function bindingSnapshot(entry) {
  return Object.freeze({
    ...entry.identity,
    generation: entry.generation,
    boundAtMs: entry.boundAtMs,
    lastUsedAtMs: entry.lastUsedAtMs,
    expiresAtMs: entry.expiresAtMs,
    refCount: entry.refCount,
  });
}

/**
 * \u7eaf\u5185\u5b58 Responses affinity store\uff1b\u4e0d\u521b\u5efa timer\uff0c\u4e5f\u4e0d\u8bfb\u5199\u4efb\u4f55\u6587\u4ef6\u3002
 */
export class ProviderPoolAffinityStore {
  #entries = new Map();
  #now;
  #maxEntries;
  #idleTtlMs;
  #cleanupIntervalMs;
  #maxResponseIdLength;
  #nextCleanupAtMs;
  #nextGeneration = 1;
  #inUseEntries = 0;
  #activeReferences = 0;
  #metrics = {
    hits: 0,
    misses: 0,
    binds: 0,
    existingBindings: 0,
    conflicts: 0,
    evictions: 0,
    expirations: 0,
    cleanupRuns: 0,
    capacityPressureEvents: 0,
    clears: 0,
    clearedEntries: 0,
    conditionalInvalidations: 0,
    conditionalReplacements: 0,
    conditionalNoops: 0,
  };

  constructor(config = {}, { now = Date.now, maxResponseIdLength } = {}) {
    const normalizedConfig = config && typeof config === "object" && !Array.isArray(config)
      ? config
      : {};
    if (typeof now !== "function") {
      throw new TypeError("now \u5fc5\u987b\u662f\u53ef\u8c03\u7528\u65f6\u949f");
    }
    this.#now = now;
    this.#maxEntries = readPositiveSafeInteger(
      normalizedConfig,
      "maxEntries",
      "max_entries",
      DEFAULT_AFFINITY_MAX_ENTRIES,
    );
    this.#idleTtlMs = readPositiveSafeInteger(
      normalizedConfig,
      "idleTtlMs",
      "idle_ttl_ms",
      DEFAULT_AFFINITY_IDLE_TTL_MS,
    );
    this.#cleanupIntervalMs = readPositiveSafeInteger(
      normalizedConfig,
      "cleanupIntervalMs",
      "cleanup_interval_ms",
      DEFAULT_AFFINITY_CLEANUP_INTERVAL_MS,
    );
    this.#maxResponseIdLength = maxResponseIdLength === undefined
      ? DEFAULT_AFFINITY_MAX_RESPONSE_ID_LENGTH
      : readPositiveSafeInteger(
          { maxResponseIdLength },
          "maxResponseIdLength",
          "max_response_id_length",
          DEFAULT_AFFINITY_MAX_RESPONSE_ID_LENGTH,
        );
    this.#nextCleanupAtMs = this.#readNow() + this.#cleanupIntervalMs;
  }

  get size() {
    return this.#entries.size;
  }

  #readNow() {
    const value = this.#now();
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new RangeError("affinity \u65f6\u949f\u5fc5\u987b\u8fd4\u56de\u975e\u8d1f\u5b89\u5168\u6574\u6570\u6beb\u79d2");
    }
    return value;
  }

  #isValidResponseId(responseId) {
    return typeof responseId === "string" &&
      responseId.length > 0 &&
      responseId.length <= this.#maxResponseIdLength;
  }

  #requireResponseId(responseId) {
    if (!this.#isValidResponseId(responseId)) {
      throw new TypeError(
        `responseId \u5fc5\u987b\u662f 1..${this.#maxResponseIdLength} \u5b57\u7b26\u7684 opaque \u5b57\u7b26\u4e32`,
      );
    }
    return responseId;
  }

  #touch(responseId, entry, nowMs) {
    entry.lastUsedAtMs = nowMs;
    entry.expiresAtMs = nowMs + this.#idleTtlMs;
    this.#entries.delete(responseId);
    this.#entries.set(responseId, entry);
  }

  #allocateGeneration() {
    if (!Number.isSafeInteger(this.#nextGeneration) || this.#nextGeneration <= 0) {
      throw new RangeError("affinity binding generation 已耗尽");
    }
    const generation = this.#nextGeneration;
    this.#nextGeneration += 1;
    return generation;
  }

  #createEntry(normalizedBinding, nowMs, generation) {
    return {
      identity: normalizedBinding.identity,
      identityKey: normalizedBinding.identityKey,
      generation,
      boundAtMs: nowMs,
      lastUsedAtMs: nowMs,
      expiresAtMs: nowMs + this.#idleTtlMs,
      refCount: 0,
    };
  }

  #matchesExpected(entry, expected) {
    return (
      (expected.identityKey === null || entry.identityKey === expected.identityKey) &&
      (expected.generation === null || entry.generation === expected.generation)
    );
  }

  #findLiveEntry(responseId, nowMs, touch) {
    const entry = this.#entries.get(responseId);
    if (!entry) return null;
    if (nowMs >= entry.expiresAtMs && entry.refCount === 0) {
      this.#entries.delete(responseId);
      this.#metrics.expirations += 1;
      return null;
    }
    if (touch) this.#touch(responseId, entry, nowMs);
    return entry;
  }

  #peekLiveEntry(responseId, nowMs) {
    const entry = this.#entries.get(responseId);
    if (!entry) return null;
    if (nowMs >= entry.expiresAtMs && entry.refCount === 0) return null;
    return entry;
  }

  #enforceCapacity(protectedResponseIds = new Set()) {
    while (this.#entries.size > this.#maxEntries) {
      let evicted = false;
      for (const [responseId, entry] of this.#entries) {
        if (entry.refCount > 0 || protectedResponseIds.has(responseId)) continue;
        this.#entries.delete(responseId);
        this.#metrics.evictions += 1;
        evicted = true;
        break;
      }
      if (!evicted) {
        this.#metrics.capacityPressureEvents += 1;
        break;
      }
    }
  }

  #bindOne(responseId, normalizedBinding, nowMs, getGeneration = null) {
    let existing = this.#findLiveEntry(responseId, nowMs, false);
    if (existing) {
      if (existing.identityKey !== normalizedBinding.identityKey) {
        this.#metrics.conflicts += 1;
        return Object.freeze({
          ok: false,
          status: "conflict",
          binding: bindingSnapshot(existing),
        });
      }
      this.#touch(responseId, existing, nowMs);
      this.#metrics.existingBindings += 1;
      return Object.freeze({
        ok: true,
        status: "existing",
        binding: bindingSnapshot(existing),
      });
    }

    const generation = getGeneration
      ? getGeneration()
      : this.#allocateGeneration();
    existing = this.#createEntry(normalizedBinding, nowMs, generation);
    this.#entries.set(responseId, existing);
    this.#metrics.binds += 1;
    return Object.freeze({
      ok: true,
      status: "bound",
      binding: bindingSnapshot(existing),
    });
  }

  /**
   * \u67e5\u627e\u5e76 touch binding\uff1bresponse ID \u53ea\u505a\u7cbe\u786e\u5b57\u7b26\u4e32\u6bd4\u8f83\uff0c\u7edd\u4e0d\u89c4\u8303\u5316\u3002
   */
  lookup(responseId) {
    if (!this.#isValidResponseId(responseId)) {
      this.#metrics.misses += 1;
      return null;
    }
    const nowMs = this.#readNow();
    const entry = this.#findLiveEntry(responseId, nowMs, true);
    if (!entry) {
      this.#metrics.misses += 1;
      return null;
    }
    this.#metrics.hits += 1;
    return bindingSnapshot(entry);
  }

  /**
   * \u67e5\u627e\u5e76 retain binding\uff0c\u8c03\u5ea6\u7b49\u5f85\u5230\u8bf7\u6c42\u7ec8\u6001\u4e4b\u95f4\u6301\u6709\u8fd4\u56de\u7684 lease\u3002
   */
  acquire(responseId) {
    if (!this.#isValidResponseId(responseId)) {
      this.#metrics.misses += 1;
      return null;
    }
    const nowMs = this.#readNow();
    const entry = this.#findLiveEntry(responseId, nowMs, true);
    if (!entry) {
      this.#metrics.misses += 1;
      return null;
    }
    if (entry.refCount === 0) this.#inUseEntries += 1;
    entry.refCount += 1;
    this.#activeReferences += 1;
    this.#metrics.hits += 1;
    let lease;
    lease = Object.freeze({
      binding: bindingSnapshot(entry),
      release: () => this.release(lease),
    });
    LEASE_STATES.set(lease, {
      store: this,
      responseId,
      entry,
      released: false,
    });
    return lease;
  }

  /** \u5e42\u7b49\u91ca\u653e acquire() \u8fd4\u56de\u7684 binding lease\u3002 */
  release(lease) {
    const state = lease && typeof lease === "object" ? LEASE_STATES.get(lease) : null;
    if (!state || state.store !== this || state.released) return false;
    if (state.entry.refCount <= 0) {
      throw new Error("affinity binding lease \u8ba1\u6570\u4e0b\u6ea2");
    }
    state.released = true;
    state.entry.refCount -= 1;
    this.#activeReferences -= 1;
    if (state.entry.refCount === 0) this.#inUseEntries -= 1;
    if (this.#activeReferences < 0 || this.#inUseEntries < 0) {
      throw new Error("affinity binding lease 聚合计数下溢");
    }
    if (this.#entries.get(state.responseId) === state.entry) {
      this.#touch(state.responseId, state.entry, this.#readNow());
    }
    this.#enforceCapacity();
    return true;
  }

  /** \u540c\u6b65\u5efa\u7acb\u5355\u4e2a response ID binding\uff1bidentity \u51b2\u7a81\u65f6\u62d2\u7edd\u8986\u76d6\u3002 */
  bind(responseId, binding) {
    const exactResponseId = this.#requireResponseId(responseId);
    const normalizedBinding = normalizeBindingIdentity(binding);
    const result = this.#bindOne(exactResponseId, normalizedBinding, this.#readNow());
    this.#enforceCapacity(result.status === "bound" ? new Set([exactResponseId]) : new Set());
    return result;
  }

  /**
   * \u5728\u4e00\u4e2a\u65e0 await \u7684\u540c\u6b65 mutation \u4e2d\u5efa\u7acb old/new response ID binding\u3002
   */
  bindMany(responseIds, binding) {
    if (!Array.isArray(responseIds) || responseIds.length === 0) {
      throw new TypeError("responseIds \u5fc5\u987b\u662f\u975e\u7a7a\u6570\u7ec4");
    }
    const exactResponseIds = [];
    const seen = new Set();
    for (const responseId of responseIds) {
      const exactResponseId = this.#requireResponseId(responseId);
      if (seen.has(exactResponseId)) continue;
      seen.add(exactResponseId);
      exactResponseIds.push(exactResponseId);
    }
    if (exactResponseIds.length > this.#maxEntries) {
      this.#metrics.capacityPressureEvents += 1;
      return Object.freeze({
        ok: false,
        status: "capacity",
        conflictCount: 0,
        results: Object.freeze([]),
      });
    }
    const normalizedBinding = normalizeBindingIdentity(binding);
    const nowMs = this.#readNow();
    const protectedResponseIds = new Set();
    let sharedGeneration = null;
    const getSharedGeneration = () => {
      sharedGeneration ??= this.#allocateGeneration();
      return sharedGeneration;
    };
    const results = exactResponseIds.map((responseId) => {
      const result = this.#bindOne(
        responseId,
        normalizedBinding,
        nowMs,
        getSharedGeneration,
      );
      if (result.status === "bound") protectedResponseIds.add(responseId);
      return result;
    });
    this.#enforceCapacity(protectedResponseIds);
    const conflictCount = results.filter((result) => result.status === "conflict").length;
    return Object.freeze({
      ok: conflictCount === 0,
      conflictCount,
      results: Object.freeze(results),
    });
  }

  /** 先预检全部 response ID，再以全有或全无语义建立同一 binding。 */
  bindManyAtomic(responseIds, binding) {
    if (!Array.isArray(responseIds) || responseIds.length === 0) {
      throw new TypeError("responseIds 必须是非空数组");
    }
    const exactResponseIds = [];
    const seen = new Set();
    for (const responseId of responseIds) {
      const exactResponseId = this.#requireResponseId(responseId);
      if (seen.has(exactResponseId)) continue;
      seen.add(exactResponseId);
      exactResponseIds.push(exactResponseId);
    }
    if (exactResponseIds.length > this.#maxEntries) {
      this.#metrics.capacityPressureEvents += 1;
      return Object.freeze({
        ok: false,
        status: "capacity",
        conflictCount: 0,
        results: Object.freeze([]),
      });
    }

    const normalizedBinding = normalizeBindingIdentity(binding);
    const nowMs = this.#readNow();
    const actions = [];
    let conflictCount = 0;
    for (const responseId of exactResponseIds) {
      const storedEntry = this.#entries.get(responseId) || null;
      const entry = this.#peekLiveEntry(responseId, nowMs);
      if (!entry) {
        actions.push({
          responseId,
          status: "bound",
          entry: null,
          expired: storedEntry !== null,
        });
        continue;
      }
      if (entry.identityKey !== normalizedBinding.identityKey) {
        conflictCount += 1;
        continue;
      }
      actions.push({ responseId, status: "existing", entry, expired: false });
    }
    if (conflictCount > 0) {
      this.#metrics.conflicts += conflictCount;
      return Object.freeze({
        ok: false,
        status: "conflict",
        conflictCount,
        results: Object.freeze([]),
      });
    }

    let sharedGeneration = null;
    const results = [];
    for (const action of actions) {
      let entry = action.entry;
      if (action.status === "bound") {
        if (action.expired) this.#metrics.expirations += 1;
        sharedGeneration ??= this.#allocateGeneration();
        entry = this.#createEntry(normalizedBinding, nowMs, sharedGeneration);
        this.#entries.delete(action.responseId);
        this.#entries.set(action.responseId, entry);
        this.#metrics.binds += 1;
      } else {
        this.#touch(action.responseId, entry, nowMs);
        this.#metrics.existingBindings += 1;
      }
      results.push(Object.freeze({
        ok: true,
        status: action.status,
        binding: bindingSnapshot(entry),
      }));
    }
    this.#enforceCapacity(new Set(exactResponseIds));
    return Object.freeze({
      ok: true,
      status: "committed",
      conflictCount: 0,
      results: Object.freeze(results),
    });
  }

  /**
   * 仅当当前 entry 仍匹配预期 identity/generation 时失效；不匹配时严格 no-op。
   */
  compareAndInvalidate(responseId, options) {
    const exactResponseId = this.#requireResponseId(responseId);
    const expected = normalizeExpectedBindingMatch(options);
    const entry = this.#peekLiveEntry(exactResponseId, this.#readNow());
    if (!entry) {
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "missing" });
    }
    if (!this.#matchesExpected(entry, expected)) {
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "mismatch" });
    }
    this.#entries.delete(exactResponseId);
    this.#metrics.conditionalInvalidations += 1;
    return Object.freeze({ ok: true, status: "invalidated" });
  }

  /**
   * 对 old/new response ID 先完整预检，再在一个无 await mutation 中条件替换。
   */
  compareAndReplaceMany(responseIds, binding, options) {
    if (!Array.isArray(responseIds) || responseIds.length === 0) {
      throw new TypeError("responseIds 必须是非空数组");
    }
    if (!options || typeof options !== "object" || Array.isArray(options)) {
      throw new TypeError("compareAndReplaceMany options 必须是对象");
    }
    const expectedResponseId = this.#requireResponseId(options.expectedResponseId);
    const exactResponseIds = [];
    const seen = new Set();
    for (const responseId of responseIds) {
      const exactResponseId = this.#requireResponseId(responseId);
      if (seen.has(exactResponseId)) continue;
      seen.add(exactResponseId);
      exactResponseIds.push(exactResponseId);
    }
    if (!seen.has(expectedResponseId)) {
      throw new TypeError("responseIds 必须包含 expectedResponseId");
    }

    const expected = normalizeExpectedBindingMatch(options);
    const normalizedBinding = normalizeBindingIdentity(binding);
    const nowMs = this.#readNow();
    const expectedEntry = this.#peekLiveEntry(expectedResponseId, nowMs);
    if (!expectedEntry) {
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "missing", conflictCount: 0 });
    }
    if (!this.#matchesExpected(expectedEntry, expected)) {
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "mismatch", conflictCount: 0 });
    }
    if (exactResponseIds.length > this.#maxEntries) {
      this.#metrics.capacityPressureEvents += 1;
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "capacity", conflictCount: 0 });
    }

    const actions = [];
    let conflictCount = 0;
    for (const responseId of exactResponseIds) {
      if (responseId === expectedResponseId) {
        actions.push({ responseId, status: "replaced", entry: expectedEntry });
        continue;
      }
      const storedEntry = this.#entries.get(responseId) || null;
      const entry = this.#peekLiveEntry(responseId, nowMs);
      if (!entry) {
        actions.push({
          responseId,
          status: "bound",
          entry: null,
          expired: storedEntry !== null,
        });
        continue;
      }
      if (entry.identityKey !== normalizedBinding.identityKey) {
        conflictCount += 1;
        continue;
      }
      actions.push({ responseId, status: "existing", entry, expired: false });
    }
    if (conflictCount > 0) {
      this.#metrics.conflicts += conflictCount;
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "conflict", conflictCount });
    }

    const generation = this.#allocateGeneration();
    const protectedResponseIds = new Set(exactResponseIds);
    const results = [];
    for (const action of actions) {
      let entry = action.entry;
      if (action.status === "replaced" || action.status === "bound") {
        if (action.expired) this.#metrics.expirations += 1;
        entry = this.#createEntry(normalizedBinding, nowMs, generation);
        this.#entries.delete(action.responseId);
        this.#entries.set(action.responseId, entry);
        this.#metrics.binds += 1;
      } else {
        this.#touch(action.responseId, entry, nowMs);
        this.#metrics.existingBindings += 1;
      }
      results.push(Object.freeze({
        ok: true,
        status: action.status,
        binding: bindingSnapshot(entry),
      }));
    }
    this.#metrics.conditionalReplacements += 1;
    this.#enforceCapacity(protectedResponseIds);
    return Object.freeze({
      ok: true,
      status: "replaced",
      conflictCount: 0,
      results: Object.freeze(results),
    });
  }

  /**
   * 仅在 old ID 仍匹配预期 generation 时绑定 successor；old entry 本身不换代。
   */
  compareAndBindMany(responseIds, binding, options) {
    if (!Array.isArray(responseIds) || responseIds.length === 0) {
      throw new TypeError("responseIds 必须是非空数组");
    }
    if (!options || typeof options !== "object" || Array.isArray(options)) {
      throw new TypeError("compareAndBindMany options 必须是对象");
    }
    const expectedResponseId = this.#requireResponseId(options.expectedResponseId);
    const exactResponseIds = [];
    const seen = new Set();
    for (const responseId of responseIds) {
      const exactResponseId = this.#requireResponseId(responseId);
      if (seen.has(exactResponseId)) continue;
      seen.add(exactResponseId);
      exactResponseIds.push(exactResponseId);
    }
    if (!seen.has(expectedResponseId)) {
      throw new TypeError("responseIds 必须包含 expectedResponseId");
    }

    const expected = normalizeExpectedBindingMatch(options);
    const normalizedBinding = normalizeBindingIdentity(binding);
    const nowMs = this.#readNow();
    const expectedEntry = this.#peekLiveEntry(expectedResponseId, nowMs);
    if (!expectedEntry) {
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "missing", conflictCount: 0 });
    }
    if (
      !this.#matchesExpected(expectedEntry, expected) ||
      expectedEntry.identityKey !== normalizedBinding.identityKey
    ) {
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "mismatch", conflictCount: 0 });
    }
    if (exactResponseIds.length > this.#maxEntries) {
      this.#metrics.capacityPressureEvents += 1;
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "capacity", conflictCount: 0 });
    }

    const actions = [];
    let conflictCount = 0;
    for (const responseId of exactResponseIds) {
      if (responseId === expectedResponseId) {
        actions.push({ responseId, status: "existing", entry: expectedEntry, expired: false });
        continue;
      }
      const storedEntry = this.#entries.get(responseId) || null;
      const entry = this.#peekLiveEntry(responseId, nowMs);
      if (!entry) {
        actions.push({
          responseId,
          status: "bound",
          entry: null,
          expired: storedEntry !== null,
        });
        continue;
      }
      if (entry.identityKey !== normalizedBinding.identityKey) {
        conflictCount += 1;
        continue;
      }
      actions.push({ responseId, status: "existing", entry, expired: false });
    }
    if (conflictCount > 0) {
      this.#metrics.conflicts += conflictCount;
      this.#metrics.conditionalNoops += 1;
      return Object.freeze({ ok: false, status: "conflict", conflictCount });
    }

    let successorGeneration = null;
    const protectedResponseIds = new Set(exactResponseIds);
    const results = [];
    for (const action of actions) {
      let entry = action.entry;
      if (action.status === "bound") {
        if (successorGeneration === null) successorGeneration = this.#allocateGeneration();
        if (action.expired) this.#metrics.expirations += 1;
        entry = this.#createEntry(normalizedBinding, nowMs, successorGeneration);
        this.#entries.delete(action.responseId);
        this.#entries.set(action.responseId, entry);
        this.#metrics.binds += 1;
      } else {
        this.#touch(action.responseId, entry, nowMs);
        this.#metrics.existingBindings += 1;
      }
      results.push(Object.freeze({
        ok: true,
        status: action.status,
        binding: bindingSnapshot(entry),
      }));
    }
    this.#enforceCapacity(protectedResponseIds);
    return Object.freeze({
      ok: true,
      status: successorGeneration === null ? "existing" : "bound",
      conflictCount: 0,
      results: Object.freeze(results),
    });
  }

  /** 立即扫描并清理已过期、未被 retain 的 binding。 */
  cleanupExpired() {
    const nowMs = this.#readNow();
    let removed = 0;
    let skippedInUse = 0;
    for (const [responseId, entry] of this.#entries) {
      if (nowMs < entry.expiresAtMs) continue;
      if (entry.refCount > 0) {
        skippedInUse += 1;
        continue;
      }
      this.#entries.delete(responseId);
      this.#metrics.expirations += 1;
      removed += 1;
    }
    this.#metrics.cleanupRuns += 1;
    this.#nextCleanupAtMs = nowMs + this.#cleanupIntervalMs;
    this.#enforceCapacity();
    return Object.freeze({ removed, skippedInUse });
  }

  /** \u4f9b\u5916\u90e8 60s cadence \u8c03\u7528\uff1b\u672a\u5230 deadline \u65f6\u4e0d\u626b\u63cf Map\u3002 */
  cleanupIfDue() {
    if (this.#readNow() < this.#nextCleanupAtMs) {
      return Object.freeze({ ran: false, removed: 0, skippedInUse: 0 });
    }
    const result = this.cleanupExpired();
    return Object.freeze({ ran: true, ...result });
  }

  /** \u6e05\u7a7a\u5168\u90e8 affinity entry\uff1b\u5df2\u53d1\u653e lease \u4ecd\u53ef\u5e42\u7b49 release\u3002 */
  clear() {
    const removed = this.#entries.size;
    this.#entries.clear();
    this.#metrics.clears += 1;
    this.#metrics.clearedEntries += removed;
    this.#nextCleanupAtMs = this.#readNow() + this.#cleanupIntervalMs;
    return Object.freeze({ removed });
  }

  /** 热更新容量与时间合同，同时保留当前进程内 binding。 */
  updateConfig(config = {}) {
    const normalizedConfig = config && typeof config === "object" && !Array.isArray(config)
      ? config
      : {};
    const maxEntries = readPositiveSafeInteger(
      normalizedConfig,
      "maxEntries",
      "max_entries",
      DEFAULT_AFFINITY_MAX_ENTRIES,
    );
    const idleTtlMs = readPositiveSafeInteger(
      normalizedConfig,
      "idleTtlMs",
      "idle_ttl_ms",
      DEFAULT_AFFINITY_IDLE_TTL_MS,
    );
    const cleanupIntervalMs = readPositiveSafeInteger(
      normalizedConfig,
      "cleanupIntervalMs",
      "cleanup_interval_ms",
      DEFAULT_AFFINITY_CLEANUP_INTERVAL_MS,
    );
    const nowMs = this.#readNow();
    this.#maxEntries = maxEntries;
    this.#idleTtlMs = idleTtlMs;
    this.#cleanupIntervalMs = cleanupIntervalMs;
    for (const entry of this.#entries.values()) {
      entry.expiresAtMs = entry.lastUsedAtMs + idleTtlMs;
    }
    this.#nextCleanupAtMs = nowMs + cleanupIntervalMs;
    this.#enforceCapacity();
    return this.snapshot();
  }

  /**
   * \u53ea\u8fd4\u56de\u805a\u5408\u89c2\u6d4b\uff0c\u4e0d\u66b4\u9732 response ID \u6216\u5b8c\u6574 binding Map\u3002
   */
  snapshot() {
    return Object.freeze({
      size: this.#entries.size,
      maxEntries: this.#maxEntries,
      idleTtlMs: this.#idleTtlMs,
      cleanupIntervalMs: this.#cleanupIntervalMs,
      nextCleanupAtMs: this.#nextCleanupAtMs,
      inUseEntries: this.#inUseEntries,
      activeReferences: this.#activeReferences,
      overCapacity: Math.max(0, this.#entries.size - this.#maxEntries),
      ...this.#metrics,
    });
  }
}

/** \u6839\u636e stateful_affinity \u914d\u7f6e\u521b\u5efa\u4e00\u4e2a\u65b0\u7684\u7a7a\u8fdb\u7a0b\u5185 store\u3002 */
export function createProviderPoolAffinityStore(config = {}, options = {}) {
  return new ProviderPoolAffinityStore(config, options);
}
