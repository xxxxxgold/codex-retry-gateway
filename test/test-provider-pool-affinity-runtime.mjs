#!/usr/bin/env node

import assert from "node:assert/strict";

import {
  DEFAULT_AFFINITY_CLEANUP_INTERVAL_MS,
  DEFAULT_AFFINITY_IDLE_TTL_MS,
  DEFAULT_AFFINITY_MAX_ENTRIES,
  createProviderPoolAffinityStore,
} from "../provider-pool-affinity.mjs";

function createClock(initialNowMs = 0) {
  let nowMs = initialNowMs;
  return {
    now: () => nowMs,
    set(value) {
      nowMs = value;
    },
    advance(deltaMs) {
      nowMs += deltaMs;
    },
  };
}

function createBinding(overrides = {}) {
  return {
    providerId: "provider-a",
    providerEndpointIdentity: "https://provider-a.example/v1",
    accountId: "account-a",
    accountStateScopeId: "provider-a-project",
    routedModel: "gpt-5.6-terra",
    routeId: "sol-to-terra",
    stateNamespace: "provider-a-project",
    configIdentity: "revision-7/provider-a/account-a/key-2",
    ...overrides,
  };
}

function testOpaqueIdAndCompleteBindingIdentity() {
  const clock = createClock(1_000);
  const store = createProviderPoolAffinityStore({}, { now: clock.now });
  const opaqueId = "  resp_\u4f60\u597d/%2F?token=a+b  ";

  const bound = store.bind(opaqueId, createBinding());
  assert.equal(bound.ok, true);
  assert.equal(bound.status, "bound");
  assert.equal(store.size, 1);

  const hit = store.lookup(opaqueId);
  assert.deepEqual(
    {
      providerId: hit.providerId,
      providerEndpointIdentity: hit.providerEndpointIdentity,
      accountId: hit.accountId,
      accountStateScopeId: hit.accountStateScopeId,
      routedModel: hit.routedModel,
      routeId: hit.routeId,
      stateNamespace: hit.stateNamespace,
      configIdentity: hit.configIdentity,
    },
    createBinding(),
    "binding \u5fc5\u987b\u56fa\u5b9a provider/account/route/model \u4e0e\u8fd0\u884c\u8eab\u4efd",
  );
  assert.equal(Object.isFrozen(hit), true, "lookup \u5e94\u8fd4\u56de\u4e0d\u53ef\u53d8\u5feb\u7167");
  assert.equal(
    store.lookup(opaqueId.trim()),
    null,
    "opaque response ID \u4e0d\u5f97 trim\u3001\u89c4\u8303\u5316\u6216\u6539\u5199",
  );

  const snapshotText = JSON.stringify(store.snapshot());
  assert.equal(snapshotText.includes(opaqueId), false, "aggregate snapshot \u4e0d\u5f97\u6cc4\u9732 response ID");
  assert.equal(snapshotText.includes("provider-a.example"), false, "snapshot \u4e0d\u5f97\u8fd4\u56de\u5b8c\u6574 binding Map");
}

function testSlidingTtlAndExternallyDrivenCleanup() {
  const clock = createClock(2_000);
  const store = createProviderPoolAffinityStore(
    {
      max_entries: 4,
      idle_ttl_ms: 100,
      cleanup_interval_ms: 60,
    },
    { now: clock.now },
  );

  store.bind("resp-sliding", createBinding());
  clock.advance(50);
  const touched = store.lookup("resp-sliding");
  assert.equal(touched.lastUsedAtMs, 2_050);
  assert.equal(touched.expiresAtMs, 2_150, "hit \u5fc5\u987b\u5237\u65b0 sliding TTL");

  clock.set(2_059);
  assert.deepEqual(
    store.cleanupIfDue(),
    { ran: false, removed: 0, skippedInUse: 0 },
    "\u672a\u5230\u5916\u90e8 cleanup cadence \u65f6\u4e0d\u5e94\u626b\u63cf",
  );
  clock.set(2_060);
  assert.deepEqual(
    store.cleanupIfDue(),
    { ran: true, removed: 0, skippedInUse: 0 },
    "\u5916\u90e8\u8c03\u7528\u65b9\u5e94\u80fd\u5728 cadence \u5230\u671f\u65f6\u89e6\u53d1\u6e05\u7406",
  );

  clock.set(2_149);
  assert.equal(store.snapshot().size, 1, "TTL \u8fb9\u754c\u524d\u5e94\u4fdd\u7559 binding");
  clock.set(2_150);
  assert.deepEqual(
    store.cleanupExpired(),
    { removed: 1, skippedInUse: 0 },
    "TTL \u8fb9\u754c\u5230\u8fbe\u540e\u5e94\u6e05\u7406",
  );
  assert.equal(store.lookup("resp-sliding"), null);
}

function testLruEvictionTouchesOnHit() {
  const clock = createClock(10_000);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 2, idleTtlMs: 10_000, cleanupIntervalMs: 60_000 },
    { now: clock.now },
  );

  store.bind("resp-a", createBinding({ accountId: "account-a" }));
  clock.advance(1);
  store.bind("resp-b", createBinding({ accountId: "account-b" }));
  clock.advance(1);
  assert(store.lookup("resp-a"), "A \u547d\u4e2d\u5e94\u5b58\u5728");
  clock.advance(1);
  store.bind("resp-c", createBinding({ accountId: "account-c" }));

  assert.equal(store.lookup("resp-b"), null, "touch A \u540e B \u5e94\u6210\u4e3a LRU \u5e76\u88ab\u6dd8\u6c70");
  assert(store.lookup("resp-a"), "\u88ab touch \u7684 A \u4e0d\u5e94\u88ab\u6dd8\u6c70");
  assert(store.lookup("resp-c"), "\u65b0 binding C \u4e0d\u5e94\u88ab\u6dd8\u6c70");
  assert.equal(store.snapshot().evictions, 1);
}

function testInUseEntriesAreNeverExpiredOrEvicted() {
  const clock = createClock(20_000);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 1, idleTtlMs: 10, cleanupIntervalMs: 60 },
    { now: clock.now },
  );

  store.bind("resp-active-a", createBinding({ accountId: "account-a" }));
  const leaseA = store.acquire("resp-active-a");
  assert(leaseA, "\u547d\u4e2d binding \u5e94\u53ef retain");
  assert.equal(leaseA.binding.refCount, 1);

  clock.advance(20);
  assert.deepEqual(
    store.cleanupExpired(),
    { removed: 0, skippedInUse: 1 },
    "\u6b63\u5728\u4f7f\u7528\u6216\u7b49\u5f85\u4e2d\u7684 binding \u4e0d\u5f97\u6309 TTL \u6e05\u7406",
  );

  store.bind("resp-active-b", createBinding({ accountId: "account-b" }));
  assert.equal(store.size, 2, "\u5168\u90e8\u53ef\u6dd8\u6c70\u65e7\u9879\u90fd in-use \u65f6\u5141\u8bb8\u77ed\u6682\u8d85 cap");
  assert.equal(store.snapshot().overCapacity, 1);
  const leaseB = store.acquire("resp-active-b");
  assert(leaseB);

  clock.advance(1);
  assert.equal(leaseA.release(), true, "\u9996\u6b21 release \u5e94\u6210\u529f");
  assert.equal(leaseA.release(), false, "release \u5fc5\u987b\u5e42\u7b49");
  assert.equal(store.size, 1, "release \u540e\u5e94\u7acb\u5373\u6536\u655b\u5230 max entries");
  assert.equal(store.lookup("resp-active-a"), null, "\u5df2\u91ca\u653e\u7684\u65e7\u9879\u53ef\u88ab LRU \u6dd8\u6c70");
  assert(store.lookup("resp-active-b"), "\u4ecd in-use \u7684\u9879\u4e0d\u5f97\u88ab\u6dd8\u6c70");
  assert.equal(leaseB.release(), true);
}

function testConflictRejectionAndAtomicBindMany() {
  const clock = createClock(30_000);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 8, idleTtlMs: 1_000, cleanupIntervalMs: 60 },
    { now: clock.now },
  );
  const original = createBinding();
  const conflicting = createBinding({ accountId: "account-other" });

  store.bind("resp-old", original);
  clock.advance(1);
  const existing = store.bind("resp-old", original);
  assert.equal(existing.ok, true);
  assert.equal(existing.status, "existing", "\u76f8\u540c identity \u7684\u91cd\u590d bind \u5e94\u5e42\u7b49 touch");

  const conflict = store.bind("resp-old", conflicting);
  assert.equal(conflict.ok, false);
  assert.equal(conflict.status, "conflict", "\u540c ID \u4e0d\u540c identity \u5fc5\u987b\u62d2\u7edd\u8986\u76d6");
  assert.equal(store.lookup("resp-old").accountId, "account-a");

  const discoveryCommit = store.bindMany(["resp-old", "resp-new"], original);
  assert.equal(discoveryCommit.ok, true);
  assert.deepEqual(
    discoveryCommit.results.map((result) => result.status),
    ["existing", "bound"],
    "discovery success \u5e94\u5728\u540c\u4e00\u6b21\u540c\u6b65 mutation \u4e2d bind old/new ID",
  );
  assert.equal(store.lookup("resp-new").accountId, "account-a");

  const newIdConflict = store.bind("resp-new", conflicting);
  assert.equal(newIdConflict.status, "conflict");
  assert.equal(store.lookup("resp-new").accountId, "account-a", "conflict \u4e0d\u5f97\u8986\u76d6\u65e7 binding");
  const ordinaryPartialConflict = store.bindMany(
    ["resp-old", "resp-ordinary-partial"],
    conflicting,
  );
  assert.equal(ordinaryPartialConflict.ok, false);
  assert.deepEqual(
    ordinaryPartialConflict.results.map((result) => result.status),
    ["conflict", "bound"],
    "普通 bindMany 应保留既有逐 ID conflict 语义，原子替换只由 CAS API 提供",
  );
  assert.equal(store.lookup("resp-old").accountId, "account-a");
  assert.equal(store.lookup("resp-ordinary-partial").accountId, "account-other");
  assert.equal(store.snapshot().conflicts, 3);
}

function testAtomicBindManyRejectsWithoutPartialCommit() {
  const clock = createClock(32_000);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 8, idleTtlMs: 1_000, cleanupIntervalMs: 60 },
    { now: clock.now },
  );
  const discovered = createBinding({ configIdentity: "runtime-discovered" });
  const concurrent = createBinding({
    providerId: "provider-b",
    accountId: "account-b",
    configIdentity: "runtime-concurrent",
  });
  store.bind("resp-new", concurrent);
  const before = store.snapshot();

  const conflict = store.bindManyAtomic(["resp-old", "resp-new"], discovered);
  assert.equal(conflict.ok, false);
  assert.equal(conflict.status, "conflict");
  assert.equal(conflict.conflictCount, 1);
  assert.equal(
    store.lookup("resp-old"),
    null,
    "任一 new ID conflict 时不得留下先写入的 old ID 半状态",
  );
  assert.equal(store.lookup("resp-new").providerId, "provider-b");
  assert.equal(store.size, before.size, "失败原子提交不得改变 binding 数量");

  const committed = store.bindManyAtomic(
    ["resp-old", "resp-successor"],
    discovered,
  );
  assert.equal(committed.ok, true);
  assert.deepEqual(
    committed.results.map((result) => result.status),
    ["bound", "bound"],
  );
  assert.equal(
    store.lookup("resp-old").generation,
    store.lookup("resp-successor").generation,
    "同一次原子 discovery commit 的 old/new ID 必须共享 generation",
  );
}

function testCompareAndInvalidateRequiresExpectedIdentityOrGeneration() {
  const clock = createClock(35_000);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 8, idleTtlMs: 1_000, cleanupIntervalMs: 60 },
    { now: clock.now },
  );
  const original = createBinding({ configIdentity: "runtime-generation-1" });

  store.bind("resp-stale", original);
  const expected = store.lookup("resp-stale");
  assert(Number.isSafeInteger(expected.generation), "binding snapshot 必须携带 CAS generation");
  assert.throws(
    () => store.compareAndInvalidate("resp-stale", {}),
    /expectedBinding.*expectedGeneration|expectedGeneration.*expectedBinding/,
    "条件失效不得允许省略 expected identity/generation",
  );
  assert.throws(
    () => store.compareAndReplaceMany(
      ["resp-stale", "resp-no-expected"],
      createBinding({ configIdentity: "runtime-no-expected" }),
      { expectedResponseId: "resp-stale" },
    ),
    /expectedBinding.*expectedGeneration|expectedGeneration.*expectedBinding/,
    "条件替换不得退化为无 expected value 的覆盖写",
  );

  const identityMismatch = store.compareAndInvalidate("resp-stale", {
    expectedBinding: createBinding({
      accountId: "account-other",
      configIdentity: "runtime-generation-1",
    }),
  });
  assert.deepEqual(identityMismatch, { ok: false, status: "mismatch" });
  assert.equal(
    store.lookup("resp-stale").generation,
    expected.generation,
    "identity 不匹配时不得删除当前 binding",
  );

  const generationMismatch = store.compareAndInvalidate("resp-stale", {
    expectedGeneration: expected.generation + 1,
  });
  assert.deepEqual(generationMismatch, { ok: false, status: "mismatch" });
  assert.equal(
    store.lookup("resp-stale").generation,
    expected.generation,
    "generation 不匹配时必须 no-op",
  );

  const invalidated = store.compareAndInvalidate("resp-stale", {
    expectedBinding: expected,
  });
  assert.deepEqual(invalidated, { ok: true, status: "invalidated" });
  assert.equal(store.lookup("resp-stale"), null, "匹配旧 identity/generation 时应失效");

  const rebound = store.bind("resp-stale", original).binding;
  assert.notEqual(rebound.generation, expected.generation, "重新绑定必须产生新 generation");
  assert.deepEqual(
    store.compareAndInvalidate("resp-stale", { expectedBinding: expected }),
    { ok: false, status: "mismatch" },
    "旧快照不得删除相同 identity 的新 generation",
  );
  assert.equal(store.lookup("resp-stale").generation, rebound.generation);

  store.bind("resp-identity-only", createBinding({ configIdentity: "runtime-identity-only" }));
  assert.deepEqual(
    store.compareAndInvalidate("resp-identity-only", {
      expectedBinding: createBinding({ configIdentity: "runtime-identity-only" }),
    }),
    { ok: true, status: "invalidated" },
    "调用方明确只提供 identity 时应支持条件失效",
  );

  const snapshot = store.snapshot();
  assert.equal(snapshot.conditionalInvalidations, 2);
  assert.equal(snapshot.conditionalNoops, 3);
}

function testCompareAndReplaceManyPreflightsEveryResponseId() {
  const clock = createClock(36_000);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 8, idleTtlMs: 1_000, cleanupIntervalMs: 60 },
    { now: clock.now },
  );
  const staleBinding = createBinding({ configIdentity: "runtime-stale" });
  const replacementBinding = createBinding({
    accountId: "account-new",
    accountStateScopeId: "provider-a-project-new",
    configIdentity: "runtime-new",
  });
  const conflictingBinding = createBinding({
    accountId: "account-concurrent",
    accountStateScopeId: "provider-a-project-concurrent",
    configIdentity: "runtime-concurrent",
  });

  store.bind("resp-old", staleBinding);
  const expected = store.lookup("resp-old");
  store.bind("resp-new-conflict", conflictingBinding);

  const conflict = store.compareAndReplaceMany(
    ["resp-old", "resp-new-conflict"],
    replacementBinding,
    {
      expectedResponseId: "resp-old",
      expectedBinding: expected,
    },
  );
  assert.equal(conflict.ok, false);
  assert.equal(conflict.status, "conflict");
  assert.equal(
    store.lookup("resp-old").configIdentity,
    "runtime-stale",
    "new ID 冲突时 old ID 不得先被替换",
  );
  assert.equal(
    store.lookup("resp-new-conflict").configIdentity,
    "runtime-concurrent",
    "CAS 冲突不得覆盖并发请求已建立的新 binding",
  );

  const replaced = store.compareAndReplaceMany(
    ["resp-old", "resp-new"],
    replacementBinding,
    {
      expectedResponseId: "resp-old",
      expectedGeneration: expected.generation,
    },
  );
  assert.equal(replaced.ok, true);
  assert.equal(replaced.status, "replaced");
  assert.deepEqual(
    replaced.results.map((result) => result.status),
    ["replaced", "bound"],
    "old/new ID 必须在一次 CAS mutation 中完成替换与新增",
  );
  const replacedOld = store.lookup("resp-old");
  const replacedNew = store.lookup("resp-new");
  assert.equal(replacedOld.configIdentity, "runtime-new");
  assert.equal(replacedNew.configIdentity, "runtime-new");
  assert.equal(
    replacedOld.generation,
    replacedNew.generation,
    "同一次 old/new 原子替换应共享新 binding generation",
  );

  const staleCas = store.compareAndReplaceMany(
    ["resp-old", "resp-never-partially-bound"],
    createBinding({ configIdentity: "runtime-later" }),
    {
      expectedResponseId: "resp-old",
      expectedBinding: expected,
    },
  );
  assert.deepEqual(
    { ok: staleCas.ok, status: staleCas.status },
    { ok: false, status: "mismatch" },
  );
  assert.equal(
    store.lookup("resp-never-partially-bound"),
    null,
    "expected generation 已过期时不得留下 new ID 半状态",
  );
  assert.equal(store.lookup("resp-old").configIdentity, "runtime-new");
}

function testInUseLeaseCanReleaseAfterAtomicReplacement() {
  const clock = createClock(37_000);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 2, idleTtlMs: 100, cleanupIntervalMs: 50 },
    { now: clock.now },
  );
  const secretSentinel = "AFFINITY_SECRET_SENTINEL_DO_NOT_EXPOSE";

  store.bind("resp-lru", createBinding({ accountId: "account-lru" }));
  clock.advance(1);
  store.bind("resp-active-old", createBinding({ configIdentity: "runtime-old" }));
  const oldLease = store.acquire("resp-active-old");
  assert(oldLease);
  clock.advance(1);

  const replacement = store.compareAndReplaceMany(
    ["resp-active-old", "resp-active-new"],
    createBinding({
      accountId: "account-new",
      accountStateScopeId: "provider-a-project-new",
      configIdentity: `runtime-new/${secretSentinel}`,
    }),
    {
      expectedResponseId: "resp-active-old",
      expectedBinding: oldLease.binding,
    },
  );
  assert.equal(replacement.ok, true);
  assert.equal(store.size, 2, "CAS 后应由 LRU 收敛容量并保留 old/new 两个新 binding");
  assert.equal(store.lookup("resp-lru"), null, "CAS 容量收敛应淘汰未保护的 LRU entry");

  let aggregate = store.snapshot();
  assert.equal(aggregate.activeReferences, 1, "从 Map 脱离的旧 entry lease 仍应计入聚合引用");
  assert.equal(aggregate.inUseEntries, 1);
  assert.equal(JSON.stringify(aggregate).includes("resp-active-old"), false);
  assert.equal(JSON.stringify(aggregate).includes(secretSentinel), false);

  const replacementLease = store.acquire("resp-active-old");
  assert(replacementLease);
  assert.equal(replacementLease.binding.configIdentity, `runtime-new/${secretSentinel}`);
  assert.notEqual(replacementLease.binding.generation, oldLease.binding.generation);
  assert.equal(store.snapshot().activeReferences, 2);

  assert.equal(oldLease.release(), true, "旧 lease 替换后仍必须可幂等释放");
  assert.equal(oldLease.release(), false);
  aggregate = store.snapshot();
  assert.equal(aggregate.activeReferences, 1, "旧 release 不得递减新 entry 的 refcount");
  assert.equal(aggregate.inUseEntries, 1);
  assert.equal(replacementLease.release(), true);
  assert.equal(store.snapshot().activeReferences, 0);

  clock.advance(100);
  assert.deepEqual(
    store.cleanupExpired(),
    { removed: 2, skippedInUse: 0 },
    "旧 lease release 不得 touch 替换后的 entry，replacement TTL 应独立到期",
  );
  assert.equal(store.size, 0);
}

function testFailedReplacementDoesNotMutateExpiredOrConflictingTargets() {
  const clock = createClock(38_000);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 8, idleTtlMs: 10, cleanupIntervalMs: 50 },
    { now: clock.now },
  );
  const staleBinding = createBinding({ configIdentity: "runtime-stale" });
  const conflictingBinding = createBinding({
    accountId: "account-conflict",
    accountStateScopeId: "scope-conflict",
    configIdentity: "runtime-conflict",
  });

  store.bind("resp-expired-target", createBinding({ accountId: "account-expired" }));
  clock.advance(5);
  store.bind("resp-old", staleBinding);
  store.bind("resp-conflict-a", conflictingBinding);
  store.bind("resp-conflict-b", conflictingBinding);
  const expected = store.lookup("resp-old");
  clock.advance(5);

  const before = store.snapshot();
  const result = store.compareAndReplaceMany(
    ["resp-old", "resp-expired-target", "resp-conflict-a", "resp-conflict-b"],
    createBinding({ configIdentity: "runtime-replacement" }),
    {
      expectedResponseId: "resp-old",
      expectedBinding: expected,
    },
  );
  const after = store.snapshot();

  assert.equal(result.ok, false);
  assert.equal(result.status, "conflict");
  assert.equal(result.conflictCount, 2, "CAS 预检应统计全部 conflict target");
  assert.equal(after.size, before.size, "失败 CAS 不得在预检阶段删除已过期 target");
  assert.equal(
    after.expirations,
    before.expirations,
    "失败 CAS 不得产生 TTL cleanup 可观测副作用",
  );
  assert.equal(store.lookup("resp-old").configIdentity, "runtime-stale");
}

function testReplacementRejectsUnrepresentableAtomicTargetSet() {
  const clock = createClock(39_000);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 1, idleTtlMs: 1_000, cleanupIntervalMs: 50 },
    { now: clock.now },
  );
  store.bind("resp-old", createBinding({ configIdentity: "runtime-stale" }));
  const expected = store.lookup("resp-old");

  const result = store.compareAndReplaceMany(
    ["resp-old", "resp-new"],
    createBinding({ configIdentity: "runtime-replacement" }),
    {
      expectedResponseId: "resp-old",
      expectedGeneration: expected.generation,
    },
  );

  assert.deepEqual(
    { ok: result.ok, status: result.status, conflictCount: result.conflictCount },
    { ok: false, status: "capacity", conflictCount: 0 },
    "unique target 数超过 maxEntries 时必须整体拒绝，不能无 lease 超 cap",
  );
  assert.equal(store.size, 1);
  assert.equal(store.snapshot().overCapacity, 0);
  assert.equal(store.lookup("resp-old").generation, expected.generation);
  assert.equal(store.lookup("resp-new"), null, "容量拒绝不得留下 new ID 半状态");
}

function testBindManyRejectsUnrepresentableAtomicTargetSet() {
  const clock = createClock(39_500);
  const store = createProviderPoolAffinityStore(
    { maxEntries: 1, idleTtlMs: 1_000, cleanupIntervalMs: 50 },
    { now: clock.now },
  );

  const result = store.bindMany(
    ["resp-old", "resp-new"],
    createBinding({ configIdentity: "runtime-discovery" }),
  );

  assert.deepEqual(
    { ok: result.ok, status: result.status, conflictCount: result.conflictCount },
    { ok: false, status: "capacity", conflictCount: 0 },
    "普通 discovery commit 无法同时表示 old/new 时必须整体拒绝",
  );
  assert.equal(store.size, 0, "容量拒绝不得留下任一半提交 binding");
  assert.equal(store.snapshot().overCapacity, 0, "无 in-use entry 时绝不允许超过 max entries");
  assert.equal(store.lookup("resp-old"), null);
  assert.equal(store.lookup("resp-new"), null);
}

function testConditionalSuccessorBindingKeepsForksButFencesStaleHits() {
  const clock = createClock(45_000);
  const store = createProviderPoolAffinityStore({}, { now: clock.now });
  const bindingA = createBinding({ configIdentity: "runtime-a" });
  const bindingB = createBinding({
    providerId: "provider-b",
    providerEndpointIdentity: "https://provider-b.example/v1",
    accountId: "account-b",
    accountStateScopeId: "provider-b-project",
    stateNamespace: "provider-b-project",
    configIdentity: "runtime-b",
  });
  store.bind("resp-root", bindingA);
  const expectedA = store.lookup("resp-root");

  const firstFork = store.compareAndBindMany(
    ["resp-root", "resp-fork-a"],
    bindingA,
    { expectedResponseId: "resp-root", expectedBinding: expectedA },
  );
  const secondFork = store.compareAndBindMany(
    ["resp-root", "resp-fork-b"],
    bindingA,
    { expectedResponseId: "resp-root", expectedBinding: expectedA },
  );
  assert.equal(firstFork.ok, true);
  assert.equal(secondFork.ok, true, "同一有效 generation 的并发分叉均应允许绑定 successor");
  assert.equal(
    store.lookup("resp-root").generation,
    expectedA.generation,
    "successor bind 不得替换 old ID generation",
  );
  assert.equal(store.lookup("resp-fork-a").configIdentity, "runtime-a");
  assert.equal(store.lookup("resp-fork-b").configIdentity, "runtime-a");

  const rebound = store.compareAndReplaceMany(
    ["resp-root", "resp-rebound-b"],
    bindingB,
    { expectedResponseId: "resp-root", expectedBinding: expectedA },
  );
  assert.equal(rebound.ok, true);
  const lateHit = store.compareAndBindMany(
    ["resp-root", "resp-late-a"],
    bindingA,
    { expectedResponseId: "resp-root", expectedBinding: expectedA },
  );
  assert.deepEqual(
    lateHit,
    { ok: false, status: "mismatch", conflictCount: 0 },
    "old generation 在 stale rebind 后必须严格 no-op",
  );
  assert.equal(store.lookup("resp-late-a"), null, "失败的条件 successor bind 不得留下半状态");
}

function testClearAggregateSnapshotAndRestartEmpty() {
  const clock = createClock(40_000);
  const store = createProviderPoolAffinityStore({}, { now: clock.now });
  assert.deepEqual(
    {
      maxEntries: store.snapshot().maxEntries,
      idleTtlMs: store.snapshot().idleTtlMs,
      cleanupIntervalMs: store.snapshot().cleanupIntervalMs,
    },
    {
      maxEntries: DEFAULT_AFFINITY_MAX_ENTRIES,
      idleTtlMs: DEFAULT_AFFINITY_IDLE_TTL_MS,
      cleanupIntervalMs: DEFAULT_AFFINITY_CLEANUP_INTERVAL_MS,
    },
  );

  store.bind("resp-clear-a", createBinding());
  store.bind("resp-clear-b", createBinding({ accountId: "account-b" }));
  const beforeClear = store.snapshot();
  assert.equal(beforeClear.size, 2);
  assert.equal(Object.hasOwn(beforeClear, "entries"), false, "snapshot \u53ea\u5141\u8bb8\u8fd4\u56de\u805a\u5408\u72b6\u6001");

  assert.deepEqual(store.clear(), { removed: 2 });
  assert.equal(store.size, 0);
  assert.equal(store.snapshot().clearedEntries, 2);

  const restartedStore = createProviderPoolAffinityStore({}, { now: clock.now });
  assert.equal(restartedStore.size, 0, "\u65b0\u8fdb\u7a0b/\u65b0 store \u4e0d\u5f97\u6062\u590d affinity");
  assert.equal(restartedStore.lookup("resp-clear-a"), null);
}

function testStrictInputsWithoutResponseIdNormalization() {
  const clock = createClock(50_000);
  assert.throws(
    () => createProviderPoolAffinityStore({ max_entries: 0 }, { now: clock.now }),
    /maxEntries/,
  );
  const store = createProviderPoolAffinityStore({}, { now: clock.now });
  assert.throws(() => store.bind("", createBinding()), /responseId/);
  assert.throws(
    () => store.bind("resp-invalid-binding", createBinding({ providerId: "" })),
    /providerId/,
  );
}

function testHotConfigPreservesBindings() {
  const clock = createClock(60_000);
  const store = createProviderPoolAffinityStore(
    { max_entries: 3, idle_ttl_ms: 1_000, cleanup_interval_ms: 600 },
    { now: clock.now },
  );
  store.bind("resp-config-a", createBinding({ accountId: "account-a" }));
  clock.advance(1);
  store.bind("resp-config-b", createBinding({ accountId: "account-b" }));
  clock.advance(1);
  store.bind("resp-config-c", createBinding({ accountId: "account-c" }));

  const updated = store.updateConfig({
    max_entries: 2,
    idle_ttl_ms: 200,
    cleanup_interval_ms: 50,
  });
  assert.equal(updated.maxEntries, 2);
  assert.equal(updated.idleTtlMs, 200);
  assert.equal(updated.cleanupIntervalMs, 50);
  assert.equal(updated.nextCleanupAtMs, 60_052);
  assert.equal(store.lookup("resp-config-a"), null, "降 cap 后应淘汰 LRU binding");
  assert(store.lookup("resp-config-b"), "热配置不得清空仍有效 binding");
  assert(store.lookup("resp-config-c"), "热配置不得清空最新 binding");

  clock.set(60_202);
  assert.deepEqual(
    store.cleanupIfDue(),
    { ran: true, removed: 2, skippedInUse: 0 },
    "新 TTL 与 cleanup cadence 应立即适用于已有 entry",
  );
}

function run() {
  testOpaqueIdAndCompleteBindingIdentity();
  testSlidingTtlAndExternallyDrivenCleanup();
  testLruEvictionTouchesOnHit();
  testInUseEntriesAreNeverExpiredOrEvicted();
  testConflictRejectionAndAtomicBindMany();
  testAtomicBindManyRejectsWithoutPartialCommit();
  testCompareAndInvalidateRequiresExpectedIdentityOrGeneration();
  testCompareAndReplaceManyPreflightsEveryResponseId();
  testInUseLeaseCanReleaseAfterAtomicReplacement();
  testFailedReplacementDoesNotMutateExpiredOrConflictingTargets();
  testReplacementRejectsUnrepresentableAtomicTargetSet();
  testBindManyRejectsUnrepresentableAtomicTargetSet();
  testConditionalSuccessorBindingKeepsForksButFencesStaleHits();
  testClearAggregateSnapshotAndRestartEmpty();
  testStrictInputsWithoutResponseIdNormalization();
  testHotConfigPreservesBindings();
  console.log("PASS provider pool affinity runtime");
}

try {
  run();
} catch (error) {
  console.error(error.stack || error);
  process.exitCode = 1;
}
