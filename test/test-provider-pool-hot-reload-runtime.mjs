#!/usr/bin/env node

import assert from "node:assert/strict";

import {
  acquireCompositeLease,
  createProviderPoolRuntime,
  createProviderPoolSharedState,
  getProviderPoolRuntimeSnapshot,
  releaseCompositeLease,
  retireProviderPoolRuntime,
  tryAcquireCompositeLease,
} from "../provider-pool-runtime.mjs";

function createPool(overrides = {}) {
  const credential = overrides.credential || "provider-a-key-v1";
  return {
    enabled: true,
    upstream_fetch_concurrency: {
      enabled: true,
      limit: overrides.globalLimit || 2,
    },
    selection: { mode: "priority_overflow" },
    model_routing: { enabled: false },
    providers: [
      {
        id: "provider-a",
        enabled: true,
        base_url: overrides.baseUrl || "https://provider-a.example/v1",
        priority: 1,
        weight: 1,
        max_concurrency: overrides.providerLimit || 2,
        state_namespace: overrides.stateNamespace || "provider-a-state",
        model_routing: { unmapped_policy: "passthrough", routes: [] },
        accounts: [
          {
            id: "account-a",
            enabled: true,
            max_concurrency: overrides.accountLimit || 2,
            state_scope_id: overrides.stateScopeId || "provider-a-state",
            credential: { type: "bearer", api_key: credential },
          },
        ],
      },
    ],
  };
}

function requestTask(id) {
  return {
    requestId: id,
    endpointKind: "responses",
    requestedModel: "gpt-5.6-sol",
  };
}

async function flushMicrotasks() {
  await Promise.resolve();
  await Promise.resolve();
}

async function testSharedHardCapsAcrossRevisions() {
  const sharedState = createProviderPoolSharedState();
  const oldRuntime = createProviderPoolRuntime(createPool(), {
    configRevision: 1,
    sharedState,
  });
  const oldLeaseA = tryAcquireCompositeLease(oldRuntime, requestTask("old-a")).lease;
  const oldLeaseB = tryAcquireCompositeLease(oldRuntime, requestTask("old-b")).lease;
  assert(oldLeaseA && oldLeaseB, "旧 revision 应先占满两个 physical lease");

  retireProviderPoolRuntime(oldRuntime, "runtime_replaced");
  const nextRuntime = createProviderPoolRuntime(createPool({
    globalLimit: 1,
    providerLimit: 1,
    accountLimit: 1,
  }), {
    configRevision: 2,
    sharedState,
  });

  assert.equal(nextRuntime.globalInflight, 2, "新 revision 必须继承旧在途 global 计数");
  assert.equal(nextRuntime.providers[0].inflight, 2, "新 revision 必须继承旧在途 provider 计数");
  assert.equal(nextRuntime.providers[0].accounts[0].inflight, 2, "新 revision 必须继承旧在途 account 计数");
  assert.equal(
    tryAcquireCompositeLease(nextRuntime, requestTask("blocked")).reason,
    "global_capacity",
    "降低 cap 后不得从 0 重新发放 physical lease",
  );

  let waiterSettled = false;
  const waiter = acquireCompositeLease(nextRuntime, requestTask("waiter"))
    .then((result) => {
      waiterSettled = true;
      return result;
    });
  releaseCompositeLease(oldRuntime, oldLeaseA);
  await flushMicrotasks();
  assert.equal(waiterSettled, false, "inflight 等于新 cap 时仍不得发放新 lease");
  releaseCompositeLease(oldRuntime, oldLeaseB);
  const waiterResult = await waiter;
  assert(waiterResult.lease, "旧引用全部释放后 waiter 应获得新 revision lease");
  assert.equal(waiterResult.lease.configRevision, 2);
  releaseCompositeLease(nextRuntime, waiterResult.lease);
}

function testRuntimeIdentityDrainingAndCleanup() {
  const sharedState = createProviderPoolSharedState();
  const firstRuntime = createProviderPoolRuntime(createPool(), {
    configRevision: 10,
    sharedState,
  });
  const firstLease = tryAcquireCompositeLease(firstRuntime, requestTask("identity-old")).lease;
  assert(firstLease);

  retireProviderPoolRuntime(firstRuntime, "runtime_replaced");
  const changedRuntime = createProviderPoolRuntime(createPool({
    baseUrl: "https://provider-a-new.example/v1",
    credential: "provider-a-key-v2",
    stateScopeId: "provider-a-state-v2",
  }), {
    configRevision: 11,
    sharedState,
  });
  const changedLease = tryAcquireCompositeLease(changedRuntime, requestTask("identity-new")).lease;
  assert(changedLease);
  assert.notEqual(changedLease.providerRuntimeIdentity, firstLease.providerRuntimeIdentity);
  assert.notEqual(changedLease.accountRuntimeIdentity, firstLease.accountRuntimeIdentity);

  const duringDrain = getProviderPoolRuntimeSnapshot(changedRuntime);
  assert(
    duringDrain.draining.some((entry) =>
      entry.providerId === "provider-a" && entry.inflight > 0),
    "旧 runtime identity 应在引用归零前作为 draining tombstone 可观测",
  );

  releaseCompositeLease(firstRuntime, firstLease);
  const afterOldRelease = getProviderPoolRuntimeSnapshot(changedRuntime);
  assert.equal(
    afterOldRelease.draining.some((entry) => entry.configRevision === 10),
    false,
    "旧 identity 引用归零后应清理 tombstone",
  );
  releaseCompositeLease(changedRuntime, changedLease);
}

function testDisableDeleteLifecycleRotatesIdentityWithoutRevisionChurn() {
  const sharedState = createProviderPoolSharedState();
  const initialPool = createPool();
  const initialRuntime = createProviderPoolRuntime(initialPool, {
    configRevision: 20,
    sharedState,
  });
  const initialProviderIdentity = initialRuntime.providers[0].runtimeIdentity;
  const initialAccountIdentity = initialRuntime.providers[0].accounts[0].runtimeIdentity;

  retireProviderPoolRuntime(initialRuntime, "runtime_replaced");
  const tuningOnlyPool = structuredClone(initialPool);
  tuningOnlyPool.providers[0].priority = 9;
  tuningOnlyPool.providers[0].weight = 7;
  tuningOnlyPool.providers[0].max_concurrency = 1;
  tuningOnlyPool.providers[0].accounts[0].max_concurrency = 1;
  tuningOnlyPool.providers[0].model_routing.routes = [{
    id: "sol-to-terra",
    requested_model: "gpt-5.6-sol",
    routed_model: "gpt-5.6-terra",
  }];
  const tuningRuntime = createProviderPoolRuntime(tuningOnlyPool, {
    configRevision: 21,
    sharedState,
  });
  assert.equal(
    tuningRuntime.providers[0].runtimeIdentity,
    initialProviderIdentity,
    "priority/weight/cap/route 热更新不得轮换 provider identity",
  );
  assert.equal(
    tuningRuntime.providers[0].accounts[0].runtimeIdentity,
    initialAccountIdentity,
    "priority/weight/cap/route 热更新不得轮换 account identity",
  );

  retireProviderPoolRuntime(tuningRuntime, "runtime_replaced");
  const disabledPool = structuredClone(tuningOnlyPool);
  disabledPool.providers[0].enabled = false;
  const disabledRuntime = createProviderPoolRuntime(disabledPool, {
    configRevision: 22,
    sharedState,
  });
  assert.notEqual(
    disabledRuntime.providers[0].runtimeIdentity,
    initialProviderIdentity,
    "provider disable 必须让旧 runtime identity 进入 tombstone",
  );
  assert.notEqual(
    disabledRuntime.providers[0].accounts[0].runtimeIdentity,
    initialAccountIdentity,
    "provider disable 必须同时轮换其 account lifecycle identity",
  );

  retireProviderPoolRuntime(disabledRuntime, "runtime_replaced");
  const reenabledRuntime = createProviderPoolRuntime(tuningOnlyPool, {
    configRevision: 23,
    sharedState,
  });
  assert.notEqual(
    reenabledRuntime.providers[0].runtimeIdentity,
    initialProviderIdentity,
    "同配置 re-enable 不得复活 disable 前的 provider identity",
  );
  assert.notEqual(
    reenabledRuntime.providers[0].accounts[0].runtimeIdentity,
    initialAccountIdentity,
    "同 key re-enable 不得复活 disable 前的 account identity",
  );
  const reenabledProviderIdentity = reenabledRuntime.providers[0].runtimeIdentity;
  const reenabledAccountIdentity = reenabledRuntime.providers[0].accounts[0].runtimeIdentity;

  retireProviderPoolRuntime(reenabledRuntime, "runtime_replaced");
  const removedAccountPool = structuredClone(tuningOnlyPool);
  removedAccountPool.providers[0].accounts = [];
  const removedAccountRuntime = createProviderPoolRuntime(removedAccountPool, {
    configRevision: 24,
    sharedState,
  });
  retireProviderPoolRuntime(removedAccountRuntime, "runtime_replaced");
  const readdedAccountRuntime = createProviderPoolRuntime(tuningOnlyPool, {
    configRevision: 25,
    sharedState,
  });
  assert.notEqual(
    readdedAccountRuntime.providers[0].accounts[0].runtimeIdentity,
    reenabledAccountIdentity,
    "delete/re-add 同 ID 与同 key 也必须获得新的 account identity",
  );

  retireProviderPoolRuntime(readdedAccountRuntime, "runtime_replaced");
  const removedProviderPool = structuredClone(tuningOnlyPool);
  removedProviderPool.providers = [];
  const removedProviderRuntime = createProviderPoolRuntime(removedProviderPool, {
    configRevision: 26,
    sharedState,
  });
  retireProviderPoolRuntime(removedProviderRuntime, "runtime_replaced");
  const readdedProviderRuntime = createProviderPoolRuntime(tuningOnlyPool, {
    configRevision: 27,
    sharedState,
  });
  assert.notEqual(
    readdedProviderRuntime.providers[0].runtimeIdentity,
    reenabledProviderIdentity,
    "delete/re-add 同 provider 配置不得复活旧 identity",
  );
}

async function run() {
  await testSharedHardCapsAcrossRevisions();
  testRuntimeIdentityDrainingAndCleanup();
  testDisableDeleteLifecycleRotatesIdentityWithoutRevisionChurn();
  console.log("PASS provider pool hot reload runtime");
}

run().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
