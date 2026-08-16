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
    model_routing: overrides.modelRouting || { enabled: false, provider_rules: [] },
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

function createFairnessPool(mode) {
  const result = createPool({ globalLimit: 4, providerLimit: 4, accountLimit: 2 });
  const providerA = result.providers[0];
  providerA.priority = 1;
  providerA.weight = 1;
  providerA.accounts.push({
    ...structuredClone(providerA.accounts[0]),
    id: "account-a-2",
    state_scope_id: "provider-a-state-2",
  });
  const providerB = structuredClone(providerA);
  providerB.id = "provider-b";
  providerB.base_url = "https://provider-b.example/v1";
  providerB.state_namespace = "provider-b-state";
  providerB.weight = 3;
  providerB.accounts = providerB.accounts.map((account, index) => ({
    ...account,
    id: `account-b-${index + 1}`,
    state_scope_id: `provider-b-state-${index + 1}`,
    credential: { type: "bearer", api_key: `provider-b-key-${index + 1}` },
  }));
  result.selection = { mode };
  result.providers = [providerA, providerB];
  return result;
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
  tuningOnlyPool.model_routing = {
    enabled: true,
    provider_rules: [{
      id: "sol-exclusive-a",
      requested_model: "gpt-5.6-sol",
      mode: "exclusive",
      provider_ids: ["provider-a"],
    }],
  };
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
    "priority/weight/cap/route/provider rule 热更新不得轮换 account identity",
  );
  const tuningLease = tryAcquireCompositeLease(tuningRuntime, requestTask("rule-tuning"));
  assert.equal(tuningLease.lease?.providerRuleId, "sol-exclusive-a");
  assert.equal(tuningLease.lease?.providerRuleMode, "exclusive");
  assert.equal(tuningLease.lease?.providerRuleTier, "exclusive");
  releaseCompositeLease(tuningRuntime, tuningLease.lease);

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

function testRuleOnlyReloadPreservesFairnessState() {
  const weightedSharedState = createProviderPoolSharedState();
  const weightedPool = createFairnessPool("weighted_share");
  const weightedRuntime = createProviderPoolRuntime(weightedPool, {
    configRevision: 30,
    sharedState: weightedSharedState,
  });
  const weightedLease = tryAcquireCompositeLease(
    weightedRuntime,
    requestTask("weighted-before-rule-reload"),
  ).lease;
  assert(weightedLease, "weighted fixture 必须先获得真实 lease");
  releaseCompositeLease(weightedRuntime, weightedLease);
  assert.equal(weightedRuntime.weightedActiveIds.size, 2);
  assert(
    [...weightedRuntime.weightedCredits.values()].some((credit) => credit !== 0),
    "weighted fixture 必须先形成非零历史 credit",
  );
  const weightedCreditsBefore = [...weightedRuntime.weightedCredits];
  const weightedActiveIdsBefore = [...weightedRuntime.weightedActiveIds];
  const weightedAccountCursorsBefore = new Map(
    weightedRuntime.providers.map((provider) => [provider.id, provider.accountCursor]),
  );

  const weightedRuleOnlyPool = structuredClone(weightedPool);
  weightedRuleOnlyPool.model_routing = {
    enabled: true,
    provider_rules: [{
      id: "sol-exclusive-weighted",
      requested_model: "gpt-5.6-sol",
      mode: "exclusive",
      provider_ids: ["provider-a", "provider-b"],
    }],
  };
  const weightedRuleOnlyRuntime = createProviderPoolRuntime(weightedRuleOnlyPool, {
    configRevision: 31,
    sharedState: weightedSharedState,
    previousRuntime: weightedRuntime,
  });
  retireProviderPoolRuntime(weightedRuntime, "runtime_replaced");
  assert.deepEqual(
    [...weightedRuleOnlyRuntime.weightedCredits],
    weightedCreditsBefore,
    "仅更新 provider_rules 不得清空 SWRR credit",
  );
  assert.deepEqual(
    [...weightedRuleOnlyRuntime.weightedActiveIds],
    weightedActiveIdsBefore,
    "仅更新 provider_rules 不得清空 SWRR active set",
  );
  assert.deepEqual(
    new Map(weightedRuleOnlyRuntime.providers.map(
      (provider) => [provider.id, provider.accountCursor],
    )),
    weightedAccountCursorsBefore,
    "仅更新 provider_rules 不得重置 Provider account cursor",
  );

  const changedWeightPool = structuredClone(weightedRuleOnlyPool);
  changedWeightPool.providers[0].weight += 1;
  const changedWeightRuntime = createProviderPoolRuntime(changedWeightPool, {
    configRevision: 32,
    sharedState: weightedSharedState,
    previousRuntime: weightedRuleOnlyRuntime,
  });
  retireProviderPoolRuntime(weightedRuleOnlyRuntime, "runtime_replaced");
  assert.equal(changedWeightRuntime.weightedCredits.size, 0);
  assert.equal(changedWeightRuntime.weightedActiveIds.size, 0);
  assert(
    changedWeightRuntime.providers.every((provider) => provider.accountCursor === 0),
    "Provider 权重变化必须从新的公平状态开始",
  );

  const prioritySharedState = createProviderPoolSharedState();
  const priorityPool = createFairnessPool("priority_overflow");
  const priorityRuntime = createProviderPoolRuntime(priorityPool, {
    configRevision: 40,
    sharedState: prioritySharedState,
  });
  const priorityLease = tryAcquireCompositeLease(
    priorityRuntime,
    requestTask("priority-before-rule-reload"),
  ).lease;
  assert(priorityLease, "priority fixture 必须先获得真实 lease");
  releaseCompositeLease(priorityRuntime, priorityLease);
  const priorityCursorBefore = [...priorityRuntime.priorityLastGrantIndexes];
  const priorityAccountCursorsBefore = new Map(
    priorityRuntime.providers.map((provider) => [provider.id, provider.accountCursor]),
  );
  assert.equal(priorityCursorBefore.length, 1);

  const priorityRuleOnlyPool = structuredClone(priorityPool);
  priorityRuleOnlyPool.model_routing = structuredClone(weightedRuleOnlyPool.model_routing);
  const priorityRuleOnlyRuntime = createProviderPoolRuntime(priorityRuleOnlyPool, {
    configRevision: 41,
    sharedState: prioritySharedState,
    previousRuntime: priorityRuntime,
  });
  retireProviderPoolRuntime(priorityRuntime, "runtime_replaced");
  assert.deepEqual(
    [...priorityRuleOnlyRuntime.priorityLastGrantIndexes],
    priorityCursorBefore,
    "仅更新 provider_rules 不得重置 priority grant cursor",
  );
  assert.deepEqual(
    new Map(priorityRuleOnlyRuntime.providers.map(
      (provider) => [provider.id, provider.accountCursor],
    )),
    priorityAccountCursorsBefore,
    "priority 模式的 Provider account cursor 也必须保留",
  );
}

async function run() {
  await testSharedHardCapsAcrossRevisions();
  testRuntimeIdentityDrainingAndCleanup();
  testDisableDeleteLifecycleRotatesIdentityWithoutRevisionChurn();
  testRuleOnlyReloadPreservesFairnessState();
  console.log("PASS provider pool hot reload runtime");
}

run().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
