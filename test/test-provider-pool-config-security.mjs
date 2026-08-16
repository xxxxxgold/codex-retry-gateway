#!/usr/bin/env node

import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const gatewayEntry = path.join(root, "gateway.mjs");
const healthPath = "/__codex_retry_gateway/health";
const statusPath = "/__codex_retry_gateway/api/status";
const configPathname = "/__codex_retry_gateway/api/config";
const logsPath = "/__codex_retry_gateway/api/logs";
const uiPath = "/__codex_retry_gateway/ui";
const secretA = "provider-pool-secret-A-9f41e8";
const secretA2 = "provider-pool-secret-A2-5c70d3";
const secretB = "provider-pool-secret-B-27ad64";
const allSecrets = [secretA, secretA2, secretB];

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

function assertNoSecrets(value, message) {
  const text = typeof value === "string" ? value : JSON.stringify(value);
  for (const secret of allSecrets) {
    assert(!text.includes(secret), `${message}: 泄露 ${secret}`);
  }
}

async function freePort() {
  const server = net.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = server.address()?.port;
  server.close();
  await once(server, "close");
  assert(Number.isInteger(port) && port !== 4610, "测试必须使用动态非 4610 端口");
  return port;
}

async function listen(server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return server.address().port;
}

async function closeServer(server) {
  if (!server?.listening) return;
  server.close();
  await once(server, "close");
}

async function request(url, options = {}) {
  const response = await fetch(url, options);
  const text = await response.text();
  let payload = null;
  try {
    payload = text ? JSON.parse(text) : null;
  } catch {
    // HTML 与空响应由调用方直接检查原始文本。
  }
  return { response, text, payload };
}

async function postConfig(origin, payload, headers = {}) {
  return request(`${origin}${configPathname}`, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(payload),
  });
}

function startGateway(configFile, logFile) {
  const child = spawn(process.execPath, [gatewayEntry, "--config", configFile, "--log", logFile], {
    cwd: root,
    env: { ...process.env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout.on("data", (chunk) => { output += chunk.toString(); });
  child.stderr.on("data", (chunk) => { output += chunk.toString(); });
  child.output = () => output;
  return child;
}

async function waitForHealth(origin, child) {
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`gateway 提前退出: ${child.output()}`);
    }
    try {
      const result = await request(`${origin}${healthPath}`);
      if (
        result.response.ok &&
        result.payload?.process_id === child.pid &&
        result.payload?.listen === origin.slice("http://".length)
      ) {
        return;
      }
    } catch {
      // 启动监听存在短暂竞态。
    }
    await new Promise((resolve) => setTimeout(resolve, 40));
  }
  throw new Error(`gateway health 超时: ${child.output()}`);
}

async function stopChild(child) {
  if (!child || child.exitCode !== null) return;
  child.kill("SIGTERM");
  await Promise.race([
    once(child, "exit"),
    new Promise((_, reject) => setTimeout(() => reject(new Error("gateway 未退出")), 8000)),
  ]);
}

function buildPublicPool(baseUrl) {
  return {
    enabled: true,
    max_queued_requests: 100,
    upstream_fetch_concurrency: { enabled: true, limit: 4 },
    selection: {
      mode: "priority_overflow",
      max_provider_switches_per_round: 2,
      max_provider_switches_per_request: 8,
    },
    model_routing: {
      enabled: true,
      provider_rules: [
        {
          id: "sol-exclusive",
          requested_model: "gpt-5.6-sol",
          mode: "exclusive",
          provider_ids: ["provider-a"],
        },
        {
          id: "luna-fallback",
          requested_model: "gpt-5.6-luna",
          mode: "fallback",
          provider_ids: ["provider-b", "provider-a"],
        },
        {
          id: "case-sensitive-model",
          requested_model: "GPT-5.6-sol",
          mode: "exclusive",
          provider_ids: ["provider-b"],
        },
      ],
    },
    cooldown: {
      enabled: true,
      default_429_ms: 60000,
      all_accounts_429_window_ms: 60000,
      capacity_ms: 30000,
      model_error_ms: 300000,
      retry_after_min_ms: 1000,
      retry_after_max_ms: 900000,
    },
    circuit_breaker: {
      enabled: true,
      transport_failure_threshold: 2,
      transport_window_ms: 30000,
      http_5xx_failure_threshold: 3,
      http_5xx_window_ms: 60000,
      open_base_ms: 30000,
      open_max_ms: 300000,
      half_open_max_probes: 1,
      recovery_successes_per_step: 3,
      recovery_weight_steps_bps: [2500, 5000, 7500, 10000],
    },
    stateful_affinity: {
      enabled: true,
      max_entries: 50000,
      idle_ttl_ms: 86400000,
      cleanup_interval_ms: 60000,
      miss_policy: "discover_and_bind",
      preserve_previous_response_id: true,
    },
    providers: [
      {
        id: "provider-a",
        name: "Provider A",
        enabled: true,
        base_url: baseUrl,
        priority: 10,
        weight: 3,
        max_concurrency: 4,
        state_namespace: "provider-a-project",
        cooldown_mode: "inherit",
        circuit_breaker_mode: "inherit",
        responses_state_not_found_codes: ["previous_response_not_found"],
        model_routing: {
          unmapped_policy: "passthrough",
          routes: [
            {
              id: "sol-to-terra",
              requested_model: "gpt-5.6-sol",
              routed_model: "gpt-5.6-terra",
            },
          ],
        },
        accounts: [
          {
            id: "account-a",
            name: "Account A",
            enabled: true,
            max_concurrency: 2,
            state_scope_id: "provider-a-project",
          },
          {
            id: "account-b",
            name: "Account B",
            enabled: true,
            max_concurrency: 2,
            state_scope_id: "provider-a-project",
          },
        ],
      },
      {
        id: "provider-b",
        name: "Provider B Disabled",
        enabled: false,
        base_url: baseUrl,
        priority: 20,
        weight: 1,
        max_concurrency: 1,
        state_namespace: "provider-b-project",
        cooldown_mode: "inherit",
        circuit_breaker_mode: "inherit",
        responses_state_not_found_codes: ["previous_response_not_found"],
        model_routing: {
          unmapped_policy: "passthrough",
          routes: [],
        },
        accounts: [],
      },
    ],
  };
}

function credentialOps({ accountA = { op: "keep" }, accountB = { op: "keep" } } = {}) {
  return [
    { provider_id: "provider-a", account_id: "account-a", ...accountA },
    { provider_id: "provider-a", account_id: "account-b", ...accountB },
  ];
}

function findAccount(config, accountId) {
  return config?.provider_pool?.providers?.[0]?.accounts?.find(
    (account) => account.id === accountId,
  );
}

function assertPublicConfig(config, expectedRevision) {
  assert(config?.config_schema_version === 2, "public config 应返回 schema version 2");
  assert(config?.config_revision === expectedRevision, "public config revision 不符合预期");
  assertNoSecrets(config, "public config");
  for (const account of config?.provider_pool?.providers?.flatMap((provider) => provider.accounts) || []) {
    assert(!Object.hasOwn(account, "credential"), "public account 不得返回 credential 对象");
    assert(!Object.hasOwn(account, "api_key"), "public account 不得返回 api_key");
    assert(typeof account.credential_configured === "boolean", "public account 应返回 credential_configured");
  }
}

async function scanNonConfigFiles(rootPath, rawConfigPath) {
  const findings = [];
  async function visit(currentPath) {
    const entries = await readdir(currentPath, { withFileTypes: true });
    for (const entry of entries) {
      const entryPath = path.join(currentPath, entry.name);
      if (entryPath === rawConfigPath) continue;
      if (entry.isDirectory()) {
        await visit(entryPath);
        continue;
      }
      const content = await readFile(entryPath, "utf8").catch(() => "");
      for (const secret of allSecrets) {
        if (content.includes(secret)) findings.push(`${entryPath}:${secret}`);
      }
    }
  }
  await visit(rootPath);
  return findings;
}

async function run() {
  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-provider-pool-config-"));
  const rawConfigPath = path.join(tempRoot, "config.json");
  const logPath = path.join(tempRoot, "gateway.log");
  const upstreamRequests = [];
  const upstream = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    upstreamRequests.push({
      authorization: req.headers.authorization || null,
      cookie: req.headers.cookie || null,
      body: Buffer.concat(chunks).toString("utf8"),
    });
    res.writeHead(200, {
      "content-type": "application/json",
      "set-cookie": "legacy-upstream-session=must-reach-client; HttpOnly",
    });
    res.end(JSON.stringify({ id: "fixture", model: "fixture", output: [] }));
  });
  let child = null;

  try {
    const upstreamPort = await listen(upstream);
    const gatewayPort = await freePort();
    const origin = `http://127.0.0.1:${gatewayPort}`;
    const legacyConfig = {
      listen_host: "127.0.0.1",
      listen_port: gatewayPort,
      upstream_base_url: `http://127.0.0.1:${upstreamPort}/v1`,
      health_path: healthPath,
    };
    const legacyText = `${JSON.stringify(legacyConfig, null, 2)}\n`;
    await writeFile(rawConfigPath, legacyText, "utf8");
    child = startGateway(rawConfigPath, logPath);
    await waitForHealth(origin, child);

    const legacyStatus = await request(`${origin}${statusPath}`);
    assert(legacyStatus.response.ok, "稀疏 legacy config 应正常启动");
    assert(legacyStatus.payload?.config?.config_schema_version === 2, "legacy runtime 应补 schema 2");
    assert(legacyStatus.payload?.config?.config_revision === 1, "legacy runtime 应补 revision 1");
    assert(legacyStatus.payload?.config?.provider_pool?.enabled === false, "legacy runtime 默认关闭 pool");
    assert(
      Array.isArray(legacyStatus.payload?.config?.provider_pool?.model_routing?.provider_rules) &&
        legacyStatus.payload.config.provider_pool.model_routing.provider_rules.length === 0,
      "稀疏 config 缺少 provider_rules 时 public runtime 应规范化为 []",
    );
    assert((await readFile(rawConfigPath, "utf8")) === legacyText, "启动不得自动改写稀疏 config");

    const legacyProxy = await request(`${origin}/responses`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: "Bearer legacy-client-authorization",
        cookie: "legacy-client-session=must-reach-upstream",
      },
      body: JSON.stringify({ model: "legacy-model", input: "legacy-cookie-boundary" }),
    });
    assert(legacyProxy.response.status === 200, `legacy proxy 失败: ${legacyProxy.text}`);
    assert(
      legacyProxy.response.headers.get("set-cookie")?.includes("legacy-upstream-session"),
      "legacy 模式必须保留上游 Set-Cookie",
    );
    assert(upstreamRequests.length === 1, "legacy 请求必须到达单 upstream");
    assert(
      upstreamRequests[0].authorization === "Bearer legacy-client-authorization",
      "legacy 模式必须保留客户端 Authorization",
    );
    assert(
      upstreamRequests[0].cookie === "legacy-client-session=must-reach-upstream",
      "legacy 模式必须保留客户端 Cookie",
    );

    const pool = buildPublicPool(`http://127.0.0.1:${upstreamPort}/v1`);
    for (const account of pool.providers[0].accounts) {
      delete account.state_scope_id;
    }
    const hostileOrigin = await postConfig(
      origin,
      { expected_revision: 1, provider_pool: pool, credential_ops: [] },
      { origin: "https://evil.example" },
    );
    assert(
      hostileOrigin.response.status === 403 &&
        hostileOrigin.payload?.error?.code === "management_origin_not_allowed",
      "不匹配的浏览器 Origin 必须在读取并应用配置前拒绝",
    );

    const replaceResult = await postConfig(origin, {
      expected_revision: 1,
      provider_pool: pool,
      credential_ops: credentialOps({
        accountA: { op: "replace", value: secretA },
        accountB: { op: "replace", value: secretB },
      }),
    });
    assert(replaceResult.response.ok, `首次 pool 保存失败: ${replaceResult.text}`);
    const revisionAfterReplace = replaceResult.payload?.config?.config_revision;
    assert(revisionAfterReplace > 1, "成功保存应推进 config revision");
    assertPublicConfig(replaceResult.payload.config, revisionAfterReplace);
    assert(findAccount(replaceResult.payload.config, "account-a")?.credential_configured, "A 应已配置凭据");
    assert(findAccount(replaceResult.payload.config, "account-b")?.credential_configured, "B 应已配置凭据");
    assert(
      JSON.stringify(replaceResult.payload.config.provider_pool.model_routing.provider_rules) ===
        JSON.stringify(pool.model_routing.provider_rules),
      "provider rules 应按原顺序和大小写进入 public config",
    );
    assert(
      findAccount(replaceResult.payload.config, "account-a")?.state_scope_id === "account-a" &&
        findAccount(replaceResult.payload.config, "account-b")?.state_scope_id === "account-b",
      "同一 provider 下未显式配置 state scope 的账号必须默认使用各自 account ID",
    );

    let rawConfig = JSON.parse(await readFile(rawConfigPath, "utf8"));
    assert(findAccount(rawConfig, "account-a")?.credential?.api_key === secretA, "A 密钥应仅写入 config");
    assert(findAccount(rawConfig, "account-b")?.credential?.api_key === secretB, "B 密钥应仅写入 config");
    assert(
      JSON.stringify(rawConfig.provider_pool.model_routing.provider_rules) ===
        JSON.stringify(pool.model_routing.provider_rules),
      "provider rules 应完整写入 raw config 且不改变精确模型大小写",
    );

    const keepResult = await postConfig(origin, {
      expected_revision: revisionAfterReplace,
      provider_pool: replaceResult.payload.config.provider_pool,
      credential_ops: credentialOps(),
    });
    assert(keepResult.response.ok, `keep 保存失败: ${keepResult.text}`);
    const revisionAfterKeep = keepResult.payload.config.config_revision;
    rawConfig = JSON.parse(await readFile(rawConfigPath, "utf8"));
    assert(findAccount(rawConfig, "account-a")?.credential?.api_key === secretA, "keep 不得改变 A 密钥");
    assert(findAccount(rawConfig, "account-b")?.credential?.api_key === secretB, "keep 不得改变 B 密钥");

    const replaceAgainResult = await postConfig(origin, {
      expected_revision: revisionAfterKeep,
      provider_pool: keepResult.payload.config.provider_pool,
      credential_ops: credentialOps({ accountA: { op: "replace", value: secretA2 } }),
    });
    assert(replaceAgainResult.response.ok, `replace 保存失败: ${replaceAgainResult.text}`);
    const revisionAfterReplaceAgain = replaceAgainResult.payload.config.config_revision;
    rawConfig = JSON.parse(await readFile(rawConfigPath, "utf8"));
    assert(findAccount(rawConfig, "account-a")?.credential?.api_key === secretA2, "replace 应更新 A 密钥");
    assert(!JSON.stringify(rawConfig).includes(secretA), "replace 后磁盘不得残留旧 A 密钥");

    const clearResult = await postConfig(origin, {
      expected_revision: revisionAfterReplaceAgain,
      provider_pool: replaceAgainResult.payload.config.provider_pool,
      credential_ops: credentialOps({ accountB: { op: "clear" } }),
    });
    assert(clearResult.response.ok, `clear 保存失败: ${clearResult.text}`);
    const currentRevision = clearResult.payload.config.config_revision;
    assert(findAccount(clearResult.payload.config, "account-b")?.credential_configured === false, "clear 后 B 应未配置");
    rawConfig = JSON.parse(await readFile(rawConfigPath, "utf8"));
    assert(!findAccount(rawConfig, "account-b")?.credential, "clear 应删除 B credential");
    assert(findAccount(rawConfig, "account-a")?.credential?.api_key === secretA2, "clear B 不得影响 A");

    const diskBeforeInvalid = await readFile(rawConfigPath, "utf8");
    const invalidRuleCases = [
      ["root model_routing 未知字段", (candidate) => {
        candidate.model_routing.unexpected = true;
      }],
      ["rule 未知字段", (candidate) => {
        candidate.model_routing.provider_rules[0].unexpected = true;
      }],
      ["非法 mode", (candidate) => {
        candidate.model_routing.provider_rules[0].mode = "weighted";
      }],
      ["空 requested_model", (candidate) => {
        candidate.model_routing.provider_rules[0].requested_model = "";
      }],
      ["空 provider_ids", (candidate) => {
        candidate.model_routing.provider_rules[0].provider_ids = [];
      }],
      ["重复 provider ID", (candidate) => {
        candidate.model_routing.provider_rules[0].provider_ids = ["provider-a", "provider-a"];
      }],
      ["未知 provider ID", (candidate) => {
        candidate.model_routing.provider_rules[0].provider_ids = ["provider-unknown"];
      }],
      ["重复 rule ID", (candidate) => {
        candidate.model_routing.provider_rules[1].id =
          candidate.model_routing.provider_rules[0].id;
      }],
      ["重复 requested model", (candidate) => {
        candidate.model_routing.provider_rules[1].requested_model =
          candidate.model_routing.provider_rules[0].requested_model;
      }],
    ];
    for (const [label, mutate] of invalidRuleCases) {
      const candidate = structuredClone(clearResult.payload.config.provider_pool);
      mutate(candidate);
      const invalidRule = await postConfig(origin, {
        expected_revision: currentRevision,
        provider_pool: candidate,
        credential_ops: credentialOps(),
      });
      assert(
        invalidRule.response.status === 400 &&
          invalidRule.payload?.error?.code === "invalid_config",
        `${label} 应返回 400 invalid_config: ${invalidRule.text}`,
      );
      assertNoSecrets(invalidRule.text, `${label} 错误响应`);
      assert(
        (await readFile(rawConfigPath, "utf8")) === diskBeforeInvalid,
        `${label} 不得改写 raw config`,
      );
      const statusAfterInvalidRule = await request(`${origin}${statusPath}`);
      assertPublicConfig(statusAfterInvalidRule.payload?.config, currentRevision);
      assert(
        JSON.stringify(statusAfterInvalidRule.payload?.config?.provider_pool) ===
          JSON.stringify(clearResult.payload.config.provider_pool),
        `${label} 不得替换 runtime provider pool`,
      );
    }
    for (const hostileLoopbackUrl of [
      "http://127.attacker.example/v1",
      "http://127.0.0.1.nip.io/v1",
    ]) {
      const hostileLoopbackPool = structuredClone(clearResult.payload.config.provider_pool);
      hostileLoopbackPool.providers[0].base_url = hostileLoopbackUrl;
      const hostileLoopback = await postConfig(origin, {
        expected_revision: currentRevision,
        provider_pool: hostileLoopbackPool,
        credential_ops: credentialOps(),
      });
      assert(
        hostileLoopback.response.status === 400 &&
          hostileLoopback.payload?.error?.code === "invalid_config",
        `${hostileLoopbackUrl} 不是字面 loopback IP，必须返回 400 invalid_config`,
      );
      assert(
        (await readFile(rawConfigPath, "utf8")) === diskBeforeInvalid,
        "伪 loopback hostname 不得改写磁盘配置",
      );
      const statusAfterHostileLoopback = await request(`${origin}${statusPath}`);
      assert(
        statusAfterHostileLoopback.payload?.config?.config_revision === currentRevision,
        "伪 loopback hostname 不得替换 runtime revision",
      );
    }
    const invalidPool = await postConfig(origin, {
      expected_revision: currentRevision,
      provider_pool: { ...clearResult.payload.config.provider_pool, providers: [] },
      credential_ops: [],
    });
    assert(
      invalidPool.response.status === 400 && invalidPool.payload?.error?.code === "invalid_config",
      "enabled pool 无有效 provider/account 应返回 400 invalid_config",
    );
    assert((await readFile(rawConfigPath, "utf8")) === diskBeforeInvalid, "非法配置不得改写磁盘");

    const oversizedAdmissionQueue = await postConfig(origin, {
      expected_revision: currentRevision,
      provider_pool: {
        ...clearResult.payload.config.provider_pool,
        max_queued_requests: 101,
      },
      credential_ops: credentialOps(),
    });
    assert(
      oversizedAdmissionQueue.response.status === 400 &&
        oversizedAdmissionQueue.payload?.error?.code === "invalid_config",
      "admission waiter 上限超过 100 应返回 400 invalid_config",
    );
    assert(
      (await readFile(rawConfigPath, "utf8")) === diskBeforeInvalid,
      "超过 100 的 admission waiter 配置不得改写磁盘",
    );

    const staleRevision = await postConfig(origin, {
      expected_revision: revisionAfterReplace,
      provider_pool: clearResult.payload.config.provider_pool,
      credential_ops: credentialOps(),
    });
    assert(
      staleRevision.response.status === 409 &&
        staleRevision.payload?.error?.code === "config_revision_conflict",
      "过期 expected_revision 应返回 409 config_revision_conflict",
    );
    assert((await readFile(rawConfigPath, "utf8")) === diskBeforeInvalid, "revision 冲突不得改写磁盘");

    const configBeforeWriteFailure = JSON.parse(diskBeforeInvalid);
    await rm(rawConfigPath, { force: true });
    await mkdir(rawConfigPath);
    const writeFailure = await postConfig(origin, {
      expected_revision: currentRevision,
      provider_pool: clearResult.payload.config.provider_pool,
      credential_ops: credentialOps(),
    });
    assert(
      writeFailure.response.status === 500 &&
        writeFailure.payload?.error?.code === "config_write_failed" &&
        !writeFailure.text.includes(tempRoot),
      "原子写失败应返回稳定 500 且不泄露路径",
    );
    const statusAfterWriteFailure = await request(`${origin}${statusPath}`);
    assertPublicConfig(statusAfterWriteFailure.payload.config, currentRevision);
    assert(
      findAccount(statusAfterWriteFailure.payload.config, "account-a")?.credential_configured === true,
      "写盘失败不得替换 runtime credential 状态",
    );
    await rm(rawConfigPath, { recursive: true, force: true });
    await writeFile(rawConfigPath, diskBeforeInvalid, "utf8");

    for (const responseResult of [
      replaceResult,
      keepResult,
      replaceAgainResult,
      clearResult,
      invalidPool,
      oversizedAdmissionQueue,
      staleRevision,
      writeFailure,
      statusAfterWriteFailure,
      await request(`${origin}${statusPath}`),
      await request(`${origin}${logsPath}`),
      await request(`${origin}${uiPath}`),
    ]) {
      assertNoSecrets(responseResult.text, "管理响应");
    }
    assertNoSecrets(child.output(), "gateway stdout/stderr");
    const nonConfigFindings = await scanNonConfigFiles(tempRoot, rawConfigPath);
    assert(nonConfigFindings.length === 0, `非 config 文件出现密钥: ${nonConfigFindings.join(", ")}`);
    const staleTempFiles = (await readdir(tempRoot)).filter(
      (name) => name.startsWith("config.json.") && name.endsWith(".tmp"),
    );
    assert(staleTempFiles.length === 0, "配置更新后不得残留临时文件");
    assert(
      JSON.parse(await readFile(rawConfigPath, "utf8")).config_revision ===
        configBeforeWriteFailure.config_revision,
      "恢复测试目标后磁盘 revision 应保持写失败前值",
    );

    console.log(`PASS provider pool config security on isolated port ${gatewayPort}`);
  } finally {
    await stopChild(child).catch(() => {});
    await closeServer(upstream).catch(() => {});
    await rm(tempRoot, { recursive: true, force: true });
  }
}

run().catch((error) => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
