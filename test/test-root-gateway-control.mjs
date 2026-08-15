import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { access, mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const testRoot = path.dirname(fileURLToPath(import.meta.url));
const repositoryRoot = path.resolve(testRoot, "..");
const startCmd = path.join(repositoryRoot, "start.cmd");
const stopCmd = path.join(repositoryRoot, "stop.cmd");
const cleanupScript = path.join(repositoryRoot, "scripts", "stop-gateway.ps1");
const nodeStopScript = path.join(repositoryRoot, "scripts", "stop-gateway.mjs");
const commandShell = process.env.ComSpec || path.join(process.env.SystemRoot || "C:\\Windows", "System32", "cmd.exe");

function runProcess(command, args, options = {}) {
  const {
    allowFailure = false,
    env = process.env,
    timeoutMs = 60_000,
    windowsVerbatimArguments = false,
  } = options;

  return new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      cwd: repositoryRoot,
      env,
      windowsHide: true,
      windowsVerbatimArguments,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    let settled = false;

    child.stdout.on("data", (chunk) => {
      stdout += chunk.toString();
    });
    child.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
    });

    const timer = setTimeout(() => {
      if (!settled) {
        child.kill();
      }
    }, timeoutMs);

    child.on("error", (error) => {
      clearTimeout(timer);
      settled = true;
      reject(error);
    });
    child.on("exit", (code, signal) => {
      clearTimeout(timer);
      settled = true;
      const result = { code, signal, stdout, stderr };
      if (!allowFailure && code !== 0) {
        reject(new Error(`${command} failed with code ${code}:\n${stdout}${stderr}`));
        return;
      }
      resolve(result);
    });
  });
}

async function findPowerShell() {
  const whereExe = path.join(process.env.SystemRoot || "C:\\Windows", "System32", "where.exe");
  for (const candidate of ["pwsh.exe", "powershell.exe"]) {
    const result = await runProcess(whereExe, [candidate], { allowFailure: true, timeoutMs: 10_000 });
    if (result.code === 0) {
      return candidate;
    }
  }
  throw new Error("PowerShell executable not found for test cleanup");
}

function quoteCmdArgument(value) {
  return `"${String(value).replaceAll('"', '""')}"`;
}

function buildCmdCommand(entrypoint, args) {
  return ["call", quoteCmdArgument(entrypoint), ...args.map(quoteCmdArgument)].join(" ");
}

function normalizeConsoleOutput(result) {
  return `${result.stdout}\n${result.stderr}`
    .replaceAll(/\u001b\[[0-9;]*m/g, "")
    .replaceAll(/\s+/g, " ")
    .trim();
}

async function getFreePort() {
  const server = http.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address === "object");
  const { port } = address;
  server.close();
  await once(server, "close");
  return port;
}

async function waitForClosed(url) {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    try {
      await fetch(url, { signal: AbortSignal.timeout(500) });
    } catch (error) {
      if (error?.name !== "AbortError" && error?.name !== "TimeoutError") {
        return;
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`Gateway still accepts connections after stop: ${url}`);
}

async function stopTrackedGatewayIfNeeded(healthUrl, expectedPid) {
  if (!Number.isInteger(expectedPid) || expectedPid <= 0) {
    return;
  }

  let response;
  try {
    response = await fetch(healthUrl, { signal: AbortSignal.timeout(2_000) });
  } catch (error) {
    try {
      process.kill(expectedPid, 0);
    } catch {
      return;
    }
    throw new Error(`Test gateway PID ${expectedPid} is alive but its health identity cannot be verified: ${error}`);
  }
  if (response.status !== 200) {
    throw new Error(`Unexpected response while cleaning test gateway: ${response.status}`);
  }
  const health = await response.json();
  if (health.process_id !== expectedPid) {
    throw new Error(`Refusing to stop PID ${expectedPid}: health belongs to ${health.process_id}`);
  }

  process.kill(expectedPid, "SIGKILL");
  await waitForClosed(healthUrl);
}

async function pathExists(targetPath) {
  try {
    await access(targetPath);
    return true;
  } catch {
    return false;
  }
}

// 构造可恢复但没有可信运行 PID 的账本，验证停止入口不会中断恢复流程。
async function writeRestorableStopFixture({ stateRoot, backupContent, pidContent = null }) {
  const backupDir = path.join(stateRoot, "backups");
  const backupPath = path.join(backupDir, "config-stop-fixture.toml");
  const statePath = path.join(stateRoot, "state.json");
  const pidPath = path.join(stateRoot, "gateway.pid");

  await mkdir(backupDir, { recursive: true });
  await writeFile(backupPath, backupContent, "utf8");
  await writeFile(statePath, `${JSON.stringify({ latest_backup_path: backupPath })}\n`, "utf8");
  if (pidContent !== null) {
    await writeFile(pidPath, pidContent, "utf8");
  }

  return { backupPath, pidPath, statePath };
}

async function run() {
  await access(startCmd);
  await access(stopCmd);
  const startCmdContent = await readFile(startCmd, "utf8");
  const stopCmdContent = await readFile(stopCmd, "utf8");
  assert.match(startCmdContent, /scripts\\one-click-gateway\.ps1/i);
  assert.match(startCmdContent, /-Action Start/i);
  assert.doesNotMatch(startCmdContent, /gateway\.cmd|start\.ps1/i);
  assert.match(stopCmdContent, /scripts\\one-click-gateway\.ps1/i);
  assert.match(stopCmdContent, /-Action Stop/i);
  assert.doesNotMatch(stopCmdContent, /gateway\.cmd|stop\.ps1/i);

  const tempRoot = await mkdtemp(path.join(os.tmpdir(), "codex-retry-gateway-root-control-"));
  const codexDir = path.join(tempRoot, ".codex");
  const codexConfigPath = path.join(codexDir, "config.toml");
  const stateRoot = path.join(tempRoot, ".codex-retry-gateway");
  const pidPath = path.join(stateRoot, "gateway.pid");
  const statePath = path.join(stateRoot, "state.json");
  const gatewayPort = await getFreePort();
  const gatewayBaseUrl = `http://127.0.0.1:${gatewayPort}`;
  const systemRoot = process.env.SystemRoot || "C:\\Windows";
  const fallbackPath = [
    path.dirname(process.execPath),
    path.join(systemRoot, "System32"),
    path.join(systemRoot, "System32", "WindowsPowerShell", "v1.0"),
  ].join(";");
  const rootEntryEnv = { ...process.env, Path: fallbackPath, PATH: fallbackPath };
  const powershell = await findPowerShell();
  let upstream;
  let managedGatewayPid;

  assert.notEqual(gatewayPort, 4610, "Root control test must not use the live gateway port");

  try {
    const missingConfigResult = await runProcess(
      commandShell,
      [
        "/d",
        "/c",
        buildCmdCommand(startCmd, [
          "-CodexConfigPath",
          path.join(tempRoot, "missing", "config.toml"),
          "-StateRoot",
          path.join(tempRoot, "fallback-state"),
          "-ListenPort",
          String(gatewayPort),
          "-NoOpen",
        ]),
      ],
      {
        allowFailure: true,
        env: rootEntryEnv,
        windowsVerbatimArguments: true,
      },
    );
    const fallbackOutput = `${missingConfigResult.stdout}\n${missingConfigResult.stderr}`;
    assert.notEqual(missingConfigResult.code, 0);
    assert.doesNotMatch(fallbackOutput, /PowerShell executable not found/);
    assert.match(fallbackOutput, /Codex config file was not found/);

    upstream = http.createServer((request, response) => {
      if (request.method === "GET" && request.url === "/v1/models") {
        response.writeHead(200, {
          "content-type": "application/json; charset=utf-8",
          "x-root-control-test": "ok",
        });
        response.end(JSON.stringify({ object: "list", data: [{ id: "root-control-test-model" }] }));
        return;
      }
      response.writeHead(404, { "content-type": "text/plain; charset=utf-8" });
      response.end("not found");
    });
    upstream.listen(0, "127.0.0.1");
    await once(upstream, "listening");
    const upstreamAddress = upstream.address();
    assert(upstreamAddress && typeof upstreamAddress === "object");

    await mkdir(codexDir, { recursive: true });
    const originalConfig = [
      'model_provider = "custom"',
      "",
      "[model_providers.custom]",
      'name = "Root Control Test"',
      `base_url = "http://127.0.0.1:${upstreamAddress.port}"`,
      'wire_api = "responses"',
      "",
    ].join("\n");
    await writeFile(codexConfigPath, originalConfig, "utf8");

    const startResult = await runProcess(
      commandShell,
      [
        "/d",
        "/c",
        buildCmdCommand(startCmd, [
          "-CodexConfigPath",
          codexConfigPath,
          "-StateRoot",
          stateRoot,
          "-ListenPort",
          String(gatewayPort),
          "-NoOpen",
        ]),
      ],
      { env: rootEntryEnv, windowsVerbatimArguments: true },
    );
    assert.match(startResult.stdout, /Codex Retry Gateway UI is ready/);

    const healthResponse = await fetch(`${gatewayBaseUrl}/__codex_retry_gateway/health`);
    assert.equal(healthResponse.status, 200);
    const health = await healthResponse.json();
    assert.equal(health.ok, true);
    const pidFileValue = Number.parseInt((await readFile(pidPath, "utf8")).trim(), 10);
    assert.equal(health.process_id, pidFileValue);
    managedGatewayPid = pidFileValue;

    const modelsResponse = await fetch(`${gatewayBaseUrl}/v1/models`);
    assert.equal(modelsResponse.status, 200);
    assert.equal(modelsResponse.headers.get("x-root-control-test"), "ok");
    const models = await modelsResponse.json();
    assert.equal(models.data?.[0]?.id, "root-control-test-model");

    const installedConfig = await readFile(codexConfigPath, "utf8");
    assert.match(installedConfig, new RegExp(`base_url = "${gatewayBaseUrl}"`));

    const firstGatewayPid = pidFileValue;
    const initialState = JSON.parse(await readFile(statePath, "utf8"));
    assert.equal(initialState.provider_name, "custom");
    assert.equal(initialState.original_base_url, `http://127.0.0.1:${upstreamAddress.port}`);
    assert.equal(initialState.gateway_base_url, gatewayBaseUrl);
    assert.equal(await pathExists(initialState.latest_backup_path), true);
    assert.equal(await readFile(initialState.latest_backup_path, "utf8"), originalConfig);

    await rm(statePath);
    await writeFile(pidPath, `${process.pid}\n`, "utf8");
    const rejectedPidResult = await runProcess(
      commandShell,
      [
        "/d",
        "/c",
        buildCmdCommand(startCmd, [
          "-CodexConfigPath",
          codexConfigPath,
          "-StateRoot",
          stateRoot,
          "-ListenPort",
          String(gatewayPort),
          "-NoOpen",
        ]),
      ],
      { allowFailure: true, env: rootEntryEnv, windowsVerbatimArguments: true },
    );
    assert.notEqual(rejectedPidResult.code, 0);
    assert.match(
      normalizeConsoleOutput(rejectedPidResult),
      /live PID \d+ does not match the configured gateway health .*identity/,
    );
    assert.equal(await pathExists(statePath), false);
    await writeFile(pidPath, `${firstGatewayPid}\n`, "utf8");

    const backupContent = await readFile(initialState.latest_backup_path, "utf8");
    const mismatchedBackup = backupContent.replace(
      `base_url = "http://127.0.0.1:${upstreamAddress.port}"`,
      'base_url = "http://127.0.0.1:1"',
    );
    assert.notEqual(mismatchedBackup, backupContent);
    await writeFile(initialState.latest_backup_path, mismatchedBackup, "utf8");
    const rejectedBackupResult = await runProcess(
      commandShell,
      [
        "/d",
        "/c",
        buildCmdCommand(startCmd, [
          "-CodexConfigPath",
          codexConfigPath,
          "-StateRoot",
          stateRoot,
          "-ListenPort",
          String(gatewayPort),
          "-NoOpen",
        ]),
      ],
      { allowFailure: true, env: rootEntryEnv, windowsVerbatimArguments: true },
    );
    assert.notEqual(rejectedBackupResult.code, 0);
    assert.match(normalizeConsoleOutput(rejectedBackupResult), /no backup matches provider/);
    assert.equal(await pathExists(statePath), false);
    const healthAfterRejectedRecovery = await fetch(`${gatewayBaseUrl}/__codex_retry_gateway/health`);
    assert.equal(healthAfterRejectedRecovery.status, 200);
    assert.equal((await healthAfterRejectedRecovery.json()).process_id, firstGatewayPid);
    await writeFile(initialState.latest_backup_path, backupContent, "utf8");
    const newerDecoyBackupPath = path.join(stateRoot, "backups", "config-99991231-235959-999.toml");
    await writeFile(newerDecoyBackupPath, mismatchedBackup, "utf8");

    const recoveredStartResult = await runProcess(
      commandShell,
      [
        "/d",
        "/c",
        buildCmdCommand(startCmd, [
          "-CodexConfigPath",
          codexConfigPath,
          "-StateRoot",
          stateRoot,
          "-ListenPort",
          String(gatewayPort),
          "-NoOpen",
        ]),
      ],
      { env: rootEntryEnv, windowsVerbatimArguments: true },
    );
    assert.match(recoveredStartResult.stdout, /Codex Retry Gateway UI is ready/);
    const recoveredStartPid = Number.parseInt((await readFile(pidPath, "utf8")).trim(), 10);
    assert.equal(recoveredStartPid, firstGatewayPid, "Missing-state start must reuse the healthy gateway process");

    const recoveredState = JSON.parse(await readFile(statePath, "utf8"));
    assert.equal(recoveredState.codex_config_path, codexConfigPath);
    assert.equal(recoveredState.provider_name, "custom");
    assert.equal(recoveredState.original_base_url, `http://127.0.0.1:${upstreamAddress.port}`);
    assert.equal(recoveredState.gateway_base_url, gatewayBaseUrl);
    assert.equal(recoveredState.gateway_config_path, path.join(stateRoot, "config", "config.json"));
    assert.equal(recoveredState.gateway_log_path, path.join(stateRoot, "logs", "gateway.log"));
    assert.equal(recoveredState.gateway_pid_path, pidPath);
    assert.equal(recoveredState.latest_backup_path, initialState.latest_backup_path);
    assert.equal(recoveredState.state_root, stateRoot);
    assert.equal(typeof recoveredState.installed_at, "string");
    assert.equal(typeof recoveredState.last_started_at, "string");

    const recoveredHealthResponse = await fetch(`${gatewayBaseUrl}/__codex_retry_gateway/health`);
    assert.equal(recoveredHealthResponse.status, 200);
    const recoveredHealth = await recoveredHealthResponse.json();
    assert.equal(recoveredHealth.process_id, firstGatewayPid);

    await rm(statePath);
    await rm(pidPath);

    const stopResult = await runProcess(
      commandShell,
      [
        "/d",
        "/c",
        buildCmdCommand(stopCmd, [
          "-StateRoot",
          stateRoot,
          "-CodexConfigPath",
          codexConfigPath,
          "-Quiet",
        ]),
      ],
      { env: rootEntryEnv, windowsVerbatimArguments: true },
    );
    assert.equal(normalizeConsoleOutput(stopResult), "");

    assert.equal(await readFile(codexConfigPath, "utf8"), originalConfig);
    await waitForClosed(`${gatewayBaseUrl}/__codex_retry_gateway/health`);
    assert.equal(await pathExists(pidPath), false);
    assert.equal(await pathExists(statePath), false);

    const gatewayRoutedConfig = originalConfig.replace(
      `base_url = "http://127.0.0.1:${upstreamAddress.port}"`,
      `base_url = "${gatewayBaseUrl}"`,
    );
    assert.notEqual(gatewayRoutedConfig, originalConfig);

    const invalidPidStateRoot = path.join(tempRoot, "invalid-pid-state");
    const invalidPidFixture = await writeRestorableStopFixture({
      stateRoot: invalidPidStateRoot,
      backupContent: originalConfig,
      pidContent: "not-a-pid\n",
    });
    await writeFile(codexConfigPath, gatewayRoutedConfig, "utf8");
    const invalidPidStopResult = await runProcess(
      commandShell,
      [
        "/d",
        "/c",
        buildCmdCommand(stopCmd, [
          "-StateRoot",
          invalidPidStateRoot,
          "-CodexConfigPath",
          codexConfigPath,
          "-Quiet",
        ]),
      ],
      { env: rootEntryEnv, windowsVerbatimArguments: true },
    );
    assert.equal(normalizeConsoleOutput(invalidPidStopResult), "");
    assert.equal(await readFile(codexConfigPath, "utf8"), originalConfig);
    assert.equal(await pathExists(invalidPidFixture.pidPath), false);
    assert.equal(await pathExists(invalidPidFixture.statePath), false);

    const missingPidStateRoot = path.join(tempRoot, "missing-pid-state");
    const missingPidFixture = await writeRestorableStopFixture({
      stateRoot: missingPidStateRoot,
      backupContent: originalConfig,
    });
    await writeFile(codexConfigPath, gatewayRoutedConfig, "utf8");
    const missingPidStopResult = await runProcess(
      commandShell,
      [
        "/d",
        "/c",
        buildCmdCommand(stopCmd, [
          "-StateRoot",
          missingPidStateRoot,
          "-CodexConfigPath",
          codexConfigPath,
        ]),
      ],
      { env: rootEntryEnv, windowsVerbatimArguments: true },
    );
    assert.match(missingPidStopResult.stdout, /Restored Codex config/);
    assert.equal(
      normalizeConsoleOutput(missingPidStopResult).includes(`restored_from=${missingPidFixture.backupPath}`),
      true,
    );
    assert.equal(await readFile(codexConfigPath, "utf8"), originalConfig);
    assert.equal(await pathExists(missingPidFixture.pidPath), false);
    assert.equal(await pathExists(missingPidFixture.statePath), false);

    const nodeInvalidPidStateRoot = path.join(tempRoot, "node-invalid-pid-state");
    const nodeInvalidPidPath = path.join(nodeInvalidPidStateRoot, "gateway.pid");
    await mkdir(nodeInvalidPidStateRoot, { recursive: true });
    await writeFile(nodeInvalidPidPath, `${process.pid}not-a-pid\n`, "utf8");
    const nodeInvalidPidStopResult = await runProcess(
      process.execPath,
      [nodeStopScript, "--state-root", nodeInvalidPidStateRoot, "--quiet"],
      { env: rootEntryEnv },
    );
    assert.equal(normalizeConsoleOutput(nodeInvalidPidStopResult), "");
    assert.equal(await pathExists(nodeInvalidPidPath), false);

    process.stdout.write(`PASS root gateway control on isolated port ${gatewayPort}\n`);
  } finally {
    try {
      await runProcess(
        powershell,
        [
          "-NoLogo",
          "-NoProfile",
          "-ExecutionPolicy",
          "Bypass",
          "-File",
          cleanupScript,
          "-StateRoot",
          stateRoot,
          "-Quiet",
        ],
        { allowFailure: true, timeoutMs: 10_000 },
      );
    } catch {
      // 后续仍会通过动态 health 和已绑定 PID 精确回收本测试实例。
    }
    await stopTrackedGatewayIfNeeded(`${gatewayBaseUrl}/__codex_retry_gateway/health`, managedGatewayPid);
    if (upstream) {
      upstream.closeAllConnections?.();
      upstream.close();
      await once(upstream, "close");
    }
    await rm(tempRoot, { recursive: true, force: true });
  }
}

run().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
